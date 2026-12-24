"""Durable task slips: queue/wake statechart for task-first Factory (slice 1).

A slip is the record that a parent session (Lead or accountable role)
delegated one unit of work and is owed a report. Lifecycle:

    queued -> running -> wake_pending -> delivered -> acked
    running --lease expiry--> queued (retry) or wake_pending (fail result)

Result is persisted before any wake is attempted (outbox pattern): the
dispatcher only delivers slips already in ``wake_pending``, dedupes by
task id, and redelivers until the parent acks. Restart is a self-loop:
scanners rescan ``wake_pending`` and expired leases from the store.

Storage follows the ``seen.py`` convention: one JSON document per project
in the shared ``preferences`` table, so slice 1 needs no migration. The
document is bounded; terminal acked slips are pruned oldest-first.

Spawn and wake delivery are seams. ``spawn`` wraps the existing helper
session creation (``sys_session_message`` handoff) in the caller;
``send_wake`` wraps the existing session-message delivery. Without a
sender, slips stay ``wake_pending`` rather than pretending delivery.
Gated by ``OMNIGENT_FACTORY_TASK_SLIP=1``; off by default.
"""

from __future__ import annotations

import json
import os
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, Literal

from sqlalchemy import select
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.orm import Session

from omnigent.db.db_models import SqlPreference, current_workspace_id
from omnigent.db.utils import (
    get_or_create_engine,
    make_named_managed_session_maker,
    now_epoch,
    run_write_transaction,
)

TASK_SLIP_KEY_PREFIX = "factory_task_slips:"
TASK_SLIP_VERSION = 1
TASK_SLIPS_MAX = 200
TASK_SLIP_VALUE_MAX_BYTES = 256 * 1024
MAX_ATTEMPTS = 2
DEFAULT_LEASE_SECONDS = 300

Phase = Literal["queued", "running", "wake_pending", "delivered", "acked"]

# Legal transitions; anything else is rejected, never coerced.
_TRANSITIONS: dict[str, frozenset[str]] = {
    "queued": frozenset({"running"}),
    "running": frozenset({"queued", "wake_pending"}),
    "wake_pending": frozenset({"delivered"}),
    "delivered": frozenset({"acked", "wake_pending"}),
    "acked": frozenset(),
}


class TaskSlipError(ValueError):
    """A slip transition or field the statechart forbids."""


def task_slip_enabled() -> bool:
    return os.environ.get("OMNIGENT_FACTORY_TASK_SLIP") == "1"


@dataclass
class TaskSlip:
    id: str
    project_id: str
    parent_session_id: str
    brief: str
    access: Literal["read", "write"] = "read"
    phase: Phase = "queued"
    attempts: int = 0
    worker_session_id: str | None = None
    lease_expires_at: int | None = None
    result: str | None = None
    created_at: int = 0
    updated_at: int = 0
    delivered_at: int | None = None
    acked_at: int | None = None

    def transition(self, to: Phase, now: int) -> None:
        if to not in _TRANSITIONS[self.phase]:
            raise TaskSlipError(f"illegal task slip transition {self.phase} -> {to}")
        if to in ("wake_pending", "delivered", "acked") and self.result is None:
            raise TaskSlipError("result must be saved before wake")
        self.phase = to
        self.updated_at = now

    def document(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "project_id": self.project_id,
            "parent_session_id": self.parent_session_id,
            "brief": self.brief,
            "access": self.access,
            "phase": self.phase,
            "attempts": self.attempts,
            "worker_session_id": self.worker_session_id,
            "lease_expires_at": self.lease_expires_at,
            "result": self.result,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "delivered_at": self.delivered_at,
            "acked_at": self.acked_at,
        }

    @classmethod
    def parse(cls, raw: Any) -> TaskSlip | None:
        if not isinstance(raw, dict):
            return None
        try:
            slip = cls(
                id=str(raw["id"]),
                project_id=str(raw["project_id"]),
                parent_session_id=str(raw["parent_session_id"]),
                brief=str(raw["brief"]),
                access="write" if raw.get("access") == "write" else "read",
                phase=raw["phase"],
                attempts=int(raw["attempts"]),
                worker_session_id=raw.get("worker_session_id"),
                lease_expires_at=raw.get("lease_expires_at"),
                result=raw.get("result"),
                created_at=int(raw["created_at"]),
                updated_at=int(raw["updated_at"]),
                delivered_at=raw.get("delivered_at"),
                acked_at=raw.get("acked_at"),
            )
        except (KeyError, TypeError, ValueError):
            return None
        if slip.phase not in _TRANSITIONS or slip.attempts > MAX_ATTEMPTS:
            return None
        if slip.phase in ("wake_pending", "delivered", "acked") and slip.result is None:
            return None
        return slip


@dataclass
class TaskSlipBook:
    """All slips for one project, as stored in its preference row."""

    slips: dict[str, TaskSlip] = field(default_factory=dict)

    @classmethod
    def parse(cls, raw: str | None) -> TaskSlipBook:
        try:
            value = json.loads(raw) if raw else {}
        except ValueError:
            value = {}
        if not isinstance(value, dict) or value.get("v") != TASK_SLIP_VERSION:
            return cls()
        slips = {}
        for item in value.get("slips", []):
            slip = TaskSlip.parse(item)
            if slip is not None:
                slips[slip.id] = slip
        return cls(slips=slips)

    def serialized(self) -> str:
        return json.dumps(
            {"v": TASK_SLIP_VERSION, "slips": [s.document() for s in self.slips.values()]},
            separators=(",", ":"),
        )

    def fit(self, *, keep: str | None = None) -> None:
        """Bound count/size by pruning oldest acked slips first, never *keep*."""
        while len(self.slips) > TASK_SLIPS_MAX or (
            len(self.serialized().encode()) > TASK_SLIP_VALUE_MAX_BYTES
        ):
            acked = sorted(
                (s for s in self.slips.values() if s.phase == "acked" and s.id != keep),
                key=lambda s: s.updated_at,
            )
            if not acked:
                raise TaskSlipError("task slip store full of unacked slips")
            del self.slips[acked[0].id]


def _key(project_id: str) -> str:
    return f"{TASK_SLIP_KEY_PREFIX}{project_id}"


class SqlAlchemyTaskSlipStore:
    """Per-project slip books in the shared ``preferences`` table (seen.py pattern)."""

    def __init__(self, storage_location: str) -> None:
        engine = get_or_create_engine(storage_location)
        self._session = make_named_managed_session_maker(
            engine, query_name_prefix="omnigent.factory.task_slip"
        )
        self._session_immediate = make_named_managed_session_maker(
            engine, query_name_prefix="omnigent.factory.task_slip", immediate=True
        )

    def get_book(self, project_id: str) -> TaskSlipBook:
        with self._session("select_factory_task_slips") as session:
            row = session.get(SqlPreference, (current_workspace_id(), "", _key(project_id)))
            return TaskSlipBook.parse(row.value if row is not None else None)

    def update(
        self,
        project_id: str,
        change: Callable[[TaskSlipBook, int], Any],
        *,
        keep: str | None = None,
    ) -> Any:
        key = _key(project_id)

        def write(session: Session) -> Any:
            values = {
                "workspace_id": current_workspace_id(),
                "user_id": "",
                "key": key,
                "value": TaskSlipBook().serialized(),
            }
            dialect = session.get_bind().dialect.name
            if dialect == "mysql":
                insert = mysql_insert(SqlPreference).values(**values)
                stmt: Any = insert.on_duplicate_key_update(key=SqlPreference.__table__.c.key)
            elif dialect == "sqlite":
                stmt = sqlite_insert(SqlPreference).values(**values).on_conflict_do_nothing()
            else:
                stmt = pg_insert(SqlPreference).values(**values).on_conflict_do_nothing()
            session.execute(stmt)
            row = session.get(
                SqlPreference, (current_workspace_id(), "", key), with_for_update=True
            )
            assert row is not None
            book = TaskSlipBook.parse(row.value)
            result = change(book, now_epoch())
            book.fit(keep=keep)
            row.value = book.serialized()
            return result

        return run_write_transaction(self._session_immediate, "update_factory_task_slips", write)

    def list_project_ids(self) -> list[str]:
        """Projects with slip rows; the restart scanner's work list."""
        with self._session("list_factory_task_slip_projects") as session:
            keys = session.execute(
                select(SqlPreference.key).where(
                    SqlPreference.workspace_id == current_workspace_id(),
                    SqlPreference.user_id == "",
                    SqlPreference.key.like(f"{TASK_SLIP_KEY_PREFIX}%"),
                )
            ).scalars()
            return [k.removeprefix(TASK_SLIP_KEY_PREFIX) for k in keys]


# Seams supplied by the caller: spawn a helper session for a slip, and
# deliver a wake message to the parent session. Both return success.
SpawnFn = Callable[[TaskSlip], str | None]  # -> worker session id
WakeFn = Callable[[TaskSlip, str], bool]  # (slip, message) -> delivered


class TaskSlipService:
    """Queue/wake operations over the slip store. Flag-gated by caller."""

    def __init__(
        self,
        store: SqlAlchemyTaskSlipStore,
        *,
        spawn: SpawnFn | None = None,
        send_wake: WakeFn | None = None,
        lease_seconds: int = DEFAULT_LEASE_SECONDS,
    ) -> None:
        self._store = store
        self._spawn = spawn
        self._send_wake = send_wake
        self._lease_seconds = lease_seconds

    def task_spawn(
        self,
        project_id: str,
        parent_session_id: str,
        brief: str,
        *,
        access: Literal["read", "write"] = "read",
    ) -> TaskSlip:
        """Write the slip first, then spawn; a spawn failure fails with result."""
        slip = TaskSlip(
            id=uuid.uuid4().hex,
            project_id=project_id,
            parent_session_id=parent_session_id,
            brief=brief,
            access=access,
        )

        def add(book: TaskSlipBook, now: int) -> TaskSlip:
            slip.created_at = slip.updated_at = now
            book.slips[slip.id] = slip
            return slip

        self._store.update(project_id, add, keep=slip.id)
        self._claim_and_spawn(project_id, slip.id)
        return self._get(project_id, slip.id)

    def _get(self, project_id: str, slip_id: str) -> TaskSlip:
        slip = self._store.get_book(project_id).slips.get(slip_id)
        if slip is None:
            raise TaskSlipError(f"task slip {slip_id} not found")
        return slip

    def _claim_and_spawn(self, project_id: str, slip_id: str) -> None:
        def claim(book: TaskSlipBook, now: int) -> TaskSlip:
            slip = book.slips[slip_id]
            if slip.attempts >= MAX_ATTEMPTS:
                raise TaskSlipError("task slip attempts exhausted")
            slip.attempts += 1
            slip.lease_expires_at = now + self._lease_seconds
            slip.transition("running", now)
            return slip

        slip = self._store.update(project_id, claim, keep=slip_id)
        worker = self._spawn(slip) if self._spawn is not None else None
        if worker is None:
            self.complete(project_id, slip_id, "failed: no worker session could be spawned")
            return

        def attach(book: TaskSlipBook, now: int) -> None:
            book.slips[slip_id].worker_session_id = worker
            book.slips[slip_id].updated_at = now

        self._store.update(project_id, attach, keep=slip_id)

    def heartbeat(self, project_id: str, slip_id: str) -> None:
        def beat(book: TaskSlipBook, now: int) -> None:
            slip = book.slips[slip_id]
            if slip.phase != "running":
                raise TaskSlipError(f"heartbeat for {slip.phase} slip")
            slip.lease_expires_at = now + self._lease_seconds
            slip.updated_at = now

        self._store.update(project_id, beat, keep=slip_id)

    def complete(self, project_id: str, slip_id: str, result: str) -> TaskSlip:
        """Persist result and enter wake_pending in one write (outbox)."""

        def finish(book: TaskSlipBook, now: int) -> TaskSlip:
            slip = book.slips[slip_id]
            slip.result = result
            slip.lease_expires_at = None
            slip.transition("wake_pending", now)
            return slip

        return self._store.update(project_id, finish, keep=slip_id)

    def ack(self, project_id: str, slip_id: str) -> TaskSlip:
        def acknowledge(book: TaskSlipBook, now: int) -> TaskSlip:
            slip = book.slips[slip_id]
            slip.transition("acked", now)  # illegal unless delivered
            slip.acked_at = now
            return slip

        return self._store.update(project_id, acknowledge, keep=slip_id)

    def scan_once(self, now: int | None = None) -> dict[str, int]:
        """One dispatcher pass: expire leases, deliver pending wakes.

        Safe to run after restart and repeatedly: delivery dedupes by slip
        phase, so an already-delivered slip is never resent; a delivered
        but unacked slip returns to wake_pending only via ``redeliver``.
        """
        now = now_epoch() if now is None else now
        counts = {"retried": 0, "failed": 0, "delivered": 0, "pending": 0}
        for project_id in self._store.list_project_ids():
            book = self._store.get_book(project_id)
            for slip in list(book.slips.values()):
                if (
                    slip.phase == "running"
                    and slip.lease_expires_at is not None
                    and slip.lease_expires_at <= now
                ):
                    if slip.attempts < MAX_ATTEMPTS:
                        self._requeue(project_id, slip.id)
                        counts["retried"] += 1
                        self._claim_and_spawn(project_id, slip.id)
                    else:
                        self.complete(
                            project_id, slip.id, "failed: worker lease expired, attempts exhausted"
                        )
                        counts["failed"] += 1
            book = self._store.get_book(project_id)
            for slip in list(book.slips.values()):
                if slip.phase != "wake_pending":
                    continue
                if self._deliver(project_id, slip):
                    counts["delivered"] += 1
                else:
                    counts["pending"] += 1
        return counts

    def _requeue(self, project_id: str, slip_id: str) -> None:
        def requeue(book: TaskSlipBook, now: int) -> None:
            slip = book.slips[slip_id]
            slip.lease_expires_at = None
            slip.worker_session_id = None
            slip.transition("queued", now)

        self._store.update(project_id, requeue, keep=slip_id)

    def _deliver(self, project_id: str, slip: TaskSlip) -> bool:
        if self._send_wake is None:
            return False
        message = (
            f"[task {slip.id}] report for parent session {slip.parent_session_id}:\n{slip.result}"
        )
        if not self._send_wake(slip, message):
            return False

        def mark(book: TaskSlipBook, now: int) -> None:
            current = book.slips[slip.id]
            if current.phase == "wake_pending":  # dedupe concurrent dispatch
                current.transition("delivered", now)
                current.delivered_at = now

        self._store.update(project_id, mark, keep=slip.id)
        return True

    def redeliver_unacked(self, project_id: str, slip_id: str) -> None:
        """Parent never acked (e.g. restarted): return slip to wake_pending."""

        def reset(book: TaskSlipBook, now: int) -> None:
            slip = book.slips[slip_id]
            slip.transition("wake_pending", now)
            slip.delivered_at = None

        self._store.update(project_id, reset, keep=slip_id)
