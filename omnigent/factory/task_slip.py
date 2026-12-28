"""Durable helper runs: queue/wake statechart for ticket-as-task Factory.

A HelperRun (internal storage name: slip) is the record that a Lead parent session
delegated one bounded job to a helper and is owed a report. Retry is a new
run linked to the previous run, never a mutated terminal run. Lifecycle:

    queued -> running -> wake_pending -> delivered -> acked
    running --lease expiry--> new queued run (retry, previous_run_id set)
    running --lease expiry, tries exhausted--> wake_pending (fail result)

Result is persisted before any wake is attempted (outbox pattern): the
dispatcher only delivers slips already in ``wake_pending``, dedupes by
slip id, and leaves delivered slips unacked until the Lead incorporates
the report (explicit ack or its next task action, never turn end); delivered
slips older than the redelivery window return to ``wake_pending``.
Restart is a self-loop:
scanners rescan ``wake_pending`` and expired leases from the store.

Storage follows the ``seen.py`` convention: one JSON document per project
in the shared ``preferences`` table, so slice 1 needs no migration. The
document is bounded; terminal acked slips are pruned oldest-first.

Spawn and wake delivery are seams. The server spawn callback creates a
child helper session; without one, slips stay ``queued`` for the Lead to
attach a helper it spawned itself. Without a wake sender, slips stay
``wake_pending`` rather than pretending delivery.
Gated by ``OMNIGENT_FACTORY_TASK_SLIP=1``; off by default.
"""

from __future__ import annotations

import json
import logging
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
TASK_SLIP_VERSION = 2
TASK_SLIPS_MAX = 200
TASK_SLIP_VALUE_MAX_BYTES = 256 * 1024
MAX_ATTEMPTS = 2
DEFAULT_LEASE_SECONDS = 300
REDELIVER_AFTER_SECONDS = 300
COMMENT_WAKE_WINDOW_SECONDS = 60

Phase = Literal["queued", "running", "wake_pending", "delivered", "acked"]

_logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class BoardStage:
    """Snapshot of one existing board stage (stages.py); never a parallel stage list."""

    id: str
    name: str
    instructions: str = ""
    is_complete: bool = False
    is_review: bool = False


# Default board stages, mirroring stages.default_stages(), for callers/tests
# without project settings. Tools always pass the project's real stages.
DEFAULT_BOARD_STAGES: tuple[BoardStage, ...] = (
    BoardStage("open", "Open"),
    BoardStage("in_progress", "Working"),
    BoardStage("review", "Review", is_review=True),
    BoardStage("done", "Done", is_complete=True),
)

# Pre-board-stage slips used invented stages; map them onto default board ids.
_LEGACY_STAGE_IDS = {
    "triage": "open",
    "implement": "in_progress",
    "test": "in_progress",
    "sign-off": "review",
}


def helper_brief_for_stage(stage: BoardStage, brief: str) -> str:
    """Derive helper brief from board stage name + instructions at spawn.

    No stored Preset entity/config: stage is the only configuration.
    """
    instruction = (
        stage.instructions or f"Work the ticket's {stage.name} stage and report evidence."
    )
    return f"[{stage.name} stage] {instruction}\n\n{brief}"


def _stage_snapshot(raw: dict[str, Any]) -> BoardStage:
    stage_id = str(
        raw.get("stage_id")
        or _LEGACY_STAGE_IDS.get(str(raw.get("stage")), raw.get("stage") or "open")
    )
    default = next((x for x in DEFAULT_BOARD_STAGES if x.id == stage_id), None)
    return BoardStage(
        id=stage_id,
        name=str(raw.get("stage_name") or (default.name if default else stage_id)),
        instructions=str(raw.get("stage_instructions") or ""),
        is_complete=bool(raw.get("stage_is_complete", default.is_complete if default else False)),
        is_review=bool(raw.get("stage_is_review", default.is_review if default else False)),
    )


# Legal transitions; anything else is rejected, never coerced.
_TRANSITIONS: dict[str, frozenset[str]] = {
    "queued": frozenset({"running", "wake_pending"}),  # cancel before spawn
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
    task_id: str = ""
    stage_id: str = "open"
    stage_name: str = "Open"
    stage_instructions: str = ""
    stage_is_complete: bool = False
    stage_is_review: bool = False
    skills: list[str] = field(default_factory=list)
    access: Literal["read", "write"] = "read"
    phase: Phase = "queued"
    attempts: int = 0
    attempt_token: int = 0
    worker_session_id: str | None = None
    superseded_worker_ids: list[str] = field(default_factory=list)
    result_kind: str | None = None
    lease_expires_at: int | None = None
    result: str | None = None
    created_at: int = 0
    updated_at: int = 0
    delivered_at: int | None = None
    acked_at: int | None = None
    progress: list[dict[str, Any]] = field(default_factory=list)
    previous_run_id: str | None = None
    # Transient: True only on the object returned by the winning claim.
    claimed: bool = field(default=False, repr=False, compare=False)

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
            "task_id": self.task_id or self.id,
            "stage_id": self.stage_id,
            "stage_name": self.stage_name,
            "stage_instructions": self.stage_instructions,
            "stage_is_complete": self.stage_is_complete,
            "stage_is_review": self.stage_is_review,
            "skills": list(self.skills),
            "access": self.access,
            "phase": self.phase,
            "attempts": self.attempts,
            "attempt_token": self.attempt_token,
            "worker_session_id": self.worker_session_id,
            "superseded_worker_ids": list(self.superseded_worker_ids),
            "result_kind": self.result_kind,
            "lease_expires_at": self.lease_expires_at,
            "result": self.result,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "delivered_at": self.delivered_at,
            "acked_at": self.acked_at,
            "progress": [dict(step) for step in self.progress[-20:]],
            "previous_run_id": self.previous_run_id,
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
                task_id=str(raw.get("task_id") or raw["id"]),
                stage_id=_stage_snapshot(raw).id,
                stage_name=_stage_snapshot(raw).name,
                stage_instructions=_stage_snapshot(raw).instructions,
                stage_is_complete=_stage_snapshot(raw).is_complete,
                stage_is_review=_stage_snapshot(raw).is_review,
                skills=[str(x) for x in raw.get("skills", []) if isinstance(x, str)],
                access="write" if raw.get("access") == "write" else "read",
                phase=raw["phase"],
                attempts=int(raw["attempts"]),
                attempt_token=int(raw.get("attempt_token") or raw["attempts"]),
                worker_session_id=raw.get("worker_session_id"),
                superseded_worker_ids=[
                    str(x) for x in raw.get("superseded_worker_ids", []) if isinstance(x, str)
                ][-10:],
                result_kind=raw.get("result_kind"),
                lease_expires_at=raw.get("lease_expires_at"),
                result=raw.get("result"),
                created_at=int(raw["created_at"]),
                updated_at=int(raw["updated_at"]),
                delivered_at=raw.get("delivered_at"),
                acked_at=raw.get("acked_at"),
                progress=[
                    {
                        "label": str(step.get("label") or "")[:120],
                        "detail": str(step.get("detail") or "")[:500],
                        "at": int(step.get("at") or 0),
                    }
                    for step in raw.get("progress", [])
                    if isinstance(step, dict) and step.get("label")
                ][-20:],
                previous_run_id=raw.get("previous_run_id"),
            )
        except (KeyError, TypeError, ValueError):
            return None
        if slip.phase not in _TRANSITIONS or slip.attempts > MAX_ATTEMPTS:
            return None
        if slip.phase in ("wake_pending", "delivered", "acked") and slip.result is None:
            return None
        return slip


@dataclass
class TaskRecord:
    """Ticket-as-task record; helpers (slips) hang under it, stage is the gate.

    Linked to a board ticket by id when Lead passes task_id=ticket id;
    stored in the preference row, no ticket table change.
    """

    id: str
    project_id: str
    parent_session_id: str
    title: str
    stage_id: str = "open"
    stage_name: str = "Open"
    stage_instructions: str = ""
    stage_is_complete: bool = False
    stage_is_review: bool = False
    # Each step: {"from_stage", "to_stage", "detail"}; legacy rows parse as detail-only.
    evidence: list[dict[str, str]] = field(default_factory=list)
    signoff_sha: str | None = None
    created_at: int = 0
    updated_at: int = 0

    def document(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "project_id": self.project_id,
            "parent_session_id": self.parent_session_id,
            "title": self.title,
            "stage_id": self.stage_id,
            "stage_name": self.stage_name,
            "stage_instructions": self.stage_instructions,
            "stage_is_complete": self.stage_is_complete,
            "stage_is_review": self.stage_is_review,
            "evidence": [dict(step) for step in self.evidence],
            "signoff_sha": self.signoff_sha,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
        }

    @classmethod
    def parse(cls, raw: Any) -> TaskRecord | None:
        if not isinstance(raw, dict):
            return None
        try:
            record = cls(
                id=str(raw["id"]),
                project_id=str(raw["project_id"]),
                parent_session_id=str(raw["parent_session_id"]),
                title=str(raw["title"]),
                stage_id=_stage_snapshot(raw).id,
                stage_name=_stage_snapshot(raw).name,
                stage_instructions=_stage_snapshot(raw).instructions,
                stage_is_complete=_stage_snapshot(raw).is_complete,
                stage_is_review=_stage_snapshot(raw).is_review,
                evidence=[
                    {
                        "from_stage": str(x.get("from_stage", "")),
                        "to_stage": str(x.get("to_stage", "")),
                        "detail": str(x.get("detail", "")),
                    }
                    if isinstance(x, dict)
                    else {"from_stage": "", "to_stage": "", "detail": str(x)}
                    for x in raw.get("evidence", [])
                    if isinstance(x, (dict, str))
                ],
                signoff_sha=raw.get("signoff_sha"),
                created_at=int(raw["created_at"]),
                updated_at=int(raw["updated_at"]),
            )
        except (KeyError, TypeError, ValueError):
            return None
        return record


@dataclass
class TaskSlipBook:
    """All slips for one project, as stored in its preference row."""

    slips: dict[str, TaskSlip] = field(default_factory=dict)
    tasks: dict[str, TaskRecord] = field(default_factory=dict)
    comment_wakes: dict[str, dict[str, int]] = field(default_factory=dict)

    @classmethod
    def parse(cls, raw: str | None) -> TaskSlipBook:
        try:
            value = json.loads(raw) if raw else {}
        except ValueError:
            value = {}
        if not isinstance(value, dict) or value.get("v") not in (1, TASK_SLIP_VERSION):
            return cls()
        slips = {}
        for item in value.get("slips", []):
            slip = TaskSlip.parse(item)
            if slip is not None:
                slips[slip.id] = slip
        tasks = {}
        for item in value.get("tasks", []):
            record = TaskRecord.parse(item)
            if record is not None:
                tasks[record.id] = record
        # v1 slips predate task records: synthesize one task per slip.
        for slip in slips.values():
            tasks.setdefault(
                slip.task_id,
                TaskRecord(
                    id=slip.task_id,
                    project_id=slip.project_id,
                    parent_session_id=slip.parent_session_id,
                    title=slip.brief[:120],
                    stage_id=slip.stage_id,
                    stage_name=slip.stage_name,
                    stage_instructions=slip.stage_instructions,
                    stage_is_complete=slip.stage_is_complete,
                    stage_is_review=slip.stage_is_review,
                    created_at=slip.created_at,
                    updated_at=slip.updated_at,
                ),
            )
        comment_wakes = {
            str(ticket_id): {
                "cursor": int(state.get("cursor") or 0),
                "last_wake_at": int(state.get("last_wake_at") or 0),
                "coalesced": int(state.get("coalesced") or 0),
            }
            for ticket_id, state in (value.get("comment_wakes") or {}).items()
            if isinstance(state, dict)
        }
        return cls(slips=slips, tasks=tasks, comment_wakes=comment_wakes)

    def serialized(self) -> str:
        return json.dumps(
            {
                "v": TASK_SLIP_VERSION,
                "tasks": [t.document() for t in self.tasks.values()],
                "slips": [s.document() for s in self.slips.values()],
                "comment_wakes": self.comment_wakes,
            },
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
        access: Literal["read", "write"] | None = None,
        task_id: str | None = None,
        title: str | None = None,
        stage: BoardStage | None = None,
        skills: list[str] | None = None,
        max_helpers: int | None = None,
    ) -> TaskSlip:
        """Write task + slip first, then spawn; spawn failure fails with result.

        Without a spawn seam the slip stays queued for ``attach_worker``
        (the Lead spawns the helper session, then attaches it).
        """
        stage = stage or DEFAULT_BOARD_STAGES[0]
        slip = TaskSlip(
            id=uuid.uuid4().hex,
            project_id=project_id,
            parent_session_id=parent_session_id,
            brief=helper_brief_for_stage(stage, brief),
            task_id=task_id or uuid.uuid4().hex,
            stage_id=stage.id,
            stage_name=stage.name,
            stage_instructions=stage.instructions,
            stage_is_complete=stage.is_complete,
            stage_is_review=stage.is_review,
            skills=list(skills) if skills is not None else [],
            access=access or "read",
        )

        def add(book: TaskSlipBook, now: int) -> TaskSlip:
            if max_helpers is not None:
                active = sum(
                    1
                    for other in book.slips.values()
                    if other.parent_session_id == parent_session_id
                    and other.phase in ("queued", "running")
                )
                if active >= max_helpers:
                    raise TaskSlipError(f"helper limit {max_helpers} reached")
            slip.created_at = slip.updated_at = now
            book.tasks.setdefault(
                slip.task_id,
                TaskRecord(
                    id=slip.task_id,
                    project_id=project_id,
                    parent_session_id=parent_session_id,
                    title=(title or brief)[:120],
                    stage_id=stage.id,
                    stage_name=stage.name,
                    stage_instructions=stage.instructions,
                    stage_is_complete=stage.is_complete,
                    stage_is_review=stage.is_review,
                    created_at=now,
                    updated_at=now,
                ),
            )
            book.slips[slip.id] = slip
            return slip

        self._store.update(project_id, add, keep=slip.id)
        if self._spawn is not None:
            self._claim_and_spawn(project_id, slip.id)
        return self._get(project_id, slip.id)

    def attach_worker(
        self,
        project_id: str,
        slip_id: str,
        worker_session_id: str,
        *,
        parent_session_id: str | None = None,
    ) -> TaskSlip:
        """Record the helper session the Lead spawned; starts the lease.

        When *parent_session_id* is given (tool calls), only the Lead
        parent that owns the run may attach; checked inside the write
        so a concurrent change cannot slip past a snapshot read.
        """

        def attach(book: TaskSlipBook, now: int) -> TaskSlip:
            slip = book.slips[slip_id]
            if parent_session_id is not None and slip.parent_session_id != parent_session_id:
                raise TaskSlipError("only the Lead parent can attach a helper to this run")
            if slip.phase == "queued":
                slip.attempts += 1
                slip.attempt_token += 1
                slip.transition("running", now)
            elif slip.phase != "running":
                raise TaskSlipError(f"cannot attach worker to {slip.phase} slip")
            elif slip.worker_session_id and slip.worker_session_id != worker_session_id:
                # Replacement attempt fences the previous helper session.
                slip.superseded_worker_ids = [
                    *slip.superseded_worker_ids,
                    slip.worker_session_id,
                ][-10:]
                slip.attempt_token += 1
            slip.worker_session_id = worker_session_id
            slip.lease_expires_at = now + self._lease_seconds
            slip.updated_at = now
            return slip

        return self._store.update(project_id, attach, keep=slip_id)

    def complete_by_worker(
        self, project_id: str, worker_session_id: str, result: str
    ) -> TaskSlip | None:
        """Completion hook: helper end/fail saves result before wake."""
        book = self._store.get_book(project_id)
        for slip in book.slips.values():
            if slip.worker_session_id == worker_session_id and slip.phase == "running":
                return self.complete(project_id, slip.id, result, attempt_token=slip.attempt_token)
            if worker_session_id in slip.superseded_worker_ids:
                raise TaskSlipError(
                    f"stale helper run for slip {slip.id}: superseded, result rejected"
                )
            if slip.worker_session_id == worker_session_id and slip.phase != "running":
                raise TaskSlipError(
                    f"helper already {slip.result_kind or slip.phase}; "
                    f"completion rejected: {slip.result}"
                )
        return None

    def get_record(self, project_id: str, task_id: str) -> TaskRecord | None:
        return self._store.get_book(project_id).tasks.get(task_id)

    def advance_stage(
        self,
        project_id: str,
        task_id: str,
        evidence: str,
        *,
        stages: tuple[BoardStage, ...] = DEFAULT_BOARD_STAGES,
        actor_kind: Literal["lead", "helper", "human"] = "lead",
        sha: str | None = None,
    ) -> TaskRecord:
        """Record evidence moving ticket to next board stage.

        Board stages are canonical: *stages* is the project's ordered board
        stage list. Leaving the review stage is human approval on exact SHA;
        agent actors are refused. Caller moves the board ticket itself via
        the existing ticket mechanism; this records the evidence/intent
        linked by ticket id, never a second stage truth.
        """
        if not evidence.strip():
            raise TaskSlipError("stage advance needs evidence")

        def advance(book: TaskSlipBook, now: int) -> TaskRecord:
            record = book.tasks.get(task_id)
            if record is None:
                raise TaskSlipError(f"ticket {task_id} not found")
            ids = [stage.id for stage in stages]
            if record.stage_id not in ids:
                raise TaskSlipError(f"ticket stage {record.stage_id!r} is not a board stage")
            index = ids.index(record.stage_id)
            current = stages[index]
            if current.is_complete or index >= len(stages) - 1:
                raise TaskSlipError("ticket already in an end stage")
            nxt = stages[index + 1]
            if current.is_review:
                if actor_kind != "human":
                    raise TaskSlipError("review approval needs a human; helpers never approve")
                if not sha:
                    raise TaskSlipError("approval needs the exact SHA")
                record.signoff_sha = sha
            record.evidence.append(
                {"from_stage": current.id, "to_stage": nxt.id, "detail": evidence}
            )
            record.stage_id, record.stage_name = nxt.id, nxt.name
            record.stage_instructions = nxt.instructions
            record.stage_is_complete, record.stage_is_review = nxt.is_complete, nxt.is_review
            record.updated_at = now
            for slip in book.slips.values():
                if slip.task_id == task_id and slip.phase in ("queued", "running"):
                    # Stage moved under a live helper: supersede it with a
                    # clear result/wake instead of stale brief continuing.
                    if slip.worker_session_id:
                        slip.superseded_worker_ids = [
                            *slip.superseded_worker_ids,
                            slip.worker_session_id,
                        ][-10:]
                    slip.attempt_token += 1
                    slip.result = (
                        f"superseded: ticket stage advanced {current.id} -> {nxt.id}; "
                        "helper brief is stale, spawn a fresh helper for the new stage"
                    )
                    slip.result_kind = "superseded"
                    slip.lease_expires_at = None
                    slip.transition("wake_pending", now)
            return record

        return self._store.update(project_id, advance)

    def task_list(
        self, project_id: str, *, parent_session_id: str | None = None
    ) -> list[dict[str, Any]]:
        """Ticket-task rows + detail timeline, Muse/Duet task shape.

        Row: title, stage chip, one-line status, helper count, updated time.
        Detail: timeline grouped MAIN (Lead stage/evidence steps) then one
        group per helper with its phase steps.
        """
        book = self._store.get_book(project_id)
        rows = []
        records = [
            record
            for record in book.tasks.values()
            if parent_session_id is None or record.parent_session_id == parent_session_id
        ]
        for record in sorted(records, key=lambda r: -r.updated_at):
            slips = sorted(
                (
                    s
                    for s in book.slips.values()
                    if s.task_id == record.id
                    and (parent_session_id is None or s.parent_session_id == parent_session_id)
                ),
                key=lambda s: s.created_at,
            )
            helpers = [s.document() for s in slips]
            running = [s for s in slips if s.phase in ("queued", "running")]
            waiting = [s for s in slips if s.phase in ("wake_pending", "delivered")]
            if record.stage_is_complete:
                status = "Done"
            elif record.stage_is_review:
                status = "Ready for approval"
            elif waiting:
                status = "Ready for review"
            elif running:
                latest = running[-1].progress[-1]["label"] if running[-1].progress else ""
                status = f"{record.stage_name} running" + (f" · {latest}" if latest else "")
            else:
                status = record.stage_name
            timeline = [
                {
                    "group": "MAIN",
                    "steps": [
                        {
                            "label": (
                                f"Stage: {step['from_stage']} -> {step['to_stage']}"
                                if step["from_stage"]
                                else f"Stage: {record.stage_name}"
                            ),
                            "detail": step["detail"],
                        }
                        for step in record.evidence
                    ]
                    or [{"label": f"Stage: {record.stage_name}", "detail": record.title}],
                }
            ]
            for index, slip in enumerate(slips, start=1):
                steps = [
                    {
                        "label": f"{slip.stage_name} helper run spawned"
                        + (" (retry)" if slip.previous_run_id else ""),
                        "detail": slip.brief,
                    }
                ]
                if slip.worker_session_id:
                    steps.append({"label": "Helper running", "detail": slip.worker_session_id})
                steps.extend(
                    {"label": step["label"], "detail": step["detail"]} for step in slip.progress
                )
                if slip.result:
                    steps.append({"label": "Report saved", "detail": slip.result})
                if slip.acked_at:
                    steps.append({"label": "Report delivered", "detail": slip.id})
                timeline.append({"group": f"HELPER {index:02d}", "steps": steps})
            rows.append(
                {
                    **record.document(),
                    "stage_chip": record.stage_name,
                    "status_line": status,
                    "helper_count": len(helpers),
                    "helpers": helpers,
                    "timeline": timeline,
                }
            )
        return rows

    def _get(self, project_id: str, slip_id: str) -> TaskSlip:
        slip = self._store.get_book(project_id).slips.get(slip_id)
        if slip is None:
            raise TaskSlipError(f"task slip {slip_id} not found")
        return slip

    def claim_for_spawn(self, project_id: str, slip_id: str) -> TaskSlip:
        """Claim a queued slip for one spawn attempt; lease starts now."""

        def claim(book: TaskSlipBook, now: int) -> TaskSlip:
            slip = book.slips[slip_id]
            slip.claimed = False
            if slip.phase != "queued":
                # Another dispatcher claimed (or finished) it after our
                # snapshot read: no-op, caller must not spawn a duplicate.
                return slip
            if slip.attempts >= MAX_ATTEMPTS:
                raise TaskSlipError("task slip attempts exhausted")
            slip.attempts += 1
            slip.attempt_token += 1
            slip.lease_expires_at = now + self._lease_seconds
            slip.transition("running", now)
            slip.claimed = True
            return slip

        return self._store.update(project_id, claim, keep=slip_id)

    def release_claim(self, project_id: str, slip_id: str) -> TaskSlip:
        """Claimed but no server spawn available: back to queued for attach.

        Not a retry: same run, try count restored so attach does not
        burn the bounded tries.
        """

        def release(book: TaskSlipBook, now: int) -> None:
            slip = book.slips[slip_id]
            if slip.phase != "running" or slip.worker_session_id is not None:
                return  # Changed under us: never release another claim.
            slip.attempts = max(0, slip.attempts - 1)
            slip.attempt_token += 1
            slip.lease_expires_at = None
            slip.worker_session_id = None
            slip.transition("queued", now)

        self._store.update(project_id, release, keep=slip_id)
        return self._get(project_id, slip_id)

    def fail_spawn(self, project_id: str, slip_id: str, reason: str) -> TaskSlip:
        """Spawn attempt failed: save fail result so the parent still wakes."""
        return self.complete(project_id, slip_id, f"failed: {reason}", result_kind="failed")

    def _claim_and_spawn(self, project_id: str, slip_id: str) -> None:
        slip = self.claim_for_spawn(project_id, slip_id)
        if not slip.claimed:
            return
        worker = self._spawn(slip) if self._spawn is not None else None
        if worker is None:
            self.fail_spawn(project_id, slip_id, "no worker session could be spawned")
            return
        self.attach_worker(project_id, slip_id, worker, parent_session_id=slip.parent_session_id)

    def expire_leases(self, now: int | None = None) -> dict[str, Any]:
        """Expire running leases: new linked run for respawn, or fail-with-result.

        Returns counts plus requeued slips so an async caller (the
        notifications dispatcher) can respawn helpers itself. Each
        candidate is rechecked inside its write: a helper that completed
        after the snapshot read keeps its terminal result. One project's
        store failure never blocks the others.
        """
        now = now_epoch() if now is None else now
        counts: dict[str, Any] = {"retried": 0, "failed": 0, "requeued": []}
        for project_id in self._store.list_project_ids():
            try:
                book = self._store.get_book(project_id)
            except Exception:
                _logger.exception("Task slip lease scan failed for project %s", project_id)
                continue
            for slip in list(book.slips.values()):
                if (
                    slip.phase == "running"
                    and slip.lease_expires_at is not None
                    and slip.lease_expires_at <= now
                ):
                    try:
                        outcome = self._expire_one(project_id, slip.id, now)
                    except Exception:
                        _logger.exception("Task slip lease expiry failed for slip %s", slip.id)
                        continue
                    if outcome is None:
                        continue
                    kind, retry = outcome
                    counts[kind] += 1
                    if retry is not None:
                        counts["requeued"].append(retry)
        return counts

    def _expire_one(
        self, project_id: str, slip_id: str, now: int
    ) -> tuple[str, TaskSlip | None] | None:
        """Expire one lease atomically; None when it changed under us."""

        def expire(book: TaskSlipBook, write_now: int) -> tuple[str, TaskSlip | None] | None:
            old = book.slips.get(slip_id)
            if (
                old is None
                or old.phase != "running"
                or old.lease_expires_at is None
                or old.lease_expires_at > now
            ):
                return None  # Completed/heartbeated after snapshot: preserve.
            if old.attempts >= MAX_ATTEMPTS:
                old.result = "failed: worker lease expired, attempts exhausted"
                old.result_kind = "failed"
                old.lease_expires_at = None
                old.transition("wake_pending", write_now)
                return ("failed", None)
            return ("retried", self._open_retry_run(book, old, write_now))

        return self._store.update(project_id, expire)

    def heartbeat(
        self, project_id: str, slip_id: str, *, attempt_token: int | None = None
    ) -> None:
        def beat(book: TaskSlipBook, now: int) -> None:
            slip = book.slips[slip_id]
            if attempt_token is not None and attempt_token != slip.attempt_token:
                raise TaskSlipError(f"stale helper run for slip {slip_id}: heartbeat rejected")
            if slip.phase != "running":
                raise TaskSlipError(f"heartbeat for {slip.phase} slip")
            slip.lease_expires_at = now + self._lease_seconds
            slip.updated_at = now

        self._store.update(project_id, beat, keep=slip_id)

    def complete(
        self,
        project_id: str,
        slip_id: str,
        result: str,
        *,
        attempt_token: int | None = None,
        result_kind: str = "completed",
    ) -> TaskSlip:
        """Persist result and enter wake_pending in one write (outbox).

        One terminal winner: a cancelled/superseded slip rejects a later
        completion clearly; a completed slip keeps its first result so
        turn-end after explicit task_complete stays a no-op.
        """

        def finish(book: TaskSlipBook, now: int) -> TaskSlip:
            slip = book.slips[slip_id]
            if attempt_token is not None and attempt_token != slip.attempt_token:
                raise TaskSlipError(
                    f"stale helper run for slip {slip_id}: result rejected, "
                    f"current attempt token is {slip.attempt_token}"
                )
            if slip.phase in ("wake_pending", "delivered", "acked"):
                if slip.result_kind in ("cancelled", "superseded") and result_kind == "completed":
                    raise TaskSlipError(
                        f"helper already {slip.result_kind}; completion rejected: {slip.result}"
                    )
                return slip
            slip.result = result
            slip.result_kind = result_kind
            slip.lease_expires_at = None
            slip.transition("wake_pending", now)
            return slip

        return self._store.update(project_id, finish, keep=slip_id)

    def get_slip(self, project_id: str, slip_id: str) -> TaskSlip:
        return self._get(project_id, slip_id)

    def record_progress(
        self,
        project_id: str,
        slip_id: str,
        label: str,
        detail: str = "",
        *,
        attempt_token: int | None = None,
    ) -> TaskSlip:
        """Append one bounded progress step; also extends the helper lease."""

        def record(book: TaskSlipBook, now: int) -> TaskSlip:
            slip = book.slips[slip_id]
            if attempt_token is not None and attempt_token != slip.attempt_token:
                raise TaskSlipError(f"stale helper run for slip {slip_id}: progress rejected")
            if slip.phase not in ("queued", "running"):
                raise TaskSlipError(
                    f"progress rejected: helper already {slip.result_kind or slip.phase}"
                )
            slip.progress = [
                *slip.progress,
                {"label": label[:120], "detail": detail[:500], "at": now},
            ][-20:]
            if slip.phase == "running":
                slip.lease_expires_at = now + self._lease_seconds
            slip.updated_at = now
            return slip

        return self._store.update(project_id, record, keep=slip_id)

    def progress_by_worker(
        self, project_id: str, worker_session_id: str, label: str, detail: str = ""
    ) -> TaskSlip | None:
        book = self._store.get_book(project_id)
        for slip in book.slips.values():
            if slip.worker_session_id == worker_session_id and slip.phase == "running":
                return self.record_progress(
                    project_id, slip.id, label, detail, attempt_token=slip.attempt_token
                )
            if worker_session_id in slip.superseded_worker_ids:
                raise TaskSlipError(
                    f"stale helper run for slip {slip.id}: superseded, progress rejected"
                )
            if slip.worker_session_id == worker_session_id and slip.phase != "running":
                raise TaskSlipError(
                    f"progress rejected: helper already {slip.result_kind or slip.phase}"
                )
        return None

    def require_lead_helper(
        self, project_id: str, slip_id: str, parent_session_id: str
    ) -> TaskSlip:
        """Return a running helper slip only to its Lead parent session."""
        slip = self._get(project_id, slip_id)
        if slip.parent_session_id != parent_session_id:
            raise TaskSlipError("only the Lead parent can steer or cancel this helper")
        if slip.phase not in ("queued", "running"):
            raise TaskSlipError(
                f"helper already {slip.result_kind or slip.phase}, not running: {slip.result}"
            )
        return slip

    def record_steer(
        self, project_id: str, slip_id: str, parent_session_id: str, message: str
    ) -> TaskSlip:
        self.require_lead_helper(project_id, slip_id, parent_session_id)
        return self.record_progress(project_id, slip_id, "Lead steer", message)

    def cancel(
        self, project_id: str, slip_id: str, parent_session_id: str, reason: str = ""
    ) -> TaskSlip:
        """Cancel queued/running helper; cancelled result still wakes Lead."""
        self.require_lead_helper(project_id, slip_id, parent_session_id)
        detail = reason.strip() or "cancelled by Lead"
        self.record_progress(project_id, slip_id, "Cancelled", detail)
        return self.complete(project_id, slip_id, f"cancelled: {detail}", result_kind="cancelled")

    def lead_parent_for_ticket(self, project_id: str, ticket_id: str) -> str | None:
        book = self._store.get_book(project_id)
        record = book.tasks.get(ticket_id)
        if record is not None:
            return record.parent_session_id
        slips = [s for s in book.slips.values() if s.task_id == ticket_id]
        return slips[-1].parent_session_id if slips else None

    def helper_summary(self, project_id: str, ticket_ids: list[str]) -> dict[str, dict[str, Any]]:
        """Board-card helper counts/status per ticket, one bounded store read."""
        wanted = set(ticket_ids)
        summary: dict[str, dict[str, Any]] = {}
        for slip in self._store.get_book(project_id).slips.values():
            if slip.task_id not in wanted:
                continue
            row = summary.setdefault(
                slip.task_id,
                {"total": 0, "running": 0, "waiting": 0, "done": 0, "latest": ""},
            )
            row["total"] += 1
            if slip.phase in ("queued", "running"):
                row["running"] += 1
            elif slip.phase in ("wake_pending", "delivered"):
                row["waiting"] += 1
            else:
                row["done"] += 1
            if slip.progress:
                row["latest"] = slip.progress[-1]["label"]
        return summary

    def ack_delivered_for_parent(self, project_id: str, parent_session_id: str) -> int:
        """Lead incorporation signal: ack its delivered-unacked reports.

        Called on the Lead's next task action (explicit helper_ack acks
        one report). Turn end never acks: the ending turn may have
        started before a queued wake, so acking there could lose a
        report the Lead never saw. Delivery alone never acks either;
        unacked reports redeliver after the window.
        """

        def acknowledge(book: TaskSlipBook, now: int) -> int:
            count = 0
            for slip in book.slips.values():
                if slip.parent_session_id == parent_session_id and slip.phase == "delivered":
                    slip.transition("acked", now)
                    slip.acked_at = now
                    count += 1
            return count

        return self._store.update(project_id, acknowledge)

    def claim_comment_wake(
        self, project_id: str, ticket_id: str, position: int, *, now: int | None = None
    ) -> bool:
        """Coalesce ticket comment wakes to Lead by cursor + window.

        Same event position never wakes twice; bursts inside the window
        coalesce into the first wake (its text tells Lead to check the
        ticket for latest comments).
        """
        now = now_epoch() if now is None else now

        def claim(book: TaskSlipBook, _now: int) -> bool:
            state = book.comment_wakes.setdefault(
                ticket_id, {"cursor": 0, "last_wake_at": 0, "coalesced": 0}
            )
            if position <= state["cursor"]:
                return False
            state["cursor"] = position
            if now - state["last_wake_at"] < COMMENT_WAKE_WINDOW_SECONDS:
                state["coalesced"] += 1
                return False
            state["last_wake_at"] = now
            state["coalesced"] = 0
            return True

        return self._store.update(project_id, claim)

    def ack(
        self, project_id: str, slip_id: str, *, parent_session_id: str | None = None
    ) -> TaskSlip:
        def acknowledge(book: TaskSlipBook, now: int) -> TaskSlip:
            slip = book.slips[slip_id]
            if parent_session_id is not None and slip.parent_session_id != parent_session_id:
                raise TaskSlipError("only the Lead parent can ack this helper report")
            if slip.phase == "acked":
                return slip
            slip.transition("acked", now)  # illegal unless delivered
            slip.acked_at = now
            return slip

        return self._store.update(project_id, acknowledge, keep=slip_id)

    def prepare_wake_pass(self, now: int | None = None) -> dict[str, int]:
        """Production dispatcher pre-step: redeliver stale, settle retried.

        Delivered-but-unacked slips older than the redelivery window
        return to ``wake_pending`` (Lead crash mid-turn / lost wake), so
        the dispatcher's pending-wake delivery resends them under the
        same stable wake id. Internal ``retried`` markers are acked
        without waking Lead; the linked new run owes the report. Each
        project is one write rechecking current phase, so a report acked
        after any snapshot read is never resurrected, and one project's
        failure never blocks the others.
        """
        scan_now = now_epoch() if now is None else now
        counts = {"redelivered": 0, "settled_retried": 0}
        for project_id in self._store.list_project_ids():

            def prepare(book: TaskSlipBook, write_now: int) -> dict[str, int]:
                done = {"redelivered": 0, "settled_retried": 0}
                for slip in book.slips.values():
                    if (
                        slip.phase == "delivered"
                        and slip.delivered_at is not None
                        and scan_now - slip.delivered_at >= REDELIVER_AFTER_SECONDS
                    ):
                        slip.transition("wake_pending", write_now)
                        slip.delivered_at = None
                        done["redelivered"] += 1
                    elif slip.phase == "wake_pending" and slip.result_kind == "retried":
                        slip.transition("delivered", write_now)
                        slip.delivered_at = write_now
                        slip.transition("acked", write_now)
                        slip.acked_at = write_now
                        done["settled_retried"] += 1
                return done

            try:
                done = self._store.update(project_id, prepare)
            except Exception:
                _logger.exception("Task slip wake preparation failed for project %s", project_id)
                continue
            counts["redelivered"] += done["redelivered"]
            counts["settled_retried"] += done["settled_retried"]
        return counts

    def scan_once(self, now: int | None = None) -> dict[str, int]:
        """One dispatcher pass: expire leases, deliver pending wakes.

        Safe to run after restart and repeatedly: delivery dedupes by slip
        id/phase; delivered slips stay unacked until Lead incorporation,
        and delivered slips older than the redelivery window are resent.
        """
        expired = self.expire_leases(now)
        counts = {
            "retried": expired["retried"],
            "failed": expired["failed"],
            "delivered": 0,
            "pending": 0,
        }
        if self._spawn is not None:
            for slip in expired["requeued"]:
                self._claim_and_spawn(slip.project_id, slip.id)
        # Without a spawn seam requeued slips stay queued for attach/respawn.
        self.prepare_wake_pass(now)
        for slip in self.pending_wakes():
            if self._deliver(slip.project_id, slip):
                counts["delivered"] += 1
            else:
                counts["pending"] += 1
        return counts

    def _open_retry_run(self, book: TaskSlipBook, old: TaskSlip, now: int) -> TaskSlip:
        """Close *old* as retried and open its linked replacement in *book*."""
        if old.worker_session_id:
            old.superseded_worker_ids = [
                *old.superseded_worker_ids,
                old.worker_session_id,
            ][-10:]
        old.attempt_token += 1
        old.result = "retried: helper lease expired, new helper run opened"
        old.result_kind = "retried"
        old.lease_expires_at = None
        old.transition("wake_pending", now)
        run = TaskSlip(
            id=uuid.uuid4().hex,
            project_id=old.project_id,
            parent_session_id=old.parent_session_id,
            brief=old.brief,
            task_id=old.task_id,
            stage_id=old.stage_id,
            stage_name=old.stage_name,
            stage_instructions=old.stage_instructions,
            stage_is_complete=old.stage_is_complete,
            stage_is_review=old.stage_is_review,
            skills=list(old.skills),
            access=old.access,
            attempts=old.attempts,
            superseded_worker_ids=list(old.superseded_worker_ids),
            created_at=now,
            updated_at=now,
            previous_run_id=old.id,
        )
        book.slips[run.id] = run
        return run

    def _retry_run(self, project_id: str, slip_id: str) -> TaskSlip:
        """Lease expired: close this run, open a new run linked to it."""

        def retry(book: TaskSlipBook, now: int) -> TaskSlip:
            old = book.slips[slip_id]
            if old.phase != "running":
                raise TaskSlipError(f"cannot retry {old.phase} slip")
            return self._open_retry_run(book, old, now)

        return self._store.update(project_id, retry)

    def _requeue(self, project_id: str, slip_id: str) -> None:
        def requeue(book: TaskSlipBook, now: int) -> None:
            slip = book.slips[slip_id]
            if slip.worker_session_id:
                slip.superseded_worker_ids = [
                    *slip.superseded_worker_ids,
                    slip.worker_session_id,
                ][-10:]
            slip.attempt_token += 1
            slip.lease_expires_at = None
            slip.worker_session_id = None
            slip.transition("queued", now)

        self._store.update(project_id, requeue, keep=slip_id)

    def _deliver(self, project_id: str, slip: TaskSlip) -> bool:
        if self._send_wake is None:
            return False
        message = (
            f"[ticket {slip.task_id} stage {slip.stage_name} helper {slip.id}] "
            f"report for parent session {slip.parent_session_id}:\n{slip.result}"
        )
        if not self._send_wake(slip, message):
            return False

        self.mark_delivered(project_id, slip.id)
        return True

    def pending_wakes(self) -> list[TaskSlip]:
        """Slips awaiting wake delivery, across projects (dispatcher work list)."""
        wakes = []
        for project_id in self._store.list_project_ids():
            try:
                book = self._store.get_book(project_id)
            except Exception:
                _logger.exception("Task slip wake scan failed for project %s", project_id)
                continue
            wakes.extend(
                slip
                for slip in book.slips.values()
                if slip.phase == "wake_pending" and slip.result_kind != "retried"
            )
        return wakes

    def mark_delivered(self, project_id: str, slip_id: str) -> None:
        def mark(book: TaskSlipBook, now: int) -> None:
            slip = book.slips[slip_id]
            if slip.phase == "wake_pending":
                slip.transition("delivered", now)
                slip.delivered_at = now

        self._store.update(project_id, mark, keep=slip_id)

    def redeliver_unacked(self, project_id: str, slip_id: str) -> None:
        """Parent never acked (e.g. restarted): return slip to wake_pending."""

        def reset(book: TaskSlipBook, now: int) -> None:
            slip = book.slips[slip_id]
            if slip.phase != "delivered":
                return  # Acked/changed after snapshot read: no-op.
            slip.transition("wake_pending", now)
            slip.delivered_at = None

        self._store.update(project_id, reset, keep=slip_id)


# User-facing name: Helper is the child agent, HelperRun is one bounded
# job under a ticket; retry is a new run linked to the previous run.
# Internal storage keeps legacy slip names/key for thin-fork compatibility.
HelperRun = TaskSlip
HelperRunError = TaskSlipError
HelperRunBook = TaskSlipBook
HelperRunService = TaskSlipService
# Legacy aliases (previous user-facing name).
HelperAttempt = TaskSlip
HelperAttemptError = TaskSlipError
HelperAttemptBook = TaskSlipBook
HelperAttemptService = TaskSlipService
