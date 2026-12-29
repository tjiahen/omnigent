"""Warm role sandboxes with one nested ticket agent at a time, plus a result mailbox.

Speed-first alternative to spawning a cold helper per ticket: a role keeps its
sandbox warm between tickets, and each ticket runs as a nested agent inside that
sandbox with its own worktree, branch and brief. Only the report-back guarantee
is borrowed from the task-attempt design: a result is saved to a durable mailbox
before any wake is delivered, and an unacked report is redelivered, never dropped.

This module is the pool/mailbox/KPI core only. It does not launch sandboxes or
sessions: the caller claims a slot, launches the nested agent through the
existing session seams, binds its session id, and reports completion back here.
Nothing here runs on a hot path while the feature is off, because nothing calls
it yet; wiring it into dispatch belongs behind the ``factory`` flag.

Pollution and crash rules, deliberately strict for v0:

- One ticket per slot at a time. Parallel tickets for one role need more slots.
- Every claim bumps the slot generation. A completion carrying an old generation
  is fenced out, so a stale nested agent cannot report into a reused sandbox.
- A crashed or polluted slot is retired, never returned to the pool. Its ticket
  still gets a mailbox report, so the parent learns about the crash.
- Worktrees and branches are per ticket, so a reused sandbox never shares a
  working tree between tickets. Files outside the worktree can still leak
  between tickets; that is the known shared-sandbox risk this design measures.
"""

from __future__ import annotations

import json
import re
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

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
from omnigent.errors import ErrorCode, OmnigentError

POOL_KEY_PREFIX = "factory_role_warm_pool:"
POOL_VERSION = 1
POOL_VALUE_MAX_BYTES = 256 * 1024
#: Invented v0 default, not measured: slots one role may keep warm at once.
DEFAULT_MAX_SLOTS_PER_ROLE = 2
#: Seconds before an unacked mailbox report is offered for redelivery.
REDELIVER_AFTER_SECONDS = 300
#: Seconds unacked before a report counts as lost in the KPI snapshot.
LOST_AFTER_SECONDS = 3600

_UNSAFE = re.compile(r"[^A-Za-z0-9._-]+")


def pool_key(project_id: str) -> str:
    return f"{POOL_KEY_PREFIX}{project_id}"


def ticket_branch(ticket_id: str) -> str:
    """The branch one ticket's nested agent works on, inside any slot."""
    return f"ticket/{_UNSAFE.sub('-', ticket_id).strip('-') or 'ticket'}"


def ticket_worktree(ticket_id: str) -> str:
    """The worktree path, relative to the sandbox workspace, for one ticket."""
    return f".worktrees/{_UNSAFE.sub('-', ticket_id).strip('-') or 'ticket'}"


@dataclass
class WarmSlot:
    """One role sandbox kept warm between tickets."""

    slot_id: str
    role_id: str
    sandbox_id: str | None = None
    state: str = "warm"  # warm | busy | dead
    generation: int = 0
    ticket_id: str | None = None
    parent_session_id: str | None = None
    nested_agent_id: str | None = None
    claimed_at: int = 0
    last_used_at: int = 0

    def document(self) -> dict[str, Any]:
        return vars(self).copy()

    @classmethod
    def parse(cls, value: Any) -> WarmSlot | None:
        if not isinstance(value, dict) or not value.get("slot_id") or not value.get("role_id"):
            return None
        slot = cls(slot_id=str(value["slot_id"]), role_id=str(value["role_id"]))
        for name in (
            "sandbox_id",
            "state",
            "ticket_id",
            "parent_session_id",
            "nested_agent_id",
        ):
            if isinstance(value.get(name), str):
                setattr(slot, name, value[name])
        for name in ("generation", "claimed_at", "last_used_at"):
            if type(value.get(name)) is int:
                setattr(slot, name, value[name])
        if slot.state not in ("warm", "busy", "dead"):
            slot.state = "dead"
        return slot


@dataclass
class MailboxEntry:
    """One durable ticket report, saved before any wake is delivered."""

    entry_id: str
    ticket_id: str
    role_id: str
    parent_session_id: str
    result_kind: str  # completed | crashed | polluted
    result: str
    created_at: int
    delivered_at: int | None = None
    acked_at: int | None = None
    deliveries: int = 0

    def document(self) -> dict[str, Any]:
        return vars(self).copy()

    @classmethod
    def parse(cls, value: Any) -> MailboxEntry | None:
        if not isinstance(value, dict):
            return None
        required = ("entry_id", "ticket_id", "role_id", "parent_session_id", "result_kind")
        if any(not isinstance(value.get(name), str) for name in required):
            return None
        entry = cls(
            entry_id=value["entry_id"],
            ticket_id=value["ticket_id"],
            role_id=value["role_id"],
            parent_session_id=value["parent_session_id"],
            result_kind=value["result_kind"],
            result=value["result"] if isinstance(value.get("result"), str) else "",
            created_at=value["created_at"] if type(value.get("created_at")) is int else 0,
        )
        for name in ("delivered_at", "acked_at"):
            if type(value.get(name)) is int:
                setattr(entry, name, value[name])
        if type(value.get("deliveries")) is int:
            entry.deliveries = value["deliveries"]
        return entry


@dataclass
class KpiCounters:
    """Counters for comparing this design with cold per-ticket helpers.

    ``turns``, ``tokens`` and ``defects`` are reported by the caller; the rest
    are counted here. ``lost_reports`` is derived at snapshot time from unacked
    mailbox age, so it can go back down when a late ack arrives.
    """

    cold_starts: int = 0
    warm_hits: int = 0
    claims: int = 0
    helpers: int = 0
    turns: int = 0
    tokens: int = 0
    wall_time_ms: int = 0
    completed: int = 0
    crashes: int = 0
    wakes: int = 0
    human_nudges: int = 0
    defects: int = 0

    def document(self) -> dict[str, Any]:
        return vars(self).copy()

    @classmethod
    def parse(cls, value: Any) -> KpiCounters:
        counters = cls()
        if isinstance(value, dict):
            for name in vars(counters):
                if type(value.get(name)) is int:
                    setattr(counters, name, value[name])
        return counters


@dataclass(frozen=True)
class Assignment:
    """What a claim hands the caller to launch one nested ticket agent."""

    slot_id: str
    generation: int
    role_id: str
    ticket_id: str
    sandbox_id: str | None
    warm_hit: bool
    branch: str
    worktree: str


@dataclass
class WarmPoolBook:
    """All warm slots, mailbox reports and KPI counters for one project."""

    slots: dict[str, WarmSlot] = field(default_factory=dict)
    mailbox: dict[str, MailboxEntry] = field(default_factory=dict)
    kpi: KpiCounters = field(default_factory=KpiCounters)
    max_slots_per_role: int = DEFAULT_MAX_SLOTS_PER_ROLE

    # -- pool -------------------------------------------------------------

    def claim(
        self,
        *,
        role_id: str,
        ticket_id: str,
        parent_session_id: str,
        now: int,
        sandbox_id: str | None = None,
    ) -> Assignment:
        """Take a warm slot for *role_id*, or record a cold start for a new one.

        :raises OmnigentError: ``CONFLICT`` when every slot for the role is busy
            and the role is at its slot cap; the caller queues or retries.
        """
        for slot in self.slots.values():
            if slot.state == "busy" and slot.ticket_id == ticket_id:
                raise OmnigentError(
                    f"ticket {ticket_id} already has a nested agent",
                    code=ErrorCode.CONFLICT,
                )
        warm = [s for s in self.slots.values() if s.role_id == role_id and s.state == "warm"]
        warm_hit = bool(warm)
        if warm_hit:
            slot = max(warm, key=lambda s: s.last_used_at)
            self.kpi.warm_hits += 1
        else:
            live = [s for s in self.slots.values() if s.role_id == role_id and s.state != "dead"]
            if len(live) >= self.max_slots_per_role:
                raise OmnigentError(
                    f"role {role_id} has no warm slot free",
                    code=ErrorCode.CONFLICT,
                )
            slot = WarmSlot(
                slot_id=uuid.uuid4().hex[:16],
                role_id=role_id,
                sandbox_id=sandbox_id,
                last_used_at=now,
            )
            self.slots[slot.slot_id] = slot
            self.kpi.cold_starts += 1
        slot.state = "busy"
        slot.generation += 1
        slot.ticket_id = ticket_id
        slot.parent_session_id = parent_session_id
        slot.nested_agent_id = None
        slot.claimed_at = now
        slot.last_used_at = now
        self.kpi.claims += 1
        self.kpi.helpers += 1
        return Assignment(
            slot_id=slot.slot_id,
            generation=slot.generation,
            role_id=role_id,
            ticket_id=ticket_id,
            sandbox_id=slot.sandbox_id,
            warm_hit=warm_hit,
            branch=ticket_branch(ticket_id),
            worktree=ticket_worktree(ticket_id),
        )

    def bind_nested_agent(self, assignment: Assignment, nested_agent_id: str) -> None:
        """Record the launched child session; a stale generation is fenced out."""
        slot = self._busy_slot(assignment)
        if slot.nested_agent_id not in (None, nested_agent_id):
            raise OmnigentError("slot already bound to another agent", code=ErrorCode.CONFLICT)
        slot.nested_agent_id = nested_agent_id

    def complete(
        self,
        assignment: Assignment,
        *,
        result: str,
        now: int,
        turns: int = 0,
        tokens: int = 0,
        reusable: bool = True,
    ) -> MailboxEntry:
        """Save the report to the mailbox, then return or retire the slot.

        ``reusable=False`` is the pollution exit: the report still lands, but
        the sandbox never serves another ticket.
        """
        slot = self._busy_slot(assignment)
        entry = self._report(slot, "completed" if reusable else "polluted", result, now)
        self.kpi.turns += max(turns, 0)
        self.kpi.tokens += max(tokens, 0)
        self.kpi.wall_time_ms += max(now - slot.claimed_at, 0) * 1000
        self.kpi.completed += 1
        self._release(slot, now, reusable=reusable)
        return entry

    def crash(self, assignment: Assignment, *, detail: str, now: int) -> MailboxEntry:
        """Retire a crashed slot and still report it, so the ticket is not lost."""
        slot = self._busy_slot(assignment)
        entry = self._report(slot, "crashed", detail, now)
        self.kpi.crashes += 1
        self.kpi.wall_time_ms += max(now - slot.claimed_at, 0) * 1000
        self._release(slot, now, reusable=False)
        return entry

    def _busy_slot(self, assignment: Assignment) -> WarmSlot:
        slot = self.slots.get(assignment.slot_id)
        if (
            slot is None
            or slot.state != "busy"
            or slot.generation != assignment.generation
            or slot.ticket_id != assignment.ticket_id
        ):
            raise OmnigentError(
                "stale nested agent: slot was reused or retired",
                code=ErrorCode.CONFLICT,
            )
        return slot

    def _report(self, slot: WarmSlot, kind: str, result: str, now: int) -> MailboxEntry:
        entry = MailboxEntry(
            entry_id=f"{slot.ticket_id}:{slot.generation}",
            ticket_id=slot.ticket_id or "",
            role_id=slot.role_id,
            parent_session_id=slot.parent_session_id or "",
            result_kind=kind,
            result=result,
            created_at=now,
        )
        # Dedupe key is ticket+generation: a retried completion keeps one report.
        self.mailbox.setdefault(entry.entry_id, entry)
        return self.mailbox[entry.entry_id]

    def _release(self, slot: WarmSlot, now: int, *, reusable: bool) -> None:
        slot.state = "warm" if reusable else "dead"
        slot.ticket_id = None
        slot.parent_session_id = None
        slot.nested_agent_id = None
        slot.last_used_at = now

    # -- mailbox ----------------------------------------------------------

    def pending_wakes(
        self, now: int, *, redeliver_after: int = REDELIVER_AFTER_SECONDS
    ) -> list[MailboxEntry]:
        """Unacked reports due a first delivery or a redelivery, oldest first."""
        due = [
            entry
            for entry in self.mailbox.values()
            if entry.acked_at is None
            and (entry.delivered_at is None or now - entry.delivered_at >= redeliver_after)
        ]
        return sorted(due, key=lambda entry: entry.created_at)

    def mark_delivered(self, entry_id: str, now: int) -> MailboxEntry:
        """Record a wake delivery. Delivery is not ack: redelivery stays armed."""
        entry = self._entry(entry_id)
        if entry.acked_at is None:
            entry.delivered_at = now
            entry.deliveries += 1
            self.kpi.wakes += 1
        return entry

    def ack(self, entry_id: str, *, parent_session_id: str, now: int) -> MailboxEntry:
        """Ack only from the parent session the report was addressed to."""
        entry = self._entry(entry_id)
        if entry.parent_session_id != parent_session_id:
            raise OmnigentError("only the parent session can ack", code=ErrorCode.FORBIDDEN)
        if entry.acked_at is None:
            entry.acked_at = now
        return entry

    def _entry(self, entry_id: str) -> MailboxEntry:
        entry = self.mailbox.get(entry_id)
        if entry is None:
            raise OmnigentError(f"unknown mailbox entry {entry_id}", code=ErrorCode.NOT_FOUND)
        return entry

    # -- KPI --------------------------------------------------------------

    def record_nudge(self) -> None:
        """A human had to prod a stuck ticket; counted against this design."""
        self.kpi.human_nudges += 1

    def record_defect(self) -> None:
        """An escaped defect attributed to a ticket this pool served."""
        self.kpi.defects += 1

    def kpi_snapshot(self, now: int) -> dict[str, Any]:
        """The comparison row: same names whichever design produced them."""
        lost = sum(
            1
            for entry in self.mailbox.values()
            if entry.acked_at is None and now - entry.created_at >= LOST_AFTER_SECONDS
        )
        claims = self.kpi.claims
        return {
            **self.kpi.document(),
            "lost_reports": lost,
            "warm_hit_rate": (self.kpi.warm_hits / claims) if claims else None,
            "avg_wall_time_ms": (self.kpi.wall_time_ms / self.kpi.completed)
            if self.kpi.completed
            else None,
            "unacked_reports": sum(1 for e in self.mailbox.values() if e.acked_at is None),
            "warm_slots": sum(1 for s in self.slots.values() if s.state == "warm"),
            "busy_slots": sum(1 for s in self.slots.values() if s.state == "busy"),
            "dead_slots": sum(1 for s in self.slots.values() if s.state == "dead"),
        }

    # -- storage ----------------------------------------------------------

    def document(self) -> dict[str, Any]:
        return {
            "v": POOL_VERSION,
            "max_slots_per_role": self.max_slots_per_role,
            "slots": {key: slot.document() for key, slot in self.slots.items()},
            "mailbox": {key: entry.document() for key, entry in self.mailbox.items()},
            "kpi": self.kpi.document(),
        }

    def serialized(self) -> str:
        return json.dumps(self.document(), separators=(",", ":"))

    @classmethod
    def parse(cls, raw: str | None) -> WarmPoolBook:
        """The book in a stored value; anything unreadable reads as an empty pool.

        Unlike a report store, an empty read here only costs cold starts: unacked
        reports live in the same row, so a corrupt row is a lost-report risk the
        KPI snapshot cannot see. Fail-loud parsing is a wiring-time decision.
        """
        try:
            value = json.loads(raw) if raw else {}
        except ValueError:
            value = {}
        if not isinstance(value, dict) or value.get("v") != POOL_VERSION:
            return cls()
        book = cls(kpi=KpiCounters.parse(value.get("kpi")))
        if type(value.get("max_slots_per_role")) is int and value["max_slots_per_role"] >= 1:
            book.max_slots_per_role = value["max_slots_per_role"]
        slots = value.get("slots")
        if isinstance(slots, dict):
            for raw_slot in slots.values():
                slot = WarmSlot.parse(raw_slot)
                if slot is not None:
                    book.slots[slot.slot_id] = slot
        mailbox = value.get("mailbox")
        if isinstance(mailbox, dict):
            for raw_entry in mailbox.values():
                entry = MailboxEntry.parse(raw_entry)
                if entry is not None:
                    book.mailbox[entry.entry_id] = entry
        return book

    def fit(self) -> None:
        """Bound the stored size by dropping acked reports, oldest first.

        Unacked reports and slots are never dropped: dropping either would break
        the report guarantee or strand a busy ticket.
        """
        acked = sorted(
            (e for e in self.mailbox.values() if e.acked_at is not None),
            key=lambda e: e.acked_at or 0,
        )
        for entry in acked:
            if len(self.serialized().encode()) <= POOL_VALUE_MAX_BYTES:
                break
            del self.mailbox[entry.entry_id]


class SqlAlchemyRoleWarmPoolStore:
    """One project's pool book in the shared ``preferences`` table, no new schema.

    :param storage_location: SQLAlchemy database URI, e.g. ``"sqlite:///omnigent.db"``.
    """

    def __init__(self, storage_location: str) -> None:
        engine = get_or_create_engine(storage_location)
        self._session = make_named_managed_session_maker(
            engine, query_name_prefix="omnigent.factory.role_warm_pool"
        )
        self._session_immediate = make_named_managed_session_maker(
            engine, query_name_prefix="omnigent.factory.role_warm_pool", immediate=True
        )

    def get(self, project_id: str) -> WarmPoolBook:
        with self._session("select_role_warm_pool") as session:
            row = session.get(SqlPreference, (current_workspace_id(), "", pool_key(project_id)))
            return WarmPoolBook.parse(row.value if row is not None else None)

    def update(
        self, project_id: str, change: Callable[[WarmPoolBook, int], Any]
    ) -> tuple[WarmPoolBook, Any]:
        """Apply *change* under the row lock; its return value rides back out."""
        key = pool_key(project_id)

        def write(session: Session) -> tuple[WarmPoolBook, Any]:
            values = {
                "workspace_id": current_workspace_id(),
                "user_id": "",
                "key": key,
                "value": WarmPoolBook().serialized(),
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
            book = WarmPoolBook.parse(row.value)
            outcome = change(book, now_epoch())
            book.fit()
            row.value = book.serialized()
            return book, outcome

        return run_write_transaction(self._session_immediate, "update_role_warm_pool", write)
