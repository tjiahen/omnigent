"""Durable task-scoped execution attempts for Factory boards (V1, flag-gated).

Each ticket may have one primary task-scoped worker (``depth=0``) owning it across
arbitrary per-project :class:`~omnigent.factory.stages.Stages`, plus optional
specialist helpers (``depth=1``; ``MAX_SPAWN_DEPTH = 1``). Results and evidence
persist atomically before ``wake_pending``; unacked wakes redeliver with a stable
``wake_id``; active attempts hold an opaque ``attempt_token`` fencing stale writes.
Stored as one bounded JSON row per project in ``preferences`` (no V1 migration),
with an audit hook for mirroring lifecycle events to ``SqlProjectTicketEvent``.
Gated by ``OMNIGENT_FACTORY_TASK_SLIP=1`` (off by default).
"""

from __future__ import annotations

import hashlib
import hmac
import json
import logging
import os
import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import Any, Literal, TypeVar
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator
from sqlalchemy import select
from sqlalchemy.orm import Session

from omnigent.db.db_models import SqlPreference, current_workspace_id
from omnigent.db.preference_rows import insert_preference_row_if_missing
from omnigent.db.utils import (
    get_or_create_engine,
    make_named_managed_session_maker,
    now_epoch,
    run_write_transaction,
)
from omnigent.factory.stages import Stage, Stages

_logger = logging.getLogger(__name__)
_T = TypeVar("_T")

TASK_ATTEMPTS_ENV_VAR = "OMNIGENT_FACTORY_TASK_SLIP"
TASK_ATTEMPTS_KEY_PREFIX = "factory_task_attempts:"
TASK_ATTEMPTS_VERSION = 1
TASK_ATTEMPTS_MAX = 200
TASK_ATTEMPTS_VALUE_MAX_BYTES = 256 * 1024
MAX_SPAWN_DEPTH = 1
DEFAULT_LEASE_SECONDS = 300
DEFAULT_MAX_REDELIVERIES = 5
BRIEF_MAX_CHARS = 2_000
RESULT_MAX_CHARS = 4_000
EVIDENCE_TEXT_MAX_CHARS = 1_000
STAGE_INSTRUCTIONS_MAX_CHARS = 500

AttemptStatus = Literal[
    "queued", "running", "waiting", "wake_pending", "delivered", "completed", "failed", "cancelled"
]
TerminalStatus = Literal["completed", "failed", "cancelled"]
AttemptAccess = Literal["read", "write"]
AuditEventKind = Literal[
    "attempt_started",
    "attempt_helper_spawned",
    "attempt_completed",
    "attempt_failed",
    "attempt_cancelled",
    "attempt_superseded",
]

ACTIVE_STATUSES: frozenset[AttemptStatus] = frozenset({"queued", "running", "waiting"})
TERMINAL_STATUSES: frozenset[AttemptStatus] = frozenset({"completed", "failed", "cancelled"})
_SUMMARY_EXCLUDE: set[str] = {
    "project_id",
    "parent_session_id",
    "stage_instructions",
    "brief",
    "attempt_token",
    "final_status",
    "lease_expires_at",
    "wake_id",
    "redelivery_count",
    "delivered_at",
}
_AUDIT_FIELDS: set[str] = {
    "project_id",
    "ticket_id",
    "attempt_number",
    "stage_id",
    "depth",
    "access",
    "status",
    "worker_session_id",
    "result",
    "evidence",
}
_TRANSITIONS: dict[AttemptStatus, frozenset[AttemptStatus]] = {
    "queued": frozenset({"running", "wake_pending", "cancelled", "failed"}),
    "running": frozenset({"waiting", "wake_pending", "cancelled", "failed"}),
    "waiting": frozenset({"running", "wake_pending", "cancelled", "failed"}),
    "wake_pending": frozenset({"delivered"}),
    "delivered": frozenset({"wake_pending", "completed", "failed", "cancelled"}),
    "completed": frozenset(),
    "failed": frozenset(),
    "cancelled": frozenset(),
}
_OUTCOME_AUDIT: dict[TerminalStatus, AuditEventKind] = {
    "completed": "attempt_completed",
    "failed": "attempt_failed",
    "cancelled": "attempt_cancelled",
}


class TaskAttemptError(ValueError):
    """A task-attempt transition, depth limit, stage, or fencing violation."""


def task_attempts_enabled() -> bool:
    """Live feature gate; off unless ``OMNIGENT_FACTORY_TASK_SLIP=1``."""
    return os.environ.get(TASK_ATTEMPTS_ENV_VAR) == "1"


def _make_wake_id(attempt_id: str, redelivery_count: int = 0) -> str:
    return hashlib.sha256(
        f"task-attempt-wake:{attempt_id}:{redelivery_count}".encode()
    ).hexdigest()[:32]


def _bound_text(value: str | None, limit: int) -> str | None:
    cleaned = value.strip() if value is not None else ""
    return cleaned[:limit] if cleaned else None


def _validate_mr_url(value: str | None) -> str | None:
    cleaned = value.strip() if value is not None else ""
    if not cleaned:
        return None
    if len(cleaned) > 500:
        raise TaskAttemptError("mr_url exceeds 500 characters")
    if any(ch.isspace() or ord(ch) < 0x20 for ch in cleaned):
        raise TaskAttemptError("mr_url must not contain whitespace or control characters")
    try:
        parts = urlsplit(cleaned)
        host = parts.hostname
    except ValueError as exc:
        raise TaskAttemptError("mr_url must be a valid HTTP or HTTPS URL") from exc
    if parts.scheme not in ("http", "https") or not host:
        raise TaskAttemptError("mr_url must be an HTTP or HTTPS URL with a host")
    if parts.username is not None or parts.password is not None:
        raise TaskAttemptError("mr_url must not contain embedded credentials")
    return cleaned


def resolve_stage(project_stages: Stages, stage_id: str | None) -> Stage:
    """Look up *stage_id* in the project's configured :class:`Stages` without hardcoding."""
    stage = project_stages.initial if stage_id is None else project_stages.get(stage_id)
    if stage is None:
        raise TaskAttemptError(f"unknown stage {stage_id!r} for project")
    return stage


def _require_active_stage(project_stages: Stages, stage_id: str | None, action: str) -> Stage:
    stage = resolve_stage(project_stages, stage_id)
    if stage.is_complete:
        raise TaskAttemptError(f"cannot {action} in complete stage {stage.id!r}")
    return stage


class AttemptEvidence(BaseModel):
    """Structured review and audit evidence attached to an execution attempt."""

    model_config = ConfigDict(extra="forbid")

    commit_sha: str | None = None
    mr_url: str | None = None
    test_summary: str | None = None

    def normalized(self) -> AttemptEvidence:
        return AttemptEvidence(
            commit_sha=_bound_text(self.commit_sha, 128),
            mr_url=_validate_mr_url(self.mr_url),
            test_summary=_bound_text(self.test_summary, EVIDENCE_TEXT_MAX_CHARS),
        )


class ExecutionAttempt(BaseModel):
    """One logical execution attempt for a Factory ticket."""

    model_config = ConfigDict(extra="forbid")

    id: str = Field(min_length=1, max_length=128)
    project_id: str = Field(min_length=1, max_length=128)
    ticket_id: str = Field(min_length=1, max_length=128)
    parent_session_id: str = Field(min_length=1, max_length=128)
    attempt_number: int = Field(ge=1)
    stage_id: str = Field(min_length=1, max_length=64)
    stage_name: str = Field(default="", max_length=120)
    stage_instructions: str = Field(default="", max_length=STAGE_INSTRUCTIONS_MAX_CHARS)
    brief: str = Field(default="", max_length=BRIEF_MAX_CHARS)
    parent_attempt_id: str | None = None
    depth: int = Field(default=0, ge=0, le=MAX_SPAWN_DEPTH)
    worker_session_id: str | None = None
    attempt_token: str = Field(min_length=1, max_length=128)
    status: AttemptStatus = "queued"
    final_status: TerminalStatus | None = None
    lease_expires_at: int | None = None
    result: str | None = Field(default=None, max_length=RESULT_MAX_CHARS)
    evidence: AttemptEvidence = Field(default_factory=AttemptEvidence)
    wake_id: str = Field(min_length=1, max_length=64)
    redelivery_count: int = Field(default=0, ge=0)
    delivered_at: int | None = None
    access: AttemptAccess = "write"
    created_at: int = Field(default=0, ge=0)
    updated_at: int = Field(default=0, ge=0)

    @model_validator(mode="after")
    def _check_outbox_invariants(self) -> ExecutionAttempt:
        if self.status in ("wake_pending", "delivered") and (
            self.result is None or self.final_status is None
        ):
            raise ValueError("result and final_status must be persisted before wake")
        return self

    def assert_token(self, attempt_token: str, op: str, *, require_started: bool = False) -> None:
        if self.status not in ACTIVE_STATUSES or not hmac.compare_digest(
            attempt_token.encode("utf-8"), self.attempt_token.encode("utf-8")
        ):
            raise TaskAttemptError(
                f"stale or superseded attempt {self.id} (#{self.attempt_number}): {op} rejected"
            )
        if require_started and self.status == "queued":
            raise TaskAttemptError(f"cannot {op} while attempt is queued")

    def transition(self, to: AttemptStatus, now: int) -> None:
        if to not in _TRANSITIONS[self.status]:
            raise TaskAttemptError(f"illegal attempt transition {self.status} -> {to}")
        if to in ("wake_pending", "delivered") and (
            self.result is None or self.final_status is None
        ):
            raise TaskAttemptError("result and final_status must be saved before wake")
        self.status, self.updated_at = to, now

    def finalize_to_wake(
        self,
        result: str,
        final_status: TerminalStatus,
        now: int,
        *,
        evidence: AttemptEvidence | None = None,
    ) -> None:
        self.result = result[:RESULT_MAX_CHARS]
        if evidence is not None:
            self.evidence = evidence
        self.final_status, self.lease_expires_at = final_status, None
        self.attempt_token = uuid.uuid4().hex
        self.transition("wake_pending", now)

    def summary(self) -> dict[str, Any]:
        """Public read-only projection; never exposes ``attempt_token``."""
        return self.model_dump(mode="json", exclude=_SUMMARY_EXCLUDE)


class AttemptAuditEvent(BaseModel):
    """Durable lifecycle audit record suitable for ``SqlProjectTicketEvent``."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    kind: AuditEventKind
    project_id: str
    ticket_id: str
    attempt_id: str
    attempt_number: int
    stage_id: str
    depth: int
    access: AttemptAccess
    status: AttemptStatus
    worker_session_id: str | None
    result: str | None
    evidence: AttemptEvidence
    at: int


AuditHook = Callable[[AttemptAuditEvent], None]


def audit_event_payload(event: AttemptAuditEvent) -> dict[str, Any]:
    """Serialize *event* into a bounded payload dict for ``SqlProjectTicketEvent``."""
    return event.model_dump(mode="json", exclude={"project_id", "ticket_id"})


@dataclass(frozen=True)
class LeaseExpirySummary:
    """Attempts whose lease expired during one atomic expiry sweep."""

    expired: tuple[ExecutionAttempt, ...]


def format_wake_message(attempt: ExecutionAttempt) -> str:
    """Canonical wake message delivered to an attempt's parent session."""
    stage_label = attempt.stage_name or attempt.stage_id
    return (
        f"[ticket {attempt.ticket_id} stage {stage_label} attempt #{attempt.attempt_number} "
        f"id {attempt.id}] report:\n{attempt.result}\n"
        f"Ack with attempt_ack(attempt_id={attempt.id})."
    )


@dataclass
class TaskAttemptBook:
    """All execution attempts for one project stored in its preference row."""

    attempts: dict[str, ExecutionAttempt] = field(default_factory=dict)

    @classmethod
    def parse(cls, raw: str | None) -> TaskAttemptBook:
        if not raw:
            return cls()
        try:
            value = json.loads(raw)
        except ValueError as exc:
            _logger.error("Corrupt task-attempt book JSON; refusing silent wipe")
            raise TaskAttemptError("corrupt task-attempt store document") from exc
        if not isinstance(value, dict) or value.get("v") != TASK_ATTEMPTS_VERSION:
            bad = value.get("v") if isinstance(value, dict) else type(value).__name__
            _logger.error("Unsupported task-attempt book version: %r", bad)
            raise TaskAttemptError("unsupported task-attempt store document version")
        attempts: dict[str, ExecutionAttempt] = {}
        for item in value.get("attempts", []):
            try:
                attempt = ExecutionAttempt.model_validate(item)
            except ValidationError:
                _logger.warning("Skipping invalid execution attempt entry during parse")
                continue
            attempts[attempt.id] = attempt
        return cls(attempts=attempts)

    def serialized(self) -> str:
        return json.dumps(
            {
                "v": TASK_ATTEMPTS_VERSION,
                "attempts": [a.model_dump(mode="json") for a in self.attempts.values()],
            },
            separators=(",", ":"),
        )

    def require(self, attempt_id: str) -> ExecutionAttempt:
        attempt = self.attempts.get(attempt_id)
        if attempt is None:
            raise TaskAttemptError(f"attempt {attempt_id} not found")
        return attempt

    def for_ticket(self, ticket_id: str) -> list[ExecutionAttempt]:
        return sorted(
            (a for a in self.attempts.values() if a.ticket_id == ticket_id),
            key=lambda a: (a.attempt_number, a.created_at),
        )

    def active_primary_for_ticket(self, ticket_id: str) -> ExecutionAttempt | None:
        return next(
            (
                a
                for a in self.attempts.values()
                if a.ticket_id == ticket_id and a.depth == 0 and a.status in ACTIVE_STATUSES
            ),
            None,
        )

    def next_attempt_number(self, ticket_id: str) -> int:
        nums = (a.attempt_number for a in self.attempts.values() if a.ticket_id == ticket_id)
        return max(nums, default=0) + 1

    def fit(self, *, keep: str | None = None, allow_fail: bool = True) -> None:
        """Bound attempt count and serialized bytes; draining writes never fail."""

        def oldest_terminal() -> ExecutionAttempt | None:
            return min(
                (
                    a
                    for a in self.attempts.values()
                    if a.status in TERMINAL_STATUSES and a.id != keep
                ),
                key=lambda a: a.updated_at,
                default=None,
            )

        while len(self.attempts) > TASK_ATTEMPTS_MAX:
            victim = oldest_terminal()
            if victim is None:
                if allow_fail:
                    raise TaskAttemptError("task attempt store full of active or unacked attempts")
                return
            del self.attempts[victim.id]
        while len(self.serialized().encode("utf-8")) > TASK_ATTEMPTS_VALUE_MAX_BYTES:
            victim = oldest_terminal()
            if victim is not None:
                del self.attempts[victim.id]
                continue
            if self._trim_transient_fields(keep=keep, include_keep=not allow_fail):
                continue
            if allow_fail:
                raise TaskAttemptError("task attempt store exceeds size limit")
            return

    def _trim_transient_fields(self, *, keep: str | None, include_keep: bool) -> bool:
        candidates = sorted(
            (a for a in self.attempts.values() if include_keep or a.id != keep),
            key=lambda a: a.updated_at,
        )
        for attempt in candidates:
            if attempt.stage_instructions:
                attempt.stage_instructions = ""
                return True
            if len(attempt.brief) > 120:
                attempt.brief = attempt.brief[:120]
                return True
        return False


def _pref_key(project_id: str) -> str:
    return f"{TASK_ATTEMPTS_KEY_PREFIX}{project_id}"


class SqlAlchemyTaskAttemptStore:
    """Per-project execution attempt books in the shared ``preferences`` table."""

    def __init__(self, storage_location: str) -> None:
        engine = get_or_create_engine(storage_location)
        self._session = make_named_managed_session_maker(
            engine, query_name_prefix="omnigent.factory.task_attempts"
        )
        self._session_immediate = make_named_managed_session_maker(
            engine, query_name_prefix="omnigent.factory.task_attempts", immediate=True
        )

    def get_book(self, project_id: str) -> TaskAttemptBook:
        with self._session("select_factory_task_attempts") as session:
            row = session.get(SqlPreference, (current_workspace_id(), "", _pref_key(project_id)))
            return TaskAttemptBook.parse(row.value if row is not None else None)

    def update(
        self,
        project_id: str,
        change: Callable[[TaskAttemptBook, int], _T],
        *,
        keep: str | None = None,
        allow_fit_fail: bool = True,
        clock: Callable[[], int] = now_epoch,
    ) -> _T:
        key = _pref_key(project_id)

        def write(session: Session) -> _T:
            insert_preference_row_if_missing(
                session, user_id="", key=key, value=TaskAttemptBook().serialized()
            )
            row = session.get(
                SqlPreference, (current_workspace_id(), "", key), with_for_update=True
            )
            assert row is not None
            book = TaskAttemptBook.parse(row.value)
            result = change(book, clock())
            book.fit(keep=keep, allow_fail=allow_fit_fail)
            row.value = book.serialized()
            return result

        return run_write_transaction(
            self._session_immediate, "update_factory_task_attempts", write
        )

    def list_project_ids(self, project_ids: Sequence[str] | None = None) -> list[str]:
        """Projects with attempt rows, scoped to *project_ids* without LIKE scans when given."""
        query = select(SqlPreference.key).where(
            SqlPreference.workspace_id == current_workspace_id(), SqlPreference.user_id == ""
        )
        if project_ids is not None:
            wanted = [_pref_key(pid) for pid in dict.fromkeys(project_ids)]
            if not wanted:
                return []
            query = query.where(SqlPreference.key.in_(wanted))
        else:
            query = query.where(SqlPreference.key.like(f"{TASK_ATTEMPTS_KEY_PREFIX}%"))
        with self._session("list_factory_task_attempt_projects") as session:
            return [
                k.removeprefix(TASK_ATTEMPTS_KEY_PREFIX) for k in session.execute(query).scalars()
            ]


class TaskAttemptService:
    """Statechart, fencing, lease, and outbox operations for task-scoped attempts."""

    def __init__(
        self,
        store: SqlAlchemyTaskAttemptStore,
        *,
        audit_hook: AuditHook | None = None,
        lease_seconds: int = DEFAULT_LEASE_SECONDS,
        clock: Callable[[], int] = now_epoch,
    ) -> None:
        self._store = store
        self._audit_hook = audit_hook
        self._lease_seconds = lease_seconds
        self._clock = clock

    def _emit_audit(self, kind: AuditEventKind, attempt: ExecutionAttempt, at: int) -> None:
        if self._audit_hook is None:
            return
        try:
            self._audit_hook(
                AttemptAuditEvent(
                    kind=kind,
                    attempt_id=attempt.id,
                    at=at,
                    **attempt.model_dump(include=_AUDIT_FIELDS),
                )
            )
        except Exception:
            _logger.warning("Task attempt audit hook failed for %s", attempt.id, exc_info=True)

    def _update_one(
        self,
        project_id: str,
        attempt_id: str,
        mutate: Callable[[ExecutionAttempt, int], None],
        *,
        allow_fit_fail: bool = True,
    ) -> ExecutionAttempt:
        def change(book: TaskAttemptBook, now: int) -> ExecutionAttempt:
            attempt = book.require(attempt_id)
            mutate(attempt, now)
            return attempt.model_copy(deep=True)

        return self._store.update(
            project_id, change, keep=attempt_id, allow_fit_fail=allow_fit_fail, clock=self._clock
        )

    def _sweep_projects(
        self,
        project_ids: Sequence[str] | None,
        ts: int,
        mutate_book: Callable[[TaskAttemptBook, int], list[ExecutionAttempt]],
    ) -> list[ExecutionAttempt]:
        results: list[ExecutionAttempt] = []
        for pid in self._store.list_project_ids(project_ids):
            try:
                results.extend(
                    self._store.update(pid, mutate_book, allow_fit_fail=False, clock=lambda: ts)
                )
            except Exception:
                _logger.warning(
                    "Skipping task-attempt sweep for project %s",
                    pid,
                    exc_info=True,
                )
        return results

    def _new_attempt(
        self,
        book: TaskAttemptBook,
        now: int,
        attempt_id: str,
        project_id: str,
        ticket_id: str,
        parent_session_id: str,
        stage: Stage,
        brief: str,
        depth: int,
        parent_attempt_id: str | None,
        access: AttemptAccess,
        worker_session_id: str | None,
    ) -> ExecutionAttempt:
        attempt = ExecutionAttempt(
            id=attempt_id,
            project_id=project_id,
            ticket_id=ticket_id,
            parent_session_id=parent_session_id,
            attempt_number=book.next_attempt_number(ticket_id),
            stage_id=stage.id,
            stage_name=stage.name,
            stage_instructions=stage.instructions[:STAGE_INSTRUCTIONS_MAX_CHARS],
            brief=brief.strip()[:BRIEF_MAX_CHARS],
            parent_attempt_id=parent_attempt_id,
            depth=depth,
            worker_session_id=worker_session_id,
            attempt_token=uuid.uuid4().hex,
            status="running" if worker_session_id else "queued",
            lease_expires_at=(now + self._lease_seconds) if worker_session_id else None,
            wake_id=_make_wake_id(attempt_id),
            access=access,
            created_at=now,
            updated_at=now,
        )
        book.attempts[attempt.id] = attempt
        return attempt.model_copy(deep=True)

    def start_attempt(
        self,
        project_id: str,
        ticket_id: str,
        parent_session_id: str,
        project_stages: Stages,
        *,
        stage_id: str | None = None,
        brief: str = "",
        access: AttemptAccess = "write",
        worker_session_id: str | None = None,
        supersede_existing: bool = False,
    ) -> ExecutionAttempt:
        """Create a primary ``depth=0`` task-scoped attempt on an active project stage."""
        stage = _require_active_stage(project_stages, stage_id, "start attempt")
        attempt_id, superseded = uuid.uuid4().hex, []

        def create(book: TaskAttemptBook, now: int) -> ExecutionAttempt:
            existing = book.active_primary_for_ticket(ticket_id)
            if existing is not None:
                if not supersede_existing:
                    raise TaskAttemptError(
                        f"ticket {ticket_id} already has active primary attempt {existing.id}"
                    )
                existing.result, existing.final_status = "superseded by new attempt", "cancelled"
                existing.lease_expires_at, existing.attempt_token = None, uuid.uuid4().hex
                existing.transition("cancelled", now)
                superseded.append(existing.model_copy(deep=True))
            return self._new_attempt(
                book,
                now,
                attempt_id,
                project_id,
                ticket_id,
                parent_session_id,
                stage,
                brief,
                0,
                None,
                access,
                worker_session_id,
            )

        created = self._store.update(project_id, create, keep=attempt_id, clock=self._clock)
        for old in superseded:
            self._emit_audit("attempt_superseded", old, old.updated_at)
        self._emit_audit("attempt_started", created, created.created_at)
        return created

    def spawn_helper(
        self,
        project_id: str,
        ticket_id: str,
        parent_session_id: str,
        project_stages: Stages,
        *,
        parent_attempt_id: str | None = None,
        stage_id: str | None = None,
        brief: str = "",
        access: AttemptAccess = "read",
    ) -> ExecutionAttempt:
        """Spawn a ``depth=1`` optional specialist helper (enforces ``MAX_SPAWN_DEPTH = 1``)."""
        stage = _require_active_stage(project_stages, stage_id, "spawn helper")
        attempt_id = uuid.uuid4().hex

        def create_helper(book: TaskAttemptBook, now: int) -> ExecutionAttempt:
            if any(
                a.worker_session_id == parent_session_id
                and a.status in ACTIVE_STATUSES
                and a.depth >= MAX_SPAWN_DEPTH
                for a in book.attempts.values()
            ):
                raise TaskAttemptError("spawn depth limit reached (max 1)")
            if parent_attempt_id is not None:
                parent = book.require(parent_attempt_id)
                if parent.depth >= MAX_SPAWN_DEPTH:
                    raise TaskAttemptError("spawn depth limit reached (max 1)")
                if parent.ticket_id != ticket_id:
                    raise TaskAttemptError(
                        f"parent attempt {parent_attempt_id} belongs to ticket {parent.ticket_id}"
                    )
                caller_is_worker = any(
                    a.worker_session_id == parent_session_id for a in book.attempts.values()
                )
                if caller_is_worker and parent.worker_session_id != parent_session_id:
                    raise TaskAttemptError(
                        f"parent attempt {parent_attempt_id} does not belong to caller session"
                    )
            return self._new_attempt(
                book,
                now,
                attempt_id,
                project_id,
                ticket_id,
                parent_session_id,
                stage,
                brief,
                1,
                parent_attempt_id,
                access,
                None,
            )

        created = self._store.update(project_id, create_helper, keep=attempt_id, clock=self._clock)
        self._emit_audit("attempt_helper_spawned", created, created.created_at)
        return created

    def bind_worker(
        self,
        project_id: str,
        attempt_id: str,
        worker_session_id: str,
        *,
        attempt_token: str | None = None,
    ) -> ExecutionAttempt:
        """Bind *worker_session_id* to a queued/active attempt and start its lease."""

        def mutate(a: ExecutionAttempt, now: int) -> None:
            if attempt_token is not None:
                a.assert_token(attempt_token, "bind_worker")
            elif a.status not in ACTIVE_STATUSES:
                raise TaskAttemptError(f"cannot bind worker in status {a.status}")
            if a.worker_session_id is not None and a.worker_session_id != worker_session_id:
                raise TaskAttemptError(
                    f"attempt {a.id} already bound to worker {a.worker_session_id}"
                )
            if a.status == "queued":
                a.transition("running", now)
            a.worker_session_id, a.lease_expires_at, a.updated_at = (
                worker_session_id,
                now + self._lease_seconds,
                now,
            )

        return self._update_one(project_id, attempt_id, mutate)

    def advance_stage(
        self,
        project_id: str,
        attempt_id: str,
        stage_id: str,
        project_stages: Stages,
        *,
        attempt_token: str,
    ) -> ExecutionAttempt:
        """Move an active task-scoped attempt to another active stage in *project_stages*."""
        stage = _require_active_stage(project_stages, stage_id, "advance stage")

        def mutate(a: ExecutionAttempt, now: int) -> None:
            a.assert_token(attempt_token, "advance_stage", require_started=True)
            a.stage_id, a.stage_name = stage.id, stage.name
            a.stage_instructions = stage.instructions[:STAGE_INSTRUCTIONS_MAX_CHARS]
            a.lease_expires_at, a.updated_at = now + self._lease_seconds, now

        return self._update_one(project_id, attempt_id, mutate)

    def renew_lease(
        self,
        project_id: str,
        attempt_id: str,
        *,
        attempt_token: str,
        lease_seconds: int | None = None,
        waiting: bool = False,
    ) -> ExecutionAttempt:
        """Extend an active attempt's lease (e.g. while waiting on CI or human input)."""
        duration = self._lease_seconds if lease_seconds is None else max(1, lease_seconds)

        def mutate(a: ExecutionAttempt, now: int) -> None:
            a.assert_token(attempt_token, "renew_lease", require_started=True)
            target: AttemptStatus = "waiting" if waiting else "running"
            if a.status != target:
                a.transition(target, now)
            a.lease_expires_at, a.updated_at = now + duration, now

        return self._update_one(project_id, attempt_id, mutate)

    def complete(
        self,
        project_id: str,
        attempt_id: str,
        result: str,
        *,
        attempt_token: str,
        evidence: AttemptEvidence | None = None,
        outcome: TerminalStatus = "completed",
    ) -> ExecutionAttempt:
        """Persist result and evidence atomically *before* entering ``wake_pending``."""
        bounded_result = result.strip()[:RESULT_MAX_CHARS]
        if not bounded_result:
            raise TaskAttemptError("result cannot be blank")
        clean_evidence = evidence.normalized() if evidence is not None else None

        def mutate(a: ExecutionAttempt, now: int) -> None:
            a.assert_token(attempt_token, "complete")
            a.finalize_to_wake(bounded_result, outcome, now, evidence=clean_evidence)

        saved = self._update_one(project_id, attempt_id, mutate)
        self._emit_audit(_OUTCOME_AUDIT[outcome], saved, saved.updated_at)
        return saved

    def fail_spawn(
        self,
        project_id: str,
        attempt_id: str,
        reason: str,
        *,
        attempt_token: str | None = None,
    ) -> ExecutionAttempt:
        """Record a spawn failure as a persisted result so the parent still wakes."""
        token = attempt_token or self.get_attempt(project_id, attempt_id).attempt_token
        msg = f"failed: {reason.strip() or 'worker session spawn failed'}"
        return self.complete(project_id, attempt_id, msg, attempt_token=token, outcome="failed")

    def cancel(
        self, project_id: str, attempt_id: str, *, reason: str = "cancelled by parent"
    ) -> ExecutionAttempt:
        """Cancel an active attempt and persist a result before waking parent."""
        clean = reason.strip() or "cancelled by parent"

        def mutate(a: ExecutionAttempt, now: int) -> None:
            if a.status not in ACTIVE_STATUSES:
                raise TaskAttemptError(f"cannot cancel attempt in status {a.status}")
            a.finalize_to_wake(f"cancelled: {clean}", "cancelled", now)

        saved = self._update_one(project_id, attempt_id, mutate)
        self._emit_audit("attempt_cancelled", saved, saved.updated_at)
        return saved

    def mark_delivered(self, project_id: str, attempt_id: str) -> ExecutionAttempt:
        """Mark a ``wake_pending`` attempt as ``delivered`` (never fails size fit)."""

        def mutate(a: ExecutionAttempt, now: int) -> None:
            if a.status == "wake_pending":
                a.transition("delivered", now)
                a.delivered_at = now

        return self._update_one(project_id, attempt_id, mutate, allow_fit_fail=False)

    def claim_wake(
        self, project_id: str, attempt_id: str, wake_id: str
    ) -> ExecutionAttempt | None:
        """Atomically claim one pending wake generation for delivery, or return None."""
        claimed: list[ExecutionAttempt] = []

        def mutate(a: ExecutionAttempt, now: int) -> None:
            if a.status == "wake_pending" and a.wake_id == wake_id:
                a.transition("delivered", now)
                a.delivered_at = now
                claimed.append(a.model_copy(deep=True))

        self._update_one(project_id, attempt_id, mutate, allow_fit_fail=False)
        return claimed[0] if claimed else None

    def release_wake_claim(self, project_id: str, attempt_id: str, wake_id: str) -> None:
        """Return a claimed wake to pending after delivery failure."""

        def mutate(a: ExecutionAttempt, now: int) -> None:
            if a.status == "delivered" and a.wake_id == wake_id:
                a.transition("wake_pending", now)
                a.delivered_at = None

        self._update_one(project_id, attempt_id, mutate, allow_fit_fail=False)

    def ack(
        self, project_id: str, attempt_id: str, *, parent_session_id: str | None = None
    ) -> ExecutionAttempt:
        """Acknowledge a delivered wake into its terminal status (never fails ``fit()``)."""

        def mutate(a: ExecutionAttempt, now: int) -> None:
            if parent_session_id is not None and a.parent_session_id != parent_session_id:
                raise TaskAttemptError("Only the parent session may acknowledge this attempt")
            if a.status != "delivered" or a.final_status is None:
                raise TaskAttemptError(f"cannot ack attempt in status {a.status}")
            a.transition(a.final_status, now)

        return self._update_one(project_id, attempt_id, mutate, allow_fit_fail=False)

    def requeue_stale_unacked(
        self,
        now: int | None = None,
        *,
        project_ids: Sequence[str] | None = None,
        min_age_seconds: int | None = None,
        max_redeliveries: int = DEFAULT_MAX_REDELIVERIES,
    ) -> list[ExecutionAttempt]:
        """Atomically return stale delivered-but-unacked attempts to ``wake_pending``."""
        ts = self._clock() if now is None else now
        threshold = self._lease_seconds if min_age_seconds is None else min_age_seconds

        def sweep(book: TaskAttemptBook, tx_now: int) -> list[ExecutionAttempt]:
            changed: list[ExecutionAttempt] = []
            for a in book.attempts.values():
                if (
                    a.status == "delivered"
                    and a.delivered_at is not None
                    and ts - a.delivered_at >= threshold
                    and a.redelivery_count < max_redeliveries
                ):
                    a.transition("wake_pending", tx_now)
                    a.delivered_at, a.redelivery_count = None, a.redelivery_count + 1
                    a.wake_id = _make_wake_id(a.id, a.redelivery_count)
                    changed.append(a.model_copy(deep=True))
            return changed

        return self._sweep_projects(project_ids, ts, sweep)

    def expire_leases(
        self, now: int | None = None, *, project_ids: Sequence[str] | None = None
    ) -> LeaseExpirySummary:
        """Atomically expire overdue ``running``/``waiting`` attempts and fence their tokens."""
        ts = self._clock() if now is None else now

        def sweep(book: TaskAttemptBook, tx_now: int) -> list[ExecutionAttempt]:
            expired: list[ExecutionAttempt] = []
            for a in book.attempts.values():
                if (
                    a.status in ("running", "waiting")
                    and a.lease_expires_at is not None
                    and a.lease_expires_at <= ts
                ):
                    a.finalize_to_wake("failed: worker lease expired", "failed", tx_now)
                    expired.append(a.model_copy(deep=True))
            return expired

        expired_all = self._sweep_projects(project_ids, ts, sweep)
        for item in expired_all:
            self._emit_audit("attempt_failed", item, item.updated_at)
        return LeaseExpirySummary(expired=tuple(expired_all))

    def pending_wakes(self, *, project_ids: Sequence[str] | None = None) -> list[ExecutionAttempt]:
        """Attempts awaiting wake delivery, scoped to *project_ids* when supplied."""
        wakes: list[ExecutionAttempt] = []
        for pid in self._store.list_project_ids(project_ids):
            try:
                book = self._store.get_book(pid)
            except Exception:
                _logger.warning(
                    "Skipping task-attempt book while reading wakes for project %s",
                    pid,
                    exc_info=True,
                )
                continue
            wakes.extend(a for a in book.attempts.values() if a.status == "wake_pending")
        return wakes

    def get_attempt(self, project_id: str, attempt_id: str) -> ExecutionAttempt:
        return self._store.get_book(project_id).require(attempt_id)

    def active_attempt_for_worker(
        self, project_id: str, worker_session_id: str
    ) -> ExecutionAttempt | None:
        return next(
            (
                a
                for a in self._store.get_book(project_id).attempts.values()
                if a.worker_session_id == worker_session_id and a.status in ACTIVE_STATUSES
            ),
            None,
        )

    def has_active_primary_attempt(self, project_id: str, ticket_id: str) -> bool:
        return self._store.get_book(project_id).active_primary_for_ticket(ticket_id) is not None

    def list_attempts(
        self,
        project_id: str,
        *,
        ticket_id: str | None = None,
        session_id: str | None = None,
    ) -> list[ExecutionAttempt]:
        book = self._store.get_book(project_id)
        attempts = (
            book.for_ticket(ticket_id)
            if ticket_id is not None
            else sorted(
                book.attempts.values(), key=lambda a: (a.ticket_id, a.attempt_number, a.created_at)
            )
        )
        if session_id is not None:
            owned = {
                a.id
                for a in book.attempts.values()
                if session_id in (a.parent_session_id, a.worker_session_id)
            }
            changed = True
            while changed:
                changed = False
                for a in book.attempts.values():
                    if a.id not in owned and a.parent_attempt_id in owned:
                        owned.add(a.id)
                        changed = True
            attempts = [a for a in attempts if a.id in owned]
        return attempts

    def ticket_summary(
        self, project_id: str, ticket_id: str, *, session_id: str | None = None
    ) -> dict[str, Any]:
        """Read-only payload for a ticket's execution attempts."""
        return {
            "ticket_id": ticket_id,
            "attempts": [
                a.summary()
                for a in self.list_attempts(project_id, ticket_id=ticket_id, session_id=session_id)
            ],
        }

    def project_attempts_summary(
        self, project_id: str, *, session_id: str | None = None
    ) -> dict[str, Any]:
        """Read-only batch payload for Board cards (latest primary per ticket, no N+1)."""
        attempts = self.list_attempts(project_id, session_id=session_id)
        by_ticket: dict[str, ExecutionAttempt] = {}
        for a in attempts:
            cur = by_ticket.get(a.ticket_id)
            if (
                cur is None
                or (a.depth == 0 and cur.depth != 0)
                or (
                    a.depth == cur.depth
                    and (a.attempt_number, a.created_at) >= (cur.attempt_number, cur.created_at)
                )
            ):
                by_ticket[a.ticket_id] = a
        return {
            "by_ticket": {
                tid: {**att.summary(), "final_status": att.final_status}
                for tid, att in by_ticket.items()
            },
            "attempts": [a.summary() for a in attempts],
        }
