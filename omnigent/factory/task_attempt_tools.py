"""Task-scoped execution attempt tools, read-only HTTP routes, and notification hooks.

Registered through :meth:`~omnigent.factory.runtime.FactoryRuntime.register_tool_provider`
and :func:`~omnigent.factory.module.register` without modifying ``tools.py``, ``tickets.py``,
or ``signoffs.py``. Strictly gated on ``OMNIGENT_FACTORY_TASK_SLIP=1`` (off by default).
"""

import asyncio
import json
import logging
import weakref
from collections.abc import Awaitable, Callable
from contextlib import AbstractContextManager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Annotated, Any

from fastapi import APIRouter, Depends, Request
from pydantic import BaseModel, ConfigDict, Field, ValidationError
from sqlalchemy.exc import SQLAlchemyError

from omnigent.db.db_models import current_workspace_id
from omnigent.db.envelope import EnvelopeCipherUnavailableError
from omnigent.entities import Conversation, Project
from omnigent.errors import ErrorCode, OmnigentError
from omnigent.factory import tickets
from omnigent.factory.access import (
    FactoryAccess,
    FactoryCaller,
    agent_caller,
    factory_for,
    not_found,
    require_project,
)
from omnigent.factory.background import (
    BackgroundScopeUnavailableError,
    ResolveProjects,
    project_background_scope,
)
from omnigent.factory.identity_store import reviewer_identities
from omnigent.factory.mentions import mentioned_roles
from omnigent.factory.notifications import SessionLookupUnavailableError, TurnActor, tool_turn
from omnigent.factory.project_settings import factory_settings
from omnigent.factory.stages import Stages, project_stages
from omnigent.factory.task_attempt_policy import (
    attempt_spawn_available,
    cancel_attempt_session,
    spawn_attempt_session,
)
from omnigent.factory.task_attempts import (
    BRIEF_MAX_CHARS,
    EVIDENCE_TEXT_MAX_CHARS,
    RESULT_MAX_CHARS,
    AttemptAccess,
    AttemptAuditEvent,
    AttemptEvidence,
    ExecutionAttempt,
    TaskAttemptError,
    TaskAttemptService,
    TerminalStatus,
    audit_event_payload,
    format_wake_message,
    task_attempts_enabled,
)
from omnigent.factory.ticket_store import (
    NOTIFICATION_SKIPPED,
    EventActor,
    Ticket,
    TicketEvent,
)
from omnigent.inner._subprocess_lifecycle import to_thread_joined
from omnigent.server.auth import LEVEL_EDIT, LEVEL_READ
from omnigent.util.session_lifecycle import is_session_closed

if TYPE_CHECKING:
    from omnigent.factory.runtime import FactoryRuntime, SessionTurnEnd

_logger = logging.getLogger(__name__)

_ID_MAX_CHARS = 128
_SCOPE = " Works on this session's project (flag OMNIGENT_FACTORY_TASK_SLIP=1)."
_ID_FIELD = Field(min_length=1, max_length=_ID_MAX_CHARS)
_RUNTIME_APPS: weakref.WeakKeyDictionary[Any, Callable[[], Any]] = weakref.WeakKeyDictionary()


def bind_task_attempt_app(runtime: "FactoryRuntime", app: Any) -> None:
    """Remember *app* weakly so background passes can interrupt expired sessions."""
    try:
        ref = weakref.ref(app)
        _RUNTIME_APPS[runtime] = ref
    except TypeError:
        _RUNTIME_APPS[runtime] = lambda: app


def _resolve_app(runtime: "FactoryRuntime", explicit_app: Any | None = None) -> Any | None:
    if explicit_app is not None:
        return explicit_app
    getter = _RUNTIME_APPS.get(runtime)
    return getter() if getter is not None else None


def record_attempt_audit_event(runtime: "FactoryRuntime", event: AttemptAuditEvent) -> None:
    """Mirror task-attempt lifecycle audit records to durable ``SqlProjectTicketEvent``."""
    try:
        runtime.tickets.append_event(
            event.project_id,
            event.ticket_id,
            kind="execution",
            payload=audit_event_payload(event),
            actor=EventActor(),
            notification_state=NOTIFICATION_SKIPPED,
        )
    except Exception:
        _logger.warning(
            "Failed to persist task-attempt audit event %s for ticket %s",
            event.kind,
            event.ticket_id,
            exc_info=True,
        )


class _Args(BaseModel):
    model_config = ConfigDict(extra="forbid")


class _AttemptStart(_Args):
    ticket_id: str = _ID_FIELD
    stage_id: str | None = Field(default=None, max_length=64)
    brief: str = Field(default="", max_length=BRIEF_MAX_CHARS)
    access: AttemptAccess = "write"
    worker_session_id: str | None = Field(default=None, max_length=_ID_MAX_CHARS)
    supersede_existing: bool = False


class _WorkerRef(_Args):
    attempt_id: str | None = Field(default=None, max_length=_ID_MAX_CHARS)
    attempt_token: str | None = Field(default=None, max_length=_ID_MAX_CHARS)


class _AttemptRenew(_WorkerRef):
    lease_seconds: int | None = Field(default=None, ge=1, le=86_400)
    waiting: bool = False
    stage_id: str | None = Field(default=None, max_length=64)


class _AttemptComplete(_WorkerRef):
    result: str = Field(min_length=1, max_length=RESULT_MAX_CHARS)
    commit_sha: str | None = Field(default=None, max_length=128)
    mr_url: str | None = Field(default=None, max_length=500)
    test_summary: str | None = Field(default=None, max_length=EVIDENCE_TEXT_MAX_CHARS)
    outcome: TerminalStatus = "completed"


class _AttemptSpawnHelper(_Args):
    ticket_id: str = _ID_FIELD
    brief: str = Field(min_length=1, max_length=BRIEF_MAX_CHARS)
    stage_id: str | None = Field(default=None, max_length=64)
    parent_attempt_id: str | None = Field(default=None, max_length=_ID_MAX_CHARS)
    access: AttemptAccess = "read"


class _AttemptAck(_Args):
    attempt_id: str = _ID_FIELD


class _AttemptList(_Args):
    ticket_id: str | None = Field(default=None, max_length=_ID_MAX_CHARS)


@dataclass(frozen=True)
class _AttemptCall:
    factory: "FactoryRuntime"
    caller: FactoryCaller
    conversation: Conversation
    request: Request | None


@dataclass(frozen=True)
class _ToolSpec:
    name: str
    description: str
    arguments: type[_Args]
    run: Callable[[_AttemptCall, BaseModel], Awaitable[dict[str, Any]]]


def _schema(model: type[BaseModel]) -> dict[str, Any]:
    schema = model.model_json_schema()
    schema.pop("title", None)
    return schema


def _ok(payload: dict[str, Any]) -> dict[str, Any]:
    return {"result": {"output": json.dumps(payload, ensure_ascii=False)}, "isError": False}


def _err(message: str) -> dict[str, Any]:
    return {"result": {"output": message}, "isError": True}


def _stages_for(project: Project) -> Stages:
    return project_stages(factory_settings(project.config))


def _resolve_worker_attempt(
    service: TaskAttemptService,
    call: _AttemptCall,
    attempt_id: str | None,
    attempt_token: str | None,
) -> tuple[str, str]:
    project_id = call.caller.project.id
    if attempt_id is not None:
        current = service.get_attempt(project_id, attempt_id)
        if current.worker_session_id is not None and (
            current.worker_session_id != call.conversation.id
        ):
            raise OmnigentError(
                "Only the bound worker session may update this attempt",
                code=ErrorCode.FORBIDDEN,
            )
        if attempt_token is not None:
            return current.id, attempt_token
        if current.worker_session_id == call.conversation.id:
            return current.id, current.attempt_token
        raise TaskAttemptError("attempt_token is required")
    active = service.active_attempt_for_worker(project_id, call.conversation.id)
    if active is None:
        raise TaskAttemptError("no active attempt for this session")
    return active.id, attempt_token if attempt_token is not None else active.attempt_token


async def _maybe_spawn(
    call: _AttemptCall, service: TaskAttemptService, attempt: ExecutionAttempt
) -> tuple[ExecutionAttempt, bool, str | None]:
    app = _resolve_app(call.factory, call.request.app if call.request is not None else None)
    if attempt.worker_session_id is not None or not attempt_spawn_available(app):
        return attempt, False, None
    actor_user_id = call.caller.principal_id or call.caller.project.user_id
    try:
        bound = await spawn_attempt_session(
            call.factory,
            app,
            service,
            attempt,
            actor_user_id=actor_user_id,
            level_cap=call.caller.level_cap,
        )
        return bound, True, None
    except Exception as exc:  # noqa: BLE001 - persist spawn failure so parent wakes cleanly
        reason = f"{type(exc).__name__}: {exc}"
        failed = await to_thread_joined(
            service.fail_spawn,
            call.caller.project.id,
            attempt.id,
            reason,
            attempt_token=attempt.attempt_token,
        )
        return failed, False, reason


def _spawn_payload(
    attempt: ExecutionAttempt, *, spawned: bool, error: str | None
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        **attempt.summary(),
        "stage_name": attempt.stage_name,
        "stage_instructions": attempt.stage_instructions,
        "attempt_token": attempt.attempt_token,
        "spawned_by_server": spawned,
    }
    if error is not None:
        payload["error"] = error
    return payload


async def _attempt_start(call: _AttemptCall, arguments: BaseModel) -> dict[str, Any]:
    assert isinstance(arguments, _AttemptStart)
    tickets.require_level(call.caller, LEVEL_EDIT)
    call.factory.require_coordination(call.caller.source_session_id, "Starting task attempts")
    service: TaskAttemptService = call.factory.task_attempts()

    def create() -> tuple[ExecutionAttempt, ExecutionAttempt | None]:
        project_id = call.caller.project.id
        if call.factory.tickets.get_ticket(project_id, arguments.ticket_id) is None:
            raise OmnigentError(
                f"Ticket {arguments.ticket_id} not found", code=ErrorCode.NOT_FOUND
            )
        prior: ExecutionAttempt | None = None
        if arguments.supersede_existing:
            prior = next(
                (
                    a
                    for a in service.list_attempts(project_id, ticket_id=arguments.ticket_id)
                    if a.depth == 0 and a.status in ("queued", "running", "waiting")
                ),
                None,
            )
        stages = _stages_for(call.caller.project)
        created = service.start_attempt(
            project_id,
            arguments.ticket_id,
            call.conversation.id,
            stages,
            stage_id=arguments.stage_id,
            brief=arguments.brief,
            access=arguments.access,
            worker_session_id=arguments.worker_session_id,
            supersede_existing=arguments.supersede_existing,
        )
        return created, prior

    attempt, prior = await to_thread_joined(create)
    if prior is not None and prior.worker_session_id:
        target_app = _resolve_app(
            call.factory, call.request.app if call.request is not None else None
        )
        await cancel_attempt_session(call.factory, target_app, prior)
    attempt, spawned, error = await _maybe_spawn(call, service, attempt)
    return _spawn_payload(attempt, spawned=spawned, error=error)


async def _attempt_renew(call: _AttemptCall, arguments: BaseModel) -> dict[str, Any]:
    assert isinstance(arguments, _AttemptRenew)
    service: TaskAttemptService = call.factory.task_attempts()

    def renew() -> dict[str, Any]:
        attempt_id, token = _resolve_worker_attempt(
            service, call, arguments.attempt_id, arguments.attempt_token
        )
        if arguments.stage_id is not None:
            stages = _stages_for(call.caller.project)
            service.advance_stage(
                call.caller.project.id,
                attempt_id,
                arguments.stage_id,
                stages,
                attempt_token=token,
            )
        updated = service.renew_lease(
            call.caller.project.id,
            attempt_id,
            attempt_token=token,
            lease_seconds=arguments.lease_seconds,
            waiting=arguments.waiting,
        )
        return {
            **updated.summary(),
            "stage_name": updated.stage_name,
            "stage_instructions": updated.stage_instructions,
            "lease_expires_at": updated.lease_expires_at,
        }

    return await to_thread_joined(renew)


async def _attempt_complete(call: _AttemptCall, arguments: BaseModel) -> dict[str, Any]:
    assert isinstance(arguments, _AttemptComplete)
    service: TaskAttemptService = call.factory.task_attempts()

    def finish() -> dict[str, Any]:
        attempt_id, token = _resolve_worker_attempt(
            service, call, arguments.attempt_id, arguments.attempt_token
        )
        evidence = None
        if any(
            value is not None
            for value in (arguments.commit_sha, arguments.mr_url, arguments.test_summary)
        ):
            evidence = AttemptEvidence(
                commit_sha=arguments.commit_sha,
                mr_url=arguments.mr_url,
                test_summary=arguments.test_summary,
            )
        saved = service.complete(
            call.caller.project.id,
            attempt_id,
            arguments.result,
            attempt_token=token,
            evidence=evidence,
            outcome=arguments.outcome,
        )
        return saved.summary()

    return await to_thread_joined(finish)


async def _attempt_spawn_helper(call: _AttemptCall, arguments: BaseModel) -> dict[str, Any]:
    assert isinstance(arguments, _AttemptSpawnHelper)
    tickets.require_level(call.caller, LEVEL_EDIT)
    call.factory.require_coordination(call.caller.source_session_id, "Spawning helper attempts")
    service: TaskAttemptService = call.factory.task_attempts()

    def create() -> ExecutionAttempt:
        project_id = call.caller.project.id
        if call.factory.tickets.get_ticket(project_id, arguments.ticket_id) is None:
            raise OmnigentError(
                f"Ticket {arguments.ticket_id} not found", code=ErrorCode.NOT_FOUND
            )
        stages = _stages_for(call.caller.project)
        parent_attempt_id = arguments.parent_attempt_id
        if parent_attempt_id is None:
            active = service.active_attempt_for_worker(project_id, call.conversation.id)
            if active is not None:
                parent_attempt_id = active.id
        return service.spawn_helper(
            project_id,
            arguments.ticket_id,
            call.conversation.id,
            stages,
            parent_attempt_id=parent_attempt_id,
            stage_id=arguments.stage_id,
            brief=arguments.brief,
            access=arguments.access,
        )

    attempt = await to_thread_joined(create)
    attempt, spawned, error = await _maybe_spawn(call, service, attempt)
    return _spawn_payload(attempt, spawned=spawned, error=error)


async def _attempt_ack(call: _AttemptCall, arguments: BaseModel) -> dict[str, Any]:
    assert isinstance(arguments, _AttemptAck)
    tickets.require_level(call.caller, LEVEL_EDIT)
    service: TaskAttemptService = call.factory.task_attempts()

    def acknowledge() -> dict[str, Any]:
        return service.ack(
            call.caller.project.id,
            arguments.attempt_id,
            parent_session_id=call.conversation.id,
        ).summary()

    return await to_thread_joined(acknowledge)


async def _attempt_list(call: _AttemptCall, arguments: BaseModel) -> dict[str, Any]:
    assert isinstance(arguments, _AttemptList)
    tickets.require_level(call.caller, LEVEL_READ)
    service: TaskAttemptService = call.factory.task_attempts()
    if arguments.ticket_id is not None:
        return await to_thread_joined(
            service.ticket_summary,
            call.caller.project.id,
            arguments.ticket_id,
            session_id=call.conversation.id,
        )
    return await to_thread_joined(
        service.project_attempts_summary,
        call.caller.project.id,
        session_id=call.conversation.id,
    )


ATTEMPT_TOOLS: tuple[_ToolSpec, ...] = (
    _ToolSpec(
        "attempt_start",
        "Start a primary task-scoped execution attempt (depth=0) for a ticket using "
        "the project's configured Board stages. One worker may own the ticket across "
        "multiple active stages." + _SCOPE,
        _AttemptStart,
        _attempt_start,
    ),
    _ToolSpec(
        "attempt_renew",
        "Extend an active attempt's lease (e.g. while waiting on CI or human input) and "
        "optionally advance it to another active project stage using attempt_token." + _SCOPE,
        _AttemptRenew,
        _attempt_renew,
    ),
    _ToolSpec(
        "attempt_complete",
        "Persist the final result and structured evidence (commit_sha, mr_url, test_summary) "
        "on an active attempt before waking its parent session." + _SCOPE,
        _AttemptComplete,
        _attempt_complete,
    ),
    _ToolSpec(
        "attempt_spawn_helper",
        "Spawn an optional specialist helper (depth=1; max depth 1) under the Lead or "
        "primary task-scoped worker for independent review or parallel work." + _SCOPE,
        _AttemptSpawnHelper,
        _attempt_spawn_helper,
    ),
    _ToolSpec(
        "attempt_ack",
        "Parent only: acknowledge a delivered attempt wake so it reaches its terminal "
        "status and stops redelivering." + _SCOPE,
        _AttemptAck,
        _attempt_ack,
    ),
    _ToolSpec(
        "attempt_list",
        "List task-scoped execution attempts for one ticket or the whole project, "
        "with explicit status, stage_id, result, and evidence fields." + _SCOPE,
        _AttemptList,
        _attempt_list,
    ),
)
_BY_NAME = {spec.name: spec for spec in ATTEMPT_TOOLS}


class TaskAttemptToolProvider:
    """``FactoryToolProvider`` serving flag-gated task-attempt tools outside ``tools.py``."""

    def __init__(self, factory: "FactoryRuntime") -> None:
        self._factory = factory
        self._schemas = [
            {
                "name": spec.name,
                "description": spec.description,
                "inputSchema": _schema(spec.arguments),
            }
            for spec in ATTEMPT_TOOLS
        ]

    def tools(self) -> list[dict[str, Any]]:
        return self._schemas if task_attempts_enabled() else []

    async def call(
        self,
        conversation: Conversation,
        name: str,
        arguments: dict[str, Any],
        actor: dict[str, str] | None,
        *,
        request: Request | None = None,
    ) -> dict[str, Any]:
        if not task_attempts_enabled():
            return _err("Task attempts are disabled (OMNIGENT_FACTORY_TASK_SLIP=1 enables them)")
        spec = _BY_NAME.get(name)
        if spec is None:
            return _err(f"Unknown Factory tool {name!r}")
        try:
            parsed = spec.arguments.model_validate(arguments)
        except ValidationError as exc:
            problems = "; ".join(
                f"{'.'.join(map(str, error['loc'])) or 'arguments'}: {error['msg']}"
                for error in exc.errors(include_context=False)
            )
            return _err(f"Invalid arguments: {problems}")
        try:
            owner = getattr(request.state, "factory_credential_owner", None) if request else None
            caller = await to_thread_joined(self._caller, conversation, actor, owner)
            payload = await spec.run(
                _AttemptCall(self._factory, caller, conversation, request), parsed
            )
        except (OmnigentError, TaskAttemptError) as exc:
            return _err(exc.message if isinstance(exc, OmnigentError) else str(exc))
        except Exception:
            _logger.exception("Task attempt tool %s failed", name)
            return _err(f"{name} failed; try again")
        return _ok(payload)

    def _caller(
        self,
        conversation: Conversation,
        actor: dict[str, str] | None,
        credential_owner: str | None = None,
    ) -> FactoryCaller:
        turn = tool_turn((actor or {}).get("run_as") or None, actor)
        if not conversation.project_id:
            raise not_found()
        project = self._factory.project(conversation.project_id)
        if project is None or not self._factory.project_active(project):
            raise not_found()
        return agent_caller(
            self._factory,
            project,
            conversation.id,
            turn.user_id,
            turn.level_cap,
            conversation=conversation,
            credential_owner=credential_owner,
        )


def create_task_attempt_router(access: FactoryAccess) -> APIRouter:
    """Read-only HTTP summary route for Board cards (flag-gated)."""
    router = APIRouter(include_in_schema=False)

    async def _reader(request: Request, project_id: str) -> FactoryCaller:
        if not task_attempts_enabled():
            raise not_found()
        return await require_project(request, project_id, access, min_level=LEVEL_READ)

    reader = Annotated[FactoryCaller, Depends(_reader)]

    @router.get("/projects/{project_id}/factory/attempts")
    async def get_project_attempts(request: Request, caller: reader) -> dict[str, Any]:
        factory = factory_for(request, caller.project.user_id)
        return await asyncio.to_thread(
            factory.task_attempts().project_attempts_summary, caller.project.id
        )

    return router


def handle_task_attempt_turn_end(runtime: "FactoryRuntime", end: "SessionTurnEnd") -> None:
    """Preserve multi-turn ``depth=0`` workers on completed turns; finalize terminal failures."""
    if not task_attempts_enabled() or end.conversation.project_id is None:
        return
    try:
        service: TaskAttemptService = runtime.task_attempts()
        attempt = service.active_attempt_for_worker(
            end.conversation.project_id, end.conversation.id
        )
        if attempt is None:
            return
        closed = is_session_closed(
            end.conversation.labels,
            end.conversation.title,
            conversation_id=end.conversation.id,
        )
        if attempt.depth == 0:
            # Primary task-scoped workers survive ordinary turns (CI waits, steering, next stage).
            if end.status == "completed" and not closed:
                return
            outcome: TerminalStatus = (
                "cancelled" if end.status in ("cancelled", "interrupted") else "failed"
            )
            reason = (
                f"worker session closed without attempt_complete (last turn: {end.status})"
                if closed
                else f"worker turn ended with terminal status: {end.status}"
            )
        else:
            outcome = "completed" if end.status == "completed" else "failed"
            reason = f"helper turn ended: {end.status} (no attempt_complete result saved)"
        service.complete(
            end.conversation.project_id,
            attempt.id,
            reason,
            attempt_token=attempt.attempt_token,
            outcome=outcome,
        )
    except Exception:
        _logger.exception("Task attempt turn-end handler failed")


def should_suppress_review(
    runtime: "FactoryRuntime",
    project: Project,
    ticket: Ticket,
    event: TicketEvent,
    load_roles: Callable[[], dict[str, Any]],
) -> bool:
    """Suppress automatic persistent-Reviewer wakeups for task-owned tickets unless requested."""
    if not task_attempts_enabled():
        return False
    if not runtime.task_attempts().has_active_primary_attempt(project.id, ticket.id):
        return False
    if event.kind == "comment":
        reviewer_ids = set(reviewer_identities(factory_settings(project.config)))
        if reviewer_ids:
            roles = load_roles()
            names = {role.id: role.name for role in roles.values()}
            text = str(event.payload.get("text") or "")
            if any(rid in reviewer_ids for rid in mentioned_roles(text, names)):
                return False
            reviewer_sessions = {
                role.active_session_id
                for rid in reviewer_ids
                if (role := roles.get(rid)) is not None and role.active_session_id is not None
            }
            if event.actor.session_id in reviewer_sessions:
                return False
    return True


async def run_task_attempt_dispatch_pass(
    runtime: "FactoryRuntime",
    deliver: Callable[..., Awaitable[bool | None]],
    *,
    resolve: ResolveProjects | None = None,
    app: Any | None = None,
    owner_scope: Callable[[str | None], AbstractContextManager[object]] | None = None,
) -> int:
    """One bounded, owned-project-scoped sweep for lease expiry and wake redelivery."""
    if not task_attempts_enabled():
        return 0
    service: TaskAttemptService = runtime.task_attempts()
    try:
        project_ids = await asyncio.to_thread(service._store.list_project_ids)
    except Exception:
        _logger.warning("Task attempt project scan failed", exc_info=True)
        return 0
    if not project_ids:
        return 0
    if resolve is not None:
        try:
            owned = (await resolve(project_ids)).owned
        except Exception:
            _logger.warning("Task attempt ownership resolve failed", exc_info=True)
            return 0
        project_ids = [pid for pid in project_ids if pid in owned]
        if not project_ids:
            return 0
    target_app = _resolve_app(runtime, app)
    workspace_id = current_workspace_id()
    delivered_count = 0
    for project_id in project_ids:
        try:
            async with project_background_scope(
                runtime, workspace_id, project_id, owner_scope=owner_scope
            ) as project:
                if project is None or not await asyncio.to_thread(runtime.project_active, project):
                    continue
                try:
                    expiry = await asyncio.to_thread(
                        service.expire_leases, project_ids=[project_id]
                    )
                except Exception:
                    _logger.warning(
                        "Task attempt lease expiry failed for %s", project_id, exc_info=True
                    )
                    expiry = None
                if expiry is not None and target_app is not None:
                    for expired_attempt in expiry.expired:
                        if expired_attempt.worker_session_id:
                            try:
                                await cancel_attempt_session(runtime, target_app, expired_attempt)
                            except Exception:
                                _logger.warning(
                                    "Expired attempt interrupt failed for %s",
                                    expired_attempt.id,
                                    exc_info=True,
                                )
                try:
                    await asyncio.to_thread(
                        service.requeue_stale_unacked, project_ids=[project_id]
                    )
                except Exception:
                    _logger.warning(
                        "Task attempt stale wake requeue failed for %s",
                        project_id,
                        exc_info=True,
                    )
                wakes = await asyncio.to_thread(service.pending_wakes, project_ids=[project_id])
                for attempt in wakes:
                    try:
                        parent = await asyncio.to_thread(
                            runtime.session_conversation, attempt.parent_session_id
                        )
                        if parent is None or parent.project_id != attempt.project_id:
                            continue
                        actor_id = (
                            await asyncio.to_thread(runtime.owner_of_session, parent)
                            or project.user_id
                        )
                        claimed = await asyncio.to_thread(
                            service.claim_wake, attempt.project_id, attempt.id, attempt.wake_id
                        )
                        if claimed is None:
                            continue
                        try:
                            delivered = await deliver(
                                parent,
                                format_wake_message(claimed),
                                actor=TurnActor(actor_id, level_cap=None),
                                stable_id=claimed.wake_id,
                                automatic="ticket_update",
                            )
                        except Exception:
                            _logger.warning(
                                "Task attempt wake delivery failed for %s",
                                attempt.id,
                                exc_info=True,
                            )
                            delivered = False
                        if delivered:
                            delivered_count += 1
                        else:
                            await asyncio.to_thread(
                                service.release_wake_claim,
                                attempt.project_id,
                                attempt.id,
                                attempt.wake_id,
                            )
                    except Exception:
                        _logger.warning(
                            "Task attempt wake skipped for %s", attempt.id, exc_info=True
                        )
        except (
            BackgroundScopeUnavailableError,
            EnvelopeCipherUnavailableError,
            SessionLookupUnavailableError,
            TaskAttemptError,
            SQLAlchemyError,
        ) as exc:
            _logger.warning(
                "Skipped task-attempt dispatch for project %s (%s)",
                project_id,
                type(exc).__name__,
            )
        except Exception:
            _logger.warning(
                "Skipped task-attempt dispatch for project %s", project_id, exc_info=True
            )
    return delivered_count
