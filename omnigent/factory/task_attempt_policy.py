"""Fail-closed tool policy and server-side session spawn for task attempts.

Enforces three invariants on every server-spawned attempt session:
1. Read-only attempts install ``allow_only_tools`` (including read-only skill tools)
   and immediately call :func:`invalidate_session_policy_specs_cache` before Turn 1.
2. Spawning fails closed if ``policy_store`` (for ``access="read"``) or
   ``turn_delivery`` is unavailable — never falling back to eager ``initial_items``.
3. ``worker_session_id`` is bound on the attempt *before* delivering Turn 1, and any
   failure during policy sync, bind, or initial delivery interrupts and deletes the
   orphan session with diagnostic logging.
"""

from __future__ import annotations

import asyncio
import hashlib
import inspect
import logging
import uuid
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from typing import Protocol

from fastapi import Request

from omnigent.db.db_models import current_workspace_id
from omnigent.factory.task_attempts import ExecutionAttempt, TaskAttemptService
from omnigent.inner._subprocess_lifecycle import to_thread_joined
from omnigent.mcp_selection import FACTORY_MCP_SERVICE
from omnigent.planes.api import SessionInterruptRequest, TurnDeliveryRequest
from omnigent.runtime.policies.builder import invalidate_session_policy_specs_cache
from omnigent.server.schemas import ProjectSessionCreateRequest
from omnigent.stores.policy_store import ManagedSessionPolicy

_logger = logging.getLogger(__name__)

TOOL_ALLOWLIST_HANDLER = "omnigent.policies.builtins.tool_allowlist.allow_only_tools"
TASK_ATTEMPT_POLICY_NAME = "__task_attempt_read_only"

_READ_ONLY_FACTORY_TOOLS: tuple[str, ...] = (
    "attempt_complete",
    "attempt_progress",
    "attempt_renew",
    "attempt_list",
    "ticket_get",
    "ticket_events",
    "artifact_list",
    "file_view",
)

#: Strict tool ceiling for ``access="read"`` attempts (e.g. independent review helpers).
#: Includes read-only file and skill tools; excludes write, edit, patch, shell, terminal,
#: ticket mutation, and approval tools.
READ_ONLY_ATTEMPT_TOOLS: frozenset[str] = frozenset(
    {
        "Read",
        "Grep",
        "Glob",
        "LS",
        "NotebookRead",
        "view_image",
        "sys_os_read",
        "read_text_file",
        "read",
        "grep",
        "glob",
        "read_file",
        "search_files",
        # Read-only skill & tool-lookup tools so read helpers can load assigned skills.
        "Skill",
        "load_skill",
        "read_skill_file",
        "ToolSearch",
        *(f"{FACTORY_MCP_SERVICE}__{tool}" for tool in _READ_ONLY_FACTORY_TOOLS),
        *(f"omnigent_factory__{tool}" for tool in _READ_ONLY_FACTORY_TOOLS),
    }
)


class _ConversationRef(Protocol):
    id: str
    agent_id: str | None


class _ProjectRef(Protocol):
    id: str
    user_id: str | None


class _SessionRef(Protocol):
    id: str


class PolicyStoreProtocol(Protocol):
    def sync_managed(
        self,
        session_id: str,
        policies: Sequence[ManagedSessionPolicy],
        *,
        manages: Callable[[str, str], bool],
    ) -> int: ...


class TurnDeliveryProtocol(Protocol):
    async def deliver(self, session_id: str, request: TurnDeliveryRequest) -> object: ...


class ConversationDeleteProtocol(Protocol):
    def delete_conversation(self, conversation_id: str) -> object: ...


class AttemptRuntimeProtocol(Protocol):
    def session_conversation(self, session_id: str) -> _ConversationRef | None: ...
    def project(self, project_id: str) -> _ProjectRef | None: ...


SessionCreateFn = Callable[[Request, str, ProjectSessionCreateRequest], Awaitable[_SessionRef]]
SessionInterruptFn = Callable[[SessionInterruptRequest], Awaitable[object]]


@dataclass(frozen=True)
class SpawnDependencies:
    """Explicit server dependencies for spawning, steering, and stopping attempt sessions."""

    session_create: SessionCreateFn | None = None
    policy_store: PolicyStoreProtocol | None = None
    turn_delivery: TurnDeliveryProtocol | None = None
    session_interrupt: SessionInterruptFn | None = None
    conversation_store: ConversationDeleteProtocol | None = None
    app: object | None = None


def spawn_deps_from_app(app: object | None) -> SpawnDependencies:
    """Extract typed spawn dependencies from a FastAPI app or ``SpawnDependencies``."""
    if isinstance(app, SpawnDependencies):
        return app
    state = getattr(app, "state", None) if app is not None else None
    if state is None:
        return SpawnDependencies()
    return SpawnDependencies(
        session_create=getattr(state, "session_create", None),
        policy_store=getattr(state, "policy_store", None),
        turn_delivery=getattr(state, "turn_delivery", None),
        session_interrupt=getattr(state, "session_interrupt", None),
        conversation_store=getattr(state, "conversation_store", None),
        app=app,
    )


def attempt_spawn_available(app_or_deps: object | None) -> bool:
    """Whether server-side session creation and deferred turn delivery are both wired."""
    deps = spawn_deps_from_app(app_or_deps)
    return deps.session_create is not None and deps.turn_delivery is not None


def _attempt_policy_id(project_id: str, attempt_id: str, session_id: str) -> str:
    digest = hashlib.sha256(f"task-attempt-policy:{project_id}:{attempt_id}:{session_id}".encode())
    return digest.hexdigest()[:32]


def _manages_attempt_policy(_policy_id: str, name: str) -> bool:
    return name == TASK_ATTEMPT_POLICY_NAME


def build_read_only_policy(
    project_id: str, attempt_id: str, session_id: str
) -> ManagedSessionPolicy:
    """Construct the managed ``allow_only_tools`` policy for a read-only attempt session."""
    return ManagedSessionPolicy(
        policy_id=_attempt_policy_id(project_id, attempt_id, session_id),
        name=TASK_ATTEMPT_POLICY_NAME,
        handler=TOOL_ALLOWLIST_HANDLER,
        factory_params={"groups": [], "tools": sorted(READ_ONLY_ATTEMPT_TOOLS)},
    )


def _sync_policy_and_invalidate(
    policy_store: PolicyStoreProtocol,
    session_id: str,
    policy: ManagedSessionPolicy,
) -> int:
    changed = policy_store.sync_managed(session_id, [policy], manages=_manages_attempt_policy)
    # Always evict the 30s in-process cache so a pre-warmed empty entry cannot bypass isolation.
    invalidate_session_policy_specs_cache(session_id)
    return changed


async def apply_read_only_policy(
    policy_store: PolicyStoreProtocol,
    project_id: str,
    attempt_id: str,
    session_id: str,
) -> ManagedSessionPolicy:
    """Install the read-only allowlist policy and evict the policy specs cache atomically."""
    policy = build_read_only_policy(project_id, attempt_id, session_id)
    await to_thread_joined(_sync_policy_and_invalidate, policy_store, session_id, policy)
    return policy


def build_attempt_prompt(attempt: ExecutionAttempt) -> str:
    """Build the initial worker prompt directly from configured stage metadata."""
    role = "primary task worker" if attempt.depth == 0 else "specialist helper"
    stage_label = attempt.stage_name or attempt.stage_id
    lines = [
        (
            f"You are the {role} for ticket {attempt.ticket_id} "
            f"(attempt #{attempt.attempt_number}, stage {stage_label} [{attempt.stage_id}], "
            f"access {attempt.access})."
        ),
        f"Attempt ID: {attempt.id} | Attempt token: {attempt.attempt_token}",
    ]
    if attempt.stage_instructions:
        lines.append(f"Stage instructions: {attempt.stage_instructions}")
    if attempt.brief:
        lines.append(f"\nBrief:\n{attempt.brief}")
    lines.append(
        "\nRecord milestones with attempt_progress and extend long waits (e.g. CI) with "
        "attempt_renew. When finished, call attempt_complete with your result, evidence "
        "(commit SHA, MR URL, test summary), and attempt_token. You cannot self-approve "
        "human sign-off gates."
    )
    return "\n".join(lines)


async def spawn_attempt_session(
    runtime: AttemptRuntimeProtocol,
    deps_or_app: object | None,
    service: TaskAttemptService,
    attempt: ExecutionAttempt,
    *,
    prompt_text: str | None = None,
) -> ExecutionAttempt:
    """Create, policy-lock, bind, and start an attempt session (fail closed, orphan-safe)."""
    deps = spawn_deps_from_app(deps_or_app)
    if deps.session_create is None:
        raise RuntimeError("session_create unavailable for attempt spawn")
    if deps.turn_delivery is None:
        # Fail closed: never launch eager initial_items before policy sync and worker binding.
        raise RuntimeError("turn_delivery unavailable; refusing fail-open attempt spawn")
    read_only = attempt.access == "read"
    if read_only and deps.policy_store is None:
        raise RuntimeError("policy_store unavailable for read-only attempt")

    parent = await asyncio.to_thread(runtime.session_conversation, attempt.parent_session_id)
    project = await asyncio.to_thread(runtime.project, attempt.project_id)
    if parent is None or project is None or not parent.agent_id or project.user_id is None:
        raise RuntimeError(f"parent session or project unavailable for attempt {attempt.id}")

    text = prompt_text if prompt_text is not None else build_attempt_prompt(attempt)
    role_tag = "worker" if attempt.depth == 0 else "helper"
    title_brief = (attempt.brief or attempt.stage_name or attempt.stage_id)[:48]
    body = ProjectSessionCreateRequest.model_validate(
        {
            "agent_id": parent.agent_id,
            "project_id": attempt.project_id,
            "parent_session_id": attempt.parent_session_id,
            "title": f"{role_tag} #{attempt.attempt_number}-{attempt.id[:6]}: {title_brief}",
        }
    )
    request = Request({"type": "http", "app": deps.app, "headers": [], "query_string": b""})
    session = await deps.session_create(request, project.user_id, body)
    session_id = str(session.id)

    try:
        if read_only:
            assert deps.policy_store is not None
            await apply_read_only_policy(
                deps.policy_store, attempt.project_id, attempt.id, session_id
            )
        # Bind worker_session_id BEFORE Turn 1 so fast completion/progress calls always match.
        bound = await to_thread_joined(
            service.bind_worker,
            attempt.project_id,
            attempt.id,
            session_id,
            attempt_token=attempt.attempt_token,
        )
        delivered = await deps.turn_delivery.deliver(
            session_id,
            TurnDeliveryRequest(
                workspace_id=current_workspace_id(),
                project_id=attempt.project_id,
                stable_id=uuid.uuid4().hex,
                text=text,
                user_id=project.user_id,
                automatic="ticket_update",
            ),
        )
        if not delivered:
            raise RuntimeError("failed to deliver initial prompt to attempt session")
        return bound
    except Exception:
        await cleanup_orphan_session(runtime, deps, attempt, session_id)
        raise


async def cleanup_orphan_session(
    runtime: AttemptRuntimeProtocol | None,
    deps_or_app: object | None,
    attempt: ExecutionAttempt,
    session_id: str,
) -> None:
    """Stop and delete an orphan session when post-create policy, bind, or delivery fails."""
    deps = spawn_deps_from_app(deps_or_app)
    try:
        await cancel_attempt_session(runtime, deps, attempt, session_id=session_id)
    except Exception:
        _logger.warning(
            "Failed to interrupt orphan attempt session %s for attempt %s",
            session_id,
            attempt.id,
            exc_info=True,
        )
    store = getattr(runtime, "conversation_store", None) or deps.conversation_store
    delete = getattr(store, "delete_conversation", None) if store is not None else None
    if delete is None:
        return
    try:
        result = delete(session_id)
        if inspect.isawaitable(result):
            await result
    except Exception:
        _logger.warning(
            "Failed to delete orphan attempt session %s for attempt %s",
            session_id,
            attempt.id,
            exc_info=True,
        )


async def steer_attempt_session(
    runtime: AttemptRuntimeProtocol,
    deps_or_app: object | None,
    attempt: ExecutionAttempt,
    message: str,
) -> bool:
    """Deliver a steering turn to an active attempt session."""
    deps = spawn_deps_from_app(deps_or_app)
    if deps.turn_delivery is None or not attempt.worker_session_id:
        return False
    project = await asyncio.to_thread(runtime.project, attempt.project_id)
    if project is None:
        return False
    delivered = await deps.turn_delivery.deliver(
        attempt.worker_session_id,
        TurnDeliveryRequest(
            workspace_id=current_workspace_id(),
            project_id=attempt.project_id,
            stable_id=uuid.uuid4().hex,
            text=(
                f"[Steer for ticket {attempt.ticket_id} attempt #{attempt.attempt_number}] "
                f"{message}"
            ),
            user_id=project.user_id,
            automatic="ticket_update",
        ),
    )
    return bool(delivered)


async def cancel_attempt_session(
    runtime: AttemptRuntimeProtocol | None,
    deps_or_app: object | None,
    attempt: ExecutionAttempt,
    *,
    session_id: str | None = None,
) -> bool:
    """Request ordinary Stop for an attempt session via ``omnigent.planes`` interrupt contract."""
    del runtime
    deps = spawn_deps_from_app(deps_or_app)
    target_session_id = session_id or attempt.worker_session_id
    if not target_session_id:
        return False
    plane_interrupt = getattr(deps.turn_delivery, "interrupt", None)
    handler = plane_interrupt if callable(plane_interrupt) else deps.session_interrupt
    if handler is None:
        return False
    interrupt_req = SessionInterruptRequest(
        workspace_id=current_workspace_id(),
        project_id=attempt.project_id,
        session_id=target_session_id,
    )
    try:
        res = handler(interrupt_req)
        if inspect.isawaitable(res):
            await res
    except Exception:
        _logger.warning(
            "Failed to stop attempt session %s for attempt %s",
            target_session_id,
            attempt.id,
            exc_info=True,
        )
        return False
    return True
