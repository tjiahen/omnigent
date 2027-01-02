"""Tests for flag-gated task-attempt provider, notifications, and HTTP wiring."""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from omnigent.db.db_models import workspace_scope
from omnigent.entities import Conversation, Project
from omnigent.errors import OmnigentError
from omnigent.factory import tools as factory_tools_module
from omnigent.factory.access import FactoryAccess, FactoryCaller
from omnigent.factory.background import OwnershipResult
from omnigent.factory.identity_store import REVIEWER_SETTING, ProjectIdentity
from omnigent.factory.module import register as register_factory_routes
from omnigent.factory.module import settings_view
from omnigent.factory.notification_outcomes import Decision
from omnigent.factory.notifications import FactoryNotifications, _Plan
from omnigent.factory.runtime import FactoryRuntime, SessionTurnEnd
from omnigent.factory.stages import Stages
from omnigent.factory.task_attempt_tools import (
    ATTEMPT_TOOLS,
    TaskAttemptToolProvider,
    bind_task_attempt_app,
    handle_task_attempt_turn_end,
    run_task_attempt_dispatch_pass,
)
from omnigent.factory.task_attempts import (
    TASK_ATTEMPTS_ENV_VAR,
    AttemptEvidence,
    task_attempts_enabled,
)
from omnigent.factory.ticket_store import (
    NOTIFICATION_DIGEST_PENDING,
    EventActor,
    Ticket,
    TicketEvent,
)
from omnigent.server.auth import LEVEL_MANAGE
from omnigent.stores.project_store.access import DefaultProjectAccessProvider
from omnigent.stores.project_store.sqlalchemy_store import SqlAlchemyProjectStore
from omnigent.util.session_lifecycle import CLOSED_LABEL_KEY, CLOSED_LABEL_VALUE

OWNER = "user-owner"


@pytest.fixture(autouse=True)
def _default_workspace(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    monkeypatch.delenv(TASK_ATTEMPTS_ENV_VAR, raising=False)
    with workspace_scope(0):
        yield


def _custom_stage_config(reviewer_id: str | None = None) -> dict[str, Any]:
    factory_cfg: dict[str, Any] = {
        "enabled": True,
        "stages": {
            "stages": [
                {
                    "id": "intake",
                    "name": "Intake",
                    "instructions": "Triage issue and reproduce.",
                },
                {
                    "id": "build",
                    "name": "Build",
                    "instructions": "Implement fix and run tests.",
                },
                {
                    "id": "security",
                    "name": "Security",
                    "instructions": "Verify auth and policy invariants.",
                },
                {"id": "ship", "name": "Ship", "is_complete": True},
            ]
        },
        "review_stage": "security",
    }
    if reviewer_id is not None:
        factory_cfg["reviewer_identity_ids"] = [reviewer_id]
    return {"factory": factory_cfg}


def _make_conversation(
    project_id: str,
    *,
    session_id: str | None = None,
    labels: dict[str, str] | None = None,
) -> Conversation:
    now = datetime.now(UTC)
    sid = session_id or uuid.uuid4().hex
    return Conversation(
        id=sid,
        root_conversation_id=sid,
        title="test",
        agent_id="agent-1",
        created_at=now,
        updated_at=now,
        project_id=project_id,
        labels=labels or {},
    )


class _StubConversationStore:
    def __init__(self, conversations: dict[str, Conversation]) -> None:
        self._conversations = conversations

    def get_conversation(
        self, conversation_id: str, *, label_keys: tuple[str, ...] = ()
    ) -> Conversation | None:
        return self._conversations.get(conversation_id)


def _make_runtime(
    db_uri: str,
    *,
    conversations: dict[str, Conversation] | None = None,
) -> tuple[FactoryRuntime, SqlAlchemyProjectStore]:
    project_store = SqlAlchemyProjectStore(db_uri)
    conv_store = _StubConversationStore(conversations if conversations is not None else {})
    runtime = FactoryRuntime(
        db_uri,
        enabled_for=lambda _uid: True,
        access_provider=DefaultProjectAccessProvider(),
        may_be_enabled=lambda: True,
        conversation_store=conv_store,  # type: ignore[arg-type]
        session_owner=lambda _conv: OWNER,
        project_store=project_store,
        register_session_delete_hook=False,
    )
    return runtime, project_store


def _create_project(
    runtime: FactoryRuntime,
    project_store: SqlAlchemyProjectStore,
    *,
    name: str = "Demo",
    reviewer_id: str | None = None,
) -> Project:
    project_id = uuid.uuid4().hex
    project_store.create(project_id, name, OWNER)
    runtime.settings.update(project_id, actor_user_id=OWNER, changes={"enabled": True})
    custom = _custom_stage_config(reviewer_id=reviewer_id)["factory"]
    runtime.settings.update_stages(
        project_id,
        actor=EventActor(user_id=OWNER),
        document=custom["stages"],
        moves={},
    )
    changes: dict[str, Any] = {"review_stage": "security"}
    if reviewer_id is not None:
        runtime.identities.create_identity(
            project_id,
            actor_user_id=OWNER,
            name="SecurityReviewer",
            instructions="Review security",
            identity_id=reviewer_id,
        )
        changes[REVIEWER_SETTING] = reviewer_id
    runtime.settings.update(project_id, actor_user_id=OWNER, changes=changes)
    stored = runtime.project(project_id)
    assert stored is not None
    return stored


def test_flag_off_has_zero_effect_and_tools_py_untouched(db_uri: str) -> None:
    assert task_attempts_enabled() is False

    # tools.py must remain completely free of attempt_* tools.
    core_tool_names = {tool.name for tool in factory_tools_module.TOOLS}
    attempt_tool_names = {spec.name for spec in ATTEMPT_TOOLS}
    assert core_tool_names.isdisjoint(attempt_tool_names)

    runtime, project_store = _make_runtime(db_uri)
    project = _create_project(runtime, project_store)
    provider = TaskAttemptToolProvider(runtime)
    runtime.register_tool_provider(provider)

    assert provider.tools() == []
    assert runtime.tool_schemas() == []

    lead = _make_conversation(project.id)
    res = asyncio.run(runtime.call_tool(lead, "attempt_list", {}, actor={"run_as": OWNER}))
    assert res["isError"] is True
    assert "Unknown Factory tool" in res["result"]["output"]

    # Direct provider call also refuses when flag is off.
    direct = asyncio.run(provider.call(lead, "attempt_list", {}, actor={"run_as": OWNER}))
    assert direct["isError"] is True

    # settings_view omits task_attempts_enabled when flag is off.
    snapshot = runtime.settings.snapshot(project)
    caller = FactoryCaller(user_id=OWNER, project=project, level=LEVEL_MANAGE)
    view = settings_view(
        snapshot,
        caller,
        lambda: (),
        beta_available=False,
        owner_handoffs_available=False,
        creator=caller.is_owner,
    )
    assert "task_attempts_enabled" not in view

    # Notifications subscribes zero extra hooks when flag is off (owned & unowned).
    async def _noop_deliver(*_a: Any, **_k: Any) -> bool:
        return True

    async def _owned(_ids: Any) -> set[str]:
        return set()

    owned_notif = FactoryNotifications(runtime, _noop_deliver, owned_projects=_owned)

    async def _check_hooks() -> None:
        owned_notif.start(turn_end_enabled=lambda: True)
        assert owned_notif._stops == []
        await owned_notif.stop()

        unowned_notif = FactoryNotifications(runtime, _noop_deliver)
        unowned_notif.start(turn_end_enabled=lambda: True)
        # Only the 2 standard hooks (on_ticket_events + wake on_turn_end), zero task hooks.
        assert len(unowned_notif._stops) == 2
        await unowned_notif.stop()

    asyncio.run(_check_hooks())

    # Dispatch pass runs zero queries when flag is off.
    assert asyncio.run(run_task_attempt_dispatch_pass(runtime, _noop_deliver)) == 0


def test_register_tool_provider_end_to_end_with_custom_stages(
    db_uri: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(TASK_ATTEMPTS_ENV_VAR, "1")
    assert task_attempts_enabled() is True

    conversations: dict[str, Conversation] = {}
    runtime, project_store = _make_runtime(db_uri, conversations=conversations)
    project = _create_project(runtime, project_store)

    lead = _make_conversation(project.id, session_id="lead-session")
    worker = _make_conversation(project.id, session_id="worker-session")
    helper = _make_conversation(project.id, session_id="helper-session")
    other = _make_conversation(project.id, session_id="other-session")
    for conv in (lead, worker, helper, other):
        conversations[conv.id] = conv

    runtime.register_tool_provider(TaskAttemptToolProvider(runtime))
    names = {schema["name"] for schema in runtime.tool_schemas()}
    assert names == {
        "attempt_start",
        "attempt_renew",
        "attempt_complete",
        "attempt_spawn_helper",
        "attempt_ack",
        "attempt_list",
    }

    async def call_json(conv: Conversation, tool: str, args: dict[str, Any]) -> tuple[bool, Any]:
        raw = await runtime.call_tool(conv, tool, args, actor={"run_as": OWNER})
        out = raw["result"]["output"]
        return raw["isError"], out if raw["isError"] else json.loads(out)

    ticket = runtime.tickets.create_ticket(
        project.id,
        title="Fix flaky build",
        description="CI flakes on webhook retry",
        actor=EventActor(user_id=OWNER),
        stage_id="intake",
    )

    # 1. Start primary attempt on custom project stages (defaults to "intake").
    is_err, started = asyncio.run(
        call_json(
            lead,
            "attempt_start",
            {
                "ticket_id": ticket.id,
                "brief": "Fix flaky build",
                "worker_session_id": worker.id,
            },
        )
    )
    assert not is_err, started
    assert started["stage_id"] == "intake"
    assert started["stage_name"] == "Intake"
    assert started["depth"] == 0
    assert started["attempt_number"] == 1
    assert started["status"] == "running"
    token = started["attempt_token"]

    # 2. Renew lease for CI wait + advance to custom stage "build".
    is_err, renewed = asyncio.run(
        call_json(
            worker,
            "attempt_renew",
            {
                "attempt_id": started["id"],
                "attempt_token": token,
                "stage_id": "build",
                "waiting": True,
                "lease_seconds": 600,
            },
        )
    )
    assert not is_err, started
    assert renewed["stage_id"] == "build"
    assert renewed["stage_name"] == "Build"
    assert renewed["status"] == "waiting"

    # 3. Stale token must be rejected on attempt_renew; live worker renew without token succeeds.
    is_err, bad = asyncio.run(
        call_json(
            worker,
            "attempt_renew",
            {
                "attempt_id": started["id"],
                "attempt_token": "stale-token",
                "waiting": False,
            },
        )
    )
    assert is_err and "stale or superseded" in bad

    is_err, resumed = asyncio.run(
        call_json(
            worker,
            "attempt_renew",
            {"waiting": False, "lease_seconds": 300},
        )
    )
    assert not is_err and resumed["id"] == started["id"] and resumed["status"] == "running"

    # 4. Primary worker spawns optional specialist helper (depth=1); depth=2 is rejected.
    is_err, spawned_helper = asyncio.run(
        call_json(
            worker,
            "attempt_spawn_helper",
            {
                "ticket_id": ticket.id,
                "stage_id": "security",
                "brief": "Audit auth headers",
                "access": "read",
            },
        )
    )
    assert not is_err, spawned_helper
    assert spawned_helper["depth"] == 1
    assert spawned_helper["parent_attempt_id"] == started["id"]
    assert spawned_helper["stage_id"] == "security"

    runtime.task_attempts().bind_worker(
        project.id, spawned_helper["id"], helper.id, attempt_token=spawned_helper["attempt_token"]
    )
    is_err, depth_err = asyncio.run(
        call_json(
            helper,
            "attempt_spawn_helper",
            {"ticket_id": ticket.id, "stage_id": "security", "brief": "Recursive helper"},
        )
    )
    assert is_err and "depth limit" in depth_err

    # 5. Complete primary attempt with structured evidence; non-parent ack rejected; parent acks.
    is_err, completed = asyncio.run(
        call_json(
            worker,
            "attempt_complete",
            {
                "result": "Fixed webhook retry race",
                "commit_sha": "deadbeef" * 5,
                "mr_url": "https://gitlab.example/mr/42",
                "test_summary": "pytest green",
            },
        )
    )
    assert not is_err, completed
    assert completed["status"] == "wake_pending"
    assert completed["evidence"]["commit_sha"] == "deadbeef" * 5
    assert "attempt_token" not in completed

    runtime.task_attempts().mark_delivered(project.id, started["id"])
    is_err, forbidden_ack = asyncio.run(
        call_json(other, "attempt_ack", {"attempt_id": started["id"]})
    )
    assert is_err and "Only the parent session" in forbidden_ack

    is_err, acked = asyncio.run(call_json(lead, "attempt_ack", {"attempt_id": started["id"]}))
    assert not is_err and acked["status"] == "completed"

    # 6. attempt_list strips attempt_token and returns explicit fields.
    is_err, listed = asyncio.run(call_json(lead, "attempt_list", {"ticket_id": ticket.id}))
    assert not is_err, listed
    assert listed["ticket_id"] == ticket.id
    assert len(listed["attempts"]) == 2
    assert all("attempt_token" not in item for item in listed["attempts"])


def test_turn_end_preserves_multiturn_primary_worker_and_handles_terminal_failure(
    db_uri: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(TASK_ATTEMPTS_ENV_VAR, "1")
    runtime, project_store = _make_runtime(db_uri)
    project = _create_project(runtime, project_store)
    stages = Stages.model_validate(project.config["factory"]["stages"])
    service = runtime.task_attempts()

    worker = _make_conversation(project.id, session_id="primary-worker")
    helper = _make_conversation(project.id, session_id="specialist-helper")

    primary = service.start_attempt(
        project.id, "t-multi", "lead-1", stages, worker_session_id=worker.id
    )
    sub = service.spawn_helper(
        project.id, "t-multi", worker.id, stages, parent_attempt_id=primary.id
    )
    service.bind_worker(project.id, sub.id, helper.id, attempt_token=sub.attempt_token)

    # Ordinary completed turn on open depth=0 worker MUST keep attempt running.
    handle_task_attempt_turn_end(runtime, SessionTurnEnd(worker, OWNER, "completed"))
    still_alive = service.get_attempt(project.id, primary.id)
    assert still_alive.status == "running"
    assert still_alive.result is None

    # Subsequent lease renewal with the original token still succeeds on Turn 2.
    renewed = service.renew_lease(
        project.id, primary.id, attempt_token=primary.attempt_token, lease_seconds=600
    )
    assert renewed.status == "running"

    # One-shot depth=1 specialist ending a turn without attempt_complete IS finalized.
    handle_task_attempt_turn_end(runtime, SessionTurnEnd(helper, OWNER, "completed"))
    sub_after = service.get_attempt(project.id, sub.id)
    assert sub_after.status == "wake_pending"
    assert sub_after.result is not None

    # Terminal failure on depth=0 worker finalizes into wake_pending with failed outcome.
    handle_task_attempt_turn_end(runtime, SessionTurnEnd(worker, OWNER, "failed"))
    primary_after = service.get_attempt(project.id, primary.id)
    assert primary_after.status == "wake_pending"
    assert primary_after.final_status == "failed"

    # Closed session on a new depth=0 worker also finalizes even if last turn was "completed".
    closed_worker = _make_conversation(
        project.id,
        session_id="closed-worker",
        labels={CLOSED_LABEL_KEY: CLOSED_LABEL_VALUE},
    )
    primary2 = service.start_attempt(
        project.id, "t-closed", "lead-1", stages, worker_session_id=closed_worker.id
    )
    handle_task_attempt_turn_end(runtime, SessionTurnEnd(closed_worker, OWNER, "completed"))
    assert service.get_attempt(project.id, primary2.id).status == "wake_pending"


def test_review_suppressed_for_task_owned_tickets_unless_explicitly_requested(
    db_uri: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    reviewer_id = uuid.uuid4().hex
    reviewer_session = _make_conversation("placeholder", session_id="reviewer-session")
    conversations: dict[str, Conversation] = {reviewer_session.id: reviewer_session}
    runtime, project_store = _make_runtime(db_uri, conversations=conversations)
    project = _create_project(runtime, project_store, reviewer_id=reviewer_id)
    reviewer_session = _make_conversation(project.id, session_id="reviewer-session")
    conversations[reviewer_session.id] = reviewer_session

    reviewer_role = ProjectIdentity(
        id=reviewer_id,
        project_id=project.id,
        name="SecurityReviewer",
        instructions="Review security",
        session_overrides={},
        active_session_id=reviewer_session.id,
        created_by_session_id=None,
        agent_id="agent-1",
        created_at=1,
        updated_at=1,
    )
    load_roles = lambda: {reviewer_id: reviewer_role}  # noqa: E731

    async def _noop_deliver(*_a: Any, **_k: Any) -> bool:
        return True

    notif = FactoryNotifications(runtime, _noop_deliver)

    ticket = Ticket(
        id="ticket-rev",
        project_id=project.id,
        number=1,
        title="Harden auth",
        description="",
        stage_id="security",
        labels=[],
        related_ids=[],
        latest_update="",
        requested_by=OWNER,
        comment_count=0,
        next_event_position=1,
        created_at=1,
        updated_at=1,
    )
    move_event = TicketEvent(
        id="ev-move",
        workspace_id=0,
        project_id=project.id,
        ticket_id=ticket.id,
        position=1,
        kind="updated",
        actor=EventActor(user_id=OWNER, session_id="worker-1"),
        payload={"changes": {"stage_id": "security"}},
        notification_state=0,
        created_at=2,
    )
    stages = Stages.model_validate(project.config["factory"]["stages"])

    # Create an active depth=0 attempt on the ticket.
    runtime.task_attempts().start_attempt(
        project.id, ticket.id, "lead-1", stages, worker_session_id="worker-1"
    )

    # With flag OFF, _review still wakes the persistent Reviewer normally.
    plan_off = notif._review(project, ticket, move_event, load_roles, Decision())
    assert isinstance(plan_off, _Plan)

    # With flag ON, automatic stage-move wakeup is suppressed for task-owned tickets.
    monkeypatch.setenv(TASK_ATTEMPTS_ENV_VAR, "1")
    plan_suppressed = notif._review(project, ticket, move_event, load_roles, Decision())
    assert plan_suppressed == NOTIFICATION_DIGEST_PENDING

    # An unmentioned agent comment is also suppressed.
    routine_comment = TicketEvent(
        id="ev-comment",
        workspace_id=0,
        project_id=project.id,
        ticket_id=ticket.id,
        position=2,
        kind="comment",
        actor=EventActor(user_id=OWNER, session_id="worker-1"),
        payload={"text": "Running extra checks now"},
        notification_state=0,
        created_at=3,
    )
    assert (
        notif._review(project, ticket, routine_comment, load_roles, Decision())
        == NOTIFICATION_DIGEST_PENDING
    )

    # Explicitly @-mentioning the Reviewer wakes it as requested.
    explicit_comment = TicketEvent(
        id="ev-mention",
        workspace_id=0,
        project_id=project.id,
        ticket_id=ticket.id,
        position=3,
        kind="comment",
        actor=EventActor(user_id=OWNER, session_id="worker-1"),
        payload={"text": "Please inspect this @SecurityReviewer"},
        notification_state=0,
        created_at=4,
    )
    plan_explicit = notif._review(project, ticket, explicit_comment, load_roles, Decision())
    assert isinstance(plan_explicit, _Plan)

    # A different ticket without an active task-scoped attempt still wakes the Reviewer.
    unowned_ticket = Ticket(
        id="ticket-normal",
        project_id=project.id,
        number=2,
        title="Normal ticket",
        description="",
        stage_id="security",
        labels=[],
        related_ids=[],
        latest_update="",
        requested_by=OWNER,
        comment_count=0,
        next_event_position=1,
        created_at=1,
        updated_at=1,
    )
    plan_normal = notif._review(project, unowned_ticket, move_event, load_roles, Decision())
    assert isinstance(plan_normal, _Plan)


def test_dispatch_pass_respects_owned_projects_and_avoids_unscoped_scans(
    db_uri: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(TASK_ATTEMPTS_ENV_VAR, "1")
    conversations: dict[str, Conversation] = {}
    runtime, project_store = _make_runtime(db_uri, conversations=conversations)
    proj_owned = _create_project(runtime, project_store, name="Owned")
    proj_other = _create_project(runtime, project_store, name="Other")

    lead_owned = _make_conversation(proj_owned.id, session_id="lead-owned")
    lead_other = _make_conversation(proj_other.id, session_id="lead-other")
    conversations[lead_owned.id] = lead_owned
    conversations[lead_other.id] = lead_other

    stages = Stages.model_validate(proj_owned.config["factory"]["stages"])
    service = runtime.task_attempts()

    att_owned = service.start_attempt(
        proj_owned.id, "t-owned", lead_owned.id, stages, worker_session_id="w-owned"
    )
    att_other = service.start_attempt(
        proj_other.id, "t-other", lead_other.id, stages, worker_session_id="w-other"
    )
    service.complete(
        proj_owned.id, att_owned.id, "done owned", attempt_token=att_owned.attempt_token
    )
    service.complete(
        proj_other.id, att_other.id, "done other", attempt_token=att_other.attempt_token
    )

    list_calls: list[Any] = []
    orig_list = service._store.list_project_ids

    def spy_list(project_ids: Any = None) -> list[str]:
        list_calls.append(project_ids)
        return orig_list(project_ids)

    monkeypatch.setattr(service._store, "list_project_ids", spy_list)

    delivered: list[tuple[str, str, str]] = []

    async def fake_deliver(
        session: Conversation, text: str, *, actor: Any, stable_id: str, automatic: str
    ) -> bool:
        delivered.append((session.id, stable_id, text))
        return True

    async def resolve_owned(project_ids: Any) -> OwnershipResult:
        owned = {pid for pid in project_ids if pid == proj_owned.id}
        return OwnershipResult(owned=owned, not_owned=set(project_ids) - owned)

    count = asyncio.run(
        run_task_attempt_dispatch_pass(runtime, fake_deliver, resolve=resolve_owned)
    )
    assert count == 1
    assert len(delivered) == 1
    assert delivered[0][0] == lead_owned.id
    assert delivered[0][1] == att_owned.wake_id
    assert service.get_attempt(proj_owned.id, att_owned.id).status == "delivered"
    # Non-owned project must stay untouched.
    assert service.get_attempt(proj_other.id, att_other.id).status == "wake_pending"
    # Exactly ONE unscoped discovery call (None); every subsequent call is scoped to owned IDs.
    unscoped_calls = [arg for arg in list_calls if arg is None]
    assert len(unscoped_calls) == 1
    assert all(arg == [proj_owned.id] for arg in list_calls if arg is not None)


def test_http_summary_endpoints_and_settings_flag(
    db_uri: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    runtime, project_store = _make_runtime(db_uri)
    project = _create_project(runtime, project_store)
    stages = Stages.model_validate(project.config["factory"]["stages"])
    service = runtime.task_attempts()
    service.start_attempt(project.id, "t-http", "lead-1", stages, worker_session_id="w-http")

    app = FastAPI()

    @app.exception_handler(OmnigentError)
    async def _handle_error(_request: Any, exc: OmnigentError) -> Any:
        from fastapi.responses import JSONResponse

        return JSONResponse({"detail": exc.message}, status_code=exc.http_status)

    app.state.factory = runtime
    app.state.project_store = project_store
    app.state.project_access_provider = DefaultProjectAccessProvider()
    app.state.factory_push = None
    app.state.settings_dispatch = SimpleNamespace(publish=lambda *_a, **_k: None)

    auth_calls = 0

    class _LocalAuth:
        def get_user_id(self, _request: Any) -> str:
            nonlocal auth_calls
            auth_calls += 1
            return OWNER

    access = FactoryAccess(
        auth_provider=_LocalAuth(),  # type: ignore[arg-type]
        conversation_store=runtime.conversation_store,  # type: ignore[arg-type]
        permission_store=None,
    )
    register_factory_routes(app, access)

    # Provider was registered via FactoryRuntime.register_tool_provider().
    assert any(isinstance(p, TaskAttemptToolProvider) for p in runtime._tool_providers)

    client = TestClient(app)

    # Flag OFF: HTTP endpoint returns 404 before auth/require_project runs (zero DB queries).
    assert client.get(f"/v1/projects/{project.id}/factory/attempts").status_code == 404
    assert auth_calls == 0
    settings_off = client.get(f"/v1/projects/{project.id}/factory")
    assert settings_off.status_code == 200
    assert "task_attempts_enabled" not in settings_off.json()

    # Flag ON: settings exposes task_attempts_enabled=True and endpoints return explicit payloads.
    monkeypatch.setenv(TASK_ATTEMPTS_ENV_VAR, "1")
    settings_on = client.get(f"/v1/projects/{project.id}/factory")
    assert settings_on.status_code == 200
    assert settings_on.json().get("task_attempts_enabled") is True

    proj_resp = client.get(f"/v1/projects/{project.id}/factory/attempts")
    assert proj_resp.status_code == 200
    proj_data = proj_resp.json()
    assert "t-http" in proj_data["by_ticket"]
    summary = proj_data["by_ticket"]["t-http"]
    assert summary["attempt_number"] == 1
    assert summary["stage_id"] == "intake"
    assert summary["status"] == "running"
    assert summary["worker_session_id"] == "w-http"
    assert "attempt_token" not in summary


def test_audit_hook_persists_durable_ticket_events_and_tolerates_missing_tickets(
    db_uri: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(TASK_ATTEMPTS_ENV_VAR, "1")
    runtime, project_store = _make_runtime(db_uri)
    project = _create_project(runtime, project_store)
    stages = Stages.model_validate(project.config["factory"]["stages"])
    service = runtime.task_attempts()

    ticket = runtime.tickets.create_ticket(
        project.id,
        title="Audit evidence ticket",
        description="Verify durable event trail",
        actor=EventActor(user_id=OWNER),
        stage_id="intake",
    )
    attempt = service.start_attempt(
        project.id, ticket.id, "lead-audit", stages, worker_session_id="w-audit"
    )
    service.complete(
        project.id,
        attempt.id,
        "Shipped fix",
        attempt_token=attempt.attempt_token,
        evidence=AttemptEvidence(
            commit_sha="a" * 40,
            mr_url="https://gitlab.example/mr/99",
            test_summary="15/15 green",
        ),
    )

    events = runtime.tickets.list_events(project.id, ticket.id).items
    audit_events = [e for e in events if e.kind == "execution"]
    kinds = [e.payload.get("kind") for e in audit_events]
    assert kinds == ["attempt_started", "attempt_completed"]
    completed_payload = audit_events[-1].payload
    assert completed_payload["attempt_id"] == attempt.id
    assert completed_payload["access"] == "write"
    assert completed_payload["result"] == "Shipped fix"
    assert completed_payload["evidence"]["commit_sha"] == "a" * 40
    assert completed_payload["evidence"]["mr_url"] == "https://gitlab.example/mr/99"

    # Missing/deleted tickets never fail the state transition in the preference store.
    orphan = service.start_attempt(
        project.id, "nonexistent-ticket-id", "lead-audit", stages, worker_session_id="w-orphan"
    )
    assert orphan.status == "running"


def test_supersede_and_lease_expiry_interrupt_workers_and_guard_missing_tickets(
    db_uri: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(TASK_ATTEMPTS_ENV_VAR, "1")
    conversations: dict[str, Conversation] = {}
    runtime, project_store = _make_runtime(db_uri, conversations=conversations)
    project = _create_project(runtime, project_store)
    lead = _make_conversation(project.id, session_id="lead-int")
    conversations[lead.id] = lead

    runtime.register_tool_provider(TaskAttemptToolProvider(runtime))

    events_order: list[tuple[str, str]] = []

    async def spy_create(_req: Any, _uid: str, _body: Any) -> Any:
        events_order.append(("spawn", "worker-new"))
        return SimpleNamespace(id="worker-new")

    class _StubDelivery:
        async def deliver(self, _sid: str, _req: Any) -> bool:
            return True

        async def interrupt(self, req: Any) -> None:
            events_order.append(("interrupt", req.session_id))

    fake_app = SimpleNamespace(
        state=SimpleNamespace(
            session_create=spy_create,
            turn_delivery=_StubDelivery(),
            policy_store=None,
        )
    )
    bind_task_attempt_app(runtime, fake_app)

    # Typoed / missing ticket_id is rejected before creating or spawning anything.
    missing_start = asyncio.run(
        runtime.call_tool(
            lead,
            "attempt_start",
            {"ticket_id": "missing-ticket", "brief": "oops"},
            actor={"run_as": OWNER},
        )
    )
    assert missing_start["isError"] is True
    assert "not found" in missing_start["result"]["output"]

    missing_helper = asyncio.run(
        runtime.call_tool(
            lead,
            "attempt_spawn_helper",
            {"ticket_id": "missing-ticket", "brief": "oops"},
            actor={"run_as": OWNER},
        )
    )
    assert missing_helper["isError"] is True
    assert "not found" in missing_helper["result"]["output"]
    assert events_order == []
    assert runtime.task_attempts().list_attempts(project.id) == []

    # Create a real ticket and start attempt #1 bound to worker-old.
    ticket = runtime.tickets.create_ticket(
        project.id,
        title="Interrupt test",
        description="Verify prior worker stop",
        actor=EventActor(user_id=OWNER),
        stage_id="intake",
    )
    first = asyncio.run(
        runtime.call_tool(
            lead,
            "attempt_start",
            {
                "ticket_id": ticket.id,
                "brief": "Attempt 1",
                "worker_session_id": "worker-old",
            },
            actor={"run_as": OWNER},
        )
    )
    assert not first["isError"]

    # Superseding attempt #1 must interrupt worker-old BEFORE spawning worker-new.
    second = asyncio.run(
        runtime.call_tool(
            lead,
            "attempt_start",
            {
                "ticket_id": ticket.id,
                "brief": "Attempt 2",
                "supersede_existing": True,
            },
            actor={"run_as": OWNER},
        )
    )
    assert not second["isError"], second["result"]["output"]
    assert events_order == [("interrupt", "worker-old"), ("spawn", "worker-new")]

    # Lease expiry during dispatch pass must also best-effort interrupt worker-new.
    second_data = json.loads(second["result"]["output"])
    service = runtime.task_attempts()

    def _force_expired(book: Any, _now: int) -> None:
        book.attempts[second_data["id"]].lease_expires_at = 1

    service._store.update(project.id, _force_expired)

    delivered: list[str] = []

    async def fake_deliver(
        _session: Conversation, _text: str, *, actor: Any, stable_id: str, automatic: str
    ) -> bool:
        delivered.append(stable_id)
        return True

    events_order.clear()
    count = asyncio.run(run_task_attempt_dispatch_pass(runtime, fake_deliver))
    assert count == 1
    assert events_order == [("interrupt", "worker-new")]
    assert len(delivered) == 1

    # Stale unacked redelivery must pass a new generation-scoped stable_id so a fresh turn runs.
    def _age_delivered(book: Any, _now: int) -> None:
        book.attempts[second_data["id"]].delivered_at = 1

    service._store.update(project.id, _age_delivered)
    count2 = asyncio.run(run_task_attempt_dispatch_pass(runtime, fake_deliver))
    assert count2 == 1
    assert len(delivered) == 2
    assert delivered[1] != delivered[0]
    assert delivered[1] == service.get_attempt(project.id, second_data["id"]).wake_id


def test_security_hardening_token_binding_parent_project_level_cap_and_fault_isolation(
    db_uri: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from contextlib import nullcontext

    from omnigent.factory.background import BackgroundScopeUnavailableError
    from omnigent.server.auth import LEVEL_EDIT

    monkeypatch.setenv(TASK_ATTEMPTS_ENV_VAR, "1")
    conversations: dict[str, Conversation] = {}
    runtime, project_store = _make_runtime(db_uri, conversations=conversations)
    proj_good = _create_project(runtime, project_store, name="Good")
    proj_bad = _create_project(runtime, project_store, name="Bad")

    lead_good = _make_conversation(proj_good.id, session_id="lead-good")
    worker_good = _make_conversation(proj_good.id, session_id="worker-good")
    intruder = _make_conversation(proj_good.id, session_id="intruder-session")
    foreign_parent = _make_conversation(proj_bad.id, session_id="foreign-parent")
    for conv in (lead_good, worker_good, intruder, foreign_parent):
        conversations[conv.id] = conv

    runtime.register_tool_provider(TaskAttemptToolProvider(runtime))
    stages = Stages.model_validate(proj_good.config["factory"]["stages"])
    service = runtime.task_attempts()

    ticket = runtime.tickets.create_ticket(
        proj_good.id,
        title="Security checks",
        description="Verify token binding and level_cap",
        actor=EventActor(user_id=OWNER),
        stage_id="intake",
    )

    # 1. Wrong-worker session with leaked (attempt_id, attempt_token) is rejected (FORBIDDEN).
    bound = service.start_attempt(
        proj_good.id, ticket.id, lead_good.id, stages, worker_session_id=worker_good.id
    )
    forged_renew = asyncio.run(
        runtime.call_tool(
            intruder,
            "attempt_renew",
            {"attempt_id": bound.id, "attempt_token": bound.attempt_token},
            actor={"run_as": OWNER},
        )
    )
    assert forged_renew["isError"] is True
    assert "bound worker session" in forged_renew["result"]["output"]

    forged_complete = asyncio.run(
        runtime.call_tool(
            intruder,
            "attempt_complete",
            {
                "attempt_id": bound.id,
                "attempt_token": bound.attempt_token,
                "result": "forged",
            },
            actor={"run_as": OWNER},
        )
    )
    assert forged_complete["isError"] is True
    assert "bound worker session" in forged_complete["result"]["output"]
    assert service.get_attempt(proj_good.id, bound.id).status == "running"

    # 2. level_cap and principal_id are forwarded on server-side spawn (no escalation).
    captured_spawn: list[dict[str, Any]] = []

    async def fake_spawn(
        _rt: Any,
        _app: Any,
        _svc: Any,
        att: Any,
        *,
        actor_user_id: str | None = None,
        level_cap: int | None = None,
        **_kwargs: Any,
    ) -> Any:
        captured_spawn.append({"actor_user_id": actor_user_id, "level_cap": level_cap})
        return att

    class _StubDelivery:
        async def deliver(self, _sid: str, _req: Any) -> bool:
            return True

    fake_app = SimpleNamespace(
        state=SimpleNamespace(
            session_create=lambda *_a, **_k: None,
            turn_delivery=_StubDelivery(),
            policy_store=None,
        )
    )
    bind_task_attempt_app(runtime, fake_app)
    monkeypatch.setattr("omnigent.factory.task_attempt_tools.spawn_attempt_session", fake_spawn)

    capped = asyncio.run(
        runtime.call_tool(
            lead_good,
            "attempt_start",
            {"ticket_id": ticket.id, "brief": "capped spawn", "supersede_existing": True},
            actor={"run_as": OWNER, "level_cap": str(LEVEL_EDIT)},
        )
    )
    assert not capped["isError"], capped["result"]["output"]
    assert captured_spawn == [{"actor_user_id": OWNER, "level_cap": LEVEL_EDIT}]

    # 3. parent.project_id mismatch guard prevents cross-project wake delivery.
    mismatched = service.start_attempt(
        proj_good.id,
        ticket.id,
        foreign_parent.id,
        stages,
        worker_session_id="w-mismatch",
        supersede_existing=True,
    )
    service.complete(
        proj_good.id, mismatched.id, "finished", attempt_token=mismatched.attempt_token
    )

    # 4. Per-project fault isolation: a failing owner_scope on proj_bad does not starve proj_good.
    ok_att = service.start_attempt(
        proj_good.id, "t-ok", lead_good.id, stages, worker_session_id="w-ok"
    )
    service.complete(proj_good.id, ok_att.id, "ok result", attempt_token=ok_att.attempt_token)
    bad_att = service.start_attempt(
        proj_bad.id, "t-bad", foreign_parent.id, stages, worker_session_id="w-bad"
    )
    service.complete(proj_bad.id, bad_att.id, "bad result", attempt_token=bad_att.attempt_token)

    delivered_to: list[str] = []

    async def fake_deliver(
        session: Conversation, _text: str, *, actor: Any, stable_id: str, automatic: str
    ) -> bool:
        delivered_to.append(session.id)
        return True

    def failing_owner_scope(user_id: str | None) -> Any:
        # Fail only on the first project if it's proj_bad; inject failure via monkeypatch below.
        return nullcontext()

    orig_bg_scope = runtime.project
    calls_for_bad = 0

    def flaky_project(project_id: str, *, refresh_gate: bool = True) -> Project | None:
        nonlocal calls_for_bad
        if project_id == proj_bad.id:
            calls_for_bad += 1
            raise BackgroundScopeUnavailableError("principal unavailable")
        return orig_bg_scope(project_id, refresh_gate=refresh_gate)

    monkeypatch.setattr(runtime, "project", flaky_project)

    delivered_count = asyncio.run(
        run_task_attempt_dispatch_pass(runtime, fake_deliver, owner_scope=failing_owner_scope)
    )
    assert calls_for_bad >= 1
    assert delivered_count == 1
    assert delivered_to == [lead_good.id]
    # Mismatched foreign_parent was NOT woken.
    assert service.get_attempt(proj_good.id, mismatched.id).status == "wake_pending"

    # 5. Unhandled dispatch exception inside notifications.run_pass does not starve ticket outbox.
    async def boom_dispatch(*_a: Any, **_k: Any) -> int:
        raise RuntimeError("unexpected dispatch failure")

    monkeypatch.setattr(
        "omnigent.factory.task_attempt_tools.run_task_attempt_dispatch_pass", boom_dispatch
    )
    notif = FactoryNotifications(runtime, fake_deliver)
    # run_pass must catch and continue instead of raising RuntimeError.
    asyncio.run(notif.run_pass())


def test_dispatch_isolates_poison_wake_and_stage_failures(
    db_uri: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(TASK_ATTEMPTS_ENV_VAR, "1")
    conversations: dict[str, Conversation] = {}
    runtime, project_store = _make_runtime(db_uri, conversations=conversations)
    project = _create_project(runtime, project_store)
    stages = Stages.model_validate(project.config["factory"]["stages"])
    service = runtime.task_attempts()
    attempts = []
    for name in ("lead-poison", "lead-good"):
        lead = _make_conversation(project.id, session_id=name)
        conversations[lead.id] = lead
        attempt = service.start_attempt(
            project.id, f"t-{name}", lead.id, stages, worker_session_id=f"w-{name}"
        )
        service.complete(project.id, attempt.id, "done", attempt_token=attempt.attempt_token)
        attempts.append(attempt)

    def _boom(**_kwargs: Any) -> Any:
        raise RuntimeError("poison expiry")

    monkeypatch.setattr(service, "expire_leases", _boom)
    delivered: list[str] = []

    async def fake_deliver(
        session: Conversation, _text: str, *, actor: Any, stable_id: str, automatic: str
    ) -> bool:
        if session.id == "lead-poison":
            raise RuntimeError("poison wake")
        delivered.append(session.id)
        return True

    assert asyncio.run(run_task_attempt_dispatch_pass(runtime, fake_deliver)) == 1
    assert delivered == ["lead-good"]
    assert service.get_attempt(project.id, attempts[0].id).status == "wake_pending"
    assert service.get_attempt(project.id, attempts[1].id).status == "delivered"


def test_wake_claim_bind_and_parent_scope_races(
    db_uri: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(TASK_ATTEMPTS_ENV_VAR, "1")
    conversations: dict[str, Conversation] = {}
    runtime, project_store = _make_runtime(db_uri, conversations=conversations)
    project = _create_project(runtime, project_store)
    lead = _make_conversation(project.id, session_id="lead-owner")
    other = _make_conversation(project.id, session_id="lead-other")
    conversations[lead.id] = lead
    conversations[other.id] = other
    stages = Stages.model_validate(project.config["factory"]["stages"])
    service = runtime.task_attempts()
    attempt = service.start_attempt(project.id, "t-race", lead.id, stages)
    bound = service.bind_worker(
        project.id, attempt.id, "worker-1", attempt_token=attempt.attempt_token
    )
    assert (
        service.bind_worker(
            project.id, attempt.id, "worker-1", attempt_token=attempt.attempt_token
        ).worker_session_id
        == "worker-1"
    )
    with pytest.raises(Exception, match="already bound"):
        service.bind_worker(
            project.id, attempt.id, "worker-2", attempt_token=attempt.attempt_token
        )
    helper = service.spawn_helper(
        project.id, "t-race", "worker-1", stages, parent_attempt_id=attempt.id, brief="check"
    )
    assert {a.id for a in service.list_attempts(project.id, session_id=lead.id)} == {
        attempt.id,
        helper.id,
    }
    assert service.list_attempts(project.id, session_id=other.id) == []

    service.complete(project.id, attempt.id, "done", attempt_token=bound.attempt_token)
    claimed = service.claim_wake(project.id, attempt.id, attempt.wake_id)
    assert claimed is not None and claimed.status == "delivered"
    assert service.claim_wake(project.id, attempt.id, attempt.wake_id) is None
    with pytest.raises(Exception, match="Only the parent"):
        service.ack(project.id, attempt.id, parent_session_id=other.id)
    # Parent turn end never acks a queued/delivered wake unseen.
    handle_task_attempt_turn_end(runtime, SessionTurnEnd(lead, OWNER, "completed"))
    assert service.get_attempt(project.id, attempt.id).status == "delivered"
    assert service.ack(project.id, attempt.id, parent_session_id=lead.id).status == "completed"

    async def fake_deliver(*_args: Any, **_kwargs: Any) -> bool:
        raise AssertionError("acked wake must not redeliver")

    assert asyncio.run(run_task_attempt_dispatch_pass(runtime, fake_deliver)) == 0
