"""Tests for task-scoped execution attempts, fencing, durability, and fail-closed policies."""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from types import SimpleNamespace

import pytest

from omnigent.db.db_models import SqlPreference, workspace_scope
from omnigent.factory.stages import Stage, Stages
from omnigent.factory.task_attempt_policy import (
    READ_ONLY_ATTEMPT_TOOLS,
    SpawnDependencies,
    attempt_spawn_available,
    build_attempt_prompt,
    spawn_attempt_session,
)
from omnigent.factory.task_attempts import (
    MAX_SPAWN_DEPTH,
    TASK_ATTEMPTS_KEY_PREFIX,
    TASK_ATTEMPTS_VALUE_MAX_BYTES,
    AttemptAuditEvent,
    AttemptEvidence,
    ExecutionAttempt,
    SqlAlchemyTaskAttemptStore,
    TaskAttemptBook,
    TaskAttemptError,
    TaskAttemptService,
    audit_event_payload,
    format_wake_message,
    task_attempts_enabled,
)
from omnigent.planes.api import SessionInterruptRequest
from omnigent.policies.builtins.tool_allowlist import allow_only_tools
from omnigent.runtime.policies.builder import (
    _load_session_policy_specs,
    invalidate_session_policy_specs_cache,
)
from omnigent.server.schemas import ProjectSessionCreateRequest
from omnigent.stores.policy_store.sqlalchemy_store import SqlAlchemyPolicyStore

PROJECT = "a" * 32


@pytest.fixture(autouse=True)
def _default_workspace() -> Iterator[None]:
    with workspace_scope(0):
        yield


def _custom_stages() -> Stages:
    return Stages(
        stages=[
            Stage(id="intake", name="Intake", instructions="Reproduce issue and locate files."),
            Stage(id="build", name="Build", instructions="Implement fix and run unit tests."),
            Stage(id="security", name="Security", instructions="Check auth and policy bounds."),
            Stage(id="ship", name="Ship", is_complete=True, outcome="done"),
            Stage(id="dropped", name="Dropped", is_complete=True, outcome="cancelled"),
        ]
    )


def test_arbitrary_custom_stages_advance_without_hardcoded_names(db_uri: str) -> None:
    stages = _custom_stages()
    service = TaskAttemptService(SqlAlchemyTaskAttemptStore(db_uri), lease_seconds=60)

    # Default stage uses project_stages.initial ("intake"), carrying <=500-char instructions.
    attempt = service.start_attempt(
        PROJECT,
        "ticket-1",
        "lead-1",
        stages,
        brief="Fix flaky webhook",
        worker_session_id="worker-1",
    )
    assert attempt.stage_id == "intake"
    assert attempt.stage_name == "Intake"
    assert attempt.stage_instructions == "Reproduce issue and locate files."
    assert attempt.depth == 0 and attempt.attempt_number == 1 and attempt.status == "running"

    # Single task-scoped worker advances cleanly across custom active stages.
    in_build = service.advance_stage(
        PROJECT, attempt.id, "build", stages, attempt_token=attempt.attempt_token
    )
    assert in_build.stage_id == "build" and in_build.stage_name == "Build"
    assert in_build.stage_instructions == "Implement fix and run unit tests."

    in_sec = service.advance_stage(
        PROJECT, attempt.id, "security", stages, attempt_token=attempt.attempt_token
    )
    assert in_sec.stage_id == "security" and in_sec.stage_name == "Security"

    # Unknown and complete stages are rejected.
    with pytest.raises(TaskAttemptError, match="unknown stage"):
        service.advance_stage(
            PROJECT, attempt.id, "triage", stages, attempt_token=attempt.attempt_token
        )
    with pytest.raises(TaskAttemptError, match="complete stage"):
        service.advance_stage(
            PROJECT, attempt.id, "ship", stages, attempt_token=attempt.attempt_token
        )
    with pytest.raises(TaskAttemptError, match="complete stage"):
        service.start_attempt(PROJECT, "ticket-2", "lead-1", stages, stage_id="ship")
    with pytest.raises(TaskAttemptError, match="complete stage"):
        service.start_attempt(PROJECT, "ticket-2", "lead-1", stages, stage_id="dropped")


def test_attempt_number_above_two_parses_cleanly_without_silent_drop(db_uri: str) -> None:
    stages = _custom_stages()
    store = SqlAlchemyTaskAttemptStore(db_uri)
    service = TaskAttemptService(store, lease_seconds=60)

    attempts: list[ExecutionAttempt] = []
    for idx in range(1, 5):
        att = service.start_attempt(
            PROJECT,
            "ticket-retry",
            "lead-1",
            stages,
            stage_id="build",
            worker_session_id=f"worker-{idx}",
            supersede_existing=idx > 1,
        )
        assert att.attempt_number == idx
        attempts.append(att)

    # Re-read from persisted JSON in SqlPreference: attempt_number 3 and 4 survive intact.
    reloaded = store.get_book(PROJECT).for_ticket("ticket-retry")
    assert [a.attempt_number for a in reloaded] == [1, 2, 3, 4]
    assert [a.status for a in reloaded] == ["cancelled", "cancelled", "cancelled", "running"]

    # Direct model validation also accepts arbitrary attempt_number >= 1.
    high = ExecutionAttempt.model_validate(
        {**attempts[-1].model_dump(mode="json"), "attempt_number": 9}
    )
    assert high.attempt_number == 9


def test_attempt_token_rejects_stale_writes_from_superseded_attempt(db_uri: str) -> None:
    stages = _custom_stages()
    audit_events: list[AttemptAuditEvent] = []
    service = TaskAttemptService(
        SqlAlchemyTaskAttemptStore(db_uri), audit_hook=audit_events.append, lease_seconds=60
    )

    att1 = service.start_attempt(
        PROJECT, "ticket-fence", "lead-1", stages, worker_session_id="worker-1"
    )
    stale_token = att1.attempt_token

    att2 = service.start_attempt(
        PROJECT,
        "ticket-fence",
        "lead-1",
        stages,
        worker_session_id="worker-2",
        supersede_existing=True,
    )
    assert att2.attempt_number == 2 and att2.attempt_token != stale_token

    # Superseded attempt 1 cannot renew lease, advance stage, or complete.
    with pytest.raises(TaskAttemptError, match="stale or superseded"):
        service.renew_lease(PROJECT, att1.id, attempt_token=stale_token)
    with pytest.raises(TaskAttemptError, match="stale or superseded"):
        service.advance_stage(PROJECT, att1.id, "build", stages, attempt_token=stale_token)
    with pytest.raises(TaskAttemptError, match="stale or superseded"):
        service.complete(PROJECT, att1.id, "stale output", attempt_token=stale_token)

    # Attempt 1's stale token is also rejected against attempt 2.
    with pytest.raises(TaskAttemptError, match="stale or superseded"):
        service.complete(PROJECT, att2.id, "wrong token", attempt_token=stale_token)

    # Attempt 2 succeeds with its own token and emits structured audit evidence.
    done = service.complete(
        PROJECT,
        att2.id,
        "fixed and verified",
        attempt_token=att2.attempt_token,
        evidence=AttemptEvidence(
            commit_sha="deadbeef" * 5,
            mr_url="https://example.test/mr/42",
            test_summary="32/32 passed",
        ),
    )
    assert done.status == "wake_pending"
    assert done.evidence.commit_sha == "deadbeef" * 5
    assert [e.kind for e in audit_events] == [
        "attempt_started",
        "attempt_superseded",
        "attempt_started",
        "attempt_completed",
    ]
    payload = audit_event_payload(audit_events[-1])
    assert payload["attempt_number"] == 2
    assert payload["access"] == "write"
    assert payload["evidence"]["test_summary"] == "32/32 passed"


def test_max_spawn_depth_allows_depth_one_and_rejects_depth_two(db_uri: str) -> None:
    stages = _custom_stages()
    audit_events: list[AttemptAuditEvent] = []
    service = TaskAttemptService(
        SqlAlchemyTaskAttemptStore(db_uri), audit_hook=audit_events.append
    )
    assert MAX_SPAWN_DEPTH == 1

    primary = service.start_attempt(
        PROJECT, "ticket-depth", "lead-1", stages, stage_id="build", worker_session_id="worker-0"
    )
    assert primary.depth == 0

    # Primary worker (depth=0) spawns specialist helper (depth=1).
    specialist = service.spawn_helper(
        PROJECT,
        "ticket-depth",
        "worker-0",
        stages,
        parent_attempt_id=primary.id,
        stage_id="security",
        brief="Independent security review",
        access="read",
    )
    assert specialist.depth == 1
    assert specialist.parent_attempt_id == primary.id
    assert specialist.attempt_number == 2
    assert audit_event_payload(audit_events[-1])["access"] == "read"
    specialist = service.bind_worker(
        PROJECT, specialist.id, "helper-1", attempt_token=specialist.attempt_token
    )

    # Lead may also directly spawn a depth=1 optional specialist helper.
    lead_helper = service.spawn_helper(
        PROJECT,
        "ticket-depth",
        "lead-1",
        stages,
        stage_id="security",
        brief="Second opinion",
        access="read",
    )
    assert lead_helper.depth == 1 and lead_helper.parent_attempt_id is None

    # Specialist helper (depth=1) cannot spawn a depth=2 child via parent_attempt_id...
    with pytest.raises(TaskAttemptError, match=r"spawn depth limit reached \(max 1\)"):
        service.spawn_helper(
            PROJECT,
            "ticket-depth",
            "helper-1",
            stages,
            parent_attempt_id=specialist.id,
            stage_id="security",
            brief="nested child",
        )
    # ...nor by omitting parent_attempt_id while calling from helper-1's worker session...
    with pytest.raises(TaskAttemptError, match=r"spawn depth limit reached \(max 1\)"):
        service.spawn_helper(
            PROJECT,
            "ticket-depth",
            "helper-1",
            stages,
            stage_id="security",
            brief="nested child without parent_attempt_id",
        )
    # ...nor by passing the ticket's depth=0 primary parent_attempt_id to bypass depth=1!
    with pytest.raises(TaskAttemptError, match=r"spawn depth limit reached \(max 1\)"):
        service.spawn_helper(
            PROJECT,
            "ticket-depth",
            "helper-1",
            stages,
            parent_attempt_id=primary.id,
            stage_id="security",
            brief="bypass depth limit via depth-0 parent_attempt_id",
        )
    # A different depth=0 worker session cannot forge another worker's parent_attempt_id.
    other_primary = service.start_attempt(
        PROJECT, "ticket-other", "lead-1", stages, stage_id="build", worker_session_id="worker-99"
    )
    with pytest.raises(TaskAttemptError, match="does not belong to caller session"):
        service.spawn_helper(
            PROJECT,
            "ticket-depth",
            other_primary.worker_session_id or "worker-99",
            stages,
            parent_attempt_id=primary.id,
            stage_id="security",
            brief="cross-worker parent_attempt_id spoof",
        )


def test_lease_renewal_for_ci_wait_and_ack_succeeds_at_capacity(db_uri: str) -> None:
    stages = _custom_stages()
    now = [1_700_000_000]
    store = SqlAlchemyTaskAttemptStore(db_uri)
    service = TaskAttemptService(store, lease_seconds=60, clock=lambda: now[0])

    att = service.start_attempt(
        PROJECT, "ticket-ci", "lead-1", stages, worker_session_id="worker-ci"
    )
    assert att.lease_expires_at == now[0] + 60

    # Enter waiting status for a 15-minute CI pipeline via renew_lease.
    now[0] += 50
    waiting = service.renew_lease(
        PROJECT, att.id, attempt_token=att.attempt_token, lease_seconds=900, waiting=True
    )
    assert waiting.status == "waiting" and waiting.lease_expires_at == now[0] + 900
    assert service.expire_leases(now=now[0] + 600, project_ids=[PROJECT]).expired == ()

    # Resume running, complete, deliver, and verify ack() succeeds even when row exceeds 256 KB.
    now[0] += 600
    resumed = service.renew_lease(PROJECT, att.id, attempt_token=att.attempt_token, waiting=False)
    assert resumed.status == "running"
    finished = service.complete(
        PROJECT, att.id, "CI green and checks pass", attempt_token=att.attempt_token
    )
    service.mark_delivered(PROJECT, finished.id)

    # Pack the preference row right past TASK_ATTEMPTS_VALUE_MAX_BYTES with unacked attempts.
    with store._session_immediate("seed_near_cap") as session:
        row = session.get(SqlPreference, (0, "", f"{TASK_ATTEMPTS_KEY_PREFIX}{PROJECT}"))
        assert row is not None
        book = TaskAttemptBook.parse(row.value)
        for i in range(60):
            filler_id = f"filler-{i:03d}"
            book.attempts[filler_id] = ExecutionAttempt(
                id=filler_id,
                project_id=PROJECT,
                ticket_id=f"tk-{i}",
                parent_session_id="lead-1",
                attempt_number=1,
                stage_id="build",
                stage_name="Build",
                stage_instructions="x" * 400,
                brief="b" * 1800,
                attempt_token=f"tok-{i}",
                status="delivered",
                final_status="completed",
                result="r" * 3500,
                wake_id=f"{i:032x}",
                delivered_at=now[0],
                created_at=now[0],
                updated_at=now[0],
            )
        row.value = book.serialized()
        assert len(row.value.encode("utf-8")) > TASK_ATTEMPTS_VALUE_MAX_BYTES

    acked = service.ack(PROJECT, finished.id)
    assert acked.status == "completed" and acked.updated_at == now[0]


def test_result_persisted_before_wake_and_stable_wake_id_across_redeliveries(
    db_uri: str,
) -> None:
    stages = _custom_stages()
    now = [1_700_000_000]
    service = TaskAttemptService(
        SqlAlchemyTaskAttemptStore(db_uri), lease_seconds=60, clock=lambda: now[0]
    )

    att = service.start_attempt(
        PROJECT, "ticket-wake", "lead-1", stages, worker_session_id="worker-w"
    )
    with pytest.raises(TaskAttemptError, match="cannot ack"):
        service.ack(PROJECT, att.id)

    # Complete persists result + enters wake_pending atomically.
    pending = service.complete(PROJECT, att.id, "patched timeout", attempt_token=att.attempt_token)
    assert pending.status == "wake_pending" and pending.result == "patched timeout"
    gen0_wake_id = pending.wake_id
    # Generation 0 wake_id is deterministic and idempotent across repeated dispatches.
    assert len(gen0_wake_id) == 32
    assert service.pending_wakes(project_ids=[PROJECT])[0].wake_id == gen0_wake_id
    assert [w.id for w in service.pending_wakes(project_ids=[PROJECT])] == [att.id]
    assert att.id in format_wake_message(pending)

    # Deliver -> stale requeue rotates to generation-1 wake_id so deliver_turn_result admits
    # a fresh turn while staying idempotent within generation 1.
    delivered = service.mark_delivered(PROJECT, att.id)
    assert delivered.status == "delivered" and delivered.delivered_at == now[0]
    assert service.requeue_stale_unacked(now=now[0] + 59, project_ids=[PROJECT]) == []

    requeued = service.requeue_stale_unacked(
        now=now[0] + 60, project_ids=[PROJECT], max_redeliveries=2
    )
    assert len(requeued) == 1
    assert requeued[0].status == "wake_pending"
    assert requeued[0].redelivery_count == 1
    gen1_wake_id = requeued[0].wake_id
    assert gen1_wake_id != gen0_wake_id and len(gen1_wake_id) == 32
    assert service.pending_wakes(project_ids=[PROJECT])[0].wake_id == gen1_wake_id

    # Second redelivery rotates to generation-2 wake_id; third is capped by max_redeliveries=2.
    service.mark_delivered(PROJECT, att.id)
    requeued2 = service.requeue_stale_unacked(
        now=now[0] + 200, project_ids=[PROJECT], max_redeliveries=2
    )
    assert len(requeued2) == 1
    assert requeued2[0].redelivery_count == 2
    assert requeued2[0].wake_id not in (gen0_wake_id, gen1_wake_id)
    service.mark_delivered(PROJECT, att.id)
    assert (
        service.requeue_stale_unacked(now=now[0] + 400, project_ids=[PROJECT], max_redeliveries=2)
        == []
    )

    # Summaries strip attempt_token and pick primary depth=0 attempt for by_ticket.
    summary = service.project_attempts_summary(PROJECT)
    assert "attempt_token" not in summary["by_ticket"]["ticket-wake"]
    assert summary["by_ticket"]["ticket-wake"]["attempt_number"] == 1


def test_policy_sync_invalidates_cache_fails_closed_allows_skills_and_cleans_orphan(
    db_uri: str,
) -> None:
    stages = _custom_stages()
    service = TaskAttemptService(SqlAlchemyTaskAttemptStore(db_uri), lease_seconds=60)
    policy_store = SqlAlchemyPolicyStore(db_uri)
    runtime = SimpleNamespace(
        session_conversation=lambda sid: SimpleNamespace(id=sid, agent_id="agent-1"),
        project=lambda pid: SimpleNamespace(id=pid, user_id="owner-1"),
    )

    # 1. Fail closed when turn_delivery is None (zero sessions created!).
    created_sessions: list[str] = []

    async def should_not_create(request: object, user_id: str, body: object) -> object:
        created_sessions.append("created")
        return SimpleNamespace(id="9" * 32)

    ro_attempt = service.spawn_helper(
        PROJECT, "ticket-pol", "lead-1", stages, stage_id="security", brief="audit", access="read"
    )
    no_delivery = SpawnDependencies(
        session_create=should_not_create,  # type: ignore[arg-type]
        policy_store=policy_store,
        turn_delivery=None,
    )
    assert not attempt_spawn_available(no_delivery)
    with pytest.raises(RuntimeError, match="turn_delivery unavailable"):
        asyncio.run(spawn_attempt_session(runtime, no_delivery, service, ro_attempt))
    assert created_sessions == []

    # 2. Fail closed when policy_store is None for access="read".
    async def ok_deliver_noop(session_id: str, req: object) -> bool:
        return True

    no_policy = SpawnDependencies(
        session_create=should_not_create,  # type: ignore[arg-type]
        policy_store=None,
        turn_delivery=SimpleNamespace(deliver=ok_deliver_noop),
    )
    with pytest.raises(RuntimeError, match="policy_store unavailable"):
        asyncio.run(spawn_attempt_session(runtime, no_policy, service, ro_attempt))
    assert created_sessions == []

    # 3. Cache invalidation + strict ordering: create -> sync+invalidate -> bind -> deliver.
    sid = "1" * 32
    invalidate_session_policy_specs_cache(sid)
    order: list[str] = []
    deliver_saw_policies: list[int] = []
    deliver_saw_worker: list[str | None] = []

    async def create_warming_cache(request: object, user_id: str, body: object) -> object:
        # Warm the 30s policy cache with [] before create() returns (mimics runner init).
        assert _load_session_policy_specs(sid, policy_store) == []
        assert not getattr(body, "initial_items", None)
        order.append("create")
        return SimpleNamespace(id=sid)

    async def check_deliver(session_id: str, req: object) -> bool:
        order.append("deliver")
        deliver_saw_policies.append(len(_load_session_policy_specs(session_id, policy_store)))
        deliver_saw_worker.append(service.get_attempt(PROJECT, ro_attempt.id).worker_session_id)
        return True

    deps = SpawnDependencies(
        session_create=create_warming_cache,  # type: ignore[arg-type]
        policy_store=policy_store,
        turn_delivery=SimpleNamespace(deliver=check_deliver),
    )
    bound = asyncio.run(spawn_attempt_session(runtime, deps, service, ro_attempt))
    assert bound.worker_session_id == sid and bound.status == "running"
    assert order == ["create", "deliver"]
    assert deliver_saw_policies == [1]  # cache was invalidated immediately after sync_managed!
    assert deliver_saw_worker == [sid]  # worker_session_id bound BEFORE Turn 1 delivery!
    assert "Security" in build_attempt_prompt(ro_attempt)

    # 4. Read-only allowlist allows read + skill tools and denies write/shell/mutation tools.
    evaluate = allow_only_tools(groups=[], tools=sorted(READ_ONLY_ATTEMPT_TOOLS))
    for allowed_tool in (
        "Read",
        "Grep",
        "Skill",
        "load_skill",
        "read_skill_file",
        "ToolSearch",
        "_omnigent_factory__attempt_complete",
        "mcp__omnigent__omnigent_factory__attempt_complete",
    ):
        assert evaluate({"type": "tool_call", "data": {"name": allowed_tool}}) is None
    for denied_tool in (
        "Write",
        "Edit",
        "Bash",
        "exec_command",
        "_omnigent_factory__ticket_update",
        "_omnigent_factory__attempt_progress",
    ):
        assert evaluate({"type": "tool_call", "data": {"name": denied_tool}}) is not None

    # 5. Orphan cleanup triggers when bind_worker fails (e.g. attempt cancelled mid-spawn).
    orphan_sid = "2" * 32
    interrupted: list[SessionInterruptRequest] = []
    deleted: list[str] = []
    att_cancel = service.spawn_helper(
        PROJECT, "ticket-pol", "lead-1", stages, stage_id="security", access="read"
    )

    async def create_then_cancel(request: object, user_id: str, body: object) -> object:
        service.cancel(PROJECT, att_cancel.id, reason="cancelled mid-spawn")
        return SimpleNamespace(id=orphan_sid)

    async def fake_interrupt(req: SessionInterruptRequest) -> None:
        interrupted.append(req)

    async def fake_delete(session_id: str) -> bool:
        deleted.append(session_id)
        return True

    orphan_runtime = SimpleNamespace(
        session_conversation=runtime.session_conversation,
        project=runtime.project,
        conversation_store=SimpleNamespace(delete_conversation=fake_delete),
    )
    orphan_deps = SpawnDependencies(
        session_create=create_then_cancel,  # type: ignore[arg-type]
        policy_store=policy_store,
        turn_delivery=SimpleNamespace(deliver=ok_deliver_noop, interrupt=fake_interrupt),
    )
    with pytest.raises(TaskAttemptError, match="stale or superseded"):
        asyncio.run(spawn_attempt_session(orphan_runtime, orphan_deps, service, att_cancel))
    assert len(interrupted) == 1
    assert isinstance(interrupted[0], SessionInterruptRequest)
    assert interrupted[0].session_id == orphan_sid and interrupted[0].project_id == PROJECT
    assert deleted == [orphan_sid]


def test_flag_defaults_off_and_toggles_live(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("OMNIGENT_FACTORY_TASK_SLIP", raising=False)
    assert task_attempts_enabled() is False
    monkeypatch.setenv("OMNIGENT_FACTORY_TASK_SLIP", "1")
    assert task_attempts_enabled() is True


def test_lease_expiry_fences_expired_worker_and_corrupt_json_refuses_wipe(db_uri: str) -> None:
    stages = _custom_stages()
    now = [1_700_000_000]
    audit: list[AttemptAuditEvent] = []
    store = SqlAlchemyTaskAttemptStore(db_uri)
    service = TaskAttemptService(
        store, audit_hook=audit.append, lease_seconds=60, clock=lambda: now[0]
    )

    att = service.start_attempt(
        PROJECT, "ticket-exp", "lead-1", stages, worker_session_id="worker-exp"
    )
    stale_token = att.attempt_token
    summary = service.expire_leases(now=now[0] + 61, project_ids=[PROJECT])
    assert [e.id for e in summary.expired] == [att.id]
    assert summary.expired[0].status == "wake_pending"
    assert audit[-1].kind == "attempt_failed"
    card = service.project_attempts_summary(PROJECT)["by_ticket"]["ticket-exp"]
    assert card["status"] == "wake_pending"
    assert card["final_status"] == "failed"

    # Expired attempt cannot write stale results or renew its lease.
    with pytest.raises(TaskAttemptError, match="stale or superseded"):
        service.complete(PROJECT, att.id, "late report", attempt_token=stale_token)
    with pytest.raises(TaskAttemptError, match="stale or superseded"):
        service.renew_lease(PROJECT, att.id, attempt_token=stale_token)

    # Corrupt preference row refuses silent wipe on parse.
    with pytest.raises(TaskAttemptError, match="corrupt"):
        TaskAttemptBook.parse("{not valid json")


@pytest.mark.parametrize(
    "bad_url",
    [
        "javascript:alert(1)",
        "data:text/html,<script>alert(1)</script>",
        "file:///etc/passwd",
        "https://user:secret@example.test/mr/1",
        "https://token@example.test/mr/1",
        "https://example.test/mr/1 trailing",
        "https://example.test/mr/1\ninjected",
        "https://",
        "not-a-url",
    ],
)
def test_complete_rejects_unsafe_mr_url_and_non_ascii_token(db_uri: str, bad_url: str) -> None:
    stages = _custom_stages()
    service = TaskAttemptService(SqlAlchemyTaskAttemptStore(db_uri), lease_seconds=60)
    att = service.start_attempt(
        PROJECT, "ticket-url", "lead-1", stages, worker_session_id="worker-url"
    )

    with pytest.raises(TaskAttemptError, match="mr_url"):
        service.complete(
            PROJECT,
            att.id,
            "done",
            attempt_token=att.attempt_token,
            evidence=AttemptEvidence(mr_url=bad_url),
        )
    # Attempt stays active after validation failure, and non-ASCII wrong tokens fail cleanly.
    assert service.get_attempt(PROJECT, att.id).status == "running"
    with pytest.raises(TaskAttemptError, match="stale or superseded"):
        service.complete(PROJECT, att.id, "done", attempt_token="tökén-non-ascii")

    saved = service.complete(
        PROJECT,
        att.id,
        "done",
        attempt_token=att.attempt_token,
        evidence=AttemptEvidence(mr_url="https://gitlab.example/group/repo/-/merge_requests/7"),
    )
    assert saved.evidence.mr_url == "https://gitlab.example/group/repo/-/merge_requests/7"


def test_corrupt_sibling_project_does_not_starve_sweeps_or_pending_wakes(db_uri: str) -> None:
    stages = _custom_stages()
    corrupt_project = "b" * 32
    now = [1_700_000_000]
    store = SqlAlchemyTaskAttemptStore(db_uri)
    service = TaskAttemptService(store, lease_seconds=60, clock=lambda: now[0])

    exp_att = service.start_attempt(
        PROJECT, "ticket-healthy-1", "lead-1", stages, worker_session_id="worker-h1"
    )
    requeue_att = service.start_attempt(
        PROJECT, "ticket-healthy-2", "lead-1", stages, worker_session_id="worker-h2"
    )
    service.complete(PROJECT, requeue_att.id, "finished", attempt_token=requeue_att.attempt_token)
    service.mark_delivered(PROJECT, requeue_att.id)

    with store._session_immediate("seed_corrupt_sibling") as session:
        session.add(
            SqlPreference(
                workspace_id=0,
                user_id="",
                key=f"{TASK_ATTEMPTS_KEY_PREFIX}{corrupt_project}",
                value="{not valid json",
            )
        )

    both = [corrupt_project, PROJECT]
    expired = service.expire_leases(now=now[0] + 61, project_ids=both)
    assert [a.id for a in expired.expired] == [exp_att.id]

    requeued = service.requeue_stale_unacked(now=now[0] + 61, project_ids=both)
    assert [a.id for a in requeued] == [requeue_att.id]

    wakes = service.pending_wakes(project_ids=both)
    assert {w.id for w in wakes} == {exp_att.id, requeue_att.id}

    # Corrupt row itself still refuses silent wipe on direct access.
    with pytest.raises(TaskAttemptError, match="corrupt"):
        store.get_book(corrupt_project)


def test_spawn_attempt_session_propagates_actor_user_id_and_level_cap(db_uri: str) -> None:
    stages = _custom_stages()
    service = TaskAttemptService(SqlAlchemyTaskAttemptStore(db_uri), lease_seconds=60)
    runtime = SimpleNamespace(
        session_conversation=lambda sid: SimpleNamespace(id=sid, agent_id="agent-1"),
        project=lambda pid: SimpleNamespace(id=pid, user_id="owner-alice"),
    )
    att = service.start_attempt(PROJECT, "ticket-cap", "lead-1", stages)

    create_calls: list[tuple[str, int | None]] = []
    deliver_users: list[str | None] = []

    async def capture_create(
        request: object, user_id: str, body: object, *, level_cap: int | None = None
    ) -> object:
        create_calls.append((user_id, level_cap))
        return SimpleNamespace(id="3" * 32)

    async def capture_deliver(session_id: str, req: object) -> bool:
        deliver_users.append(getattr(req, "user_id", None))
        return True

    deps = SpawnDependencies(
        session_create=capture_create,  # type: ignore[arg-type]
        turn_delivery=SimpleNamespace(deliver=capture_deliver),
    )
    bound = asyncio.run(
        spawn_attempt_session(
            runtime,
            deps,
            service,
            att,
            actor_user_id="editor-bob",
            level_cap=2,
        )
    )
    assert bound.worker_session_id == "3" * 32
    assert create_calls == [("editor-bob", 2)]
    assert deliver_users == ["editor-bob"]


def test_spawn_attempt_session_forwards_model_and_effort_overrides(db_uri: str) -> None:
    stages = _custom_stages()
    service = TaskAttemptService(SqlAlchemyTaskAttemptStore(db_uri), lease_seconds=60)
    captured_bodies: list[ProjectSessionCreateRequest] = []
    next_id = [0]

    async def capture_create(
        request: object, user_id: str, body: ProjectSessionCreateRequest
    ) -> object:
        captured_bodies.append(body)
        next_id[0] += 1
        return SimpleNamespace(id=f"{next_id[0]:032x}")

    async def ok_deliver(session_id: str, req: object) -> bool:
        return True

    deps = SpawnDependencies(
        session_create=capture_create,  # type: ignore[arg-type]
        turn_delivery=SimpleNamespace(deliver=ok_deliver),
    )

    # 1. Parent model_override + reasoning_effort take precedence over project.config defaults.
    runtime_parent = SimpleNamespace(
        session_conversation=lambda sid: SimpleNamespace(
            id=sid,
            agent_id="agent-1",
            model_override="bedrock.claude-sonnet-4-6",
            reasoning_effort="high",
        ),
        project=lambda pid: SimpleNamespace(
            id=pid,
            user_id="owner-alice",
            config={"model": "other-model", "effort": "low"},
        ),
    )
    att1 = service.start_attempt(PROJECT, "ticket-m1", "lead-1", stages)
    asyncio.run(spawn_attempt_session(runtime_parent, deps, service, att1))
    assert captured_bodies[-1].model_override == "bedrock.claude-sonnet-4-6"
    assert captured_bodies[-1].reasoning_effort == "high"
    assert {"model_override", "reasoning_effort"} <= captured_bodies[-1].model_fields_set

    # 2. Falls back to project.config["model"] / ["effort"] when parent has no override.
    runtime_project = SimpleNamespace(
        session_conversation=lambda sid: SimpleNamespace(
            id=sid, agent_id="agent-1", model_override=None, reasoning_effort=None
        ),
        project=lambda pid: SimpleNamespace(
            id=pid,
            user_id="owner-alice",
            config={"model": "bedrock.claude-sonnet-4-6", "effort": "medium"},
        ),
    )
    att2 = service.start_attempt(PROJECT, "ticket-m2", "lead-1", stages)
    asyncio.run(spawn_attempt_session(runtime_project, deps, service, att2))
    assert captured_bodies[-1].model_override == "bedrock.claude-sonnet-4-6"
    assert captured_bodies[-1].reasoning_effort == "medium"

    # 3. Omitted cleanly when unset (or blank) on both parent and project.
    runtime_unset = SimpleNamespace(
        session_conversation=lambda sid: SimpleNamespace(
            id=sid, agent_id="agent-1", model_override="   ", reasoning_effort=""
        ),
        project=lambda pid: SimpleNamespace(
            id=pid, user_id="owner-alice", config={"model": " ", "effort": ""}
        ),
    )
    att3 = service.start_attempt(PROJECT, "ticket-m3", "lead-1", stages)
    asyncio.run(spawn_attempt_session(runtime_unset, deps, service, att3))
    assert captured_bodies[-1].model_override is None
    assert captured_bodies[-1].reasoning_effort is None
    assert "model_override" not in captured_bodies[-1].model_fields_set
    assert "reasoning_effort" not in captured_bodies[-1].model_fields_set
