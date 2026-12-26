"""Task slip queue/wake statechart: transitions, lease, dedupe, restart."""

from __future__ import annotations

from collections.abc import Iterator

import pytest

from omnigent.db.db_models import workspace_scope
from omnigent.factory.task_slip import (
    BoardStage,
    SqlAlchemyTaskSlipStore,
    TaskSlip,
    TaskSlipError,
    TaskSlipService,
)

PROJECT = "a" * 32


@pytest.fixture(autouse=True)
def _default_workspace() -> Iterator[None]:
    with workspace_scope(0):
        yield


def _service(db_uri: str, sent: list[str], *, spawn_ok: bool = True) -> TaskSlipService:
    return TaskSlipService(
        SqlAlchemyTaskSlipStore(db_uri),
        spawn=(lambda slip: "worker-1") if spawn_ok else (lambda slip: None),
        send_wake=lambda slip, message: sent.append(message) or True,
        lease_seconds=60,
    )


def test_happy_path_queued_running_wake_delivered_acked(db_uri: str) -> None:
    sent: list[str] = []
    service = _service(db_uri, sent)
    slip = service.task_spawn(PROJECT, "lead-session", "why is CI red?")
    assert slip.phase == "running" and slip.worker_session_id == "worker-1"
    service.heartbeat(PROJECT, slip.id)
    done = service.complete(PROJECT, slip.id, "flaky test, rerun green")
    assert done.phase == "wake_pending" and done.result is not None
    assert service.scan_once()["delivered"] == 1
    assert len(sent) == 1 and slip.id in sent[0]
    assert service.ack(PROJECT, slip.id).phase == "acked"
    # Dedupe: further scans never resend an acked slip.
    assert service.scan_once()["delivered"] == 0 and len(sent) == 1


def test_illegal_transitions_rejected(db_uri: str) -> None:
    sent: list[str] = []
    service = _service(db_uri, sent)
    slip = service.task_spawn(PROJECT, "lead-session", "brief")
    with pytest.raises(TaskSlipError):
        service.ack(PROJECT, slip.id)  # ack before deliver
    raw = TaskSlip(id="x", project_id=PROJECT, parent_session_id="p", brief="b")
    with pytest.raises(TaskSlipError):
        raw.transition("delivered", 0)  # wake before result saved
    with pytest.raises(TaskSlipError):
        raw.transition("acked", 0)


def test_spawn_failure_fails_with_result_and_wakes(db_uri: str) -> None:
    sent: list[str] = []
    service = _service(db_uri, sent, spawn_ok=False)
    slip = service.task_spawn(PROJECT, "role-session", "brief", access="write")
    assert slip.phase == "wake_pending" and "failed" in (slip.result or "")
    assert service.scan_once()["delivered"] == 1 and len(sent) == 1


def test_lease_expiry_retries_then_fails_with_result(db_uri: str) -> None:
    sent: list[str] = []
    service = _service(db_uri, sent)
    slip = service.task_spawn(PROJECT, "lead-session", "brief")
    store = SqlAlchemyTaskSlipStore(db_uri)
    lease = store.get_book(PROJECT).slips[slip.id].lease_expires_at
    assert lease is not None
    counts = service.scan_once(now=lease + 1)
    assert counts["retried"] == 1
    retried = store.get_book(PROJECT).slips[slip.id]
    assert retried.phase == "running" and retried.attempts == 2
    assert retried.lease_expires_at is not None
    counts = service.scan_once(now=retried.lease_expires_at + 1)
    assert counts["failed"] == 1
    failed = store.get_book(PROJECT).slips[slip.id]
    # Fail wake is delivered in the same scan.
    assert failed.phase == "delivered"
    assert "lease expired" in (failed.result or "")


def test_restart_rescan_and_redelivery(db_uri: str) -> None:
    sent: list[str] = []
    service = _service(db_uri, sent)
    slip = service.task_spawn(PROJECT, "lead-session", "brief")
    service.complete(PROJECT, slip.id, "done")
    # Restart: a fresh service over the same store rescans wake_pending.
    restarted = _service(db_uri, sent)
    assert restarted.scan_once()["delivered"] == 1
    # Parent never acked: redeliver returns it to wake_pending, resends once.
    restarted.redeliver_unacked(PROJECT, slip.id)
    assert restarted.scan_once()["delivered"] == 1
    assert len(sent) == 2
    assert restarted.ack(PROJECT, slip.id).phase == "acked"


def test_no_sender_leaves_wake_pending(db_uri: str) -> None:
    service = TaskSlipService(SqlAlchemyTaskSlipStore(db_uri), spawn=lambda slip: "worker-1")
    slip = service.task_spawn(PROJECT, "lead-session", "brief")
    service.complete(PROJECT, slip.id, "done")
    counts = service.scan_once()
    assert counts == {"retried": 0, "failed": 0, "delivered": 0, "pending": 1}


def test_stage_advance_follows_board_stages_and_human_signoff(db_uri: str) -> None:
    service = _service(db_uri, [])
    slip = service.task_spawn(PROJECT, "lead", "fix CI", title="Fix CI")
    assert slip.stage_id == "open" and slip.preset == "Open helper"
    with pytest.raises(TaskSlipError):
        service.advance_stage(PROJECT, slip.task_id, "  ")
    for evidence in ("root cause found", "fix pushed"):
        record = service.advance_stage(PROJECT, slip.task_id, evidence)
    assert record.stage_id == "review" and record.stage_is_review
    with pytest.raises(TaskSlipError):
        service.advance_stage(PROJECT, slip.task_id, "looks good", actor_kind="helper", sha="abc")
    with pytest.raises(TaskSlipError):
        service.advance_stage(PROJECT, slip.task_id, "approved", actor_kind="human")
    done = service.advance_stage(
        PROJECT, slip.task_id, "approved", actor_kind="human", sha="abc123"
    )
    assert done.stage_id == "done" and done.signoff_sha == "abc123"
    main_steps = service.task_list(PROJECT)[0]["timeline"][0]["steps"]
    assert [step["label"] for step in main_steps] == [
        "Stage: open -> in_progress",
        "Stage: in_progress -> review",
        "Stage: review -> done",
    ]
    with pytest.raises(TaskSlipError):
        service.advance_stage(PROJECT, slip.task_id, "again", actor_kind="human", sha="abc123")


def test_custom_board_stage_preset_and_advance(db_uri: str) -> None:
    service = TaskSlipService(SqlAlchemyTaskSlipStore(db_uri))
    stages = (
        BoardStage("backlog", "Backlog", instructions="Clarify scope."),
        BoardStage("security", "Security", instructions="Threat-model it.", is_review=True),
        BoardStage("shipped", "Shipped", is_complete=True),
    )
    slip = service.task_spawn(PROJECT, "lead", "brief", stage=stages[0], access="write")
    assert slip.preset == "Backlog helper" and slip.stage_instructions == "Clarify scope."
    record = service.advance_stage(PROJECT, slip.task_id, "scoped", stages=stages)
    assert record.stage_id == "security" and record.stage_name == "Security"
    with pytest.raises(TaskSlipError):
        service.advance_stage(PROJECT, slip.task_id, "ok", stages=stages, actor_kind="lead")


def test_task_list_groups_helpers_under_ticket_with_board_stage(db_uri: str) -> None:
    service = _service(db_uri, [])
    first = service.task_spawn(PROJECT, "lead", "investigate", title="Fix CI")
    second = service.task_spawn(
        PROJECT,
        "lead",
        "implement",
        task_id=first.task_id,
        stage=BoardStage("in_progress", "Working"),
        access="write",
    )
    assert second.access == "write" and second.preset == "Working helper"
    rows = service.task_list(PROJECT)
    assert len(rows) == 1
    assert rows[0]["title"] == "Fix CI" and rows[0]["stage_id"] == "open"
    assert {helper["id"] for helper in rows[0]["helpers"]} == {first.id, second.id}


def test_attach_and_complete_by_worker_without_spawn_seam(db_uri: str) -> None:
    service = TaskSlipService(SqlAlchemyTaskSlipStore(db_uri))
    slip = service.task_spawn(PROJECT, "lead", "why red?")
    assert slip.phase == "queued" and slip.skills == []
    attached = service.attach_worker(PROJECT, slip.id, "helper-session")
    assert attached.phase == "running" and attached.lease_expires_at is not None
    done = service.complete_by_worker(PROJECT, "helper-session", "flaky")
    assert done is not None and done.phase == "wake_pending" and done.result == "flaky"
    assert service.complete_by_worker(PROJECT, "helper-session", "again") is None
    assert [wake.id for wake in service.pending_wakes()] == [slip.id]
    service.mark_delivered(PROJECT, slip.id)
    assert service.ack(PROJECT, slip.id).phase == "acked"


def test_helper_limit_enforced_at_spawn(db_uri: str) -> None:
    service = TaskSlipService(SqlAlchemyTaskSlipStore(db_uri))
    service.task_spawn(PROJECT, "lead", "one", max_helpers=1)
    with pytest.raises(TaskSlipError):
        service.task_spawn(PROJECT, "lead", "two", max_helpers=1)
    # Another parent has its own budget.
    service.task_spawn(PROJECT, "other-lead", "two", max_helpers=1)


def test_task_list_row_and_timeline_shape(db_uri: str) -> None:
    service = _service(db_uri, [])
    slip = service.task_spawn(PROJECT, "lead", "why red?", title="Fix CI")
    service.complete(PROJECT, slip.id, "flaky")
    row = service.task_list(PROJECT)[0]
    assert row["stage_chip"] == "Open"
    assert row["status_line"] == "Ready for review"
    assert row["helper_count"] == 1
    assert [group["group"] for group in row["timeline"]] == ["MAIN", "HELPER 01"]
    assert row["timeline"][1]["steps"][-1]["label"] == "Report saved"


def test_preset_derived_from_board_stage_and_legacy_slip_maps(db_uri: str) -> None:
    service = TaskSlipService(SqlAlchemyTaskSlipStore(db_uri))
    for stage, preset in [
        (BoardStage("open", "Open"), "Open helper"),
        (BoardStage("in_progress", "Working"), "Working helper"),
        (BoardStage("review", "Review", is_review=True), "Review helper"),
    ]:
        slip = service.task_spawn(PROJECT, "lead", "brief", stage=stage)
        assert slip.preset == preset
    legacy = TaskSlip.parse({**slip.document(), "stage": "triage", "stage_id": ""})
    assert legacy is not None and legacy.stage_id == "open"


def test_lease_expiry_without_spawn_stays_queued(db_uri: str) -> None:
    service = TaskSlipService(SqlAlchemyTaskSlipStore(db_uri))
    slip = service.task_spawn(PROJECT, "lead", "brief")
    service.attach_worker(PROJECT, slip.id, "helper-1")
    lease = SqlAlchemyTaskSlipStore(db_uri).get_book(PROJECT).slips[slip.id].lease_expires_at
    assert lease is not None
    counts = service.scan_once(now=lease + 1)
    assert counts["retried"] == 1 and counts["failed"] == 0
    requeued = SqlAlchemyTaskSlipStore(db_uri).get_book(PROJECT).slips[slip.id]
    # No spawn seam: queued for respawn/attach, not failed, worker cleared.
    assert requeued.phase == "queued" and requeued.worker_session_id is None
    # Respawn path: claim + attach a fresh helper, complete, wake, ack.
    claimed = service.claim_for_spawn(PROJECT, slip.id)
    assert claimed.phase == "running" and claimed.attempts == 2
    service.attach_worker(PROJECT, slip.id, "helper-2")
    assert service.complete_by_worker(PROJECT, "helper-2", "done") is not None


def test_claim_release_and_fail_spawn(db_uri: str) -> None:
    service = TaskSlipService(SqlAlchemyTaskSlipStore(db_uri))
    slip = service.task_spawn(PROJECT, "lead", "brief")
    claimed = service.claim_for_spawn(PROJECT, slip.id)
    assert claimed.phase == "running" and claimed.attempts == 1
    released = service.release_claim(PROJECT, slip.id)
    assert released.phase == "queued"
    service.claim_for_spawn(PROJECT, slip.id)
    failed = service.fail_spawn(PROJECT, slip.id, "create refused")
    assert failed.phase == "wake_pending"
    assert "failed: create refused" in (failed.result or "")


def test_runtime_spawn_helper_session_builds_child_create() -> None:
    import asyncio
    from types import SimpleNamespace

    from omnigent.factory.runtime import FactoryRuntime

    captured: dict[str, object] = {}

    async def create(request: object, user_id: str, body: object) -> object:
        captured["user_id"] = user_id
        captured["body"] = body
        return SimpleNamespace(id="helper-session")

    runtime = object.__new__(FactoryRuntime)
    runtime._task_helper_app = SimpleNamespace(state=SimpleNamespace(session_create=create))
    runtime.session_conversation = lambda session_id: SimpleNamespace(  # type: ignore[method-assign]
        id=session_id, agent_id="agent-1"
    )
    runtime.project = lambda project_id: SimpleNamespace(id=project_id, user_id="owner-1")  # type: ignore[method-assign]
    slip = TaskSlip(
        id="slip-1",
        project_id=PROJECT,
        parent_session_id="lead-session",
        brief="why is CI red?",
        task_id="task-1",
        preset="Open helper",
    )
    assert runtime.helper_spawn_available()
    assert asyncio.run(runtime.spawn_helper_session(slip)) == "helper-session"
    body = captured["body"]
    assert captured["user_id"] == "owner-1"
    assert body.agent_id == "agent-1"  # type: ignore[attr-defined]
    assert body.parent_session_id == "lead-session"  # type: ignore[attr-defined]
    assert body.project_id == PROJECT  # type: ignore[attr-defined]
    text = body.initial_items[0].data["content"][0]["text"]  # type: ignore[attr-defined]
    assert "Open helper" in text and "task_complete" in text
