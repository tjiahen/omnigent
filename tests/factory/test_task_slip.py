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
    assert len(sent) == 1 and slip.id in sent[0] and "task_ack" not in sent[0]
    # Delivered, not acked: ack waits for Lead incorporation.
    assert SqlAlchemyTaskSlipStore(db_uri).get_book(PROJECT).slips[slip.id].phase == "delivered"
    assert service.scan_once()["delivered"] == 0 and len(sent) == 1
    assert service.ack_delivered_for_parent(PROJECT, "lead-session") == 1
    assert SqlAlchemyTaskSlipStore(db_uri).get_book(PROJECT).slips[slip.id].phase == "acked"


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
    book = store.get_book(PROJECT)
    old = book.slips[slip.id]
    assert old.result_kind == "retried" and old.phase == "acked"  # no Lead wake
    retry = next(x for x in book.slips.values() if x.previous_run_id == slip.id)
    assert retry.phase == "running" and retry.attempts == 2
    assert retry.lease_expires_at is not None and sent == []
    counts = service.scan_once(now=retry.lease_expires_at + 1)
    assert counts["failed"] == 1
    failed = store.get_book(PROJECT).slips[retry.id]
    # Fail wake is delivered in the same scan, acked on Lead incorporation.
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
    assert restarted.scan_once()["delivered"] == 0 and len(sent) == 1
    # Delivered-but-unacked past window: redeliver resends once.
    legacy = restarted.task_spawn(PROJECT, "lead-session", "legacy")
    restarted.complete(PROJECT, legacy.id, "done")
    restarted.mark_delivered(PROJECT, legacy.id)
    delivered_at = SqlAlchemyTaskSlipStore(db_uri).get_book(PROJECT).slips[legacy.id].delivered_at
    assert delivered_at is not None
    restarted.ack(PROJECT, slip.id)
    assert restarted.scan_once(now=delivered_at + 301)["delivered"] == 1
    assert len(sent) == 2
    assert SqlAlchemyTaskSlipStore(db_uri).get_book(PROJECT).slips[legacy.id].phase == "delivered"


def test_no_sender_leaves_wake_pending(db_uri: str) -> None:
    service = TaskSlipService(SqlAlchemyTaskSlipStore(db_uri), spawn=lambda slip: "worker-1")
    slip = service.task_spawn(PROJECT, "lead-session", "brief")
    service.complete(PROJECT, slip.id, "done")
    counts = service.scan_once()
    assert counts == {"retried": 0, "failed": 0, "delivered": 0, "pending": 1}


def test_stage_advance_follows_board_stages_and_human_signoff(db_uri: str) -> None:
    service = _service(db_uri, [])
    slip = service.task_spawn(PROJECT, "lead", "fix CI", title="Fix CI")
    assert (
        slip.stage_id == "open"
        and "[Open stage]" in slip.brief
        and "preset" not in slip.document()
    )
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


def test_custom_board_stage_brief_and_advance(db_uri: str) -> None:
    service = TaskSlipService(SqlAlchemyTaskSlipStore(db_uri))
    stages = (
        BoardStage("backlog", "Backlog", instructions="Clarify scope."),
        BoardStage("security", "Security", instructions="Threat-model it.", is_review=True),
        BoardStage("shipped", "Shipped", is_complete=True),
    )
    slip = service.task_spawn(PROJECT, "lead", "brief", stage=stages[0], access="write")
    assert "Clarify scope." in slip.brief and slip.stage_instructions == "Clarify scope."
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
    assert second.access == "write" and "[Working stage]" in second.brief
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
    with pytest.raises(TaskSlipError, match="already completed"):
        service.complete_by_worker(PROJECT, "helper-session", "again")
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


def test_helper_brief_derived_from_board_stage_and_legacy_slip_maps(db_uri: str) -> None:
    from omnigent.factory.task_slip import HelperRun

    assert HelperRun is TaskSlip
    service = TaskSlipService(SqlAlchemyTaskSlipStore(db_uri))
    for stage in [
        BoardStage("open", "Open"),
        BoardStage("in_progress", "Working"),
        BoardStage("review", "Review", is_review=True),
    ]:
        slip = service.task_spawn(PROJECT, "lead", "brief", stage=stage)
        assert f"[{stage.name} stage]" in slip.brief and "preset" not in slip.document()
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
    book = SqlAlchemyTaskSlipStore(db_uri).get_book(PROJECT)
    retry = next(x for x in book.slips.values() if x.previous_run_id == slip.id)
    # No spawn seam: new run queued for respawn/attach, worker cleared.
    assert retry.phase == "queued" and retry.worker_session_id is None
    # Respawn path: claim + attach a fresh helper, complete, wake, ack.
    claimed = service.claim_for_spawn(PROJECT, retry.id)
    assert claimed.phase == "running" and claimed.attempts == 2
    service.attach_worker(PROJECT, retry.id, "helper-2")
    assert service.complete_by_worker(PROJECT, "helper-2", "done") is not None


def test_claim_release_and_fail_spawn(db_uri: str) -> None:
    service = TaskSlipService(SqlAlchemyTaskSlipStore(db_uri))
    slip = service.task_spawn(PROJECT, "lead", "brief")
    claimed = service.claim_for_spawn(PROJECT, slip.id)
    assert claimed.phase == "running" and claimed.attempts == 1
    released = service.release_claim(PROJECT, slip.id)
    assert released.phase == "queued" and released.attempts == 0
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
        stage_name="Open",
    )
    assert runtime.helper_spawn_available()
    assert asyncio.run(runtime.spawn_helper_session(slip)) == "helper-session"
    body = captured["body"]
    assert captured["user_id"] == "owner-1"
    assert body.agent_id == "agent-1"  # type: ignore[attr-defined]
    assert body.parent_session_id == "lead-session"  # type: ignore[attr-defined]
    assert body.project_id == PROJECT  # type: ignore[attr-defined]
    text = body.initial_items[0].data["content"][0]["text"]  # type: ignore[attr-defined]
    assert (
        "You are a helper for ticket" in text
        and "helper_progress" in text
        and "final message" in text
    )


def test_progress_steer_cancel_and_lead_ownership(db_uri: str) -> None:
    sent: list[str] = []
    service = _service(db_uri, sent)
    slip = service.task_spawn(PROJECT, "lead-session", "fix CI", title="Fix CI")
    progressed = service.progress_by_worker(PROJECT, "worker-1", "Tests running", "281 cases")
    assert progressed is not None and progressed.progress[-1]["label"] == "Tests running"
    row = service.task_list(PROJECT)[0]
    assert row["status_line"] == "Open running · Tests running"
    assert row["timeline"][1]["steps"][-1]["label"] == "Tests running"
    with pytest.raises(TaskSlipError):
        service.record_steer(PROJECT, slip.id, "other-session", "also auth")
    steered = service.record_steer(PROJECT, slip.id, "lead-session", "also check auth path")
    assert steered.progress[-1]["label"] == "Lead steer"
    with pytest.raises(TaskSlipError):
        service.cancel(PROJECT, slip.id, "other-session")
    cancelled = service.cancel(PROJECT, slip.id, "lead-session", "scope changed")
    assert cancelled.phase == "wake_pending"
    assert cancelled.result == "cancelled: scope changed"
    assert service.scan_once()["delivered"] == 1
    assert SqlAlchemyTaskSlipStore(db_uri).get_book(PROJECT).slips[slip.id].phase == "delivered"
    assert service.lead_parent_for_ticket(PROJECT, slip.task_id) == "lead-session"
    summary = service.helper_summary(PROJECT, [slip.task_id])
    assert summary[slip.task_id] == {
        "total": 1,
        "running": 0,
        "waiting": 1,
        "done": 0,
        "latest": "Cancelled",
    }


def test_cancel_queued_helper_and_complete_idempotent(db_uri: str) -> None:
    service = TaskSlipService(SqlAlchemyTaskSlipStore(db_uri))
    slip = service.task_spawn(PROJECT, "lead", "brief")
    assert slip.phase == "queued"
    cancelled = service.cancel(PROJECT, slip.id, "lead")
    assert cancelled.phase == "wake_pending" and cancelled.result == "cancelled: cancelled by Lead"
    # Cancel won the race: later completion is rejected clearly.
    with pytest.raises(TaskSlipError, match="already cancelled"):
        service.complete(PROJECT, slip.id, "final text")


def test_runtime_steer_and_cancel_helper_session() -> None:
    import asyncio
    from types import SimpleNamespace

    from omnigent.factory.runtime import FactoryRuntime

    delivered: dict[str, object] = {}

    class Delivery:
        async def deliver(self, session_id: str, request: object) -> bool:
            delivered["session_id"] = session_id
            delivered["request"] = request
            return True

    async def interrupt(request: object, session_id: str) -> dict[str, object]:
        delivered["interrupted"] = session_id
        return {"ok": True}

    runtime = object.__new__(FactoryRuntime)
    runtime._task_helper_app = SimpleNamespace(
        state=SimpleNamespace(turn_delivery=Delivery(), session_interrupt=interrupt)
    )
    runtime.project = lambda project_id: SimpleNamespace(id=project_id, user_id="owner-1")  # type: ignore[method-assign]
    slip = TaskSlip(
        id="slip-1",
        project_id=PROJECT,
        parent_session_id="lead-session",
        brief="fix CI",
        task_id="ticket-1",
        worker_session_id="helper-session",
        phase="running",
    )
    assert asyncio.run(runtime.steer_helper_session(slip, "also auth"))
    assert delivered["session_id"] == "helper-session"
    assert "also auth" in delivered["request"].text  # type: ignore[attr-defined]
    assert asyncio.run(runtime.cancel_helper_session(slip))
    assert delivered["interrupted"] == "helper-session"


def test_turn_end_final_text_and_comment_wakes_lead(
    db_uri: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from types import SimpleNamespace

    from omnigent.factory.notification_outcomes import Decision
    from omnigent.factory.notifications import FactoryNotifications

    monkeypatch.setenv("OMNIGENT_FACTORY_TASK_SLIP", "1")
    service = _service(db_uri, [])
    slip = service.task_spawn(PROJECT, "lead-session", "fix CI")
    lead = SimpleNamespace(id="lead-session")
    runtime = SimpleNamespace(
        task_slip_service=lambda: service,
        project_session=lambda project, session_id: lead,
        conversation_store=SimpleNamespace(
            list_items=lambda *args, **kwargs: SimpleNamespace(
                data=[
                    SimpleNamespace(
                        data=SimpleNamespace(
                            role="assistant",
                            is_meta=False,
                            content=[
                                {"type": "output_text", "text": "Fixed fixture, tests green."}
                            ],
                        )
                    )
                ]
            )
        ),
    )
    worker = object.__new__(FactoryNotifications)
    worker._runtime = runtime  # type: ignore[attr-defined]
    end = SimpleNamespace(
        conversation=SimpleNamespace(id="worker-1", project_id=PROJECT, next_position=9),
        status="completed",
    )
    worker._task_slip_turn_end(end)
    done = SqlAlchemyTaskSlipStore(db_uri).get_book(PROJECT).slips[slip.id]
    assert done.phase == "wake_pending" and done.result == "Fixed fixture, tests green."

    project = SimpleNamespace(id=PROJECT)
    ticket = SimpleNamespace(id=slip.task_id)
    event = SimpleNamespace(payload={"text": "also check auth path"}, position=7)
    plan = worker._person_comment(project, ticket, event, Decision())  # type: ignore[arg-type]
    tiers = list(plan.tiers)  # type: ignore[union-attr]
    assert tiers[0][0].session is lead
    assert "also check auth path" in tiers[0][0].text
    assert "not sent to any helper" in tiers[0][0].text
    # Same comment again + burst inside window coalesce to no new wake.
    decision = Decision()
    assert list(worker._person_comment(project, ticket, event, decision).tiers) == []  # type: ignore[arg-type]
    assert decision.reason == "routine"  # coalesced, not a missed role delivery
    burst = SimpleNamespace(payload={"text": "and logging"}, position=8)
    assert list(worker._person_comment(project, ticket, burst, Decision()).tiers) == []  # type: ignore[arg-type]


def test_task_tools_registered() -> None:
    from omnigent.factory.tools import TOOLS

    names = {tool.name for tool in TOOLS}
    assert {
        "helper_spawn",
        "helper_progress",
        "helper_steer",
        "helper_cancel",
        "helper_complete",
        "helper_list",
    } <= names
    assert not {name for name in names if name.startswith("task_")}


def test_stale_attempt_fenced_after_lease_expiry(db_uri: str) -> None:
    service = TaskSlipService(SqlAlchemyTaskSlipStore(db_uri), lease_seconds=60)
    slip = service.task_spawn(PROJECT, "lead", "brief", access="write")
    service.attach_worker(PROJECT, slip.id, "helper-old")
    old_token = service.get_slip(PROJECT, slip.id).attempt_token
    lease = service.get_slip(PROJECT, slip.id).lease_expires_at
    assert lease is not None
    service.scan_once(now=lease + 1)
    book = SqlAlchemyTaskSlipStore(db_uri).get_book(PROJECT)
    retry = next(x for x in book.slips.values() if x.previous_run_id == slip.id)
    service.claim_for_spawn(PROJECT, retry.id)
    service.attach_worker(PROJECT, retry.id, "helper-new")
    with pytest.raises(TaskSlipError, match="stale helper run"):
        service.complete(PROJECT, slip.id, "old write", attempt_token=old_token)
    with pytest.raises(TaskSlipError, match="stale helper run"):
        service.complete_by_worker(PROJECT, "helper-old", "old write")
    with pytest.raises(TaskSlipError, match="stale helper run"):
        service.progress_by_worker(PROJECT, "helper-old", "still writing")
    done = service.complete_by_worker(PROJECT, "helper-new", "new write")
    assert done is not None and done.result == "new write"


def test_cancel_complete_race_one_terminal_winner(db_uri: str) -> None:
    service = _service(db_uri, [])
    cancelled = service.task_spawn(PROJECT, "lead-session", "one")
    service.cancel(PROJECT, cancelled.id, "lead-session", "scope changed")
    with pytest.raises(TaskSlipError, match="already cancelled"):
        service.complete(PROJECT, cancelled.id, "finished anyway")
    completed = service.task_spawn(PROJECT, "lead-session", "two")
    service.complete(PROJECT, completed.id, "done")
    with pytest.raises(TaskSlipError, match="already completed"):
        service.cancel(PROJECT, completed.id, "lead-session")


def test_stage_advance_supersedes_running_helper(db_uri: str) -> None:
    service = _service(db_uri, [])
    slip = service.task_spawn(PROJECT, "lead-session", "fix CI", title="Fix CI")
    record = service.advance_stage(PROJECT, slip.task_id, "root cause found")
    assert record.stage_id == "in_progress"
    superseded = service.get_slip(PROJECT, slip.id)
    assert superseded.phase == "wake_pending"
    assert superseded.result_kind == "superseded"
    assert "stage advanced open -> in_progress" in (superseded.result or "")
    with pytest.raises(TaskSlipError, match="stale helper run"):
        service.complete_by_worker(PROJECT, "worker-1", "stale result")


def test_comment_wake_cursor_and_window(db_uri: str) -> None:
    service = TaskSlipService(SqlAlchemyTaskSlipStore(db_uri))
    assert service.claim_comment_wake(PROJECT, "ticket-1", 5, now=1000)
    assert not service.claim_comment_wake(PROJECT, "ticket-1", 5, now=2000)
    assert not service.claim_comment_wake(PROJECT, "ticket-1", 6, now=1030)
    assert service.claim_comment_wake(PROJECT, "ticket-1", 7, now=1061)
    assert service.claim_comment_wake(PROJECT, "ticket-2", 1, now=1030)


def test_parallel_updates_no_lost_slips(db_uri: str) -> None:
    from concurrent.futures import ThreadPoolExecutor

    service = TaskSlipService(SqlAlchemyTaskSlipStore(db_uri))
    with ThreadPoolExecutor(max_workers=8) as pool:
        slips = list(
            pool.map(
                lambda index: service.task_spawn(PROJECT, f"lead-{index}", f"brief {index}"),
                range(16),
            )
        )
    book = SqlAlchemyTaskSlipStore(db_uri).get_book(PROJECT)
    assert {slip.id for slip in slips} == set(book.slips)
    assert len(book.tasks) == 16


def test_dispatcher_redelivers_delivered_unacked_after_lead_crash(
    db_uri: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Production _task_slip_pass, not scan_once: stale delivered resends."""
    import asyncio
    from types import SimpleNamespace

    from omnigent.factory.notifications import FactoryNotifications
    from omnigent.factory.task_slip import now_epoch

    monkeypatch.setenv("OMNIGENT_FACTORY_TASK_SLIP", "1")
    service = _service(db_uri, [])
    slip = service.task_spawn(PROJECT, "lead-session", "brief")
    service.complete(PROJECT, slip.id, "done")
    service.mark_delivered(PROJECT, slip.id)
    # Lead crashed mid-turn: delivered long ago, never acked.
    store = SqlAlchemyTaskSlipStore(db_uri)

    def backdate(book, _now):  # type: ignore[no-untyped-def]
        book.slips[slip.id].delivered_at = now_epoch() - 301

    store.update(PROJECT, backdate, keep=slip.id)

    deliveries: list[dict[str, object]] = []

    async def deliver(session, text, *, actor, stable_id, automatic):  # type: ignore[no-untyped-def]
        deliveries.append({"text": text, "stable_id": stable_id})
        return True

    runtime = SimpleNamespace(
        task_slip_service=lambda: service,
        helper_spawn_available=lambda: False,
        session_conversation=lambda session_id: SimpleNamespace(id=session_id),
        project=lambda project_id: SimpleNamespace(user_id="owner-1"),
    )
    worker = object.__new__(FactoryNotifications)
    worker._runtime = runtime  # type: ignore[attr-defined]
    worker._deliver = deliver  # type: ignore[attr-defined]
    asyncio.run(worker._task_slip_pass())
    assert len(deliveries) == 1 and slip.id in str(deliveries[0]["text"])
    assert store.get_book(PROJECT).slips[slip.id].phase == "delivered"
    # Fresh delivered report is not resent; ack on Lead incorporation.
    asyncio.run(worker._task_slip_pass())
    assert len(deliveries) == 1
    assert service.ack_delivered_for_parent(PROJECT, "lead-session") == 1
    assert store.get_book(PROJECT).slips[slip.id].phase == "acked"


def test_snapshot_races_expire_prepare_and_claim_noop(db_uri: str) -> None:
    """B2: state changed after snapshot read is rechecked in the write."""
    service = _service(db_uri, [])
    store = SqlAlchemyTaskSlipStore(db_uri)

    # Expire-vs-complete: helper completes between snapshot and expiry.
    slip = service.task_spawn(PROJECT, "lead-session", "brief")
    lease = store.get_book(PROJECT).slips[slip.id].lease_expires_at
    assert lease is not None
    real_get_book = service._store.get_book  # type: ignore[attr-defined]
    raced = {"done": False}

    def get_book_then_complete(project_id: str):  # type: ignore[no-untyped-def]
        book = real_get_book(project_id)
        if not raced["done"]:
            raced["done"] = True
            service.complete(PROJECT, slip.id, "finished just in time")
        return book

    service._store.get_book = get_book_then_complete  # type: ignore[attr-defined,method-assign]
    counts = service.expire_leases(now=lease + 1)
    service._store.get_book = real_get_book  # type: ignore[attr-defined,method-assign]
    assert counts["retried"] == 0 and counts["failed"] == 0
    kept = store.get_book(PROJECT).slips[slip.id]
    assert kept.phase == "wake_pending" and kept.result == "finished just in time"

    # Prepare-vs-ack: Lead acks between snapshot and redelivery prep.
    service.mark_delivered(PROJECT, slip.id)
    delivered_at = store.get_book(PROJECT).slips[slip.id].delivered_at
    assert delivered_at is not None

    def backdate(book, _now):  # type: ignore[no-untyped-def]
        book.slips[slip.id].delivered_at = delivered_at - 301

    store.update(PROJECT, backdate, keep=slip.id)
    service.ack(PROJECT, slip.id, parent_session_id="lead-session")
    assert service.prepare_wake_pass(now=delivered_at + 1)["redelivered"] == 0
    assert store.get_book(PROJECT).slips[slip.id].phase == "acked"
    # Direct redeliver of an acked slip is a no-op, never illegal.
    service.redeliver_unacked(PROJECT, slip.id)
    assert store.get_book(PROJECT).slips[slip.id].phase == "acked"

    # Double claim: second dispatcher no-ops, attempts unchanged.
    queued = TaskSlipService(SqlAlchemyTaskSlipStore(db_uri)).task_spawn(
        PROJECT, "lead-session", "queued"
    )
    first = service.claim_for_spawn(PROJECT, queued.id)
    second = service.claim_for_spawn(PROJECT, queued.id)
    assert first.claimed and not second.claimed
    assert second.phase == "running" and second.attempts == first.attempts == 1


def test_parent_authorization_attach_ack_and_list_scope(db_uri: str) -> None:
    """B5: only the Lead parent attaches/acks; list shows only own runs."""
    service = TaskSlipService(SqlAlchemyTaskSlipStore(db_uri))
    mine = service.task_spawn(PROJECT, "lead-a", "secret brief", title="Mine")
    theirs = service.task_spawn(PROJECT, "lead-b", "other brief", title="Theirs")
    with pytest.raises(TaskSlipError, match="only the Lead parent"):
        service.attach_worker(PROJECT, mine.id, "hijack", parent_session_id="lead-b")
    attached = service.attach_worker(PROJECT, mine.id, "worker-a", parent_session_id="lead-a")
    assert attached.worker_session_id == "worker-a"
    service.complete(PROJECT, mine.id, "done")
    service.mark_delivered(PROJECT, mine.id)
    with pytest.raises(TaskSlipError, match="only the Lead parent"):
        service.ack(PROJECT, mine.id, parent_session_id="lead-b")
    assert service.ack(PROJECT, mine.id, parent_session_id="lead-a").phase == "acked"
    rows = service.task_list(PROJECT, parent_session_id="lead-a")
    assert [row["title"] for row in rows] == ["Mine"]
    assert {helper["id"] for helper in rows[0]["helpers"]} == {mine.id}
    assert theirs.id not in str(rows)


def test_lead_turn_end_never_acks_queued_wake(
    db_uri: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B3: ending turn may predate queued wake; ack waits for Lead action."""
    from types import SimpleNamespace

    from omnigent.factory.notifications import FactoryNotifications

    monkeypatch.setenv("OMNIGENT_FACTORY_TASK_SLIP", "1")
    service = _service(db_uri, [])
    slip = service.task_spawn(PROJECT, "lead-session", "brief")
    service.complete(PROJECT, slip.id, "done")
    service.mark_delivered(PROJECT, slip.id)
    worker = object.__new__(FactoryNotifications)
    worker._runtime = SimpleNamespace(  # type: ignore[attr-defined]
        task_slip_service=lambda: service,
        conversation_store=SimpleNamespace(
            list_items=lambda *args, **kwargs: SimpleNamespace(data=[])
        ),
    )
    end = SimpleNamespace(
        conversation=SimpleNamespace(id="lead-session", project_id=PROJECT, next_position=9),
        status="completed",
    )
    worker._task_slip_turn_end(end)
    store = SqlAlchemyTaskSlipStore(db_uri)
    assert store.get_book(PROJECT).slips[slip.id].phase == "delivered"
    # Next task action is the incorporation signal.
    assert service.ack_delivered_for_parent(PROJECT, "lead-session") == 1
    assert store.get_book(PROJECT).slips[slip.id].phase == "acked"


def test_dispatcher_isolates_poison_slip_and_upstream_pass(
    db_uri: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B1: one failing wake never blocks other slips or upstream pages."""
    import asyncio
    from types import SimpleNamespace

    from omnigent.factory.notifications import FactoryNotifications

    monkeypatch.setenv("OMNIGENT_FACTORY_TASK_SLIP", "1")
    service = _service(db_uri, [])
    poison = service.task_spawn(PROJECT, "lead-poison", "brief")
    service.complete(PROJECT, poison.id, "boom")
    good = service.task_spawn(PROJECT, "lead-good", "brief")
    service.complete(PROJECT, good.id, "done")

    deliveries: list[str] = []

    async def deliver(session, text, *, actor, stable_id, automatic):  # type: ignore[no-untyped-def]
        if session.id == "lead-poison":
            raise RuntimeError("delivery exploded")
        deliveries.append(session.id)
        return True

    runtime = SimpleNamespace(
        task_slip_service=lambda: service,
        helper_spawn_available=lambda: False,
        session_conversation=lambda session_id: SimpleNamespace(id=session_id),
        project=lambda project_id: SimpleNamespace(user_id="owner-1"),
    )
    worker = object.__new__(FactoryNotifications)
    worker._runtime = runtime  # type: ignore[attr-defined]
    worker._deliver = deliver  # type: ignore[attr-defined]
    asyncio.run(worker._task_slip_pass())
    store = SqlAlchemyTaskSlipStore(db_uri)
    assert deliveries == ["lead-good"]
    assert store.get_book(PROJECT).slips[good.id].phase == "delivered"
    assert store.get_book(PROJECT).slips[poison.id].phase == "wake_pending"

    # Even a whole helper-pass failure leaves upstream pages running:
    # _run_pass_pages proceeds past it to the background gate check.
    async def exploding_pass() -> None:
        raise RuntimeError("helper pass exploded")

    async def background_closed() -> bool:
        return False

    worker._task_slip_pass = exploding_pass  # type: ignore[attr-defined,method-assign]
    worker._background_open = background_closed  # type: ignore[attr-defined,method-assign]
    worker._pass_roles = {}  # type: ignore[attr-defined]
    worker._end_pass_sessions = lambda: None  # type: ignore[attr-defined,method-assign]
    worker._attempted_batches = set()  # type: ignore[attr-defined]
    worker._owned_projects = None  # type: ignore[attr-defined]
    assert asyncio.run(worker._run_pass_pages()) is False
