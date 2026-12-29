"""Warm role pool: claim reuse, fencing, mailbox guarantee and KPI counters."""

from __future__ import annotations

import pytest

from omnigent.errors import OmnigentError
from omnigent.factory.role_warm_pool import WarmPoolBook, ticket_branch, ticket_worktree


def _claim(book: WarmPoolBook, ticket: str, now: int, role: str = "engineer"):
    return book.claim(
        role_id=role, ticket_id=ticket, parent_session_id="lead-1", now=now, sandbox_id="sb-1"
    )


def test_second_ticket_for_a_role_is_a_warm_hit_not_a_cold_start() -> None:
    book = WarmPoolBook()
    first = _claim(book, "t-1", now=100)
    assert first.warm_hit is False
    book.bind_nested_agent(first, "child-1")
    book.complete(first, result="done", now=160, turns=3, tokens=1000)

    second = _claim(book, "t-2", now=170)
    assert second.warm_hit is True
    assert second.slot_id == first.slot_id
    assert second.generation == first.generation + 1
    # Own worktree and branch per ticket, even inside the reused sandbox.
    assert second.worktree != first.worktree
    assert second.branch != first.branch
    snapshot = book.kpi_snapshot(now=170)
    assert snapshot["cold_starts"] == 1
    assert snapshot["warm_hits"] == 1
    assert snapshot["helpers"] == 2
    assert snapshot["turns"] == 3
    assert snapshot["tokens"] == 1000
    assert snapshot["wall_time_ms"] == 60_000


def test_stale_generation_cannot_report_into_a_reused_slot() -> None:
    book = WarmPoolBook()
    first = _claim(book, "t-1", now=100)
    book.complete(first, result="done", now=110)
    _claim(book, "t-2", now=120)
    with pytest.raises(OmnigentError):
        book.complete(first, result="late duplicate", now=130)
    assert [e.result for e in book.mailbox.values()] == ["done"]


def test_busy_role_at_slot_cap_refuses_instead_of_sharing_a_slot() -> None:
    book = WarmPoolBook(max_slots_per_role=1)
    _claim(book, "t-1", now=100)
    with pytest.raises(OmnigentError):
        _claim(book, "t-2", now=110)
    # A different role has its own pool.
    assert _claim(book, "t-3", now=110, role="reviewer").warm_hit is False


def test_crash_retires_the_slot_but_the_report_still_lands() -> None:
    book = WarmPoolBook()
    assignment = _claim(book, "t-1", now=100)
    entry = book.crash(assignment, detail="sandbox died", now=130)
    assert entry.result_kind == "crashed"
    assert book.pending_wakes(now=130) == [entry]
    # Next ticket pays a cold start; the dead slot is never reused.
    assert _claim(book, "t-2", now=140).warm_hit is False
    assert book.kpi_snapshot(now=140)["crashes"] == 1
    assert book.kpi_snapshot(now=140)["dead_slots"] == 1


def test_polluted_completion_reports_but_retires_the_slot() -> None:
    book = WarmPoolBook()
    assignment = _claim(book, "t-1", now=100)
    entry = book.complete(assignment, result="done, tree dirty", now=110, reusable=False)
    assert entry.result_kind == "polluted"
    assert _claim(book, "t-2", now=120).warm_hit is False


def test_unacked_report_redelivers_and_only_the_parent_acks() -> None:
    book = WarmPoolBook()
    assignment = _claim(book, "t-1", now=100)
    entry = book.complete(assignment, result="done", now=110)
    assert book.pending_wakes(now=110) == [entry]
    book.mark_delivered(entry.entry_id, now=111)
    # Delivered is not acked: quiet inside the window, redelivered after it.
    assert book.pending_wakes(now=200) == []
    assert book.pending_wakes(now=111 + 300) == [entry]
    with pytest.raises(OmnigentError):
        book.ack(entry.entry_id, parent_session_id="someone-else", now=500)
    book.ack(entry.entry_id, parent_session_id="lead-1", now=500)
    assert book.pending_wakes(now=10_000) == []
    snapshot = book.kpi_snapshot(now=10_000)
    assert snapshot["wakes"] == 1
    assert snapshot["lost_reports"] == 0
    assert snapshot["unacked_reports"] == 0


def test_unacked_report_counts_as_lost_after_the_deadline() -> None:
    book = WarmPoolBook()
    assignment = _claim(book, "t-1", now=100)
    book.complete(assignment, result="done", now=110)
    assert book.kpi_snapshot(now=110 + 3599)["lost_reports"] == 0
    assert book.kpi_snapshot(now=110 + 3600)["lost_reports"] == 1
    book.record_nudge()
    book.record_defect()
    snapshot = book.kpi_snapshot(now=110 + 3600)
    assert snapshot["human_nudges"] == 1
    assert snapshot["defects"] == 1


def test_book_round_trips_through_storage() -> None:
    book = WarmPoolBook()
    assignment = _claim(book, "t-1", now=100)
    book.complete(assignment, result="done", now=110, turns=2, tokens=50)
    restored = WarmPoolBook.parse(book.serialized())
    assert restored.kpi_snapshot(now=110) == book.kpi_snapshot(now=110)
    assert _claim(restored, "t-2", now=120).warm_hit is True
    assert WarmPoolBook.parse("not json").slots == {}
    assert WarmPoolBook.parse(None).mailbox == {}


def test_ticket_names_are_sanitized() -> None:
    assert ticket_branch("ABC 123/x") == "ticket/ABC-123-x"
    assert ticket_worktree("ABC 123/x") == ".worktrees/ABC-123-x"
