"""Cap flood evicts oldest terminal channel rows, never pending work."""

from __future__ import annotations

import logging
from dataclasses import replace
from types import SimpleNamespace

import pytest

from omnigent.factory.beta import channels, kinds
from omnigent.factory.beta import store as beta_store
from omnigent.factory.beta.store import SqlAlchemyBetaFactoryStore


def _payload(state: str, decision: str, created_at: int) -> dict:
    return {
        "v": 1,
        "state": state,
        "decision": decision,
        "created_at": created_at,
        "seq": created_at,
        "next_retry_at": created_at,
        "external_id": f"e{created_at}",
    }


def test_cap_flood_evicts_oldest_terminal_keeps_pending_and_board(
    store: SqlAlchemyBetaFactoryStore,
    project: str,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """At the channel ceiling, intake evicts terminal history and continues."""
    # Scale the 40k-of-50k reserve to 6-of-7.
    monkeypatch.setattr(beta_store, "PROJECT_DOC_CAP", 7)
    for name in ("gitlab_binding", "channel_event", "channel_index"):
        spec = kinds.DOC_KINDS[name]
        monkeypatch.setitem(kinds.DOC_KINDS, name, replace(spec, project_total_cap=6))

    terminal_key = "a" * 32
    pending_key = "b" * 32
    terminal = {**_payload("done", "observed", 100), "binding_id": "binding-1"}
    pending = _payload("pending", "pending", 200)
    assert store.put_doc(project, channels.EVENT_KIND, terminal_key, terminal)
    assert channels._sync_stream_index(store, project, terminal_key, terminal)
    assert store.put_doc(project, channels.EVENT_KIND, pending_key, pending)
    assert channels._sync_event_index(store, project, pending_key, pending)
    assert channels._sync_stream_index(store, project, pending_key, pending)

    event = {
        "source": "gitlab",
        "type": "pipeline_failed",
        "entity_kind": "merge_request",
        "entity_number": 9,
        "actor": "alice",
        "title": "red",
        "body": "",
        "url": "",
        "labels": [],
    }
    with caplog.at_level(logging.WARNING, logger="omnigent.factory.beta.channels"):
        claim = channels.enqueue_delivery(
            store, SimpleNamespace(id=project), "binding-1", event, "delivery-1"
        )
    assert claim is not None and claim["inserted"] and claim["evicted"] == 1
    assert "Evicted 1 oldest terminal channel events" in caplog.text
    # Oldest terminal gone; pending work and the new event preserved.
    assert store.get_doc(project, channels.EVENT_KIND, terminal_key) is None
    assert store.get_doc(project, channels.EVENT_KIND, pending_key) is not None
    assert store.get_doc(project, channels.EVENT_KIND, claim["key"]) is not None
    # Reserved headroom still admits a board/ticket kind.
    assert store.put_doc(project, "stage_moves", f"{kinds.ID.example}:1", {"v": 1})


def _seed(store, project, key, payload):
    assert store.put_doc(project, channels.EVENT_KIND, key, payload)
    assert channels._sync_stream_index(store, project, key, payload)


def test_routed_and_failed_rows_are_never_evicted(store, project) -> None:
    """Replay-risk rows stay; only observe/dropped/coalesced evict."""
    routed = {**_payload("done", "routed", 100), "binding_id": "b1"}
    failed = {**_payload("failed", "action_failed", 110), "binding_id": "b1"}
    dropped = {**_payload("done", "dropped", 120), "binding_id": "b1"}
    _seed(store, project, "a" * 32, routed)
    _seed(store, project, "b" * 32, failed)
    _seed(store, project, "c" * 32, dropped)
    assert channels.evict_oldest_terminal(store, project, binding_id="b1") == 1
    assert store.get_doc(project, channels.EVENT_KIND, "a" * 32) is not None
    assert store.get_doc(project, channels.EVENT_KIND, "b" * 32) is not None
    assert store.get_doc(project, channels.EVENT_KIND, "c" * 32) is None


def test_orphan_stream_index_cleanup_counts_evicted(store, project) -> None:
    """Stream index rows whose event is gone are removed and counted."""
    orphan = _payload("done", "observed", 100)
    assert channels._sync_stream_index(store, project, "d" * 32, orphan)
    assert channels.evict_oldest_terminal(store, project, binding_id="b1") == 1
    page = store.list_docs(project, channels.INDEX_KIND, prefix="s:")
    assert page.items == []


def test_noisy_binding_evicts_own_rows_before_quiet_binding(store, project) -> None:
    """Same-binding fairness: quiet history survives a noisy flood."""
    quiet = {**_payload("done", "observed", 100), "binding_id": "quiet"}
    noisy = {**_payload("done", "observed", 200), "binding_id": "noisy"}
    _seed(store, project, "a" * 32, quiet)
    _seed(store, project, "b" * 32, noisy)
    assert channels.evict_oldest_terminal(store, project, binding_id="noisy", limit=1) == 1
    assert store.get_doc(project, channels.EVENT_KIND, "a" * 32) is not None
    assert store.get_doc(project, channels.EVENT_KIND, "b" * 32) is None
