"""Blocker fixes: kind codes, confidential notes, CEL bounds, index, shadow."""

from __future__ import annotations

import time
from typing import Any

import pytest

from omnigent.factory.beta import channels, gitlab_api, gitlab_forwarding, kinds
from omnigent.factory.share_provider import SqlProjectShareProvider
from omnigent.server.auth import LEVEL_READ
from omnigent.stores.project_store.sqlalchemy_store import SqlAlchemyProjectStore
from tests.server.test_factory_beta import ALICE, BOB
from tests.server.test_factory_beta import make as make
from tests.server.test_factory_beta_gitlab_link import (
    _deliver,
    _drain,
    _issue,
    _link,
    _pipeline,
    _resolve_test_host,
)


@pytest.fixture(autouse=True)
def _stub_gitlab_dns(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(gitlab_api, "resolve_host", _resolve_test_host)


BOB_HEADERS = {"X-Forwarded-Email": BOB}


def test_kind_codes_unique() -> None:
    codes = [kind.code for kind in kinds.DOC_KINDS.values()]
    assert len(codes) == len(set(codes))
    assert kinds.DOC_KINDS["mandate_outcome"].code == 121
    assert kinds.DOC_KINDS["gitlab_binding"].code != 121
    duplicate = {
        "a": kinds.DocKind(code=200, cap=1, key=kinds.key_format(kinds.ID)),
        "b": kinds.DocKind(code=200, cap=1, key=kinds.key_format(kinds.ID)),
    }
    with pytest.raises(ValueError, match="shared"):
        kinds.check_doc_kinds(duplicate)


def test_confidential_note_body_never_enters_factory_language() -> None:
    payload = {
        "object_kind": "note",
        "user": {"username": "dev"},
        "project": {"id": 42},
        "object_attributes": {
            "note": "SECRET BODY",
            "noteable_type": "Issue",
            "url": "https://gitlab.example.com/group/project/-/issues/7#note_1",
        },
        "issue": {
            "iid": 7,
            "title": "Secret title",
            "confidential": True,
            "url": "https://gitlab.example.com/group/project/-/issues/7",
            "labels": [{"title": "secret-label"}],
        },
    }
    event = gitlab_forwarding.normalize_gitlab_event(payload)
    assert event["confidential"] is True
    assert event["entity_number"] == 7
    assert event["title"] == event["body"] == event["url"] == ""
    assert event["labels"] == []
    assert channels.hard_rule_reason(event, None) == "confidential"
    summary = channels.event_summary(event, event["type"])
    assert "SECRET" not in str(summary)


def test_cel_matches_banned_and_length_capped() -> None:
    evil = (
        "version: 1\nintake:\n  gitlab:\n    issue_opened:\n      do: ticket\n"
        "      when: \"actor.username.matches('^(a+)+$')\"\n"
    )
    start = time.monotonic()
    with pytest.raises(ValueError, match="matches"):
        channels.parse_intake_yaml(evil)
    assert time.monotonic() - start < 1
    long_yaml = (
        "version: 1\nintake:\n  gitlab:\n    issue_opened:\n      do: ticket\n"
        f'      when: "{"mr.tracked && " * 100}mr.tracked"\n'
    )
    with pytest.raises(ValueError, match="too long"):
        channels.parse_intake_yaml(long_yaml)
    assert gitlab_forwarding.validate_cel_filter("event.actor.matches('^(a+)+$')")


@pytest.mark.asyncio
async def test_intake_test_endpoint_is_manage_level(make: Any, db_uri: str) -> None:
    _app, client, project, _ = await make("factory", opted_in=True, people=True)
    await _link(client, project)
    entity = SqlAlchemyProjectStore(db_uri).get(project, user_id=ALICE)
    SqlProjectShareProvider(db_uri).grant(entity, BOB, LEVEL_READ, actor=ALICE)
    base = f"/v1/projects/{project}/factory/channels"
    denied = await client.post(
        base + "/intake/test", json={"yaml": channels.DEFAULT_YAML}, headers=BOB_HEADERS
    )
    assert denied.status_code in (401, 403), denied.text
    allowed = await client.post(base + "/intake/test", json={"yaml": channels.DEFAULT_YAML})
    assert allowed.status_code == 200, allowed.text


@pytest.mark.asyncio
async def test_confidential_note_no_ticket_no_stream_body(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(gitlab_forwarding, "lead_available", lambda factory, project: True)
    app, client, project, _ = await make("factory", opted_in=True, people=True)
    binding = (await _link(client, project)).json()
    note = {
        "object_kind": "note",
        "user": {"username": "dev"},
        "project": {"id": 42},
        "object_attributes": {"note": "SECRET BODY", "noteable_type": "Issue"},
        "issue": {"iid": 7, "title": "Secret", "confidential": True, "labels": []},
    }
    await _deliver(client, project, binding, note)
    _drain(app, project)
    stream = (await client.get(f"/v1/projects/{project}/factory/channels/events")).json()
    assert stream["items"][0]["reason"] == "confidential"
    assert "SECRET" not in str(stream)


class _FakeStore:
    """In-memory beta store double with key-range listing."""

    def __init__(self) -> None:
        self.docs: dict[tuple[str, str], dict[str, Any]] = {}

    def put_doc(
        self, project_id: str, kind: str, key: str, payload: Any, insert_only: bool = False
    ) -> bool:
        if insert_only and (kind, key) in self.docs:
            return False
        self.docs[(kind, key)] = dict(payload)
        return True

    def get_doc(self, project_id: str, kind: str, key: str) -> Any:
        from types import SimpleNamespace

        payload = self.docs.get((kind, key))
        return SimpleNamespace(payload=dict(payload), key=key) if payload else None

    def get_docs(self, project_id: str, kind: str, keys: Any) -> dict[str, Any]:
        return {
            key: doc for key in keys if (doc := self.get_doc(project_id, kind, key)) is not None
        }

    def update_doc(self, project_id: str, kind: str, key: str, change: Any) -> bool:
        current = self.docs.get((kind, key))
        if current is None:
            return False
        updated = change(dict(current))
        if updated is None:
            return False
        self.docs[(kind, key)] = updated
        return True

    def delete_doc(self, project_id: str, kind: str, key: str) -> bool:
        return self.docs.pop((kind, key), None) is not None

    def list_docs(
        self,
        project_id: str,
        kind: str,
        *,
        prefix: str = "",
        first_prefix: str = "",
        last_prefix: str = "",
        after: str | None = None,
        limit: int = 50,
    ) -> Any:
        from types import SimpleNamespace

        keys = sorted(key for (doc_kind, key) in self.docs if doc_kind == kind)
        if prefix:
            keys = [key for key in keys if key.startswith(prefix)]
        if first_prefix:
            keys = [key for key in keys if key >= first_prefix]
        if last_prefix:
            keys = [key for key in keys if key < last_prefix[:-1] + chr(ord(last_prefix[-1]) + 1)]
        if after is not None:
            after_key = bytes.fromhex(after).decode()
            keys = [key for key in keys if key > after_key]
        page = keys[:limit]
        items = [SimpleNamespace(payload=dict(self.docs[(kind, key)]), key=key) for key in page]
        cursor = page[-1].encode().hex() if len(keys) > limit else None
        return SimpleNamespace(items=items, next_cursor=cursor)


def test_queue_index_does_not_starve_past_1000(monkeypatch: pytest.MonkeyPatch) -> None:
    store = _FakeStore()
    monkeypatch.setattr(channels, "now_seconds", lambda: 1_800_000_000)
    # Backfill marker present: index is authoritative, stream size irrelevant.
    store.put_doc("p1", channels.INDEX_KIND, f"m:{channels._hash('backfill-v1')}", {"v": 1})
    for index in range(1005):
        key = channels._hash(f"event-{index}")
        payload = {
            "v": 1,
            "state": "done" if index else "pending",
            "next_retry_at": 1_800_000_000,
            "created_at": index,
            "seq": index,
            "external_id": f"e{index}",
        }
        store.put_doc("p1", channels.EVENT_KIND, key, payload)
        if index == 0:
            channels._sync_event_index(store, "p1", key, payload)
    due = channels.due_events(store, "p1")
    assert [item["external_id"] for item in due] == ["e0"]


def test_stale_flushing_batch_reclaims_outcome_unknown(monkeypatch: pytest.MonkeyPatch) -> None:
    store = _FakeStore()
    clock = [1_800_000_000]
    monkeypatch.setattr(channels, "now_seconds", lambda: clock[0])
    store.put_doc("p1", channels.INDEX_KIND, f"m:{channels._hash('backfill-v1')}", {"v": 1})
    event_key = channels._hash("batched-event")
    store.put_doc(
        "p1",
        channels.EVENT_KIND,
        event_key,
        {
            "v": 1,
            "state": "batched",
            "decision": "batched",
            "channels_done": True,
            "batch_id": "b1",
        },
    )
    batch_key = channels._hash("batch")
    store.put_doc(
        "p1",
        channels.BATCH_KIND,
        batch_key,
        {
            "v": 1,
            "batch_id": "b1",
            "state": "flushing",
            "flushed_at": clock[0] - channels.BATCH_LEASE_SECONDS - 1,
            "flush_at": clock[0] - 600,
            "next_retry_at": clock[0] - 600,
            "events": [{"event_key": event_key}],
            "claim_token": "dead",
        },
    )
    channels._index_put(
        store,
        "p1",
        channels._due_index_key("f", clock[0] - 600, batch_key),
        {"batch_key": batch_key},
    )
    pending = channels.pending_batches(store, "p1")
    assert [batch["key"] for batch in pending] == [batch_key]
    claimed = channels.claim_batch_flush(store, "p1", batch_key)
    assert claimed is not None and claimed["reclaimed"] is True
    channels._settle_reclaimed_batch(store, "p1", claimed)
    row = store.get_doc("p1", channels.EVENT_KIND, event_key)
    assert row.payload["decision"] == "action_failed"
    assert row.payload["reason"] == "outcome_unknown"
    assert store.get_doc("p1", channels.BATCH_KIND, batch_key) is None


def test_batch_stamp_failure_keeps_stamping_for_reclaim(monkeypatch: pytest.MonkeyPatch) -> None:
    store = _FakeStore()
    monkeypatch.setattr(channels, "now_seconds", lambda: 1_800_000_000)
    event_key = channels._hash("stamp-event")
    store.put_doc("p1", channels.EVENT_KIND, event_key, {"v": 1, "state": "batched"})
    batch_key = channels._hash("stamp-batch")
    batch = {
        "v": 1,
        "batch_id": "b2",
        "state": "flushing",
        "flushed_at": 1_800_000_000,
        "claim_token": "tok",
        "events": [{"event_key": event_key}],
        "key": batch_key,
    }
    store.put_doc(
        "p1", channels.BATCH_KIND, batch_key, {k: v for k, v in batch.items() if k != "key"}
    )
    real_update = store.update_doc
    calls = {"event": 0}

    def flaky(project_id: str, kind: str, key: str, change: Any) -> bool:
        if kind == channels.EVENT_KIND:
            calls["event"] += 1
            return False
        return real_update(project_id, kind, key, change)

    monkeypatch.setattr(store, "update_doc", flaky)
    monkeypatch.setattr(channels.time, "sleep", lambda seconds: None)
    assert (
        channels.finish_batch(store, "p1", batch, decision="routed", reason="mode_live") is False
    )
    kept = store.get_doc("p1", channels.BATCH_KIND, batch_key)
    assert kept.payload["state"] == "stamping"
    assert kept.payload["stored_outcome"]["decision"] == "routed"


@pytest.mark.asyncio
async def test_observe_shadow_and_kill_switch(make: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(gitlab_forwarding, "lead_available", lambda factory, project: True)
    forwards: list[str] = []
    monkeypatch.setattr(
        gitlab_forwarding,
        "deliver_to_lead",
        lambda factory, project, text, stable_id, lead_deliver: (
            forwards.append(text) or ("lead-session", None)
        ),
    )
    app, client, project, _ = await make("factory", opted_in=True, people=True)
    binding = (await _link(client, project)).json()
    base = f"/v1/projects/{project}/factory/channels"
    # Save observe intake: configured => authoritative shadow.
    assert (
        await client.put(base + "/intake", json={"yaml": channels.DEFAULT_YAML})
    ).status_code == 200
    await _deliver(client, project, binding, _issue(11))
    _drain(app, project)
    tickets = app.state.factory.tickets.list_tickets(project, limit=10)
    items = tickets.items if hasattr(tickets, "items") else tickets
    assert all("11" not in ticket.title for ticket in items)
    stream = (await client.get(base + "/events")).json()
    issue_rows = [item for item in stream["items"] if item["type"] == "issue_opened"]
    assert issue_rows and issue_rows[0]["decision"] in ("would_route", "dropped")

    # Kill switch: queue a live batch, flip to observe, flush is suppressed.
    clock = [1_800_000_000]
    monkeypatch.setattr(channels, "now_seconds", lambda: clock[0])
    live_batch = (
        "version: 1\nintake:\n  gitlab:\n    pipeline_failed:\n"
        "      name: factory-ci\n      mode: live\n      batch: 5m\n"
        '      when: "mr.tracked && !mr.draft"\n      do: Fix it.\n'
    )
    assert (
        await client.put(base + "/intake", json={"yaml": live_batch, "confirm_multi_live": True})
    ).status_code == 200
    mr = {
        "object_kind": "merge_request",
        "user": {"username": "factory-bot"},
        "project": {"id": 42},
        "object_attributes": {
            "iid": 9,
            "action": "open",
            "title": "Fix",
            "description": "",
            "url": "https://gitlab.example.com/group/project/-/merge_requests/9",
            "target_branch": "main",
            "draft": False,
        },
    }
    await _deliver(client, project, binding, mr)
    await _deliver(client, project, binding, _pipeline(9))
    _drain(app, project)  # joins batch, window not due
    assert forwards == []
    observe_batch = live_batch.replace("mode: live", "mode: observe")
    assert (await client.put(base + "/intake", json={"yaml": observe_batch})).status_code == 200
    clock[0] += 301
    _drain(app, project)
    assert forwards == []  # kill switch stopped queued live work
    stream = (await client.get(base + "/events")).json()
    red = [item for item in stream["items"] if item["type"] == "pipeline_failed"]
    assert red and red[0]["reason"] == "suppressed_by_mode"
