"""Blocker fixes: kind codes, confidential notes, CEL bounds, index, shadow."""

from __future__ import annotations

import time
from typing import Any

import pytest

from omnigent.factory.beta import channels, gitlab_forwarding, kinds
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
)

BOB_HEADERS = {"X-Forwarded-Email": BOB}


@pytest.fixture(autouse=True)
def _public_dns(monkeypatch: pytest.MonkeyPatch) -> None:
    """Example hosts resolve public; SSRF checks fail closed on real DNS."""
    monkeypatch.setattr(
        "socket.getaddrinfo",
        lambda host, *a, **k: [(2, 1, 6, "", ("93.184.216.34", 443))],
    )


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
        if len(list(keys)) > 100:
            raise ValueError("At most 100 document keys may be read together")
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


# --- Poteto/statechart blockers ---


def test_due_queue_chunks_past_page_max(monkeypatch: pytest.MonkeyPatch) -> None:
    store = _FakeStore()
    monkeypatch.setattr(channels, "now_seconds", lambda: 1_800_000_000)
    store.put_doc("p1", channels.INDEX_KIND, f"m:{channels._hash('backfill-v1')}", {"v": 1})
    for index in range(150):
        key = channels._hash(f"due-{index}")
        payload = {
            "v": 1,
            "state": "pending",
            "next_retry_at": 1_800_000_000,
            "created_at": index,
            "seq": index,
            "external_id": f"e{index}",
        }
        store.put_doc("p1", channels.EVENT_KIND, key, payload)
        channels._sync_event_index(store, "p1", key, payload)
    due = channels.due_events(store, "p1")
    assert len(due) == 150


def test_pipeline_non_success_never_resets_attempt_cap() -> None:
    for status, expected in (
        ("failed", "pipeline_failed"),
        ("success", "pipeline_succeeded"),
        ("pending", "pipeline_updated"),
        ("running", "pipeline_updated"),
        ("canceled", "pipeline_updated"),
        ("skipped", "pipeline_updated"),
    ):
        event = gitlab_forwarding.normalize_gitlab_event(_pipeline(9, status=status))
        assert event["type"] == expected, status
    store = _FakeStore()
    store.put_doc("p1", channels.INDEX_KIND, f"m:{channels._hash('backfill-v1')}", {"v": 1})
    entity = "binding:gitlab:pipeline:9"
    channels.record_attempt(store, "p1", "factory-ci", entity, {"at": 1, "run_id": 1})
    from types import SimpleNamespace

    project = SimpleNamespace(id="p1", config={})
    for status in ("pending", "canceled"):
        event = gitlab_forwarding.normalize_gitlab_event(_pipeline(9, status=status))
        key = channels._hash(f"claim-{status}")
        claim = {
            "key": key,
            "entity_key": entity,
            "payload": {"external_id": status, "entity_key": entity},
        }
        store.put_doc("p1", channels.EVENT_KIND, key, {"v": 1, "state": "processing"})
        channels.decide_and_record(store, project, {}, event, claim)
        assert len(channels.attempt_history(store, "p1", "factory-ci", entity)) == 1
    event = gitlab_forwarding.normalize_gitlab_event(_pipeline(9, status="success"))
    key = channels._hash("claim-success")
    store.put_doc("p1", channels.EVENT_KIND, key, {"v": 1, "state": "processing"})
    channels.decide_and_record(
        store,
        project,
        {},
        event,
        {"key": key, "entity_key": entity, "payload": {"external_id": "s", "entity_key": entity}},
    )
    assert channels.attempt_history(store, "p1", "factory-ci", entity) == []


def test_batch_join_callback_replay_is_not_false_success(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from types import SimpleNamespace

    store = _FakeStore()
    monkeypatch.setattr(channels, "now_seconds", lambda: 1_800_000_000)
    monkeypatch.setattr(channels.time, "sleep", lambda seconds: None)
    rule = channels.Rule(
        event_type="pipeline_failed",
        name="factory-ci",
        mode="live",
        when=None,
        do="Fix",
        batch_window=300,
    )
    project = SimpleNamespace(id="p1", config={})
    event = gitlab_forwarding.normalize_gitlab_event(_pipeline(9))
    first_claim = {
        "key": "event-1",
        "entity_key": "e9",
        "version": 1,
        "payload": {"type": "pipeline_failed"},
    }
    store.put_doc("p1", channels.EVENT_KIND, "event-1", {"v": 1, "state": "processing"})
    batch = channels.join_batch(store, project, "b1", rule, event, first_claim)
    assert batch is not None
    assert [item["event_key"] for item in batch["events"]] == ["event-1"]

    # Store replays the append callback: first against pending (captured),
    # then the batch flips to flushing and the callback returns None.
    real_update = store.update_doc
    replayed = {"done": False}

    def replay(project_id: str, kind: str, key: str, change: Any) -> bool:
        if kind == channels.BATCH_KIND and not replayed["done"]:
            replayed["done"] = True
            current = dict(store.docs[(kind, key)])
            assert change(dict(current)) is not None  # captured here
            store.docs[(kind, key)] = {**current, "state": "flushing", "flushed_at": 1_800_000_000}
            assert change(dict(store.docs[(kind, key)])) is None
            return False
        return real_update(project_id, kind, key, change)

    monkeypatch.setattr(store, "update_doc", replay)
    store.put_doc("p1", channels.EVENT_KIND, "event-2", {"v": 1, "state": "processing"})
    second_claim = {
        "key": "event-2",
        "entity_key": "e9",
        "version": 1,
        "payload": {"type": "pipeline_failed"},
    }
    assert channels.join_batch(store, project, "b1", rule, event, second_claim) is None
    row = store.get_doc("p1", channels.EVENT_KIND, "event-2")
    assert not row.payload.get("batch_id")  # not stamped as batched


@pytest.mark.asyncio
async def test_join_during_flush_retries_into_next_batch(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(gitlab_forwarding, "lead_available", lambda factory, project: True)
    forwards: list[str] = []
    monkeypatch.setattr(
        gitlab_forwarding,
        "deliver_to_lead",
        lambda factory, project, text, stable_id, lead_deliver: (
            forwards.append(text) or ("lead-session", None)
        ),
    )
    monkeypatch.setattr(channels.time, "sleep", lambda seconds: None)
    clock = [1_800_000_000]
    monkeypatch.setattr(channels, "now_seconds", lambda: clock[0])
    app, client, project, _ = await make("factory", opted_in=True, people=True)
    binding = (await _link(client, project)).json()
    base = f"/v1/projects/{project}/factory/channels"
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
    first = _pipeline(9)
    first["object_attributes"]["id"] = 1
    await _deliver(client, project, binding, first)
    _drain(app, project)  # first event joins pending batch
    store = app.state.factory.beta
    batches = store.list_docs(project, channels.BATCH_KIND, limit=10).items
    assert len(batches) == 1
    batch_key = batches[0].key
    # Flush in progress (not stale) while second event arrives.
    store.update_doc(
        project,
        channels.BATCH_KIND,
        batch_key,
        lambda payload: {**payload, "state": "flushing", "flushed_at": clock[0]},
    )
    second = _pipeline(9)
    second["object_attributes"]["id"] = 2
    second["object_attributes"]["sha"] = "b" * 40
    await _deliver(client, project, binding, second)
    _drain(app, project)
    stream = (await client.get(base + "/events")).json()["items"]
    second_rows = [
        i for i in stream if i["type"] == "pipeline_failed" and i["decision"] == "retrying"
    ]
    assert second_rows and second_rows[0]["reason"] == "batch_join_retry"
    assert forwards == []
    # Flush finishes; retry joins a fresh batch and acts exactly once.
    store.delete_doc(project, channels.BATCH_KIND, batch_key)
    clock[0] += 31
    _drain(app, project)
    clock[0] += 301
    _drain(app, project)
    assert len(forwards) == 1


def test_ssrf_instance_url_canonicalisation(monkeypatch: pytest.MonkeyPatch) -> None:
    from omnigent.factory.beta import gitlab_link

    def cleaned(url: str, allow: bool = False) -> str:
        return gitlab_link._cleaned(
            gitlab_link.GitLabLinkBody(
                instance_url=url, gitlab_project_id=1, allow_private_instance=allow
            )
        )

    for url in (
        "https://2130706433",
        "https://0x7f000001",
        "https://0177.0.0.1",
        "https://127.1",
        "https://localhost.",
        "https://foo.localhost",
        "https://[::ffff:127.0.0.1]",
        "https://10.0.0.5",
    ):
        with pytest.raises(Exception, match="private"):
            cleaned(url)
    assert cleaned("https://2130706433", allow=True) == "https://127.0.0.1"
    assert cleaned("https://GITLAB.Example.COM.:443/") == "https://gitlab.example.com"
    # Name resolving to an internal address is refused.
    monkeypatch.setattr(
        gitlab_link.socket,
        "getaddrinfo",
        lambda *a, **k: [(2, 1, 6, "", ("10.1.2.3", 443))],
    )
    with pytest.raises(Exception, match="private"):
        cleaned("https://sneaky.example.com")
    assert cleaned("https://sneaky.example.com", allow=True) == "https://sneaky.example.com"


def test_env_oauth_app_requires_instance_pin(monkeypatch: pytest.MonkeyPatch) -> None:
    from omnigent.factory.beta import gitlab_link

    monkeypatch.setenv("OMNIGENT_GITLAB_OAUTH_CLIENT_ID", "env-id")
    monkeypatch.setenv("OMNIGENT_GITLAB_OAUTH_CLIENT_SECRET", "env-secret")
    monkeypatch.delenv("OMNIGENT_GITLAB_INSTANCE", raising=False)
    assert gitlab_link._env_oauth_app() is None
    assert gitlab_link._env_oauth_app("https://gitlab.example.com") is None
    assert gitlab_link._env_oauth_status()["configured"] is False
    monkeypatch.setenv("OMNIGENT_GITLAB_INSTANCE", "https://gitlab.example.com")
    assert gitlab_link._env_oauth_app("https://gitlab.example.com") is not None
    assert gitlab_link._env_oauth_app("https://other.example.com") is None


async def test_synthetic_test_delivery_is_inert(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(gitlab_forwarding, "lead_available", lambda factory, project: True)
    app, client, project, _ = await make("factory", opted_in=True, people=True)
    binding = (await _link(client, project)).json()
    base = f"/v1/projects/{project}/factory/channels"
    live = channels.DEFAULT_YAML.replace("mode: observe", "mode: live")
    assert (
        await client.put(base + "/intake", json={"yaml": live, "confirm_multi_live": True})
    ).status_code == 200
    payload = _issue(1)
    payload["channel_test"] = True
    payload["labels"] = [{"title": "factory"}]
    await _deliver(client, project, binding, payload)
    _drain(app, project)
    tickets = app.state.factory.tickets.list_tickets(project, limit=10)
    items = tickets.items if hasattr(tickets, "items") else tickets
    assert items == []
    stream = (await client.get(base + "/events")).json()["items"]
    assert stream[0]["decision"] == "dropped" and stream[0]["reason"] == "synthetic_test"


def test_stream_index_newest_first_past_1000() -> None:
    store = _FakeStore()
    store.put_doc("p1", channels.INDEX_KIND, f"m:{channels._hash('stream-v2')}", {"v": 1})
    for index in range(1005):
        key = channels._hash(f"stream-{index}")
        payload = {
            "v": 1,
            "created_at": index,
            "seq": index,
            "external_id": f"e{index}",
            "decision": "escalated" if index == 1004 else "routed",
        }
        store.put_doc("p1", channels.EVENT_KIND, key, payload)
        channels._sync_stream_index(store, "p1", key, payload)
    events = channels._all_events(store, "p1")
    assert len(events) == 1000
    assert events[0]["external_id"] == "e1004" and events[0]["decision"] == "escalated"
    assert [item["external_id"] for item in events[:100]] == [
        f"e{index}" for index in range(1004, 904, -1)
    ]
    assert events[-1]["external_id"] == "e5"


def test_delivery_id_is_stored_only_as_sha256() -> None:
    """The raw delivery header never lands in a document or the stream view."""
    import hashlib
    from types import SimpleNamespace

    store = _FakeStore()
    event = {
        "source": "gitlab",
        "type": "issue_opened",
        "entity_kind": "issue",
        "entity_number": 7,
        "actor": "dev",
    }
    raw = "delivery-" + "x" * 500
    claim = channels.enqueue_delivery(store, SimpleNamespace(id="p1"), "b1", event, raw)
    assert claim is not None and claim["inserted"]
    expected = hashlib.sha256(raw.encode()).hexdigest()
    assert claim["payload"]["external_id"] == expected
    assert claim["payload"]["delivery_id"] == expected
    assert raw not in str(store.docs)
    again = channels.enqueue_delivery(store, SimpleNamespace(id="p1"), "b1", event, raw)
    assert again is not None and not again["inserted"]


def test_batch_append_stops_at_max() -> None:
    """A full pending batch refuses more events; the caller retries later."""
    from types import SimpleNamespace

    store = _FakeStore()
    rule = channels.Rule(
        event_type="pipeline_failed",
        name="factory-ci",
        mode="live",
        when=None,
        do="Fix",
        batch_window=300,
        batch_max=2,
    )
    project = SimpleNamespace(id="p1", config={})
    event = gitlab_forwarding.normalize_gitlab_event(_pipeline(9))
    for index in (1, 2):
        store.put_doc("p1", channels.EVENT_KIND, f"event-{index}", {"v": 1, "state": "processing"})
        claim = {
            "key": f"event-{index}",
            "entity_key": "e9",
            "version": 1,
            "payload": {"type": "pipeline_failed"},
        }
        batch = channels.join_batch(store, project, "b1", rule, event, claim)
        assert batch is not None and len(batch["events"]) == index
    store.put_doc("p1", channels.EVENT_KIND, "event-3", {"v": 1, "state": "processing"})
    claim = {
        "key": "event-3",
        "entity_key": "e9",
        "version": 1,
        "payload": {"type": "pipeline_failed"},
    }
    assert channels.join_batch(store, project, "b1", rule, event, claim) is None
    batches = [doc for (kind, _), doc in store.docs.items() if kind == channels.BATCH_KIND]
    assert len(batches) == 1 and len(batches[0]["events"]) == 2
    assert not store.get_doc("p1", channels.EVENT_KIND, "event-3").payload.get("batch_id")


def test_observe_proof_is_bound_to_the_rule_fingerprint() -> None:
    """Observe evidence covers event+name+when+do+batch, not just the name."""
    from dataclasses import replace

    store = _FakeStore()
    rule = channels.Rule(
        event_type="pipeline_failed",
        name="factory-ci",
        mode="observe",
        when="mr.tracked",
        do="Fix it",
        batch_window=300,
        batch_max=3,
    )
    channels._bump_observe_count(store, "p1", rule)
    assert channels.observe_count(store, "p1", rule) == 1
    # Going live with the identical rule keeps the proof (mode excluded).
    assert channels.observe_count(store, "p1", replace(rule, mode="live")) == 1
    for changed in (
        replace(rule, event_type="issue_opened"),
        replace(rule, name="other"),
        replace(rule, when="mr.draft"),
        replace(rule, when=None),
        replace(rule, do="Something else"),
        replace(rule, batch_window=60),
        replace(rule, batch_window=None),
        replace(rule, batch_max=4),
    ):
        assert channels.observe_count(store, "p1", changed) == 0, changed


def test_escalation_comments_before_marking_escalated() -> None:
    """The mapped ticket gets one comment per cap episode, then the mark."""
    from types import SimpleNamespace

    store = _FakeStore()
    binding = {"instance_url": "https://gitlab.example.com", "gitlab_project_id": 42}
    event = {"entity_kind": "issue", "entity_number": 7}
    key = gitlab_forwarding._ticket_key(binding, "issue", 7)
    store.put_doc("p1", gitlab_forwarding.TICKET_KIND, key, {"v": 1, "ticket_id": "t1"})
    comments: list[dict[str, Any]] = []

    def append_event(project_id: str, ticket_id: str, **kwargs: Any) -> Any:
        # The mark must not be set yet when the comment lands.
        assert not channels.escalated_since_success(store, "p1", "factory-ci", "e7")
        comments.append({"ticket_id": ticket_id, **kwargs})
        return SimpleNamespace(id="ev1")

    factory = SimpleNamespace(
        beta=store,
        tickets=SimpleNamespace(append_event=append_event),
        ticket_events_written=lambda appended: None,
    )
    project = SimpleNamespace(id="p1", user_id="alice")
    outcome = gitlab_forwarding._escalate(
        factory,
        project,
        binding,
        event,
        rule_name="factory-ci",
        entity_key="e7",
        cap=3,
        attempts=[{"run_id": 1, "commit": "abc", "failed_jobs": ["test"]}],
    )
    assert outcome["decision"] == "escalated"
    assert len(comments) == 1 and comments[0]["ticket_id"] == "t1"
    assert channels.escalated_since_success(store, "p1", "factory-ci", "e7")
    # Same episode again: no second comment.
    gitlab_forwarding._escalate(
        factory,
        project,
        binding,
        event,
        rule_name="factory-ci",
        entity_key="e7",
        cap=3,
        attempts=[],
    )
    assert len(comments) == 1


def test_ssrf_metadata_and_unresolvable_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    from omnigent.factory.beta import gitlab_api, gitlab_link

    def cleaned(url: str, allow: bool = False) -> str:
        return gitlab_link._cleaned(
            gitlab_link.GitLabLinkBody(
                instance_url=url, gitlab_project_id=1, allow_private_instance=allow
            )
        )

    for url in (
        "https://169.254.169.254",
        "https://[fd00:ec2::254]",
        "https://metadata.google.internal",
    ):
        with pytest.raises(Exception, match="metadata"):
            cleaned(url, allow=True)
    # Unresolvable names fail closed instead of guessing public.
    import socket as socket_module

    def no_dns(*args: Any, **kwargs: Any) -> Any:
        raise socket_module.gaierror("no such host")

    monkeypatch.setattr("socket.getaddrinfo", no_dns)
    with pytest.raises(Exception, match="private"):
        cleaned("https://gone.example.com")
    assert cleaned("https://gone.example.com", allow=True) == "https://gone.example.com"
    # Outbound recheck: metadata always blocked, rebinding blocked,
    # private only with the owner's opt-in.
    assert gitlab_api.outbound_blocked("https://169.254.169.254/api", allow_private=True)
    assert gitlab_api.outbound_blocked("https://metadata.google.internal/api", allow_private=True)
    assert gitlab_api.outbound_blocked("https://gone.example.com/api")
    assert not gitlab_api.outbound_blocked("https://gone.example.com/api", allow_private=True)
    assert gitlab_api.outbound_blocked("https://10.0.0.5/api")
    assert not gitlab_api.outbound_blocked("https://10.0.0.5/api", allow_private=True)


async def test_missing_project_id_and_second_channel_refused(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(gitlab_forwarding, "lead_available", lambda factory, project: True)
    _app, client, project, _ = await make("factory", opted_in=True, people=True)
    binding = (await _link(client, project)).json()
    from tests.server.test_factory_beta_gitlab_link import _deliver

    payload = _issue()
    del payload["project"]
    refused = await _deliver(client, project, binding, payload)
    assert refused.status_code == 403
    # v0 one channel per Factory project: second repo conflicts.
    second = await _link(client, project, gitlab_project_id=43, project_path="group/other")
    assert second.status_code == 409
    assert "One channel per project" in second.text
    # Re-linking the same repo returns the existing channel.
    again = await _link(client, project)
    assert again.status_code == 200 and again.json()["id"] == binding["id"]


async def test_invalid_stored_yaml_fails_closed_and_repairs(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(gitlab_forwarding, "lead_available", lambda factory, project: True)
    app, client, project, _ = await make("factory", opted_in=True, people=True)
    binding = (await _link(client, project)).json()
    base = f"/v1/projects/{project}/factory/channels"
    # Simulate stored YAML a newer parser rejects: valid on save, then
    # parsing it starts raising (schema tightening / manual DB edit).
    saved = await client.put(base + "/intake", json={"yaml": channels.DEFAULT_YAML + "# broken\n"})
    assert saved.status_code == 200, saved.text
    real_parse = channels.parse_intake_yaml

    def strict_parse(text: Any) -> Any:
        if isinstance(text, str) and "broken" in text:
            raise ValueError("Intake YAML does not parse: simulated")
        return real_parse(text)

    monkeypatch.setattr(channels, "parse_intake_yaml", strict_parse)
    assert (await client.get(base + "/intake")).status_code == 400
    from tests.server.test_factory_beta_gitlab_link import _deliver

    issue = _issue()
    issue["labels"] = [{"title": "factory"}]
    assert (await _deliver(client, project, binding, issue)).status_code == 200
    _drain(app, project)
    stream = (await client.get(base + "/events")).json()["items"]
    assert stream[0]["decision"] == "dropped" and stream[0]["reason"] == "invalid_config"
    tickets = app.state.factory.tickets.list_tickets(project, limit=10)
    assert len(tickets.items if hasattr(tickets, "items") else tickets) == 0
    # Saving valid YAML repairs it.
    saved = await client.put(base + "/intake", json={"yaml": channels.DEFAULT_YAML})
    assert saved.status_code == 200, saved.text
    assert (await client.get(base + "/intake")).status_code == 200


@pytest.mark.asyncio
async def test_worker_gate_closed_scans_and_spawns_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from types import SimpleNamespace

    from omnigent.factory.beta import gitlab_link

    scanned: list[bool] = []
    monkeypatch.setattr(gitlab_link, "WORKER_AUTOSTART", True)
    monkeypatch.setattr(channels, "boot_scan", lambda store: scanned.append(True) or [])
    monkeypatch.delenv("OMNIGENT_CHANNELS_WORKER", raising=False)
    gate_open = False
    factory = SimpleNamespace(beta=object(), may_be_enabled=lambda: True, beta_ready=lambda: True)
    fake_app = SimpleNamespace(state=SimpleNamespace())
    task = gitlab_link.ensure_worker(
        fake_app,
        factory,
        enabled=lambda: gate_open,  # type: ignore[arg-type]
    )
    assert task is None and scanned == []
    assert getattr(factory, "_channel_worker_task", None) is None
    # Subsequent webhook calls without enabled= must still obey the saved gate.
    assert gitlab_link.ensure_worker(fake_app, factory) is None and scanned == []  # type: ignore[arg-type]
    factory_off = SimpleNamespace(
        beta=object(), may_be_enabled=lambda: False, beta_ready=lambda: True
    )
    task = gitlab_link.ensure_worker(
        SimpleNamespace(state=SimpleNamespace()),
        factory_off,
        enabled=lambda: True,  # type: ignore[arg-type]
    )
    assert task is None and scanned == []
    # When the gate opens, separate runtimes track independent tasks and stop cleanly.
    gate_open = True
    factory2 = SimpleNamespace(beta=object(), may_be_enabled=lambda: True, beta_ready=lambda: True)
    task1 = gitlab_link.ensure_worker(fake_app, factory)  # type: ignore[arg-type]
    task2 = gitlab_link.ensure_worker(
        SimpleNamespace(state=SimpleNamespace()),
        factory2,  # type: ignore[arg-type]
        enabled=lambda: True,  # type: ignore[arg-type]
    )
    try:
        assert task1 is not None and task2 is not None and task1 is not task2
        assert getattr(factory, "_channel_worker_task", None) is task1
        assert getattr(factory2, "_channel_worker_task", None) is task2
    finally:
        await gitlab_link.stop_worker(factory)  # type: ignore[arg-type]
        await gitlab_link.stop_worker(factory2)  # type: ignore[arg-type]
    assert getattr(factory, "_channel_worker_task", None) is None
    assert getattr(factory2, "_channel_worker_task", None) is None


def test_metadata_goog_always_blocked() -> None:
    from omnigent.factory.beta import gitlab_api

    assert gitlab_api.host_is_metadata("metadata.goog.")
    assert gitlab_api.outbound_blocked(
        "https://metadata.goog/computeMetadata/v1/", allow_private=True
    )


@pytest.mark.asyncio
async def test_list_events_does_not_register_project(make: Any) -> None:
    _app, client, project, _ = await make("factory", opted_in=True, people=True)
    channels._registered_projects.discard(project)
    response = await client.get(f"/v1/projects/{project}/factory/channels/events")
    assert response.status_code == 200
    assert project not in channels.registered_projects()


@pytest.mark.asyncio
async def test_oauth_persists_and_forwards_allow_private_instance(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    import socket as _socket
    from urllib.parse import parse_qs, urlparse

    from omnigent.factory.beta import gitlab_api, gitlab_link

    monkeypatch.setattr(
        "socket.getaddrinfo",
        lambda host, *a, **k: (
            [(2, 1, 6, "", ("10.0.0.50", 443))]
            if host == "git.corp.internal"
            else [(2, 1, 6, "", ("93.184.216.34", 443))]
        ),
    )
    assert _socket.getaddrinfo("git.corp.internal", 443)[0][4][0] == "10.0.0.50"

    app, client, project, _ = await make("factory", opted_in=True, people=True)
    base = f"/v1/projects/{project}/gitlab"
    linked = await client.post(
        base + "/links",
        json={
            "instance_url": "https://git.corp.internal",
            "gitlab_project_id": 42,
            "allow_private_instance": True,
        },
    )
    assert linked.status_code == 200, linked.text
    binding = linked.json()
    saved = await client.put(
        base + "/oauth-app",
        json={
            "instance_url": "https://git.corp.internal",
            "client_id": "app-id",
            "client_secret": "app-secret",
            "allow_private_instance": True,
        },
    )
    assert saved.status_code == 200, saved.text
    start = await client.post(f"{base}/links/{binding['id']}/oauth/start")
    assert start.status_code == 200, start.text
    state = parse_qs(urlparse(start.json()["authorize_url"]).query)["state"][0]
    state_key = gitlab_link._hash_key(state)
    pending = app.state.factory.beta.get_doc(project, gitlab_link.OAUTH_STATE_KIND, state_key)
    assert pending is not None and pending.payload["allow_private_instance"] is True

    seen: list[bool] = []

    def fake_exchange(*args: Any, **kwargs: Any) -> gitlab_api.ApiResult:
        seen.append(bool(kwargs.get("allow_private")))
        return gitlab_api.ApiResult(401)

    monkeypatch.setattr(gitlab_api, "exchange_oauth_code", fake_exchange)
    callback = await client.get(
        f"{base}/oauth/callback",
        params={"code": "code-1", "state": state},
        follow_redirects=False,
    )
    assert callback.status_code == 302
    assert seen == [True]
