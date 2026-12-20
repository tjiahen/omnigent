"""Channel queue/stream index behaviour past the scan caps."""

from __future__ import annotations

from typing import Any

import pytest

from omnigent.factory.beta import channels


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


def test_stream_index_newest_first_past_1000() -> None:
    store = _FakeStore()
    for index in range(1005):
        key = channels._hash(f"stream-{index}")
        payload = {
            "v": 1,
            "created_at": index,
            "seq": index,
            "external_id": f"e{index}",
            "decision": "observed",
        }
        store.put_doc("p1", channels.EVENT_KIND, key, payload)
        channels._sync_stream_index(store, "p1", key, payload)
    events = channels._all_events(store, "p1")
    assert len(events) == 1000
    assert events[0]["external_id"] == "e1004"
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
    # The same raw id still dedupes.
    again = channels.enqueue_delivery(store, SimpleNamespace(id="p1"), "b1", event, raw)
    assert again is not None and not again["inserted"]


def test_transient_still_linked_error_does_not_drop_delivery() -> None:
    """Transient link lookup failures leave the event processing for reclaim."""
    from types import SimpleNamespace

    store = _FakeStore()
    event = {
        "source": "gitlab",
        "type": "issue_opened",
        "entity_kind": "issue",
        "entity_number": 7,
        "actor": "dev",
    }
    claim = channels.enqueue_delivery(store, SimpleNamespace(id="p1"), "b1", event, "deliv-1")
    assert claim is not None

    def _boom(_binding_id: str) -> bool:
        raise RuntimeError("transient db blip")

    assert channels.drain_project(store, "p1", still_linked=_boom) == 1
    doc = store.get_doc("p1", channels.EVENT_KIND, claim["key"])
    assert doc is not None
    assert doc.payload["state"] == "processing"
    assert doc.payload["decision"] == "pending"

    # Explicit False drops the row as binding_gone.
    claim2 = channels.enqueue_delivery(store, SimpleNamespace(id="p1"), "b2", event, "deliv-2")
    assert claim2 is not None
    assert channels.drain_project(store, "p1", still_linked=lambda _bid: False) == 1
    doc2 = store.get_doc("p1", channels.EVENT_KIND, claim2["key"])
    assert doc2 is not None
    assert doc2.payload["state"] == "done"
    assert doc2.payload["decision"] == "dropped"
    assert doc2.payload["reason"] == "binding_gone"
