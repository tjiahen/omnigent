"""Channels outbox: draft-approve replies to the bound GitLab item."""

from __future__ import annotations

import json
from types import SimpleNamespace
from typing import Any

import pytest

from omnigent.factory.beta import channel_outbox, gitlab_api, gitlab_forwarding
from omnigent.factory.beta.store import BetaStoreError
from omnigent.factory.beta.tools import BetaToolCall
from tests.server.test_factory_beta import make as make
from tests.server.test_factory_beta_gitlab_link import _deliver, _drain, _issue, _link


def _mock(monkeypatch: pytest.MonkeyPatch) -> list[Any]:
    import httpx

    requests: list[Any] = []

    def handler(request: Any) -> Any:
        requests.append(request)
        if request.url.path == "/api/v4/user":
            return httpx.Response(200, json={"username": "factory-bot"})
        if request.url.path.endswith("/notes"):
            return httpx.Response(201, json={"id": 4242})
        return httpx.Response(200, json={})

    monkeypatch.setattr(gitlab_api, "transport_factory", lambda: httpx.MockTransport(handler))
    return requests


def _notes(requests: list[Any]) -> list[Any]:
    return [r for r in requests if r.url.path.endswith("/notes")]


async def _setup(make: Any, monkeypatch: pytest.MonkeyPatch, *, token: bool = True):
    monkeypatch.setattr(gitlab_forwarding, "lead_available", lambda factory, project: True)
    requests = _mock(monkeypatch)
    app, client, project, _ = await make("factory", opted_in=True, people=True)
    binding = (await _link(client, project)).json()
    if token:
        saved = await client.patch(
            f"/v1/projects/{project}/gitlab/links/{binding['id']}/service-account",
            json={"token": "glpat-test-token"},
        )
        assert saved.status_code == 200, saved.text
    await _deliver(client, project, binding, _issue())
    _drain(app, project)
    tickets = app.state.factory.tickets.list_tickets(project, limit=10)
    items = tickets.items if hasattr(tickets, "items") else tickets
    assert len(items) == 1
    entity = (
        app.state.factory.projects.get(project) if hasattr(app.state.factory, "projects") else None
    )
    return app, client, project, binding, items[0], requests, entity


def _call(app: Any, project: str, ticket_id: str, body: str) -> dict[str, Any]:
    runtime = app.state.factory
    project_entity = SimpleNamespace(id=project, settings={})
    # outbound_mode reads saved settings via current_config(project entity);
    # use the real entity when the runtime exposes one.
    getter = getattr(runtime, "project", None)
    if callable(getter):
        project_entity = getter(project) or project_entity
    call = BetaToolCall(
        runtime=runtime,
        conversation=SimpleNamespace(id="session-1"),
        project=project_entity,
        arguments={"ticket_id": ticket_id, "body": body},
        actor=None,
    )
    return json.loads(channel_outbox.reply_tool(call))


async def _set_outbound(client: Any, project: str, mode: str) -> None:
    base = f"/v1/projects/{project}/factory/channels"
    current = (await client.get(base + "/intake")).json()["yaml"]
    stripped = "\n".join(line for line in current.splitlines() if not line.startswith("outbound:"))
    yaml = stripped.replace("version: 1", f"version: 1\noutbound: {mode}", 1)
    saved = await client.put(base + "/intake", json={"yaml": yaml, "confirm_multi_live": True})
    assert saved.status_code == 200, saved.text


@pytest.mark.asyncio
async def test_draft_approve_posts_once_and_duplicates_noop(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    app, client, project, _binding, ticket, requests, _ = await _setup(make, monkeypatch)
    first = _call(app, project, ticket.id, "Thanks, looking into it.")
    assert first["state"] == "pending_draft"
    assert _notes(requests) == []
    again = _call(app, project, ticket.id, "Thanks, looking into it.")
    assert again["outbox_id"] == first["outbox_id"]

    base = f"/v1/projects/{project}/factory/channels"
    drafts = (await client.get(base + "/outbox")).json()
    assert drafts["mode"] == "draft" and len(drafts["items"]) == 1

    approved = await client.post(base + f"/outbox/{first['outbox_id']}/approve", json={})
    assert approved.status_code == 200, approved.text
    assert approved.json()["state"] == "sent"
    assert approved.json()["note_url"].endswith("#note_4242")
    assert len(_notes(requests)) == 1
    note = _notes(requests)[0]
    assert "/issues/7/notes" in note.url.path
    assert note.headers.get("private-token") == "glpat-test-token"

    # Duplicate approve and duplicate tool call: still one post.
    assert (await client.post(base + f"/outbox/{first['outbox_id']}/approve", json={})).json()[
        "state"
    ] == "sent"
    _call(app, project, ticket.id, "Thanks, looking into it.")
    assert len(_notes(requests)) == 1

    stream = (await client.get(base + "/events")).json()["items"]
    outbound = [item for item in stream if item["type"] == "outbound_reply"]
    assert outbound and outbound[0]["decision"] == "sent"
    assert outbound[0]["outbox"]["note_url"].endswith("#note_4242")


@pytest.mark.asyncio
async def test_reject_edit_auto_off_and_kill_switch(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    app, client, project, _binding, ticket, requests, _ = await _setup(make, monkeypatch)
    base = f"/v1/projects/{project}/factory/channels"

    rejected = _call(app, project, ticket.id, "Reject me")
    done = await client.post(base + f"/outbox/{rejected['outbox_id']}/reject", json={})
    assert done.json()["state"] == "rejected"
    assert _notes(requests) == []

    edited = _call(app, project, ticket.id, "Original text")
    approved = await client.post(
        base + f"/outbox/{edited['outbox_id']}/approve", json={"body": "Edited text"}
    )
    assert approved.json()["state"] == "sent" and approved.json()["edited"] is True
    assert b"Edited text" in _notes(requests)[-1].content

    await _set_outbound(client, project, "auto")
    auto = _call(app, project, ticket.id, "Auto reply")
    assert auto["state"] == "sent"

    # Kill switch: queued draft approved after off -> suppressed, no post.
    await _set_outbound(client, project, "draft")
    queued = _call(app, project, ticket.id, "Queued reply")
    await _set_outbound(client, project, "off")
    before = len(_notes(requests))
    suppressed = await client.post(base + f"/outbox/{queued['outbox_id']}/approve", json={})
    assert suppressed.json()["state"] == "suppressed"
    assert len(_notes(requests)) == before
    with pytest.raises(BetaStoreError, match="off"):
        _call(app, project, ticket.id, "While off")


@pytest.mark.asyncio
async def test_unbound_confidential_and_missing_service_account(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    app, client, project, binding, ticket, requests, _ = await _setup(
        make, monkeypatch, token=False
    )
    base = f"/v1/projects/{project}/factory/channels"
    draft = _call(app, project, ticket.id, "Needs a bot token")
    approved = await client.post(base + f"/outbox/{draft['outbox_id']}/approve", json={})
    assert approved.status_code == 409
    assert "service account" in approved.text.lower()
    rows = (await client.get(base + "/outbox")).json()["items"]
    assert rows[0]["state"] == "approved"  # queued, visible, not lost
    assert _notes(requests) == []

    # Unbound ticket: clear error, no post.
    from omnigent.factory.ticket_store import EventActor

    other = app.state.factory.tickets.create_ticket(
        project,
        title="Local only",
        description="",
        stage_id=ticket.stage_id,
        actor=EventActor(user_id=None),
    )
    with pytest.raises(BetaStoreError, match="no bound GitLab destination"):
        _call(app, project, other.id, "Hello?")
    # Free-form destination arguments are refused by schema.
    runtime = app.state.factory
    bad = BetaToolCall(
        runtime=runtime,
        conversation=SimpleNamespace(id="s"),
        project=SimpleNamespace(id=project, settings={}),
        arguments={"ticket_id": ticket.id, "body": "x", "iid": 99},
        actor=None,
    )
    with pytest.raises(BetaStoreError):
        channel_outbox.reply_tool(bad)

    # Confidential bound item: blocked at enqueue.
    store = app.state.factory.beta
    store.put_doc(
        project,
        "gitlab_ticket",
        "c0ffee00c0ffee00c0ffee00c0ffee00",
        {
            "v": 1,
            "ticket_id": other.id,
            "kind": "issue",
            "entity_number": 8,
            "url": "https://gitlab.example.com/group/project/-/issues/8",
            "binding_id": binding["id"],
            "confidential": True,
        },
    )
    with pytest.raises(BetaStoreError, match="confidential"):
        _call(app, project, other.id, "Secret reply")
    assert _notes(requests) == []


@pytest.mark.asyncio
async def test_approved_reply_destination_pinned_against_remap(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    app, client, project, _binding, ticket, requests, _ = await _setup(make, monkeypatch)
    draft = _call(app, project, ticket.id, "Pinned reply")
    assert draft["state"] == "pending_draft"
    # Ticket remapped to issue 99 after enqueue; approver saw issue 7.
    store = app.state.factory.beta
    for kind in ("gitlab_ticket", "channel_index"):
        for doc in store.list_docs(project, kind, limit=100).items:
            if doc.payload.get("ticket_id") == ticket.id:
                store.update_doc(
                    project,
                    kind,
                    doc.key,
                    lambda payload: {
                        **payload,
                        "entity_number": 99,
                        "url": "https://gitlab.example.com/group/project/-/issues/99",
                    },
                )
    base = f"/v1/projects/{project}/factory/channels"
    approved = await client.post(base + f"/outbox/{draft['outbox_id']}/approve", json={})
    assert approved.json()["state"] == "sent", approved.text
    notes = _notes(requests)
    assert len(notes) == 1 and "/issues/7/notes" in notes[0].url.path


@pytest.mark.asyncio
async def test_approved_queued_suppressed_on_unlink(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    app, client, project, binding, ticket, requests, _ = await _setup(
        make, monkeypatch, token=False
    )
    queued = _call(app, project, ticket.id, "Queued reply")
    base = f"/v1/projects/{project}/factory/channels"
    approved = await client.post(base + f"/outbox/{queued['outbox_id']}/approve", json={})
    assert approved.status_code == 409  # no bot token; row stays approved+queued
    unlinked = await client.delete(f"/v1/projects/{project}/gitlab/links/{binding['id']}")
    assert unlinked.status_code == 200, unlinked.text
    factory = app.state.factory
    row = channel_outbox.send_row(factory.beta, factory.project(project), queued["outbox_id"])
    assert row["state"] == "suppressed"
    assert _notes(requests) == []


class _OutboxStore:
    """FakeStore plus audit capture, from the blockers suite."""

    def __init__(self) -> None:
        from tests.server.test_factory_beta_channels_blockers import _FakeStore

        self._inner = _FakeStore()
        self.docs = self._inner.docs
        self.audits: list[dict[str, Any]] = []
        self.outbox_gets = 0

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    def get_doc(self, project_id: str, kind: str, key: str) -> Any:
        if kind == channel_outbox.OUTBOX_KIND:
            self.outbox_gets += 1
        return self._inner.get_doc(project_id, kind, key)

    def append_events(self, project_id: str, stream: str, payloads: Any) -> int:
        self.audits.extend(payloads)
        return len(payloads)


def _outbox_project() -> Any:
    return SimpleNamespace(id="p1", config={})


def _seed_destination(store: _OutboxStore) -> None:
    store.put_doc(
        "p1",
        "gitlab_binding",
        "b1",
        {
            "v": 1,
            "instance_url": "https://gitlab.example.com",
            "gitlab_project_id": 42,
            "project_path": "group/project",
            "service_token": "token",
        },
    )
    store.put_doc(
        "p1",
        "gitlab_ticket",
        "m1",
        {
            "v": 1,
            "ticket_id": "t1",
            "kind": "issue",
            "entity_number": 7,
            "binding_id": "b1",
            "url": "https://gitlab.example.com/group/project/-/issues/7",
        },
    )


def _seed_row(store: _OutboxStore, row_id: str, **overrides: Any) -> dict[str, Any]:
    row = {
        "v": 1,
        "id": row_id,
        "ticket_id": "t1",
        "binding_id": "b1",
        "kind": "issue",
        "entity_number": 7,
        "url": "https://gitlab.example.com/group/project/-/issues/7",
        "body": "hello",
        "original_body": "hello",
        "edited": False,
        "state": "pending_draft",
        "attempts": 0,
        "next_retry_at": None,
        "created_at": 1,
        "updated_at": 1,
    }
    row.update(overrides)
    store.put_doc("p1", channel_outbox.OUTBOX_KIND, row_id, row)
    return row


def test_enqueue_and_approve_register_project_durably(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Restart boot scan must find outbox work: registry is written with store."""
    store = _OutboxStore()
    _seed_destination(store)
    row = channel_outbox.enqueue(
        store,
        _outbox_project(),
        ticket_id="t1",
        body="hi",
        actor_role="lead",
        session_id="s1",
    )
    assert any(kind == "channel_registry" for kind, _ in store.docs)
    # Approve (send fails for missing token path is fine) re-registers.
    store.docs = {k: v for k, v in store.docs.items() if k[0] != "channel_registry"}
    store._inner.docs = store.docs
    monkeypatch.setattr(
        channel_outbox,
        "send_row",
        lambda *a, **k: {**row, "state": "approved", "last_error": None},
    )
    channel_outbox.approve(store, _outbox_project(), row["id"], actor="alice")
    assert any(kind == "channel_registry" for kind, _ in store.docs)


def test_approve_only_pending_or_retryable_failed_and_no_edit_after_approval() -> None:
    store = _OutboxStore()
    _seed_destination(store)
    project = _outbox_project()
    _seed_row(store, "r-approved", state="approved", next_retry_at=0)
    with pytest.raises(Exception, match="already approved"):
        channel_outbox.approve(store, project, "r-approved", actor="bob", edited_body="changed")
    assert store.get_doc("p1", channel_outbox.OUTBOX_KIND, "r-approved").payload["body"] == "hello"
    _seed_row(store, "r-exhausted", state="failed", attempts=channel_outbox.MAX_SEND_ATTEMPTS)
    with pytest.raises(Exception, match="exhausted"):
        channel_outbox.approve(store, project, "r-exhausted", actor="bob")
    _seed_row(store, "r-failed", state="failed", attempts=1)
    with pytest.raises(Exception, match="already approved"):
        channel_outbox.approve(store, project, "r-failed", actor="bob", edited_body="changed")


def test_drain_due_caps_counts_and_never_refetches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """20 rows/tick from scanned payloads, per-row errors isolated, sent counted."""
    store = _OutboxStore()
    for index in range(25):
        _seed_row(store, f"r{index:02d}", state="approved", next_retry_at=0, created_at=index)
    attempted: list[str] = []

    def fake_send(store_: Any, project: Any, row_id: str, **kwargs: Any) -> dict[str, Any]:
        attempted.append(row_id)
        if row_id == "r01":
            raise RuntimeError("boom")
        if row_id == "r02":
            return {"id": row_id, "state": "suppressed"}
        return {"id": row_id, "state": "sent"}

    monkeypatch.setattr(channel_outbox, "send_row", fake_send)
    store.outbox_gets = 0
    sent = channel_outbox.drain_due(store, _outbox_project())
    assert len(attempted) == 20  # cap per tick, oldest first
    assert attempted[0] == "r00"
    assert sent == 18  # one raised, one suppressed: neither counts as sent
    assert store.outbox_gets == 0  # scanned payloads, no N+1 refetch


def test_terminal_outcomes_are_audited(monkeypatch: pytest.MonkeyPatch) -> None:
    """Suppressed and stale-sending rows leave an audit record, not silence."""
    store = _OutboxStore()
    _seed_destination(store)
    project = _outbox_project()
    _seed_row(store, "r-suppressed", state="approved", next_retry_at=0)
    monkeypatch.setattr(channel_outbox.channels, "outbound_mode", lambda p: "off")
    row = channel_outbox.send_row(store, project, "r-suppressed")
    assert row["state"] == "suppressed"
    assert any(a["action"] == "outbound_suppressed" for a in store.audits)
    monkeypatch.setattr(channel_outbox.channels, "outbound_mode", lambda p: "draft")
    _seed_row(store, "r-stale", state="sending", sending_since=1)
    channel_outbox.drain_due(store, project)
    stale = store.get_doc("p1", channel_outbox.OUTBOX_KIND, "r-stale").payload
    assert stale["state"] == "outcome_unknown"
    assert any(a["action"] == "outbound_outcome_unknown" for a in store.audits)
