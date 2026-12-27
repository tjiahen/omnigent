"""GitLab link and webhook journeys guard claims, secrets and event mapping."""

from __future__ import annotations

import json
import socket
import uuid
from types import SimpleNamespace
from typing import Any

import httpx
import pytest

from omnigent.factory.beta import channels, gitlab_api, gitlab_forwarding, gitlab_link
from omnigent.factory.share_provider import SqlProjectShareProvider
from omnigent.server.auth import LEVEL_MANAGE
from omnigent.stores.project_store.sqlalchemy_store import SqlAlchemyProjectStore
from tests.server.test_factory_beta import ALICE, BOB
from tests.server.test_factory_beta import make as make

BOB_HEADERS = {"X-Forwarded-Email": BOB}


@pytest.fixture(autouse=True)
def _public_dns(monkeypatch: pytest.MonkeyPatch) -> None:
    """Example hosts resolve public; SSRF checks fail closed on real DNS."""
    monkeypatch.setattr(
        "socket.getaddrinfo",
        lambda host, *a, **k: [(2, 1, 6, "", ("93.184.216.34", 443))],
    )
    monkeypatch.setenv("OMNIGENT_FACTORY_BASE_URL", "http://test")


async def _save_intake(client: Any, project: str, yaml: str) -> None:
    response = await client.put(
        f"/v1/projects/{project}/factory/channels/intake",
        json={"yaml": yaml, "confirm_multi_live": True},
    )
    assert response.status_code == 200, response.text


LIVE_LEAD = (
    "version: 1\nautomations:\n  work-item-to-lead:\n"
    "    mode: live\n    batch: immediate\n    do: lead\n"
)

# Tests drain explicitly with an injected clock; no worker races, no sleeps.
gitlab_link.WORKER_AUTOSTART = False


def _resolve_test_host(host: str) -> list[str]:
    """Keep gitlab.example.com off the public DNS path used by link tests."""
    if host == "gitlab.example.com":
        return ["1.1.1.1"]
    try:
        infos = socket.getaddrinfo(host, None, type=socket.SOCK_STREAM)
    except OSError as error:
        raise ValueError(f"The GitLab host {host!r} could not be resolved") from error
    return [info[4][0] for info in infos]


@pytest.fixture(autouse=True)
def _stub_gitlab_dns(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(gitlab_api, "resolve_host", _resolve_test_host)


def _drain(app: Any, project: str) -> int:
    factory = app.state.factory
    entity = factory.project(project)
    return gitlab_forwarding.drain_project(
        factory,
        entity,
        lambda binding_id: gitlab_link._binding(factory.beta, project, binding_id),
        lead_deliver=lambda session_id, text, stable_id: True,
    )


LINK_BODY = {
    "instance_url": "https://gitlab.example.com",
    "gitlab_project_id": 42,
    "project_path": "group/project",
    "bot_username": "factory-bot",
}


def _links(project: str) -> str:
    return f"/v1/projects/{project}/gitlab/links"


async def _link(client: Any, project: str, **overrides: Any) -> Any:
    return await client.post(_links(project), json={**LINK_BODY, **overrides})


def _issue(iid: int = 7, *, confidential: bool = False, author: str = "dev") -> dict[str, Any]:
    return {
        "object_kind": "issue",
        "user": {"username": author},
        "project": {"id": 42},
        "labels": [{"title": "bug"}],
        "object_attributes": {
            "iid": iid,
            "action": "open",
            "title": "Broken thing",
            "description": "It broke",
            "url": f"https://gitlab.example.com/group/project/-/issues/{iid}",
            "confidential": confidential,
        },
    }


def _pipeline(iid: int = 9, *, status: str = "failed") -> dict[str, Any]:
    return {
        "object_kind": "pipeline",
        "user": {"username": "factory-bot"},
        "project": {"id": 42},
        "object_attributes": {"status": status, "sha": "a" * 40, "ref": "feature"},
        "merge_request": {
            "iid": iid,
            "title": "Fix",
            "url": f"https://gitlab.example.com/group/project/-/merge_requests/{iid}",
        },
        "builds": [{"name": "test", "status": "failed"}],
    }


def _signed(secret: str, payload: dict[str, Any]) -> tuple[bytes, dict[str, str]]:
    """Exact body bytes + Standard Webhooks headers for a whsec_ secret."""
    import base64
    import hashlib
    import hmac
    import time

    body = json.dumps(payload).encode()
    if not secret.startswith("whsec_"):
        return body, {"X-Gitlab-Token": secret, "Content-Type": "application/json"}
    message_id = uuid.uuid4().hex
    timestamp = str(int(time.time()))
    key = base64.b64decode(secret.removeprefix("whsec_"))
    signature = base64.b64encode(
        hmac.new(key, f"{message_id}.{timestamp}.".encode() + body, hashlib.sha256).digest()
    ).decode()
    return body, {
        "Content-Type": "application/json",
        "webhook-id": message_id,
        "webhook-timestamp": timestamp,
        "webhook-signature": f"v1,{signature}",
    }


async def _deliver(
    client: Any,
    project: str,
    binding: dict[str, Any],
    payload: dict[str, Any],
    *,
    secret: str | None = None,
    delivery: str | None = None,
) -> Any:
    body, headers = _signed(secret if secret is not None else binding["webhook_secret"], payload)
    headers["X-Gitlab-Event-UUID"] = delivery or uuid.uuid4().hex
    return await client.post(
        f"/v1/projects/{project}/gitlab/webhooks/{binding['id']}",
        content=body,
        headers=headers,
    )


@pytest.mark.asyncio
async def test_only_the_owner_changes_links_and_second_claim_conflicts(
    make: Any, db_uri: str
) -> None:
    _app, client, project, _ = await make("factory", opted_in=True, people=True)
    entity = SqlAlchemyProjectStore(db_uri).get(project, user_id=ALICE)
    assert entity is not None
    SqlProjectShareProvider(db_uri).grant(entity, BOB, LEVEL_MANAGE, actor=ALICE)

    refused = await client.post(_links(project), json=LINK_BODY, headers=BOB_HEADERS)
    assert refused.status_code == 404

    linked = await _link(client, project)
    assert linked.status_code == 200, linked.text
    binding = linked.json()
    assert binding["state"] == "starting" and binding["webhook_secret"]
    assert "policy" not in binding and "cel_filter" not in binding

    # Readers see sanitized metadata, never the secret.
    listed = (await client.get(_links(project), headers=BOB_HEADERS)).json()["data"]
    assert listed[0]["state"] == "starting"
    assert "webhook_secret" not in listed[0] and "policy" not in listed[0]

    # Linking again returns the same link; another project claiming it is 409.
    assert (await _link(client, project)).json()["id"] == binding["id"]
    other = (await client.post("/v1/projects", json={"name": "Other"})).json()["id"]
    from omnigent.factory.project_settings import SqlAlchemyFactorySettingsStore

    SqlAlchemyFactorySettingsStore(db_uri).update(
        other, actor_user_id=ALICE, changes={"enabled": True}
    )
    conflict = await _link(client, other)
    assert conflict.status_code == 409, conflict.text

    # Repair rotates the secret and returns to starting; unlink disables
    # the binding (kept, with history) and frees the claim.
    repaired = (await client.post(f"{_links(project)}/{binding['id']}/repair")).json()
    assert repaired["webhook_secret"] != binding["webhook_secret"]
    assert repaired["state"] == "starting"
    unlinked = (await client.delete(f"{_links(project)}/{binding['id']}")).json()
    assert unlinked["disabled"] is True and unlinked["deleted"] is False
    assert unlinked["claim_released"] is True
    # No bot token was configured, so no webhook could be removed.
    assert unlinked["webhook_removed"] is False
    assert unlinked["webhook_removal_reason"] == "no_bot_token"
    kept = (await client.get(_links(project))).json()["data"]
    assert kept[0]["id"] == binding["id"] and kept[0]["state"] == "disabled"
    assert (await _link(client, other)).status_code == 200


@pytest.mark.asyncio
async def test_webhook_pipes_to_lead_and_hard_rules_hold(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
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
    await _save_intake(client, project, LIVE_LEAD)
    bad = await _deliver(client, project, binding, _issue(), secret="wrong")
    assert bad.status_code == 403

    delivery = uuid.uuid4().hex
    first = await _deliver(client, project, binding, _issue(), delivery=delivery)
    assert first.status_code == 200, first.text
    assert first.json()["status"] == "accepted"  # ack-fast; work is queued
    duplicate = await _deliver(client, project, binding, _issue(), delivery=delivery)
    assert duplicate.json()["status"] == "duplicate"
    confidential = await _deliver(client, project, binding, _issue(8, confidential=True))
    assert confidential.json()["status"] == "accepted"

    bot_note = await _deliver(
        client,
        project,
        binding,
        {
            "object_kind": "note",
            "user": {"username": "factory-bot"},
            "project": {"id": 42},
            "object_attributes": {"note": "hi", "noteable_type": "Issue"},
        },
    )
    assert bot_note.json()["status"] == "accepted"
    _drain(app, project)

    # The verified delivery activated the link.
    listed = (await client.get(_links(project))).json()["data"]
    assert listed[0]["state"] == "active" and listed[0]["last_delivery_at"]

    assert len(forwards) == 1
    assert "external_ref: https://gitlab.example.com/group/project/-/issues/7" in forwards[0]
    tickets = app.state.factory.tickets.list_tickets(project, limit=10)
    items = tickets.items if hasattr(tickets, "items") else tickets
    assert len(items) == 0


@pytest.mark.asyncio
async def test_red_ci_on_tracked_bot_mr_and_untracked_ignored(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        gitlab_forwarding,
        "deliver_to_lead",
        lambda factory, project, text, stable_id, lead_deliver: ("lead-session", None),
    )
    app, client, project, _ = await make("factory", opted_in=True, people=True)
    binding = (await _link(client, project)).json()
    await _save_intake(
        client,
        project,
        "version: 1\nautomations:\n  factory-ci:\n"
        "    mode: live\n    batch: immediate\n    do: lead\n",
    )

    untracked = await _deliver(client, project, binding, _pipeline(99))
    assert untracked.json()["status"] == "accepted"
    _drain(app, project)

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
    # The bot opening its MR tracks it without forwarding, so the red
    # pipeline below matches; a second bot-open delivery adds nothing.
    created = await _deliver(client, project, binding, mr)
    assert created.json()["status"] == "accepted"
    _drain(app, project)
    again = await _deliver(client, project, binding, mr)
    assert again.json()["status"] == "accepted"
    _drain(app, project)

    # Bot notes stay ignored even on the tracked MR.
    bot_note = await _deliver(
        client,
        project,
        binding,
        {
            "object_kind": "note",
            "user": {"username": "factory-bot"},
            "project": {"id": 42},
            "object_attributes": {"note": "working on it", "noteable_type": "MergeRequest"},
        },
    )
    assert bot_note.json()["status"] == "accepted"
    _drain(app, project)

    red = await _deliver(client, project, binding, _pipeline(9))
    assert red.json()["status"] == "accepted"
    _drain(app, project)
    stream = (await client.get(f"/v1/projects/{project}/factory/channels/events")).json()
    routed = [row for row in stream["items"] if row["type"] == "pipeline_failed"]
    assert routed and routed[0]["decision"] == "routed"


@pytest.mark.asyncio
async def test_lead_not_ready_acks_queues_and_retries(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    available = {"lead": False}
    monkeypatch.setattr(
        gitlab_forwarding,
        "deliver_to_lead",
        lambda factory, project, text, stable_id, lead_deliver: (
            ("lead-session", None) if available["lead"] else (None, "lead_not_started")
        ),
    )
    clock = [1_800_000_000]
    monkeypatch.setattr(channels, "now_seconds", lambda: clock[0])
    app, client, project, _ = await make("factory", opted_in=True, people=True)
    binding = (await _link(client, project)).json()
    await _save_intake(client, project, LIVE_LEAD)

    live_ci = (
        "version: 1\nautomations:\n  factory-ci:\n    mode: live\n    batch: immediate\n"
        '    when: "mr.tracked && !mr.draft"\n    do: Keep factory MRs green.\n'
    )
    assert (
        await client.put(
            f"/v1/projects/{project}/factory/channels/intake",
            json={"yaml": live_ci, "confirm_multi_live": True},
        )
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
    _drain(app, project)
    monkeypatch.setattr(
        gitlab_forwarding,
        "deliver_to_lead",
        lambda factory, project, text, stable_id, lead_deliver: (
            (None, "lead_not_started") if not available["lead"] else ("lead-session", None)
        ),
    )
    delivery = uuid.uuid4().hex
    acked = await _deliver(client, project, binding, _pipeline(9), delivery=delivery)
    assert acked.status_code == 200 and acked.json()["status"] == "accepted"
    _drain(app, project)  # Lead down: pending -> retrying, webhook not held
    stream = (await client.get(f"/v1/projects/{project}/factory/channels/events")).json()
    row = next(item for item in stream["items"] if item["type"] == "pipeline_failed")
    assert row["decision"] == "retrying" and row["attempts"] == 1
    assert row["next_retry_at"] == clock[0] + 30

    available["lead"] = True
    clock[0] += 31
    _drain(app, project)
    stream = (await client.get(f"/v1/projects/{project}/factory/channels/events")).json()
    assert stream["items"][0]["decision"] == "routed"


async def test_default_observe_admits_nothing(make: Any) -> None:
    """No per-link policy: built-in observe records would-route only."""
    app, client, project, _ = await make("factory", opted_in=True, people=True)
    binding = (await _link(client, project)).json()
    issue = _issue()
    issue["labels"] = [{"title": "factory"}]
    assert (await _deliver(client, project, binding, issue)).json()["status"] == "accepted"
    _drain(app, project)
    tickets = app.state.factory.tickets.list_tickets(project, limit=10)
    assert len(tickets.items if hasattr(tickets, "items") else tickets) == 0
    stream = (await client.get(f"/v1/projects/{project}/factory/channels/events")).json()
    assert stream["items"][0]["decision"] == "would_batch"
    assert stream["items"][0]["reason"] == "batch_600s"


@pytest.mark.asyncio
async def test_factory_off_routes_absent(make: Any) -> None:
    _app, client, project, _ = await make("", opted_in=False, people=True)
    assert (await client.get(_links(project))).status_code == 404
    assert (await _link(client, project)).status_code == 404
    webhook = await client.post(
        f"/v1/projects/{project}/gitlab/webhooks/{uuid.uuid4().hex}", json=_issue()
    )
    assert webhook.status_code == 404


def _mock_gitlab(monkeypatch: pytest.MonkeyPatch, handler: Any) -> list[Any]:
    import httpx

    from omnigent.factory.beta import gitlab_api

    requests: list[Any] = []

    def recording(request: Any) -> Any:
        requests.append(request)
        return handler(request)

    monkeypatch.setattr(gitlab_api, "transport_factory", lambda: httpx.MockTransport(recording))
    return requests


async def _set_token(client: Any, project: str, binding: dict[str, Any]) -> Any:
    return await client.patch(
        f"{_links(project)}/{binding['id']}/service-account",
        json={"token": "glpat-test-token"},
    )


@pytest.mark.asyncio
async def test_service_account_token_encrypted_and_enrichment(
    make: Any, monkeypatch: pytest.MonkeyPatch, db_uri: str
) -> None:
    import httpx

    app, client, project, _ = await make("factory", opted_in=True, people=True)
    entity = SqlAlchemyProjectStore(db_uri).get(project, user_id=ALICE)
    assert entity is not None
    SqlProjectShareProvider(db_uri).grant(entity, BOB, LEVEL_MANAGE, actor=ALICE)
    binding = (await _link(client, project)).json()

    def handler(request: Any) -> Any:
        path = request.url.path
        if path == "/api/v4/user":
            token = request.headers.get("private-token", "")
            return httpx.Response(
                200, json={"username": "alice" if token == "maintainer-secret" else "factory-bot"}
            )
        if path == "/api/graphql":
            return httpx.Response(
                200,
                json={
                    "data": {
                        "project": {
                            "issue": None,
                            "mergeRequest": {
                                "labels": {"nodes": [{"title": "bug"}]},
                                "assignees": {"nodes": [{"username": "dev"}]},
                                "approvedBy": {"nodes": [{"username": "lead"}]},
                                "headPipeline": {
                                    "status": "failed",
                                    "jobs": {"nodes": [{"name": "unit", "status": "failed"}]},
                                },
                            },
                        }
                    }
                },
            )
        if path.endswith("/notes"):
            return httpx.Response(201, json={"id": 1})
        return httpx.Response(200, json={})

    requests = _mock_gitlab(monkeypatch, handler)
    set_token = await _set_token(client, project, binding)
    assert set_token.status_code == 200, set_token.text
    assert set_token.json()["service_account"]["configured"] is True
    assert "glpat-test-token" not in set_token.text

    # Readers never see the token or service account metadata.
    listed = (await client.get(_links(project), headers=BOB_HEADERS)).json()
    assert "service_account" not in listed["data"][0]
    assert "glpat-test-token" not in str(listed)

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
    created = await _deliver(client, project, binding, mr)
    assert created.json()["status"] == "accepted"
    _drain(app, project)
    tickets = app.state.factory.tickets.list_tickets(project, limit=10)
    items = tickets.items if hasattr(tickets, "items") else tickets
    assert "approved by: lead" in items[0].description
    assert "failed jobs: unit" in items[0].description

    # Default observe: red pipeline is a shadow record, no GitLab posts.
    red = await _deliver(client, project, binding, _pipeline(9), delivery="red-1")
    assert red.json()["status"] == "accepted"
    _drain(app, project)
    notes = [r for r in requests if r.url.path.endswith("/notes")]
    labels = [r for r in requests if r.method == "PUT"]
    assert notes == [] and labels == []
    stream = (await client.get(f"/v1/projects/{project}/factory/channels/events")).json()
    pipeline_rows = [row for row in stream["items"] if row["type"] == "pipeline_failed"]
    assert pipeline_rows and pipeline_rows[0]["decision"] == "would_batch"

    again = await _deliver(client, project, binding, _pipeline(9), delivery="red-2")
    assert again.json()["status"] == "accepted"
    _drain(app, project)
    assert [r for r in requests if r.url.path.endswith("/notes")] == []


@pytest.mark.asyncio
async def test_enrichment_failure_and_no_token_degrade(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    import httpx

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
    await _save_intake(client, project, LIVE_LEAD)

    # No token: Lead envelope from the webhook payload alone.
    await _deliver(client, project, binding, _issue())
    _drain(app, project)

    def handler(request: Any) -> Any:
        if request.url.path == "/api/v4/user":
            return httpx.Response(200, json={"username": "factory-bot"})
        return httpx.Response(500, json={})

    _mock_gitlab(monkeypatch, handler)
    assert (await _set_token(client, project, binding)).status_code == 200
    # GraphQL 500: Lead still gets the envelope from the payload alone.
    await _deliver(client, project, binding, _issue(21))
    _drain(app, project)
    assert len(forwards) == 2
    tickets = app.state.factory.tickets.list_tickets(project, limit=10)
    assert len(tickets.items if hasattr(tickets, "items") else tickets) == 0


@pytest.mark.asyncio
async def test_rejected_token_surfaces_needs_repair(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    import httpx

    app, client, project, _ = await make("factory", opted_in=True, people=True)
    binding = (await _link(client, project)).json()

    state = {"valid": True}

    def handler(request: Any) -> Any:
        if not state["valid"]:
            return httpx.Response(401, json={"message": "401 Unauthorized"})
        return httpx.Response(200, json={"username": "factory-bot"})

    _mock_gitlab(monkeypatch, handler)
    assert (await _set_token(client, project, binding)).status_code == 200
    live_ci = (
        "version: 1\nautomations:\n  factory-ci:\n    mode: live\n    batch: immediate\n"
        '    when: "mr.tracked && !mr.draft"\n    do: Keep factory MRs green.\n'
    )
    assert (
        await client.put(
            f"/v1/projects/{project}/factory/channels/intake",
            json={"yaml": live_ci, "confirm_multi_live": True},
        )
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
    _drain(app, project)
    state["valid"] = False
    # Tracking-only bot MR enrichment 401 marks the link needs-repair.
    await _deliver(
        client,
        project,
        binding,
        {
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
        },
    )
    _drain(app, project)
    listed = (await client.get(_links(project))).json()["data"]
    assert listed[0]["state"] == "needs_repair"
    assert listed[0]["service_account"]["token_state"] == "needs_repair"

    # Rotating to a valid token clears it; an invalid token is refused.
    state["valid"] = True
    rotated = await _set_token(client, project, binding)
    assert rotated.json()["service_account"]["token_state"] == "ok"
    state["valid"] = False
    assert (await _set_token(client, project, binding)).status_code == 400


@pytest.mark.asyncio
async def test_webhook_creation(make: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    import httpx

    _app, client, project, _ = await make("factory", opted_in=True, people=True)
    binding = (await _link(client, project)).json()

    def handler(request: Any) -> Any:
        if request.url.path == "/api/v4/user":
            return httpx.Response(200, json={"username": "factory-bot"})
        if request.url.path.endswith("/hooks") and request.method == "GET":
            return httpx.Response(200, json=[])
        if request.url.path.endswith("/hooks"):
            return httpx.Response(201, json={"id": 5})
        return httpx.Response(201, json={"id": 1})

    requests = _mock_gitlab(monkeypatch, handler)
    assert (await _set_token(client, project, binding)).status_code == 200

    created_hook = await client.post(f"{_links(project)}/{binding['id']}/webhook")
    assert created_hook.status_code == 200, created_hook.text
    assert created_hook.json()["created"] is True

    assert requests  # token validation and hook calls went through the mock


@pytest.mark.asyncio
async def test_mandate_outcome_cannot_overwrite_gitlab_binding(make: Any) -> None:
    app, client, project, _ = await make("factory", opted_in=True, people=True)
    binding = (await _link(client, project)).json()
    store = app.state.factory.beta
    store.put_doc(
        project,
        "mandate_outcome",
        binding["id"],
        {"v": 1, "outcome": "accepted", "text": "mandate text"},
    )
    listed = (await client.get(_links(project))).json()["data"]
    assert listed[0]["id"] == binding["id"]
    assert listed[0]["instance_url"] == "https://gitlab.example.com"
    rebound = store.get_doc(project, "gitlab_binding", binding["id"])
    assert rebound is not None and rebound.payload.get("secret_ref")
    outcome = store.get_doc(project, "mandate_outcome", binding["id"])
    assert outcome is not None and outcome.payload["text"] == "mandate text"


@pytest.mark.asyncio
async def test_missing_project_id_is_rejected(make: Any) -> None:
    _app, client, project, _ = await make("factory", opted_in=True, people=True)
    binding = (await _link(client, project)).json()
    payload = _issue()
    payload.pop("project")
    missing = await _deliver(client, project, binding, payload)
    assert missing.status_code == 403
    other = _issue(11)
    other["project"] = {"id": 99}
    wrong = await _deliver(client, project, binding, other)
    assert wrong.status_code == 403


@pytest.mark.asyncio
async def test_ssrf_hosts_are_rejected(make: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    _app, client, project, _ = await make("factory", opted_in=True, people=True)

    def resolve(host: str) -> list[str]:
        mapping = {
            "metadata.google.internal": ["169.254.169.254"],
            "gitlab.internal.example": ["10.0.0.8"],
            "link-local.example": ["169.254.1.1"],
            "gitlab.example.com": ["1.1.1.1"],
        }
        if host not in mapping:
            raise ValueError(f"The GitLab host {host!r} could not be resolved")
        return mapping[host]

    monkeypatch.setattr(gitlab_api, "resolve_host", resolve)
    metadata = await _link(client, project, instance_url="https://metadata.google.internal")
    assert metadata.status_code == 400
    private = await _link(client, project, instance_url="https://gitlab.internal.example")
    assert private.status_code == 400
    link_local = await _link(client, project, instance_url="https://link-local.example")
    assert link_local.status_code == 400
    allowed = await _link(client, project)
    assert allowed.status_code == 200


def test_ssrf_trailing_dot_and_mapped_metadata_are_rejected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def resolve(host: str) -> list[str]:
        if host == "metadata.google.internal":
            return ["169.254.169.254"]
        raise ValueError(f"The GitLab host {host!r} could not be resolved")

    monkeypatch.setattr(gitlab_api, "resolve_host", resolve)
    with pytest.raises(ValueError, match="metadata"):
        gitlab_api.assert_safe_instance_url("https://metadata.google.internal.")
    with pytest.raises(ValueError, match="metadata"):
        gitlab_api.assert_safe_instance_url(
            "https://[::ffff:169.254.169.254]", allow_private=True
        )


def test_oauth_exchange_allows_private_instance_when_opted_in(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import httpx

    monkeypatch.setattr(gitlab_api, "resolve_host", lambda host: ["10.0.0.8"])
    seen: list[str] = []

    def handler(request: Any) -> httpx.Response:
        seen.append(str(request.url))
        return httpx.Response(200, json={"access_token": "tok"})

    monkeypatch.setattr(gitlab_api, "transport_factory", lambda: httpx.MockTransport(handler))
    refused = gitlab_api.exchange_oauth_code(
        "https://gitlab.internal.example",
        client_id="id",
        client_secret="secret",
        code="code",
        redirect_uri="https://factory.example/callback",
        code_verifier="verifier",
    )
    assert refused.status == 0 and seen == []
    allowed = gitlab_api.exchange_oauth_code(
        "https://gitlab.internal.example",
        client_id="id",
        client_secret="secret",
        code="code",
        redirect_uri="https://factory.example/callback",
        code_verifier="verifier",
        allow_private=True,
    )
    assert allowed.ok and seen


def test_signed_webhook_standard_vector_and_failures(monkeypatch: pytest.MonkeyPatch) -> None:
    """Standard Webhooks documented vector; tamper/stale/no-fallback fail."""
    secret = "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw"
    body = b'{"test": 2432232314}'
    headers = {
        "webhook-id": "msg_p5jXN8AQM9LWM0D4loKWxJek",
        "webhook-timestamp": "1614265330",
        "webhook-signature": "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE=",
    }
    monkeypatch.setattr(gitlab_forwarding.time, "time", lambda: 1614265330)
    assert gitlab_forwarding.verify_delivery(secret, headers, body)
    # Space-separated list: any candidate may match.
    listed = {**headers, "webhook-signature": "v1,bogus " + headers["webhook-signature"]}
    assert gitlab_forwarding.verify_delivery(secret, listed, body)
    # Tampered body, stale timestamp, wrong id all fail.
    assert not gitlab_forwarding.verify_delivery(secret, headers, b'{"test": 1}')
    monkeypatch.setattr(gitlab_forwarding.time, "time", lambda: 1614265330 + 301)
    assert not gitlab_forwarding.verify_delivery(secret, headers, body)
    monkeypatch.setattr(gitlab_forwarding.time, "time", lambda: 1614265330)
    assert not gitlab_forwarding.verify_delivery(
        secret, {**headers, "webhook-id": "msg_other"}, body
    )
    # Signature present: never fall back to the plain token, even if correct.
    forged = {
        **headers,
        "webhook-signature": "v1,AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
        "x-gitlab-token": secret,
    }
    assert not gitlab_forwarding.verify_delivery(secret, forged, body)
    # A whsec_ secret never downgrades to plain-token comparison.
    assert not gitlab_forwarding.verify_delivery(secret, {"x-gitlab-token": secret}, body)
    # Legacy plain secret still works without a signature header.
    assert gitlab_forwarding.verify_delivery(
        "plain-secret", {"x-gitlab-token": "plain-secret"}, body
    )
    assert not gitlab_forwarding.verify_delivery("plain-secret", {"x-gitlab-token": "nope"}, body)
    # Empty secret fails closed, both paths.
    assert not gitlab_forwarding.verify_delivery("", {"x-gitlab-token": ""}, body)
    assert not gitlab_forwarding.verify_delivery("", headers, body)
    # New secrets are whsec_ + base64(32 bytes).
    import base64

    generated = gitlab_forwarding.new_signing_secret()
    assert generated.startswith("whsec_")
    assert len(base64.b64decode(generated.removeprefix("whsec_"))) == 32


@pytest.mark.asyncio
async def test_service_account_validation_and_webhook_signing(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Invalid token is refused unstored; valid stores bot; webhook signs."""
    import httpx

    _app, client, project, _ = await make("factory", opted_in=True, people=True)
    binding = (await _link(client, project, bot_username="wrong-name")).json()
    assert binding["webhook_secret"].startswith("whsec_")

    state = {"user_status": 401, "hook_status": 201}

    def handler(request: Any) -> Any:
        path = request.url.path
        if path == "/api/v4/user":
            if state["user_status"] != 200:
                return httpx.Response(state["user_status"], json={"message": "401"})
            assert request.headers.get("private-token") == "glpat-test-token"
            return httpx.Response(200, json={"username": "factory-bot"})
        if path.endswith("/hooks") and request.method == "GET":
            return httpx.Response(200, json=[])
        if path.endswith("/hooks") and request.method == "POST":
            return httpx.Response(state["hook_status"], json={"id": 5})
        return httpx.Response(200, json={})

    requests = _mock_gitlab(monkeypatch, handler)
    refused = await _set_token(client, project, binding)
    assert refused.status_code == 400, refused.text
    listed = (await client.get(_links(project))).json()["data"][0]
    assert listed["service_account"]["configured"] is False

    state["user_status"] = 200
    saved = await _set_token(client, project, binding)
    assert saved.status_code == 200, saved.text
    account = saved.json()["service_account"]
    assert account["configured"] is True
    assert account["bot_username"] == "factory-bot"  # from GitLab, not the form

    created = await client.post(f"{_links(project)}/{binding['id']}/webhook")
    assert created.status_code == 200, created.text
    hook_posts = [r for r in requests if r.url.path.endswith("/hooks") and r.method == "POST"]
    import json as _json

    payload = _json.loads(hook_posts[-1].content)
    assert payload["signing_token"] == binding["webhook_secret"]
    assert "token" not in payload

    # A 400 never downgrades a whsec_ secret to a plain token retry.
    state["hook_status"] = 400
    before = len([r for r in requests if r.url.path.endswith("/hooks") and r.method == "POST"])
    fallback = await client.post(f"{_links(project)}/{binding['id']}/webhook")
    assert fallback.status_code == 409
    hook_posts = [r for r in requests if r.url.path.endswith("/hooks") and r.method == "POST"]
    assert len(hook_posts) == before + 1
    last = _json.loads(hook_posts[-1].content)
    assert last["signing_token"] == binding["webhook_secret"] and "token" not in last


@pytest.mark.asyncio
async def test_remove_service_account_keeps_webhook_secret(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """DELETE service-account clears only the token; webhooks keep verifying."""
    import httpx

    app, client, project, _ = await make("factory", opted_in=True, people=True)
    binding = (await _link(client, project)).json()

    def handler(request: Any) -> Any:
        if request.url.path == "/api/v4/user":
            return httpx.Response(200, json={"username": "factory-bot"})
        return httpx.Response(200, json={})

    _mock_gitlab(monkeypatch, handler)
    saved = await _set_token(client, project, binding)
    assert saved.status_code == 200, saved.text
    # The list reads reference-only docs; the ref counts as configured.
    listed = (await client.get(_links(project))).json()["data"][0]
    assert listed["service_account"]["configured"] is True

    removed = await client.delete(f"{_links(project)}/{binding['id']}/service-account")
    assert removed.status_code == 200, removed.text
    assert removed.json()["service_account"]["configured"] is False
    assert removed.json()["service_account"]["token_state"] == "removed"

    store = app.state.factory.beta
    stored = gitlab_link._binding(store, project, binding["id"])
    assert stored["service_token"] is None
    assert stored["secret"] == binding["webhook_secret"]


@pytest.mark.asyncio
async def test_create_bot_token_flow_and_fallback(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Maintainer token creates bot + webhook, is never stored; 403 falls back."""
    import json as _json

    import httpx

    app, client, project, _ = await make("factory", opted_in=True, people=True)
    binding = (await _link(client, project)).json()
    state = {"access_status": 403, "bot_hook_status": 403}
    hook_payloads: list[dict[str, Any]] = []

    def handler(request: Any) -> Any:
        path = request.url.path
        token = request.headers.get("private-token")
        if path.endswith("/access_tokens"):
            assert token == "glpat-maintainer-secret"
            if state["access_status"] != 201:
                return httpx.Response(state["access_status"], json={"message": "403"})
            payload = _json.loads(request.content)
            assert payload["name"] == "factory-bot"
            assert payload["scopes"] == ["api"] and payload["access_level"] == 30
            assert payload["expires_at"]
            return httpx.Response(201, json={"id": 7, "token": "glpat-bot-token", "user_id": 99})
        if path == "/api/v4/user":
            assert token == "glpat-bot-token"
            return httpx.Response(200, json={"username": "factory-bot-99"})
        if path.endswith("/hooks") and request.method == "GET":
            return httpx.Response(200, json=[])
        if path.endswith("/hooks") and request.method == "POST":
            if token == "glpat-bot-token":
                return httpx.Response(state["bot_hook_status"], json={"message": "403"})
            assert token == "glpat-maintainer-secret"
            payload = _json.loads(request.content)
            hook_payloads.append(payload)
            assert payload["signing_token"] == binding["webhook_secret"]
            return httpx.Response(201, json={"id": 5})
        return httpx.Response(200, json={})

    _mock_gitlab(monkeypatch, handler)
    url = f"{_links(project)}/{binding['id']}/service-account/create-bot"
    refused = await client.post(url, json={"maintainer_token": "glpat-maintainer-secret"})
    assert refused.status_code == 400, refused.text
    assert "paste" in refused.text.lower()
    listed = (await client.get(_links(project))).json()["data"][0]
    assert listed["service_account"]["configured"] is False

    state["access_status"] = 201
    created = await client.post(url, json={"maintainer_token": "glpat-maintainer-secret"})
    assert created.status_code == 200, created.text
    body = created.json()
    # Bot is Developer: webhook fell back to the maintainer token.
    assert body["webhook_created_by"] == "maintainer"
    assert body["service_account"]["bot_username"] == "factory-bot-99"
    assert "glpat-maintainer-secret" not in created.text
    assert "glpat-bot-token" not in created.text
    # Webhook was created at this binding's receiver with all triggers.
    assert len(hook_payloads) == 1
    assert hook_payloads[0]["url"] == body["webhook_url"]
    assert hook_payloads[0]["url"].endswith(f"/gitlab/webhooks/{binding['id']}")
    assert hook_payloads[0]["issues_events"] and hook_payloads[0]["note_events"]
    # Stored doc: bot token is a credential-store reference only, and the
    # maintainer token is nowhere — not in the binding, list, or audit.
    store = app.state.factory.beta
    docs = store.list_docs(project, "gitlab_binding", limit=10).items
    assert docs and docs[0].payload["service_token"] is None
    assert docs[0].payload["service_token_ref"]["provider"] == "factory_gitlab"
    assert "glpat-bot-token" not in str(docs[0].payload)
    assert (
        gitlab_link._binding(store, project, binding["id"])["service_token"] == "glpat-bot-token"
    )
    assert "glpat-maintainer-secret" not in str(docs[0].payload)
    listed = await client.get(_links(project))
    audit = await client.get(f"/v1/projects/{project}/gitlab/audit")
    assert "glpat-maintainer-secret" not in listed.text + audit.text


@pytest.mark.asyncio
async def test_per_project_oauth_surface_removed_env_status_via_subgroups(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """No per-project OAuth app/callback/start; env app is subgroup-only."""
    monkeypatch.setenv("OMNIGENT_GITLAB_INSTANCE", "https://gitlab.example.com")
    monkeypatch.setenv("OMNIGENT_GITLAB_OAUTH_CLIENT_ID", "env-client-id")
    monkeypatch.setenv("OMNIGENT_GITLAB_OAUTH_CLIENT_SECRET", "env-client-secret")
    _app, client, project, _ = await make("factory", opted_in=True, people=True)
    binding = (await _link(client, project)).json()
    base = f"/v1/projects/{project}/gitlab"
    assert (await client.get(f"{base}/oauth-app")).status_code == 404
    assert (
        await client.put(
            f"{base}/oauth-app",
            json={
                "instance_url": "https://gitlab.example.com",
                "client_id": "project-client-id",
                "client_secret": "project-client-secret",
            },
        )
    ).status_code == 404
    assert (
        await client.request(
            "DELETE",
            f"{base}/oauth-app",
            params={"instance_url": "https://gitlab.example.com"},
        )
    ).status_code == 404
    assert (await client.post(f"{base}/links/{binding['id']}/oauth/start")).status_code == 404
    assert (
        await client.get(
            f"{base}/oauth/callback",
            params={"code": "code", "state": "state"},
            follow_redirects=False,
        )
    ).status_code == 404
    # Fixed callback rejects non-subgroup/identity state.
    fixed = await client.get(
        "/v1/gitlab/oauth/callback",
        params={"code": "code", "state": f"{project}.state"},
        follow_redirects=False,
    )
    assert fixed.status_code == 302 and "gitlab_oauth=error" in fixed.headers["location"]
    listed = (await client.get(f"{base}/subgroups")).json()
    assert listed["env"] == {
        "configured": True,
        "instance_url": "https://gitlab.example.com",
        "default_instance_url": "https://gitlab.example.com",
        "factory_base_url": "http://test",
        "factory_redirect_uri": "http://test/v1/gitlab/oauth/callback",
        "factory_base_url_error": None,
    }
    assert "env-client-secret" not in str(listed)
    assert "env-client-id" not in str(listed)


@pytest.mark.asyncio
async def test_channel_health_and_repair_webhook(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Health names broken checks; repair fixes webhook once, then no-ops."""
    import httpx

    _app, client, project, _ = await make("factory", opted_in=True, people=True)
    binding = (await _link(client, project)).json()
    hooks: list[dict[str, Any]] = []
    created: list[dict[str, Any]] = []
    protected: list[dict[str, Any]] = []

    def handler(request: Any) -> Any:
        path = request.url.path
        if path == "/api/v4/user":
            token = request.headers.get("private-token", "")
            return httpx.Response(
                200, json={"username": "alice" if token == "maintainer-secret" else "factory-bot"}
            )
        if path.endswith("/protected_branches"):
            return httpx.Response(200, json=protected)
        if path.endswith("/hooks") and request.method == "GET":
            return httpx.Response(200, json=hooks)
        if path.endswith("/hooks") and request.method == "POST":
            import json as _json

            payload = _json.loads(request.content)
            created.append(payload)
            hooks.append(
                {
                    "id": 9,
                    "url": payload["url"],
                    "issues_events": True,
                    "merge_requests_events": True,
                    "pipeline_events": True,
                    "note_events": True,
                }
            )
            return httpx.Response(201, json={"id": 9})
        return httpx.Response(200, json={})

    _mock_gitlab(monkeypatch, handler)
    assert (await _set_token(client, project, binding)).status_code == 200
    health_url = f"{_links(project)}/{binding['id']}/channel-health"

    broken = (await client.post(health_url)).json()
    checks = {item["name"]: item for item in broken["checks"]}
    assert broken["ok"] is False
    assert checks["bot_token"]["ok"] is True
    assert checks["webhook"]["ok"] is False
    # Merge gate unknown (no protected branches) is informational, not a failure.
    assert checks["merge_gate"]["ok"] is None
    assert "merge-gate prerequisite" in checks["merge_gate"]["detail"]
    assert "no merge transition" in checks["merge_gate"]["detail"]
    assert "glpat-test-token" not in str(broken)

    repaired = (await client.post(f"{health_url}/repair")).json()
    assert repaired["steps"][0]["action"] == "webhook_created"
    assert repaired["steps"][0]["ok"] is True
    assert len(created) == 1
    assert created[0]["signing_token"] == binding["webhook_secret"]
    after = {item["name"]: item for item in repaired["checks"]}
    assert after["webhook"]["ok"] is True
    assert after["webhook_signing"]["ok"] is True
    # Unknown merge gate alone does not fail health.
    assert after["merge_gate"]["ok"] is None
    assert repaired["ok"] is True

    protected.append({"name": "main"})
    checked = (await client.post(health_url)).json()
    gate = {item["name"]: item for item in checked["checks"]}["merge_gate"]
    assert gate["ok"] is True
    assert "main" in gate["detail"]

    again = (await client.post(f"{health_url}/repair")).json()
    assert again["steps"][0]["action"] == "none"
    assert len(created) == 1

    audit = (await client.get(f"/v1/projects/{project}/gitlab/audit")).json()["data"]
    assert any(event["action"] == "channel_repair" for event in audit)


@pytest.mark.asyncio
async def test_channel_repair_dead_bot_needs_consent(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Expired/missing bot: repair reports reconnect/paste, never fakes a fix."""
    import httpx

    monkeypatch.delenv("OMNIGENT_GITLAB_OAUTH_CLIENT_ID", raising=False)
    monkeypatch.delenv("OMNIGENT_GITLAB_OAUTH_CLIENT_SECRET", raising=False)
    _app, client, project, _ = await make("factory", opted_in=True, people=True)
    binding = (await _link(client, project)).json()

    def handler(request: Any) -> Any:
        return httpx.Response(401, json={"message": "401 Unauthorized"})

    _mock_gitlab(monkeypatch, handler)
    health_url = f"{_links(project)}/{binding['id']}/channel-health"
    health = (await client.post(health_url)).json()
    checks = {item["name"]: item for item in health["checks"]}
    assert checks["bot_token"]["ok"] is False
    assert "oauth_available" not in health

    repaired = (await client.post(f"{health_url}/repair", json={})).json()
    assert repaired["steps"][0]["ok"] is False
    assert repaired["steps"][0]["action"] == "paste_maintainer_token"


def test_normalize_coerces_malformed_border_types() -> None:
    """Wrong-typed GitLab fields become safe defaults, never crashes or leaks."""
    event = gitlab_forwarding.normalize_gitlab_event(
        {
            "object_kind": "pipeline",
            "user": "dev",
            "project": "group/project",
            "commit": "not-a-dict",
            "labels": [{"title": "bug"}, {"title": 7}, "plain", None],
            "object_attributes": {
                "id": "555",
                "status": "failed",
                "sha": 123,
                "ref": ["feature"],
                "confidential": "false",
                "draft": "yes",
            },
            "merge_request": {"iid": "9", "title": 42, "url": None},
            "builds": [
                {"name": "test", "status": "failed"},
                {"name": None, "status": "failed"},
                {"name": 7, "status": "failed"},
                "junk",
            ],
        }
    )
    assert event["type"] == "pipeline_failed"
    assert event["run_id"] == 555 and event["entity_number"] == 9
    assert event["failed_jobs"] == ["test"]
    assert event["labels"] == ["bug"]
    assert event["actor"] == event["branch"] == event["commit"] == ""
    assert event["title"] == event["url"] == "" and event["project_ref"] == ""
    # Only a real JSON true is confidential/draft; strings don't coerce.
    assert event["confidential"] is False and event["draft"] is False
    # Non-dict containers and bool ids are refused, not crashed on.
    junk = gitlab_forwarding.normalize_gitlab_event(
        {"object_kind": 7, "object_attributes": [1], "user": [1], "labels": "bug"}
    )
    assert junk["type"] == "unmapped_event" and junk["entity_number"] is None
    bool_id = gitlab_forwarding.normalize_gitlab_event(
        {"object_kind": "issue", "object_attributes": {"iid": True, "action": "open"}}
    )
    assert bool_id["entity_number"] is None


def test_confidential_pipeline_parent_fields_are_not_readded() -> None:
    """A confidential pipeline/MR parent must not re-add title or url."""
    payload = _pipeline()
    payload["object_attributes"]["confidential"] = True
    event = gitlab_forwarding.normalize_gitlab_event(payload)
    assert event["confidential"] is True
    assert event["title"] == event["body"] == event["url"] == ""
    assert event["labels"] == []
    payload = _pipeline()
    payload["merge_request"]["confidential"] = True
    event = gitlab_forwarding.normalize_gitlab_event(payload)
    assert event["confidential"] is True
    assert event["title"] == event["url"] == ""


@pytest.mark.asyncio
async def test_webhook_body_cap_stops_the_stream_before_buffering() -> None:
    """Oversize deliveries are refused mid-stream, not after a full buffer."""
    consumed: list[int] = []

    class _Request:
        headers: dict[str, str] = {}

        async def body(self) -> bytes:
            raise AssertionError("body() buffers the whole delivery")

        async def stream(self):  # type: ignore[no-untyped-def]
            for index in range(10):
                consumed.append(index)
                yield b"x" * 400_000

    with pytest.raises(Exception, match="too large"):
        await gitlab_link._read_webhook_body(_Request())  # type: ignore[arg-type]
    assert consumed == [0, 1, 2]  # stopped as soon as the cap was crossed

    class _Small:
        headers = {"content-length": "5"}

        async def stream(self):  # type: ignore[no-untyped-def]
            yield b"{}   "

    assert await gitlab_link._read_webhook_body(_Small()) == b"{}   "  # type: ignore[arg-type]


def test_oauth_state_consume_requires_the_delete_to_win() -> None:
    """Single-use is the delete result: a racing callback that loses gets None."""
    from types import SimpleNamespace

    class _Store:
        def __init__(self, delete_wins: bool) -> None:
            self.delete_wins = delete_wins

        def get_doc(self, project_id: str, kind: str, key: str) -> Any:
            return SimpleNamespace(payload={"v": 1, "user_id": "alice"})

        def delete_doc(self, project_id: str, kind: str, key: str) -> bool:
            return self.delete_wins

    assert gitlab_link._consume_workspace_oauth_state(_Store(True), "k") == {
        "v": 1,
        "user_id": "alice",
    }
    assert gitlab_link._consume_workspace_oauth_state(_Store(False), "k") is None


def test_gitlab_list_calls_ask_for_a_full_page(monkeypatch: pytest.MonkeyPatch) -> None:
    """Webhook/protected-branch lists must not silently stop at 20."""
    from omnigent.factory.beta import gitlab_api

    urls: list[str] = []

    def fake_call(method: str, url: str, token: str, **kwargs: Any) -> Any:
        urls.append(url)
        return gitlab_api.ApiResult(200, [])

    monkeypatch.setattr(gitlab_api, "_call", fake_call)
    binding = {
        "instance_url": "https://gitlab.example.com",
        "gitlab_project_id": 42,
        "service_token": "token",
    }
    gitlab_api.list_webhooks(binding)
    gitlab_api.list_protected_branches(binding)
    assert len(urls) == 2 and all("per_page=100" in url for url in urls), urls


@pytest.mark.asyncio
async def test_channels_worker_flag_off_starts_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """-factory_channel_intake is the standard worker kill switch."""
    from types import SimpleNamespace

    from omnigent.server.feature_flags import Feature, resolve_feature_flags

    scanned: list[bool] = []
    monkeypatch.setattr(gitlab_link, "WORKER_AUTOSTART", True)
    monkeypatch.setattr(gitlab_link, "_worker_task", None)
    monkeypatch.setattr(channels, "boot_scan", lambda store: scanned.append(True) or [])
    factory = SimpleNamespace(beta=object(), may_be_enabled=lambda: True, beta_ready=lambda: True)
    off = SimpleNamespace(
        state=SimpleNamespace(
            feature_flags=resolve_feature_flags(
                {"OMNIGENT_FEATURES": "factory,-factory_channel_intake"}
            )
        )
    )
    assert gitlab_link.ensure_worker(off, factory) is None  # type: ignore[arg-type]
    assert scanned == [] and gitlab_link._worker_task is None
    assert gitlab_link._channel_intake_enabled(off, None) is False
    on = SimpleNamespace(
        state=SimpleNamespace(
            feature_flags=resolve_feature_flags({"OMNIGENT_FEATURES": "factory"})
        )
    )
    assert on.state.feature_flags.enabled(Feature.FACTORY_CHANNEL_INTAKE) is True
    assert gitlab_link._channel_intake_enabled(on, None) is True


def test_onboarding_statechart_refuses_impossible_transitions() -> None:
    from omnigent.factory.beta import channel_state

    assert (
        channel_state.subgroup_transition("disconnected", channel_state.SubgroupState.CONNECTING)
        is channel_state.SubgroupState.CONNECTING
    )
    with pytest.raises(ValueError, match="disconnected -> connected"):
        channel_state.subgroup_transition("disconnected", channel_state.SubgroupState.CONNECTED)
    with pytest.raises(ValueError, match="unselected -> selected_live"):
        channel_state.repo_transition("unselected", channel_state.RepoState.SELECTED_LIVE)
    assert (
        channel_state.repo_transition("disabled", channel_state.RepoState.SELECTED_OBSERVE)
        is channel_state.RepoState.SELECTED_OBSERVE
    )


@pytest.mark.asyncio
async def test_subgroup_onboarding_access_floor_select_and_one_ingress(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    from types import SimpleNamespace

    import httpx

    app, client, project, _ = await make("factory", opted_in=True, people=True)
    # Non-admin cannot use admin subgroup setup; breadcrumb is available.
    refused = await client.get("/v1/gitlab/subgroups")
    assert refused.status_code == 403, refused.text
    listed = await client.get(f"/v1/projects/{project}/gitlab/subgroups")
    assert listed.status_code == 200 and "Settings" in listed.json()["admin_breadcrumb"]
    app.state.permission_store = SimpleNamespace(is_admin=lambda user: user == ALICE)

    deleted_hooks: list[str] = []
    group_hook_payloads: list[dict[str, Any]] = []
    project_queries: list[str] = []
    a_binding_id = ""

    def handler(request: Any) -> Any:
        path = request.url.path
        if path == "/api/v4/user":
            token = request.headers.get("private-token", "")
            return httpx.Response(
                200, json={"username": "alice" if token == "maintainer-secret" else "factory-bot"}
            )
        if path in ("/api/v4/groups/innersource", "/api/v4/groups/other-root"):
            group_id = 7 if path.endswith("innersource") else 8
            return httpx.Response(
                200,
                json={
                    "id": group_id,
                    "full_path": "innersource" if group_id == 7 else "other-root",
                },
            )
        if path in ("/api/v4/groups/7/hooks", "/api/v4/groups/8/hooks"):
            if request.headers.get("private-token") == "read-only-token":
                return httpx.Response(403, json={"message": "403 Forbidden"})
            if request.method == "GET":
                return httpx.Response(200, json=[])
            group_hook_payloads.append(json.loads(request.content))
            return httpx.Response(201, json={"id": 99})
        if path == "/api/v4/projects":
            project_queries.append(str(request.url))
            return httpx.Response(
                200,
                json=[
                    {
                        "id": 42,
                        "path_with_namespace": "innersource/project",
                        "permissions": {"project_access": {"access_level": 40}},
                    },
                    {
                        "id": 43,
                        "path_with_namespace": "innersource/other",
                        "permissions": {"group_access": {"access_level": 50}},
                    },
                    {
                        "id": 44,
                        "path_with_namespace": "innersource/dev-only",
                        "permissions": {"project_access": {"access_level": 30}},
                    },
                    {"id": 46, "path_with_namespace": "innersource/no-permissions"},
                    {
                        "id": 45,
                        "path_with_namespace": "elsewhere/project",
                        "permissions": {"project_access": {"access_level": 50}},
                    },
                ],
            )
        if path == "/api/v4/projects/43/hooks" and request.method == "GET":
            return httpx.Response(
                200,
                json=[
                    {
                        "id": 5,
                        "url": f"http://test/v1/projects/{project}/gitlab/webhooks/{a_binding_id}",
                    }
                ],
            )
        if path == "/api/v4/projects/43/hooks/5" and request.method == "DELETE":
            deleted_hooks.append(path)
            return httpx.Response(204)
        return httpx.Response(200, json={})

    _mock_gitlab(monkeypatch, handler)
    for group_path, min_access in (
        ("innersource", 30),
        ("other-root", None),
    ):
        body = {
            "instance_url": "https://gitlab.example.com",
            "group_path": group_path,
            "token": "group-secret-token",
            "webhook_secret": "whsec_" + "A" * 43 + "=",
        }
        if min_access is not None:
            body["min_access_level"] = min_access
        connected = await client.post("/v1/gitlab/subgroups", json=body)
        assert connected.status_code == 200, connected.text
        assert connected.json()["state"] == "connected"
        assert connected.json()["group_id"] == (7 if group_path == "innersource" else 8)
        assert connected.json()["bot_scope"] == "subgroup"
        assert connected.json()["min_access_level"] == (min_access or 40)
        assert "group-secret-token" not in connected.text
        assert body["webhook_secret"] not in connected.text
    assert group_hook_payloads[0]["signing_token"] == "whsec_" + "A" * 43 + "="
    oauth_start = await client.post(
        "/v1/gitlab/subgroups/oauth/start",
        json={
            "instance_url": "https://gitlab.example.com",
            "group_path": "innersource",
        },
    )
    assert oauth_start.status_code == 400 and "paste" in oauth_start.text.lower()
    invalid_floor = await client.post(
        "/v1/gitlab/subgroups",
        json={
            "instance_url": "https://gitlab.example.com",
            "group_path": "bad-floor",
            "token": "group-secret-token",
            "min_access_level": 35,
        },
    )
    assert invalid_floor.status_code == 422
    subgroups = (await client.get(f"/v1/projects/{project}/gitlab/subgroups")).json()["data"]
    assert len(subgroups) == 2
    subgroup = next(item for item in subgroups if item["group_path"] == "innersource")

    repos = await client.post(
        f"/v1/projects/{project}/gitlab/subgroups/{subgroup['id']}/repos/list",
        json={"maintainer_token": "maintainer-secret"},
    )
    assert repos.status_code == 200, repos.text
    assert [repo["gitlab_project_id"] for repo in repos.json()["data"]] == [42, 43, 44]
    assert "min_access_level=30" in project_queries[-1]
    assert "maintainer-secret" not in repos.text

    selected = await client.post(
        f"/v1/projects/{project}/gitlab/subgroups/{subgroup['id']}/repos",
        json={"maintainer_token": "maintainer-secret", "gitlab_project_ids": [42]},
    )
    assert selected.status_code == 200, selected.text
    assert selected.json()["data"][0]["ingress"] == "subgroup"
    assert selected.json()["data"][0]["repo_state"] == "selected_observe"
    assert selected.json()["data"][0]["bot_scope"] == "subgroup"
    assert selected.json()["data"][0]["service_account"]["scope"] == "subgroup"
    assert selected.json()["data"][0]["service_account"]["configured"] is True
    stored_binding = app.state.factory.beta.get_doc(
        project, gitlab_link.BINDING_KIND, selected.json()["data"][0]["id"]
    )
    assert stored_binding is not None
    assert stored_binding.payload["service_token"] is None  # one bot, on subgroup only
    duplicate = await client.post(
        f"/v1/projects/{project}/gitlab/subgroups/{subgroup['id']}/repos",
        json={"maintainer_token": "maintainer-secret", "gitlab_project_ids": [42, 42]},
    )
    assert duplicate.status_code == 200 and len(duplicate.json()["data"]) == 1
    short_secret = await client.post(
        "/v1/gitlab/subgroups",
        json={
            "instance_url": "https://gitlab.example.com",
            "group_path": "innersource",
            "token": "group-secret-token",
            "webhook_secret": "short",
        },
    )
    assert short_secret.status_code == 400
    bad_reconnect = await client.post(
        "/v1/gitlab/subgroups",
        json={
            "instance_url": "https://gitlab.example.com",
            "group_path": "innersource",
            "token": "read-only-token",
        },
    )
    assert bad_reconnect.status_code == 409
    still = (await client.get("/v1/gitlab/subgroups")).json()["data"]
    assert next(item for item in still if item["id"] == subgroup["id"])["state"] == "connected"

    # Existing per-repo channel switches only after its webhook is disabled.
    a_binding = (
        await _link(
            client,
            project,
            gitlab_project_id=43,
            project_path="innersource/other",
        )
    ).json()
    a_binding_id = a_binding["id"]
    assert (await _set_token(client, project, a_binding)).status_code == 200
    switched = await client.post(
        f"/v1/projects/{project}/gitlab/subgroups/{subgroup['id']}/repos",
        json={"maintainer_token": "maintainer-secret", "gitlab_project_ids": [43]},
    )
    assert switched.status_code == 200, switched.text
    assert switched.json()["data"][0]["ingress"] == "subgroup"
    assert deleted_hooks == ["/api/v4/projects/43/hooks/5"]

    raised = await client.patch(
        f"/v1/gitlab/subgroups/{subgroup['id']}", json={"min_access_level": 50}
    )
    assert raised.status_code == 200 and raised.json()["min_access_label"] == "Owner"
    owner_repos = await client.post(
        f"/v1/projects/{project}/gitlab/subgroups/{subgroup['id']}/repos/list",
        json={"maintainer_token": "maintainer-secret"},
    )
    assert [repo["gitlab_project_id"] for repo in owner_repos.json()["data"]] == [43]
    assert "min_access_level=50" in project_queries[-1]

    store = app.state.factory.beta
    subgroup_payload = gitlab_link._subgroup(store, subgroup["id"])
    body, headers = _signed(subgroup_payload["secret"], _issue())
    delivery = await client.post(
        f"/v1/gitlab/subgroups/{subgroup['id']}/webhooks",
        content=body,
        headers=headers,
    )
    assert delivery.status_code == 200 and delivery.json()["status"] == "ignored_access_floor"
    await client.patch(f"/v1/gitlab/subgroups/{subgroup['id']}", json={"min_access_level": 30})
    body, headers = _signed(subgroup_payload["secret"], _issue())
    delivery = await client.post(
        f"/v1/gitlab/subgroups/{subgroup['id']}/webhooks",
        content=body,
        headers=headers,
    )
    assert delivery.status_code == 200 and delivery.json()["status"] == "accepted"
    unselected = _issue()
    unselected["project"] = {"id": 999}
    body, headers = _signed(subgroup_payload["secret"], unselected)
    ignored = await client.post(
        f"/v1/gitlab/subgroups/{subgroup['id']}/webhooks",
        content=body,
        headers=headers,
    )
    assert ignored.json()["status"] == "ignored_unselected"

    edited = await client.patch(
        f"/v1/gitlab/subgroups/{subgroup['id']}",
        json={
            "instance_url": "https://gitlab.example.com",
            "group_path": "innersource",
            "min_access_level": 40,
            "token": "rotated-group-token",
            "webhook_secret": "whsec_" + "B" * 43 + "=",
            "expires_at": 4102444800,
            "allow_private_instance": False,
        },
    )
    assert edited.status_code == 200, edited.text
    assert edited.json()["id"] == subgroup["id"] and edited.json()["state"] == "connected"
    assert edited.json()["min_access_label"] == "Maintainer"
    assert "rotated-group-token" not in edited.text
    assert "whsec_" + "B" * 43 + "=" not in edited.text
    assert group_hook_payloads[-1]["signing_token"] == "whsec_" + "B" * 43 + "="
    subgroup_payload = gitlab_link._subgroup(store, subgroup["id"])
    assert subgroup_payload["service_token"] == "rotated-group-token"
    assert subgroup_payload["service_token_expires_at"] == 4102444800

    # Expired subgroup token is needs-repair and picker refuses selection.
    gitlab_link._save_subgroup(
        store,
        subgroup["id"],
        {**subgroup_payload, "service_token_expires_at": 1},
    )
    repaired = (await client.get(f"/v1/projects/{project}/gitlab/subgroups")).json()["data"]
    assert next(item for item in repaired if item["id"] == subgroup["id"])["state"] == (
        "needs_repair"
    )
    refused_select = await client.post(
        f"/v1/projects/{project}/gitlab/subgroups/{subgroup['id']}/repos/list",
        json={"maintainer_token": "maintainer-secret"},
    )
    assert refused_select.status_code == 400


@pytest.mark.asyncio
async def test_subgroup_oauth_group_app_and_identity_proof(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Owner OAuth auto-creates bot+webhook; read proof lists/selects repos."""
    from types import SimpleNamespace
    from urllib.parse import parse_qs, urlparse

    import httpx

    app, client, project, _ = await make("factory", opted_in=True, people=True)
    app.state.permission_store = SimpleNamespace(is_admin=lambda user: user == ALICE)
    seen: list[tuple[str, str, str | None]] = []
    fail_hooks = {"on": False}

    def handler(request: Any) -> Any:
        path = request.url.path
        auth = request.headers.get("authorization")
        token = request.headers.get("private-token")
        seen.append((request.method, path, auth))
        if path == "/oauth/token":
            form = parse_qs(request.content.decode())
            assert form["client_id"] == ["group-client"]
            assert form["client_secret"] == ["group-secret"]
            return httpx.Response(
                200,
                json={
                    "access_token": "oauth-proof-secret",
                    "refresh_token": "must-not-store-refresh",
                    "expires_in": 7200,
                },
            )
        if path == "/api/v4/groups/innersource":
            assert token == "group-bot-secret" or auth == "Bearer oauth-proof-secret"
            return httpx.Response(200, json={"id": 7, "full_path": "innersource"})
        if path == "/api/v4/groups/7/access_tokens":
            assert auth == "Bearer oauth-proof-secret"
            payload = json.loads(request.content)
            assert payload["scopes"] == ["api"] and payload["access_level"] == 30
            return httpx.Response(201, json={"id": 9, "token": "group-bot-secret"})
        if path == "/api/v4/user":
            if auth == "Bearer oauth-proof-secret":
                return httpx.Response(200, json={"username": "alice"})
            assert token == "group-bot-secret"
            return httpx.Response(200, json={"username": "factory-bot"})
        if path == "/api/v4/groups/7/hooks":
            if fail_hooks["on"]:
                return httpx.Response(403, json={"message": "403 Forbidden"})
            assert token == "group-bot-secret" or auth == "Bearer oauth-proof-secret"
            if request.method == "GET":
                return httpx.Response(200, json=[])
            payload = json.loads(request.content)
            assert payload["signing_token"].startswith("whsec_")
            return httpx.Response(201, json={"id": 99})
        if path == "/api/v4/projects":
            assert auth == "Bearer oauth-proof-secret"
            return httpx.Response(
                200,
                json=[
                    {
                        "id": 42,
                        "path_with_namespace": "innersource/project",
                        "permissions": {"project_access": {"access_level": 40}},
                    }
                ],
            )
        return httpx.Response(200, json={})

    _mock_gitlab(monkeypatch, handler)
    start = await client.post(
        "/v1/gitlab/subgroups/oauth/start",
        json={
            "instance_url": "https://gitlab.example.com",
            "group_path": "innersource",
            "oauth_client_id": "group-client",
            "oauth_client_secret": "group-secret",
        },
    )
    assert start.status_code == 200, start.text
    assert start.json()["app_source"] == "group" and start.json()["scope"] == "api"
    query = parse_qs(urlparse(start.json()["authorize_url"]).query)
    assert query["scope"] == ["api"]
    done = await client.get(
        "/v1/gitlab/oauth/callback",
        params={"code": "owner-code", "state": query["state"][0]},
        follow_redirects=False,
    )
    assert done.status_code == 302 and "gitlab_oauth=ok" in done.headers["location"]
    assert "oauth-proof-secret" not in done.headers["location"]
    subgroups = (await client.get(f"/v1/projects/{project}/gitlab/subgroups")).json()["data"]
    subgroup = subgroups[0]
    assert subgroup["state"] == "connected" and subgroup["oauth_app_source"] == "group"
    assert subgroup["group_id"] == 7  # derived from subgroup path, not entered
    assert subgroup["identity_linked"] is False

    identity = await client.post(
        f"/v1/projects/{project}/gitlab/subgroups/{subgroup['id']}/identity/oauth/start",
        json={},
    )
    assert identity.status_code == 200, identity.text
    assert identity.json()["scope"] == "read_api read_user"
    query = parse_qs(urlparse(identity.json()["authorize_url"]).query)
    assert query["scope"] == ["read_api read_user"]
    done = await client.get(
        "/v1/gitlab/oauth/callback",
        params={"code": "user-code", "state": query["state"][0]},
        follow_redirects=False,
    )
    assert "gitlab_oauth=ok" in done.headers["location"]
    assert f"/projects/Board?projectId={project}&tab=channels" in done.headers["location"]
    subgroups = (await client.get(f"/v1/projects/{project}/gitlab/subgroups")).json()["data"]
    assert subgroups[0]["identity_linked"] is True
    assert subgroups[0]["identity_username"] == "alice"

    repos = await client.post(
        f"/v1/projects/{project}/gitlab/subgroups/{subgroup['id']}/repos/list", json={}
    )
    assert repos.status_code == 200, repos.text
    assert [r["gitlab_project_id"] for r in repos.json()["data"]] == [42]
    selected = await client.post(
        f"/v1/projects/{project}/gitlab/subgroups/{subgroup['id']}/repos",
        json={"gitlab_project_ids": [42]},
    )
    assert selected.status_code == 200, selected.text
    store = app.state.factory.beta
    proof_docs = store.list_docs(
        gitlab_link.WORKSPACE_SCOPE, gitlab_link.SUBGROUP_PROOF_KIND, limit=10
    ).items
    assert len(proof_docs) == 1
    assert proof_docs[0].payload["scope"] == "read_api read_user"
    assert "must-not-store-refresh" not in str(proof_docs[0].payload)
    assert (
        store.list_docs(
            gitlab_link.WORKSPACE_SCOPE, gitlab_link.WORKSPACE_OAUTH_STATE_KIND, limit=10
        ).items
        == []
    )

    # QA: consent cancel returns to Admin Channels with a reason.
    start = await client.post(
        "/v1/gitlab/subgroups/oauth/start",
        json={
            "instance_url": "https://gitlab.example.com",
            "group_path": "innersource",
            "oauth_client_id": "group-client",
            "oauth_client_secret": "group-secret",
        },
    )
    query = parse_qs(urlparse(start.json()["authorize_url"]).query)
    cancelled = await client.get(
        "/v1/gitlab/oauth/callback",
        params={"error": "access_denied", "state": query["state"][0]},
        follow_redirects=False,
    )
    assert cancelled.status_code == 302
    assert "/settings/admin-channels" in cancelled.headers["location"]
    assert "denied" in cancelled.headers["location"]

    # QA: duplicate reconnect reuses the bot, mints no orphan token.
    start = await client.post(
        "/v1/gitlab/subgroups/oauth/start",
        json={
            "instance_url": "https://gitlab.example.com",
            "group_path": "innersource",
            "oauth_client_id": "group-client",
            "oauth_client_secret": "group-secret",
        },
    )
    query = parse_qs(urlparse(start.json()["authorize_url"]).query)
    done = await client.get(
        "/v1/gitlab/oauth/callback",
        params={"code": "owner-code", "state": query["state"][0]},
        follow_redirects=False,
    )
    assert "gitlab_oauth=ok" in done.headers["location"]
    assert "/settings/admin-channels" in done.headers["location"]
    assert [item for item in seen if item[1] == "/api/v4/groups/7/access_tokens"].__len__() == 1

    # QA: webhook partial failure on a connected subgroup redirects with
    # the reason and leaves it connected, never a bare 500.
    fail_hooks["on"] = True
    start = await client.post(
        "/v1/gitlab/subgroups/oauth/start",
        json={
            "instance_url": "https://gitlab.example.com",
            "group_path": "innersource",
            "oauth_client_id": "group-client",
            "oauth_client_secret": "group-secret",
        },
    )
    query = parse_qs(urlparse(start.json()["authorize_url"]).query)
    done = await client.get(
        "/v1/gitlab/oauth/callback",
        params={"code": "owner-code", "state": query["state"][0]},
        follow_redirects=False,
    )
    fail_hooks["on"] = False
    assert done.status_code == 302 and "gitlab_oauth=error" in done.headers["location"]
    subgroups = (await client.get("/v1/gitlab/subgroups")).json()["data"]
    assert subgroups[0]["state"] == "connected"

    # QA: paste reconnect keeps the group OAuth app for identity connect.
    pasted = await client.post(
        "/v1/gitlab/subgroups",
        json={
            "instance_url": "https://gitlab.example.com",
            "group_path": "innersource",
            "token": "group-bot-secret",
        },
    )
    assert pasted.status_code == 200, pasted.text
    assert pasted.json()["oauth_app_source"] == "group"


@pytest.mark.asyncio
async def test_unlink_removes_webhook_disables_keeps_history_releases_claim(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """DELETE removes the matching per-repo hook with the bot token,
    disables (not deletes) the binding, releases the claim, ignores
    later deliveries, and is idempotent. Relink reactivates in place."""
    import httpx

    from omnigent.factory.beta.store import WORKSPACE_SCOPE

    app, client, project, _ = await make("factory", opted_in=True, people=True)
    binding = (await _link(client, project)).json()
    receiver = f"http://test/v1/projects/{project}/gitlab/webhooks/{binding['id']}"
    deleted: list[tuple[str, str | None]] = []

    def handler(request: Any) -> Any:
        path = request.url.path
        token = request.headers.get("private-token")
        if path == "/api/v4/user":
            return httpx.Response(200, json={"username": "factory-bot"})
        if path.endswith("/hooks") and request.method == "GET":
            assert token == "glpat-test-token"  # bot token lists hooks
            return httpx.Response(
                200,
                json=[
                    {"id": 5, "url": receiver},
                    {"id": 6, "url": "https://example.com/other-receiver"},
                ],
            )
        if "/hooks/" in path and request.method == "DELETE":
            deleted.append((path, token))
            return httpx.Response(204)
        return httpx.Response(200, json={})

    _mock_gitlab(monkeypatch, handler)
    assert (await _set_token(client, project, binding)).status_code == 200
    delivered = await _deliver(client, project, binding, _issue())
    assert delivered.json()["status"] == "accepted"

    unlinked = await client.delete(f"{_links(project)}/{binding['id']}")
    assert unlinked.status_code == 200, unlinked.text
    body = unlinked.json()
    assert body["disabled"] is True and body["deleted"] is False
    assert body["state"] == "disabled" and body["token_state"] == "removed"
    assert body["webhook_removed"] is True
    assert body["webhook_removal_reason"] == "removed"
    assert body["claim_released"] is True
    # Only the matching hook, deleted with the bot token.
    assert deleted == [("/api/v4/projects/42/hooks/5", "glpat-test-token")]

    store = app.state.factory.beta
    doc = store.get_doc(project, gitlab_link.BINDING_KIND, binding["id"])
    assert doc is not None  # binding kept
    assert doc.payload["state"] == "disabled"
    assert doc.payload["repo_state"] == "disabled"
    assert doc.payload["token_state"] == "removed"
    assert doc.payload["service_token"] is None
    claim_key = gitlab_forwarding.claim_key("https://gitlab.example.com", 42)
    assert store.get_doc(WORKSPACE_SCOPE, gitlab_link.CLAIM_KIND, claim_key) is None
    listed = (await client.get(_links(project))).json()["data"][0]
    assert listed["state"] == "disabled"
    assert listed["service_account"]["configured"] is False
    assert listed["service_account"]["token_state"] == "removed"
    audit = (await client.get(f"/v1/projects/{project}/gitlab/audit")).json()["data"]
    unlink_events = [event for event in audit if event["action"] == "unlinked"]
    assert len(unlink_events) == 1
    assert unlink_events[0]["webhook_removed"] is True
    assert unlink_events[0]["claim_released"] is True

    # A delivery that still arrives is ignored, never reactivates.
    late = await _deliver(client, project, binding, _issue(11))
    assert late.status_code == 200 and late.json()["status"] == "ignored_disabled"
    assert (await client.get(_links(project))).json()["data"][0]["state"] == "disabled"

    # Idempotent: same outcome, no second hook delete, no second audit.
    again = (await client.delete(f"{_links(project)}/{binding['id']}")).json()
    assert again["disabled"] is True and again["webhook_removed"] is True
    assert len(deleted) == 1
    audit = (await client.get(f"/v1/projects/{project}/gitlab/audit")).json()["data"]
    assert len([event for event in audit if event["action"] == "unlinked"]) == 1

    # Relink reactivates the same binding and reclaims the repo.
    relinked = (await _link(client, project)).json()
    assert relinked["id"] == binding["id"] and relinked["state"] == "starting"
    assert relinked["webhook_secret"] != binding["webhook_secret"]
    assert relinked["service_account"]["configured"] is False
    claim = store.get_doc(WORKSPACE_SCOPE, gitlab_link.CLAIM_KIND, claim_key)
    assert claim is not None and claim.payload["holder_key"] == binding["id"]


@pytest.mark.asyncio
async def test_unlink_webhook_failure_still_disables_and_ignores_deliveries(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Developer bot refused hook deletion: local disable still happens,
    webhook_removed is false with a reason, deliveries are ignored."""
    import httpx

    from omnigent.factory.beta.store import WORKSPACE_SCOPE

    app, client, project, _ = await make("factory", opted_in=True, people=True)
    binding = (await _link(client, project)).json()
    receiver = f"http://test/v1/projects/{project}/gitlab/webhooks/{binding['id']}"
    deletes: list[str] = []

    def handler(request: Any) -> Any:
        path = request.url.path
        if path == "/api/v4/user":
            return httpx.Response(200, json={"username": "factory-bot"})
        if path.endswith("/hooks") and request.method == "GET":
            return httpx.Response(200, json=[{"id": 5, "url": receiver}])
        if "/hooks/" in path and request.method == "DELETE":
            deletes.append(path)
            return httpx.Response(403, json={"message": "403 Forbidden"})
        return httpx.Response(200, json={})

    _mock_gitlab(monkeypatch, handler)
    assert (await _set_token(client, project, binding)).status_code == 200

    unlinked = (await client.delete(f"{_links(project)}/{binding['id']}")).json()
    assert unlinked["disabled"] is True and unlinked["deleted"] is False
    assert unlinked["webhook_removed"] is False
    assert unlinked["webhook_removal_reason"] == "gitlab_delete_failed_403"
    assert "Settings" in unlinked["detail"]
    store = app.state.factory.beta
    doc = store.get_doc(project, gitlab_link.BINDING_KIND, binding["id"])
    assert doc is not None and doc.payload["service_token"] is None
    claim_key = gitlab_forwarding.claim_key("https://gitlab.example.com", 42)
    assert store.get_doc(WORKSPACE_SCOPE, gitlab_link.CLAIM_KIND, claim_key) is None

    late = await _deliver(client, project, binding, _issue(12))
    assert late.json()["status"] == "ignored_disabled"

    again = (await client.delete(f"{_links(project)}/{binding['id']}")).json()
    assert again["webhook_removed"] is False
    assert again["webhook_removal_reason"] == "gitlab_delete_failed_403"
    assert len(deletes) == 1  # token is gone; outcome is stored, not retried


@pytest.mark.asyncio
async def test_channel_repair_maintainer_token_recreates_bot_and_webhook(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Dead bot and missing webhook: without a token repair asks for a
    maintainer token; with one it recreates the Developer bot + webhook
    via create-bot and discards the maintainer token."""
    import httpx

    app, client, project, _ = await make("factory", opted_in=True, people=True)
    dead = (await _link(client, project)).json()
    missing_hook = (
        await _link(client, project, gitlab_project_id=43, project_path="group/other")
    ).json()
    hooks: dict[int, list[dict[str, Any]]] = {42: [], 43: []}
    access_payloads: list[dict[str, Any]] = []

    def handler(request: Any) -> Any:
        path = request.url.path
        token = request.headers.get("private-token")
        if path == "/api/v4/user":
            return httpx.Response(200, json={"username": "factory-bot"})
        if path.endswith("/protected_branches"):
            return httpx.Response(200, json=[])
        if path.endswith("/access_tokens"):
            assert token == "glpat-maintainer-secret"
            access_payloads.append(json.loads(request.content))
            return httpx.Response(201, json={"id": 7, "token": "glpat-new-bot"})
        if "/hooks" in path:
            gitlab_project = int(path.split("/projects/")[1].split("/")[0])
            if request.method == "GET":
                return httpx.Response(200, json=hooks[gitlab_project])
            if token != "glpat-maintainer-secret":
                # Developer bot cannot manage project hooks.
                return httpx.Response(403, json={"message": "403 Forbidden"})
            payload = json.loads(request.content)
            hooks[gitlab_project].append(
                {
                    "id": 9,
                    "url": payload["url"],
                    "issues_events": True,
                    "merge_requests_events": True,
                    "pipeline_events": True,
                    "note_events": True,
                }
            )
            return httpx.Response(201, json={"id": 9})
        return httpx.Response(200, json={})

    _mock_gitlab(monkeypatch, handler)

    # Dead bot (none configured): ask, then recreate with maintainer token.
    repair_url = f"{_links(project)}/{dead['id']}/channel-health/repair"
    asked = (await client.post(repair_url, json={})).json()
    assert asked["steps"][0]["action"] == "paste_maintainer_token"
    repaired = await client.post(repair_url, json={"maintainer_token": "glpat-maintainer-secret"})
    assert repaired.status_code == 200, repaired.text
    body = repaired.json()
    assert [step["action"] for step in body["steps"]] == ["bot_recreated", "webhook_created"]
    assert all(step["ok"] for step in body["steps"])
    assert body["ok"] is True
    assert "glpat-maintainer-secret" not in repaired.text

    # Missing webhook, healthy Developer bot: bot-token fix is refused,
    # so repair asks for a maintainer token, then reuses healthy bot + creates webhook.
    assert (await _set_token(client, project, missing_hook)).status_code == 200
    repair_url = f"{_links(project)}/{missing_hook['id']}/channel-health/repair"
    asked = (await client.post(repair_url, json={})).json()
    assert asked["steps"][0]["name"] == "webhook"
    assert asked["steps"][0]["action"] == "paste_maintainer_token"
    repaired = await client.post(repair_url, json={"maintainer_token": "glpat-maintainer-secret"})
    assert repaired.status_code == 200, repaired.text
    assert [step["action"] for step in repaired.json()["steps"]] == [
        "none",
        "webhook_created",
    ]
    assert repaired.json()["ok"] is True
    assert "glpat-maintainer-secret" not in repaired.text

    # Bot stays Developer; maintainer token stored nowhere.
    assert access_payloads and all(
        payload["access_level"] == 30 and payload["scopes"] == ["api"]
        for payload in access_payloads
    )
    store = app.state.factory.beta
    docs = store.list_docs(project, "gitlab_binding", limit=10).items
    assert all(doc.payload["service_token"] is None for doc in docs)
    assert "glpat-new-bot" not in str([doc.payload for doc in docs])
    assert "glpat-maintainer-secret" not in str([doc.payload for doc in docs])
    audit = await client.get(f"/v1/projects/{project}/gitlab/audit")
    assert "glpat-maintainer-secret" not in audit.text


@pytest.mark.asyncio
async def test_subgroup_repair_admin_only_and_unlink_keeps_group_webhook(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Subgroup repair: non-admin owner gets 403 ask-admin, maintainer
    token is refused even for an admin. Unlink disables the repo
    binding without deleting the group webhook; reselect reclaims."""
    from types import SimpleNamespace

    import httpx

    from omnigent.factory.beta.store import WORKSPACE_SCOPE

    app, client, project, _ = await make("factory", opted_in=True, people=True)
    admin = {"on": True}
    app.state.permission_store = SimpleNamespace(
        is_admin=lambda user: admin["on"] and user == ALICE
    )
    group_hook_deletes: list[str] = []

    def handler(request: Any) -> Any:
        path = request.url.path
        if path == "/api/v4/user":
            token = request.headers.get("private-token")
            return httpx.Response(
                200,
                json={"username": "alice" if token == "maintainer-secret" else "factory-bot"},
            )
        if path == "/api/v4/groups/innersource":
            return httpx.Response(200, json={"id": 7, "full_path": "innersource"})
        if path == "/api/v4/groups/7/hooks":
            if request.method == "GET":
                return httpx.Response(200, json=[])
            return httpx.Response(201, json={"id": 99})
        if path.startswith("/api/v4/groups/7/hooks/") and request.method == "DELETE":
            group_hook_deletes.append(path)
            return httpx.Response(204)
        if path == "/api/v4/projects":
            return httpx.Response(
                200,
                json=[
                    {
                        "id": 42,
                        "path_with_namespace": "innersource/project",
                        "permissions": {"project_access": {"access_level": 40}},
                    }
                ],
            )
        if path.endswith("/protected_branches"):
            return httpx.Response(200, json=[])
        return httpx.Response(200, json={})

    _mock_gitlab(monkeypatch, handler)
    connected = await client.post(
        "/v1/gitlab/subgroups",
        json={
            "instance_url": "https://gitlab.example.com",
            "group_path": "innersource",
            "token": "group-secret-token",
            "webhook_secret": "whsec_" + "A" * 43 + "=",
        },
    )
    assert connected.status_code == 200, connected.text
    subgroup = connected.json()
    selected = await client.post(
        f"/v1/projects/{project}/gitlab/subgroups/{subgroup['id']}/repos",
        json={"maintainer_token": "maintainer-secret", "gitlab_project_ids": [42]},
    )
    assert selected.status_code == 200, selected.text
    binding = selected.json()["data"][0]
    assert binding["ingress"] == "subgroup"
    repair_url = f"{_links(project)}/{binding['id']}/channel-health/repair"

    # Owner but not Omnigent admin: 403 with ask-admin guidance.
    admin["on"] = False
    refused = await client.post(repair_url, json={})
    assert refused.status_code == 403, refused.text
    assert "ask an admin" in refused.text.lower()
    refused = await client.post(repair_url, json={"maintainer_token": "maintainer-secret"})
    assert refused.status_code == 403, refused.text

    # Admin repairs; a maintainer token is still refused for subgroup bot.
    admin["on"] = True
    refused = await client.post(repair_url, json={"maintainer_token": "maintainer-secret"})
    assert refused.status_code == 400, refused.text
    assert "maintainer token" in refused.text.lower()
    repaired = await client.post(repair_url, json={})
    assert repaired.status_code == 200, repaired.text
    assert repaired.json()["steps"][0]["action"] == "none"

    # Unlink: disable + release claim, group webhook untouched.
    unlinked = (await client.delete(f"{_links(project)}/{binding['id']}")).json()
    assert unlinked["disabled"] is True and unlinked["deleted"] is False
    assert unlinked["webhook_removed"] is None
    assert unlinked["webhook_removal_reason"] == "subgroup_ingress_group_webhook_kept"
    assert group_hook_deletes == []
    listed = (await client.get(_links(project))).json()["data"][0]
    assert listed["state"] == "disabled"
    assert listed["service_account"]["configured"] is False
    assert listed["service_account"]["token_state"] == "removed"
    store = app.state.factory.beta
    claim_key = gitlab_forwarding.claim_key("https://gitlab.example.com", 42)
    assert store.get_doc(WORKSPACE_SCOPE, gitlab_link.CLAIM_KIND, claim_key) is None

    subgroup_payload = gitlab_link._subgroup(store, subgroup["id"])
    body, headers = _signed(subgroup_payload["secret"], _issue())
    delivery = await client.post(
        f"/v1/gitlab/subgroups/{subgroup['id']}/webhooks",
        content=body,
        headers=headers,
    )
    assert delivery.json()["status"] == "ignored_unselected"

    # Reselect reactivates the same binding and reclaims the repo.
    reselected = await client.post(
        f"/v1/projects/{project}/gitlab/subgroups/{subgroup['id']}/repos",
        json={"maintainer_token": "maintainer-secret", "gitlab_project_ids": [42]},
    )
    assert reselected.status_code == 200, reselected.text
    assert reselected.json()["data"][0]["id"] == binding["id"]
    assert reselected.json()["data"][0]["state"] == "starting"
    claim = store.get_doc(WORKSPACE_SCOPE, gitlab_link.CLAIM_KIND, claim_key)
    assert claim is not None and claim.payload["holder_key"] == binding["id"]
    body, headers = _signed(subgroup_payload["secret"], _issue(21))
    delivery = await client.post(
        f"/v1/gitlab/subgroups/{subgroup['id']}/webhooks",
        content=body,
        headers=headers,
    )
    assert delivery.json()["status"] == "accepted"


@pytest.mark.asyncio
async def test_factory_base_url_required_and_public_for_gitlab_com(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Setup derives https://<OMNIGENT_DOMAIN> or overrides via OMNIGENT_FACTORY_BASE_URL."""
    _app, client, project, _ = await make("factory", opted_in=True, people=True)
    monkeypatch.delenv("OMNIGENT_FACTORY_BASE_URL", raising=False)
    monkeypatch.delenv("OMNIGENT_DOMAIN", raising=False)
    monkeypatch.delenv("OMNIGENT_WEB_BASE_PATH", raising=False)
    refused = await _link(client, project)
    assert refused.status_code == 400, refused.text
    assert "OMNIGENT_DOMAIN" in refused.text and "OMNIGENT_FACTORY_BASE_URL" in refused.text
    assert "restart" in refused.text

    monkeypatch.setenv("OMNIGENT_DOMAIN", "https://factory.example.com/bad")
    bad_domain = await _link(client, project, instance_url="https://gitlab.com")
    assert bad_domain.status_code == 400, bad_domain.text
    assert "OMNIGENT_DOMAIN is invalid" in bad_domain.text

    monkeypatch.setenv("OMNIGENT_DOMAIN", "factory.example.com")
    from_domain = await _link(client, project, instance_url="https://gitlab.com")
    assert from_domain.status_code == 200, from_domain.text
    assert from_domain.json()["webhook_url"] == (
        f"https://factory.example.com/v1/projects/{project}/gitlab/webhooks/{from_domain.json()['id']}"
    )
    assert (
        gitlab_link._fixed_oauth_redirect_uri(gitlab_link._factory_base_url("https://gitlab.com"))
        == "https://factory.example.com/v1/gitlab/oauth/callback"
    )

    monkeypatch.setenv("OMNIGENT_WEB_BASE_PATH", "/omnigent")
    assert (
        gitlab_link._fixed_oauth_redirect_uri(gitlab_link._factory_base_url("https://gitlab.com"))
        == "https://factory.example.com/omnigent/v1/gitlab/oauth/callback"
    )
    monkeypatch.delenv("OMNIGENT_WEB_BASE_PATH", raising=False)

    monkeypatch.setenv("OMNIGENT_FACTORY_BASE_URL", "https://127.0.0.1")
    private = await _link(
        client,
        project,
        instance_url="https://gitlab.com",
        gitlab_project_id=43,
        project_path="group/two",
    )
    assert private.status_code == 400, private.text
    assert "GitLab.com cannot reach" in private.text

    monkeypatch.setenv("OMNIGENT_FACTORY_BASE_URL", "https://override.example.com/")
    created = await _link(
        client,
        project,
        instance_url="https://gitlab.com",
        gitlab_project_id=44,
        project_path="group/three",
    )
    assert created.status_code == 200, created.text
    assert created.json()["webhook_url"] == (
        f"https://override.example.com/v1/projects/{project}/gitlab/webhooks/{created.json()['id']}"
    )
    assert (
        gitlab_link._fixed_oauth_redirect_uri(gitlab_link._factory_base_url("https://gitlab.com"))
        == "https://override.example.com/v1/gitlab/oauth/callback"
    )


@pytest.mark.asyncio
async def test_p0_regressions_list_links_repair_bot_and_service_account_secret(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P0 fixes: unresolved GET /links configured=True, webhook-only Repair
    reuses healthy bot, DELETE /service-account keeps secret, and stale
    subgroup_generation surfaces as disabled/needs_repair."""
    app, client, project, _ = await make(
        "factory,factory_channel_intake", opted_in=True, people=True
    )
    app.state.permission_store = SimpleNamespace(is_admin=lambda user: user == ALICE)
    bot_creates: list[str] = []
    hooks: list[dict[str, Any]] = []
    next_id = iter(range(10, 50))

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/api/v4/user":
            token = request.headers.get("private-token") or request.headers.get(
                "authorization", ""
            )
            if token == "bot-secret" or token == "Bearer oauth-owner":
                return httpx.Response(200, json={"id": 1, "username": "factory-bot"})
            if token == "group-bot-secret":
                return httpx.Response(200, json={"id": 2, "username": "group-bot"})
            if token == "maintainer-secret":
                return httpx.Response(200, json={"id": 10, "username": "alice"})
            return httpx.Response(401, json={"message": "invalid"})
        if path == "/api/v4/projects/42/access_tokens" and request.method == "POST":
            bot_creates.append("project")
            return httpx.Response(201, json={"id": 1, "token": "bot-secret"})
        if path == "/api/v4/projects/42/hooks" and request.method == "GET":
            return httpx.Response(200, json=list(hooks))
        if path == "/api/v4/projects/42/hooks" and request.method == "POST":
            rec = {"id": next(next_id), **json.loads(request.content)}
            hooks.append(rec)
            return httpx.Response(201, json=rec)
        if path == "/api/v4/groups/innersource":
            return httpx.Response(200, json={"id": 100, "full_path": "innersource"})
        if path == "/api/v4/groups/100/hooks" and request.method == "GET":
            return httpx.Response(200, json=[])
        if path == "/api/v4/groups/100/hooks" and request.method == "POST":
            return httpx.Response(201, json={"id": 88, **json.loads(request.content)})
        if path == "/api/v4/projects":
            return httpx.Response(
                200,
                json=[
                    {
                        "id": 43,
                        "path_with_namespace": "innersource/payments-api",
                        "permissions": {"project_access": {"access_level": 40}},
                    }
                ],
            )
        return httpx.Response(200, json={})

    _mock_gitlab(monkeypatch, handler)
    binding = (await _link(client, project)).json()
    secret = binding["webhook_secret"]
    created = await client.post(
        f"{_links(project)}/{binding['id']}/service-account/create-bot",
        json={"maintainer_token": "maintainer-secret"},
    )
    assert created.status_code == 200
    assert len(bot_creates) == 1

    # 1. GET /links reads unresolved refs -> configured must still be True.
    listed = (await client.get(_links(project))).json()["data"][0]
    assert listed["service_account"]["configured"] is True

    # 2. Webhook breaks while bot is healthy: Repair with maintainer_token must NOT mint a 2nd bot.
    hooks.clear()
    repaired = await client.post(
        f"{_links(project)}/{binding['id']}/channel-health/repair",
        json={"maintainer_token": "maintainer-secret"},
    )
    assert repaired.status_code == 200 and repaired.json()["ok"] is True
    assert len(bot_creates) == 1
    assert repaired.json()["steps"][0]["action"] == "none"
    assert repaired.json()["steps"][1]["action"] == "webhook_created"

    # 3. Activate via delivery, then DELETE /service-account preserves secret (200).
    body, hdrs = _signed(secret, _issue(1))
    assert (
        await client.post(
            f"/v1/projects/{project}/gitlab/webhooks/{binding['id']}", content=body, headers=hdrs
        )
    ).status_code == 200
    del_sa = await client.delete(f"{_links(project)}/{binding['id']}/service-account")
    assert del_sa.status_code == 200
    body2, hdrs2 = _signed(secret, _issue(2))
    assert (
        await client.post(
            f"/v1/projects/{project}/gitlab/webhooks/{binding['id']}", content=body2, headers=hdrs2
        )
    ).status_code == 200

    # 4. Subgroup disconnect + paste reconnect: stale-gen binding reports disabled.
    sub = (
        await client.post(
            "/v1/gitlab/subgroups",
            json={
                "instance_url": "https://gitlab.example.com",
                "group_path": "innersource",
                "token": "group-bot-secret",
            },
        )
    ).json()
    sel = (
        await client.post(
            f"/v1/projects/{project}/gitlab/subgroups/{sub['id']}/repos",
            json={"maintainer_token": "maintainer-secret", "gitlab_project_ids": [43]},
        )
    ).json()["data"][0]
    assert (await client.delete(f"/v1/gitlab/subgroups/{sub['id']}")).status_code == 200
    assert (
        await client.post(
            "/v1/gitlab/subgroups",
            json={
                "instance_url": "https://gitlab.example.com",
                "group_path": "innersource",
                "token": "group-bot-secret",
            },
        )
    ).status_code == 200
    all_links = (await client.get(_links(project))).json()["data"]
    stale = next(row for row in all_links if row["id"] == sel["id"])
    assert stale["state"] == "disabled"
    assert stale["service_account"]["token_state"] == "needs_repair"
