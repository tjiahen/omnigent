"""Slack channel intake: signing, preset, observe/live, manager check."""

from __future__ import annotations

import hashlib
import hmac
import json
import time
from types import SimpleNamespace
from typing import Any

import httpx
import pytest

from omnigent.factory.beta import (
    channels,
    gitlab_forwarding,
    gitlab_link,
    slack_api,
    slack_channel,
)
from tests.server.test_factory_beta import make as make

SECRET = "slack-signing-secret"
gitlab_link.WORKER_AUTOSTART = False


def _sign(body: bytes, secret: str = SECRET, timestamp: int | None = None) -> dict[str, str]:
    ts = str(timestamp or int(time.time()))
    digest = hmac.new(secret.encode(), b"v0:" + ts.encode() + b":" + body, hashlib.sha256)
    return {"x-slack-request-timestamp": ts, "x-slack-signature": "v0=" + digest.hexdigest()}


def _payload(event_id: str = "Ev1", **event: Any) -> dict[str, Any]:
    return {
        "type": "event_callback",
        "team_id": "T0123ABCD",
        "event_id": event_id,
        "event": {
            "type": "app_mention",
            "user": "U0123ABCD",
            "channel": "C0123ABCD",
            "ts": "1700000000.000100",
            "text": "<@UBOT> please fix",
            **event,
        },
    }


def test_signing_and_preset() -> None:
    body = json.dumps(_payload()).encode()
    assert slack_channel.verify_delivery(SECRET, _sign(body), body)
    assert not slack_channel.verify_delivery(SECRET, _sign(body, "wrong"), body)
    assert not slack_channel.verify_delivery(
        SECRET, _sign(body, timestamp=int(time.time()) - 301), body
    )
    assert not slack_channel.verify_delivery("", _sign(body), body)
    binding = {"channel_id": "C0123ABCD", "team_id": "T0123ABCD", "channel_name": "eng"}
    event = slack_channel.normalize_slack_event(_payload(), "bind1", binding)
    assert event["type"] == "slack_mention"
    assert event["entity_key"] == "bind1:slack:T0123ABCD:C0123ABCD:1700000000.000100"
    assert event["reply_destination"]["thread_ts"] == "1700000000.000100"
    reply = slack_channel.normalize_slack_event(
        _payload(type="message", thread_ts="1700000000.000100", ts="1700000001.000200"),
        "bind1",
        binding,
    )
    assert reply["type"] == "slack_thread_reply" and reply["is_thread"]
    bot = slack_channel.normalize_slack_event(_payload(bot_id="B1"), "bind1", binding)
    assert channels.hard_rule_reason(bot, None) == "bot_event"
    edited = slack_channel.normalize_slack_event(
        _payload(type="message", subtype="message_changed"), "bind1", binding
    )
    assert edited["type"] == "unmapped_event"


def test_yaml_and_gate() -> None:
    rules = channels.parse_intake_yaml(channels.DEFAULT_YAML)
    assert rules["slack-mention"].mode == "observe"
    assert rules["factory-ci"].source == "gitlab"
    event = slack_channel.normalize_slack_event(
        _payload(), "bind1", {"channel_id": "C0123ABCD", "team_id": "T0123ABCD"}
    )
    outcome = channels.decide(rules, channels.cel_context(event, is_bot=False), None)
    assert outcome["decision"] == "would_route" and outcome["rule"] == "slack-mention"
    with pytest.raises(ValueError, match="is not a gitlab event"):
        channels.parse_intake_yaml(
            "version: 1\nautomations:\n  bad:\n    on: gitlab/slack_mention\n    do: lead\n"
        )


class _Cipher:
    def encrypt(self, plaintext: bytes, *, context: bytes) -> bytes:
        return b"enc:" + plaintext[::-1]

    def decrypt(self, ciphertext: bytes, *, context: bytes) -> bytes:
        return ciphertext[4:][::-1]


def _slack_transport(manager: bool | None) -> httpx.MockTransport:
    def handler(request: httpx.Request) -> httpx.Response:
        method = request.url.path.rsplit("/", 1)[-1]
        token = request.headers.get("authorization", "")
        if method == "auth.test":
            user = "UBOT12345" if "bot" in token else "U0123ABCD"
            return httpx.Response(
                200, json={"ok": True, "team_id": "T0123ABCD", "team": "Acme", "user_id": user}
            )
        if method == "conversations.info":
            return httpx.Response(
                200, json={"ok": True, "channel": {"id": "C0123ABCD", "name": "eng"}}
            )
        if method == "admin.roles.listAssignments":
            if manager is None:
                return httpx.Response(200, json={"ok": False, "error": "missing_scope"})
            assignments = (
                [{"role_id": "Rl0A", "entity_id": "C0123ABCD", "user_id": "U0123ABCD"}]
                if manager
                else []
            )
            return httpx.Response(200, json={"ok": True, "role_assignments": assignments})
        return httpx.Response(404, json={"ok": False})

    return httpx.MockTransport(handler)


@pytest.mark.asyncio
async def test_admin_workspace_manager_connect_observe_live(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(slack_api, "transport_factory", lambda: _slack_transport(True))
    forwards: list[str] = []
    monkeypatch.setattr(
        gitlab_forwarding,
        "deliver_to_lead",
        lambda factory, project, text, stable_id, lead_deliver: (
            forwards.append(text) or ("lead-session", None)
        ),
    )
    app, client, project, _ = await make("factory", opted_in=True, people=True)
    app.state.permission_store = SimpleNamespace(is_admin=lambda user: True)

    workspace = await client.post(
        "/v1/slack/workspaces",
        json={"bot_token": "xoxb-bot", "signing_secret": SECRET, "admin_token": "xoxp-admin"},
    )
    assert workspace.status_code == 200, workspace.text
    workspace = workspace.json()
    assert workspace["team_id"] == "T0123ABCD" and workspace["state"] == "connected"
    assert "xoxb" not in json.dumps(workspace)

    connected = await client.post(
        f"/v1/projects/{project}/slack/channel-intake/connect",
        json={
            "workspace_id": workspace["id"],
            "channel_id": "C0123ABCD",
            "user_token": "xoxp-user",
        },
    )
    assert connected.status_code == 200, connected.text
    binding_id = connected.json()["id"]
    events_path = connected.json()["events_path"]

    body = json.dumps(_payload()).encode()
    bad = await client.post(events_path, content=body, headers=_sign(body, "wrong"))
    assert bad.status_code == 403
    challenge = json.dumps({"type": "url_verification", "challenge": "abc"}).encode()
    assert (
        await client.post(events_path, content=challenge, headers=_sign(challenge))
    ).json() == {"challenge": "abc"}
    assert (await client.post(events_path, content=body, headers=_sign(body))).json()[
        "status"
    ] == "accepted"
    assert (await client.post(events_path, content=body, headers=_sign(body))).json()[
        "status"
    ] == "duplicate"

    factory = app.state.factory
    project_obj = factory.project(project)
    gitlab_forwarding.drain_project(
        factory,
        project_obj,
        lambda bid: slack_channel.slack_binding(factory.beta, project, bid),
    )
    stream = (await client.get(f"/v1/projects/{project}/factory/channels/events")).json()["items"]
    assert stream[0]["source"] == "slack"
    assert stream[0]["decision"] == "would_route"  # observe default, no wake
    assert forwards == []

    yaml = (
        "version: 1\nautomations:\n  slack-mention:\n"
        "    mode: live\n    batch: immediate\n    do: Triage and reply in thread.\n"
    )
    saved = await client.put(
        f"/v1/projects/{project}/factory/channels/intake",
        json={"yaml": yaml, "confirm_multi_live": True},
    )
    assert saved.status_code == 200, saved.text
    project_obj = factory.project(project)
    body2 = json.dumps(_payload("Ev2", ts="1700000010.000100")).encode()
    await client.post(events_path, content=body2, headers=_sign(body2))
    gitlab_forwarding.drain_project(
        factory,
        project_obj,
        lambda bid: slack_channel.slack_binding(factory.beta, project, bid),
    )
    stream2 = (await client.get(f"/v1/projects/{project}/factory/channels/events")).json()["items"]
    assert stream2[0]["decision"] == "routed", stream2
    assert len(forwards) == 1
    assert "reply_destination" in forwards[0] and "C0123ABCD" in forwards[0]
    assert "please fix" in forwards[0]
    assert binding_id


@pytest.mark.asyncio
async def test_connect_refuses_non_manager(make: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(slack_api, "transport_factory", lambda: _slack_transport(False))
    app, client, project, _ = await make("factory", opted_in=True, people=True)
    app.state.permission_store = SimpleNamespace(is_admin=lambda user: True)
    workspace = (
        await client.post(
            "/v1/slack/workspaces",
            json={"bot_token": "xoxb-bot", "signing_secret": SECRET, "admin_token": "xoxp-admin"},
        )
    ).json()
    refused = await client.post(
        f"/v1/projects/{project}/slack/channel-intake/connect",
        json={
            "workspace_id": workspace["id"],
            "channel_id": "C0123ABCD",
            "user_token": "xoxp-user",
        },
    )
    assert refused.status_code == 403
    assert "Channel Manager" in refused.text


@pytest.mark.asyncio
async def test_disconnect_workspace_revokes_queued_events(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(slack_api, "transport_factory", lambda: _slack_transport(True))
    forwards: list[str] = []
    monkeypatch.setattr(
        gitlab_forwarding,
        "deliver_to_lead",
        lambda factory, project, text, stable_id, lead_deliver: (
            forwards.append(text) or ("lead-session", None)
        ),
    )
    app, client, project, _ = await make("factory", opted_in=True, people=True)
    app.state.permission_store = SimpleNamespace(is_admin=lambda user: True)
    workspace = (
        await client.post(
            "/v1/slack/workspaces",
            json={"bot_token": "xoxb-bot", "signing_secret": SECRET, "admin_token": "xoxp-admin"},
        )
    ).json()
    connected = (
        await client.post(
            f"/v1/projects/{project}/slack/channel-intake/connect",
            json={
                "workspace_id": workspace["id"],
                "channel_id": "C0123ABCD",
                "user_token": "xoxp-user",
            },
        )
    ).json()
    body = json.dumps(_payload("EvQueued")).encode()
    assert (await client.post(connected["events_path"], content=body, headers=_sign(body))).json()[
        "status"
    ] == "accepted"

    disconnected = await client.delete(f"/v1/slack/workspaces/{workspace['id']}")
    assert disconnected.status_code == 200 and disconnected.json()["secrets_purged"] is True

    factory = app.state.factory
    gitlab_forwarding.drain_project(
        factory,
        factory.project(project),
        lambda bid: slack_channel.slack_binding(factory.beta, project, bid),
    )
    stream = (await client.get(f"/v1/projects/{project}/factory/channels/events")).json()["items"]
    assert stream[0]["decision"] == "dropped"
    assert stream[0]["reason"] == "revoked"
    assert forwards == []
