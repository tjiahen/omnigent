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

from omnigent.errors import ErrorCode, OmnigentError
from omnigent.factory.beta import (
    channels,
    gitlab_forwarding,
    gitlab_link,
    slack_api,
    slack_channel,
    slack_link,
)
from omnigent.factory.share_provider import SqlProjectShareProvider
from omnigent.server.auth import LEVEL_MANAGE
from tests.server.test_factory_beta import ALICE, BOB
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
    # M01: empty secret must fail closed even when signed with "".
    assert not slack_channel.verify_delivery("", _sign(body, ""), body)
    # M02: signature without v0= prefix must fail closed.
    bad_prefix = dict(_sign(body))
    bad_prefix["x-slack-signature"] = bad_prefix["x-slack-signature"].removeprefix("v0=")
    assert not slack_channel.verify_delivery(SECRET, bad_prefix, body)
    v1_prefix = dict(_sign(body))
    v1_prefix["x-slack-signature"] = "v1=" + v1_prefix["x-slack-signature"].removeprefix("v0=")
    assert not slack_channel.verify_delivery(SECRET, v1_prefix, body)
    binding = {
        "channel_id": "C0123ABCD",
        "team_id": "T0123ABCD",
        "channel_name": "eng",
        "bot_user_id": "UBOT12345",
    }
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
    # M05: bot_user_id self-echo must mark is_bot=True and drop as bot_event.
    self_echo = slack_channel.normalize_slack_event(_payload(user="UBOT12345"), "bind1", binding)
    assert self_echo["is_bot"] is True
    assert channels.hard_rule_reason(self_echo, None) == "bot_event"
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


def _slack_transport(
    manager: bool | None, *, is_member: bool | None = None
) -> httpx.MockTransport:
    def handler(request: httpx.Request) -> httpx.Response:
        method = request.url.path.rsplit("/", 1)[-1]
        token = request.headers.get("authorization", "")
        if method == "auth.test":
            user = "UBOT12345" if "bot" in token else "U0123ABCD"
            return httpx.Response(
                200, json={"ok": True, "team_id": "T0123ABCD", "team": "Acme", "user_id": user}
            )
        if method == "conversations.info":
            channel: dict[str, Any] = {"id": "C0123ABCD", "name": "eng"}
            if is_member is not None:
                channel["is_member"] = is_member
            return httpx.Response(200, json={"ok": True, "channel": channel})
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

    # M14: POST /v1/slack/events/{wid} after disconnect returns ignored_disabled.
    after_disconnect = await client.post(
        connected["events_path"], content=body, headers=_sign(body)
    )
    assert after_disconnect.status_code == 200
    assert after_disconnect.json() == {"status": "ignored_disabled"}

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


def test_is_channel_manager_returns_none_on_not_ok(monkeypatch: pytest.MonkeyPatch) -> None:
    """M15: slack_api.is_channel_manager returns None (not False) when Slack returns !ok."""
    monkeypatch.setattr(slack_api, "transport_factory", lambda: _slack_transport(None))
    result = slack_api.is_channel_manager(
        "xoxp-admin", user_id="U0123ABCD", channel_id="C0123ABCD", team_id="T0123ABCD"
    )
    assert result is None


def test_event_summary_redacts_confidential_body() -> None:
    """M22: confidential events always redact body in event_summary."""
    confidential = {
        "source": "gitlab",
        "entity_kind": "issue",
        "entity_number": 42,
        "url": "https://gitlab.example/group/repo/-/issues/42",
        "title": "Secret vulnerability",
        "body": "Sensitive details that must never appear in summaries",
        "confidential": True,
    }
    summary = channels.event_summary(confidential, "issue_opened")
    assert summary["body"] == ""
    assert summary["title"] == ""
    assert summary["url"] == ""
    public = {**confidential, "confidential": False}
    assert channels.event_summary(public, "issue_opened")["body"] == confidential["body"]


@pytest.mark.asyncio
async def test_connect_guards_non_owner_is_member_missing_scope_and_polling_conflict(
    make: Any, db_uri: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Auth (owner_only), M10 (is_member), M11 (missing_scope), M12 (polling conflict)."""
    monkeypatch.setattr(slack_api, "transport_factory", lambda: _slack_transport(True))
    app, client, project, _ = await make("factory", opted_in=True, people=True)
    app.state.permission_store = SimpleNamespace(is_admin=lambda user: user == ALICE)
    SqlProjectShareProvider(db_uri).grant(
        app.state.factory.project(project), BOB, LEVEL_MANAGE, actor=ALICE
    )

    workspace = (
        await client.post(
            "/v1/slack/workspaces",
            json={"bot_token": "xoxb-bot", "signing_secret": SECRET, "admin_token": "xoxp-admin"},
        )
    ).json()
    assert workspace["connected_by"] == ALICE

    # Project-scoped workspace list strips connected_by; admin route keeps it.
    admin_list = (await client.get("/v1/slack/workspaces")).json()["data"]
    assert admin_list[0]["connected_by"] == ALICE
    project_list = (
        await client.get(
            f"/v1/projects/{project}/slack/workspaces",
            headers={"X-Forwarded-Email": BOB},
        )
    ).json()["data"]
    assert len(project_list) == 1
    assert "connected_by" not in project_list[0]

    # Non-owner LEVEL_MANAGE collaborator is refused (BetaGate owner_only=True returns 404).
    non_owner = await client.post(
        f"/v1/projects/{project}/slack/channel-intake/connect",
        headers={"X-Forwarded-Email": BOB},
        json={
            "workspace_id": workspace["id"],
            "channel_id": "C0123ABCD",
            "user_token": "xoxp-user",
        },
    )
    assert non_owner.status_code == 404

    # M10: conversations.info with is_member=False is rejected (400).
    monkeypatch.setattr(
        slack_api, "transport_factory", lambda: _slack_transport(True, is_member=False)
    )
    not_member = await client.post(
        f"/v1/projects/{project}/slack/channel-intake/connect",
        json={
            "workspace_id": workspace["id"],
            "channel_id": "C0123ABCD",
            "user_token": "xoxp-user",
        },
    )
    assert not_member.status_code == 400
    assert "not in it" in not_member.text

    # M11: manager_check=None (missing_scope) returns 409 CONFLICT.
    monkeypatch.setattr(slack_api, "transport_factory", lambda: _slack_transport(None))
    missing_scope = await client.post(
        f"/v1/projects/{project}/slack/channel-intake/connect",
        json={
            "workspace_id": workspace["id"],
            "channel_id": "C0123ABCD",
            "user_token": "xoxp-user",
        },
    )
    assert missing_scope.status_code == 409

    # M12: channel with polling manager_task_id returns 409 CONFLICT.
    monkeypatch.setattr(slack_api, "transport_factory", lambda: _slack_transport(True))
    store = app.state.factory.beta
    link = slack_link._claim_link(
        store,
        project,
        "C0123ABCD",
        team_id="T0123ABCD",
        channel_name="eng",
        actor=ALICE,
        factory=app.state.factory,
    )
    store.update_claim_metadata(
        project,
        slack_link.BINDING_KIND,
        link["id"],
        {"manager_task_id": "task-polling-1"},
        claim_kind="slack_channel",
    )
    polling_conflict = await client.post(
        f"/v1/projects/{project}/slack/channel-intake/connect",
        json={
            "workspace_id": workspace["id"],
            "channel_id": "C0123ABCD",
            "user_token": "xoxp-user",
        },
    )
    assert polling_conflict.status_code == 409
    assert "polling Slack manager" in polling_conflict.text


@pytest.mark.asyncio
async def test_events_receiver_fail_closed_type_and_team_id(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Missing workspace fails closed (no env fallback), requires event_callback, M13 team_id."""
    monkeypatch.setattr(slack_api, "transport_factory", lambda: _slack_transport(True))
    monkeypatch.setenv("OMNIGENT_SLACK_SIGNING_SECRET", SECRET)
    app, client, project, _ = await make("factory", opted_in=True, people=True)
    app.state.permission_store = SimpleNamespace(is_admin=lambda user: True)

    # Unknown workspace_id must fail closed even when env var is set.
    body = json.dumps(_payload("EvUnknownWs")).encode()
    unknown_wid = slack_channel.workspace_id_for("TUNKNOWN999")
    unknown_ws = await client.post(
        f"/v1/slack/events/{unknown_wid}", content=body, headers=_sign(body)
    )
    assert unknown_ws.status_code == 503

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
    events_path = connected["events_path"]

    # Non-event_callback payload type is rejected (400).
    non_callback = json.dumps({"type": "app_rate_limited", "team_id": "T0123ABCD"}).encode()
    bad_type = await client.post(events_path, content=non_callback, headers=_sign(non_callback))
    assert bad_type.status_code == 400

    # M13: mismatched team_id returns 403 FORBIDDEN.
    wrong_team_payload = {**_payload("EvWrongTeam"), "team_id": "TOTHER999"}
    wrong_team_body = json.dumps(wrong_team_payload).encode()
    wrong_team = await client.post(
        events_path, content=wrong_team_body, headers=_sign(wrong_team_body)
    )
    assert wrong_team.status_code == 403

    # M13: missing/empty team_id returns 403 FORBIDDEN.
    no_team_payload = {**_payload("EvNoTeam")}
    no_team_payload.pop("team_id")
    no_team_body = json.dumps(no_team_payload).encode()
    no_team = await client.post(events_path, content=no_team_body, headers=_sign(no_team_body))
    assert no_team.status_code == 403


@pytest.mark.asyncio
async def test_desired_state_paused_revokes_and_no_legacy_ticket_for_slack(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """M17: desired_state=paused drops queued events as revoked; M19: no legacy GitLab path."""
    monkeypatch.setattr(slack_api, "transport_factory", lambda: _slack_transport(True))
    forwards: list[str] = []
    legacy_calls: list[Any] = []
    monkeypatch.setattr(
        gitlab_forwarding,
        "deliver_to_lead",
        lambda factory, project, text, stable_id, lead_deliver: (
            forwards.append(text) or ("lead-session", None)
        ),
    )
    monkeypatch.setattr(
        gitlab_forwarding,
        "_track_bot_mr",
        lambda *args, **kwargs: legacy_calls.append(args),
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
    binding_id = connected["id"]
    factory = app.state.factory

    # M19: drain a Slack event in observe mode (where _channels_stage returns suppress=False);
    # non-GitLab events must never enter legacy GitLab tracking/ticket paths.
    body_obs = json.dumps(_payload("EvObserve")).encode()
    assert (
        await client.post(connected["events_path"], content=body_obs, headers=_sign(body_obs))
    ).json()["status"] == "accepted"
    gitlab_forwarding.drain_project(
        factory,
        factory.project(project),
        lambda bid: slack_channel.slack_binding(factory.beta, project, bid),
    )
    assert legacy_calls == []

    # M17: enqueue event while active, then set desired_state="paused" on binding; drain revokes.
    body_paused = json.dumps(_payload("EvPaused", ts="1700000020.000100")).encode()
    assert (
        await client.post(
            connected["events_path"], content=body_paused, headers=_sign(body_paused)
        )
    ).json()["status"] == "accepted"
    factory.beta.update_claim_metadata(
        project,
        slack_link.BINDING_KIND,
        binding_id,
        {"desired_state": "paused"},
        claim_kind="slack_channel",
    )
    gitlab_forwarding.drain_project(
        factory,
        factory.project(project),
        lambda bid: slack_channel.slack_binding(factory.beta, project, bid),
    )
    stream = (await client.get(f"/v1/projects/{project}/factory/channels/events")).json()["items"]
    assert stream[0]["decision"] == "dropped"
    assert stream[0]["reason"] == "revoked"
    assert forwards == []


@pytest.mark.asyncio
async def test_binding_for_does_not_swallow_storage_unavailable(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """gitlab_link._binding_for only falls back to slack_binding on NOT_FOUND."""
    app, _, project, _ = await make("factory", opted_in=True, people=True)
    store = app.state.factory.beta

    def raise_storage(*args: Any, **kwargs: Any) -> dict[str, Any]:
        raise OmnigentError("cipher unavailable", code=ErrorCode.STORAGE_UNAVAILABLE)

    monkeypatch.setattr(gitlab_link, "_binding", raise_storage)
    with pytest.raises(OmnigentError) as exc_info:
        gitlab_link._binding_for(store, project, "bind-gitlab-1")
    assert exc_info.value.code == ErrorCode.STORAGE_UNAVAILABLE

    def raise_not_found(*args: Any, **kwargs: Any) -> dict[str, Any]:
        raise OmnigentError("not found", code=ErrorCode.NOT_FOUND)

    monkeypatch.setattr(gitlab_link, "_binding", raise_not_found)
    monkeypatch.setattr(
        slack_channel, "slack_binding", lambda s, pid, bid: {"id": bid, "source": "slack"}
    )
    assert gitlab_link._binding_for(store, project, "bind-slack-1") == {
        "id": "bind-slack-1",
        "source": "slack",
    }


@pytest.mark.asyncio
async def test_batch_kind_accepts_many_large_body_events_without_overflow(
    make: Any,
) -> None:
    """BATCH_KIND stores 20 batched events with 2000-char bodies without BetaValueTooLargeError."""
    app, _, project, _ = await make("factory", opted_in=True, people=True)
    factory = app.state.factory
    project_obj = factory.project(project)
    rule = channels.Rule(
        id="slack-batched",
        source="slack",
        event_type="slack_mention",
        mode="live",
        when=None,
        do="Triage the Slack thread.",
        batch_window=600,
        batch_max=20,
    )
    binding = {"channel_id": "C0123ABCD", "team_id": "T0123ABCD", "channel_name": "eng"}
    long_text = "x" * 2000
    last_batch: dict[str, Any] | None = None
    for idx in range(20):
        payload = _payload(
            f"EvBatch{idx}",
            ts=f"1700000{idx:03d}.000100",
            thread_ts="1700000000.000100",
            text=long_text,
        )
        event = slack_channel.normalize_slack_event(payload, "bind1", binding)
        claim = channels.enqueue_delivery(
            factory.beta, project_obj, "bind1", event, f"EvBatch{idx}"
        )
        assert claim is not None
        last_batch = channels.join_batch(factory.beta, project_obj, "bind1", rule, event, claim)
        assert last_batch is not None
    assert last_batch is not None
    assert len(last_batch["events"]) == 20
    assert all("body" not in item for item in last_batch["events"])
    assert last_batch["latest_event"]["body"] == long_text
