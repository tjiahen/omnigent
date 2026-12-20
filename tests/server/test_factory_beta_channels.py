"""Channels intake: gate decisions, live acting, batching, stream, config."""

from __future__ import annotations

import hashlib
import uuid
from typing import Any

import pytest

from omnigent.factory.beta import channels, gitlab_api, gitlab_forwarding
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


@pytest.fixture(autouse=True)
def _public_dns(monkeypatch: pytest.MonkeyPatch) -> None:
    """Example hosts resolve public; SSRF checks fail closed on real DNS."""
    monkeypatch.setattr(
        "socket.getaddrinfo",
        lambda host, *a, **k: [(2, 1, 6, "", ("93.184.216.34", 443))],
    )


def _context(event: dict[str, Any], *, is_bot: bool = False) -> dict[str, Any]:
    return channels.cel_context(event, is_bot=is_bot)


def test_yaml_validation() -> None:
    rules = channels.parse_intake_yaml(channels.DEFAULT_YAML)
    assert rules["pipeline_failed"].name == "factory-ci"
    batched = channels.parse_intake_yaml(
        "version: 1\nintake:\n  gitlab:\n    pipeline_failed:\n"
        "      do: lead\n      batch: {window: 5m, max: 3}\n"
    )
    assert batched["pipeline_failed"].batch_window == 300
    assert batched["pipeline_failed"].batch_max == 3
    assert rules["pipeline_failed"].mode == "observe"
    assert rules["pipeline_failed"].when == "mr.tracked && !mr.draft"
    assert rules["issue_opened"].mode == "observe"
    assert rules["issue_opened"].when is None
    assert rules["issue_opened"].action == "lead_forward"
    with pytest.raises(
        ValueError, match=r"do: ticket is not supported.*external_ref.*Lead decides"
    ):
        channels.parse_intake_yaml(
            "version: 1\nintake:\n  gitlab:\n    issue_opened:\n      do: ticket\n"
        )
    for bad in (
        "version: 2\nintake: {gitlab: {}}",
        "version: 1\nintake: {gitlab: {x: {do: lead, bogus: 1}}}",
        "version: 1\nintake: {gitlab: {x: {mode: auto, do: lead}}}",
        "version: 1\nintake: {gitlab: {x: {mode: observe}}}",
        "version: 1\nintake: {gitlab: {x: {do: lead, when: 'mr.'}}}",
        "version: 1\nintake: {slack: {mention: {do: lead}}}",
        "not: [valid",
        "version: 1\nintake: {gitlab: {x: {do: lead, batch: 5x}}}",
        "version: 1\nintake: {gitlab: {x: {do: lead, batch: 25h}}}",
        "version: 1\nintake: {gitlab: {x: {do: lead, batch: {window: 5m, max: 101}}}}",
    ):
        with pytest.raises(ValueError):
            channels.parse_intake_yaml(bad)


def test_gate_decisions() -> None:
    rules = channels.parse_intake_yaml(channels.DEFAULT_YAML)
    tracked = {
        "source": "gitlab",
        "type": "pipeline_failed",
        "entity_kind": "pipeline",
        "status": "failed",
        "entity_number": 9,
        "actor": "factory-bot",
        "tracked": True,
        "labels": [],
    }
    outcome = channels.decide(rules, _context(tracked, is_bot=True), None)
    assert outcome["decision"] == "would_route"
    assert outcome["reason"] == "mode_observe"
    assert outcome["rule"] == "factory-ci"
    untracked = {**tracked, "tracked": False}
    assert channels.decide(rules, _context(untracked), None)["reason"] == "cel_false"
    issue = {
        "source": "gitlab",
        "type": "issue_opened",
        "entity_kind": "issue",
        "action": "opened",
        "entity_number": 7,
        "actor": "dev",
        "labels": ["factory"],
        "confidential": False,
    }
    assert channels.decide(rules, _context(issue), None)["decision"] == "would_route"
    assert channels.decide(rules, _context(issue), "confidential")["reason"] == "confidential"
    assert channels.decide(rules, _context(issue), "bot_event")["decision"] == "dropped"
    green = {**tracked, "status": "success", "type": "pipeline_succeeded"}
    assert channels.decide(rules, _context(green), None)["decision"] == "coalesced"
    # CEL that compiles against the sample but fails on a real context fails closed.
    rules = channels.parse_intake_yaml(
        "version: 1\nintake:\n  gitlab:\n    issue_opened:\n      do: lead\n"
        "      when: \"issue.labels[0] == 'factory'\"\n"
    )
    no_labels = {**issue, "labels": []}
    outcome = channels.decide(rules, _context(no_labels), None)
    # Fail closed: a CEL error drops, never routes (mutant M4 survivor).
    assert outcome["decision"] == "dropped"
    assert outcome["reason"] == "cel_error"


@pytest.mark.asyncio
async def test_observe_stream_and_intake_api(make: Any, monkeypatch: pytest.MonkeyPatch) -> None:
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

    resp = await client.get(base + "/intake")
    assert resp.status_code == 200, resp.text
    intake = resp.json()
    assert intake["version"] == 0 and intake["observe_only"] is False

    invalid = await client.put(base + "/intake", json={"yaml": "version: 2\nintake: {}"})
    assert invalid.status_code == 400

    live_yaml = channels.DEFAULT_YAML.replace("mode: observe", "mode: live", 1)
    saved = await client.put(
        base + "/intake", json={"yaml": live_yaml, "confirm_multi_live": True}
    )
    assert saved.status_code == 200, saved.text
    assert saved.json()["version"] == 1

    # Bot MR tracks, red pipeline would route; observe creates no extra ticket
    # beyond the existing forwarding path's tracking ticket, and no Lead wake
    # is attempted by channels (lead_available is only the old path's gate).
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
    delivery = uuid.uuid4().hex
    await _deliver(client, project, binding, _pipeline(9), delivery=delivery)
    await _deliver(client, project, binding, _pipeline(9), delivery=delivery)
    untracked = _pipeline(99)
    untracked["object_attributes"]["sha"] = "b" * 40
    await _deliver(client, project, binding, untracked)
    await _deliver(client, project, binding, _issue(8, confidential=True))
    assert forwards == []  # acked and queued; nothing acted inline
    _drain(app, project)

    stream = (await client.get(base + "/events")).json()
    assert stream["observe_only"] is False
    by_type = {}
    for item in stream["items"]:
        by_type.setdefault(item["type"], []).append(item)
    red = by_type["pipeline_failed"]
    assert (
        len(
            [
                item
                for item in red
                if item["external_id"] == hashlib.sha256(delivery.encode()).hexdigest()
            ]
        )
        == 1
    )
    routed = [item for item in red if item["decision"] == "routed"]
    assert len(routed) == 1 and routed[0]["rule"] == "factory-ci"
    assert routed[0]["action"] == "lead_forward"
    assert len(forwards) == 1  # duplicate delivery did not re-forward
    assert routed[0]["config_version"] == 1
    assert by_type["issue_opened"][0]["reason"] == "confidential"
    assert stream["dropped_count"] >= 2

    filtered = (await client.get(base + "/events?decision=routed")).json()
    assert filtered["items"] and all(item["decision"] == "routed" for item in filtered["items"])

    tested = await client.post(base + "/intake/test", json={"yaml": channels.DEFAULT_YAML})
    assert tested.status_code == 200, tested.text
    assert tested.json()["tested"] == len(stream["items"])
    assert tested.json()["would_route"] >= 1

    rolled = await client.post(base + "/intake/rollback")
    assert rolled.status_code == 409  # first save had no previous version
    await client.put(base + "/intake", json={"yaml": channels.DEFAULT_YAML})
    # Rollback to a live config goes through the small-batch guard.
    rolled = await client.post(base + "/intake/rollback")
    assert rolled.status_code == 409, rolled.text
    rolled = await client.post(base + "/intake/rollback", json={"confirm_multi_live": True})
    assert rolled.status_code == 200 and "mode: live" in rolled.json()["yaml"]
    assert app is not None


def _bot_mr(iid: int) -> dict[str, Any]:
    return {
        "object_kind": "merge_request",
        "user": {"username": "factory-bot"},
        "project": {"id": 42},
        "object_attributes": {
            "iid": iid,
            "action": "open",
            "title": "Fix",
            "description": "",
            "url": f"https://gitlab.example.com/group/project/-/merge_requests/{iid}",
            "target_branch": "main",
            "draft": False,
        },
    }


def _live_yaml(extra: str = "") -> str:
    return (
        "version: 1\nintake:\n  gitlab:\n    pipeline_failed:\n"
        "      name: factory-ci\n      mode: live\n"
        '      when: "mr.tracked && !mr.draft"\n'
        + extra
        + "      do: |\n        Keep factory MRs green. Human merges.\n"
    )


@pytest.mark.asyncio
async def test_live_lead_cel_false_and_lead_failure(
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
    app, client, project, _ = await make("factory", opted_in=True, people=True)
    binding = (await _link(client, project)).json()
    base = f"/v1/projects/{project}/factory/channels"

    lead_yaml = (
        "version: 1\nintake:\n  gitlab:\n    issue_opened:\n      mode: live\n"
        "      when: \"'factory' in issue.labels\"\n      do: lead\n"
    )
    assert (
        await client.put(base + "/intake", json={"yaml": lead_yaml, "confirm_multi_live": True})
    ).status_code == 200
    issue = _issue(7)
    issue["labels"] = [{"title": "factory"}]
    delivery = uuid.uuid4().hex
    first = await _deliver(client, project, binding, issue, delivery=delivery)
    assert first.json()["status"] == "accepted"
    await _deliver(client, project, binding, issue, delivery=delivery)  # duplicate
    await _deliver(client, project, binding, issue)  # new delivery: Lead again, no ticket
    _drain(app, project)
    stream = (await client.get(base + "/events")).json()
    rows = [item for item in stream["items"] if item["type"] == "issue_opened"]
    assert len(rows) == 2
    assert all(item["decision"] == "routed" and item["action"] == "lead_forward" for item in rows)
    assert all(item["ticket_id"] is None for item in rows)
    assert len(forwards) == 2
    assert all(
        "external_ref: https://gitlab.example.com/group/project/-/issues/7" in text
        for text in forwards
    )
    tickets = app.state.factory.tickets.list_tickets(project, limit=10)
    assert len(tickets.items if hasattr(tickets, "items") else tickets) == 0

    # CEL false on a live rule does not act; configured intake is
    # authoritative, so legacy forwarding is suppressed too (true shadow).
    cel_false = _issue(8)  # labels: bug only
    await _deliver(client, project, binding, cel_false)
    _drain(app, project)
    stream = (await client.get(base + "/events")).json()
    dropped = [item for item in stream["items"] if item["entity_key"].endswith(":8")]
    assert dropped and dropped[0]["decision"] == "dropped"
    assert dropped[0]["reason"] == "cel_false"

    # Live Lead forward with no live Lead: retrying with backoff, then
    # action_failed only after the attempt cap, never a silent drop.
    clock = [1_800_000_000]
    monkeypatch.setattr(channels, "now_seconds", lambda: clock[0])
    monkeypatch.setattr(
        gitlab_forwarding,
        "deliver_to_lead",
        lambda factory, project, text, stable_id, lead_deliver: (None, "lead_not_started"),
    )
    assert (
        await client.put(base + "/intake", json={"yaml": _live_yaml(), "confirm_multi_live": True})
    ).status_code == 200
    await _deliver(client, project, binding, _bot_mr(9))
    await _deliver(client, project, binding, _pipeline(9))
    _drain(app, project)
    stream = (await client.get(base + "/events")).json()
    red = [item for item in stream["items"] if item["type"] == "pipeline_failed"]
    assert red and red[0]["decision"] == "retrying"
    assert red[0]["reason"] == "lead_not_started" and red[0]["attempts"] == 1
    assert red[0]["next_retry_at"] == clock[0] + 30
    for delay in (31, 121, 601, 1801):
        clock[0] += delay
        _drain(app, project)
    stream = (await client.get(base + "/events")).json()
    red = [item for item in stream["items"] if item["type"] == "pipeline_failed"]
    assert red[0]["decision"] == "action_failed" and red[0]["attempts"] == 5


@pytest.mark.asyncio
async def test_batching_window_max_entities_and_observe(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(gitlab_forwarding, "lead_available", lambda factory, project: True)
    forwards: list[str] = []

    def fake_deliver(
        factory: Any, project: Any, text: str, stable_id: str, lead_deliver: Any
    ) -> Any:
        forwards.append(text)
        return "lead-session", None

    monkeypatch.setattr(gitlab_forwarding, "deliver_to_lead", fake_deliver)
    clock = [1_800_000_000]
    monkeypatch.setattr(channels, "now_seconds", lambda: clock[0])
    app, client, project, _ = await make("factory", opted_in=True, people=True)
    binding = (await _link(client, project)).json()
    base = f"/v1/projects/{project}/factory/channels"
    await _deliver(client, project, binding, _bot_mr(9))
    await _deliver(client, project, binding, _bot_mr(10))
    _drain(app, project)

    # Observe + batch records would_batch, never forwards.
    observe = _live_yaml("      batch: 5m\n").replace("mode: live", "mode: observe")
    assert (await client.put(base + "/intake", json={"yaml": observe})).status_code == 200
    await _deliver(client, project, binding, _pipeline(9))
    _drain(app, project)
    stream = (await client.get(base + "/events?decision=would_batch")).json()
    assert len(stream["items"]) == 1
    assert forwards == []

    # Invalid batch config cannot save.
    for bad in ("batch: 5x", "batch: 5s", "batch: {window: 5m, max: 0}", "batch: {max: 2}"):
        resp = await client.put(base + "/intake", json={"yaml": _live_yaml(f"      {bad}\n")})
        assert resp.status_code == 400, bad

    # Live batch: 3 events on MR 9 (one duplicate), 1 on MR 10, no flush yet.
    live = _live_yaml("      batch: {window: 5m, max: 20}\n")
    assert (
        await client.put(base + "/intake", json={"yaml": live, "confirm_multi_live": True})
    ).status_code == 200
    delivery = uuid.uuid4().hex
    await _deliver(client, project, binding, _pipeline(9), delivery=delivery)
    await _deliver(client, project, binding, _pipeline(9), delivery=delivery)
    await _deliver(client, project, binding, _pipeline(9))
    await _deliver(client, project, binding, _pipeline(9))
    await _deliver(client, project, binding, _pipeline(10))
    _drain(app, project)
    assert forwards == []
    stream = (await client.get(base + "/events?decision=batched")).json()
    batched = stream["items"]
    assert len(batched) == 4
    assert len({item["batch_id"] for item in batched}) == 2  # per entity
    assert all(item["flush_at"] == clock[0] + 300 for item in batched)

    # Window expiry flushes from the worker drain, no next delivery needed.
    clock[0] += 301
    _drain(app, project)
    assert len(forwards) == 2
    assert any("3 GitLab events batched" in text for text in forwards)
    assert any("GitLab event:" in text for text in forwards)
    stream = (await client.get(base + "/events?decision=routed")).json()
    assert len(stream["items"]) == 4
    assert all(item["lead_session_id"] == "lead-session" for item in stream["items"])

    # Max reached flushes early, without waiting for the window.
    capped = _live_yaml("      batch: {window: 1h, max: 2}\n")
    assert (
        await client.put(base + "/intake", json={"yaml": capped, "confirm_multi_live": True})
    ).status_code == 200
    await _deliver(client, project, binding, _pipeline(9))
    _drain(app, project)
    assert len(forwards) == 2
    await _deliver(client, project, binding, _pipeline(9))
    _drain(app, project)
    stream = (await client.get(base + "/events")).json()
    assert len(forwards) == 3, stream["items"][:4]
    assert "2 GitLab events batched" in forwards[-1]


def test_do_only_defaults_template_rejection_and_envelope() -> None:
    rules = channels.parse_intake_yaml(
        "version: 1\nintake:\n  gitlab:\n    pipeline_failed:\n"
        "      do: Keep factory MRs green. Human merges.\n"
    )
    rule = rules["pipeline_failed"]
    assert rule.mode == "observe" and rule.when is None and rule.batch_window is None
    assert rule.name == "gitlab.pipeline_failed" and rule.action == "lead_forward"
    with pytest.raises(ValueError, match="templating"):
        channels.parse_intake_yaml(
            "version: 1\nintake:\n  gitlab:\n    pipeline_failed:\n      do: 'Fix MR {{mr.iid}}'\n"
        )
    # Missing required mapped field fails closed, no forward.
    context = _context(
        {
            "type": "pipeline_failed",
            "entity_kind": "pipeline",
            "status": "failed",
            "entity_number": None,
            "labels": [],
        }
    )
    outcome = channels.decide(rules, context, None)
    assert outcome["decision"] == "dropped"
    assert outcome["reason"] == "missing_field:mr.number"
    # Envelope: trusted instruction outside the fence, facts inside it.
    summary = channels.event_summary(
        {
            "entity_kind": "pipeline",
            "entity_number": 9,
            "title": "Fix",
            "actor": "dev",
            "url": "https://gitlab.example.com/g/p/-/merge_requests/9",
            "failed_jobs": ["test"],
            "project_ref": "g/p",
            "branch": "feature",
            "commit": "a" * 40,
            "run_id": 123,
        },
        "pipeline_failed",
    )
    message = channels.lead_message("factory-ci", 3, [summary], "Keep MRs green.")
    assert "pipeline_failed on pipeline !9: Fix by dev in g/p on feature" in message
    assert "run 123" in message and "failed jobs: test" in message
    assert message.index("GITLAB_EVENT") < message.index("Instruction: Keep MRs green.")


def test_unknown_key_error_names_line() -> None:
    with pytest.raises(ValueError, match=r"bogus \(line 5\)"):
        channels.parse_intake_yaml(
            "version: 1\nintake:\n  gitlab:\n    pipeline_failed:\n"
            "      bogus: 1\n      do: lead\n"
        )


@pytest.mark.asyncio
async def test_idempotency_and_defined_away_errors(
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
    app, client, project, _ = await make("factory", opted_in=True, people=True)
    binding = (await _link(client, project)).json()
    base = f"/v1/projects/{project}/factory/channels"
    assert (
        await client.put(base + "/intake", json={"yaml": _live_yaml(), "confirm_multi_live": True})
    ).status_code == 200
    await _deliver(client, project, binding, _bot_mr(9))
    _drain(app, project)
    # MR already tracked: refresh, no error.
    again = await _deliver(client, project, binding, _bot_mr(9))
    assert again.status_code == 200 and again.json()["status"] == "accepted"
    _drain(app, project)

    def pipeline(pipeline_id: int, status: str = "failed") -> dict[str, Any]:
        payload = _pipeline(9, status=status)
        payload["object_attributes"]["id"] = pipeline_id
        return payload

    delivery = uuid.uuid4().hex
    first = await _deliver(client, project, binding, pipeline(100), delivery=delivery)
    assert first.status_code == 200
    dup = await _deliver(client, project, binding, pipeline(100), delivery=delivery)
    assert dup.status_code == 200  # exact retry acked, no second wake
    business = await _deliver(client, project, binding, pipeline(100))  # fresh webhook-id
    assert business.status_code == 200
    _drain(app, project)
    assert len(forwards) == 1
    rerun = await _deliver(client, project, binding, pipeline(101))  # new pipeline run acts
    assert rerun.status_code == 200
    _drain(app, project)
    assert len(forwards) == 2

    # Green pipeline, untracked MR: stream-only, no wake, no error.
    green = _pipeline(99, status="success")
    green["object_attributes"]["id"] = 200
    resp = await _deliver(client, project, binding, green)
    assert resp.status_code == 200 and resp.json()["status"] == "accepted"
    _drain(app, project)
    assert len(forwards) == 2

    # Confidential: recorded, no title/URL stored. Bad secret: 403.
    await _deliver(client, project, binding, _issue(8, confidential=True))
    _drain(app, project)
    bad = await _deliver(client, project, binding, _issue(9), secret="wrong-secret")
    assert bad.status_code == 403

    stream = (await client.get(base + "/events")).json()
    red = [item for item in stream["items"] if item["type"] == "pipeline_failed"]
    original = next(
        item
        for item in red
        if item["external_id"] == hashlib.sha256(delivery.encode()).hexdigest()
    )
    assert original["decision"] == "routed" and original["duplicate_count"] == 1
    coalesced = [item for item in red if item["reason"] == "duplicate_business_key"]
    assert len(coalesced) == 1 and coalesced[0]["decision"] == "coalesced"
    green_rows = [item for item in stream["items"] if item["type"] == "pipeline_succeeded"]
    assert green_rows and green_rows[0]["decision"] == "coalesced"
    secret_rows = [
        item
        for item in stream["items"]
        if item["type"] == "issue_opened" and item["reason"] == "confidential"
    ]
    assert secret_rows and secret_rows[0]["event"]["title"] == ""
    assert secret_rows[0]["event"]["url"] == ""


def test_lead_message_carries_external_ref() -> None:
    event = {
        "entity_kind": "issue",
        "entity_number": 7,
        "title": "Broken",
        "url": "https://gitlab.example.com/g/p/-/issues/7",
        "actor": "dev",
    }
    summary = channels.event_summary(event, "issue_opened")
    assert summary["external_ref"] == event["url"]
    text = channels.lead_message("gitlab.issue_opened", 1, [summary], "lead")
    assert f"external_ref: {event['url']}" in text

@pytest.mark.asyncio
async def test_ack_fast_pending_then_drain_and_unmapped(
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
    app, client, project, _ = await make("factory", opted_in=True, people=True)
    binding = (await _link(client, project)).json()
    base = f"/v1/projects/{project}/factory/channels"
    await client.put(base + "/intake", json={"yaml": _live_yaml(), "confirm_multi_live": True})
    await _deliver(client, project, binding, _bot_mr(9))
    _drain(app, project)
    acked = await _deliver(client, project, binding, _pipeline(9))
    # Ack returned before any Lead forward; the row is durably pending.
    assert acked.json()["status"] == "accepted" and forwards == []
    stream = (await client.get(base + "/events?decision=pending")).json()
    assert len(stream["items"]) == 1
    _drain(app, project)
    assert len(forwards) == 1
    # Unknown GitLab event: stream-only dropped, never force-fit, no wake.
    unknown = {
        "object_kind": "deployment",
        "user": {"username": "dev"},
        "project": {"id": 42},
        "object_attributes": {"id": 5, "status": "failed"},
    }
    assert (await _deliver(client, project, binding, unknown)).json()["status"] == "accepted"
    _drain(app, project)
    stream = (await client.get(base + "/events")).json()
    unmapped = [item for item in stream["items"] if item["type"] == "unmapped_event"]
    assert unmapped and unmapped[0]["decision"] == "dropped"
    assert unmapped[0]["reason"] == "unmapped_event"
    assert len(forwards) == 1


def test_acl_fake_preset_and_cel_names(monkeypatch: pytest.MonkeyPatch) -> None:
    # A hand-built Factory event (fake preset) flows through gate + act with
    # no GitLab payload anywhere.
    rules = channels.parse_intake_yaml(_live_yaml())
    event = {
        "source": "fake",
        "type": "pipeline_failed",
        "entity_kind": "pipeline",
        "entity_number": 9,
        "actor": "dev",
        "tracked": True,
        "draft": False,
        "labels": [],
        "failed_jobs": ["unit"],
        "project_ref": "g/p",
        "branch": "feature",
        "commit": "a" * 40,
        "run_id": 1,
        "title": "Fix",
        "url": "https://example.com/mr/9",
    }
    outcome = channels.decide(rules, channels.cel_context(event, is_bot=False), None)
    assert outcome["decision"] == "routed" and outcome["rule"] == "factory-ci"
    sent: list[str] = []
    monkeypatch.setattr(
        gitlab_forwarding,
        "deliver_to_lead",
        lambda factory, project, text, stable_id, lead_deliver: (
            sent.append(text) or ("lead-session", None)
        ),
    )
    from types import SimpleNamespace

    result = gitlab_forwarding._act(
        SimpleNamespace(beta=None),
        SimpleNamespace(id="p1"),
        {},
        rule_name="factory-ci",
        action="lead_forward",
        instruction="Keep MRs green.",
        version=1,
        event=event,
        summaries=[channels.event_summary(event, "pipeline_failed")],
        stable_id="x",
        lead_deliver=None,
    )
    assert result["decision"] == "routed" and "failed jobs: unit" in sent[0]
    assert "object_attributes" not in sent[0] and "iid" not in sent[0]
    # Raw external names in when: are rejected; Factory names pass.
    for bad in ("object_attributes.iid == 1", "mr.iid == 1", "builds[0] == 'x'"):
        with pytest.raises(ValueError, match="unknown CEL"):
            channels.parse_intake_yaml(
                "version: 1\nintake:\n  gitlab:\n    pipeline_failed:\n"
                f'      do: lead\n      when: "{bad}"\n'
            )
    channels.parse_intake_yaml(
        "version: 1\nintake:\n  gitlab:\n    pipeline_failed:\n"
        '      do: lead\n      when: "mr.number == 9 && mr.tracked"\n'
    )


@pytest.mark.asyncio
async def test_enrichment_timeout_still_forwards(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    import httpx

    from omnigent.factory.beta import gitlab_api

    # Explicit bounded timeouts on every outbound GitLab call.
    assert gitlab_api.TIMEOUT.connect == 3.0 and gitlab_api.TIMEOUT.read == 5.0

    def handler(request: Any) -> Any:
        if request.url.path == "/api/v4/user":
            return httpx.Response(200, json={"username": "factory-bot"})
        raise httpx.ConnectTimeout("slow", request=request)

    monkeypatch.setattr(gitlab_api, "transport_factory", lambda: httpx.MockTransport(handler))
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
    await client.patch(
        f"/v1/projects/{project}/gitlab/links/{binding['id']}/service-account",
        json={"token": "glpat-test-token"},
    )
    await client.put(base + "/intake", json={"yaml": _live_yaml(), "confirm_multi_live": True})
    await _deliver(client, project, binding, _bot_mr(9))
    _drain(app, project)
    await _deliver(client, project, binding, _pipeline(9))
    _drain(app, project)
    assert len(forwards) == 1  # enrichment timed out, envelope still sent
    stream = (await client.get(base + "/events?decision=routed")).json()
    assert stream["items"] and stream["items"][0]["rule"] == "factory-ci"


@pytest.mark.asyncio
async def test_attempt_cap_escalates_and_success_resets(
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
    app, client, project, _ = await make("factory", opted_in=True, people=True)
    binding = (await _link(client, project)).json()
    base = f"/v1/projects/{project}/factory/channels"
    # Observe first: never counts, never escalates.
    await _deliver(client, project, binding, _bot_mr(9))
    _drain(app, project)
    for run in (1, 2, 3, 4):
        payload = _pipeline(9)
        payload["object_attributes"]["id"] = run
        payload["object_attributes"]["sha"] = str(run) * 40
        await _deliver(client, project, binding, payload)
        _drain(app, project)
    assert forwards == []
    await client.put(base + "/intake", json={"yaml": _live_yaml(), "confirm_multi_live": True})
    for run in (11, 12, 13):
        payload = _pipeline(9)
        payload["object_attributes"]["id"] = run
        payload["object_attributes"]["sha"] = str(run % 10) * 40
        await _deliver(client, project, binding, payload)
        _drain(app, project)
    stream = (await client.get(base + "/events")).json()
    assert len(forwards) == 3, [(i["type"], i["decision"], i["reason"]) for i in stream["items"]]
    payload = _pipeline(9)
    payload["object_attributes"]["id"] = 14
    payload["object_attributes"]["sha"] = "f" * 40
    await _deliver(client, project, binding, payload)
    _drain(app, project)
    assert len(forwards) == 3  # 4th failure escalates, no wake
    stream = (await client.get(base + "/events?decision=escalated")).json()
    assert len(stream["items"]) == 1
    row = stream["items"][0]
    assert row["reason"] == "attempt_cap"
    evidence = row["escalation"]
    assert evidence["cap"] == 3 and evidence["needs_you"] is True
    assert [attempt["run_id"] for attempt in evidence["attempts"]] == [11, 12, 13]
    assert all(attempt["failed_jobs"] == ["test"] for attempt in evidence["attempts"])
    # Pipeline success resets; next failure acts again.
    green = _pipeline(9, status="success")
    green["object_attributes"]["id"] = 15
    await _deliver(client, project, binding, green)
    _drain(app, project)
    payload = _pipeline(9)
    payload["object_attributes"]["id"] = 16
    payload["object_attributes"]["sha"] = "e" * 40
    await _deliver(client, project, binding, payload)
    _drain(app, project)
    assert len(forwards) == 4
    # Cap config validation.
    for bad in ("max_attempts: 0", "max_attempts: 11", "max_attempts: x"):
        resp = await client.put(base + "/intake", json={"yaml": _live_yaml(f"      {bad}\n")})
        assert resp.status_code == 400, bad


@pytest.mark.asyncio
async def test_small_batches_guardrail(make: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(gitlab_forwarding, "lead_available", lambda factory, project: True)
    app, client, project, _ = await make("factory", opted_in=True, people=True)
    binding = (await _link(client, project)).json()
    base = f"/v1/projects/{project}/factory/channels"
    two_live = channels.DEFAULT_YAML.replace("mode: observe", "mode: live")
    blocked = await client.put(base + "/intake", json={"yaml": two_live})
    assert blocked.status_code == 409
    assert "factory-ci" in blocked.text and "issue_opened" in blocked.text
    confirmed = await client.put(
        base + "/intake", json={"yaml": two_live, "confirm_multi_live": True}
    )
    assert confirmed.status_code == 200
    # Back to observe, record observe data for factory-ci, flip one rule.
    await client.put(base + "/intake", json={"yaml": channels.DEFAULT_YAML})
    await _deliver(client, project, binding, _bot_mr(9))
    _drain(app, project)
    await _deliver(client, project, binding, _pipeline(9))
    _drain(app, project)
    one_live = channels.DEFAULT_YAML.replace("mode: observe", "mode: live", 1)
    direct = await client.put(base + "/intake", json={"yaml": one_live})
    assert direct.status_code == 200, direct.text
    # One rule with zero observe decisions warns and needs confirm.
    await client.put(base + "/intake", json={"yaml": channels.DEFAULT_YAML})
    issue_live = (
        "version: 1\nintake:\n  gitlab:\n    issue_opened:\n      mode: live\n      do: lead\n"
    )
    warned = await client.put(base + "/intake", json={"yaml": issue_live})
    assert warned.status_code == 409 and "observe decisions: 0" in warned.text
    ok = await client.put(base + "/intake", json={"yaml": issue_live, "confirm_multi_live": True})
    assert ok.status_code == 200



@pytest.mark.asyncio
async def test_observe_default_has_zero_side_effects(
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
    app, client, project, _ = await make("factory", opted_in=True, people=True)
    binding = (await _link(client, project)).json()
    requests: list[Any] = []

    def handler(request: Any) -> Any:
        requests.append(request)
        raise AssertionError("observe must not call GitLab")

    import httpx

    monkeypatch.setattr(gitlab_api, "transport_factory", lambda: httpx.MockTransport(handler))
    issue = _issue(7)
    issue["labels"] = [{"title": "factory"}]
    await _deliver(client, project, binding, issue)
    await _deliver(client, project, binding, _pipeline(9))
    _drain(app, project)
    tickets = app.state.factory.tickets.list_tickets(project, limit=10)
    items = tickets.items if hasattr(tickets, "items") else tickets
    assert items == []
    assert forwards == []
    assert requests == []
    stream = (await client.get(f"/v1/projects/{project}/factory/channels/events")).json()
    decisions = {(item["type"], item["decision"], item["reason"]) for item in stream["items"]}
    assert ("issue_opened", "would_route", "mode_observe") in decisions
    # Untracked pipeline is recorded and dropped by the default when: clause.
    assert any(item["type"] == "pipeline_failed" for item in stream["items"])
    page = app.state.factory.beta.list_docs(project, channels.EVENT_KIND, limit=20)
    observe_rows = [doc.payload for doc in page.items if doc.payload.get("mode") == "observe"]
    assert observe_rows and all(row.get("suppress_legacy") is True for row in observe_rows)
    _drain(app, project)
    tickets = app.state.factory.tickets.list_tickets(project, limit=10)
    items = tickets.items if hasattr(tickets, "items") else tickets
    assert items == []
    assert forwards == []
    assert requests == []


@pytest.mark.asyncio
async def test_corrupt_stored_yaml_can_be_repaired(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    app, client, project, _ = await make("factory", opted_in=True, people=True)
    base = f"/v1/projects/{project}/factory/channels"
    saved = await client.put(base + "/intake", json={"yaml": channels.DEFAULT_YAML})
    assert saved.status_code == 200, saved.text
    real_parse = channels.parse_intake_yaml

    def accept_corrupt(text: str) -> dict[str, channels.Rule]:
        if text.startswith("version: 2"):
            return {}
        return real_parse(text)

    monkeypatch.setattr(channels, "parse_intake_yaml", accept_corrupt)
    corrupt = await client.put(base + "/intake", json={"yaml": "version: 2\nintake: {}\n"})
    assert corrupt.status_code == 200, corrupt.text
    monkeypatch.setattr(channels, "parse_intake_yaml", real_parse)
    loaded = await client.get(base + "/intake")
    assert loaded.status_code == 400
    stored = app.state.factory.project(project)
    assert channels.outbound_mode(stored) == "off"
    assert channels.budget_wakes_per_day(stored) is None
    repaired = await client.put(base + "/intake", json={"yaml": channels.DEFAULT_YAML})
    assert repaired.status_code == 200, repaired.text
    current = await client.get(base + "/intake")
    assert current.json()["yaml"] == channels.DEFAULT_YAML
    assert current.json()["has_previous"] is False


@pytest.mark.asyncio
async def test_confidential_pipeline_merge_request_is_skipped(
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
    app, client, project, _ = await make("factory", opted_in=True, people=True)
    binding = (await _link(client, project)).json()
    base = f"/v1/projects/{project}/factory/channels"
    await client.put(base + "/intake", json={"yaml": _live_yaml(), "confirm_multi_live": True})
    await _deliver(client, project, binding, _bot_mr(9))
    _drain(app, project)
    payload = _pipeline(9)
    payload["merge_request"]["confidential"] = True
    payload["merge_request"]["title"] = "Secret fix"
    await _deliver(client, project, binding, payload)
    _drain(app, project)
    assert forwards == []
    stream = (await client.get(base + "/events")).json()
    row = next(item for item in stream["items"] if item["type"] == "pipeline_failed")
    assert row["reason"] == "confidential"
    assert row["event"]["title"] == ""


def test_standard_webhooks_signature_verification() -> None:
    import base64
    import hashlib
    import hmac
    import time

    secret = "whsec_" + base64.b64encode(b"k" * 32).decode()
    body = b'{"object_kind":"issue"}'
    message_id = "msg_1"
    timestamp = str(int(time.time()))
    key = base64.b64decode(secret.removeprefix("whsec_"))
    digest = hmac.new(key, f"{message_id}.{timestamp}.".encode() + body, hashlib.sha256).digest()
    signature = "v1," + base64.b64encode(digest).decode()
    headers = {
        "webhook-signature": signature,
        "webhook-id": message_id,
        "webhook-timestamp": timestamp,
    }
    assert gitlab_forwarding.verify_delivery(secret, headers, body) is True
    other = "v1," + base64.b64encode(b"0" * 32).decode()
    headers_multi = {**headers, "webhook-signature": f"{other} {signature}"}
    assert gitlab_forwarding.verify_delivery(secret, headers_multi, body) is True
    assert gitlab_forwarding.verify_delivery(secret, headers, b'{"tampered":true}') is False
    expired = {**headers, "webhook-timestamp": str(int(time.time()) - 400)}
    expired_digest = hmac.new(
        key, f"{message_id}.{expired['webhook-timestamp']}.".encode() + body, hashlib.sha256
    ).digest()
    expired["webhook-signature"] = "v1," + base64.b64encode(expired_digest).decode()
    assert gitlab_forwarding.verify_delivery(secret, expired, body) is False
    assert gitlab_forwarding.verify_delivery("s3cret", {"x-gitlab-token": "s3cret"}, body) is True
    assert gitlab_forwarding.verify_delivery("s3cret", {"X-Gitlab-Token": "s3cret"}, body) is True
    assert gitlab_forwarding.verify_delivery("s3cret", {"x-gitlab-token": "nope!!"}, body) is False


def test_yaml_rejects_unknown_alias_duplicate_and_matches_tab() -> None:
    """Typos, alias collisions, duplicate names/keys and matches() all refuse."""

    def yaml_for(body: str) -> str:
        return f"version: 1\nintake:\n  gitlab:\n{body}"

    with pytest.raises(ValueError, match="unknown event"):
        channels.parse_intake_yaml(yaml_for("    pipeline_faild:\n      do: lead\n"))
    with pytest.raises(ValueError, match="duplicate rule for event"):
        channels.parse_intake_yaml(
            yaml_for(
                "    mr_opened:\n      do: lead\n    merge_request_opened:\n      do: lead\n"
            )
        )
    with pytest.raises(ValueError, match="duplicate rule name"):
        channels.parse_intake_yaml(
            yaml_for(
                "    issue_opened:\n      name: same\n      do: lead\n"
                "    mr_opened:\n      name: same\n      do: lead\n"
            )
        )
    with pytest.raises(ValueError, match="duplicate key"):
        channels.parse_intake_yaml(
            yaml_for("    issue_opened:\n      do: lead\n      do: ignore\n")
        )
    with pytest.raises(ValueError, match="duplicate key"):
        channels.parse_intake_yaml(
            "version: 1\nversion: 1\nintake:\n  gitlab:\n    issue_opened:\n      do: lead\n"
        )
    for when in ("mr.labels.matches\t('x')", "matches\n('x')", "matches ('x')"):
        with pytest.raises(ValueError, match="matches"):
            channels.parse_intake_yaml(
                yaml_for(f'    issue_opened:\n      do: lead\n      when: "{when}"\n')
            )
    # The merge_request_ alias alone still works and normalises.
    rules = channels.parse_intake_yaml(yaml_for("    merge_request_opened:\n      do: lead\n"))
    assert list(rules) == ["mr_opened"]
