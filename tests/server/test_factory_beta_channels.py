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
    monkeypatch.setenv("OMNIGENT_FACTORY_BASE_URL", "http://test")


def _context(event: dict[str, Any], *, is_bot: bool = False) -> dict[str, Any]:
    return channels.cel_context(event, is_bot=is_bot)


def test_yaml_validation() -> None:
    rules = channels.parse_intake_yaml(channels.DEFAULT_YAML)
    assert list(rules) == ["factory-ci", "work-item-to-lead"]
    assert rules["factory-ci"].id == "factory-ci"
    assert rules["factory-ci"].name == "factory-ci"
    assert rules["factory-ci"].source == "gitlab"
    assert rules["factory-ci"].event_type == "pipeline_failed"
    assert rules["factory-ci"].batch_window == 600
    assert rules["factory-ci"].mode == "observe"
    assert rules["factory-ci"].when == "mr.tracked && !mr.draft"
    assert rules["work-item-to-lead"].source == "gitlab"
    assert rules["work-item-to-lead"].event_type == "issue_opened"
    assert rules["work-item-to-lead"].batch_window == 600
    assert rules["work-item-to-lead"].mode == "observe"
    assert rules["work-item-to-lead"].when is None
    assert rules["work-item-to-lead"].action == "lead_forward"
    # Inline overrides on a built-in ID (empty entry, batch, multiline do, when: null).
    bare = channels.parse_intake_yaml("version: 1\nautomations:\n  factory-ci:\n")
    assert bare["factory-ci"].batch_window == 600
    assert bare["factory-ci"].when == "mr.tracked && !mr.draft"
    assert bare["factory-ci"].do == "Keep factory MRs green. Human merges."
    overridden = channels.parse_intake_yaml(
        "version: 1\nautomations:\n  factory-ci:\n"
        "    batch: immediate\n    when: null\n"
        "    do: |\n      Keep CI green.\n      Never merge.\n"
    )
    assert overridden["factory-ci"].batch_window is None
    assert overridden["factory-ci"].when is None
    assert overridden["factory-ci"].do == "Keep CI green.\nNever merge."
    batched = channels.parse_intake_yaml(
        "version: 1\nautomations:\n  factory-ci:\n    batch: {window: 5m, max: 3}\n"
    )
    assert batched["factory-ci"].batch_window == 300
    assert batched["factory-ci"].batch_max == 3
    # Empty automations disables all intake.
    assert channels.parse_intake_yaml("version: 1\nautomations: {}\n") == {}
    with pytest.raises(
        ValueError, match=r"do: ticket is not supported.*external_ref.*Lead decides"
    ):
        channels.parse_intake_yaml(
            "version: 1\nautomations:\n  work-item-to-lead:\n    do: ticket\n"
        )
    for bad in (
        "version: 2\nautomations: {}",
        "version: 1\nintake: {gitlab: {}}",
        "version: 1\nautomations: {factory-ci: {bogus: 1}}",
        "version: 1\nautomations: {factory-ci: {mode: auto}}",
        "version: 1\nautomations: {custom-rule: {mode: observe, do: lead}}",
        "version: 1\nautomations: {custom-rule: {on: gitlab/issue_opened, mode: observe}}",
        "version: 1\nautomations: {custom-rule: {on: pipeline_failed, do: lead}}",
        "version: 1\nautomations: {custom-rule: {on: slack/mention, do: lead}}",
        "version: 1\nautomations: {custom-rule: {on: gitlab/nope, do: lead}}",
        "version: 1\nautomations: {'Bad ID': {on: gitlab/issue_opened, do: lead}}",
        "version: 1\nautomations: {factory-ci: {when: 'mr.'}}",
        "not: [valid",
        "version: 1\nautomations: {factory-ci: {batch: 5x}}",
        "version: 1\nautomations: {factory-ci: {batch: 25h}}",
        "version: 1\nautomations: {factory-ci: {batch: {window: 5m, max: 101}}}",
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
    assert outcome["decision"] == "would_batch"
    assert outcome["reason"] == "batch_600s"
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
    assert channels.decide(rules, _context(issue), None)["decision"] == "would_batch"
    assert channels.decide(rules, _context(issue), None)["reason"] == "batch_600s"
    assert channels.decide(rules, _context(issue), "confidential")["reason"] == "confidential"
    assert channels.decide(rules, _context(issue), "bot_event")["decision"] == "dropped"
    green = {**tracked, "status": "success", "type": "pipeline_succeeded"}
    assert channels.decide(rules, _context(green), None)["decision"] == "coalesced"
    # CEL that compiles against the sample but fails on a real context fails closed.
    rules = channels.parse_intake_yaml(
        "version: 1\nautomations:\n  work-item-to-lead:\n"
        "    when: \"issue.labels[0] == 'factory'\"\n"
    )
    no_labels = {**issue, "labels": []}
    outcome = channels.decide(rules, _context(no_labels), None)
    # Fail closed: a CEL error drops, never routes (mutant M4 survivor).
    assert outcome["decision"] == "dropped"
    assert outcome["reason"] == "cel_error"


@pytest.mark.asyncio
async def test_observe_stream_and_intake_api(make: Any, monkeypatch: pytest.MonkeyPatch) -> None:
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

    invalid = await client.put(base + "/intake", json={"yaml": "version: 2\nautomations: {}"})
    assert invalid.status_code == 400

    live_yaml = channels.DEFAULT_YAML.replace(
        "mode: observe", "mode: live\n    batch: immediate", 1
    )
    saved = await client.put(
        base + "/intake", json={"yaml": live_yaml, "confirm_multi_live": True}
    )
    assert saved.status_code == 200, saved.text
    assert saved.json()["version"] == 1

    # Bot MR tracks, red pipeline would route; observe creates no extra ticket
    # beyond the tracking ticket, and no Lead wake is attempted.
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
    indented = "\n".join(
        f"    {line.lstrip()}" if line.strip() else "" for line in extra.splitlines()
    )
    if indented:
        indented += "\n"
    default_batch = "" if "batch:" in extra else "    batch: immediate\n"
    return (
        "version: 1\nautomations:\n  factory-ci:\n"
        "    mode: live\n"
        + default_batch
        + indented
        + "    do: |\n      Keep factory MRs green. Human merges.\n"
    )


@pytest.mark.asyncio
async def test_live_lead_cel_false_and_lead_failure(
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
    base = f"/v1/projects/{project}/factory/channels"

    lead_yaml = (
        "version: 1\nautomations:\n  work-item-to-lead:\n    mode: live\n"
        "    batch: immediate\n"
        "    when: \"'factory' in issue.labels\"\n    do: lead\n"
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
        "version: 1\nautomations:\n  factory-ci:\n    do: Keep factory MRs green. Human merges.\n"
    )
    rule = rules["factory-ci"]
    assert (
        rule.mode == "observe"
        and rule.when == "mr.tracked && !mr.draft"
        and rule.batch_window == 600
    )
    assert rule.id == "factory-ci" and rule.name == "factory-ci" and rule.action == "lead_forward"
    with pytest.raises(ValueError, match="templating"):
        channels.parse_intake_yaml(
            "version: 1\nautomations:\n  factory-ci:\n    do: 'Fix MR {{mr.iid}}'\n"
        )
    # Missing required mapped field fails closed, no forward.
    context = _context(
        {
            "source": "gitlab",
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
    with pytest.raises(ValueError, match=r"bogus \(line 4\)"):
        channels.parse_intake_yaml(
            "version: 1\nautomations:\n  factory-ci:\n    bogus: 1\n    do: lead\n"
        )


@pytest.mark.asyncio
async def test_idempotency_and_defined_away_errors(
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
        "source": "gitlab",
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
                f'version: 1\nautomations:\n  factory-ci:\n    when: "{bad}"\n'
            )
    channels.parse_intake_yaml(
        'version: 1\nautomations:\n  factory-ci:\n    when: "mr.number == 9 && mr.tracked"\n'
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
    app, client, project, _ = await make("factory", opted_in=True, people=True)
    binding = (await _link(client, project)).json()
    base = f"/v1/projects/{project}/factory/channels"
    two_live = channels.DEFAULT_YAML.replace("mode: observe", "mode: live")
    blocked = await client.put(base + "/intake", json={"yaml": two_live})
    assert blocked.status_code == 409
    assert "factory-ci" in blocked.text and "work-item-to-lead" in blocked.text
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
    issue_live = "version: 1\nautomations:\n  work-item-to-lead:\n    mode: live\n"
    warned = await client.put(base + "/intake", json={"yaml": issue_live})
    assert warned.status_code == 409 and "observe decisions: 0" in warned.text
    ok = await client.put(base + "/intake", json={"yaml": issue_live, "confirm_multi_live": True})
    assert ok.status_code == 200



@pytest.mark.asyncio
async def test_observe_default_has_zero_side_effects(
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
    assert ("issue_opened", "would_batch", "batch_600s") in decisions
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
    """Typos, unknown sources, duplicate keys and matches() all refuse."""

    def yaml_for(body: str) -> str:
        return f"version: 1\nautomations:\n{body}"

    with pytest.raises(ValueError, match="unknown event"):
        channels.parse_intake_yaml(
            yaml_for("  my-ci:\n    on: gitlab/pipeline_faild\n    do: lead\n")
        )
    with pytest.raises(ValueError, match="duplicate key"):
        channels.parse_intake_yaml(
            yaml_for("  work-item-to-lead:\n    do: lead\n    do: ignore\n")
        )
    with pytest.raises(ValueError, match="duplicate key"):
        channels.parse_intake_yaml(
            "version: 1\nversion: 1\nautomations:\n  work-item-to-lead:\n    do: lead\n"
        )
    for when in ("mr.labels.matches\t('x')", "matches\n('x')", "matches ('x')"):
        with pytest.raises(ValueError, match="matches"):
            channels.parse_intake_yaml(yaml_for(f'  work-item-to-lead:\n    when: "{when}"\n'))
    with pytest.raises(ValueError, match="version must be 1"):
        channels.parse_intake_yaml(
            "version: true\nautomations:\n  work-item-to-lead:\n    do: lead\n"
        )
    # The merge_request_ alias in on: still normalises to mr_.
    rules = channels.parse_intake_yaml(
        yaml_for("  mr-triage:\n    on: gitlab/merge_request_opened\n    do: lead\n")
    )
    assert list(rules) == ["mr-triage"]
    assert rules["mr-triage"].event_type == "mr_opened"
    assert rules["mr-triage"].source == "gitlab"
    assert rules["mr-triage"].batch_window == 600


@pytest.mark.asyncio
async def test_multi_automation_fanout_dedupe_kill_switch_and_test_endpoint(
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
    base = f"/v1/projects/{project}/factory/channels"

    # Two automations on gitlab/pipeline_failed: factory-ci live, renovate-ci observe.
    fanout_yaml = (
        "version: 1\n"
        "automations:\n"
        "  factory-ci:\n"
        "    mode: live\n"
        "    batch: immediate\n"
        "  renovate-ci:\n"
        "    on: gitlab/pipeline_failed\n"
        "    when: \"actor.username == 'renovate-bot'\"\n"
        "    mode: observe\n"
        "    batch: immediate\n"
        "    do: Fix mechanical Renovate CI failures.\n"
    )
    saved = await client.put(
        base + "/intake", json={"yaml": fanout_yaml, "confirm_multi_live": True}
    )
    assert saved.status_code == 200, saved.text
    await _deliver(client, project, binding, _bot_mr(9))
    _drain(app, project)

    payload = _pipeline(9)
    payload["object_attributes"]["id"] = 501
    payload["user"]["username"] = "renovate-bot"
    await _deliver(client, project, binding, payload)
    _drain(app, project)

    assert len(forwards) == 1
    assert "factory-ci" in forwards[0]
    stream = (await client.get(base + "/events")).json()["items"]
    red = {i["rule"]: i for i in stream if i["type"] == "pipeline_failed"}
    assert set(red) == {"factory-ci", "renovate-ci"}
    assert red["factory-ci"]["decision"] == "routed"
    assert red["renovate-ci"]["decision"] == "would_route"
    # Verify fan-out sibling row in store carries parent_event_key without altering _event_view.
    stored_docs = app.state.factory.beta.list_docs(project, channels.EVENT_KIND, limit=50).items
    sibling_docs = [
        d.payload
        for d in stored_docs
        if d.payload.get("rule") == "renovate-ci" and d.payload.get("type") == "pipeline_failed"
    ]
    assert sibling_docs and sibling_docs[0].get("parent_event_key") is not None

    # POST /intake/test reports both matching automations for one event.
    tested = await client.post(base + "/intake/test", json={"yaml": fanout_yaml})
    assert tested.status_code == 200, tested.text
    p501 = [
        r
        for r in tested.json()["results"]
        if r["type"] == "pipeline_failed" and r["rule"] in ("factory-ci", "renovate-ci")
    ]
    assert {r["rule"] for r in p501} == {"factory-ci", "renovate-ci"}

    # Two live automations on the same (pipeline_id, sha) have independent dedupe claims.
    both_live = fanout_yaml.replace("mode: observe", "mode: live")
    assert (
        await client.put(base + "/intake", json={"yaml": both_live, "confirm_multi_live": True})
    ).status_code == 200
    payload2 = _pipeline(9)
    payload2["object_attributes"]["id"] = 502
    payload2["object_attributes"]["sha"] = "c" * 40
    payload2["user"]["username"] = "renovate-bot"
    await _deliver(client, project, binding, payload2)
    _drain(app, project)
    assert len(forwards) == 3  # both factory-ci and renovate-ci acted once
    # Duplicate (pipeline_id, sha) with a fresh delivery UUID coalesces both independently.
    await _deliver(client, project, binding, payload2)
    _drain(app, project)
    assert len(forwards) == 3
    stream = (await client.get(base + "/events")).json()["items"]
    coalesced = [i for i in stream if i["reason"] == "duplicate_business_key"]
    assert {i["rule"] for i in coalesced} == {"factory-ci", "renovate-ci"}

    # Independent kill-switch: batch renovate-ci while live, pause it, factory-ci still fires.
    clock = [1_800_000_000]
    monkeypatch.setattr(channels, "now_seconds", lambda: clock[0])
    batched_renovate = (
        "version: 1\n"
        "automations:\n"
        "  factory-ci:\n"
        "    mode: live\n"
        "    batch: immediate\n"
        "  renovate-ci:\n"
        "    on: gitlab/pipeline_failed\n"
        "    when: \"actor.username == 'renovate-bot'\"\n"
        "    mode: live\n"
        "    batch: 5m\n"
        "    do: Fix mechanical Renovate CI failures.\n"
    )
    assert (
        await client.put(
            base + "/intake", json={"yaml": batched_renovate, "confirm_multi_live": True}
        )
    ).status_code == 200
    payload3 = _pipeline(9)
    payload3["object_attributes"]["id"] = 503
    payload3["object_attributes"]["sha"] = "d" * 40
    payload3["user"]["username"] = "renovate-bot"
    await _deliver(client, project, binding, payload3)
    _drain(app, project)
    assert len(forwards) == 4  # factory-ci fired immediately; renovate-ci is batched
    # Pause renovate-ci only; factory-ci remains live.
    paused_renovate = batched_renovate.replace(
        "when: \"actor.username == 'renovate-bot'\"\n    mode: live",
        "when: \"actor.username == 'renovate-bot'\"\n    mode: observe",
    )
    assert (await client.put(base + "/intake", json={"yaml": paused_renovate})).status_code == 200
    clock[0] += 301
    _drain(app, project)
    assert len(forwards) == 4  # queued renovate-ci batch was suppressed by observe flip
    stream = (await client.get(base + "/events")).json()["items"]
    suppressed = [
        i for i in stream if i["rule"] == "renovate-ci" and i["reason"] == "suppressed_by_mode"
    ]
    assert suppressed and suppressed[0]["decision"] == "dropped"


def test_register_project_refreshes_registry_ttl_daily(monkeypatch: pytest.MonkeyPatch) -> None:
    from types import SimpleNamespace

    clock = [1_800_000_000]
    monkeypatch.setattr(channels, "now_seconds", lambda: clock[0])
    docs: dict[str, dict[str, Any]] = {}
    writes: list[dict[str, Any]] = []

    class _RegistryStore:
        def get_doc(self, scope: str, kind: str, key: str) -> Any:
            payload = docs.get(key)
            return SimpleNamespace(payload=dict(payload)) if payload is not None else None

        def put_doc(self, scope: str, kind: str, key: str, payload: dict[str, Any]) -> bool:
            assert kind == channels.REGISTRY_KIND
            docs[key] = dict(payload)
            writes.append(dict(payload))
            return True

    store = _RegistryStore()
    pid = "proj-ttl-test"
    key = channels._hash(pid)
    # Legacy row without last_seen_at gets refreshed immediately.
    docs[key] = {"v": 1, "project_id": pid}
    channels.register_project(pid, store)
    assert len(writes) == 1 and writes[0]["last_seen_at"] == 1_800_000_000
    # Within 1 day: no redundant write.
    clock[0] += channels.REGISTRY_REFRESH_SECONDS - 1
    channels.register_project(pid, store)
    assert len(writes) == 1
    # At/past 1 day: put_doc runs again to reset expires_day.
    clock[0] += 1
    channels.register_project(pid, store)
    assert len(writes) == 2 and writes[1]["last_seen_at"] == 1_800_086_400
    channels._registered_projects.discard(pid)


@pytest.mark.asyncio
async def test_lead_only_host_affinity_defers_without_stalling_observe_or_spending_attempts(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    from types import SimpleNamespace

    from omnigent.factory.beta import gitlab_link

    clock = [1_800_000_000]
    monkeypatch.setattr(channels, "now_seconds", lambda: clock[0])
    delivered: list[str] = []
    monkeypatch.setattr(
        gitlab_forwarding,
        "deliver_to_lead",
        lambda factory, project, text, stable_id, lead_deliver: (
            delivered.append(stable_id) or ("lead-session", None)
        ),
    )

    app, client, project, _ = await make("factory", opted_in=True, people=True)
    binding = (await _link(client, project)).json()
    base = f"/v1/projects/{project}/factory/channels"
    factory = app.state.factory
    lead_session = SimpleNamespace(id="lead-session", host_id="host-a")
    monkeypatch.setattr(gitlab_forwarding, "project_router", lambda f, p: "lead")
    monkeypatch.setattr(factory, "live_identity_session", lambda p, i: lead_session)

    def drain_as(local_host: str) -> int:
        return gitlab_forwarding.drain_project(
            factory,
            factory.project(project),
            lambda bid: gitlab_link._binding(factory.beta, project, bid),
            lead_deliver=lambda sid, text, stable_id: True,
            lead_is_local=lambda host_id, runner_id: host_id == local_host,
        )

    # 1. Observe event completes immediately on a non-owner replica.
    await _deliver(client, project, binding, _issue(1))
    drain_as("host-b")
    stream = (await client.get(base + "/events")).json()["items"]
    obs = [item for item in stream if item["entity_key"].endswith(":1")]
    assert obs and obs[0]["decision"] == "would_batch" and obs[0]["state"] == "done"
    assert not delivered

    # 2. Live immediate Lead event defers on non-owner without spending an attempt,
    #    skips claiming on repeat ticks, and delivers immediately on the owner replica.
    live_immediate = (
        "version: 1\nautomations:\n  work-item-to-lead:\n    mode: live\n"
        "    batch: immediate\n    do: lead\n"
    )
    assert (
        await client.put(
            base + "/intake", json={"yaml": live_immediate, "confirm_multi_live": True}
        )
    ).status_code == 200
    await _deliver(client, project, binding, _issue(2))
    drain_as("host-b")
    stream = (await client.get(base + "/events")).json()["items"]
    ev2 = next(item for item in stream if item["entity_key"].endswith(":2"))
    assert ev2["state"] == "pending" and ev2["attempts"] == 0
    raw_ev2 = next(
        item
        for item in channels._all_events(factory.beta, project)
        if item["entity_key"].endswith(":2")
    )
    assert raw_ev2["remote_wait_since"] == clock[0]
    assert not delivered

    claims: list[str] = []
    real_claim = channels.claim_processing

    def spy_claim(store: Any, pid: str, key: str) -> Any:
        claims.append(key)
        return real_claim(store, pid, key)

    monkeypatch.setattr(channels, "claim_processing", spy_claim)
    clock[0] += 5
    drain_as("host-b")
    assert claims == [] and not delivered

    drain_as("host-a")
    assert len(delivered) == 1
    stream = (await client.get(base + "/events")).json()["items"]
    ev2 = next(item for item in stream if item["entity_key"].endswith(":2"))
    assert ev2["decision"] == "routed" and ev2["state"] == "done" and ev2["attempts"] == 1

    # 3. Fallback: if the owner never picks it up, non-owner delivers after 30s.
    await _deliver(client, project, binding, _issue(3))
    drain_as("host-b")
    assert len(delivered) == 1
    clock[0] += channels.REMOTE_HOST_FALLBACK_SECONDS
    drain_as("host-b")
    assert len(delivered) == 2

    # 4. Batched live Lead event defers on non-owner without spending an attempt
    #    and flushes immediately on the owner replica.
    live_batched = (
        "version: 1\nautomations:\n  work-item-to-lead:\n    mode: live\n"
        "    batch: 10s\n    do: lead\n"
    )
    assert (
        await client.put(base + "/intake", json={"yaml": live_batched, "confirm_multi_live": True})
    ).status_code == 200
    await _deliver(client, project, binding, _issue(4))
    drain_as("host-b")  # joins batch (flush_at = now + 10)
    batch_claims: list[str] = []
    real_batch_claim = channels.claim_batch_flush

    def spy_batch_claim(store: Any, pid: str, key: str, **kwargs: Any) -> Any:
        batch_claims.append(key)
        return real_batch_claim(store, pid, key, **kwargs)

    monkeypatch.setattr(channels, "claim_batch_flush", spy_batch_claim)
    clock[0] += 11
    drain_as("host-b")  # due, non-owner skips without claiming
    assert batch_claims == [] and len(delivered) == 2
    drain_as("host-a")  # owner flushes immediately
    assert len(delivered) == 3
    stream = (await client.get(base + "/events")).json()["items"]
    ev4 = next(item for item in stream if item["entity_key"].endswith(":4"))
    assert ev4["decision"] == "routed" and ev4["state"] == "done"


@pytest.mark.asyncio
async def test_lead_runner_only_locality_and_due_events_skip_remote_deferred(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    from types import SimpleNamespace

    from omnigent.factory.beta import gitlab_link

    clock = [1_800_000_000]
    monkeypatch.setattr(channels, "now_seconds", lambda: clock[0])
    delivered: list[str] = []
    monkeypatch.setattr(
        gitlab_forwarding,
        "deliver_to_lead",
        lambda factory, project, text, stable_id, lead_deliver: (
            delivered.append(stable_id) or ("lead-session", None)
        ),
    )

    app, client, project, _ = await make("factory", opted_in=True, people=True)
    binding = (await _link(client, project)).json()
    base = f"/v1/projects/{project}/factory/channels"
    factory = app.state.factory
    live_immediate = (
        "version: 1\nautomations:\n  work-item-to-lead:\n    mode: live\n"
        "    batch: immediate\n    do: lead\n"
    )
    assert (
        await client.put(
            base + "/intake", json={"yaml": live_immediate, "confirm_multi_live": True}
        )
    ).status_code == 200

    # (a) Runner-only locality: host_id=None (or missing from host_registry)
    #     with runner_id present in tunnel_registry delivers immediately.
    local_hosts: set[str] = set()
    local_runners = {"runner-1"}
    lead_session = SimpleNamespace(id="lead-session", host_id=None, runner_id="runner-1")
    monkeypatch.setattr(gitlab_forwarding, "project_router", lambda f, p: "lead")
    monkeypatch.setattr(factory, "live_identity_session", lambda p, i: lead_session)

    def lead_is_local(host_id: str | None, runner_id: str | None) -> bool:
        return bool(host_id and host_id in local_hosts) or bool(
            runner_id and runner_id in local_runners
        )

    await _deliver(client, project, binding, _issue(1))
    assert (
        gitlab_forwarding.drain_project(
            factory,
            factory.project(project),
            lambda bid: gitlab_link._binding(factory.beta, project, bid),
            lead_deliver=lambda sid, text, stable_id: True,
            lead_is_local=lead_is_local,
        )
        == 1
    )
    assert len(delivered) == 1

    # Also covers host_id set to an unregistered host while runner_id is local.
    lead_session.host_id = "host-missing"
    await _deliver(client, project, binding, _issue(2))
    assert (
        gitlab_forwarding.drain_project(
            factory,
            factory.project(project),
            lambda bid: gitlab_link._binding(factory.beta, project, bid),
            lead_deliver=lambda sid, text, stable_id: True,
            lead_is_local=lead_is_local,
        )
        == 1
    )
    assert len(delivered) == 2

    # (b) Head-of-line cap: 200 deferred live Lead events must not starve a
    #     newer observe event behind them on a non-owner replica.
    lead_session.host_id = "host-remote"
    lead_session.runner_id = None
    channels.ensure_index(factory.beta, project)
    deferred_keys: list[str] = []
    # Seed 200 rows instantaneously without tripping the per-pod burst limiter.
    with monkeypatch.context() as seed_patch:
        seed_patch.setattr(factory.beta, "_take_write", lambda *a, **k: None)
        for index in range(channels.DUE_PAGE):
            key = channels._hash(f"deferred-lead-{index}")
            deferred_keys.append(key)
            payload = {
                "v": 1,
                "state": "pending",
                "mode": "live",
                "gate_decision": "routed",
                "decision": "routed",
                "remote_wait_since": clock[0],
                "next_retry_at": clock[0],
                "created_at": clock[0] - 1000 + index,
                "seq": index,
                "attempts": 0,
                "external_id": f"deferred-{index}",
                "binding_id": binding["id"],
                "source": "gitlab",
                "type": "issue_opened",
                "entity_key": f"gitlab:issue:deferred-{index}",
            }
            factory.beta.put_doc(project, channels.EVENT_KIND, key, payload)
            assert channels._sync_event_index(factory.beta, project, key, payload)

    # Without skip_remote_deferred, the 200 deferred rows fill the entire DUE_PAGE.
    assert len(channels.due_events(factory.beta, project)) == channels.DUE_PAGE

    observe_yaml = (
        "version: 1\nautomations:\n  work-item-to-lead:\n    mode: observe\n"
        "    batch: immediate\n    do: lead\n"
    )
    assert (await client.put(base + "/intake", json={"yaml": observe_yaml})).status_code == 200
    await _deliver(client, project, binding, _issue(201))

    skipped = channels.due_events(factory.beta, project, skip_remote_deferred=True)
    assert len(skipped) == 1
    assert skipped[0]["entity_key"].endswith(":201")

    processed = gitlab_forwarding.drain_project(
        factory,
        factory.project(project),
        lambda bid: gitlab_link._binding(factory.beta, project, bid),
        lead_deliver=lambda sid, text, stable_id: True,
        lead_is_local=lead_is_local,
    )
    assert processed == 1
    assert len(delivered) == 2

    stream = (await client.get(base + "/events")).json()["items"]
    obs = next(item for item in stream if item["entity_key"].endswith(":201"))
    assert obs["state"] == "done" and obs["decision"] == "would_route"

    # All 200 deferred live Lead rows remain pending with attempts=0 and stay indexed.
    remaining = channels.due_events(factory.beta, project)
    assert len(remaining) == channels.DUE_PAGE
    remaining_by_key = {item["key"]: item for item in remaining}
    assert set(deferred_keys) == set(remaining_by_key)
    for key in deferred_keys:
        assert remaining_by_key[key]["state"] == "pending"
        assert remaining_by_key[key]["attempts"] == 0
