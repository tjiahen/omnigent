"""Stabilise: restart drain, daily wake budget, revocation proof."""

from __future__ import annotations

from typing import Any

import pytest

from omnigent.factory.beta import channels, gitlab_api, gitlab_forwarding
from tests.server.test_factory_beta import make as make
from tests.server.test_factory_beta_channels import _bot_mr, _live_yaml
from tests.server.test_factory_beta_gitlab_link import (
    _deliver,
    _drain,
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


def _forwards(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    monkeypatch.setattr(gitlab_forwarding, "lead_available", lambda factory, project: True)
    forwards: list[str] = []
    monkeypatch.setattr(
        gitlab_forwarding,
        "deliver_to_lead",
        lambda factory, project, text, stable_id, lead_deliver: (
            forwards.append(text) or ("lead-session", None)
        ),
    )
    return forwards


async def _setup_live(client: Any, project: str, yaml_text: str) -> dict[str, Any]:
    binding = (await _link(client, project)).json()
    base = f"/v1/projects/{project}/factory/channels"
    saved = await client.put(
        base + "/intake", json={"yaml": yaml_text, "confirm_multi_live": True}
    )
    assert saved.status_code == 200, saved.text
    await _deliver(client, project, binding, _bot_mr(9))
    return binding


@pytest.mark.asyncio
async def test_boot_scan_drains_pending_after_restart(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    forwards = _forwards(monkeypatch)
    app, client, project, _ = await make("factory", opted_in=True, people=True)
    binding = await _setup_live(client, project, _live_yaml())
    await _deliver(client, project, binding, _pipeline(9))
    assert forwards == []  # queued only
    # Simulate restart: fresh in-process registry, boot scan finds project.
    channels._registered_projects.clear()
    found = channels.boot_scan(app.state.factory.beta)
    assert project in found
    assert channels.registered_projects() == [project]
    _drain(app, project)
    assert len(forwards) == 1
    _drain(app, project)
    assert len(forwards) == 1  # exactly once


@pytest.mark.asyncio
async def test_budget_cap_observe_free_and_next_day_reset(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    forwards = _forwards(monkeypatch)
    clock = [1_800_000_000]
    monkeypatch.setattr(channels, "now_seconds", lambda: clock[0])
    app, client, project, _ = await make("factory", opted_in=True, people=True)
    yaml_text = "budget: {wakes_per_day: 1}\n" + _live_yaml()
    binding = await _setup_live(client, project, yaml_text)
    base = f"/v1/projects/{project}/factory/channels"
    for sha in ("a" * 40, "b" * 40):
        payload = _pipeline(9)
        payload["object_attributes"]["sha"] = sha
        payload["object_attributes"]["id"] = 100 + len(sha)
        await _deliver(client, project, binding, payload)
        _drain(app, project)
    assert len(forwards) == 1
    stream = (await client.get(base + "/events")).json()
    capped = [i for i in stream["items"] if i["reason"] == "budget_exceeded"]
    assert capped and capped[0]["decision"] == "dropped"
    assert capped[0]["escalation"]["needs_you"] is True
    # Next day resets.
    clock[0] += 86_400
    payload = _pipeline(9)
    payload["object_attributes"]["sha"] = "c" * 40
    payload["object_attributes"]["id"] = 999
    await _deliver(client, project, binding, payload)
    _drain(app, project)
    assert len(forwards) == 2
    # Invalid bounds rejected.
    for bad in (
        "budget: {wakes_per_day: 0}\n",
        "budget: {wakes_per_day: 10001}\n",
        "budget: {bogus: 1}\n",
    ):
        with pytest.raises(ValueError):
            channels.parse_intake_yaml(bad + _live_yaml())


@pytest.mark.asyncio
async def test_revocation_flip_unlink_token_remove(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    forwards = _forwards(monkeypatch)
    app, client, project, _ = await make("factory", opted_in=True, people=True)
    binding = await _setup_live(client, project, _live_yaml())
    base = f"/v1/projects/{project}/factory/channels"
    # Flip live -> observe while queued: no wake.
    await _deliver(client, project, binding, _pipeline(9))
    observe = _live_yaml().replace("mode: live", "mode: observe")
    assert (await client.put(base + "/intake", json={"yaml": observe})).status_code == 200
    _drain(app, project)
    assert forwards == []
    stream = (await client.get(base + "/events")).json()
    assert any(i["decision"] == "would_route" for i in stream["items"])
    # Back to live, remove bot token while queued: revoked, no wake.
    assert (
        await client.put(base + "/intake", json={"yaml": _live_yaml(), "confirm_multi_live": True})
    ).status_code == 200
    payload = _pipeline(9)
    payload["object_attributes"]["sha"] = "d" * 40
    payload["object_attributes"]["id"] = 555
    await _deliver(client, project, binding, payload)
    removed = await client.delete(
        f"/v1/projects/{project}/gitlab/links/{binding['id']}/service-account"
    )
    assert removed.status_code == 200, removed.text
    _drain(app, project)
    assert forwards == []
    stream = (await client.get(base + "/events")).json()
    assert any(i["reason"] == "revoked" for i in stream["items"])
    # Unlink while queued: terminal binding_gone, no wake, no retry loop.
    payload = _pipeline(9)
    payload["object_attributes"]["sha"] = "e" * 40
    payload["object_attributes"]["id"] = 777
    await _deliver(client, project, binding, payload)
    unlinked = await client.delete(f"/v1/projects/{project}/gitlab/links/{binding['id']}")
    assert unlinked.status_code == 200, unlinked.text
    _drain(app, project)
    _drain(app, project)
    assert forwards == []
    stream = (await client.get(base + "/events")).json()
    gone = [i for i in stream["items"] if i["reason"] == "binding_gone"]
    assert gone and gone[0]["decision"] == "action_failed"
