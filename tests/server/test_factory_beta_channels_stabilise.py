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


def _forwards(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    forwards: list[str] = []
    monkeypatch.setattr(
        gitlab_forwarding,
        "deliver_to_lead",
        lambda factory, project, text, stable_id, lead_deliver: (
            forwards.append(text) or ("lead-session", None)
        ),
    )
    return forwards


@pytest.fixture(autouse=True)
def _public_dns(monkeypatch: pytest.MonkeyPatch) -> None:
    """Example hosts resolve public; SSRF checks fail closed on real DNS."""
    monkeypatch.setattr(
        "socket.getaddrinfo",
        lambda host, *a, **k: [(2, 1, 6, "", ("93.184.216.34", 443))],
    )
    monkeypatch.setenv("OMNIGENT_FACTORY_BASE_URL", "http://test")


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
    # Unlink while queued: binding kept but disabled, terminal, no wake.
    payload = _pipeline(9)
    payload["object_attributes"]["sha"] = "e" * 40
    payload["object_attributes"]["id"] = 777
    await _deliver(client, project, binding, payload)
    unlinked = await client.delete(f"/v1/projects/{project}/gitlab/links/{binding['id']}")
    assert unlinked.status_code == 200, unlinked.text
    assert unlinked.json()["disabled"] is True
    _drain(app, project)
    _drain(app, project)
    assert forwards == []
    stream = (await client.get(base + "/events")).json()
    gone = [i for i in stream["items"] if i["reason"] == "disabled"]
    assert gone and gone[0]["decision"] == "dropped"


@pytest.mark.asyncio
async def test_worker_rescans_registry_for_cross_replica_projects(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Periodic boot_scan lets a sibling replica discover newly registered projects."""
    import asyncio
    import contextlib

    from omnigent.factory.beta import gitlab_link

    app, _client, project, _ = await make("factory", opted_in=True, people=True)
    channels._registered_projects.clear()
    monkeypatch.setattr(gitlab_link, "WORKER_AUTOSTART", True)
    monkeypatch.setattr(gitlab_link, "WORKER_TICK_SECONDS", 0.01)
    monkeypatch.setattr(gitlab_link, "WORKER_RESCAN_SECONDS", 0.02)
    monkeypatch.setattr(gitlab_link, "_worker_task", None)
    task = gitlab_link.ensure_worker(app, app.state.factory, enabled=lambda: True)
    assert task is not None
    try:
        # Register after startup boot_scan so only the periodic rescan finds it.
        channels.register_project(project, app.state.factory.beta)
        channels._registered_projects.clear()
        for _ in range(50):
            if project in channels.registered_projects():
                break
            await asyncio.sleep(0.01)
        assert project in channels.registered_projects()
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        monkeypatch.setattr(gitlab_link, "_worker_task", None)


@pytest.mark.asyncio
async def test_worker_lead_is_local_tunnel_registry_parity(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Option B locality predicate matches drains_here() for host and runner tunnels."""
    import asyncio
    import contextlib

    from omnigent.factory.beta import gitlab_link

    async def capture_predicate(app: Any, project: str) -> Any:
        seen: list[Any] = []
        called = asyncio.Event()

        def fake_drain(
            factory: Any,
            proj: Any,
            binding_for: Any,
            lead_deliver: Any = None,
            lead_is_local: Any = None,
        ) -> int:
            seen.append(lead_is_local)
            called.set()
            return 0

        monkeypatch.setattr(gitlab_link, "drain_project", fake_drain)
        monkeypatch.setattr(gitlab_link, "WORKER_AUTOSTART", True)
        monkeypatch.setattr(gitlab_link, "WORKER_TICK_SECONDS", 0.01)
        monkeypatch.setattr(gitlab_link, "WORKER_RESCAN_SECONDS", 30.0)
        monkeypatch.setattr(gitlab_link, "_worker_task", None)
        gitlab_link._project_backoff.clear()
        gitlab_link._project_wake_seq.clear()
        channels._registered_projects.clear()
        channels._registered_projects.add(project)
        monkeypatch.setattr(channels, "boot_scan", lambda _store: [project])
        task = gitlab_link.ensure_worker(app, app.state.factory, enabled=lambda: True)
        assert task is not None
        try:
            await asyncio.wait_for(called.wait(), timeout=2.0)
            return seen[0]
        finally:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
            monkeypatch.setattr(gitlab_link, "_worker_task", None)
            gitlab_link._project_backoff.clear()
            gitlab_link._project_wake_seq.clear()

    app, _client, project, _ = await make("factory", opted_in=True, people=True)

    # No registries -> affinity disabled (None).
    monkeypatch.setattr(app.state, "host_registry", None, raising=False)
    monkeypatch.setattr(app.state, "tunnel_registry", None, raising=False)
    monkeypatch.setattr(app.state, "host_sharded", False, raising=False)
    assert await capture_predicate(app, project) is None

    # Runner-only tunnel_registry (no host_registry).
    tunnels = {"runner-local": object()}
    monkeypatch.setattr(app.state, "tunnel_registry", tunnels, raising=False)
    pred = await capture_predicate(app, project)
    assert pred is not None
    assert pred(None, "runner-local") is True
    assert pred("host-missing", "runner-local") is True
    assert pred("host-missing", "runner-remote") is False
    assert pred(None, None) is False

    # Both registries: host match OR runner match.
    hosts = {"host-local": object()}
    monkeypatch.setattr(app.state, "host_registry", hosts, raising=False)
    pred = await capture_predicate(app, project)
    assert pred is not None
    assert pred("host-local", None) is True
    assert pred("host-local", "runner-remote") is True
    assert pred("host-remote", "runner-local") is True
    assert pred("host-remote", "runner-remote") is False

    # Sharded deployments disable in-process locality checks.
    monkeypatch.setattr(app.state, "host_sharded", True, raising=False)
    assert await capture_predicate(app, project) is None


@pytest.mark.asyncio
async def test_worker_idle_backoff_and_webhook_wake_reset(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Idle projects step 2 -> 4 -> 8 -> 15 -> 30s and wake immediately on work or webhook."""
    import asyncio
    import contextlib

    from omnigent.factory.beta import gitlab_link

    # Verify default backoff curve directly.
    monkeypatch.setattr(gitlab_link, "WORKER_TICK_SECONDS", 2.0)
    monkeypatch.setattr(gitlab_link, "WORKER_BACKOFF_MAX_SECONDS", 30.0)
    assert [gitlab_link._backoff_interval(i) for i in range(6)] == [
        2.0,
        4.0,
        8.0,
        15.0,
        30.0,
        30.0,
    ]

    app, client, project, _ = await make("factory", opted_in=True, people=True)
    binding = await _setup_live(client, project, _live_yaml())
    clock = [100.0]
    drain_results = [0, 0, 0, 0, 0, 1, 0]
    drain_calls: list[float] = []
    tick_done = asyncio.Event()
    next_tick = asyncio.Event()
    original_sleep = asyncio.sleep

    async def fake_sleep(seconds: float) -> None:
        if seconds == gitlab_link.WORKER_TICK_SECONDS:
            tick_done.set()
            await next_tick.wait()
            next_tick.clear()
            return
        await original_sleep(seconds)

    def fake_drain(*args: Any, **kwargs: Any) -> int:
        drain_calls.append(clock[0])
        return drain_results.pop(0) if drain_results else 0

    async def run_one_tick() -> None:
        tick_done.clear()
        next_tick.set()
        await asyncio.wait_for(tick_done.wait(), timeout=2.0)

    monkeypatch.setattr(gitlab_link.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(gitlab_link.asyncio, "sleep", fake_sleep)
    monkeypatch.setattr(gitlab_link, "drain_project", fake_drain)
    monkeypatch.setattr(gitlab_link, "WORKER_AUTOSTART", True)
    monkeypatch.setattr(gitlab_link, "WORKER_RESCAN_SECONDS", 999.0)
    monkeypatch.setattr(gitlab_link, "_worker_task", None)
    gitlab_link._project_backoff.clear()
    gitlab_link._project_wake_seq.clear()
    channels._registered_projects.clear()
    channels._registered_projects.add(project)
    monkeypatch.setattr(channels, "boot_scan", lambda _store: [project])

    task = gitlab_link.ensure_worker(app, app.state.factory, enabled=lambda: True)
    assert task is not None
    try:
        # Poll 1 at t=100 -> 0 -> next_poll_at=104 (runs immediately on worker start)
        await asyncio.wait_for(tick_done.wait(), timeout=2.0)
        assert drain_calls == [100.0]
        assert gitlab_link._project_backoff[project] == (1, 104.0)

        # t=102 is before next_poll_at=104 -> skipped
        clock[0] = 102.0
        await run_one_tick()
        assert drain_calls == [100.0]

        # Advance through 4 -> 8 -> 15 -> 30s steps
        for t, expected_next in ((104.0, (2, 112.0)), (112.0, (3, 127.0)), (127.0, (4, 157.0))):
            clock[0] = t
            await run_one_tick()
            assert gitlab_link._project_backoff[project] == expected_next

        # Poll 5 at t=157 -> 0 -> capped at 30s
        clock[0] = 157.0
        await run_one_tick()
        assert gitlab_link._project_backoff[project] == (5, 187.0)

        # Incoming webhook clears backoff immediately so the next tick drains without waiting.
        await _deliver(client, project, binding, _pipeline(9))
        assert project not in gitlab_link._project_backoff
        clock[0] = 158.0
        await run_one_tick()
        assert drain_calls[-1] == 158.0
        # drain_results popped 1 -> backoff cleared (reset to 2s tick)
        assert project not in gitlab_link._project_backoff

        # Next empty drain starts stepping from 4s again (streak=1).
        clock[0] = 160.0
        await run_one_tick()
        assert gitlab_link._project_backoff[project] == (1, 164.0)
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        monkeypatch.setattr(gitlab_link, "_worker_task", None)
        gitlab_link._project_backoff.clear()
        gitlab_link._project_wake_seq.clear()


@pytest.mark.asyncio
async def test_wake_project_during_inflight_empty_drain_prevents_backoff(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A wake arriving while an empty drain is running must not re-arm backoff."""
    import asyncio
    import contextlib
    import threading

    from omnigent.factory.beta import gitlab_link

    app, _client, project, _ = await make("factory", opted_in=True, people=True)
    in_drain = threading.Event()
    release = threading.Event()
    tick_done = asyncio.Event()
    original_sleep = asyncio.sleep

    async def fake_sleep(seconds: float) -> None:
        if seconds == gitlab_link.WORKER_TICK_SECONDS:
            tick_done.set()
            await asyncio.Event().wait()
            return
        await original_sleep(seconds)

    def blocking_empty_drain(*args: Any, **kwargs: Any) -> int:
        in_drain.set()
        release.wait(timeout=2.0)
        return 0

    monkeypatch.setattr(gitlab_link.asyncio, "sleep", fake_sleep)
    monkeypatch.setattr(gitlab_link, "drain_project", blocking_empty_drain)
    monkeypatch.setattr(gitlab_link, "WORKER_AUTOSTART", True)
    monkeypatch.setattr(gitlab_link, "WORKER_TICK_SECONDS", 2.0)
    monkeypatch.setattr(gitlab_link, "WORKER_RESCAN_SECONDS", 999.0)
    monkeypatch.setattr(gitlab_link, "_worker_task", None)
    gitlab_link._project_backoff.clear()
    gitlab_link._project_wake_seq.clear()
    channels._registered_projects.clear()
    channels._registered_projects.add(project)
    monkeypatch.setattr(channels, "boot_scan", lambda _store: [project])

    task = gitlab_link.ensure_worker(app, app.state.factory, enabled=lambda: True)
    assert task is not None
    try:
        assert await asyncio.to_thread(in_drain.wait, 2.0)
        gitlab_link.wake_project(project)
        release.set()
        await asyncio.wait_for(tick_done.wait(), timeout=2.0)
        assert project not in gitlab_link._project_backoff
    finally:
        release.set()
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        monkeypatch.setattr(gitlab_link, "_worker_task", None)
        gitlab_link._project_backoff.clear()
        gitlab_link._project_wake_seq.clear()
