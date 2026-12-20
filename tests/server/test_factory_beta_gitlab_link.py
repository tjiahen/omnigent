"""GitLab link and observe-only intake journeys.

Guards claims, secrets, signing, dedupe and the observe stream. Nothing
acts on an event in this slice: no Lead forward, no ticket.
"""

from __future__ import annotations

import uuid
from typing import Any

import pytest

from omnigent.factory.beta import channels, gitlab_forwarding, gitlab_link
from omnigent.factory.share_provider import SqlProjectShareProvider
from omnigent.server.auth import LEVEL_MANAGE
from omnigent.stores.project_store.sqlalchemy_store import SqlAlchemyProjectStore
from tests.server.test_factory_beta import ALICE, BOB
from tests.server.test_factory_beta import make as make

BOB_HEADERS = {"X-Forwarded-Email": BOB}
# Tests drain explicitly; no worker races, no sleeps.
gitlab_link.WORKER_AUTOSTART = False


@pytest.fixture(autouse=True)
def _stub_gitlab_dns(monkeypatch: pytest.MonkeyPatch) -> None:
    """Resolve test hostnames to a public IP offline."""
    monkeypatch.setattr(gitlab_link, "resolve_host", lambda _host: ["93.184.216.34"])


def _drain(app: Any, project: str) -> int:
    factory = app.state.factory
    entity = factory.project(project)
    return gitlab_forwarding.drain_project(
        factory,
        entity,
        lambda binding_id: gitlab_link._binding(factory.beta, project, binding_id),
    )


LINK_BODY = {
    "instance_url": "https://gitlab.example.com",
    "gitlab_project_id": 42,
    "project_path": "group/project",
}


def _links(project: str) -> str:
    return f"/v1/projects/{project}/gitlab/links"


def _events(project: str) -> str:
    return f"/v1/projects/{project}/factory/channels/events"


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


def _pipeline(iid: int = 9, *, status: str = "failed", run_id: int = 555) -> dict[str, Any]:
    return {
        "object_kind": "pipeline",
        "user": {"username": "dev"},
        "project": {"id": 42},
        "object_attributes": {"id": run_id, "status": status, "sha": "a" * 40, "ref": "feature"},
        "merge_request": {
            "iid": iid,
            "title": "Fix",
            "url": f"https://gitlab.example.com/group/project/-/merge_requests/{iid}",
        },
        "builds": [{"name": "test", "status": "failed"}],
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
    return await client.post(
        f"/v1/projects/{project}/gitlab/webhooks/{binding['id']}",
        json=payload,
        headers={
            "X-Gitlab-Token": secret if secret is not None else binding["webhook_secret"],
            "X-Gitlab-Event-UUID": delivery or uuid.uuid4().hex,
        },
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
    assert binding["state"] == "starting"
    # Paste secret: shown once to the owner, Standard Webhooks form.
    assert binding["webhook_secret"].startswith("whsec_")
    assert binding["webhook_path"].endswith(f"/gitlab/webhooks/{binding['id']}")

    # Readers see sanitized metadata, never the secret.
    listed = (await client.get(_links(project), headers=BOB_HEADERS)).json()["data"]
    assert listed[0]["state"] == "starting"
    assert "webhook_secret" not in listed[0]

    # Linking again returns the same link; another project claiming it is 409.
    assert (await _link(client, project)).json()["id"] == binding["id"]
    other = (await client.post("/v1/projects", json={"name": "Other"})).json()["id"]
    from omnigent.factory.project_settings import SqlAlchemyFactorySettingsStore

    SqlAlchemyFactorySettingsStore(db_uri).update(
        other, actor_user_id=ALICE, changes={"enabled": True}
    )
    conflict = await _link(client, other)
    assert conflict.status_code == 409, conflict.text

    # Unlink frees the claim for the other project.
    assert (await client.delete(f"{_links(project)}/{binding['id']}")).json()["deleted"]
    assert (await _link(client, other)).status_code == 200


@pytest.mark.asyncio
async def test_webhook_queues_then_worker_records_observe_stream(make: Any) -> None:
    app, client, project, _ = await make("factory", opted_in=True, people=True)
    binding = (await _link(client, project)).json()

    bad = await _deliver(client, project, binding, _issue(), secret="wrong")
    assert bad.status_code == 403

    delivery = uuid.uuid4().hex
    first = await _deliver(client, project, binding, _issue(), delivery=delivery)
    assert first.status_code == 200, first.text
    assert first.json()["status"] == "accepted"  # ack-fast; work is queued
    # Delivery dedupe: same delivery id only bumps the duplicate count.
    duplicate = await _deliver(client, project, binding, _issue(), delivery=delivery)
    assert duplicate.json()["status"] == "duplicate"
    confidential = await _deliver(client, project, binding, _issue(8, confidential=True))
    assert confidential.json()["status"] == "accepted"
    # Business dedupe: same failed pipeline run + commit, fresh deliveries.
    assert (await _deliver(client, project, binding, _pipeline())).json()["status"] == "accepted"
    assert (await _deliver(client, project, binding, _pipeline())).json()["status"] == "accepted"

    # Queued, not yet recorded: pending rows are visible, nothing acted.
    stream = (await client.get(_events(project))).json()
    assert stream["observe_only"] is True
    assert {item["decision"] for item in stream["items"]} == {"pending"}

    assert _drain(app, project) == 4

    # The verified delivery activated the link.
    listed = (await client.get(_links(project))).json()["data"]
    assert listed[0]["state"] == "active" and listed[0]["last_delivery_at"]

    stream = (await client.get(_events(project))).json()
    by_type = {(item["type"], item["decision"]) for item in stream["items"]}
    assert ("issue_opened", "observed") in by_type
    assert ("issue_opened", "dropped") in by_type  # confidential
    assert ("pipeline_failed", "observed") in by_type
    assert ("pipeline_failed", "coalesced") in by_type  # business dedupe
    assert stream["dropped_count"] == 1
    assert all(item["mode"] == "observe" and item["state"] == "done" for item in stream["items"])
    issue = next(
        item
        for item in stream["items"]
        if item["decision"] == "observed" and item["type"] == "issue_opened"
    )
    assert issue["duplicate_count"] == 1
    assert issue["event"]["title"] == "Broken thing"
    dropped = next(item for item in stream["items"] if item["decision"] == "dropped")
    assert dropped["reason"] == "confidential"
    assert dropped["event"]["title"] == dropped["event"]["url"] == ""

    # Decision filter narrows the stream.
    filtered = (await client.get(_events(project), params={"decision": "observed"})).json()
    assert {item["decision"] for item in filtered["items"]} == {"observed"}

    # Observe-only: no ticket was created for any event.
    tickets = app.state.factory.tickets.list_tickets(project, limit=10)
    items = tickets.items if hasattr(tickets, "items") else tickets
    assert len(items) == 0


@pytest.mark.asyncio
async def test_restart_boot_scan_drains_pending_and_stale_claim(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = [1_800_000_000]
    monkeypatch.setattr(channels, "now_seconds", lambda: clock[0])
    app, client, project, _ = await make("factory", opted_in=True, people=True)
    binding = (await _link(client, project)).json()
    assert (await _deliver(client, project, binding, _issue())).json()["status"] == "accepted"
    assert (await _deliver(client, project, binding, _issue(9))).json()["status"] == "accepted"

    # Simulate a crash mid-drain: one row claimed, never finished, and the
    # in-process registry lost. Boot scan must find the project durably.
    store = app.state.factory.beta
    due = channels.due_events(store, project)
    assert channels.claim_processing(store, project, due[0]["key"]) is not None
    channels._registered_projects.discard(project)
    assert project in channels.boot_scan(store)

    # Before the stale window only the unclaimed row drains.
    assert _drain(app, project) == 1
    # After it, the stale claim is reclaimed and recorded exactly once.
    clock[0] += channels.STALE_PROCESSING_SECONDS + 1
    assert _drain(app, project) == 1
    stream = (await client.get(_events(project))).json()
    assert [item["decision"] for item in stream["items"]] == ["observed", "observed"]


@pytest.mark.asyncio
async def test_factory_off_routes_absent(make: Any) -> None:
    _app, client, project, _ = await make("", opted_in=False, people=True)
    assert (await client.get(_links(project))).status_code == 404
    assert (await _link(client, project)).status_code == 404
    assert (await client.get(_events(project))).status_code == 404
    webhook = await client.post(
        f"/v1/projects/{project}/gitlab/webhooks/{uuid.uuid4().hex}", json=_issue()
    )
    assert webhook.status_code == 404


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
    summary = channels.event_summary(event, event["type"])
    assert "SECRET" not in str(summary) and "Secret" not in str(summary)


def test_ssrf_instance_url_canonicalisation(monkeypatch: pytest.MonkeyPatch) -> None:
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
    monkeypatch.setattr(gitlab_link, "resolve_host", lambda _host: ["10.1.2.3"])
    with pytest.raises(Exception, match="private"):
        cleaned("https://sneaky.example.com")
    assert cleaned("https://sneaky.example.com", allow=True) == "https://sneaky.example.com"

    # Cloud metadata targets are refused unconditionally, even with allow_private_instance=True.
    for meta in (
        "https://metadata.google.internal",
        "https://metadata.google.internal.",
        "https://169.254.169.254",
        "https://[::ffff:169.254.169.254]",
        "https://[fd00:ec2::254]",
    ):
        with pytest.raises(Exception, match="metadata"):
            cleaned(meta, allow=True)
    monkeypatch.setattr(gitlab_link, "resolve_host", lambda _host: ["169.254.169.254"])
    with pytest.raises(Exception, match="metadata"):
        cleaned("https://sneaky.example.com", allow=True)

    # Unresolvable names fail closed, even with allow_private_instance=True.
    def _fail_dns(_host: str) -> list[str]:
        raise OSError("dns down")

    monkeypatch.setattr(gitlab_link, "resolve_host", _fail_dns)
    with pytest.raises(Exception, match="resolved"):
        cleaned("https://unknown.example.com", allow=True)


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


@pytest.mark.asyncio
async def test_webhook_rejects_missing_project_id_and_persists_private_flag(make: Any) -> None:
    app, client, project, _ = await make("factory", opted_in=True, people=True)
    binding = (
        await _link(
            client,
            project,
            instance_url="https://10.0.0.5",
            allow_private_instance=True,
        )
    ).json()
    stored = gitlab_link._binding(app.state.factory.beta, project, binding["id"])
    assert stored["allow_private_instance"] is True

    missing_project = _issue()
    del missing_project["project"]
    assert (await _deliver(client, project, binding, missing_project)).status_code == 403

    missing_id = _issue()
    missing_id["project"] = {}
    assert (await _deliver(client, project, binding, missing_id)).status_code == 403


@pytest.mark.asyncio
async def test_events_read_does_not_register_project_and_worker_respects_gate(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    app, client, project, _ = await make("factory", opted_in=True, people=True)
    channels._registered_projects.discard(project)
    assert (await client.get(_events(project))).status_code == 200
    assert project not in channels.registered_projects()

    from types import SimpleNamespace

    boot_calls: list[int] = []
    monkeypatch.setattr(channels, "boot_scan", lambda _store: boot_calls.append(1) or [])
    monkeypatch.setattr(gitlab_link, "WORKER_AUTOSTART", True)
    gate_open = False
    other_factory = SimpleNamespace(
        beta=app.state.factory.beta, may_be_enabled=lambda: True, beta_ready=lambda: True
    )
    try:
        assert gitlab_link.ensure_worker(app.state.factory, enabled=lambda: gate_open) is None
        # Subsequent webhook calls without enabled= must still obey the saved gate.
        assert gitlab_link.ensure_worker(app.state.factory) is None
        assert boot_calls == []
        gate_open = True
        task1 = gitlab_link.ensure_worker(app.state.factory)
        task2 = gitlab_link.ensure_worker(other_factory, enabled=lambda: True)  # type: ignore[arg-type]
        assert task1 is not None and task2 is not None and task1 is not task2
        assert getattr(app.state.factory, "_channel_worker_task", None) is task1
        assert getattr(other_factory, "_channel_worker_task", None) is task2
    finally:
        await gitlab_link.stop_worker(app.state.factory)
        await gitlab_link.stop_worker(other_factory)  # type: ignore[arg-type]
        monkeypatch.setattr(app.state.factory, "_channel_worker_enabled", None)
