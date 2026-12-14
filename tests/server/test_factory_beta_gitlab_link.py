"""GitLab link and webhook journeys guard claims, secrets and event mapping."""

from __future__ import annotations

import uuid
from typing import Any

import pytest

from omnigent.factory.beta import gitlab_forwarding
from omnigent.factory.share_provider import SqlProjectShareProvider
from omnigent.server.auth import LEVEL_MANAGE
from omnigent.stores.project_store.sqlalchemy_store import SqlAlchemyProjectStore
from tests.server.test_factory_beta import ALICE, BOB
from tests.server.test_factory_beta import make as make

BOB_HEADERS = {"X-Forwarded-Email": BOB}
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
    assert binding["state"] == "starting" and binding["webhook_secret"]
    assert binding["policy"]["pipeline_failed"] is True
    assert binding["policy"]["notes"] is False

    # Readers see sanitized metadata, never the secret or policy.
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

    # Repair rotates the secret and returns to starting; unlink frees the claim.
    repaired = (await client.post(f"{_links(project)}/{binding['id']}/repair")).json()
    assert repaired["webhook_secret"] != binding["webhook_secret"]
    assert repaired["state"] == "starting"
    assert (await client.delete(f"{_links(project)}/{binding['id']}")).json()["deleted"]
    assert (await _link(client, other)).status_code == 200


@pytest.mark.asyncio
async def test_webhook_creates_one_ticket_and_hard_rules_hold(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(gitlab_forwarding, "lead_available", lambda factory, project: True)
    app, client, project, _ = await make("factory", opted_in=True, people=True)
    binding = (await _link(client, project)).json()

    bad = await _deliver(client, project, binding, _issue(), secret="wrong")
    assert bad.status_code == 403

    delivery = uuid.uuid4().hex
    first = await _deliver(client, project, binding, _issue(), delivery=delivery)
    assert first.status_code == 200, first.text
    assert first.json()["created"] is True
    ticket_id = first.json()["ticket_id"]

    duplicate = await _deliver(client, project, binding, _issue(), delivery=delivery)
    assert duplicate.json()["status"] == "duplicate"

    confidential = await _deliver(client, project, binding, _issue(8, confidential=True))
    assert confidential.json()["status"] == "skipped"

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
    assert bot_note.json()["status"] == "ignored"

    # The verified delivery activated the link.
    listed = (await client.get(_links(project))).json()["data"]
    assert listed[0]["state"] == "active" and listed[0]["last_delivery_at"]

    tickets = app.state.factory.tickets.list_tickets(project, limit=10)
    items = tickets.items if hasattr(tickets, "items") else tickets
    assert [ticket.id for ticket in items] == [ticket_id]


@pytest.mark.asyncio
async def test_red_ci_on_tracked_bot_mr_and_untracked_ignored(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(gitlab_forwarding, "lead_available", lambda factory, project: True)
    app, client, project, _ = await make("factory", opted_in=True, people=True)
    binding = (await _link(client, project)).json()

    untracked = await _deliver(client, project, binding, _pipeline(99))
    assert untracked.json()["status"] == "ignored"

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
    assert created.json()["created"] is True
    assert created.json()["tracking_only"] is True
    again = await _deliver(client, project, binding, mr)
    assert again.json()["status"] == "ignored"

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
    assert bot_note.json()["status"] == "ignored"

    red = await _deliver(client, project, binding, _pipeline(9))
    assert red.json()["status"] == "processed"
    assert red.json()["ticket_id"] == created.json()["ticket_id"]
    tickets = app.state.factory.tickets.list_tickets(project, limit=10)
    items = tickets.items if hasattr(tickets, "items") else tickets
    assert [ticket.latest_update for ticket in items] == ["CI red"]


@pytest.mark.asyncio
async def test_lead_not_ready_refuses_before_saving_and_retry_delivers(
    make: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    available = {"lead": False}
    monkeypatch.setattr(
        gitlab_forwarding, "lead_available", lambda factory, project: available["lead"]
    )
    _app, client, project, _ = await make("factory", opted_in=True, people=True)
    binding = (await _link(client, project)).json()

    delivery = uuid.uuid4().hex
    refused = await _deliver(client, project, binding, _issue(), delivery=delivery)
    assert refused.status_code == 409, refused.text

    available["lead"] = True
    retried = await _deliver(client, project, binding, _issue(), delivery=delivery)
    assert retried.json()["created"] is True


@pytest.mark.asyncio
async def test_policy_toggles_and_cel_filter(make: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(gitlab_forwarding, "lead_available", lambda factory, project: True)
    _app, client, project, _ = await make("factory", opted_in=True, people=True)
    binding = (await _link(client, project)).json()
    policy_url = f"{_links(project)}/{binding['id']}/policy"

    invalid = await client.patch(policy_url, json={"cel_filter": "event.kind =="})
    assert invalid.status_code == 400
    unknown = await client.patch(policy_url, json={"policy": {"everything": True}})
    assert unknown.status_code == 400

    set_filter = await client.patch(policy_url, json={"cel_filter": '"bug" in event.labels'})
    assert set_filter.status_code == 200, set_filter.text
    assert (await _deliver(client, project, binding, _issue())).json()["created"] is True

    no_label = _issue(11)
    no_label["labels"] = [{"title": "docs"}]
    assert (await _deliver(client, project, binding, no_label)).json()["status"] == "ignored"

    await client.patch(policy_url, json={"cel_filter": "", "policy": {"issue_opened": False}})
    assert (await _deliver(client, project, binding, _issue(12))).json()["status"] == "ignored"


@pytest.mark.asyncio
async def test_factory_off_routes_absent(make: Any) -> None:
    _app, client, project, _ = await make("", opted_in=False, people=True)
    assert (await client.get(_links(project))).status_code == 404
    assert (await _link(client, project)).status_code == 404
    webhook = await client.post(
        f"/v1/projects/{project}/gitlab/webhooks/{uuid.uuid4().hex}", json=_issue()
    )
    assert webhook.status_code == 404
