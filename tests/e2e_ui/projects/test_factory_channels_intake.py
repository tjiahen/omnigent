"""Channels intake journey: stream decisions, then flip one rule live.

Real server + built SPA. GitLab is mocked at the border: signed webhook
payloads are POSTed to the real receiver, exactly as GitLab would send
them. No Lead session exists, so the rule stays in observe while events
seed, and the flip to live is the last step (it acts on the *next*
delivery, which this journey does not send).

Film it (PR Demo evidence, mock GitLab):
    OMNIGENT_E2E_RECORD_DIR=recordings/channels-intake \
        uv run --no-sync pytest \
        tests/e2e_ui/projects/test_factory_channels_intake.py -x
"""

from __future__ import annotations

import time
import uuid
from collections.abc import Iterator
from typing import Any

import httpx
import pytest
from playwright.sync_api import Page, expect

from tests._helpers.compat import compat_server_cwd, server_executable, server_pythonpath
from tests._helpers.live_server import isolated_local_server
from tests.e2e_ui.conftest import _BUILD_OUTPUT, _REPO_ROOT

pytestmark = pytest.mark.min_server_version("0.26.0")

_VIEWPORT = {"width": 1400, "height": 900}
_DESKTOP = pytest.mark.browser_context_args(viewport=_VIEWPORT, record_video_size=_VIEWPORT)
# Pacing so the recording reads as a journey, not a flicker.
_BEAT_MS = 1200


@pytest.fixture(scope="module")
def channels_server(built_spa: None, tmp_path_factory: pytest.TempPathFactory) -> Iterator[str]:
    """A dedicated server with Factory boards on; yields its URL."""
    with isolated_local_server(
        tmp_path_factory.mktemp("channels_server"),
        env={
            "OMNIGENT_FEATURES": "factory,project_kanban",
            "OMNIGENT_WEB_UI_DIST": str(_BUILD_OUTPUT),
            "PYTHONPATH": server_pythonpath(_REPO_ROOT),
        },
        executable=server_executable(),
        cwd=compat_server_cwd(),
        health_timeout=180.0,
    ) as base_url:
        yield base_url


def _post(base_url: str, path: str, body: dict[str, Any], **kw: Any) -> dict[str, Any]:
    resp = httpx.post(f"{base_url}{path}", json=body, timeout=30.0, trust_env=False, **kw)
    resp.raise_for_status()
    return resp.json()


def _get(base_url: str, path: str) -> dict[str, Any]:
    resp = httpx.get(f"{base_url}{path}", timeout=30.0, trust_env=False)
    resp.raise_for_status()
    return resp.json()


def _seed(base_url: str) -> tuple[str, str]:
    """Factory project + GitLab link + three mock deliveries.

    Returns (project_id, name). Deliveries: bot MR open (tracked),
    its pipeline failing (observe -> would_route), an untracked
    pipeline failing (dropped, cel_false), a confidential issue
    (dropped, confidential).
    """
    name = f"factory-demo-{uuid.uuid4().hex[:6]}"
    project_id = _post(
        base_url, "/v1/projects", {"name": name, "config": {"host_type": "managed"}}
    )["id"]
    httpx.put(
        f"{base_url}/v1/projects/{project_id}/factory",
        json={"enabled": True},
        timeout=30.0,
        trust_env=False,
    ).raise_for_status()
    binding = _post(
        base_url,
        f"/v1/projects/{project_id}/gitlab/links",
        {
            "instance_url": "https://gitlab.example.com",
            "gitlab_project_id": 42,
            "project_path": "group/project",
            "bot_username": "factory-bot",
        },
    )

    def deliver(payload: dict[str, Any]) -> None:
        _post(
            base_url,
            f"/v1/projects/{project_id}/gitlab/webhooks/{binding['id']}",
            payload,
            headers={
                "X-Gitlab-Token": binding["webhook_secret"],
                "X-Gitlab-Event-UUID": uuid.uuid4().hex,
            },
        )

    def pipeline(iid: int, sha: str) -> dict[str, Any]:
        return {
            "object_kind": "pipeline",
            "user": {"username": "factory-bot"},
            "project": {"id": 42},
            "object_attributes": {"status": "failed", "sha": sha, "ref": "feature"},
            "merge_request": {
                "iid": iid,
                "title": "Fix the widget",
                "url": f"https://gitlab.example.com/group/project/-/merge_requests/{iid}",
            },
            "builds": [{"name": "test", "status": "failed"}],
        }

    deliver(
        {
            "object_kind": "merge_request",
            "user": {"username": "factory-bot"},
            "project": {"id": 42},
            "object_attributes": {
                "iid": 9,
                "action": "open",
                "title": "Fix the widget",
                "description": "",
                "url": "https://gitlab.example.com/group/project/-/merge_requests/9",
                "target_branch": "main",
                "draft": False,
            },
        }
    )
    deliver(pipeline(9, "a" * 40))
    deliver(pipeline(99, "b" * 40))
    deliver(
        {
            "object_kind": "issue",
            "user": {"username": "dev"},
            "project": {"id": 42},
            "labels": [{"title": "factory"}],
            "object_attributes": {
                "iid": 8,
                "action": "open",
                "title": "Secret thing",
                "description": "hidden",
                "url": "https://gitlab.example.com/group/project/-/issues/8",
                "confidential": True,
            },
        }
    )

    # Ack-fast queue drains async in the real server; wait for decisions.
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        items = _get(base_url, f"/v1/projects/{project_id}/factory/channels/events")["items"]
        # Observe records would_route, but legacy forwarding still runs
        # and, with no Lead session in this fixture, marks the row
        # retrying/lead_not_started. Either proves the gate matched.
        matched = [
            i
            for i in items
            if i["type"] == "pipeline_failed"
            and i["entity_key"].endswith("gitlab:pipeline:9")
            and i["decision"] in ("would_route", "retrying", "routed")
        ]
        if matched and len([i for i in items if i["decision"] == "dropped"]) >= 2:
            return project_id, name
        time.sleep(0.5)
    raise AssertionError(f"channel events never settled: {items}")


@_DESKTOP
@pytest.mark.timeout(600)
def test_channels_stream_and_flip_rule_live(page: Page, channels_server: str) -> None:
    project_id, name = _seed(channels_server)

    page.goto(f"{channels_server}/projects/{name}?projectId={project_id}")
    channels_tab = page.get_by_role("link", name="Channels", exact=True)
    expect(channels_tab).to_be_visible(timeout=60_000)
    page.wait_for_timeout(_BEAT_MS)
    channels_tab.click()

    expect(page.get_by_role("heading", name="Channels", exact=True)).to_be_visible(timeout=30_000)
    # Discriminating stream state: tracked red CI matched factory-ci in
    # observe (legacy forwarding retries: no Lead session here),
    # untracked + confidential dropped as noise.
    expect(page.get_by_text("pipeline_failed").first).to_be_visible()
    expect(page.get_by_text("lead_not_started").first).to_be_visible()
    expect(page.get_by_text("factory-ci").first).to_be_visible()
    expect(page.get_by_text("Dropped noise:")).to_be_visible()
    page.wait_for_timeout(_BEAT_MS)

    page.get_by_role("button", name="Edit intake").click()
    editor = page.get_by_label("Intake YAML")
    expect(editor).to_be_visible(timeout=30_000)
    yaml_text = editor.input_value()
    assert "pipeline_failed:" in yaml_text and "mode: observe" in yaml_text
    page.wait_for_timeout(_BEAT_MS)

    page.get_by_role("button", name="Test vs last 100").click()
    expect(page.get_by_text("would route", exact=False).last).to_be_visible(timeout=30_000)
    page.wait_for_timeout(_BEAT_MS)

    # Flip exactly one rule live (small batch). Observe decisions exist
    # for it, so save goes straight through without the confirm step.
    editor.fill(yaml_text.replace("mode: observe", "mode: live", 1))
    page.wait_for_timeout(_BEAT_MS)
    page.get_by_role("button", name="Save", exact=True).click()
    expect(page.get_by_text("intake v1", exact=False).first).to_be_visible(timeout=30_000)
    page.wait_for_timeout(_BEAT_MS)

    # API cross-check: saved YAML is live, version bumped once.
    intake = _get(channels_server, f"/v1/projects/{project_id}/factory/channels/intake")
    assert intake["version"] == 1
    assert "mode: live" in intake["yaml"]
