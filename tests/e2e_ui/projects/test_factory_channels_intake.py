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

import base64
import hashlib
import hmac
import json
import threading
import time
import uuid
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlencode, urlparse

import httpx
import pytest
from playwright.sync_api import Page, expect

from tests._helpers.compat import compat_server_cwd, server_executable, server_pythonpath
from tests._helpers.live_server import find_free_port, isolated_local_server
from tests.e2e_ui.conftest import _BUILD_OUTPUT, _REPO_ROOT

pytestmark = pytest.mark.min_server_version("0.26.0")

_VIEWPORT = {"width": 1400, "height": 900}
_DESKTOP = pytest.mark.browser_context_args(viewport=_VIEWPORT, record_video_size=_VIEWPORT)
# Pacing so the recording reads as a journey, not a flicker.
_BEAT_MS = 1200


_CIPHER_BOOTSTRAP = (
    "from omnigent.factory.beta import gitlab_secrets\n"
    "from tests.server.test_credential_store import _FakeCipher\n"
    "_cipher = _FakeCipher()\n"
    "gitlab_secrets.cipher_factory = lambda: _cipher\n"
    "import httpx\n"
    "from omnigent.factory.beta import slack_api\n"
    "def _slack_handler(request):\n"
    "    method=request.url.path.rsplit('/',1)[-1]\n"
    "    token=request.headers.get('authorization','')\n"
    "    if method=='auth.test':\n"
    "        user='UBOT12345' if 'bot' in token else 'U0123ABCD'\n"
    "        body={'ok':True,'team_id':'T0123ABCD','team':'Acme','user_id':user}\n"
    "        return httpx.Response(200,json=body)\n"
    "    if method=='conversations.info':\n"
    "        chan={'id':'C0123ABCD','name':'eng'}\n"
    "        return httpx.Response(200,json={'ok':True,'channel':chan})\n"
    "    if method=='admin.roles.listAssignments':\n"
    "        assign=[{'role_id':'Rl0A','entity_id':'C0123ABCD',"
    "'user_id':'U0123ABCD'}]\n"
    "        return httpx.Response(200,json={'ok':True,"
    "'role_assignments':assign})\n"
    "    return httpx.Response(404,json={'ok':False})\n"
    "slack_api.transport_factory=lambda: httpx.MockTransport(_slack_handler)\n"
    "from omnigent.cli import main\n"
    "main()\n"
)


@pytest.fixture(scope="module")
def channels_server(
    built_spa: None, tmp_path_factory: pytest.TempPathFactory
) -> Iterator[tuple[str, Path]]:
    """A dedicated server with Factory boards on; yields (URL, server tmp dir)."""
    server_tmp = tmp_path_factory.mktemp("channels_server")
    port = find_free_port()
    with isolated_local_server(
        server_tmp,
        port=port,
        bootstrap=_CIPHER_BOOTSTRAP,
        env={
            "OMNIGENT_FEATURES": "factory,project_kanban",
            "OMNIGENT_WEB_UI_DIST": str(_BUILD_OUTPUT),
            "PYTHONPATH": server_pythonpath(_REPO_ROOT),
            "OMNIGENT_FACTORY_BASE_URL": f"http://127.0.0.1:{port}",
        },
        executable=server_executable(),
        cwd=compat_server_cwd(),
        health_timeout=180.0,
    ) as base_url:
        yield base_url, server_tmp


@pytest.fixture()
def oauth_channels_server(
    built_spa: None, tmp_path_factory: pytest.TempPathFactory
) -> Iterator[tuple[str, Path, Any]]:
    """Server with env GitLab OAuth app pinned to the mock instance."""
    server_tmp = tmp_path_factory.mktemp("oauth_channels_server")
    port = find_free_port()
    with _MockGitLab() as gitlab:
        with isolated_local_server(
            server_tmp,
            port=port,
            bootstrap=_CIPHER_BOOTSTRAP,
            env={
                "OMNIGENT_FACTORY_BASE_URL": f"http://127.0.0.1:{port}",
                "OMNIGENT_FEATURES": "factory,project_kanban",
                "OMNIGENT_WEB_UI_DIST": str(_BUILD_OUTPUT),
                "PYTHONPATH": server_pythonpath(_REPO_ROOT),
                "OMNIGENT_GITLAB_INSTANCE": gitlab.base_url,
                "OMNIGENT_GITLAB_OAUTH_CLIENT_ID": "env-client",
                "OMNIGENT_GITLAB_OAUTH_CLIENT_SECRET": "env-secret",
            },
            executable=server_executable(),
            cwd=compat_server_cwd(),
            health_timeout=180.0,
        ) as base_url:
            yield base_url, server_tmp, gitlab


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
            "allow_private_instance": True,
        },
    )

    def deliver(payload: dict[str, Any]) -> None:
        status = _signed_delivery(
            base_url,
            f"/v1/projects/{project_id}/gitlab/webhooks/{binding['id']}",
            binding["webhook_secret"],
            payload,
        )
        assert status == 200, status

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
        # Default observe is a true shadow: would_batch (10m default), nothing acts.
        matched = [
            i
            for i in items
            if i["type"] == "pipeline_failed"
            and i["entity_key"].endswith("gitlab:pipeline:9")
            and i["decision"] in ("would_batch", "would_route", "retrying", "routed")
        ]
        if matched and len([i for i in items if i["decision"] == "dropped"]) >= 2:
            return project_id, name
        time.sleep(0.5)
    raise AssertionError(f"channel events never settled: {items}")


@_DESKTOP
@pytest.mark.timeout(600)
def test_channels_stream_and_flip_rule_live(page: Page, channels_server: tuple[str, Path]) -> None:
    base_url, _server_tmp = channels_server
    project_id, name = _seed(base_url)

    page.goto(f"{base_url}/projects/{name}?projectId={project_id}")
    channels_tab = page.get_by_role("link", name="Channels", exact=True)
    expect(channels_tab).to_be_visible(timeout=60_000)
    page.wait_for_timeout(_BEAT_MS)
    channels_tab.click()

    # Channel switcher + readable stream state:
    # tracked red CI matched factory-ci in observe, noise dropped.
    expect(page.get_by_text("Pipeline failed").first).to_be_visible(timeout=30_000)
    expect(page.get_by_text("Would batch").first).to_be_visible()
    expect(page.get_by_text("factory-ci").first).to_be_visible()
    expect(page.get_by_text("Dropped noise:")).to_be_visible()
    page.wait_for_timeout(_BEAT_MS)

    page.get_by_role("button", name="Intake rules").click()
    page.get_by_role("button", name="Edit intake").click()
    editor = page.get_by_label("Intake YAML")
    expect(editor).to_be_visible(timeout=30_000)
    yaml_text = editor.input_value()
    assert "factory-ci:" in yaml_text and "mode: observe" in yaml_text
    page.wait_for_timeout(_BEAT_MS)

    page.get_by_role("button", name="Verify").click()
    expect(page.get_by_text("would route", exact=False).last).to_be_visible(timeout=30_000)
    page.wait_for_timeout(_BEAT_MS)

    # Flip exactly one rule live (small batch). Observe decisions exist
    # for it, so save goes straight through without the confirm step.
    editor.fill(yaml_text.replace("mode: observe", "mode: live", 1))
    page.wait_for_timeout(_BEAT_MS)
    page.get_by_role("button", name="Verify").click()
    expect(page.get_by_text("Verified vs last", exact=False).last).to_be_visible(timeout=30_000)
    page.get_by_role("button", name="Save", exact=True).click()
    expect(page.get_by_text("intake v1", exact=False).first).to_be_visible(timeout=30_000)
    page.wait_for_timeout(_BEAT_MS)

    # API cross-check: saved YAML is live, version bumped once.
    intake = _get(base_url, f"/v1/projects/{project_id}/factory/channels/intake")
    assert intake["version"] == 1
    assert "mode: live" in intake["yaml"]


# --- Full process: create bot token, signed intake. ---

_MAINTAINER_TOKEN = "glpat-maintainer-one-time"
_BOT_TOKEN = "glpat-factory-bot-created"
_SERVICE_TOKEN = "glpat-subgroup-service-account"


class _MockGitLab:
    """GitLab API border: access tokens, hooks, enrichment, notes.

    Records every request (method, path, PRIVATE-TOKEN, JSON body) so the
    journey can assert who acted and what was captured.
    """

    def __init__(self) -> None:
        self.requests: list[dict[str, Any]] = []
        self.hooks: list[dict[str, Any]] = []
        self._lock = threading.Lock()
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_args: Any) -> None:
                pass

            def _reply(self, status: int, payload: Any) -> None:
                body = json.dumps(payload).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def _handle(self) -> None:
                length = int(self.headers.get("Content-Length") or 0)
                raw = self.rfile.read(length) if length else b""
                try:
                    payload = json.loads(raw) if raw else {}
                except ValueError:
                    payload = {}
                path = urlparse(self.path).path
                token = self.headers.get("PRIVATE-TOKEN") or ""
                with outer._lock:
                    outer.requests.append(
                        {"method": self.command, "path": path, "token": token, "body": payload}
                    )
                auth = self.headers.get("Authorization") or ""
                if path == "/oauth/authorize" and self.command == "GET":
                    query = parse_qs(urlparse(self.path).query)
                    redirect = query["redirect_uri"][0]
                    location = (
                        redirect
                        + "?"
                        + urlencode({"code": "mock-code", "state": query["state"][0]})
                    )
                    self.send_response(302)
                    self.send_header("Location", location)
                    self.end_headers()
                    return None
                if path == "/oauth/token" and self.command == "POST":
                    return self._reply(
                        200,
                        {
                            "access_token": "oauth-user-token",
                            "refresh_token": "oauth-refresh",
                            "expires_in": 7200,
                        },
                    )
                if path == "/api/v4/groups/100/access_tokens" and self.command == "POST":
                    assert auth == "Bearer oauth-user-token"
                    return self._reply(201, {"id": 12, "token": _SERVICE_TOKEN, "user_id": 98})
                if path == "/api/v4/user" and auth == "Bearer oauth-user-token":
                    return self._reply(200, {"id": 7, "username": "alice"})
                if path == "/api/v4/user":
                    username = {
                        _BOT_TOKEN: "factory-bot",
                        _SERVICE_TOKEN: "factory-bot",
                        _MAINTAINER_TOKEN: "maintainer",
                    }.get(token)
                    if username is None:
                        return self._reply(401, {"message": "401 Unauthorized"})
                    return self._reply(200, {"id": 7, "username": username})
                if self.command == "GET" and path in (
                    "/api/v4/groups/100",
                    "/api/v4/groups/innersource",
                ):
                    return self._reply(200, {"id": 100, "full_path": "innersource"})
                if path == "/api/v4/groups/100/hooks" and self.command == "GET":
                    return self._reply(200, outer.hooks)
                if path == "/api/v4/groups/100/hooks" and self.command == "POST":
                    hook = {"id": 6, **payload}
                    outer.hooks.append(hook)
                    return self._reply(201, {"id": 6, "url": payload.get("url")})
                if path == "/api/v4/projects" and self.command == "GET":
                    if token != _MAINTAINER_TOKEN and auth != "Bearer oauth-user-token":
                        return self._reply(401, {"message": "401 Unauthorized"})
                    return self._reply(
                        200,
                        [
                            {
                                "id": 42,
                                "path_with_namespace": "innersource/payments-api",
                                "permissions": {
                                    "project_access": {"access_level": 40},
                                    "group_access": None,
                                },
                            },
                            {
                                "id": 43,
                                "path_with_namespace": "innersource/payments-web",
                                "permissions": {
                                    "project_access": {"access_level": 40},
                                    "group_access": None,
                                },
                            },
                        ],
                    )
                if (
                    path
                    in (
                        "/api/v4/projects/42/access_tokens",
                        "/api/v4/projects/43/access_tokens",
                    )
                    and self.command == "POST"
                ):
                    return self._reply(
                        201,
                        {
                            "id": 11,
                            "name": "factory-bot",
                            "token": _BOT_TOKEN,
                            "user_id": 99,
                            "scopes": ["api"],
                            "access_level": 30,
                        },
                    )
                if path in ("/api/v4/projects/42/hooks", "/api/v4/projects/43/hooks"):
                    if self.command == "GET":
                        return self._reply(200, outer.hooks)
                    if self.command == "POST":
                        hook_id = 5 if "/42/" in path else 8
                        hook = {"id": hook_id, **payload}
                        outer.hooks.append(hook)
                        return self._reply(201, {"id": hook_id, "url": payload.get("url")})
                if (
                    path.startswith(("/api/v4/projects/42/hooks/", "/api/v4/projects/43/hooks/"))
                    and self.command == "DELETE"
                ):
                    hook_id = int(path.rsplit("/", 1)[1])
                    outer.hooks = [hook for hook in outer.hooks if hook["id"] != hook_id]
                    return self._reply(200, {})
                if path in (
                    "/api/v4/projects/42/protected_branches",
                    "/api/v4/projects/43/protected_branches",
                ):
                    return self._reply(200, [{"name": "main"}])
                if path == "/api/graphql":
                    item = {
                        "labels": {"nodes": [{"title": "factory"}]},
                        "assignees": {"nodes": []},
                        "approvedBy": {"nodes": []},
                        "headPipeline": {
                            "status": "FAILED",
                            "jobs": {"nodes": [{"name": "test", "status": "FAILED"}]},
                        },
                    }
                    return self._reply(
                        200, {"data": {"project": {"issue": item, "mergeRequest": item}}}
                    )
                if path.endswith("/notes") and self.command == "POST":
                    return self._reply(201, {"id": 4242, "body": payload.get("body")})
                return self._reply(200, {})

            do_GET = _handle
            do_POST = _handle
            do_PUT = _handle
            do_DELETE = _handle

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.base_url = f"http://127.0.0.1:{self._server.server_address[1]}"
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)

    def __enter__(self) -> _MockGitLab:
        self._thread.start()
        return self

    def __exit__(self, *_exc: Any) -> None:
        self._server.shutdown()
        self._server.server_close()

    def captured(self, method: str, path_suffix: str) -> list[dict[str, Any]]:
        with self._lock:
            return [
                r
                for r in self.requests
                if r["method"] == method and r["path"].endswith(path_suffix)
            ]


def _signed_delivery(
    base_url: str,
    receiver_path: str,
    signing_token: str,
    payload: dict[str, Any],
    *,
    tamper: bool = False,
) -> int:
    """POST one Standard Webhooks delivery, as GitLab would sign it."""
    raw = json.dumps(payload, separators=(",", ":")).encode()
    message_id = f"msg_{uuid.uuid4().hex}"
    timestamp = str(int(time.time()))
    key = base64.b64decode(signing_token.removeprefix("whsec_"))
    digest = hmac.new(key, f"{message_id}.{timestamp}.".encode() + raw, hashlib.sha256).digest()
    signature = "v1," + base64.b64encode(digest).decode()
    if tamper:
        signature = "v1," + base64.b64encode(b"\x00" * 32).decode()
    resp = httpx.post(
        f"{base_url}{receiver_path}",
        content=raw,
        headers={
            "Content-Type": "application/json",
            "webhook-id": message_id,
            "webhook-timestamp": timestamp,
            "webhook-signature": signature,
            "X-Gitlab-Event-UUID": uuid.uuid4().hex,
        },
        timeout=30.0,
        trust_env=False,
    )
    return resp.status_code


@_DESKTOP
@pytest.mark.timeout(600)
def test_channels_full_process_create_bot_signed_intake(
    page: Page, channels_server: tuple[str, Path]
) -> None:
    base_url, server_tmp = channels_server
    with _MockGitLab() as gitlab:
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
                "instance_url": gitlab.base_url,
                "gitlab_project_id": 42,
                "project_path": "group/project",
                "allow_private_instance": True,
            },
        )
        assert binding["webhook_secret"].startswith("whsec_")
        # Intake: red CI observe, factory-labelled issues pipe to Lead.
        # Seeded via API; the filmed steps are bot creation, signed
        # deliveries, stream, draft approve.
        httpx.put(
            f"{base_url}/v1/projects/{project_id}/factory/channels/intake",
            json={
                "yaml": (
                    "version: 1\n"
                    "automations:\n"
                    "  factory-ci:\n"
                    "    mode: observe\n"
                    "  work-item-to-lead:\n"
                    "    mode: live\n"
                    "    batch: immediate\n"
                    "    when: \"'factory' in issue.labels\"\n"
                    "    do: lead\n"
                ),
                "confirm_multi_live": True,
            },
            timeout=30.0,
            trust_env=False,
        ).raise_for_status()

        # 1. Channels tab: Repair dialog creates the Developer bot + webhook.
        page.set_default_timeout(30_000)
        page.goto(
            f"{base_url}/projects/{name}?projectId={project_id}&tab=channels",
            wait_until="domcontentloaded",
        )
        for _attempt in range(4):
            try:
                expect(page.get_by_role("link", name="Channels", exact=True)).to_be_visible(
                    timeout=45_000
                )
                break
            except AssertionError:
                page.reload(wait_until="domcontentloaded")
        else:
            expect(page.get_by_role("link", name="Channels", exact=True)).to_be_visible(
                timeout=45_000
            )
        page.wait_for_timeout(_BEAT_MS)
        page.get_by_role("button", name="Channel actions").click()
        page.get_by_role("menuitem", name="Repair").click()
        expect(page.get_by_role("dialog", name="Repair group/project")).to_be_visible(
            timeout=30_000
        )
        page.get_by_label("Maintainer token (once, not stored)").fill(_MAINTAINER_TOKEN)
        page.wait_for_timeout(_BEAT_MS)
        page.get_by_role("button", name="Repair bot + webhook").click()
        expect(page.get_by_text("Repair complete: bot and webhook are healthy.")).to_be_visible(
            timeout=30_000
        )
        expect(page.get_by_text("Developer bot recreated", exact=False).first).to_be_visible()
        page.wait_for_timeout(_BEAT_MS)

        created = gitlab.captured("POST", "/access_tokens")
        assert len(created) == 1 and created[0]["token"] == _MAINTAINER_TOKEN
        assert created[0]["body"]["access_level"] == 30
        assert created[0]["body"]["scopes"] == ["api"]
        hooks = gitlab.captured("POST", "/hooks")
        assert len(hooks) == 1 and hooks[0]["token"] == _BOT_TOKEN
        signing_token = hooks[0]["body"]["signing_token"]
        assert signing_token == binding["webhook_secret"]
        receiver_path = urlparse(hooks[0]["body"]["url"]).path
        # The one-time maintainer token is nowhere in the UI or stored docs.
        assert _MAINTAINER_TOKEN not in page.content()
        for db_file in server_tmp.glob("chat.db*"):
            assert _MAINTAINER_TOKEN.encode() not in db_file.read_bytes()

        # 2. Signed deliveries to the real receiver; one tampered.
        mr_url = f"{gitlab.base_url}/group/project/-/merge_requests/9"
        issue_url = f"{gitlab.base_url}/group/project/-/issues/7"
        assert (
            _signed_delivery(
                base_url,
                receiver_path,
                signing_token,
                {
                    "object_kind": "merge_request",
                    "user": {"username": "factory-bot"},
                    "project": {"id": 42},
                    "object_attributes": {
                        "iid": 9,
                        "action": "open",
                        "title": "Fix the widget",
                        "description": "",
                        "url": mr_url,
                        "target_branch": "main",
                        "draft": False,
                    },
                },
            )
            == 200
        )
        pipeline = {
            "object_kind": "pipeline",
            "user": {"username": "factory-bot"},
            "project": {"id": 42},
            "object_attributes": {"status": "failed", "sha": "a" * 40, "ref": "feature"},
            "merge_request": {"iid": 9, "title": "Fix the widget", "url": mr_url},
            "builds": [{"name": "test", "status": "failed"}],
        }
        assert _signed_delivery(base_url, receiver_path, signing_token, pipeline) == 200
        assert (
            _signed_delivery(
                base_url,
                receiver_path,
                signing_token,
                {
                    "object_kind": "issue",
                    "user": {"username": "dev"},
                    "project": {"id": 42},
                    "labels": [{"title": "factory"}],
                    "object_attributes": {
                        "iid": 7,
                        "action": "open",
                        "title": "Widget is broken",
                        "description": "Please fix",
                        "url": issue_url,
                        "confidential": False,
                    },
                },
            )
            == 200
        )
        tampered = dict(pipeline)
        tampered["object_attributes"] = {
            "status": "failed",
            "sha": "c" * 40,
            "ref": "feature",
        }
        assert (
            _signed_delivery(base_url, receiver_path, signing_token, tampered, tamper=True) == 403
        )

        # Wait for the gate decisions to settle (no Lead session runs in this E2E).
        deadline = time.monotonic() + 60
        settled = False
        while time.monotonic() < deadline:
            items = _get(base_url, f"/v1/projects/{project_id}/factory/channels/events")["items"]
            pipeline_rows = [
                i
                for i in items
                if i["type"] == "pipeline_failed"
                and i["decision"] in ("would_batch", "would_route")
            ]
            issue_rows = [
                i
                for i in items
                if i["type"] == "issue_opened"
                and i["rule"] == "work-item-to-lead"
                and i["decision"] in ("retrying", "routed", "action_failed")
            ]
            if pipeline_rows and issue_rows:
                settled = True
                break
            time.sleep(0.5)
        assert settled, f"channel events never settled: {items}"
        # Tampered delivery recorded nothing trusted.
        assert not [i for i in items if "c" * 8 in json.dumps(i)]

        # 3. Channels stream shows the matched rows.
        page.get_by_role("link", name="Channels", exact=True).click()
        expect(page.get_by_text("Pipeline failed").first).to_be_visible(timeout=30_000)
        expect(page.get_by_text("factory-ci").first).to_be_visible()
        expect(page.get_by_text("Issue opened").first).to_be_visible()
        page.wait_for_timeout(_BEAT_MS)


@_DESKTOP
@pytest.mark.timeout(600)
def test_channel_intake_only_wizard_to_live(page: Page, channels_server: tuple[str, Path]) -> None:
    """Intake-only journey, no outbox: wizard -> signed -> stream -> live.

    Mock GitLab at API border. Paste maintainer token path (OAuth needs
    registered app + redirect, not filmed). No Lead session: flip live
    is final save, acts on next delivery not sent.
    """
    base_url, _server_tmp = channels_server
    with _MockGitLab() as gitlab:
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

        page.set_default_timeout(30_000)
        page.goto(
            f"{base_url}/projects/{name}?projectId={project_id}&tab=channels",
            wait_until="domcontentloaded",
        )
        for _attempt in range(4):
            try:
                expect(page.get_by_role("link", name="Channels", exact=True)).to_be_visible(
                    timeout=45_000
                )
                break
            except AssertionError:
                page.reload(wait_until="domcontentloaded")
        else:
            expect(page.get_by_role("link", name="Channels", exact=True)).to_be_visible(
                timeout=45_000
            )
        page.get_by_role("link", name="Channels", exact=True).click()
        expect(page.get_by_role("heading", name="Channels", exact=True)).to_be_visible(
            timeout=60_000
        )
        page.wait_for_timeout(_BEAT_MS)
        page.get_by_role("button", name="Add repo").click()
        expect(page.get_by_role("dialog", name="Add repo")).to_be_visible(timeout=30_000)
        page.get_by_role("button", name="Connect a single repo →").click()
        expect(page.get_by_role("dialog", name="New channel")).to_be_visible(timeout=30_000)
        expect(page.get_by_text("Slack", exact=False)).to_have_count(0)
        page.get_by_role("button", name="GitLab — merge requests, work items, pipelines").click()
        page.get_by_label("Self-managed GitLab").click()
        expect(page.locator('input[aria-label="Wizard instance URL"]')).to_be_visible(
            timeout=30_000
        )
        page.wait_for_timeout(_BEAT_MS)
        page.locator('input[aria-label="Wizard instance URL"]').fill(gitlab.base_url)
        page.locator('input[aria-label="Wizard GitLab project ID"]').fill("42")
        page.locator('input[aria-label="Wizard repo path"]').fill("group/project")
        expect(page.locator('input[aria-label="Wizard instance URL"]')).to_have_value(
            gitlab.base_url
        )
        page.get_by_label("Wizard allow private instance").click()
        page.wait_for_timeout(_BEAT_MS)
        page.get_by_role("button", name="Link repo").click()

        maintainer = page.locator('input[aria-label="Wizard maintainer token"]')
        expect(maintainer).to_be_visible(timeout=30_000)
        maintainer.fill(_MAINTAINER_TOKEN)
        page.wait_for_timeout(_BEAT_MS)
        page.get_by_role("button", name="Create bot + webhook").click()
        expect(page.get_by_text("maintainer token was not stored")).to_be_visible(timeout=30_000)
        page.wait_for_timeout(_BEAT_MS)
        hooks = gitlab.captured("POST", "/hooks")
        assert len(hooks) == 1
        signing_token = hooks[0]["body"]["signing_token"]
        receiver_path = urlparse(hooks[0]["body"]["url"]).path

        page.get_by_role("button", name="Next").click()
        page.get_by_role("button", name="Send signed test delivery").click()
        expect(page.get_by_text("health checks pass", exact=False).first).to_be_visible(
            timeout=30_000
        )
        page.wait_for_timeout(_BEAT_MS)
        page.get_by_role("button", name="Done").click()

        # Real signed deliveries: tracked MR, red pipeline, factory issue.
        mr_url = f"{gitlab.base_url}/group/project/-/merge_requests/9"
        issue_url = f"{gitlab.base_url}/group/project/-/issues/7"
        deliveries = [
            {
                "object_kind": "merge_request",
                "user": {"username": "factory-bot"},
                "project": {"id": 42},
                "object_attributes": {
                    "iid": 9,
                    "action": "open",
                    "title": "Fix the widget",
                    "description": "",
                    "url": mr_url,
                    "target_branch": "main",
                    "draft": False,
                },
            },
            {
                "object_kind": "pipeline",
                "user": {"username": "factory-bot"},
                "project": {"id": 42},
                "object_attributes": {"status": "failed", "sha": "a" * 40, "ref": "feature"},
                "merge_request": {"iid": 9, "title": "Fix the widget", "url": mr_url},
                "builds": [{"name": "test", "status": "failed"}],
            },
            {
                "object_kind": "issue",
                "user": {"username": "dev"},
                "project": {"id": 42},
                "labels": [{"title": "factory"}],
                "object_attributes": {
                    "iid": 7,
                    "action": "open",
                    "title": "Widget is broken",
                    "description": "Please fix",
                    "url": issue_url,
                    "confidential": False,
                },
            },
        ]
        for payload in deliveries:
            assert _signed_delivery(base_url, receiver_path, signing_token, payload) == 200
        tampered = dict(deliveries[1])
        tampered["object_attributes"] = {"status": "failed", "sha": "c" * 40, "ref": "feature"}
        assert (
            _signed_delivery(base_url, receiver_path, signing_token, tampered, tamper=True) == 403
        )

        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            items = _get(base_url, f"/v1/projects/{project_id}/factory/channels/events")["items"]
            if any(
                i["type"] == "pipeline_failed" and i["decision"] in ("would_batch", "would_route")
                for i in items
            ) and any(i["type"] == "issue_opened" for i in items):
                break
            time.sleep(0.5)
        else:
            raise AssertionError(f"events never settled: {items}")

        page.get_by_role("link", name="Board", exact=True).click()
        page.wait_for_timeout(_BEAT_MS)
        page.get_by_role("link", name="Channels", exact=True).click()
        expect(page.get_by_text("Pipeline failed").first).to_be_visible(timeout=60_000)
        expect(page.get_by_text("factory-ci").first).to_be_visible()
        expect(page.get_by_text("Would batch").first).to_be_visible()
        page.wait_for_timeout(_BEAT_MS)
        page.get_by_role("button", name="Observe", exact=True).click()
        expect(page.get_by_text("Pipeline failed").first).to_be_visible()
        page.wait_for_timeout(_BEAT_MS)
        page.get_by_role("button", name="Dropped", exact=True).click()
        page.wait_for_timeout(_BEAT_MS)
        page.get_by_role("button", name="All", exact=True).click()
        expect(page.get_by_text("Issue opened").first).to_be_visible()
        page.wait_for_timeout(_BEAT_MS)

        # Edit intake, test vs last 100, flip factory-ci live, save.
        page.get_by_role("button", name="Intake rules").click()
        page.get_by_role("button", name="Edit intake").click()
        editor = page.get_by_label("Intake YAML")
        expect(editor).to_be_visible(timeout=30_000)
        yaml_text = editor.input_value()
        assert "mode: observe" in yaml_text
        page.wait_for_timeout(_BEAT_MS)
        page.get_by_role("button", name="Verify").click()
        expect(page.get_by_text("would route", exact=False).last).to_be_visible(timeout=30_000)
        page.wait_for_timeout(_BEAT_MS)
        editor.fill(yaml_text.replace("mode: observe", "mode: live", 1))
        page.get_by_role("button", name="Verify").click()
        expect(page.get_by_text("Verified vs last", exact=False).last).to_be_visible(
            timeout=30_000
        )
        page.get_by_role("button", name="Save", exact=True).click()
        expect(page.get_by_text("intake v1", exact=False).first).to_be_visible(timeout=30_000)
        page.wait_for_timeout(_BEAT_MS)
        intake = _get(base_url, f"/v1/projects/{project_id}/factory/channels/intake")
        assert intake["version"] == 1 and "mode: live" in intake["yaml"]


@pytest.mark.browser_context_args(
    viewport={"width": 1400, "height": 1150},
    record_video_size={"width": 1400, "height": 1150},
)
@pytest.mark.timeout(600)
def test_channel_onboarding_admin_subgroup_to_live(
    page: Page, channels_server: tuple[str, Path]
) -> None:
    """Whole flow: admin subgroup paste -> factory select repo -> live.

    Then a repo-ingress channel (seeded off-camera, no bot/webhook):
    ⋯ menu Repair with a one-time maintainer token, then Unlink.
    Mock GitLab at API border. No Lead session: flip live acts on the
    next delivery, which this journey does not send.
    """
    base_url, _server_tmp = channels_server
    signing_token = "whsec_" + base64.b64encode(b"o" * 32).decode()
    with _MockGitLab() as gitlab:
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

        # 1. Admin → Channels: subgroup OAuth auto-creates bot + webhook.
        page.set_default_timeout(30_000)
        page.goto(f"{base_url}/settings/admin-channels", wait_until="domcontentloaded")
        expect(page.get_by_role("heading", name="Channels")).to_be_visible(timeout=60_000)
        heading = page.get_by_text("GitLab subgroups", exact=True).first
        expect(heading).to_be_visible(timeout=60_000)
        heading.scroll_into_view_if_needed()
        expect(page.get_by_text("1 Setup GitLab app", exact=False).first).to_be_visible()
        expect(page.get_by_text("Paste token instead", exact=False).first).to_be_visible()
        page.wait_for_timeout(_BEAT_MS)
        # GitLab.com is the default radio: no URL/private fields shown.
        expect(page.get_by_label("GitLab.com (default)")).to_be_checked()
        expect(page.get_by_label("Subgroup instance URL")).to_have_count(0)
        page.wait_for_timeout(_BEAT_MS)
        page.get_by_label("Self-managed GitLab").click()
        page.get_by_label("Subgroup instance URL").fill(gitlab.base_url)
        page.get_by_label("Subgroup path").fill("innersource")
        expect(page.get_by_label("Subgroup ID")).to_have_count(0)
        page.get_by_label("Allow private GitLab instance").click()
        page.get_by_label("Group OAuth client ID").fill("group-client")
        page.get_by_label("Group OAuth client secret").fill("group-secret")
        page.wait_for_timeout(_BEAT_MS)
        page.get_by_role("button", name="Setup GitLab app").click()
        expect(page.get_by_text("● Connected", exact=False).first).to_be_visible(timeout=30_000)
        expect(page.get_by_text("bot factory-bot", exact=False).first).to_be_visible()
        page.wait_for_timeout(_BEAT_MS)
        hooks = gitlab.captured("POST", "/groups/100/hooks")
        assert len(hooks) == 1
        signing_token = hooks[0]["body"]["signing_token"]
        assert signing_token.startswith("whsec_")
        assert gitlab.captured("POST", "/groups/100/access_tokens")
        receiver_path = urlparse(hooks[0]["body"]["url"]).path
        assert _SERVICE_TOKEN not in page.content()

        # 2. Factory user: Add repo wizard step 1, search maintainer repos.
        page.goto(
            f"{base_url}/projects/{name}?projectId={project_id}&tab=channels",
            wait_until="domcontentloaded",
        )
        add_repo = page.get_by_role("button", name="Add repo")
        for _attempt in range(4):
            try:
                expect(add_repo).to_be_visible(timeout=20_000)
                break
            except AssertionError:
                page.reload(wait_until="domcontentloaded")
        expect(add_repo).to_be_visible(timeout=60_000)
        add_repo.scroll_into_view_if_needed()
        add_repo.click()
        expect(page.get_by_role("dialog", name="Add repo")).to_be_visible(timeout=30_000)
        expect(page.get_by_text("default observe intake rules", exact=False).first).to_be_visible()
        expect(page.get_by_role("button", name="Connect a single repo →")).to_be_visible()
        page.wait_for_timeout(_BEAT_MS)
        page.get_by_role("button", name="Connect GitLab").click()
        page.wait_for_url("**gitlab_oauth=ok**", timeout=30_000)
        assert "GitLab+connected+as+alice" in page.url
        page.goto(
            f"{base_url}/projects/{name}?projectId={project_id}&tab=channels",
            wait_until="domcontentloaded",
        )
        add_repo = page.get_by_role("button", name="Add repo")
        for _attempt in range(4):
            try:
                expect(add_repo).to_be_visible(timeout=20_000)
                break
            except AssertionError:
                page.reload(wait_until="domcontentloaded")
        expect(add_repo).to_be_visible(timeout=60_000)
        add_repo.click()
        expect(page.get_by_role("dialog", name="Add repo")).to_be_visible(timeout=30_000)
        # Identity proof auto-loads repos; no maintainer token entered.
        expect(page.get_by_text("innersource/payments-api")).to_be_visible(timeout=30_000)
        expect(page.get_by_text("innersource/payments-web")).to_be_visible()
        page.get_by_label("Search repos you maintain").fill("payments-api")
        expect(page.get_by_text("innersource/payments-web")).to_have_count(0)
        page.wait_for_timeout(_BEAT_MS)
        page.get_by_label("Select innersource/payments-api").click()
        page.wait_for_timeout(_BEAT_MS)
        page.get_by_role("button", name="Add selected").click()
        expect(page.get_by_role("dialog", name="Add repo")).to_have_count(0)
        expect(
            page.get_by_text("Using default observe intake rules", exact=False).first
        ).to_be_visible(timeout=30_000)
        page.wait_for_timeout(_BEAT_MS)
        assert _MAINTAINER_TOKEN not in page.content()

        # 3. Signed group deliveries: tracked bot MR, red pipeline observe.
        mr_url = f"{gitlab.base_url}/innersource/payments-api/-/merge_requests/9"
        deliveries = [
            {
                "object_kind": "merge_request",
                "user": {"username": "factory-bot"},
                "project": {"id": 42},
                "object_attributes": {
                    "iid": 9,
                    "action": "open",
                    "title": "Fix the widget",
                    "description": "",
                    "url": mr_url,
                    "target_branch": "main",
                    "draft": False,
                },
            },
            {
                "object_kind": "pipeline",
                "user": {"username": "factory-bot"},
                "project": {"id": 42},
                "object_attributes": {"status": "failed", "sha": "a" * 40, "ref": "feature"},
                "merge_request": {"iid": 9, "title": "Fix the widget", "url": mr_url},
                "builds": [{"name": "test", "status": "failed"}],
            },
        ]
        for payload in deliveries:
            assert _signed_delivery(base_url, receiver_path, signing_token, payload) == 200
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            items = _get(base_url, f"/v1/projects/{project_id}/factory/channels/events")["items"]
            if any(
                i["type"] == "pipeline_failed" and i["decision"] in ("would_batch", "would_route")
                for i in items
            ):
                break
            time.sleep(0.5)
        else:
            raise AssertionError(f"events never settled: {items}")

        page.get_by_role("link", name="Board", exact=True).click()
        page.wait_for_timeout(_BEAT_MS)
        page.get_by_role("link", name="Channels", exact=True).click()
        expect(page.get_by_text("Pipeline failed").first).to_be_visible(timeout=60_000)
        expect(page.get_by_text("Would batch").first).to_be_visible()
        expect(page.get_by_text("factory-ci").first).to_be_visible()
        page.get_by_text("Pipeline failed").first.scroll_into_view_if_needed()
        page.wait_for_timeout(_BEAT_MS * 3)

        # 4. Intake rules: inline editor (no popup), test, flip live, save.
        page.get_by_role("button", name="Intake rules").click()
        page.get_by_role("button", name="Edit intake").click()
        editor = page.get_by_label("Intake YAML")
        expect(editor).to_be_visible(timeout=30_000)
        assert page.get_by_role("dialog").count() == 0
        yaml_text = editor.input_value()
        assert "factory-ci:" in yaml_text and "mode: observe" in yaml_text
        page.wait_for_timeout(_BEAT_MS)
        page.get_by_role("button", name="Verify").scroll_into_view_if_needed()
        page.get_by_role("button", name="Verify").click()
        expect(page.get_by_text("Verified vs last", exact=False).last).to_be_visible(
            timeout=30_000
        )
        page.wait_for_timeout(_BEAT_MS)
        editor.fill(yaml_text.replace("mode: observe", "mode: live", 1))
        page.wait_for_timeout(_BEAT_MS)
        page.get_by_role("button", name="Verify").click()
        expect(page.get_by_text("Verified vs last", exact=False).last).to_be_visible(
            timeout=30_000
        )
        page.get_by_role("button", name="Save", exact=True).click()
        expect(page.get_by_text("intake v1", exact=False).first).to_be_visible(timeout=30_000)
        page.wait_for_timeout(_BEAT_MS)
        intake = _get(base_url, f"/v1/projects/{project_id}/factory/channels/intake")
        assert intake["version"] == 1 and "mode: live" in intake["yaml"]

        # 5. Repo-ingress channel seeded off-camera with no bot/webhook
        # (subgroup repair is admin-only, so Repair/Unlink film here).
        # One signed issue seeds its stream before repair/unlink.
        repo_binding = _post(
            base_url,
            f"/v1/projects/{project_id}/gitlab/links",
            {
                "instance_url": gitlab.base_url,
                "gitlab_project_id": 43,
                "project_path": "innersource/payments-web",
                "allow_private_instance": True,
            },
        )
        repo_receiver = f"/v1/projects/{project_id}/gitlab/webhooks/{repo_binding['id']}"
        assert (
            _signed_delivery(
                base_url,
                repo_receiver,
                repo_binding["webhook_secret"],
                {
                    "object_kind": "issue",
                    "user": {"username": "dev"},
                    "project": {"id": 43},
                    "labels": [{"title": "factory"}],
                    "object_attributes": {
                        "iid": 7,
                        "action": "open",
                        "title": "Widget is broken",
                        "description": "Please fix",
                        "url": f"{gitlab.base_url}/innersource/payments-web/-/issues/7",
                        "confidential": False,
                    },
                },
            )
            == 200
        )
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            items = _get(base_url, f"/v1/projects/{project_id}/factory/channels/events")["items"]
            if any(i["type"] == "issue_opened" for i in items):
                break
            time.sleep(0.5)
        else:
            raise AssertionError(f"repo channel events never settled: {items}")

        page.goto(
            f"{base_url}/projects/{name}?projectId={project_id}&tab=channels",
            wait_until="domcontentloaded",
        )
        switcher = page.get_by_label("Switch channel")
        for _attempt in range(4):
            try:
                expect(switcher).to_be_visible(timeout=20_000)
                break
            except AssertionError:
                page.reload(wait_until="domcontentloaded")
        expect(switcher).to_be_visible(timeout=60_000)
        switcher.click()
        page.get_by_role("option").filter(has_text="innersource/payments-web").click()
        expect(page.get_by_text("Issue opened").first).to_be_visible(timeout=30_000)
        page.wait_for_timeout(_BEAT_MS)

        # ⋯ menu -> Repair dialog: maintainer token once, bot Developer.
        page.get_by_role("button", name="Channel actions").click()
        expect(page.get_by_role("menuitem", name="Repair")).to_be_visible()
        expect(page.get_by_role("menuitem", name="Unlink")).to_be_visible()
        page.wait_for_timeout(_BEAT_MS)
        page.get_by_role("menuitem", name="Repair").click()
        expect(page.get_by_role("dialog", name="Repair innersource/payments-web")).to_be_visible(
            timeout=30_000
        )
        expect(page.get_by_text("bot stays a Developer", exact=False)).to_be_visible()
        page.get_by_label("Maintainer token (once, not stored)").fill(_MAINTAINER_TOKEN)
        page.wait_for_timeout(_BEAT_MS)
        page.get_by_role("button", name="Repair bot + webhook").click()
        expect(page.get_by_text("Repair complete: bot and webhook are healthy.")).to_be_visible(
            timeout=30_000
        )
        expect(page.get_by_text("Developer bot recreated", exact=False).first).to_be_visible()
        page.wait_for_timeout(_BEAT_MS * 2)
        created = gitlab.captured("POST", "/projects/43/access_tokens")
        assert len(created) == 1 and created[0]["token"] == _MAINTAINER_TOKEN
        assert created[0]["body"]["access_level"] == 30
        repo_hooks = gitlab.captured("POST", "/projects/43/hooks")
        assert len(repo_hooks) == 1 and repo_hooks[0]["token"] == _BOT_TOKEN
        assert _MAINTAINER_TOKEN not in page.content()

        # ⋯ menu -> Unlink confirm: webhook removed, channel disabled,
        # stream/audit kept.
        page.get_by_role("button", name="Channel actions").click()
        page.wait_for_timeout(_BEAT_MS)
        page.get_by_role("menuitem", name="Unlink").click()
        expect(page.get_by_role("dialog", name="Unlink innersource/payments-web?")).to_be_visible(
            timeout=30_000
        )
        expect(page.get_by_text("webhook will be removed", exact=False)).to_be_visible()
        expect(page.get_by_text("stream and audit history are kept", exact=False)).to_be_visible()
        page.wait_for_timeout(_BEAT_MS)
        page.get_by_role("button", name="Unlink channel").click()
        expect(
            page.get_by_text(
                "Channel unlinked: webhook removed and channel disabled.",
                exact=False,
            )
        ).to_be_visible(timeout=30_000)
        page.wait_for_timeout(_BEAT_MS)
        removed = gitlab.captured("DELETE", "/projects/43/hooks/8")
        assert len(removed) == 1 and removed[0]["token"] == _BOT_TOKEN
        assert not [hook for hook in gitlab.hooks if hook["id"] == 8]

        # Switch back: channel disabled, its stream row is kept.
        page.get_by_label("Switch channel").click()
        page.get_by_role("option").filter(has_text="innersource/payments-web").click()
        expect(page.get_by_text("disabled", exact=True).first).to_be_visible(timeout=30_000)
        expect(page.get_by_text("Issue opened").first).to_be_visible(timeout=30_000)
        page.wait_for_timeout(_BEAT_MS * 2)
        links = _get(base_url, f"/v1/projects/{project_id}/gitlab/links")["data"]
        repo_link = next(link for link in links if link["id"] == repo_binding["id"])
        assert repo_link["state"] == "disabled"


@_DESKTOP
def test_slack_admin_add_channel_observe_mention(
    page: Page, channels_server: tuple[str, Path]
) -> None:
    """Mock Slack: admin workspace, manager add channel, observe mention."""
    base_url, _ = channels_server
    name = f"factory-slack-{uuid.uuid4().hex[:6]}"
    project_id = _post(
        base_url, "/v1/projects", {"name": name, "config": {"host_type": "managed"}}
    )["id"]
    httpx.put(
        f"{base_url}/v1/projects/{project_id}/factory",
        json={"enabled": True},
        timeout=30,
        trust_env=False,
    ).raise_for_status()
    page.goto(f"{base_url}/settings/admin-channels", wait_until="domcontentloaded")
    expect(page.get_by_text("Slack workspaces", exact=True)).to_be_visible(timeout=60_000)
    page.get_by_label("Slack bot token").fill("xoxb-bot")
    page.get_by_label("Slack signing secret").fill("slack-signing-secret")
    page.get_by_label("Slack admin token").fill("xoxp-admin")
    page.wait_for_timeout(_BEAT_MS)
    page.get_by_role("button", name="Connect Slack workspace").click()
    expect(page.get_by_text("Acme · connected")).to_be_visible(timeout=30_000)
    page.wait_for_timeout(_BEAT_MS)
    page.goto(
        f"{base_url}/projects/{name}?projectId={project_id}&tab=channels",
        wait_until="domcontentloaded",
    )
    add = page.get_by_role("button", name="Add Slack").first
    expect(add).to_be_visible(timeout=60_000)
    add.click()
    expect(page.get_by_role("dialog", name="Add Slack channel")).to_be_visible(timeout=30_000)
    page.get_by_label("Slack channel ID").fill("C0123ABCD")
    page.get_by_label("Slack user token").fill("xoxp-user")
    page.wait_for_timeout(_BEAT_MS)
    page.get_by_role("button", name="Check Channel Manager + connect").click()
    expect(page.get_by_text("connected in observe mode", exact=False)).to_be_visible(
        timeout=30_000
    )
    workspaces = _get(base_url, "/v1/slack/workspaces")["data"]
    events_path = workspaces[0]["events_path"]
    payload = {
        "type": "event_callback",
        "team_id": "T0123ABCD",
        "event_id": "EvSlack1",
        "event": {
            "type": "app_mention",
            "user": "U0123ABCD",
            "channel": "C0123ABCD",
            "ts": "1700000000.000100",
            "text": "<@UBOT12345> please fix",
        },
    }
    body = json.dumps(payload).encode()
    ts = str(int(time.time()))
    sig = (
        "v0="
        + hmac.new(
            b"slack-signing-secret", b"v0:" + ts.encode() + b":" + body, hashlib.sha256
        ).hexdigest()
    )
    resp = httpx.post(
        f"{base_url}{events_path}",
        content=body,
        headers={"x-slack-request-timestamp": ts, "x-slack-signature": sig},
        timeout=30,
        trust_env=False,
    )
    assert resp.status_code == 200, resp.text
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        items = _get(base_url, f"/v1/projects/{project_id}/factory/channels/events")["items"]
        if any(i["source"] == "slack" and i["decision"] == "would_route" for i in items):
            break
        time.sleep(0.5)
    else:
        raise AssertionError(items)
    page.get_by_role("link", name="Board", exact=True).click()
    page.wait_for_timeout(_BEAT_MS)
    page.get_by_role("link", name="Channels", exact=True).click()
    expect(page.get_by_text("Mention", exact=True).first).to_be_visible(timeout=60_000)
    expect(page.get_by_text("Would wake Lead", exact=False).first).to_be_visible()
    page.wait_for_timeout(_BEAT_MS * 3)
