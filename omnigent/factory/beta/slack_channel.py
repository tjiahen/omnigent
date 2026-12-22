"""Slack preset + Events API receiver for Channels intake.

Anti-corruption layer: ``normalize_slack_event`` is the only place Slack
payload field names exist. Verified deliveries durably enqueue into the
shared Channels stream/gate and ack fast; observe rules record only,
live rules wake Lead with a bound reply destination (channel + thread).
The existing polling Slack manager is untouched: one ingress per channel
is the operator's choice, and intake defaults to observe.
"""

# No future annotations: FastAPI reads the dependency annotations.
import asyncio
import hashlib
import hmac
import json
import re
import time
from typing import Any

from fastapi import APIRouter, Depends, Request
from pydantic import BaseModel, ConfigDict, Field

from omnigent.errors import ErrorCode, OmnigentError
from omnigent.factory.beta import channels, gitlab_secrets, slack_api
from omnigent.factory.beta.routes import BetaCaller, BetaGate
from omnigent.factory.beta.slack_link import BINDING_KIND, CHANNEL_ID, record
from omnigent.factory.beta.store import WORKSPACE_SCOPE
from omnigent.server.auth import effective_admin
from omnigent.server.routes._auth_helpers import require_user
from omnigent.server.routes.scheduled_task_permissions import request_from_agent

WORKSPACE_KIND = "slack_workspace"
SECRET_PROVIDER = "factory_slack"
MAX_BODY_BYTES = 1_000_000
_TS = re.compile(r"[0-9]{1,12}\.[0-9]{1,8}")


def verify_delivery(secret: str, headers: Any, body: bytes) -> bool:
    """Slack ``v0`` signature: HMAC over ``v0:{timestamp}:{raw body}``.

    Fail closed: empty secret, missing/stale timestamp or a signature
    without the ``v0=`` prefix never verifies.
    """
    if not secret:
        return False
    timestamp = headers.get("x-slack-request-timestamp") or ""
    signature = headers.get("x-slack-signature") or ""
    if not timestamp.isdigit() or not signature.startswith("v0="):
        return False
    if abs(time.time() - int(timestamp)) > 300:
        return False
    expected = (
        "v0="
        + hmac.new(
            secret.encode(), b"v0:" + timestamp.encode() + b":" + body, hashlib.sha256
        ).hexdigest()
    )
    return hmac.compare_digest(expected, signature)


def _text(value: Any) -> str:
    return value if isinstance(value, str) else ""


def normalize_slack_event(
    payload: dict[str, Any], binding_id: str, binding: dict[str, Any]
) -> dict[str, Any]:
    """Slack preset: one Events API payload -> one Factory event."""
    raw = payload.get("event") if isinstance(payload.get("event"), dict) else {}
    raw_type = _text(raw.get("type"))
    subtype = _text(raw.get("subtype"))
    channel_id = _text(raw.get("channel"))
    message_ts = _text(raw.get("ts"))
    thread_ts = _text(raw.get("thread_ts"))
    root_ts = thread_ts if _TS.fullmatch(thread_ts) else message_ts
    is_thread = bool(thread_ts and thread_ts != message_ts)
    team_id = _text(payload.get("team_id")) or _text(binding.get("team_id"))
    actor = _text(raw.get("user"))
    is_bot = bool(
        raw.get("bot_id")
        or subtype == "bot_message"
        or (binding.get("bot_user_id") and actor == binding["bot_user_id"])
    )
    if raw_type == "app_mention" and not subtype:
        event_type = "slack_mention"
    elif raw_type == "message" and not subtype:
        event_type = "slack_thread_reply" if is_thread else "slack_message"
    else:
        # Edits, deletes, joins, bot echoes: stream-only, never force-fit.
        event_type = "unmapped_event"
    permalink = ""
    if channel_id and _TS.fullmatch(message_ts):
        permalink = (
            f"https://slack.com/archives/{channel_id}/p{message_ts.replace('.', '')}"
            f"?thread_ts={root_ts}&cid={channel_id}"
        )
    return {
        "source": "slack",
        "type": event_type,
        "entity_kind": "slack_thread",
        "entity_number": None,
        "entity_key": f"{binding_id}:slack:{team_id}:{channel_id}:{root_ts}",
        "action": raw_type,
        "actor": actor,
        "is_bot": is_bot,
        "title": f"#{binding.get('channel_name') or channel_id}",
        "body": _text(raw.get("text")),
        "url": permalink,
        "labels": [],
        "branch": "",
        "draft": False,
        "tracked": False,
        "confidential": False,
        "status": "",
        "commit": "",
        "project_ref": team_id,
        "run_id": None,
        "failed_jobs": [],
        "synthetic_test": False,
        "channel_id": channel_id,
        "thread_ts": root_ts,
        "is_thread": is_thread,
        "team_id": team_id,
        "reply_destination": {
            "source": "slack",
            "team_id": team_id,
            "channel_id": channel_id,
            "thread_ts": root_ts,
        },
    }


def slack_binding(store: Any, project_id: str, binding_id: str) -> dict[str, Any]:
    """The project's Slack binding payload, or raise NOT_FOUND."""
    doc = store.get_doc(project_id, BINDING_KIND, binding_id)
    if doc is None or doc.payload.get("v") != 1:
        raise OmnigentError("Project not found", code=ErrorCode.NOT_FOUND)
    payload = dict(doc.payload)
    workspace_id = _text(payload.get("workspace_id"))
    if workspace_id:
        workspace = _workspace_payload(store, workspace_id, resolve=False)
        if workspace is None or workspace.get("state") != "connected":
            payload["workspace_state"] = "disconnected"
    return payload


def workspace_id_for(team_id: str) -> str:
    return hashlib.sha256(f"slack|{team_id}".encode()).hexdigest()[:32]


def _workspace_payload(
    store: Any, workspace_id: str, *, resolve: bool = False
) -> dict[str, Any] | None:
    doc = store.get_doc(WORKSPACE_SCOPE, WORKSPACE_KIND, workspace_id)
    if doc is None or doc.payload.get("v") != 1:
        return None
    payload = dict(doc.payload)
    if resolve:
        payload = gitlab_secrets.resolve(
            store,
            payload,
            scope="slack-workspace",
            doc_id=workspace_id,
            user_id=payload.get("connected_by"),
            provider=SECRET_PROVIDER,
        )
    return payload


def _workspace_json(workspace_id: str, payload: dict[str, Any]) -> dict[str, Any]:
    return {
        "object": "slack_workspace",
        "id": workspace_id,
        "team_id": payload.get("team_id"),
        "team_name": payload.get("team_name"),
        "bot_user_id": payload.get("bot_user_id"),
        "state": payload.get("state", "needs_repair"),
        "signing_secret_configured": gitlab_secrets.secret_configured(payload, "signing_secret"),
        "bot_token_configured": gitlab_secrets.secret_configured(payload, "bot_token"),
        "admin_token_configured": gitlab_secrets.secret_configured(payload, "admin_token"),
        "connected_by": payload.get("connected_by"),
        "connected_at": payload.get("connected_at"),
        "events_path": f"/v1/slack/events/{workspace_id}",
    }


def list_workspaces(store: Any) -> list[dict[str, Any]]:
    items = []
    after = None
    while True:
        page = store.list_docs(WORKSPACE_SCOPE, WORKSPACE_KIND, after=after, limit=100)
        items.extend(
            _workspace_json(doc.key, doc.payload)
            for doc in page.items
            if doc.payload.get("v") == 1
        )
        if page.next_cursor is None:
            return items
        after = page.next_cursor


def handle_delivery(
    factory: Any,
    project: Any,
    binding_id: str,
    binding: dict[str, Any],
    payload: dict[str, Any],
) -> dict[str, Any]:
    """Translate, durably enqueue, ack. Dedupe key is Slack's event_id."""
    event = normalize_slack_event(payload, binding_id, binding)
    delivery_id = (
        _text(payload.get("event_id"))
        or hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()
    )
    claim = channels.enqueue_delivery(factory.beta, project, binding_id, event, delivery_id)
    if claim is None:
        raise OmnigentError(
            "The delivery could not be recorded; retry",
            code=ErrorCode.FACTORY_ROUTER_UNAVAILABLE,
        )
    return {
        "object": "slack_delivery",
        "status": "accepted" if claim["inserted"] else "duplicate",
        "queued": bool(claim["inserted"]),
    }


async def _read_body(request: Request) -> bytes:
    body = b""
    async for chunk in request.stream():
        body += chunk
        if len(body) > MAX_BODY_BYTES:
            raise OmnigentError("The delivery is too large", code=ErrorCode.INVALID_INPUT)
    return body


class SlackWorkspaceBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    bot_token: str = Field(default="", max_length=512)
    signing_secret: str = Field(default="", max_length=512)
    admin_token: str = Field(default="", max_length=512)


class SlackConnectBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    workspace_id: str = Field(min_length=1, max_length=64)
    channel_id: str = Field(min_length=1, max_length=32)
    user_token: str = Field(min_length=1, max_length=512)


def _require_admin(request: Request, gate: BetaGate) -> str | None:
    factory = request.app.state.factory
    if factory is None or not factory.may_be_enabled() or not factory.beta_ready():
        raise OmnigentError("Project not found", code=ErrorCode.NOT_FOUND)
    if request_from_agent(request):
        raise OmnigentError("Only a person can do this, not an agent", code=ErrorCode.FORBIDDEN)
    user_id = require_user(request, gate.auth_provider)
    permissions = getattr(request.app.state, "permission_store", None)
    is_admin = permissions is None or bool(
        user_id and effective_admin(permissions.is_admin(user_id))
    )
    if not is_admin:
        raise OmnigentError(
            "Only an Omnigent admin can connect a Slack workspace. "
            "Ask an admin to connect it in Settings → Admin → Channels.",
            code=ErrorCode.FORBIDDEN,
        )
    return user_id


def add_routes(router: APIRouter, gate: BetaGate) -> None:
    """Admin workspace setup, manager-verified connect, Events receiver."""
    reader = Depends(gate.project())
    owner = Depends(gate.project(owner_only=True))

    @router.get("/v1/slack/workspaces")
    async def list_slack_workspaces_admin(request: Request) -> dict[str, Any]:
        _require_admin(request, gate)
        data = await asyncio.to_thread(list_workspaces, request.app.state.factory.beta)
        return {"object": "list", "data": data}

    @router.post("/v1/slack/workspaces")
    async def connect_slack_workspace(
        request: Request, body: SlackWorkspaceBody
    ) -> dict[str, Any]:
        actor = _require_admin(request, gate)
        factory = request.app.state.factory

        def connect() -> dict[str, Any]:
            store = factory.beta
            bot_token = body.bot_token.strip()
            signing_secret = body.signing_secret.strip()
            admin_token = body.admin_token.strip()
            auth = slack_api.auth_test(bot_token) if bot_token else None
            if bot_token and auth is None:
                raise OmnigentError("Slack bot token was rejected", code=ErrorCode.INVALID_INPUT)
            team_id = _text(auth.get("team_id")) if auth else ""
            existing_id = workspace_id_for(team_id) if team_id else ""
            existing = (
                _workspace_payload(store, existing_id, resolve=True) if existing_id else None
            )
            if not bot_token or not signing_secret:
                # Reconnect/rotate one field: find the sole workspace to keep.
                workspaces = list_workspaces(store)
                if len(workspaces) != 1:
                    raise OmnigentError(
                        "Bot token and signing secret are required to connect a Slack workspace",
                        code=ErrorCode.INVALID_INPUT,
                    )
                existing_id = workspaces[0]["id"]
                existing = _workspace_payload(store, existing_id, resolve=True)
                team_id = _text(existing.get("team_id")) if existing else ""
                bot_token = bot_token or _text(existing.get("bot_token"))
                signing_secret = signing_secret or _text(existing.get("signing_secret"))
                auth = slack_api.auth_test(bot_token)
                if auth is None or _text(auth.get("team_id")) != team_id:
                    raise OmnigentError(
                        "Slack bot token was rejected", code=ErrorCode.INVALID_INPUT
                    )
            if admin_token:
                admin_auth = slack_api.auth_test(admin_token)
                if admin_auth is None or _text(admin_auth.get("team_id")) != team_id:
                    raise OmnigentError(
                        "Slack admin token was rejected or is for another workspace",
                        code=ErrorCode.INVALID_INPUT,
                    )
            workspace_id = workspace_id_for(team_id)
            payload = {
                "v": 1,
                "team_id": team_id,
                "team_name": _text(auth.get("team")) if auth else None,
                "bot_user_id": _text(auth.get("user_id")) if auth else None,
                "state": "connected",
                "connected_by": actor,
                "connected_at": int(time.time()),
                "bot_token": bot_token,
                "signing_secret": signing_secret,
                "admin_token": admin_token or _text(existing.get("admin_token"))
                if existing
                else admin_token,
            }
            protected = gitlab_secrets.protect(
                store,
                payload,
                scope="slack-workspace",
                doc_id=workspace_id,
                user_id=actor,
                provider=SECRET_PROVIDER,
            )
            store.put_doc(WORKSPACE_SCOPE, WORKSPACE_KIND, workspace_id, protected)
            return _workspace_json(workspace_id, protected)

        return await asyncio.to_thread(connect)

    @router.delete("/v1/slack/workspaces/{workspace_id}")
    async def disconnect_slack_workspace(request: Request, workspace_id: str) -> dict[str, Any]:
        actor = _require_admin(request, gate)
        factory = request.app.state.factory

        def disconnect() -> dict[str, Any]:
            store = factory.beta
            payload = _workspace_payload(store, workspace_id)
            if payload is None:
                raise OmnigentError("Slack workspace not found", code=ErrorCode.NOT_FOUND)
            purged = gitlab_secrets.purge(
                store, payload, scope="slack-workspace", doc_id=workspace_id, user_id=actor
            )
            purged.update(state="disconnected", connected_by=actor)
            store.put_doc(WORKSPACE_SCOPE, WORKSPACE_KIND, workspace_id, purged)
            return {**_workspace_json(workspace_id, purged), "secrets_purged": True}

        return await asyncio.to_thread(disconnect)

    @router.get("/v1/projects/{project_id}/slack/workspaces")
    async def list_slack_workspaces(
        request: Request, caller: BetaCaller = reader
    ) -> dict[str, Any]:
        del caller
        data = await asyncio.to_thread(list_workspaces, request.app.state.factory.beta)
        return {
            "object": "list",
            "data": [
                {k: v for k, v in item.items() if k != "connected_by"}
                for item in data
                if item["state"] == "connected"
            ],
        }

    @router.post("/v1/projects/{project_id}/slack/channel-intake/connect")
    async def connect_slack_channel(
        request: Request, body: SlackConnectBody, caller: BetaCaller = owner
    ) -> dict[str, Any]:
        factory = request.app.state.factory

        def connect() -> dict[str, Any]:
            from omnigent.factory.beta.slack_link import _claim_link, _link_for

            store = factory.beta
            channel_id = body.channel_id.strip().upper()
            if not CHANNEL_ID.fullmatch(channel_id):
                raise OmnigentError(
                    "Give a Slack channel id like C0123ABCD", code=ErrorCode.INVALID_INPUT
                )
            workspace = _workspace_payload(store, body.workspace_id, resolve=True)
            if workspace is None or workspace.get("state") != "connected":
                raise OmnigentError(
                    "That Slack workspace is not connected. Ask an admin to connect it in "
                    "Settings → Admin → Channels.",
                    code=ErrorCode.CONFLICT,
                )
            team_id = _text(workspace.get("team_id"))
            # One-time user token proves who is connecting; never stored.
            user_auth = slack_api.auth_test(body.user_token.strip())
            if user_auth is None or _text(user_auth.get("team_id")) != team_id:
                raise OmnigentError(
                    "Slack user token was rejected or is for another workspace",
                    code=ErrorCode.FORBIDDEN,
                )
            slack_user_id = _text(user_auth.get("user_id"))
            channel = slack_api.channel_info(_text(workspace.get("bot_token")), channel_id)
            if channel is None or channel.get("is_member") is False:
                raise OmnigentError(
                    "Slack channel not found, or the bot is not in it. Invite the bot first.",
                    code=ErrorCode.INVALID_INPUT,
                )
            manager_check = slack_api.is_channel_manager(
                _text(workspace.get("admin_token")) or _text(workspace.get("bot_token")),
                user_id=slack_user_id,
                channel_id=channel_id,
                team_id=team_id,
            )
            if manager_check is None:
                raise OmnigentError(
                    "Could not verify Slack Channel Manager role. This needs an Enterprise "
                    "admin token with admin.roles:read in Admin → Channels setup.",
                    code=ErrorCode.CONFLICT,
                )
            if not manager_check:
                raise OmnigentError(
                    "Only a Slack Channel Manager or Channel Admin can connect this channel.",
                    code=ErrorCode.FORBIDDEN,
                )
            existing = _link_for(store, caller.project.id, channel_id)
            if existing is not None and existing.get("manager_task_id"):
                raise OmnigentError(
                    "This channel already uses the polling Slack manager. One channel, "
                    "one ingress: unlink the manager before enabling Events intake.",
                    code=ErrorCode.CONFLICT,
                )
            if existing is not None and existing.get("workspace_id") not in (
                None,
                body.workspace_id,
            ):
                raise OmnigentError(
                    "This channel is already connected through another Slack workspace.",
                    code=ErrorCode.CONFLICT,
                )
            link = existing or _claim_link(
                store,
                caller.project.id,
                channel_id,
                team_id=team_id,
                channel_name=_text(channel.get("name")) or None,
                actor=caller.user_id,
                factory=factory,
            )
            store.update_claim_metadata(
                caller.project.id,
                BINDING_KIND,
                link["id"],
                {
                    "workspace_id": body.workspace_id,
                    "team_id": team_id,
                    "channel_name": _text(channel.get("name")) or link.get("channel_name"),
                    "bot_user_id": workspace.get("bot_user_id"),
                    "intake_enabled": True,
                    "verified_manager_user_id": slack_user_id,
                    "desired_state": "active",
                },
                claim_kind="slack_channel",
            )
            return {
                **link,
                "workspace_id": body.workspace_id,
                "team_id": team_id,
                "channel_name": _text(channel.get("name")) or link.get("channel_name"),
                "intake_enabled": True,
                "events_path": f"/v1/slack/events/{body.workspace_id}",
            }

        return await asyncio.to_thread(connect)

    @router.post("/v1/slack/events/{workspace_id}")
    async def slack_events(request: Request, workspace_id: str) -> dict[str, Any]:
        factory = request.app.state.factory
        if factory is None or not factory.may_be_enabled() or not factory.beta_ready():
            raise OmnigentError("Project not found", code=ErrorCode.NOT_FOUND)
        body = await _read_body(request)

        def process() -> dict[str, Any]:
            workspace = _workspace_payload(factory.beta, workspace_id, resolve=True)
            if workspace is None:
                raise OmnigentError(
                    "Slack intake is not configured. Ask an admin to connect the Slack "
                    "workspace in Settings → Admin → Channels.",
                    code=ErrorCode.STORAGE_UNAVAILABLE,
                )
            if workspace.get("state") != "connected":
                return {"status": "ignored_disabled"}
            secret = _text(workspace.get("signing_secret"))
            if not secret:
                raise OmnigentError(
                    "Slack intake is not configured. Ask an admin to connect the Slack "
                    "workspace in Settings → Admin → Channels.",
                    code=ErrorCode.STORAGE_UNAVAILABLE,
                )
            if not verify_delivery(secret, request.headers, body):
                raise OmnigentError("The delivery could not be verified", code=ErrorCode.FORBIDDEN)
            try:
                payload = json.loads(body or b"{}")
            except ValueError:
                raise OmnigentError(
                    "The delivery is not JSON", code=ErrorCode.INVALID_INPUT
                ) from None
            if not isinstance(payload, dict):
                raise OmnigentError(
                    "The delivery is not a Slack event", code=ErrorCode.INVALID_INPUT
                )
            if payload.get("type") == "url_verification":
                return {"challenge": _text(payload.get("challenge"))}
            if payload.get("type") != "event_callback":
                raise OmnigentError(
                    "The delivery is not a Slack event", code=ErrorCode.INVALID_INPUT
                )
            raw = payload.get("event") if isinstance(payload.get("event"), dict) else {}
            channel_id = _text(raw.get("channel"))
            team_id = _text(payload.get("team_id"))
            if not team_id or team_id != _text(workspace.get("team_id")):
                raise OmnigentError(
                    "The delivery is for another Slack workspace", code=ErrorCode.FORBIDDEN
                )
            from omnigent.factory.beta.slack_link import CLAIM_HOLDER_KEY, CLAIM_KIND
            from omnigent.factory.beta.store import WORKSPACE_SCOPE

            claim = factory.beta.get_doc(WORKSPACE_SCOPE, CLAIM_KIND, channel_id)
            if claim is None:
                return {"status": "ignored_unclaimed"}
            project_id = _text(claim.payload.get("project_id"))
            binding_id = _text(claim.payload.get(CLAIM_HOLDER_KEY))
            project = factory.project(project_id)
            if project is None or not factory.project_active(project):
                return {"status": "ignored_disabled"}
            binding = slack_binding(factory.beta, project.id, binding_id)
            if (
                not binding.get("intake_enabled")
                or binding.get("workspace_id") != workspace_id
                or binding.get("desired_state", "active") != "active"
                or binding.get("workspace_state") == "disconnected"
                or binding.get("manager_task_id")
            ):
                return {"status": "ignored_disabled"}
            result = handle_delivery(factory, project, binding_id, binding, payload)
            record(
                factory.beta,
                project.id,
                "channel_delivery",
                binding_id=binding_id,
                channel_id=binding.get("channel_id"),
                status=result["status"],
            )
            return result

        result = await asyncio.to_thread(process)
        if result.get("queued"):
            from omnigent.factory.beta.gitlab_link import ensure_worker

            ensure_worker(request.app, factory)
        return result
