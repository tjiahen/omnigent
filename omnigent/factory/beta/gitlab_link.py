"""Linking a Factory project to GitLab projects.

Each link is a ``gitlab_binding`` document under the project, keyed by its own
id, that names one GitLab project on one instance. Each GitLab project is
claimed once per workspace by a ``gitlab_project`` document, mirroring Slack
channel links. Unlinking disables the binding, clears its service token,
removes its per-repo webhook (never a subgroup group webhook) and releases
the claim in one transaction, keeping the binding, stream and audit history;
relinking reactivates the same binding and reclaims the repo.
Project readers see sanitized link metadata. Only the owner can change links,
read their audit, or see the webhook secret, because linked projects reach
agents using the owner's authority. Inbound is a webhook verified by its
first delivery, which flips the link to active. The owner may also configure
a service account token (group access or service-user token) for GraphQL
enrichment; it lives only in the encrypted credential store
payload, is never serialised back, and expiry or rejection surfaces as
needs-repair.
"""

# No ``from __future__ import annotations``: FastAPI reads the dependency annotations.
import asyncio
import base64
import contextlib
import datetime
import hashlib
import ipaddress
import json
import logging
import os
import secrets
import time
import uuid
from typing import Any
from urllib.parse import quote, urlencode, urlparse

from fastapi import APIRouter, Depends, Query, Request
from fastapi.responses import RedirectResponse
from pydantic import BaseModel, ConfigDict, Field, field_validator

from omnigent.errors import ErrorCode, OmnigentError
from omnigent.factory.beta import (
    channel_state,
    channels,
    gitlab_api,
    gitlab_forwarding,
    gitlab_secrets,
)
from omnigent.factory.beta.gitlab_forwarding import (
    AUDIT_STREAM,
    claim_key,
    drain_project,
    handle_delivery,
    record,
    verify_delivery,
)
from omnigent.factory.beta.routes import BetaCaller, BetaGate
from omnigent.factory.beta.store import (
    DAY_RANGE_MAX,
    PAGE_MAX,
    WORKSPACE_SCOPE,
    BetaClaimTakenError,
    Page,
    SqlAlchemyBetaFactoryStore,
    day_of,
)
from omnigent.factory.mentions import person_display_name
from omnigent.factory.runtime import FactoryRuntime
from omnigent.factory.ticket_store import parse_id
from omnigent.server.auth import LEVEL_READ, effective_admin
from omnigent.server.feature_flags import Feature
from omnigent.server.routes._auth_helpers import require_user
from omnigent.server.routes.scheduled_task_permissions import request_from_agent

_logger = logging.getLogger(__name__)

# Tests turn this off and drain explicitly with an injected clock.
WORKER_AUTOSTART = True
WORKER_TICK_SECONDS = 2.0
WORKER_BACKOFF_MAX_SECONDS = 30.0
_WORKER_BACKOFF_FACTORS = (1.0, 2.0, 4.0, 7.5, 15.0)
WORKER_RESCAN_SECONDS = 30.0
WORKER_MAX_PROJECTS = 4
_worker_task: asyncio.Task[None] | None = None
# Per-project idle polling state: project_id -> (idle_streak, next_poll_at).
_project_backoff: dict[str, tuple[int, float]] = {}
_project_wake_seq: dict[str, int] = {}


def _backoff_interval(idle_streak: int) -> float:
    """Return the idle poll interval after *idle_streak* empty drains."""
    factor = _WORKER_BACKOFF_FACTORS[min(max(idle_streak, 0), len(_WORKER_BACKOFF_FACTORS) - 1)]
    return min(WORKER_TICK_SECONDS * factor, max(WORKER_BACKOFF_MAX_SECONDS, WORKER_TICK_SECONDS))


def wake_project(project_id: str) -> None:
    """Clear idle polling backoff so *project_id* drains on the next worker tick."""
    _project_backoff.pop(project_id, None)
    _project_wake_seq[project_id] = _project_wake_seq.get(project_id, 0) + 1


BINDING_KIND, CLAIM_KIND = "gitlab_binding", "gitlab_project"
SUBGROUP_KIND = "gitlab_subgroup"
SUBGROUP_PROOF_KIND = "gitlab_subgroup_proof"
WORKSPACE_OAUTH_STATE_KIND = "gitlab_workspace_oauth_state"
OAUTH_STATE_TTL_SECONDS = 600
LINK_LOOKUP_LIMIT = 100
WEBHOOK_BODY_MAX = 1_000_000
ACCESS_LEVEL_LABELS = {30: "Developer", 40: "Maintainer", 50: "Owner"}
DEFAULT_MIN_ACCESS_LEVEL = 40


def _access_label(level: int) -> str:
    return ACCESS_LEVEL_LABELS.get(level, f"access level {level}")


def _min_access_level(payload: dict[str, Any]) -> int:
    level = payload.get("min_access_level")
    return level if level in ACCESS_LEVEL_LABELS else DEFAULT_MIN_ACCESS_LEVEL


class GitLabLinkBody(BaseModel):
    """The GitLab project to link the Factory project to."""

    model_config = ConfigDict(extra="forbid")

    instance_url: str = Field(max_length=300, description="e.g. https://gitlab.example.com")
    gitlab_project_id: int = Field(gt=0, description="The GitLab project's numeric id.")
    project_path: str | None = Field(default=None, max_length=300)
    bot_username: str | None = Field(default=None, max_length=100)
    allow_private_instance: bool = False


class GitLabCreateBotBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    maintainer_token: str = Field(min_length=1, max_length=512)
    expires_at: int | None = None


class GitLabChannelRepairBody(BaseModel):
    """Optional one-time maintainer token for repo-ingress repair.

    Used once to recreate the Developer bot + webhook, then discarded;
    never stored. Subgroup-ingress repair refuses it: the subgroup bot
    is admin-managed.
    """

    model_config = ConfigDict(extra="forbid")
    maintainer_token: str | None = Field(default=None, min_length=1, max_length=512)


class GitLabServiceAccountBody(BaseModel):
    """The service account token to store, encrypted, for one link."""

    model_config = ConfigDict(extra="forbid")

    token: str = Field(min_length=1, max_length=512)
    expires_at: int | None = Field(default=None, gt=0)


class _MinAccessBody(BaseModel):
    min_access_level: int | None = None

    @field_validator("min_access_level")
    @classmethod
    def _known_access_level(cls, value: int | None) -> int | None:
        if value is not None and value not in ACCESS_LEVEL_LABELS:
            raise ValueError(
                "min_access_level must be 30 (Developer), 40 (Maintainer) or 50 (Owner)"
            )
        return value


class GitLabSubgroupBody(_MinAccessBody):
    model_config = ConfigDict(extra="forbid")
    instance_url: str = Field(max_length=300)
    group_path: str = Field(min_length=1, max_length=300)
    token: str = Field(min_length=1, max_length=512)
    webhook_secret: str | None = Field(default=None, max_length=500)
    expires_at: int | None = Field(default=None, gt=0)
    allow_private_instance: bool = False


class GitLabSubgroupUpdateBody(_MinAccessBody):
    """Edit one subgroup connection; blank token/secret keep the stored values."""

    model_config = ConfigDict(extra="forbid")
    instance_url: str | None = Field(default=None, max_length=300)
    group_path: str | None = Field(default=None, min_length=1, max_length=300)
    token: str | None = Field(default=None, min_length=1, max_length=512)
    webhook_secret: str | None = Field(default=None, max_length=512)
    expires_at: int | None = Field(default=None, gt=0)
    clear_expires_at: bool = False
    allow_private_instance: bool | None = None


class GitLabSubgroupOAuthStartBody(_MinAccessBody):
    """Admin subgroup OAuth start; group-owned app paste or env app."""

    model_config = ConfigDict(extra="forbid")
    instance_url: str = Field(max_length=300)
    group_path: str = Field(min_length=1, max_length=300)
    allow_private_instance: bool = False
    oauth_client_id: str | None = Field(default=None, max_length=300)
    oauth_client_secret: str | None = Field(default=None, max_length=500)


class GitLabMaintainerReposBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    maintainer_token: str = Field(default="", max_length=512)  # blank = identity proof


class GitLabSelectReposBody(GitLabMaintainerReposBody):
    gitlab_project_ids: list[int] = Field(min_length=1, max_length=100)


def _invalid(message: str) -> OmnigentError:
    return OmnigentError(message, code=ErrorCode.INVALID_INPUT)


async def _read_webhook_body(request: Request) -> bytes:
    """One delivery body, refused as soon as it crosses the cap.

    Streamed chunk by chunk so an oversize (or endless) body is never
    fully buffered first; a truthful Content-Length refuses even sooner.
    """
    declared = request.headers.get("content-length") or ""
    if declared.isdigit() and int(declared) > WEBHOOK_BODY_MAX:
        raise _invalid("The delivery is too large")
    body = bytearray()
    async for chunk in request.stream():
        if len(body) + len(chunk) > WEBHOOK_BODY_MAX:
            raise _invalid("The delivery is too large")
        body.extend(chunk)
    return bytes(body)


def _cleaned(body: GitLabLinkBody) -> str:
    """The canonical instance URL as stored, refusing unsafe targets.

    Host is lowercased, trailing dot stripped, IDNA-encoded, numeric IP
    encodings canonicalised, and names resolving to internal addresses
    refused unless the owner explicitly allows a private instance.

    :raises OmnigentError: ``INVALID_INPUT`` for a non-HTTPS or private target
        the owner did not explicitly allow.
    """
    raw = body.instance_url.strip()
    if any(ord(char) < 32 or char == "\\" for char in raw):
        raise _invalid("Give the GitLab instance URL, like https://gitlab.example.com")
    parsed = urlparse(raw)
    try:
        port = parsed.port
    except ValueError:
        raise _invalid("Give the GitLab instance URL, like https://gitlab.example.com") from None
    if parsed.scheme not in ("https", "http") or not parsed.hostname:
        raise _invalid("Give the GitLab instance URL, like https://gitlab.example.com")
    if parsed.username or parsed.password or parsed.query or parsed.fragment:
        raise _invalid("The instance URL must not carry credentials, a query or a fragment")
    host = parsed.hostname.rstrip(".").lower()
    numeric = gitlab_api.numeric_ipv4(host)
    if numeric is not None:
        host = str(numeric)
    else:
        with contextlib.suppress(ValueError):
            host = str(ipaddress.ip_address(host))
        if ":" not in host:
            try:
                host = host.encode("idna").decode("ascii")
            except UnicodeError:
                raise _invalid(
                    "Give the GitLab instance URL, like https://gitlab.example.com"
                ) from None
    if gitlab_api.host_is_metadata(host):
        raise _invalid("That instance URL points at a cloud metadata endpoint")
    private = gitlab_api.host_is_private(host)
    if private and not body.allow_private_instance:
        raise _invalid(
            "That instance looks private; allow a private instance explicitly to link it"
        )
    if parsed.scheme != "https" and not private:
        raise _invalid("The instance URL must use https")
    netloc = f"[{host}]" if ":" in host else host
    if port is not None and not (
        (parsed.scheme == "https" and port == 443) or (parsed.scheme == "http" and port == 80)
    ):
        netloc = f"{netloc}:{port}"
    path = parsed.path.rstrip("/")
    if ".." in path.split("/"):
        raise _invalid("Give the GitLab instance URL, like https://gitlab.example.com")
    return f"{parsed.scheme}://{netloc}{path}"


def _link_json(binding_id: str, payload: dict[str, Any], *, owner: bool) -> dict[str, Any]:
    result = {
        "object": "project.gitlab_link",
        "id": binding_id,
        "instance_url": payload.get("instance_url"),
        "gitlab_project_id": payload.get("gitlab_project_id"),
        "project_path": payload.get("project_path"),
        "state": payload.get("state", "starting"),
        "linked_at": payload.get("linked_at"),
        "last_delivery_at": payload.get("last_delivery_at"),
        "ingress": payload.get("ingress", "repo"),
        "subgroup_id": payload.get("subgroup_id"),
        "subgroup_path": payload.get("subgroup_path"),
        "repo_state": payload.get("repo_state", "selected_observe"),
        "bot_scope": payload.get("bot_scope")
        or ("subgroup" if payload.get("ingress") == "subgroup" else "repo"),
    }
    if owner:
        token_state = payload.get("token_state")
        # Raw stored docs are reference-only: count the ref, not just a
        # resolved token value (the links list reads docs unresolved).
        configured = gitlab_secrets.secret_configured(payload, "service_token")
        if configured and gitlab_api.token_expired(payload):
            token_state = "needs_repair"
            result["state"] = "needs_repair"
        result.update(
            linked_by=payload.get("linked_by"),
            bot_username=payload.get("bot_username"),
            service_account={
                "configured": configured,
                "bot_username": payload.get("bot_username"),
                "expires_at": payload.get("service_token_expires_at"),
                "token_state": token_state,
                "scope": payload.get("bot_scope")
                or ("subgroup" if payload.get("ingress") == "subgroup" else "repo"),
            },
            unlinked_at=payload.get("unlinked_at"),
            webhook_removed=payload.get("webhook_removed"),
            webhook_removal_reason=payload.get("webhook_removal_reason"),
            webhook_path=(f"/v1/projects/{{project_id}}/gitlab/webhooks/{binding_id}"),
            triggers=["issue", "merge_request", "pipeline", "note"],
        )
    return result


def _with_subgroup_bot(
    store: SqlAlchemyBetaFactoryStore, payload: dict[str, Any]
) -> dict[str, Any]:
    """Overlay the one subgroup bot; repo bindings never copy its token."""
    if payload.get("ingress") != "subgroup" or not payload.get("subgroup_id"):
        return payload
    if payload.get("state") == "disabled" or payload.get("token_state") == "removed":
        # Unlinked: the shared subgroup bot must not resurrect this binding.
        return {
            **payload,
            "bot_scope": "subgroup",
            "service_token": None,
            "service_token_ref": None,
            "service_token_expires_at": None,
            "token_state": "removed",
        }
    try:
        subgroup = _subgroup(store, str(payload["subgroup_id"]))
    except OmnigentError:
        subgroup = {}
    connected = _subgroup_json(str(payload["subgroup_id"]), subgroup)["state"] == "connected"
    if payload.get("subgroup_generation", 0) != subgroup.get("generation", 0):
        return {
            **payload,
            "state": "disabled",
            "repo_state": channel_state.RepoState.DISABLED.value,
            "bot_scope": "subgroup",
            "bot_username": subgroup.get("bot_username"),
            "service_token": None,
            "service_token_ref": None,
            "service_token_expires_at": None,
            "token_state": "needs_repair",
        }
    return {
        **payload,
        "bot_scope": "subgroup",
        "bot_username": subgroup.get("bot_username"),
        "service_token": subgroup.get("service_token") if connected else None,
        "service_token_ref": subgroup.get("service_token_ref") if connected else None,
        "service_token_expires_at": subgroup.get("service_token_expires_at"),
        "token_state": (
            "needs_repair"
            if payload.get("token_state") == "needs_repair"
            or not (connected and subgroup.get("service_token"))
            else "ok"
        ),
    }


def list_links(
    store: SqlAlchemyBetaFactoryStore,
    project_id: str,
    *,
    after: str | None = None,
    limit: int = 50,
    owner: bool = False,
) -> Page[dict[str, Any]]:
    """One page of the project's GitLab links, in id order."""
    page = store.list_docs(project_id, BINDING_KIND, after=after, limit=limit)
    return Page(
        [
            _link_json(doc.key, _with_subgroup_bot(store, doc.payload), owner=owner)
            for doc in page.items
            if doc.payload["v"] == 1
        ],
        page.next_cursor,
    )


def _link_for(
    store: SqlAlchemyBetaFactoryStore, project_id: str, key: str
) -> dict[str, Any] | None:
    page = list_links(store, project_id, limit=LINK_LOOKUP_LIMIT, owner=True)
    if page.next_cursor is not None:
        raise OmnigentError(
            "This project has more GitLab links than a lookup can read",
            code=ErrorCode.CONFLICT,
        )
    return next(
        (
            found
            for found in page.items
            if claim_key(found["instance_url"], found["gitlab_project_id"]) == key
        ),
        None,
    )


def _claim_conflict_message(
    factory: FactoryRuntime, holder_project_id: str | None, actor: str | None
) -> tuple[str, dict[str, Any] | None]:
    """Name the holding project only to a caller who can open it, as Slack does."""
    fallback = (
        "That GitLab project is linked to another project. A GitLab project "
        "belongs to one Factory project, so unlink it there first."
    )
    if holder_project_id is None:
        return fallback, None
    holder = factory.project(holder_project_id, refresh_gate=False)
    if holder is None:
        return fallback, None
    if holder.user_id == actor:
        return (
            f"That GitLab project is linked to your project {holder.name}. "
            "Open its GitLab settings and unlink it there first."
        ), None
    if not holder.user_id:
        return fallback, None
    level = (
        factory.access_provider.level(holder, actor)
        if factory.enabled_for(holder.user_id)
        else None
    )
    if level is None or level < LEVEL_READ:
        return fallback, None
    owner_name = person_display_name(holder.user_id)
    return (
        f"That GitLab project is linked to {holder.name}, owned by {owner_name}. "
        f"Ask {owner_name} to unlink it first."
    ), {"holder_project": {"id": holder.id, "name": holder.name}}


def _claim_link(
    store: SqlAlchemyBetaFactoryStore,
    project_id: str,
    body: GitLabLinkBody,
    instance_url: str,
    *,
    actor: str | None,
    factory: FactoryRuntime,
) -> dict[str, Any]:
    """Link and claim the GitLab project; an existing live link is returned.

    A disabled (unlinked) binding for the same repo is reactivated in
    place — same id, so its stream/audit history carries over — with a
    fresh secret and no service token, reclaiming the released claim.
    """
    key = claim_key(instance_url, body.gitlab_project_id)
    existing = _link_for(store, project_id, key)
    if existing is not None and existing.get("state") != "disabled":
        return existing
    previous: dict[str, Any] = {}
    if existing is not None:
        previous = _raw_binding(store, project_id, existing["id"])
    binding_id = existing["id"] if existing is not None else uuid.uuid4().hex
    secret = gitlab_forwarding.new_signing_secret()
    payload = {
        "v": 1,
        "claim_key": key,
        "instance_url": instance_url,
        "allow_private_instance": body.allow_private_instance,
        "gitlab_project_id": body.gitlab_project_id,
        "project_path": (body.project_path or "").strip() or previous.get("project_path"),
        "bot_username": (body.bot_username or "").strip() or previous.get("bot_username"),
        "secret": secret,
        "state": "starting",
        "ingress": "repo",
        "subgroup_id": None,
        "subgroup_path": None,
        "repo_state": "selected_observe",
        "service_token": None,
        "service_token_expires_at": None,
        "token_state": None,
        "linked_by": actor,
        "linked_at": int(time.time()),
        "last_delivery_at": previous.get("last_delivery_at"),
        "unlinked_at": None,
        "webhook_removed": None,
        "webhook_removal_reason": None,
    }
    # Credential rows commit before the claim transaction; roll them
    # back if the claim fails so no orphan/rotated secret is left.
    protected = gitlab_secrets.protect_with_rollback(
        store,
        payload,
        scope=f"repo:{project_id}",
        doc_id=binding_id,
        user_id=actor,
        previous=previous or None,
    )
    try:
        claimed = store.put_with_claim(
            project_id, BINDING_KIND, binding_id, protected.payload, claim_kind=CLAIM_KIND
        )
    except BetaClaimTakenError as error:
        protected.rollback()
        existing = _link_for(store, project_id, key)
        if existing is not None and existing.get("state") != "disabled":
            return existing
        message, details = _claim_conflict_message(factory, error.holder_project_id, actor)
        raise OmnigentError(message, code=ErrorCode.CONFLICT, details=details) from None
    except Exception:
        protected.rollback()
        raise
    if claimed is None:
        protected.rollback()
        raise OmnigentError("Project not found", code=ErrorCode.NOT_FOUND)
    record(
        store,
        project_id,
        "linked",
        actor=actor,
        binding_id=binding_id,
        gitlab_project_id=body.gitlab_project_id,
        took_over=claimed.took_over,
    )
    result = _link_json(binding_id, payload, owner=True)
    # Shown once, to the owner, so it can be pasted into GitLab's webhook form.
    result["webhook_secret"] = secret
    return result


def _raw_binding(
    store: SqlAlchemyBetaFactoryStore, project_id: str, binding_id: str
) -> dict[str, Any]:
    """The stored binding payload, without the subgroup bot overlay."""
    key = parse_id(binding_id)
    doc = store.get_doc(project_id, BINDING_KIND, key) if key else None
    if doc is None or doc.payload.get("v") != 1:
        raise OmnigentError("This project has no such GitLab link", code=ErrorCode.NOT_FOUND)
    return gitlab_secrets.resolve(
        store,
        doc.payload,
        scope=f"repo:{project_id}",
        doc_id=key,
        user_id=doc.payload.get("linked_by"),
        migrate_write=lambda protected: store.update_claim_metadata(
            project_id,
            BINDING_KIND,
            key,
            {k: v for k, v in protected.items() if k not in ("v", "claim_key")},
            claim_kind=CLAIM_KIND,
        ),
    )


def _binding(
    store: SqlAlchemyBetaFactoryStore, project_id: str, binding_id: str
) -> dict[str, Any]:
    return _with_subgroup_bot(store, _raw_binding(store, project_id, binding_id))


def _require_repo_bot(binding: dict[str, Any]) -> None:
    if binding.get("ingress") == "subgroup":
        raise _invalid(
            "This channel uses the one bot for its subgroup; an admin manages "
            "it in Settings → Admin → Channels"
        )


def _update(
    store: SqlAlchemyBetaFactoryStore,
    project_id: str,
    binding_id: str,
    metadata: dict[str, Any],
    *,
    actor: str | None = None,
) -> dict[str, Any]:
    """Update a binding; a repairing human takes over secret ownership.

    Secrets stay owned by a human (``linked_by``). When *actor* repairs,
    rotates or recreates, every stored secret is re-stored under them
    and the previous owner's credential rows are deleted, so a
    deactivated owner cannot strand the channel. Internal updates pass
    no actor and never transfer.
    """
    raw = _raw_binding(store, project_id, binding_id)
    if actor is None:
        write = gitlab_secrets.protect_with_rollback(
            store,
            metadata,
            scope=f"repo:{project_id}",
            doc_id=binding_id,
            user_id=raw.get("linked_by"),
            previous=raw,
        )
        protected = write.payload
    else:
        full = {**raw, **metadata, "linked_by": actor}
        full.pop("_secret_unavailable", None)
        write = gitlab_secrets.protect_with_rollback(
            store,
            full,
            scope=f"repo:{project_id}",
            doc_id=binding_id,
            user_id=actor,
            previous=raw,
        )
        protected = write.payload
        # A secret whose row is missing cannot move; keep its ref (it
        # names the old owner explicitly) instead of clearing it.
        for field in gitlab_secrets.SECRET_FIELDS:
            if field not in metadata and not raw.get(field) and raw.get(f"{field}_ref"):
                protected[f"{field}_ref"] = raw[f"{field}_ref"]
        protected = {
            key: value for key, value in protected.items() if key not in ("v", "claim_key")
        }
    try:
        updated = store.update_claim_metadata(
            project_id, BINDING_KIND, binding_id, protected, claim_kind=CLAIM_KIND
        )
    except Exception:
        write.rollback()
        raise
    if not updated:
        write.rollback()
        raise OmnigentError("The GitLab link changed; retry", code=ErrorCode.CONFLICT)
    if actor is not None:
        gitlab_secrets.delete_stale_refs(store, raw, protected)
    return _binding(store, project_id, binding_id)


def _reclaim_update(
    store: SqlAlchemyBetaFactoryStore,
    project_id: str,
    binding_id: str,
    metadata: dict[str, Any],
    *,
    actor: str | None = None,
) -> dict[str, Any]:
    """Update a binding and (re)claim its repo in one write.

    Unlink releases the claim while keeping the binding, so reactivating
    or switching ingress must reclaim it; a claim another project took
    in the meantime conflicts instead of silently stealing it back.
    """
    raw = _raw_binding(store, project_id, binding_id)
    owner = actor or raw.get("linked_by")
    full = {**raw, **metadata}
    if actor is not None:
        full["linked_by"] = actor
    full.pop("_secret_unavailable", None)
    write = gitlab_secrets.protect_with_rollback(
        store,
        full,
        scope=f"repo:{project_id}",
        doc_id=binding_id,
        user_id=owner,
        previous=raw,
    )
    protected = write.payload
    for field in gitlab_secrets.SECRET_FIELDS:
        if field not in metadata and not raw.get(field) and raw.get(f"{field}_ref"):
            protected[f"{field}_ref"] = raw[f"{field}_ref"]
    try:
        claimed = store.put_with_claim(
            project_id,
            BINDING_KIND,
            binding_id,
            protected,
            claim_kind=CLAIM_KIND,
        )
    except BetaClaimTakenError:
        write.rollback()
        raise OmnigentError(
            "That repo is already claimed by another Factory project",
            code=ErrorCode.CONFLICT,
        ) from None
    except Exception:
        write.rollback()
        raise
    if claimed is None:
        write.rollback()
        raise OmnigentError("Project not found", code=ErrorCode.NOT_FOUND)
    gitlab_secrets.delete_stale_refs(store, raw, protected)
    return _binding(store, project_id, binding_id)


def _channel_intake_enabled(app: Any, enabled: Any) -> bool:
    """Standard factory_channel_intake flag, plus any deployment gate.

    Read at every start and tick. The flag follows ``factory`` unless the
    deployment names ``-factory_channel_intake``; webhook intake still
    queues durably while it is off.
    """
    if enabled is not None and not enabled():
        return False
    flags = getattr(getattr(app, "state", None), "feature_flags", None)
    if flags is None:
        return True
    try:
        return bool(flags.enabled(Feature.FACTORY_CHANNEL_INTAKE))
    except Exception:
        _logger.warning("factory_channel_intake gate failed; disabling it", exc_info=True)
        return False


def _worker_gate_open(factory: FactoryRuntime, enabled: Any) -> bool:
    """Whether channel background work may run now. Runs no query.

    The deployment background gate (when the server passes one), the
    Factory may-be-enabled check and beta readiness must all hold, so a
    Factory-off server does no boot scan, spawns no loop and drains
    nothing. Turning Factory on starts work at the next webhook/startup.
    """
    if enabled is not None and not enabled():
        return False
    return factory.may_be_enabled() and factory.beta_ready()


def _binding_for(store: Any, project_id: str, binding_id: str) -> dict[str, Any]:
    try:
        return _binding(store, project_id, binding_id)
    except OmnigentError as error:
        if error.code != ErrorCode.NOT_FOUND:
            raise
        from omnigent.factory.beta.slack_channel import slack_binding

        return slack_binding(store, project_id, binding_id)


def ensure_worker(
    app: Any, factory: FactoryRuntime, *, enabled: Any = None
) -> asyncio.Task[None] | None:
    """Start the in-process intake worker once; it drains registered projects.

    Bounded concurrency across projects (per-project order preserved in
    ``drain_project``); every outbound call inside carries its own timeout,
    so one slow project cannot hold the queue head forever. Boot scan
    re-registers projects with durable channel work, so pending rows
    drain after a restart without waiting for the next webhook. Returns
    the task so the server can cancel it on shutdown; None when the
    gate is closed or the worker is already running.
    """
    global _worker_task
    if not _channel_intake_enabled(app, enabled) or not _worker_gate_open(factory, enabled):
        return None
    if not WORKER_AUTOSTART or (_worker_task is not None and not _worker_task.done()):
        return None
    try:
        found = channels.boot_scan(factory.beta)
        if found:
            _logger.info("Channels boot scan registered %d project(s)", len(found))
    except Exception:
        _logger.warning("Channels boot scan failed", exc_info=True)
    loop = asyncio.get_running_loop()
    turn_delivery = getattr(app.state, "turn_delivery", None)

    def make_lead_deliver(project_id: str, owner_id: str | None) -> Any:
        def lead_deliver(session_id: str, text: str, stable_id: str) -> bool | None:
            if turn_delivery is None:
                return False
            from omnigent.db.db_models import current_workspace_id
            from omnigent.planes.api import TurnDeliveryRequest

            future = asyncio.run_coroutine_threadsafe(
                turn_delivery.deliver(
                    session_id,
                    TurnDeliveryRequest(
                        workspace_id=current_workspace_id(),
                        project_id=project_id,
                        stable_id=stable_id,
                        text=text,
                        user_id=owner_id,
                        automatic="channel_event",
                    ),
                ),
                loop,
            )
            return future.result(timeout=10)

        return lead_deliver

    host_registry = getattr(app.state, "host_registry", None)
    tunnel_registry = getattr(app.state, "tunnel_registry", None)

    def _check_lead_local(host_id: str | None, runner_id: str | None) -> bool:
        return (
            host_registry is not None and bool(host_id) and host_registry.get(host_id) is not None
        ) or (
            tunnel_registry is not None
            and bool(runner_id)
            and bool(tunnel_registry.get(runner_id))
        )

    lead_is_local = (
        None
        if getattr(app.state, "host_sharded", False)
        or (host_registry is None and tunnel_registry is None)
        else _check_lead_local
    )

    async def run() -> None:
        semaphore = asyncio.Semaphore(WORKER_MAX_PROJECTS)

        async def drain_one(project_id: str) -> None:
            async with semaphore:
                prev = _project_backoff.get(project_id)
                if prev is not None and time.monotonic() < prev[1]:
                    return
                wake_before = _project_wake_seq.get(project_id, 0)

                def work() -> int:
                    project = factory.project(project_id)
                    if project is None or not factory.project_active(project):
                        _logger.info(
                            "Channels drain skipped inactive/deleted project %s", project_id
                        )
                        return 0

                    return int(
                        drain_project(
                            factory,
                            project,
                            lambda binding_id: _binding_for(factory.beta, project_id, binding_id),
                            lead_deliver=make_lead_deliver(project_id, project.user_id),
                            lead_is_local=lead_is_local,
                        )
                    )

                try:
                    processed = await asyncio.to_thread(work)
                except Exception:
                    _logger.warning("Channels worker drain failed", exc_info=True)
                    return
                if processed > 0 or _project_wake_seq.get(project_id, 0) != wake_before:
                    _project_backoff.pop(project_id, None)
                else:
                    streak = (prev[0] + 1) if prev is not None else 1
                    _project_backoff[project_id] = (
                        streak,
                        time.monotonic() + _backoff_interval(streak),
                    )

        last_scan = time.monotonic()
        while _channel_intake_enabled(app, enabled) and _worker_gate_open(factory, enabled):
            if time.monotonic() - last_scan >= WORKER_RESCAN_SECONDS:
                try:
                    await asyncio.to_thread(channels.boot_scan, factory.beta)
                except Exception:
                    _logger.warning("Channels registry rescan failed", exc_info=True)
                last_scan = time.monotonic()
            await asyncio.gather(
                *(drain_one(project_id) for project_id in channels.registered_projects())
            )
            await asyncio.sleep(WORKER_TICK_SECONDS)
        # Gate closed or flag off: exit instead of spinning; the
        # next webhook/startup with the gate open starts a fresh worker.

    _worker_task = loop.create_task(run())
    return _worker_task


def _hash_key(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()[:32]


# Deployment-level GitLab OAuth application, set by the service owner so
# admins connect subgroups and factory users link identity. The secret is read here and never
# serialised to the UI or logs.
ENV_FACTORY_BASE_URL = "OMNIGENT_FACTORY_BASE_URL"
ENV_DOMAIN = "OMNIGENT_DOMAIN"
ENV_WEB_BASE_PATH = "OMNIGENT_WEB_BASE_PATH"
ENV_GITLAB_INSTANCE = "OMNIGENT_GITLAB_INSTANCE"
ENV_GITLAB_OAUTH_CLIENT_ID = "OMNIGENT_GITLAB_OAUTH_CLIENT_ID"
ENV_GITLAB_OAUTH_CLIENT_SECRET = "OMNIGENT_GITLAB_OAUTH_CLIENT_SECRET"
_env_oauth_warned = False
_factory_base_url_warned = False


def _canonical_instance_url(raw: str) -> str | None:
    """Loose canonical form for comparing instance URLs (no DNS/private check).

    Stored instance URLs are canonicalised by ``_cleaned`` at link time;
    the env pin is operator-typed, so case, trailing dot/slash and the
    default port must not silently disable the env app.
    """
    parsed = urlparse(raw.strip())
    try:
        port = parsed.port
    except ValueError:
        return None
    if parsed.scheme not in ("https", "http") or not parsed.hostname:
        return None
    if parsed.username or parsed.password or parsed.query or parsed.fragment:
        return None
    host = parsed.hostname.rstrip(".").lower()
    netloc = f"[{host}]" if ":" in host else host
    if port is not None and not (
        (parsed.scheme == "https" and port == 443) or (parsed.scheme == "http" and port == 80)
    ):
        netloc = f"{netloc}:{port}"
    return f"{parsed.scheme}://{netloc}{parsed.path.rstrip('/')}"


def _canonical_factory_base_url(raw: str) -> str | None:
    """Canonical configured Factory address, or None when unsafe/invalid.

    This is the address GitLab calls back (webhooks + OAuth redirect),
    never derived from a browser request: a proxy/internal hostname in
    one admin's browser must not be registered in GitLab. A path prefix
    is preserved for subpath deployments.
    """
    raw = raw.strip()
    if not raw or any(ord(char) < 32 or char == "\\" for char in raw):
        return None
    parsed = urlparse(raw)
    try:
        port = parsed.port
    except ValueError:
        return None
    if parsed.scheme not in ("https", "http") or not parsed.hostname:
        return None
    if parsed.username or parsed.password or parsed.query or parsed.fragment:
        return None
    host = parsed.hostname.rstrip(".").lower()
    numeric = gitlab_api.numeric_ipv4(host)
    if numeric is not None:
        host = str(numeric)
    else:
        with contextlib.suppress(ValueError):
            host = str(ipaddress.ip_address(host))
        if ":" not in host:
            try:
                host = host.encode("idna").decode("ascii")
            except UnicodeError:
                return None
    if gitlab_api.host_is_metadata(host):
        return None
    path = parsed.path.rstrip("/")
    if ".." in path.split("/"):
        return None
    netloc = f"[{host}]" if ":" in host else host
    if port is not None and not (
        (parsed.scheme == "https" and port == 443) or (parsed.scheme == "http" and port == 80)
    ):
        netloc = f"{netloc}:{port}"
    return f"{parsed.scheme}://{netloc}{path}"


def _raw_factory_base_url() -> tuple[str, str]:
    """Resolve the configured Factory callback base URL and its env var name.

    Explicit ``OMNIGENT_FACTORY_BASE_URL`` wins (useful for local HTTP or
    custom ports). Otherwise derive ``https://<OMNIGENT_DOMAIN>`` (plus
    ``OMNIGENT_WEB_BASE_PATH`` when set), matching OIDC, GitHub App, and
    Databricks App. Never derives from a browser request origin.
    """
    explicit = os.environ.get(ENV_FACTORY_BASE_URL, "").strip()
    if explicit:
        return explicit, ENV_FACTORY_BASE_URL
    domain = os.environ.get(ENV_DOMAIN, "").strip()
    if domain:
        if any(sep in domain for sep in ("://", "/", "?", "#")) or any(
            ch.isspace() for ch in domain
        ):
            return "invalid://", ENV_DOMAIN
        raw_path = os.environ.get(ENV_WEB_BASE_PATH, "").strip().rstrip("/")
        base_path = f"/{raw_path.lstrip('/')}" if raw_path and raw_path != "/" else ""
        return f"https://{domain}{base_path}", ENV_DOMAIN
    return "", ENV_FACTORY_BASE_URL


def _factory_base_url_error(instance_url: str | None = None) -> str | None:
    """Why setup cannot use the configured Factory address, if it cannot."""
    raw, source = _raw_factory_base_url()
    if not raw:
        return (
            "Factory base URL is not configured. Set "
            f"{ENV_DOMAIN} or {ENV_FACTORY_BASE_URL} to the address GitLab can reach "
            "(for example https://factory.example.com), restart the server, "
            "then retry setup."
        )
    base_url = _canonical_factory_base_url(raw)
    if base_url is None:
        return (
            f"{source} is invalid. Set {ENV_DOMAIN} or {ENV_FACTORY_BASE_URL} to the Factory "
            "address GitLab can reach (for example "
            "https://factory.example.com), restart the server, then retry setup."
        )
    instance_host = (urlparse(instance_url or "").hostname or "").rstrip(".").lower()
    if instance_host == "gitlab.com":
        parsed = urlparse(base_url)
        host = (parsed.hostname or "").rstrip(".").lower()
        if parsed.scheme != "https" or gitlab_api.host_is_private(host):
            return (
                "Factory address is private, local or not HTTPS, so "
                "GitLab.com cannot reach it. Set "
                f"{ENV_DOMAIN} or {ENV_FACTORY_BASE_URL} to a public HTTPS address, restart "
                "the server, then retry setup."
            )
    return None


def _factory_base_url(instance_url: str | None = None) -> str:
    """Configured Factory address for GitLab callbacks; fail closed.

    Setup stops before minting tokens or registering webhooks when the
    address is unset/invalid, or private/local/non-HTTPS while the
    GitLab instance is GitLab.com (which cannot deliver to it).
    Self-managed GitLab on the same network may use a private address.
    """
    error = _factory_base_url_error(instance_url)
    if error is not None:
        raise _invalid(error)
    raw, _ = _raw_factory_base_url()
    base_url = _canonical_factory_base_url(raw)
    assert base_url is not None  # _factory_base_url_error just validated it.
    return base_url


def _configured_factory_base_url() -> str | None:
    """Canonical configured address without setup gating (unlink/health)."""
    raw, _ = _raw_factory_base_url()
    return _canonical_factory_base_url(raw)


def _factory_base_url_status() -> dict[str, Any]:
    """Non-secret base-URL status for setup UI; never a request origin."""
    base_url = _configured_factory_base_url()
    return {
        "factory_base_url": base_url,
        "factory_redirect_uri": _fixed_oauth_redirect_uri(base_url) if base_url else None,
        "factory_base_url_error": _factory_base_url_error(),
    }


def _env_oauth_app(instance_url: str | None = None) -> dict[str, Any] | None:
    """The env-configured OAuth app, when it applies to *instance_url*.

    Needs client id, secret, and ``OMNIGENT_GITLAB_INSTANCE`` pinning it to
    one GitLab instance; without the pin the secret could be posted to any
    linked instance, so the env app fails closed.
    """
    client_id = os.environ.get(ENV_GITLAB_OAUTH_CLIENT_ID, "").strip()
    client_secret = os.environ.get(ENV_GITLAB_OAUTH_CLIENT_SECRET, "").strip()
    if not client_id or not client_secret:
        return None
    env_instance = _canonical_instance_url(os.environ.get(ENV_GITLAB_INSTANCE, ""))
    if env_instance is None:
        return None
    if instance_url is not None and env_instance != _canonical_instance_url(instance_url):
        return None
    return {
        "v": 1,
        "source": "env",
        "instance_url": env_instance,
        "client_id": client_id,
        "client_secret": client_secret,
    }


def _env_oauth_status() -> dict[str, Any]:
    """Env app presence for the UI; never carries the secret or client id."""
    app = _env_oauth_app()
    return {
        "configured": app is not None,
        "instance_url": app["instance_url"] if app else None,
        # Non-secret form default, exposed even without an OAuth app so
        # paste-fallback setup still prefills the owner's instance.
        "default_instance_url": _canonical_instance_url(os.environ.get(ENV_GITLAB_INSTANCE, "")),
        **_factory_base_url_status(),
    }


def _fixed_oauth_redirect_uri(base_url: str) -> str:
    return f"{base_url.rstrip('/')}/v1/gitlab/oauth/callback"


def warn_if_env_oauth_unset() -> None:
    """One startup breadcrumb for the service owner; paste fallback works."""
    global _env_oauth_warned, _factory_base_url_warned
    if not _factory_base_url_warned:
        _factory_base_url_warned = True
        base_error = _factory_base_url_error()
        if base_error is not None:
            _logger.warning("GitLab channel setup disabled: %s", base_error)
    if _env_oauth_warned or _env_oauth_app() is not None:
        return
    _env_oauth_warned = True
    if (
        os.environ.get(ENV_GITLAB_OAUTH_CLIENT_ID, "").strip()
        and not os.environ.get(ENV_GITLAB_INSTANCE, "").strip()
    ):
        _logger.warning(
            "GitLab channel OAuth env app ignored: %s must pin the app to one "
            "instance, otherwise the client secret could be sent to any linked "
            "instance. Set %s to enable subgroup OAuth.",
            ENV_GITLAB_INSTANCE,
            ENV_GITLAB_INSTANCE,
        )
        return
    _logger.warning(
        "GitLab channel OAuth app not configured; subgroup setup falls back to "
        "token paste. Set %s, %s and %s (register the app in GitLab with "
        "redirect URI <OMNIGENT_DOMAIN or OMNIGENT_FACTORY_BASE_URL>"
        "/v1/gitlab/oauth/callback) to enable "
        "subgroup OAuth.",
        ENV_GITLAB_INSTANCE,
        ENV_GITLAB_OAUTH_CLIENT_ID,
        ENV_GITLAB_OAUTH_CLIENT_SECRET,
    )


async def _create_bot_with_user_token(
    store: SqlAlchemyBetaFactoryStore,
    *,
    project_id: str,
    binding_id: str,
    binding: dict[str, Any],
    user_token: str,
    bearer: bool,
    expires_at: int | None,
    base_url: str,
    actor: str | None,
    source: str,
) -> dict[str, Any]:
    """Mint the bot token + webhook with a one-time maintainer credential.

    Shared by maintainer-token setup and repair. The user credential
    is used for these calls only and never stored; the bot token is encrypted
    as the service account.
    """
    now = int(time.time())
    expiry = expires_at or now + 364 * 86400
    if expiry <= now or expiry > now + 366 * 86400:
        raise _invalid("Bot token expiry must be within the next year")
    expiry_date = datetime.datetime.fromtimestamp(expiry, tz=datetime.UTC).date().isoformat()
    created = await asyncio.to_thread(
        gitlab_api.create_project_access_token,
        binding,
        user_token,
        expiry_date,
        bearer=bearer,
    )
    if created.status in (401, 403):
        raise _invalid(
            "GitLab refused to create a project bot token (access tokens "
            "may be disabled, or you lack Maintainer access). "
            "Create a token manually and paste it instead."
        )
    if not created.ok or not isinstance(created.data, dict) or not created.data.get("token"):
        raise OmnigentError(
            "GitLab could not create the bot token; retry or paste a token instead",
            code=ErrorCode.CONFLICT,
        )
    bot_token = str(created.data["token"])
    who = await asyncio.to_thread(
        gitlab_api.validate_token,
        binding["instance_url"],
        bot_token,
        allow_private=gitlab_api.binding_allows_private(binding),
    )
    username = who.data.get("username") if isinstance(who.data, dict) else None
    if not who.ok or not username:
        raise OmnigentError(
            "GitLab created a bot token but it did not validate; paste a token instead",
            code=ErrorCode.CONFLICT,
        )

    def save() -> dict[str, Any]:
        return _update(
            store,
            project_id,
            binding_id,
            {
                "service_token": bot_token,
                "service_token_expires_at": expiry,
                "service_token_set_at": now,
                "token_state": "ok",
                "bot_username": username,
            },
            actor=actor,
        )

    payload = await asyncio.to_thread(save)
    url = f"{base_url.rstrip('/')}/v1/projects/{project_id}/gitlab/webhooks/{binding_id}"
    secret = binding.get("secret") or ""
    webhook_by = "failed"
    for label, token, use_bearer in (
        ("bot", bot_token, False),
        (source, user_token, bearer),
    ):
        attempt_binding = {**binding, "service_token": token}
        existing = await asyncio.to_thread(
            gitlab_api.list_webhooks, attempt_binding, bearer=use_bearer
        )
        if (
            existing.ok
            and isinstance(existing.data, list)
            and any(isinstance(hook, dict) and hook.get("url") == url for hook in existing.data)
        ):
            webhook_by = "existing"
            break
        result = await asyncio.to_thread(
            gitlab_api.create_webhook, attempt_binding, url, secret, bearer=use_bearer
        )
        if result.ok:
            webhook_by = label
            break
    record(
        store,
        project_id,
        "bot_token_created",
        actor=actor,
        binding_id=binding_id,
        reason=f"{source}:{webhook_by}",
    )
    return {
        **_link_json(binding_id, payload, owner=True),
        "webhook_created_by": webhook_by,
        "webhook_url": url,
    }


WEBHOOK_TRIGGERS = ("issues_events", "merge_requests_events", "pipeline_events", "note_events")


def _receiver_url(base_url: str, project_id: str, binding_id: str) -> str:
    return f"{base_url.rstrip('/')}/v1/projects/{project_id}/gitlab/webhooks/{binding_id}"


async def _remove_repo_webhook(
    binding: dict[str, Any], url: str | None, *, receiver_path: str | None = None
) -> tuple[bool | None, str]:
    """Delete per-repo hooks pointing at *url*, using the bot token.

    Returns ``(webhook_removed, reason)``. ``None`` means not applicable:
    subgroup ingress has no per-repo hook and its group webhook must
    never be deleted for one repo. The bot is Developer, so GitLab may
    refuse hook management (403); that is a reported failure, and the
    caller still disables locally so deliveries are ignored.
    """
    if binding.get("ingress") == "subgroup":
        return None, "subgroup_ingress_group_webhook_kept"
    if not binding.get("service_token"):
        return False, "no_bot_token"
    hook_ids: list[int] = []
    for page in range(1, 21):
        listed = await asyncio.to_thread(gitlab_api.list_webhooks, binding, page=page)
        if not listed.ok or not isinstance(listed.data, list):
            return False, f"gitlab_list_failed_{listed.status or 'unreachable'}"
        hook_ids.extend(
            int(hook["id"])
            for hook in listed.data
            if isinstance(hook, dict)
            and hook.get("id")
            and (
                hook.get("url") == url
                # Base URL unset/invalid at unlink: match this binding's
                # receiver path so local disable can still clean GitLab.
                or (
                    url is None
                    and receiver_path is not None
                    and urlparse(str(hook.get("url") or "")).path == receiver_path
                )
            )
        )
        if len(listed.data) < 100:
            break
    if not hook_ids:
        return True, "no_matching_webhook"
    for hook_id in hook_ids:
        removed = await asyncio.to_thread(gitlab_api.delete_project_webhook, binding, hook_id)
        if not removed.ok and removed.status != 404:
            return False, f"gitlab_delete_failed_{removed.status or 'unreachable'}"
    return True, "removed"


def _unlink_response(binding_id: str, payload: dict[str, Any]) -> dict[str, Any]:
    removed = payload.get("webhook_removed")
    reason = payload.get("webhook_removal_reason")
    if removed is True:
        detail = "Channel disabled and its GitLab webhook removed. History is kept."
    elif removed is None:
        detail = (
            "Channel disabled. The subgroup group webhook is kept for the "
            "other selected repos; deliveries for this repo are ignored."
        )
    else:
        detail = (
            "Channel disabled here and deliveries are ignored, but GitLab "
            "would not remove the per-repo webhook; remove it in GitLab "
            "repo Settings → Webhooks."
        )
    return {
        "object": "project.gitlab_link",
        "id": binding_id,
        "deleted": False,
        "disabled": True,
        "state": "disabled",
        "token_state": "removed",
        "claim_released": True,
        "secrets_purged": True,
        "webhook_removed": removed,
        "webhook_removal_reason": reason,
        "detail": detail,
    }


async def _unlink_link(
    store: SqlAlchemyBetaFactoryStore,
    *,
    project_id: str,
    binding_id: str,
    base_url: str | None,
    actor: str | None,
) -> dict[str, Any]:
    """Disable a link, remove its per-repo webhook, release its claim.

    The binding document, its stream and audit history are kept (audit
    streams retain 90 days); every secret — signing secret and bot
    token — is purged from the credential store and its ref cleared,
    and deliveries for the disabled binding are ignored by both
    receivers and the drain. Webhook removal is attempted first (while
    the bot token still exists) but a failure never blocks the local
    disable. Idempotent: unlinking an already disabled binding returns
    the stored outcome without re-auditing, still purging any secret a
    pre-purge unlink left behind.
    """
    raw = _raw_binding(store, project_id, binding_id)
    purged = {
        field: None
        for secret_field in gitlab_secrets.SECRET_FIELDS
        for field in (secret_field, f"{secret_field}_ref")
    }

    def purge_rows() -> None:
        gitlab_secrets.delete_refs(
            store,
            raw,
            scope=f"repo:{project_id}",
            doc_id=binding_id,
            user_id=raw.get("linked_by"),
        )

    if raw.get("state") == "disabled":
        await asyncio.to_thread(
            store.release_claim_and_update_metadata,
            project_id,
            BINDING_KIND,
            binding_id,
            purged,
            claim_kind=CLAIM_KIND,
        )
        await asyncio.to_thread(purge_rows)
        return _unlink_response(binding_id, raw)
    receiver_path = f"/v1/projects/{project_id}/gitlab/webhooks/{binding_id}"
    url = _receiver_url(base_url, project_id, binding_id) if base_url else None
    webhook_removed, reason = await _remove_repo_webhook(raw, url, receiver_path=receiver_path)
    metadata = {
        "state": "disabled",
        "repo_state": channel_state.RepoState.DISABLED.value,
        "token_state": "removed",
        "service_token_expires_at": None,
        "unlinked_at": int(time.time()),
        "unlinked_by": actor,
        "webhook_removed": webhook_removed,
        "webhook_removal_reason": reason,
        **purged,
    }
    payload = await asyncio.to_thread(
        store.release_claim_and_update_metadata,
        project_id,
        BINDING_KIND,
        binding_id,
        metadata,
        claim_kind=CLAIM_KIND,
    )
    if payload is None:
        raise OmnigentError("This project has no such GitLab link", code=ErrorCode.NOT_FOUND)
    await asyncio.to_thread(purge_rows)
    record(
        store,
        project_id,
        "unlinked",
        actor=actor,
        binding_id=binding_id,
        webhook_removed=webhook_removed,
        claim_released=True,
        secrets_purged=True,
        reason=reason,
    )
    return _unlink_response(binding_id, payload)


def _recent_delivery_failures(
    store: SqlAlchemyBetaFactoryStore, project_id: str, binding_id: str
) -> int:
    """Rejected deliveries for this link in the last 7 days, from the audit."""
    today = day_of(time.time())
    page = store.read_events(
        project_id, AUDIT_STREAM, first_day=today - 6, last_day=today, limit=PAGE_MAX
    )
    return sum(
        1
        for event in page.items
        if event.payload.get("action") == "delivery_rejected"
        and event.payload.get("binding_id") == binding_id
    )


async def _channel_health(
    store: SqlAlchemyBetaFactoryStore,
    *,
    project_id: str,
    binding_id: str,
    binding: dict[str, Any],
    base_url: str | None,
) -> dict[str, Any]:
    """Deterministic bot/webhook/delivery checks; no model, no mutation
    except marking a rejected bot token needs-repair."""
    now = int(time.time())
    checks: list[dict[str, Any]] = []

    def check(name: str, ok: bool | None, detail: str) -> None:
        checks.append({"name": name, "ok": ok, "detail": detail})

    token = binding.get("service_token")
    expires = binding.get("service_token_expires_at")
    expiry_days = (expires - now) // 86400 if expires else None
    bot_ok = False
    if not token:
        check("bot_token", False, "No bot token configured; Connect with GitLab or paste one.")
    elif gitlab_api.token_expired(binding):
        check("bot_token", False, "Bot token expired; reconnect or rotate it.")
    else:
        who = await asyncio.to_thread(
            gitlab_api.validate_token,
            binding["instance_url"],
            token,
            allow_private=gitlab_api.binding_allows_private(binding),
        )
        username = who.data.get("username") if isinstance(who.data, dict) else None
        if who.ok and username:
            bot_ok = True
            detail = f"Bot {username} valid"
            detail += f", expires in {expiry_days} day(s)." if expiry_days is not None else "."
            check("bot_token", True, detail)
        elif who.token_rejected:
            await asyncio.to_thread(
                _update,
                store,
                project_id,
                binding_id,
                {"state": "needs_repair", "token_state": "needs_repair"},
            )
            check("bot_token", False, "GitLab refused the bot token; reconnect or rotate it.")
        else:
            check("bot_token", None, "GitLab did not answer the bot token check; retry.")

    base_error = _factory_base_url_error(binding.get("instance_url"))
    check(
        "factory_base_url",
        base_error is None,
        base_error or f"GitLab callbacks use {base_url}.",
    )
    url = _receiver_url(base_url, project_id, binding_id) if base_url else None
    hook: dict[str, Any] | None = None
    if base_error is not None:
        check(
            "webhook",
            False,
            "Webhook receiver cannot be verified until the Factory base URL is fixed.",
        )
        check(
            "webhook_signing",
            None,
            "Signing not checked until the Factory base URL is fixed.",
        )
    elif binding.get("ingress") == "subgroup":
        check(
            "webhook",
            True,
            "Group webhook is the one ingress for this repo; no per-repo webhook should exist.",
        )
        check("webhook_signing", True, "Signed group webhook managed by admin subgroup setup.")
    elif not bot_ok:
        check("webhook", None, "Webhook not checked until the bot token works.")
    else:
        listed = await asyncio.to_thread(gitlab_api.list_webhooks, binding)
        if listed.ok and isinstance(listed.data, list):
            hook = next(
                (
                    item
                    for item in listed.data
                    if isinstance(item, dict) and item.get("url") == url
                ),
                None,
            )
            if hook is None:
                check("webhook", False, "No webhook points at this channel receiver.")
            else:
                missing = [name for name in WEBHOOK_TRIGGERS if not hook.get(name)]
                if missing:
                    check(
                        "webhook",
                        False,
                        "Webhook triggers missing: " + ", ".join(missing) + ".",
                    )
                else:
                    check("webhook", True, "Webhook exists with issue/MR/pipeline/note triggers.")
                secret = binding.get("secret") or ""
                if secret.startswith("whsec_"):
                    # GitLab never returns the signing token; it was set at
                    # creation, and signed deliveries prove it end to end.
                    check(
                        "webhook_signing",
                        True,
                        "Signing token (whsec_) issued for this receiver; "
                        "GitLab does not return it for verification.",
                    )
                else:
                    check(
                        "webhook_signing",
                        False,
                        "Legacy plain secret token; repair the link to re-issue a signing token.",
                    )
        elif listed.token_rejected:
            check("webhook", False, "GitLab refused the bot token listing webhooks.")
        else:
            check("webhook", None, "GitLab did not answer the webhook list; retry.")

    # Merge gate is a GitLab-side prerequisite, not a Channels transition:
    # informational only, unknown never fails health on its own.
    merge_gate_guidance = (
        "Protected branch + human approval in GitLab is the merge-gate "
        "prerequisite. Channels has no merge transition; the bot "
        "(Developer + api) could merge if exposed elsewhere, so keep "
        "GitLab approval rules on."
    )
    if not bot_ok:
        check(
            "merge_gate",
            None,
            "Merge gate not checked until the bot token works. " + merge_gate_guidance,
        )
    else:
        protected = await asyncio.to_thread(gitlab_api.list_protected_branches, binding)
        if protected.ok and isinstance(protected.data, list) and protected.data:
            names = [
                str(item["name"])
                for item in protected.data
                if isinstance(item, dict) and item.get("name")
            ]
            shown = ", ".join(names[:5]) or f"{len(protected.data)} branch(es)"
            check(
                "merge_gate",
                True,
                f"Protected branch(es) in GitLab: {shown}. " + merge_gate_guidance,
            )
        elif protected.ok and isinstance(protected.data, list):
            check(
                "merge_gate",
                None,
                "No protected branches returned by GitLab; merge-gate "
                "prerequisite not confirmed. " + merge_gate_guidance,
            )
        else:
            check(
                "merge_gate",
                None,
                "GitLab did not answer the protected-branch check; "
                "merge-gate prerequisite unknown. " + merge_gate_guidance,
            )

    last = binding.get("last_delivery_at")
    failures = await asyncio.to_thread(_recent_delivery_failures, store, project_id, binding_id)
    if last:
        check(
            "deliveries",
            failures == 0,
            f"Last delivery {max(0, now - int(last))}s ago; "
            f"{failures} rejected in the last 7 days.",
        )
    else:
        check("deliveries", None, "No delivery yet; send a test delivery from GitLab.")
    return {
        "object": "project.gitlab_channel_health",
        "binding_id": binding_id,
        "ok": all(item["ok"] is not False for item in checks),
        "checked_at": now,
        "checks": checks,
        "bot_username": binding.get("bot_username"),
        "bot_expires_at": expires,
        "bot_expiry_days": expiry_days,
        "webhook_url": url,
        "webhook_id": hook.get("id") if hook else None,
        "last_delivery_at": last,
        "recent_failures": failures,
    }


async def _repair_channel(
    store: SqlAlchemyBetaFactoryStore,
    *,
    project_id: str,
    binding_id: str,
    binding: dict[str, Any],
    base_url: str,
    actor: str | None,
    maintainer_token: str | None = None,
) -> dict[str, Any]:
    """Fix what is deterministically fixable; report every step.

    With a one-time maintainer token (repo ingress only), a dead bot or
    missing webhook is repaired by recreating the Developer bot +
    webhook through the create-bot flow; the token is discarded, never
    stored. Without one, the bot token fixes the webhook when GitLab
    allows it, and a dead bot or refused webhook fix reports
    ``paste_maintainer_token`` instead of pretending. Subgroup ingress
    never takes a maintainer token: its one bot is admin-managed, and
    the route gates subgroup repair to Omnigent admins.
    """
    if binding.get("state") == "disabled":
        raise _invalid("This channel is unlinked and disabled; link it again to repair it")
    subgroup_bot = binding.get("ingress") == "subgroup"
    if subgroup_bot and maintainer_token:
        raise _invalid(
            "A maintainer token cannot repair the subgroup bot; "
            "ask an Omnigent admin to reconnect the subgroup in "
            "Settings → Admin → Channels"
        )
    # Repair transfers secret ownership to the repairing human, even
    # when healthy: the previous owner may be deactivated.
    if actor is not None:
        if subgroup_bot and binding.get("subgroup_id"):
            subgroup = await asyncio.to_thread(_subgroup, store, str(binding["subgroup_id"]))
            await asyncio.to_thread(
                _save_subgroup,
                store,
                str(binding["subgroup_id"]),
                {**subgroup, "connected_by": actor},
            )
            binding = await asyncio.to_thread(_binding, store, project_id, binding_id)
        elif not subgroup_bot:
            binding = await asyncio.to_thread(
                _update, store, project_id, binding_id, {}, actor=actor
            )
    health = await _channel_health(
        store, project_id=project_id, binding_id=binding_id, binding=binding, base_url=base_url
    )
    by_name = {item["name"]: item for item in health["checks"]}
    steps: list[dict[str, Any]] = []
    url = health["webhook_url"]
    secret = binding.get("secret") or ""
    bot_healthy = by_name["bot_token"]["ok"] is True
    webhook_healthy = by_name["webhook"]["ok"] is True

    if maintainer_token and not bot_healthy:
        try:
            created = await _create_bot_with_user_token(
                store,
                project_id=project_id,
                binding_id=binding_id,
                binding=binding,
                user_token=maintainer_token,
                bearer=False,
                expires_at=None,
                base_url=base_url,
                actor=actor,
                source="maintainer",
            )
        except OmnigentError as failure:
            steps.append(
                {
                    "name": "bot_token",
                    "ok": False,
                    "action": "paste_maintainer_token",
                    "detail": f"{failure} The maintainer token was not stored.",
                }
            )
        else:
            steps.append(
                {
                    "name": "bot_token",
                    "ok": True,
                    "action": "bot_recreated",
                    "detail": (
                        "Developer bot recreated with the one-time maintainer "
                        "token, which was discarded and not stored."
                    ),
                }
            )
            webhook_by = created.get("webhook_created_by")
            if webhook_by == "existing" and by_name["webhook"]["ok"] is False:
                # Hook exists but triggers are wrong; create-bot leaves it
                # alone, so fix it with the maintainer token while we have it.
                hook_id = health["webhook_id"]
                result = await asyncio.to_thread(
                    gitlab_api.update_webhook,
                    {**binding, "service_token": maintainer_token},
                    int(hook_id),
                    url,
                    secret,
                )
                steps.append(
                    {
                        "name": "webhook",
                        "ok": result.ok,
                        "action": "webhook_updated" if result.ok else "paste_maintainer_token",
                        "detail": (
                            "Webhook triggers fixed in GitLab."
                            if result.ok
                            else "GitLab refused the webhook fix; paste a "
                            "maintainer token for this repo and retry."
                        ),
                    }
                )
            else:
                steps.append(
                    {
                        "name": "webhook",
                        "ok": webhook_by != "failed",
                        "action": (
                            "none"
                            if webhook_by == "existing"
                            else "webhook_created"
                            if webhook_by in ("bot", "maintainer")
                            else "paste_maintainer_token"
                        ),
                        "detail": (
                            "Webhook already existed in GitLab."
                            if webhook_by == "existing"
                            else f"Webhook created in GitLab with the {webhook_by} token."
                            if webhook_by in ("bot", "maintainer")
                            else "GitLab refused webhook creation; paste a "
                            "maintainer token for this repo and retry."
                        ),
                    }
                )
    elif maintainer_token and bot_healthy and not webhook_healthy:
        steps.append(
            {
                "name": "bot_token",
                "ok": True,
                "action": "none",
                "detail": "Bot token already healthy.",
            }
        )
        hook_id = health["webhook_id"]
        maintainer_binding = {**binding, "service_token": maintainer_token}
        if hook_id:
            result = await asyncio.to_thread(
                gitlab_api.update_webhook, maintainer_binding, int(hook_id), url, secret
            )
            action = "webhook_updated"
        else:
            result = await asyncio.to_thread(
                gitlab_api.create_webhook, maintainer_binding, url, secret
            )
            action = "webhook_created"
        steps.append(
            {
                "name": "webhook",
                "ok": result.ok,
                "action": action if result.ok else "paste_maintainer_token",
                "detail": (
                    "Webhook triggers fixed in GitLab with the one-time maintainer token, "
                    "which was discarded and not stored."
                    if result.ok and hook_id
                    else "Webhook created in GitLab with the one-time maintainer token, "
                    "which was discarded and not stored."
                    if result.ok
                    else "GitLab refused the webhook fix; paste a "
                    "maintainer token for this repo and retry."
                ),
            }
        )
    elif by_name["bot_token"]["ok"] is not True:
        steps.append(
            {
                "name": "bot_token",
                "ok": False,
                "action": (
                    "ask_admin_reconnect_subgroup"
                    if subgroup_bot
                    else "retry_check"
                    if by_name["bot_token"]["ok"] is None
                    else "paste_maintainer_token"
                ),
                "detail": by_name["bot_token"]["detail"]
                + (
                    " Ask an admin to reconnect the subgroup; its one bot is shared."
                    if subgroup_bot
                    else " Paste a maintainer token once to recreate the "
                    "Developer bot + webhook; it is used once and not stored."
                ),
            }
        )
    elif by_name["webhook"]["ok"] is True:
        steps.append(
            {"name": "webhook", "ok": True, "action": "none", "detail": "Webhook already healthy."}
        )
    elif by_name["webhook"]["ok"] is False:
        hook_id = health["webhook_id"]
        if hook_id:
            result = await asyncio.to_thread(
                gitlab_api.update_webhook, binding, int(hook_id), url, secret
            )
            action = "webhook_updated"
        else:
            result = await asyncio.to_thread(gitlab_api.create_webhook, binding, url, secret)
            action = "webhook_created"
        steps.append(
            {
                "name": "webhook",
                "ok": result.ok,
                "action": action if result.ok else "paste_maintainer_token",
                "detail": (
                    "Webhook triggers fixed in GitLab."
                    if result.ok and hook_id
                    else "Webhook created in GitLab with signing token."
                    if result.ok
                    else "GitLab refused the webhook fix with the Developer "
                    "bot token; paste a maintainer token once to recreate "
                    "the bot + webhook. It is used once and not stored."
                ),
            }
        )
    else:
        steps.append(
            {
                "name": "webhook",
                "ok": None,
                "action": "retry_check",
                "detail": by_name["webhook"]["detail"],
            }
        )

    record(
        store,
        project_id,
        "channel_repair",
        actor=actor,
        binding_id=binding_id,
        reason="; ".join(f"{step['name']}:{step['action']}" for step in steps),
    )
    fresh = await asyncio.to_thread(_binding, store, project_id, binding_id)
    after = await _channel_health(
        store, project_id=project_id, binding_id=binding_id, binding=fresh, base_url=base_url
    )
    return {**after, "steps": steps, "health_before": health}


def _is_admin(request: Request, user_id: str | None) -> bool:
    permissions = getattr(request.app.state, "permission_store", None)
    if permissions is None:
        return True  # Single-user server: its one user is the admin.
    return bool(user_id and effective_admin(permissions.is_admin(user_id)))


def _require_admin(request: Request, auth_provider: Any) -> str | None:
    factory = request.app.state.factory
    if factory is None or not factory.may_be_enabled() or not factory.beta_ready():
        raise OmnigentError("Project not found", code=ErrorCode.NOT_FOUND)
    if request_from_agent(request):
        raise OmnigentError("Only a person can do this, not an agent", code=ErrorCode.FORBIDDEN)
    user_id = require_user(request, auth_provider)
    if not _is_admin(request, user_id):
        raise OmnigentError(
            "Only an Omnigent admin can connect a GitLab subgroup. "
            "Ask an admin to connect it in Settings → Admin → Channels.",
            code=ErrorCode.FORBIDDEN,
        )
    return user_id


def _subgroup_id(instance_url: str, group_id: int) -> str:
    return _hash_key(f"{instance_url}|group|{group_id}")


def _subgroup_json(
    subgroup_id: str, payload: dict[str, Any], *, admin: bool = False
) -> dict[str, Any]:
    state = payload.get("state", "needs_repair")
    expires = payload.get("service_token_expires_at")
    if expires and expires <= int(time.time()) and state == "connected":
        state = "needs_repair"
    result = {
        "object": "gitlab_subgroup",
        "id": subgroup_id,
        "instance_url": payload.get("instance_url"),
        "group_id": payload.get("group_id"),
        "group_path": payload.get("group_path"),
        "state": state,
        "bot_username": payload.get("bot_username"),
        "bot_scope": "subgroup",
        "min_access_level": _min_access_level(payload),
        "min_access_label": _access_label(_min_access_level(payload)),
        "expires_at": expires,
        "last_delivery_at": payload.get("last_delivery_at"),
        "webhook_configured": bool(payload.get("webhook_id") or payload.get("webhook_url")),
        "oauth_available": bool(
            payload.get("oauth_client_id") or _env_oauth_app(payload.get("instance_url"))
        ),
        "oauth_app_source": (
            "group"
            if payload.get("oauth_client_id")
            else "env"
            if _env_oauth_app(payload.get("instance_url"))
            else None
        ),
    }
    if admin:
        result.update(
            connected_by=payload.get("connected_by"),
            connected_at=payload.get("connected_at"),
            detail=payload.get("detail"),
            webhook_path=f"/v1/gitlab/subgroups/{subgroup_id}/webhooks",
            allow_private_instance=bool(payload.get("allow_private_instance")),
        )
    return result


def _subgroups(store: SqlAlchemyBetaFactoryStore) -> list[tuple[str, dict[str, Any]]]:
    page = store.list_docs(WORKSPACE_SCOPE, SUBGROUP_KIND, limit=PAGE_MAX)
    return [
        (_doc.key, _resolve_subgroup(store, _doc.key, _doc.payload))
        for _doc in page.items
        if _doc.payload.get("v") == 1
    ]


def _resolve_subgroup(
    store: SqlAlchemyBetaFactoryStore, subgroup_id: str, payload: dict[str, Any]
) -> dict[str, Any]:
    return gitlab_secrets.resolve(
        store,
        payload,
        scope="subgroup",
        doc_id=subgroup_id,
        user_id=payload.get("connected_by"),
        migrate_write=lambda protected: store.put_doc(
            WORKSPACE_SCOPE, SUBGROUP_KIND, subgroup_id, protected
        ),
    )


def _subgroup(store: SqlAlchemyBetaFactoryStore, subgroup_id: str) -> dict[str, Any]:
    doc = store.get_doc(WORKSPACE_SCOPE, SUBGROUP_KIND, subgroup_id)
    if doc is None or doc.payload.get("v") != 1:
        raise OmnigentError("No such connected GitLab subgroup", code=ErrorCode.NOT_FOUND)
    return _resolve_subgroup(store, subgroup_id, doc.payload)


def _save_subgroup(
    store: SqlAlchemyBetaFactoryStore, subgroup_id: str, payload: dict[str, Any]
) -> dict[str, Any]:
    """Save a subgroup; ``connected_by`` owns its secrets.

    Reconnect/edit by another admin re-stores every secret under them
    (repair transfers ownership); the previous owner's rows are deleted
    once the new doc lands.
    """
    previous = store.get_doc(WORKSPACE_SCOPE, SUBGROUP_KIND, subgroup_id)
    full = dict(payload)
    full.pop("_secret_unavailable", None)
    stored = gitlab_secrets.protect(
        store,
        full,
        scope="subgroup",
        doc_id=subgroup_id,
        user_id=payload.get("connected_by"),
    )
    for field in gitlab_secrets.SECRET_FIELDS:
        if not payload.get(field) and payload.get(f"{field}_ref"):
            stored[f"{field}_ref"] = payload[f"{field}_ref"]
    store.put_doc(WORKSPACE_SCOPE, SUBGROUP_KIND, subgroup_id, stored)
    if previous is not None:
        gitlab_secrets.delete_stale_refs(store, previous.payload, stored)
    return payload


def _subgroup_receiver_url(base_url: str, subgroup_id: str) -> str:
    return f"{base_url.rstrip('/')}/v1/gitlab/subgroups/{subgroup_id}/webhooks"


async def _finish_subgroup_connect(
    store: SqlAlchemyBetaFactoryStore,
    *,
    subgroup_id: str,
    payload: dict[str, Any],
    token: str,
    bearer: bool,
    base_url: str,
    existing: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Create/find signed group webhook; connected only when it exists."""
    url = _subgroup_receiver_url(base_url, subgroup_id)
    listed = await asyncio.to_thread(
        gitlab_api.list_group_webhooks,
        payload["instance_url"],
        payload["group_id"],
        token,
        bearer=bearer,
        allow_private=bool(payload.get("allow_private_instance")),
    )
    if listed.ok and isinstance(listed.data, list) and len(listed.data) == 100:
        for page in range(2, 21):
            more = await asyncio.to_thread(
                gitlab_api.list_group_webhooks,
                payload["instance_url"],
                payload["group_id"],
                token,
                bearer=bearer,
                allow_private=bool(payload.get("allow_private_instance")),
                page=page,
            )
            if not more.ok or not isinstance(more.data, list):
                listed = more
                break
            listed.data.extend(more.data)
            if len(more.data) < 100:
                break
    if not listed.ok or not isinstance(listed.data, list):
        if existing and existing.get("state") == "connected":
            raise OmnigentError(
                "GitLab refused that subgroup token for webhook setup; "
                "the existing connected subgroup was left unchanged",
                code=ErrorCode.CONFLICT,
            )
        payload = {
            **payload,
            "state": channel_state.subgroup_transition(
                payload.get("state", "connecting"), channel_state.SubgroupState.NEEDS_REPAIR
            ).value,
            "detail": "Group webhook could not be listed; check subgroup Owner access.",
            "webhook_url": url,
        }
        await asyncio.to_thread(_save_subgroup, store, subgroup_id, payload)
        return _subgroup_json(subgroup_id, payload, admin=True)
    hook = None
    if listed.ok and isinstance(listed.data, list):
        hook = next(
            (item for item in listed.data if isinstance(item, dict) and item.get("url") == url),
            None,
        )
    if hook is not None and type(hook.get("id")) is int:
        updated = await asyncio.to_thread(
            gitlab_api.update_group_webhook,
            payload["instance_url"],
            payload["group_id"],
            hook["id"],
            token,
            url,
            payload["secret"],
            bearer=bearer,
            allow_private=bool(payload.get("allow_private_instance")),
        )
        hook = updated.data if updated.ok and isinstance(updated.data, dict) else None
        if hook is None:
            if existing and existing.get("state") == "connected":
                raise OmnigentError(
                    "Group webhook could not be updated; the existing connected "
                    "subgroup was left unchanged. Check subgroup Owner access.",
                    code=ErrorCode.CONFLICT,
                )
            payload = {
                **payload,
                "state": channel_state.subgroup_transition(
                    payload.get("state", "connecting"), channel_state.SubgroupState.NEEDS_REPAIR
                ).value,
                "detail": "Group webhook could not be updated; check subgroup Owner access.",
                "webhook_url": url,
            }
            await asyncio.to_thread(_save_subgroup, store, subgroup_id, payload)
            return _subgroup_json(subgroup_id, payload, admin=True)
    if hook is None:
        created = await asyncio.to_thread(
            gitlab_api.create_group_webhook,
            payload["instance_url"],
            payload["group_id"],
            token,
            url,
            payload["secret"],
            bearer=bearer,
            allow_private=bool(payload.get("allow_private_instance")),
        )
        hook = created.data if created.ok and isinstance(created.data, dict) else None
        if hook is None:
            if existing and existing.get("state") == "connected":
                raise OmnigentError(
                    "Group webhook could not be created; the existing connected "
                    "subgroup was left unchanged. Check subgroup Owner access.",
                    code=ErrorCode.CONFLICT,
                )
            payload = {
                **payload,
                "state": channel_state.subgroup_transition(
                    payload.get("state", "connecting"), channel_state.SubgroupState.NEEDS_REPAIR
                ).value,
                "detail": "Group webhook could not be created; check subgroup Owner access.",
                "webhook_url": url,
            }
            await asyncio.to_thread(_save_subgroup, store, subgroup_id, payload)
            return _subgroup_json(subgroup_id, payload, admin=True)
    payload = {
        **payload,
        "state": channel_state.subgroup_transition(
            payload.get("state", "connecting"), channel_state.SubgroupState.CONNECTED
        ).value,
        "detail": None,
        "webhook_id": hook.get("id"),
        "webhook_url": url,
    }
    await asyncio.to_thread(_save_subgroup, store, subgroup_id, payload)
    return _subgroup_json(subgroup_id, payload, admin=True)


async def _connect_subgroup_paste(
    store: SqlAlchemyBetaFactoryStore,
    body: GitLabSubgroupBody,
    *,
    actor: str | None,
    base_url: str,
    subgroup_id_override: str | None = None,
    existing_override: dict[str, Any] | None = None,
) -> dict[str, Any]:
    instance_url = _cleaned(
        GitLabLinkBody(
            instance_url=body.instance_url,
            gitlab_project_id=1,
            allow_private_instance=body.allow_private_instance,
        )
    )
    if body.expires_at is not None and body.expires_at <= int(time.time()):
        raise _invalid("That subgroup token expiry is in the past; rotate it first")
    webhook_secret = (body.webhook_secret or "").strip() or None
    if (
        webhook_secret is not None
        and not webhook_secret.startswith("whsec_")
        and len(webhook_secret) < 16
    ):
        raise _invalid("That webhook secret is too short; use whsec_ signing or 16+ characters")
    if webhook_secret is not None and webhook_secret.startswith("whsec_"):
        try:
            key = base64.b64decode(webhook_secret.removeprefix("whsec_"), validate=True)
        except ValueError:
            raise _invalid("That webhook signing secret is not valid whsec_ base64") from None
        if len(key) < 16:
            raise _invalid("That webhook signing secret is too short")
    requested_path = body.group_path.strip().strip("/")
    group = await asyncio.to_thread(
        gitlab_api.get_group,
        instance_url,
        requested_path,
        body.token,
        allow_private=body.allow_private_instance,
    )
    if group.token_rejected:
        raise _invalid("GitLab refused that subgroup token; check Owner access and scopes")
    if not group.ok or not isinstance(group.data, dict):
        raise OmnigentError("GitLab could not verify the subgroup; retry", code=ErrorCode.CONFLICT)
    group_id = group.data.get("id")
    group_path = str(group.data.get("full_path") or "").strip().strip("/")
    if type(group_id) is not int or group_id <= 0 or group_path.lower() != requested_path.lower():
        raise _invalid("GitLab returned a different subgroup; check the subgroup path")
    who = await asyncio.to_thread(
        gitlab_api.validate_token,
        instance_url,
        body.token,
        allow_private=body.allow_private_instance,
    )
    if who.token_rejected or not who.ok:
        raise _invalid("GitLab refused that subgroup token; check Owner access and scopes")
    username = who.data.get("username") if isinstance(who.data, dict) else None
    if not username:
        raise _invalid("GitLab could not identify that subgroup service account")
    subgroup_id = subgroup_id_override or _subgroup_id(instance_url, group_id)
    existing = existing_override
    if existing is None:
        with contextlib.suppress(OmnigentError):
            existing = _subgroup(store, subgroup_id)
    payload = {
        "v": 1,
        "instance_url": instance_url,
        "allow_private_instance": body.allow_private_instance,
        "group_id": group_id,
        "group_path": group_path,
        "secret": webhook_secret
        or (existing or {}).get("secret")
        or gitlab_forwarding.new_signing_secret(),
        "service_token": body.token,
        "service_token_expires_at": body.expires_at,
        "bot_username": username,
        "min_access_level": body.min_access_level or _min_access_level(existing or {}),
        "state": channel_state.SubgroupState.CONNECTING.value,
        "connected_by": actor,
        "connected_at": int(time.time()),
        "last_delivery_at": (existing or {}).get("last_delivery_at"),
        "generation": (existing or {}).get("generation", 0),
        # Paste/edit reconnect must not drop the group app users connect
        # with; it only carries over for the same instance + subgroup.
        "oauth_client_id": (
            (existing or {}).get("oauth_client_id")
            if existing
            and existing.get("instance_url") == instance_url
            and str(existing.get("group_path") or "").lower() == group_path.lower()
            else None
        ),
        "oauth_client_secret": (
            (existing or {}).get("oauth_client_secret")
            if existing
            and existing.get("instance_url") == instance_url
            and str(existing.get("group_path") or "").lower() == group_path.lower()
            else None
        ),
    }
    return await _finish_subgroup_connect(
        store,
        subgroup_id=subgroup_id,
        payload=payload,
        token=body.token,
        bearer=False,
        base_url=base_url,
        existing=existing,
    )


def _eligible_repos(
    subgroup: dict[str, Any], token: str, *, bearer: bool = False
) -> list[dict[str, Any]]:
    """Repos meeting the subgroup admin's access floor; token not stored."""
    min_access_level = _min_access_level(subgroup)
    who = gitlab_api.validate_token(
        subgroup["instance_url"],
        token,
        allow_private=bool(subgroup.get("allow_private_instance")),
        bearer=bearer,
    )
    if who.token_rejected or not who.ok:
        raise _invalid("GitLab refused that token; check its scopes and expiry")
    username = who.data.get("username") if isinstance(who.data, dict) else None
    if not username or username == subgroup.get("bot_username"):
        raise _invalid("Use your own token, not the subgroup bot token, to select repos")
    items: list[Any] = []
    result = None
    for page in range(1, 21):
        result = gitlab_api.member_projects(
            subgroup["instance_url"],
            token,
            min_access_level=min_access_level,
            allow_private=bool(subgroup.get("allow_private_instance")),
            page=page,
            bearer=bearer,
        )
        if not result.ok or not isinstance(result.data, list):
            break
        items.extend(result.data)
        if len(result.data) < 100:
            break
    assert result is not None
    if result.ok and isinstance(result.data, list) and len(result.data) == 100:
        raise OmnigentError(
            "Too many member projects to verify access safely; narrow the subgroup",
            code=ErrorCode.CONFLICT,
        )
    if result.token_rejected:
        raise _invalid(
            "GitLab refused that token; use a token for a "
            f"{_access_label(min_access_level)} of the repo"
        )
    if not result.ok:
        raise OmnigentError(
            f"GitLab could not list your {_access_label(min_access_level)} repos; retry",
            code=ErrorCode.CONFLICT,
        )
    prefix = str(subgroup.get("group_path") or "").strip("/") + "/"
    repos = []
    for item in items:
        if not isinstance(item, dict) or type(item.get("id")) is not int:
            continue
        path = str(item.get("path_with_namespace") or "")
        if not path.startswith(prefix):
            continue
        permissions = item.get("permissions") or {}
        levels = [
            (permissions.get(name) or {}).get("access_level")
            for name in ("project_access", "group_access")
            if isinstance(permissions, dict)
        ]
        access = max([level for level in levels if type(level) is int], default=0)
        if access < min_access_level:
            continue
        repos.append(
            {
                "gitlab_project_id": item["id"],
                "project_path": path,
                "access_level": access,
            }
        )
    return repos


def _proof_key(user_id: str | None, subgroup_id: str) -> str:
    return _hash_key(f"proof|{user_id}|{subgroup_id}")


def _subgroup_proof(
    store: SqlAlchemyBetaFactoryStore, user_id: str | None, subgroup_id: str
) -> dict[str, Any] | None:
    doc = store.get_doc(WORKSPACE_SCOPE, SUBGROUP_PROOF_KIND, _proof_key(user_id, subgroup_id))
    if doc is None or doc.payload.get("v") != 1:
        return None
    if int(doc.payload.get("expires_at") or 0) <= int(time.time()):
        return None
    return gitlab_secrets.resolve(
        store,
        doc.payload,
        scope="proof",
        doc_id=_proof_key(user_id, subgroup_id),
        user_id=user_id,
        migrate_write=lambda protected: store.put_doc(
            WORKSPACE_SCOPE, SUBGROUP_PROOF_KIND, _proof_key(user_id, subgroup_id), protected
        ),
    )


def _subgroup_oauth_app(
    subgroup: dict[str, Any], *, client_id: str | None = None, client_secret: str | None = None
) -> dict[str, Any] | None:
    """Group-owned app pasted by admin wins; else the env app for instance."""
    if client_id and client_secret:
        return {"source": "group", "client_id": client_id, "client_secret": client_secret}
    if subgroup.get("oauth_client_id") and subgroup.get("oauth_client_secret"):
        return {
            "source": "group",
            "client_id": subgroup["oauth_client_id"],
            "client_secret": subgroup["oauth_client_secret"],
        }
    return _env_oauth_app(subgroup.get("instance_url"))


async def _eligible_for_caller(
    store: SqlAlchemyBetaFactoryStore,
    *,
    subgroup_id: str,
    subgroup: dict[str, Any],
    user_id: str | None,
    maintainer_token: str,
) -> list[dict[str, Any]]:
    """Paste token, or Bearer proof bound to this user + subgroup."""
    token = maintainer_token.strip()
    if token:
        return await asyncio.to_thread(_eligible_repos, subgroup, token)
    proof = _subgroup_proof(store, user_id, subgroup_id)
    if proof is None or not proof.get("access_token"):
        raise _invalid("Connect GitLab to list your repos, or paste a maintainer token instead")
    return await asyncio.to_thread(
        _eligible_repos, subgroup, str(proof["access_token"]), bearer=True
    )


def _consume_workspace_oauth_state(
    store: SqlAlchemyBetaFactoryStore, key: str
) -> dict[str, Any] | None:
    """Single-use workspace OAuth state: only the delete winner proceeds."""
    doc = store.get_doc(WORKSPACE_SCOPE, WORKSPACE_OAUTH_STATE_KIND, key)
    if doc is None or not store.delete_doc(WORKSPACE_SCOPE, WORKSPACE_OAUTH_STATE_KIND, key):
        return None
    pending = gitlab_secrets.resolve(
        store,
        doc.payload,
        scope="workspace-oauth-state",
        doc_id=key,
        user_id=doc.payload.get("user_id"),
    )
    gitlab_secrets.delete_refs(
        store,
        doc.payload,
        scope="workspace-oauth-state",
        doc_id=key,
        user_id=doc.payload.get("user_id"),
    )
    return pending


def _start_workspace_oauth(
    store: SqlAlchemyBetaFactoryStore,
    *,
    purpose: str,
    user_id: str | None,
    instance_url: str,
    allow_private: bool,
    app: dict[str, Any],
    scope: str,
    base_url: str,
    extra: dict[str, Any],
) -> dict[str, Any]:
    state = f"{purpose}.{secrets.token_urlsafe(32)}"
    verifier = secrets.token_urlsafe(64)
    challenge = (
        base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b"=").decode()
    )
    redirect_uri = _fixed_oauth_redirect_uri(base_url)
    store.put_doc(
        WORKSPACE_SCOPE,
        WORKSPACE_OAUTH_STATE_KIND,
        _hash_key(state),
        gitlab_secrets.protect(
            store,
            {
                "v": 1,
                "purpose": purpose,
                "user_id": user_id,
                "instance_url": instance_url,
                "allow_private_instance": allow_private,
                "app_source": app.get("source"),
                # Group-owned app secret rides only in this single-use state
                # (credential-store encrypted); env app
                # secret is re-read from env and never copied here.
                "oauth_client_id": app["client_id"] if app.get("source") == "group" else None,
                "oauth_client_secret": (
                    app["client_secret"] if app.get("source") == "group" else None
                ),
                "code_verifier": verifier,
                "redirect_uri": redirect_uri,
                "expires_at": int(time.time()) + OAUTH_STATE_TTL_SECONDS,
                **extra,
            },
            scope="workspace-oauth-state",
            doc_id=_hash_key(state),
            user_id=user_id,
        ),
        insert_only=True,
    )
    authorize_url = f"{instance_url}/oauth/authorize?" + urlencode(
        {
            "client_id": app["client_id"],
            "redirect_uri": redirect_uri,
            "response_type": "code",
            "scope": scope,
            "state": state,
            "code_challenge": challenge,
            "code_challenge_method": "S256",
        }
    )
    return {
        "object": "gitlab_oauth_start",
        "authorize_url": authorize_url,
        "redirect_uri": redirect_uri,
        "app_source": app.get("source"),
        "scope": scope,
    }


def add_routes(router: APIRouter, gate: BetaGate) -> None:
    """GitLab link routes; writes under this path remain owner-only."""
    warn_if_env_oauth_unset()
    reader = Depends(gate.project())
    owner = Depends(gate.project(owner_only=True))
    base = "/v1/projects/{project_id}/gitlab"

    def beta(request: Request) -> SqlAlchemyBetaFactoryStore:
        return request.app.state.factory.beta

    @router.get(base + "/links")
    async def get_gitlab_links(
        request: Request,
        caller: BetaCaller = reader,
        after: str | None = Query(None, max_length=64),
        limit: int = Query(50, ge=1, le=PAGE_MAX),
    ) -> dict[str, Any]:
        """One page of the GitLab projects the project is linked to."""
        page = await asyncio.to_thread(
            list_links,
            beta(request),
            caller.project.id,
            after=after,
            limit=limit,
            owner=caller.is_owner,
        )
        return {"object": "list", "data": page.items, "next_cursor": page.next_cursor}

    @router.post(base + "/links")
    async def link_gitlab_project(
        request: Request, body: GitLabLinkBody, caller: BetaCaller = owner
    ) -> dict[str, Any]:
        """Link the project to a GitLab project, in starting state.

        The response carries the webhook secret once: paste the webhook path
        and secret into GitLab (Settings, Webhooks) with the issue, merge
        request and pipeline triggers. A verified test delivery activates
        the link. A GitLab project another Factory project holds is 409.
        """
        instance_url = _cleaned(body)
        base_url = _factory_base_url(instance_url)
        result = await asyncio.to_thread(
            _claim_link,
            beta(request),
            caller.project.id,
            body,
            instance_url,
            actor=caller.user_id,
            factory=request.app.state.factory,
        )
        result["webhook_url"] = _receiver_url(base_url, caller.project.id, result["id"])
        return result

    @router.delete(base + "/links/{binding_id}")
    async def unlink_gitlab_project(
        request: Request, binding_id: str, caller: BetaCaller = owner
    ) -> dict[str, Any]:
        """Unlink: remove the per-repo webhook, disable, release the claim.

        The binding, stream and audit history are kept (``deleted`` is
        false); subgroup ingress keeps the group webhook. Idempotent.
        """
        key = parse_id(binding_id)
        if key is None:
            raise OmnigentError("This project has no such GitLab link", code=ErrorCode.NOT_FOUND)
        return await _unlink_link(
            beta(request),
            project_id=caller.project.id,
            binding_id=key,
            base_url=_configured_factory_base_url(),
            actor=caller.user_id,
        )

    @router.post(base + "/links/{binding_id}/repair")
    async def repair_gitlab_link(
        request: Request, binding_id: str, caller: BetaCaller = owner
    ) -> dict[str, Any]:
        """Re-issue the webhook secret without unlinking; back to starting."""
        store = beta(request)
        secret = gitlab_forwarding.new_signing_secret()

        def repair() -> dict[str, Any]:
            _binding(store, caller.project.id, binding_id)
            payload = _update(
                store,
                caller.project.id,
                binding_id,
                {"secret": secret, "state": "starting"},
                actor=caller.user_id,
            )
            record(
                store,
                caller.project.id,
                "repaired",
                actor=caller.user_id,
                binding_id=binding_id,
            )
            result = _link_json(binding_id, payload, owner=True)
            result["webhook_secret"] = secret
            return result

        return await asyncio.to_thread(repair)

    @router.patch(base + "/links/{binding_id}/service-account")
    async def set_gitlab_service_account(
        request: Request,
        binding_id: str,
        body: GitLabServiceAccountBody,
        caller: BetaCaller = owner,
    ) -> dict[str, Any]:
        """Store/rotate the service account token, encrypted; never echoed back.

        The token is validated against GitLab and the bot username is taken
        from GitLab's answer, so loop prevention uses the real identity.
        """
        store = beta(request)
        binding = _binding(store, caller.project.id, binding_id)
        _require_repo_bot(binding)
        result = await asyncio.to_thread(
            gitlab_api.validate_token,
            binding["instance_url"],
            body.token,
            allow_private=gitlab_api.binding_allows_private(binding),
        )
        if result.token_rejected:
            raise _invalid("GitLab refused that token; check it and its scopes")
        if not result.ok or not isinstance(result.data, dict):
            raise OmnigentError(
                "GitLab could not be reached to validate the token; retry",
                code=ErrorCode.CONFLICT,
            )
        username = result.data.get("username")
        if not isinstance(username, str) or not username:
            raise _invalid("GitLab did not name that token's user; check it and its scopes")
        if body.expires_at is not None and body.expires_at <= int(time.time()):
            raise _invalid("That token expiry is in the past; rotate the token first")

        def change() -> dict[str, Any]:
            payload = _update(
                store,
                caller.project.id,
                binding_id,
                {
                    "service_token": body.token,
                    "service_token_expires_at": body.expires_at,
                    "service_token_set_at": int(time.time()),
                    "token_state": "ok",
                    "bot_username": username,
                },
                actor=caller.user_id,
            )
            record(
                store,
                caller.project.id,
                "service_account_set",
                actor=caller.user_id,
                binding_id=binding_id,
            )
            return _link_json(binding_id, payload, owner=True)

        return await asyncio.to_thread(change)

    @router.post(base + "/links/{binding_id}/service-account/create-bot")
    async def create_gitlab_bot_token(
        request: Request,
        binding_id: str,
        body: GitLabCreateBotBody,
        caller: BetaCaller = owner,
    ) -> dict[str, Any]:
        """Create the bot token for the maintainer; never store their token."""
        store = beta(request)
        binding = _binding(store, caller.project.id, binding_id)
        _require_repo_bot(binding)
        return await _create_bot_with_user_token(
            store,
            project_id=caller.project.id,
            binding_id=binding_id,
            binding=binding,
            user_token=body.maintainer_token,
            bearer=False,
            expires_at=body.expires_at,
            base_url=_factory_base_url(binding.get("instance_url")),
            actor=caller.user_id,
            source="maintainer",
        )

    @router.delete(base + "/links/{binding_id}/service-account")
    async def remove_gitlab_service_account(
        request: Request, binding_id: str, caller: BetaCaller = owner
    ) -> dict[str, Any]:
        """Remove the service account token; inbound webhooks keep working."""
        store = beta(request)

        def change() -> dict[str, Any]:
            _require_repo_bot(_binding(store, caller.project.id, binding_id))
            # Only the service token goes: the webhook signing secret
            # stays, so inbound deliveries keep verifying.
            payload = _update(
                store,
                caller.project.id,
                binding_id,
                {
                    "service_token": None,
                    "service_token_expires_at": None,
                    # Explicit removal revokes pending live actions at act
                    # time; never-configured links keep token_state None.
                    "token_state": "removed",
                },
                actor=caller.user_id,
            )
            record(
                store,
                caller.project.id,
                "service_account_removed",
                actor=caller.user_id,
                binding_id=binding_id,
            )
            return _link_json(binding_id, payload, owner=True)

        return await asyncio.to_thread(change)

    @router.post(base + "/links/{binding_id}/webhook")
    async def create_gitlab_webhook(
        request: Request, binding_id: str, caller: BetaCaller = owner
    ) -> dict[str, Any]:
        """Create the project webhook in GitLab using the service token."""
        store = beta(request)
        binding = _binding(store, caller.project.id, binding_id)
        if binding.get("ingress") == "subgroup":
            raise _invalid(
                "This repo uses the subgroup group webhook as its one ingress; "
                "do not create a per-repo webhook"
            )
        if not binding.get("service_token"):
            raise _invalid("Configure a service account token first")
        url = _receiver_url(
            _factory_base_url(binding.get("instance_url")), caller.project.id, binding_id
        )
        existing = await asyncio.to_thread(gitlab_api.list_webhooks, binding)
        if existing.token_rejected:
            _update(
                store,
                caller.project.id,
                binding_id,
                {"state": "needs_repair", "token_state": "needs_repair"},
            )
            raise _invalid("GitLab refused the service token; rotate it and retry")
        if existing.ok and isinstance(existing.data, list):
            if any(isinstance(hook, dict) and hook.get("url") == url for hook in existing.data):
                return {"object": "project.gitlab_webhook", "url": url, "created": False}
        secret = binding.get("secret") or ""
        result = await asyncio.to_thread(gitlab_api.create_webhook, binding, url, secret)
        if result.token_rejected:
            _update(
                store,
                caller.project.id,
                binding_id,
                {"state": "needs_repair", "token_state": "needs_repair"},
            )
            raise _invalid("GitLab refused the service token; rotate it and retry")
        if not result.ok:
            raise OmnigentError(
                "GitLab could not create the webhook; retry", code=ErrorCode.CONFLICT
            )
        record(
            store,
            caller.project.id,
            "webhook_created",
            actor=caller.user_id,
            binding_id=binding_id,
        )
        return {"object": "project.gitlab_webhook", "url": url, "created": True}

    @router.post(base + "/links/{binding_id}/channel-health")
    async def gitlab_channel_health(
        request: Request, binding_id: str, caller: BetaCaller = owner
    ) -> dict[str, Any]:
        """Check bot token, webhook and deliveries for one channel."""
        store = beta(request)
        binding = _binding(store, caller.project.id, binding_id)
        return await _channel_health(
            store,
            project_id=caller.project.id,
            binding_id=binding_id,
            binding=binding,
            base_url=_configured_factory_base_url(),
        )

    @router.post(base + "/links/{binding_id}/channel-health/repair")
    async def gitlab_channel_repair(
        request: Request,
        binding_id: str,
        body: GitLabChannelRepairBody | None = None,
        caller: BetaCaller = owner,
    ) -> dict[str, Any]:
        """Idempotent repair: fix the webhook; report bot consent actions.

        Repo ingress: the owner repairs, optionally with a one-time
        maintainer token to recreate the Developer bot + webhook.
        Subgroup ingress: only an Omnigent admin may repair, and no
        maintainer token is accepted for the shared subgroup bot.
        """
        store = beta(request)
        binding = _binding(store, caller.project.id, binding_id)
        if binding.get("ingress") == "subgroup" and (
            request_from_agent(request) or not _is_admin(request, caller.user_id)
        ):
            raise OmnigentError(
                "Only an Omnigent admin can repair a subgroup channel. "
                "Ask an admin to repair it in Settings → Admin → Channels.",
                code=ErrorCode.FORBIDDEN,
            )
        return await _repair_channel(
            store,
            project_id=caller.project.id,
            binding_id=binding_id,
            binding=binding,
            base_url=_factory_base_url(binding.get("instance_url")),
            actor=caller.user_id,
            maintainer_token=body.maintainer_token if body else None,
        )

    async def _workspace_oauth_callback(
        request: Request,
        *,
        user_id: str | None,
        code: str | None,
        state: str | None,
        error: str | None,
    ) -> RedirectResponse:
        """Subgroup-admin and identity-proof callbacks (fixed redirect)."""
        home = _configured_factory_base_url() or str(request.base_url).rstrip("/")
        purpose = (state or "").split(".", 1)[0]
        redirect_path = "/settings/admin-channels" if purpose == "subgroup" else "/?tab=channels"

        def back(result: str, message: str) -> RedirectResponse:
            query = urlencode({"gitlab_oauth": result, "gitlab_oauth_message": message})
            sep = "&" if "?" in redirect_path else "?"
            return RedirectResponse(url=f"{home}{redirect_path}{sep}{query}", status_code=302)

        store = beta(request)
        if not state:
            return back("error", "GitLab OAuth state was missing; start Connect again.")
        key = _hash_key(state)
        pending = _consume_workspace_oauth_state(store, key)
        if (
            pending is None
            or pending.get("v") != 1
            or pending.get("purpose") != purpose
            or pending.get("user_id") != user_id
            or int(pending.get("expires_at") or 0) <= int(time.time())
        ):
            return back(
                "error",
                "GitLab OAuth state was invalid, expired or already used; start Connect again.",
            )
        if purpose == "identity" and pending.get("project_id"):
            factory = getattr(request.app.state, "factory", None)
            project = factory.project(str(pending["project_id"])) if factory is not None else None
            if project is not None:
                redirect_path = (
                    f"/projects/{quote(project.name, safe='')}"
                    f"?projectId={quote(project.id, safe='')}&tab=channels"
                )
        if purpose == "subgroup" and not _is_admin(request, user_id):
            return back("error", "Only an Omnigent admin can connect a GitLab subgroup.")
        if error or not code:
            return back(
                "error",
                "GitLab authorization was denied. Connect again, or paste a token instead.",
            )
        try:
            base_url = _factory_base_url(pending.get("instance_url"))
        except OmnigentError as failure:
            return back("error", str(failure))
        if pending.get("redirect_uri") != _fixed_oauth_redirect_uri(base_url):
            return back(
                "error",
                "Factory base URL changed during GitLab consent; start Connect again "
                "so the registered redirect URI matches.",
            )
        if pending.get("oauth_client_id"):
            app = {
                "source": "group",
                "client_id": pending["oauth_client_id"],
                "client_secret": pending["oauth_client_secret"],
            }
        else:
            app = _env_oauth_app(pending["instance_url"])
        if app is None:
            return back(
                "error", "The GitLab OAuth app is no longer configured; paste a token instead."
            )
        exchanged = await asyncio.to_thread(
            gitlab_api.exchange_oauth_code,
            pending["instance_url"],
            client_id=app["client_id"],
            client_secret=app["client_secret"],
            code=code,
            redirect_uri=pending["redirect_uri"],
            code_verifier=pending["code_verifier"],
            allow_private=bool(pending.get("allow_private_instance")),
        )
        user_token = (
            exchanged.data.get("access_token") if isinstance(exchanged.data, dict) else None
        )
        if not exchanged.ok or not isinstance(user_token, str) or not user_token:
            return back(
                "error",
                "GitLab refused the OAuth code exchange; check the app "
                "credentials and redirect URI, or paste a token.",
            )
        allow_private = bool(pending.get("allow_private_instance"))
        try:
            if purpose == "identity":
                subgroup = _subgroup(store, str(pending["subgroup_id"]))
                who = await asyncio.to_thread(
                    gitlab_api.validate_token,
                    pending["instance_url"],
                    user_token,
                    allow_private=allow_private,
                    bearer=True,
                )
                username = who.data.get("username") if isinstance(who.data, dict) else None
                if not who.ok or not username or username == subgroup.get("bot_username"):
                    return back(
                        "error",
                        "GitLab could not verify your identity; connect again "
                        "or paste a maintainer token.",
                    )
                expires_in = (
                    exchanged.data.get("expires_in") if isinstance(exchanged.data, dict) else None
                )
                ttl = int(expires_in) if type(expires_in) is int and expires_in > 0 else 7200
                # Short-lived proof only: no refresh token is stored.
                await asyncio.to_thread(
                    store.put_doc,
                    WORKSPACE_SCOPE,
                    SUBGROUP_PROOF_KIND,
                    _proof_key(user_id, str(pending["subgroup_id"])),
                    gitlab_secrets.protect(
                        store,
                        {
                            "v": 1,
                            "subgroup_id": pending["subgroup_id"],
                            "instance_url": pending["instance_url"],
                            "username": username,
                            "access_token": user_token,
                            "scope": "read_api read_user",
                            "expires_at": int(time.time()) + min(ttl, 7200),
                        },
                        scope="proof",
                        doc_id=_proof_key(user_id, str(pending["subgroup_id"])),
                        user_id=user_id,
                    ),
                )
                return back(
                    "ok",
                    f"GitLab connected as {username}. Reopen Add repo; "
                    "your repos load automatically.",
                )
            # Admin subgroup connect: Owner consent mints bot + webhook.
            requested_path = str(pending.get("group_path") or "").strip().strip("/")
            group = await asyncio.to_thread(
                gitlab_api.get_group,
                pending["instance_url"],
                requested_path,
                user_token,
                bearer=True,
                allow_private=allow_private,
            )
            group_id = group.data.get("id") if isinstance(group.data, dict) else None
            group_path = (
                str(group.data.get("full_path") or "").strip().strip("/")
                if isinstance(group.data, dict)
                else ""
            )
            if (
                not group.ok
                or type(group_id) is not int
                or group_id <= 0
                or group_path.lower() != requested_path.lower()
            ):
                return back(
                    "error",
                    "GitLab refused that subgroup; check Owner access, "
                    "or paste a service-account token instead.",
                )
            subgroup_id = _subgroup_id(pending["instance_url"], group_id)
            existing = None
            with contextlib.suppress(OmnigentError):
                existing = _subgroup(store, subgroup_id)
            expiry = int(time.time()) + 364 * 86400
            expiry_date = (
                datetime.datetime.fromtimestamp(expiry, tz=datetime.UTC).date().isoformat()
            )
            # Reconnect reuses a still-valid bot instead of minting an
            # orphan group access token on every consent.
            bot_token = (existing or {}).get("service_token")
            if bot_token:
                who_existing = await asyncio.to_thread(
                    gitlab_api.validate_token,
                    pending["instance_url"],
                    str(bot_token),
                    allow_private=allow_private,
                )
                if not who_existing.ok:
                    bot_token = None
                else:
                    expiry = int((existing or {}).get("service_token_expires_at") or expiry)
            if not bot_token:
                created = await asyncio.to_thread(
                    gitlab_api.create_group_access_token,
                    pending["instance_url"],
                    group_id,
                    user_token,
                    expiry_date,
                    allow_private=allow_private,
                )
                bot_token = created.data.get("token") if isinstance(created.data, dict) else None
                if not created.ok or not bot_token:
                    return back(
                        "error",
                        "GitLab refused to create the subgroup bot token (group access "
                        "tokens may be disabled, or you lack Owner access). "
                        "Paste a service-account token instead.",
                    )
            who = await asyncio.to_thread(
                gitlab_api.validate_token,
                pending["instance_url"],
                str(bot_token),
                allow_private=allow_private,
            )
            bot_username = who.data.get("username") if isinstance(who.data, dict) else None
            if not who.ok or not bot_username:
                return back(
                    "error",
                    "GitLab created a bot token but it did not validate; "
                    "paste a service-account token instead.",
                )
            payload = {
                "v": 1,
                "instance_url": pending["instance_url"],
                "allow_private_instance": allow_private,
                "group_id": group_id,
                "group_path": group_path,
                "secret": (existing or {}).get("secret") or gitlab_forwarding.new_signing_secret(),
                "service_token": bot_token,
                "service_token_expires_at": expiry,
                "bot_username": bot_username,
                "min_access_level": pending.get("min_access_level")
                or _min_access_level(existing or {}),
                "state": channel_state.SubgroupState.CONNECTING.value,
                "connected_by": user_id,
                "connected_at": int(time.time()),
                "last_delivery_at": (existing or {}).get("last_delivery_at"),
                "generation": (existing or {}).get("generation", 0),
                "oauth_client_id": pending.get("oauth_client_id")
                or (existing or {}).get("oauth_client_id"),
                "oauth_client_secret": pending.get("oauth_client_secret")
                or (existing or {}).get("oauth_client_secret"),
            }
            try:
                result = await _finish_subgroup_connect(
                    store,
                    subgroup_id=subgroup_id,
                    payload=payload,
                    token=user_token,
                    bearer=True,
                    base_url=base_url,
                    existing=existing,
                )
            except OmnigentError as failure:
                # Webhook partial failure on a connected subgroup: back to
                # Admin Channels with the reason, never a bare 500.
                return back("error", str(failure))
        finally:
            user_token = None  # owner/identity token never logged; proof seals its own
        if result.get("state") == "connected":
            return back(
                "ok",
                f"Connected {result.get('group_path')}. Bot "
                f"{result.get('bot_username')} and signed group webhook "
                "created automatically.",
            )
        return back(
            "error",
            str(
                result.get("detail")
                or "Subgroup needs repair; paste a service-account token instead."
            ),
        )

    @router.get("/v1/gitlab/oauth/callback")
    async def gitlab_oauth_fixed_callback(
        request: Request,
        code: str | None = Query(None, max_length=512),
        state: str | None = Query(None, max_length=256),
        error: str | None = Query(None, max_length=100),
    ) -> RedirectResponse:
        """Fixed callback for admin subgroup and identity OAuth only."""
        user_id = require_user(request, gate.auth_provider)
        home = _configured_factory_base_url() or str(request.base_url).rstrip("/")
        if (state or "").split(".", 1)[0] not in ("subgroup", "identity"):
            query = urlencode(
                {
                    "tab": "channels",
                    "gitlab_oauth": "error",
                    "gitlab_oauth_message": "GitLab OAuth state was invalid; start Connect again.",
                }
            )
            return RedirectResponse(url=f"{home}/?{query}", status_code=302)
        factory = request.app.state.factory
        if factory is None or not factory.may_be_enabled() or not factory.beta_ready():
            query = urlencode(
                {
                    "tab": "channels",
                    "gitlab_oauth": "error",
                    "gitlab_oauth_message": "GitLab OAuth state was invalid; start Connect again.",
                }
            )
            return RedirectResponse(url=f"{home}/?{query}", status_code=302)
        return await _workspace_oauth_callback(
            request, user_id=user_id, code=code, state=state, error=error
        )

    @router.get("/v1/gitlab/subgroups")
    async def list_gitlab_subgroups_admin(request: Request) -> dict[str, Any]:
        _require_admin(request, gate.auth_provider)
        store = beta(request)
        items = await asyncio.to_thread(_subgroups, store)
        return {
            "object": "list",
            "data": [_subgroup_json(key, payload, admin=True) for key, payload in items],
            "env": _env_oauth_status(),
        }

    @router.post("/v1/gitlab/subgroups")
    async def connect_gitlab_subgroup(
        request: Request, body: GitLabSubgroupBody
    ) -> dict[str, Any]:
        actor = _require_admin(request, gate.auth_provider)
        instance_url = _cleaned(
            GitLabLinkBody(
                instance_url=body.instance_url,
                gitlab_project_id=1,
                allow_private_instance=body.allow_private_instance,
            )
        )
        return await _connect_subgroup_paste(
            beta(request), body, actor=actor, base_url=_factory_base_url(instance_url)
        )

    @router.post("/v1/gitlab/subgroups/oauth/start")
    async def start_subgroup_oauth(
        request: Request, body: GitLabSubgroupOAuthStartBody
    ) -> dict[str, Any]:
        """Admin Owner consent (scope api) auto-creates bot + group webhook."""
        actor = _require_admin(request, gate.auth_provider)
        instance_url = _cleaned(
            GitLabLinkBody(
                instance_url=body.instance_url,
                gitlab_project_id=1,
                allow_private_instance=body.allow_private_instance,
            )
        )
        app = _subgroup_oauth_app(
            {"instance_url": instance_url},
            client_id=(body.oauth_client_id or "").strip() or None,
            client_secret=body.oauth_client_secret,
        )
        if app is None:
            raise _invalid(
                "No GitLab OAuth app is configured. Paste a group-owned app "
                "client id/secret, ask the service owner to set the "
                "OMNIGENT_GITLAB_OAUTH_* environment, or paste a "
                "service-account token instead."
            )
        return await asyncio.to_thread(
            _start_workspace_oauth,
            beta(request),
            purpose="subgroup",
            user_id=actor,
            instance_url=instance_url,
            allow_private=body.allow_private_instance,
            app=app,
            scope="api",
            base_url=_factory_base_url(instance_url),
            extra={
                "group_path": body.group_path.strip().strip("/"),
                "min_access_level": body.min_access_level,
            },
        )

    @router.delete("/v1/gitlab/subgroups/{subgroup_id}")
    async def disconnect_gitlab_subgroup(request: Request, subgroup_id: str) -> dict[str, Any]:
        actor = _require_admin(request, gate.auth_provider)
        store = beta(request)
        payload = _subgroup(store, subgroup_id)
        webhook_removed = True
        if payload.get("webhook_id") and payload.get("service_token"):
            removed = await asyncio.to_thread(
                gitlab_api.delete_group_webhook,
                payload["instance_url"],
                payload["group_id"],
                int(payload["webhook_id"]),
                payload["service_token"],
                allow_private=bool(payload.get("allow_private_instance")),
            )
            webhook_removed = removed.ok or removed.status == 404
        # Disconnect purges every secret (bot token, signing secret,
        # group OAuth client secret); metadata stays for reconnect/audit.
        payload = gitlab_secrets.purge(
            store,
            payload,
            scope="subgroup",
            doc_id=subgroup_id,
            user_id=payload.get("connected_by"),
        )
        payload = {
            **payload,
            "state": channel_state.subgroup_transition(
                payload.get("state", "needs_repair"), channel_state.SubgroupState.DISCONNECTED
            ).value,
            "oauth_client_id": None,
            "disconnected_by": actor,
            "generation": int(payload.get("generation", 0)) + 1,
            "detail": (
                "Disconnected by admin; selected repo channels are disabled."
                if webhook_removed
                else "Disconnected here, but GitLab would not remove the group "
                "webhook; remove it in GitLab group Settings → Webhooks."
            ),
        }
        await asyncio.to_thread(_save_subgroup, store, subgroup_id, payload)
        return {**_subgroup_json(subgroup_id, payload, admin=True), "secrets_purged": True}

    @router.patch("/v1/gitlab/subgroups/{subgroup_id}")
    async def update_gitlab_subgroup(
        request: Request, subgroup_id: str, body: GitLabSubgroupUpdateBody
    ) -> dict[str, Any]:
        """Admin-only edit; connection fields revalidate group, token and webhook."""
        actor = _require_admin(request, gate.auth_provider)
        store = beta(request)
        existing = _subgroup(store, subgroup_id)
        connection_fields = {
            "instance_url",
            "group_path",
            "token",
            "webhook_secret",
            "expires_at",
            "clear_expires_at",
            "allow_private_instance",
        }
        if not (body.model_fields_set & connection_fields):
            if body.min_access_level is None:
                raise _invalid("Nothing to update")
            payload = {
                **existing,
                "min_access_level": body.min_access_level,
                "connected_by": actor,
            }
            await asyncio.to_thread(_save_subgroup, store, subgroup_id, payload)
            return _subgroup_json(subgroup_id, payload, admin=True)
        token = body.token or existing.get("service_token")
        if not token:
            raise _invalid("Paste a service-account token to reconnect this subgroup")
        expires_at = (
            None
            if body.clear_expires_at
            else (
                body.expires_at
                if "expires_at" in body.model_fields_set
                else existing.get("service_token_expires_at")
            )
        )
        # Keep the subgroup id stable so selected repo channels and the
        # receiver URL survive an instance/group edit.
        return await _connect_subgroup_paste(
            store,
            GitLabSubgroupBody(
                instance_url=body.instance_url or existing["instance_url"],
                group_path=body.group_path or existing["group_path"],
                token=token,
                webhook_secret=body.webhook_secret,
                expires_at=expires_at,
                allow_private_instance=(
                    body.allow_private_instance
                    if body.allow_private_instance is not None
                    else bool(existing.get("allow_private_instance"))
                ),
                min_access_level=body.min_access_level,
            ),
            actor=actor,
            base_url=_factory_base_url(body.instance_url or existing["instance_url"]),
            subgroup_id_override=subgroup_id,
            existing_override=existing,
        )

    @router.get(base + "/subgroups")
    async def list_gitlab_subgroups_for_project(
        request: Request, caller: BetaCaller = reader
    ) -> dict[str, Any]:
        store = beta(request)
        items = await asyncio.to_thread(_subgroups, store)
        return {
            "object": "list",
            "data": [
                {
                    **_subgroup_json(key, payload),
                    "identity_linked": _subgroup_proof(beta(request), caller.user_id, key)
                    is not None,
                    "identity_username": (
                        _subgroup_proof(beta(request), caller.user_id, key) or {}
                    ).get("username"),
                }
                for key, payload in items
            ],
            "is_admin": _is_admin(request, caller.user_id),
            "env": _env_oauth_status(),
            "admin_breadcrumb": (
                "Ask an Omnigent admin to connect the GitLab subgroup in "
                "Settings → Admin → Channels. Then pick repos "
                "at the admin-set access level here. Single-repo fallback "
                "setup still works without it."
            ),
        }

    @router.post(base + "/subgroups/{subgroup_id}/identity/oauth/start")
    async def start_identity_oauth(
        request: Request, subgroup_id: str, caller: BetaCaller = owner
    ) -> dict[str, Any]:
        """Link GitLab identity (read_api+read_user proof, user+subgroup)."""
        store = beta(request)
        subgroup = _subgroup(store, subgroup_id)
        if _subgroup_json(subgroup_id, subgroup)["state"] != "connected":
            raise _invalid("That subgroup needs repair; ask an admin to reconnect it")
        app = _subgroup_oauth_app(subgroup)
        if app is None:
            raise _invalid(
                "No GitLab OAuth app is configured for this subgroup. "
                "Paste a maintainer token instead."
            )
        return await asyncio.to_thread(
            _start_workspace_oauth,
            store,
            purpose="identity",
            user_id=caller.user_id,
            instance_url=subgroup["instance_url"],
            allow_private=bool(subgroup.get("allow_private_instance")),
            app=app,
            scope="read_api read_user",
            base_url=_factory_base_url(subgroup["instance_url"]),
            extra={"subgroup_id": subgroup_id, "project_id": caller.project.id},
        )

    @router.post(base + "/subgroups/{subgroup_id}/repos/list")
    async def list_eligible_repos(
        request: Request,
        subgroup_id: str,
        body: GitLabMaintainerReposBody,
        caller: BetaCaller = owner,
    ) -> dict[str, Any]:
        store = beta(request)
        subgroup = _subgroup(store, subgroup_id)
        if _subgroup_json(subgroup_id, subgroup)["state"] != "connected":
            raise _invalid("That subgroup needs repair; ask an admin to reconnect it")
        repos = await _eligible_for_caller(
            beta(request),
            subgroup_id=subgroup_id,
            subgroup=subgroup,
            user_id=caller.user_id,
            maintainer_token=body.maintainer_token,
        )
        selected = {
            item["gitlab_project_id"]
            for item in list_links(
                store, caller.project.id, limit=LINK_LOOKUP_LIMIT, owner=True
            ).items
            if item.get("subgroup_id") == subgroup_id and item.get("state") != "disabled"
        }
        return {
            "object": "list",
            "data": [
                {**repo, "selected": repo["gitlab_project_id"] in selected} for repo in repos
            ],
            "empty_detail": (
                None
                if repos
                else "No repos in this subgroup where you are "
                f"{_access_label(_min_access_level(subgroup))} or above. "
                "Ask an eligible repo member to select it, or use per-repo setup."
            ),
        }

    @router.post(base + "/subgroups/{subgroup_id}/repos")
    async def select_subgroup_repos(
        request: Request,
        subgroup_id: str,
        body: GitLabSelectReposBody,
        caller: BetaCaller = owner,
    ) -> dict[str, Any]:
        store = beta(request)
        subgroup = _subgroup(store, subgroup_id)
        if _subgroup_json(subgroup_id, subgroup)["state"] != "connected":
            raise _invalid("That subgroup needs repair; ask an admin to reconnect it")
        base_url = _factory_base_url(subgroup["instance_url"])
        repos = await _eligible_for_caller(
            beta(request),
            subgroup_id=subgroup_id,
            subgroup=subgroup,
            user_id=caller.user_id,
            maintainer_token=body.maintainer_token,
        )
        body.gitlab_project_ids = list(dict.fromkeys(body.gitlab_project_ids))
        by_id = {repo["gitlab_project_id"]: repo for repo in repos}
        missing = [project_id for project_id in body.gitlab_project_ids if project_id not in by_id]
        if missing:
            raise _invalid(
                f"You are not {_access_label(_min_access_level(subgroup))} or above "
                "on every selected repo; refresh the list and retry"
            )
        for gitlab_project_id in body.gitlab_project_ids:
            key = claim_key(subgroup["instance_url"], gitlab_project_id)
            claim = store.get_doc(WORKSPACE_SCOPE, CLAIM_KIND, key)
            holder = claim.payload if claim is not None else {}
            if holder.get("project_id") not in (None, caller.project.id):
                raise OmnigentError(
                    "That repo is already claimed by another Factory project",
                    code=ErrorCode.CONFLICT,
                )
            existing = _link_for(store, caller.project.id, key)
            if existing is not None and existing.get("ingress") == "subgroup":
                if (
                    existing.get("subgroup_id") != subgroup_id
                    and existing.get("state") != "disabled"
                ):
                    raise OmnigentError(
                        "That repo already uses another subgroup ingress; unlink it first",
                        code=ErrorCode.CONFLICT,
                    )
            elif (
                existing is not None
                and existing.get("state") != "disabled"
                and not _binding(store, caller.project.id, existing["id"]).get("service_token")
            ):
                raise OmnigentError(
                    "That repo has a per-repo channel without a bot token, so its "
                    "webhook cannot be disabled safely. Unlink it first, then select it.",
                    code=ErrorCode.CONFLICT,
                )
        created = []
        for gitlab_project_id in body.gitlab_project_ids:
            repo = by_id[gitlab_project_id]
            key = claim_key(subgroup["instance_url"], gitlab_project_id)
            existing = _link_for(store, caller.project.id, key)
            if (
                existing is not None
                and existing.get("ingress") == "subgroup"
                and existing.get("subgroup_id") == subgroup_id
            ):
                binding = _binding(store, caller.project.id, existing["id"])
                if (
                    binding.get("state") == "disabled"
                    or binding.get("repo_state") == channel_state.RepoState.DISABLED.value
                    or binding.get("subgroup_generation", 0) != subgroup.get("generation", 0)
                ):
                    # Reclaim: unlink released the claim, recheck kept it;
                    # put_with_claim handles both and conflicts if taken.
                    payload = await asyncio.to_thread(
                        _reclaim_update,
                        store,
                        caller.project.id,
                        existing["id"],
                        {
                            "repo_state": channel_state.RepoState.SELECTED_OBSERVE.value,
                            "subgroup_generation": subgroup.get("generation", 0),
                            "state": "starting",
                            "secret": None,
                            "service_token": None,
                            "service_token_expires_at": None,
                            "token_state": "ok",
                            "maintainer_verified_by": caller.user_id,
                            "selected_access_level": repo["access_level"],
                            "unlinked_at": None,
                            "webhook_removed": None,
                            "webhook_removal_reason": None,
                        },
                        actor=caller.user_id,
                    )
                    created.append(_link_json(existing["id"], payload, owner=True))
                else:
                    created.append(existing)
                continue
            if existing is not None:
                # One repo, one ingress: disable A webhook before C materializes.
                binding = _binding(store, caller.project.id, existing["id"])
                if binding.get("state") == "disabled":
                    # Already unlinked: webhook removal was attempted then
                    # and deliveries are ignored, so switch and reclaim.
                    payload = await asyncio.to_thread(
                        _reclaim_update,
                        store,
                        caller.project.id,
                        existing["id"],
                        {
                            "ingress": "subgroup",
                            "subgroup_id": subgroup_id,
                            "subgroup_path": subgroup.get("group_path"),
                            "subgroup_generation": subgroup.get("generation", 0),
                            "repo_state": channel_state.RepoState.SELECTED_OBSERVE.value,
                            "bot_scope": "subgroup",
                            "secret": None,
                            "service_token": None,
                            "service_token_expires_at": None,
                            "bot_username": subgroup.get("bot_username"),
                            "token_state": "ok",
                            "state": "starting",
                            "maintainer_verified_by": caller.user_id,
                            "selected_access_level": repo["access_level"],
                            "unlinked_at": None,
                            "webhook_removed": None,
                            "webhook_removal_reason": None,
                        },
                        actor=caller.user_id,
                    )
                    created.append(_link_json(existing["id"], payload, owner=True))
                    continue
                if not binding.get("service_token"):
                    raise OmnigentError(
                        "That repo has a per-repo channel without a bot token, so its "
                        "webhook cannot be disabled safely. Unlink it first, then select it.",
                        code=ErrorCode.CONFLICT,
                    )
                url = _receiver_url(base_url, caller.project.id, existing["id"])
                listed = await asyncio.to_thread(gitlab_api.list_webhooks, binding)
                if not listed.ok or not isinstance(listed.data, list):
                    raise OmnigentError(
                        "GitLab could not list the per-repo webhook to disable it; retry",
                        code=ErrorCode.CONFLICT,
                    )
                for hook in listed.data:
                    if isinstance(hook, dict) and hook.get("url") == url and hook.get("id"):
                        deleted = await asyncio.to_thread(
                            gitlab_api.delete_project_webhook, binding, int(hook["id"])
                        )
                        if not deleted.ok and deleted.status != 404:
                            raise OmnigentError(
                                "GitLab refused to disable the per-repo webhook; "
                                "one repo must have one ingress, so nothing was switched",
                                code=ErrorCode.CONFLICT,
                            )
                payload = await asyncio.to_thread(
                    _update,
                    store,
                    caller.project.id,
                    existing["id"],
                    {
                        "ingress": "subgroup",
                        "subgroup_id": subgroup_id,
                        "subgroup_path": subgroup.get("group_path"),
                        "subgroup_generation": subgroup.get("generation", 0),
                        "repo_state": channel_state.RepoState.SELECTED_OBSERVE.value,
                        "bot_scope": "subgroup",
                        "secret": None,
                        "service_token": None,
                        "service_token_expires_at": None,
                        "bot_username": subgroup.get("bot_username"),
                        "token_state": "ok",
                        "state": "starting",
                        "maintainer_verified_by": caller.user_id,
                        "selected_access_level": repo["access_level"],
                    },
                    actor=caller.user_id,
                )
                created.append(_link_json(existing["id"], payload, owner=True))
                continue
            link_body = GitLabLinkBody(
                instance_url=subgroup["instance_url"],
                gitlab_project_id=gitlab_project_id,
                project_path=repo["project_path"],
                bot_username=subgroup.get("bot_username"),
                allow_private_instance=bool(subgroup.get("allow_private_instance")),
            )
            result = await asyncio.to_thread(
                _claim_link,
                store,
                caller.project.id,
                link_body,
                subgroup["instance_url"],
                actor=caller.user_id,
                factory=request.app.state.factory,
            )
            payload = await asyncio.to_thread(
                _update,
                store,
                caller.project.id,
                result["id"],
                {
                    "ingress": "subgroup",
                    "subgroup_id": subgroup_id,
                    "subgroup_path": subgroup.get("group_path"),
                    "subgroup_generation": subgroup.get("generation", 0),
                    "repo_state": channel_state.RepoState.SELECTED_OBSERVE.value,
                    "bot_scope": "subgroup",
                    "secret": None,
                    "service_token": None,
                    "service_token_expires_at": None,
                    "bot_username": subgroup.get("bot_username"),
                    "token_state": "ok",
                    "maintainer_verified_by": caller.user_id,
                    "selected_access_level": repo["access_level"],
                },
                actor=caller.user_id,
            )
            created.append(_link_json(result["id"], payload, owner=True))
        return {"object": "list", "data": created}

    @router.post(base + "/subgroups/{subgroup_id}/repos/recheck")
    async def recheck_eligible_repos(
        request: Request,
        subgroup_id: str,
        body: GitLabMaintainerReposBody,
        caller: BetaCaller = owner,
    ) -> dict[str, Any]:
        """Disable selected channels whose required access was revoked."""
        store = beta(request)
        subgroup = _subgroup(store, subgroup_id)
        if _subgroup_json(subgroup_id, subgroup)["state"] != "connected":
            raise _invalid("That subgroup needs repair; ask an admin to reconnect it")
        repos = await _eligible_for_caller(
            beta(request),
            subgroup_id=subgroup_id,
            subgroup=subgroup,
            user_id=caller.user_id,
            maintainer_token=body.maintainer_token,
        )
        allowed = {repo["gitlab_project_id"] for repo in repos}
        disabled = []
        for item in list_links(
            store, caller.project.id, limit=LINK_LOOKUP_LIMIT, owner=True
        ).items:
            if item.get("subgroup_id") != subgroup_id:
                continue
            binding = _binding(store, caller.project.id, item["id"])
            if binding.get("maintainer_verified_by") not in (None, caller.user_id):
                continue
            if item["gitlab_project_id"] in allowed:
                continue
            payload = await asyncio.to_thread(
                _update,
                store,
                caller.project.id,
                item["id"],
                {
                    "repo_state": channel_state.RepoState.DISABLED.value,
                    "state": "needs_repair",
                    "token_state": "needs_repair",
                },
            )
            disabled.append(_link_json(item["id"], payload, owner=True))
        return {"object": "list", "data": disabled}

    @router.post("/v1/gitlab/subgroups/{subgroup_id}/webhooks")
    async def gitlab_subgroup_webhook(request: Request, subgroup_id: str) -> dict[str, Any]:
        factory = request.app.state.factory
        if factory is None or not factory.may_be_enabled() or not factory.beta_ready():
            raise OmnigentError("Project not found", code=ErrorCode.NOT_FOUND)
        body = await _read_webhook_body(request)

        def process() -> dict[str, Any]:
            store = factory.beta
            try:
                subgroup = _subgroup(store, subgroup_id)
            except OmnigentError:
                raise OmnigentError("Project not found", code=ErrorCode.NOT_FOUND) from None
            if not verify_delivery(subgroup.get("secret") or "", request.headers, body):
                raise OmnigentError("The delivery could not be verified", code=ErrorCode.FORBIDDEN)
            try:
                payload = json.loads(body or b"{}")
            except ValueError:
                raise _invalid("The delivery is not JSON") from None
            if not isinstance(payload, dict):
                raise _invalid("The delivery is not a GitLab event")
            project_field = payload.get("project")
            gitlab_project = project_field.get("id") if isinstance(project_field, dict) else None
            if type(gitlab_project) is not int:
                raise OmnigentError("The delivery has no GitLab project", code=ErrorCode.FORBIDDEN)
            if _subgroup_json(subgroup_id, subgroup)["state"] != "connected":
                return {"status": "ignored_subgroup_needs_repair"}
            claim = store.get_doc(
                WORKSPACE_SCOPE, CLAIM_KIND, claim_key(subgroup["instance_url"], gitlab_project)
            )
            holder = claim.payload if claim is not None else {}
            project_id, binding_id = holder.get("project_id"), holder.get("holder_key")
            if not isinstance(project_id, str) or not isinstance(binding_id, str):
                return {"status": "ignored_unselected"}
            project = factory.project(project_id)
            if project is None or not factory.project_active(project):
                return {"status": "ignored_unselected"}
            try:
                binding = _binding(store, project_id, binding_id)
            except OmnigentError:
                return {"status": "ignored_unselected"}
            if binding.get("ingress") != "subgroup" or binding.get("subgroup_id") != subgroup_id:
                return {"status": "ignored_ingress_conflict"}
            if (
                binding.get("state") == "disabled"
                or binding.get("repo_state") == channel_state.RepoState.DISABLED.value
            ):
                return {"status": "ignored_disabled"}
            if binding.get("subgroup_generation", 0) != subgroup.get("generation", 0):
                return {"status": "ignored_disabled"}
            if int(binding.get("selected_access_level") or 0) < _min_access_level(subgroup):
                return {"status": "ignored_access_floor"}
            delivery_id = (
                request.headers.get("x-gitlab-event-uuid")
                or request.headers.get("webhook-id")
                or hashlib.sha256(body).hexdigest()
            )
            result = handle_delivery(factory, project, binding_id, payload, delivery_id)
            wake_project(project_id)
            _update(
                store,
                project_id,
                binding_id,
                {
                    "state": (
                        "needs_repair" if binding.get("state") == "needs_repair" else "active"
                    ),
                    "last_delivery_at": int(time.time()),
                },
            )
            _save_subgroup(store, subgroup_id, {**subgroup, "last_delivery_at": int(time.time())})
            return result

        result = await asyncio.to_thread(process)
        ensure_worker(request.app, factory)
        return result

    @router.get(base + "/audit")
    async def get_gitlab_link_audit(
        request: Request,
        caller: BetaCaller = owner,
        days: int = Query(30, ge=1, le=DAY_RANGE_MAX),
        after: str | None = Query(None, max_length=64),
        limit: int = Query(50, ge=1, le=PAGE_MAX),
    ) -> dict[str, Any]:
        """The project's GitLab link changes and deliveries, oldest first."""
        today = day_of(time.time())
        page = await asyncio.to_thread(
            beta(request).read_events,
            caller.project.id,
            AUDIT_STREAM,
            first_day=today - days + 1,
            last_day=today,
            after=after,
            limit=limit,
        )
        events = [
            {
                "id": event.id,
                "created_at": event.created_at,
                **{
                    key: event.payload.get(key)
                    for key in (
                        "action",
                        "actor",
                        "binding_id",
                        "kind",
                        "code",
                        "reason",
                        "ticket_id",
                        "created",
                        "webhook_removed",
                        "claim_released",
                        "secrets_purged",
                    )
                    if key in event.payload
                },
            }
            for event in page.items
            if event.payload["v"] == 1
        ]
        return {"object": "list", "data": events, "next_cursor": page.next_cursor}

    @router.post(base + "/webhooks/{binding_id}")
    async def gitlab_webhook(request: Request, project_id: str, binding_id: str) -> dict[str, Any]:
        """Receive one GitLab delivery for a link; authenticated by its secret.

        No caller session: GitLab proves itself with the link secret. While
        Factory is off, or for an unknown link, this answers 404 as if the
        route weren't there. Verified deliveries are durably queued and
        acked fast; gating, Lead wake and tickets happen in the worker.
        """
        factory = request.app.state.factory
        if factory is None or not factory.may_be_enabled() or not factory.beta_ready():
            raise OmnigentError("Project not found", code=ErrorCode.NOT_FOUND)
        body = await _read_webhook_body(request)

        def process() -> dict[str, Any]:
            project = factory.project(project_id)
            if project is None or not factory.project_active(project):
                raise OmnigentError("Project not found", code=ErrorCode.NOT_FOUND)
            store = factory.beta
            try:
                binding = _binding(store, project.id, binding_id)
            except OmnigentError:
                raise OmnigentError("Project not found", code=ErrorCode.NOT_FOUND) from None
            if binding.get("ingress") == "subgroup":
                return {"status": "ignored_ingress_conflict"}
            if binding.get("state") == "disabled":
                # Unlinked: secrets are purged, so a webhook GitLab would
                # not remove cannot verify; ignore it and never flip the
                # binding back to active.
                return {"status": "ignored_disabled"}
            if not verify_delivery(binding.get("secret") or "", request.headers, body):
                record(
                    store,
                    project.id,
                    "delivery_rejected",
                    binding_id=binding_id,
                    reason="bad secret",
                )
                raise OmnigentError("The delivery could not be verified", code=ErrorCode.FORBIDDEN)
            try:
                payload = json.loads(body or b"{}")
            except ValueError:
                raise _invalid("The delivery is not JSON") from None
            if not isinstance(payload, dict):
                raise _invalid("The delivery is not a GitLab event")
            project_field = payload.get("project")
            gitlab_project = project_field.get("id") if isinstance(project_field, dict) else None
            if type(gitlab_project) is not int or gitlab_project != binding["gitlab_project_id"]:
                raise OmnigentError(
                    "The delivery is for another GitLab project",
                    code=ErrorCode.FORBIDDEN,
                )
            delivery_id = (
                request.headers.get("x-gitlab-event-uuid")
                or request.headers.get("webhook-id")
                or hashlib.sha256(body).hexdigest()
            )
            result = handle_delivery(factory, project, binding_id, payload, delivery_id)
            wake_project(project.id)
            current = _binding(store, project.id, binding_id)
            _update(
                store,
                project.id,
                binding_id,
                {
                    # A token rejected during this delivery stays needs-repair.
                    "state": (
                        "needs_repair"
                        if current.get("token_state") == "needs_repair"
                        else "active"
                    ),
                    "last_delivery_at": int(time.time()),
                },
            )
            return result

        result = await asyncio.to_thread(process)
        ensure_worker(request.app, factory)
        return result
