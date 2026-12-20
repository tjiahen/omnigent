"""Linking a Factory project to GitLab projects, observe-only intake.

Each link is a ``gitlab_binding`` document under the project, keyed by its
own id, that names one GitLab project on one instance. Each GitLab project
is claimed once per workspace by a ``gitlab_project`` document written and
deleted in the same transaction as its link, mirroring Slack channel links.
Project readers see sanitized link metadata. Only the owner can change
links or see the webhook secret, because linked projects reach agents
using the owner's authority. Inbound is a webhook verified by its first
delivery, which flips the link to active; verified deliveries queue into
the channel observe stream and nothing acts on them in this slice. The
instance URL is SSRF-checked at link time even though this slice makes no
outbound call, so later slices inherit a validated target. All routes sit
behind the existing Factory beta gate, answering 404 while Factory is off.
"""

# No ``from __future__ import annotations``: FastAPI reads the dependency annotations.
import asyncio
import contextlib
import hashlib
import ipaddress
import json
import logging
import socket
import time
import uuid
from collections.abc import Callable
from typing import Any
from urllib.parse import urlparse

from fastapi import APIRouter, Depends, Query, Request
from pydantic import BaseModel, ConfigDict, Field

from omnigent.errors import ErrorCode, OmnigentError
from omnigent.factory.beta import channels
from omnigent.factory.beta.gitlab_forwarding import (
    claim_key,
    drain_project,
    handle_delivery,
    new_signing_secret,
    verify_delivery,
)
from omnigent.factory.beta.routes import BetaCaller, BetaGate
from omnigent.factory.beta.store import (
    PAGE_MAX,
    BetaClaimTakenError,
    Page,
    SqlAlchemyBetaFactoryStore,
)
from omnigent.factory.mentions import person_display_name
from omnigent.factory.runtime import FactoryRuntime
from omnigent.factory.ticket_store import parse_id
from omnigent.server.auth import LEVEL_READ

_logger = logging.getLogger(__name__)

# Tests turn this off and drain explicitly; no worker races, no sleeps.
WORKER_AUTOSTART: bool = True
WORKER_TICK_SECONDS = 2.0
WORKER_MAX_PROJECTS = 4

BINDING_KIND, CLAIM_KIND = "gitlab_binding", "gitlab_project"
LINK_LOOKUP_LIMIT = 100
WEBHOOK_BODY_MAX = 1_000_000


class GitLabLinkBody(BaseModel):
    """The GitLab project to link the Factory project to."""

    model_config = ConfigDict(extra="forbid")

    instance_url: str = Field(max_length=300, description="e.g. https://gitlab.example.com")
    gitlab_project_id: int = Field(gt=0, description="The GitLab project's numeric id.")
    project_path: str | None = Field(default=None, max_length=300)
    allow_private_instance: bool = False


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


_INTERNAL_NETWORKS = tuple(
    ipaddress.ip_network(cidr)
    for cidr in (
        "0.0.0.0/8",
        "10.0.0.0/8",
        "100.64.0.0/10",
        "127.0.0.0/8",
        "169.254.0.0/16",
        "172.16.0.0/12",
        "192.168.0.0/16",
        "224.0.0.0/4",
        "240.0.0.0/4",
        "::1/128",
        "fc00::/7",
        "fe80::/10",
        "ff00::/8",
    )
)


_METADATA_HOSTS = frozenset({"metadata.google.internal", "metadata.goog", "metadata"})
_METADATA_NETWORKS = (
    ipaddress.ip_network("169.254.169.254/32"),
    ipaddress.ip_network("fd00:ec2::254/128"),
)


def _unwrap_ip(
    address: ipaddress.IPv4Address | ipaddress.IPv6Address,
) -> ipaddress.IPv4Address | ipaddress.IPv6Address:
    mapped = getattr(address, "ipv4_mapped", None)
    return mapped if mapped is not None else address


def _is_metadata_ip(address: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    unwrapped = _unwrap_ip(address)
    return any(
        unwrapped in network
        for network in _METADATA_NETWORKS
        if network.version == unwrapped.version
    )


def _is_internal_ip(address: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    unwrapped = _unwrap_ip(address)
    return any(
        unwrapped in network
        for network in _INTERNAL_NETWORKS
        if network.version == unwrapped.version
    )


def _numeric_ipv4(host: str) -> ipaddress.IPv4Address | None:
    """Parse inet_aton-style numeric hosts (2130706433, 0x7f000001, 0177.0.0.1)."""
    parts = host.split(".")
    if len(parts) > 4:
        return None
    values: list[int] = []
    for part in parts:
        if not part:
            return None
        try:
            if part.lower().startswith("0x"):
                value = int(part, 16)
            elif len(part) > 1 and part.startswith("0") and part.isdigit():
                value = int(part, 8)
            elif part.isdigit():
                value = int(part, 10)
            else:
                return None
        except ValueError:
            return None
        values.append(value)
    if len(values) == 1:
        number = values[0]
        if number > 0xFFFFFFFF:
            return None
        return ipaddress.IPv4Address(number)
    if any(value > 255 for value in values[:-1]):
        return None
    last_max = 256 ** (5 - len(values)) - 1
    if values[-1] > last_max:
        return None
    number = values[-1]
    for index, value in enumerate(values[:-1]):
        number += value << (8 * (3 - index))
    return ipaddress.IPv4Address(number)


def resolve_host(host: str) -> list[str]:
    """Resolve *host* to IP strings. Separated so offline tests can stub DNS."""
    answers = socket.getaddrinfo(host, 443, proto=socket.IPPROTO_TCP)
    return [str(answer[4][0]) for answer in answers if answer[4]]


def _classify_host(host: str) -> tuple[bool, bool]:
    """Return ``(is_metadata, is_private)``; fail closed if DNS cannot resolve."""
    bare = host.rstrip(".").lower()
    if bare in _METADATA_HOSTS:
        return True, True
    if bare == "localhost" or bare.endswith(".localhost"):
        return False, True
    numeric = _numeric_ipv4(bare)
    if numeric is not None:
        return _is_metadata_ip(numeric), _is_internal_ip(numeric)
    try:
        ip = ipaddress.ip_address(bare)
    except ValueError:
        pass
    else:
        return _is_metadata_ip(ip), _is_internal_ip(ip)
    try:
        resolved = resolve_host(bare)
    except (OSError, UnicodeError):
        raise _invalid("The GitLab instance host could not be resolved") from None
    if not resolved:
        raise _invalid("The GitLab instance host could not be resolved")
    private = False
    for ip_str in resolved:
        with contextlib.suppress(ValueError):
            ip = ipaddress.ip_address(ip_str)
            if _is_metadata_ip(ip):
                return True, True
            if _is_internal_ip(ip):
                private = True
    return False, private


def _cleaned(body: GitLabLinkBody) -> str:
    """The canonical instance URL as stored, refusing unsafe targets.

    Host is lowercased, trailing dot stripped, IDNA-encoded, numeric IP
    encodings canonicalised, cloud metadata endpoints refused
    unconditionally, and private targets refused unless the owner
    explicitly allows a private instance.

    :raises OmnigentError: ``INVALID_INPUT`` for a non-HTTPS, metadata,
        unresolvable, or private target the owner did not explicitly allow.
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
    numeric = _numeric_ipv4(host)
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
    is_metadata, is_private = _classify_host(host)
    if is_metadata:
        raise _invalid("Cloud metadata addresses cannot be linked as GitLab instances")
    private = host.endswith(".local") or is_private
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
    }
    if owner:
        result.update(
            linked_by=payload.get("linked_by"),
            webhook_path=f"/v1/projects/{{project_id}}/gitlab/webhooks/{binding_id}",
            triggers=["issue", "merge_request", "pipeline", "note"],
        )
    return result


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
            _link_json(doc.key, doc.payload, owner=owner)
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
    """Link and claim the GitLab project; an existing link to it is returned."""
    key = claim_key(instance_url, body.gitlab_project_id)
    existing = _link_for(store, project_id, key)
    if existing is not None:
        return existing
    binding_id = uuid.uuid4().hex
    secret = new_signing_secret()
    payload = {
        "v": 1,
        "claim_key": key,
        "instance_url": instance_url,
        "gitlab_project_id": body.gitlab_project_id,
        "project_path": (body.project_path or "").strip() or None,
        "allow_private_instance": bool(body.allow_private_instance),
        "secret": secret,
        "state": "starting",
        "linked_by": actor,
        "linked_at": int(time.time()),
        "last_delivery_at": None,
    }
    try:
        claimed = store.put_with_claim(
            project_id, BINDING_KIND, binding_id, payload, claim_kind=CLAIM_KIND
        )
    except BetaClaimTakenError as error:
        existing = _link_for(store, project_id, key)
        if existing is not None:
            return existing
        message, details = _claim_conflict_message(factory, error.holder_project_id, actor)
        raise OmnigentError(message, code=ErrorCode.CONFLICT, details=details) from None
    if claimed is None:
        raise OmnigentError("Project not found", code=ErrorCode.NOT_FOUND)
    result = _link_json(binding_id, payload, owner=True)
    # Shown once, to the owner, so it can be pasted into GitLab's webhook form.
    result["webhook_secret"] = secret
    return result


def _binding(
    store: SqlAlchemyBetaFactoryStore, project_id: str, binding_id: str
) -> dict[str, Any]:
    key = parse_id(binding_id)
    doc = store.get_doc(project_id, BINDING_KIND, key) if key else None
    if doc is None or doc.payload.get("v") != 1:
        raise OmnigentError("This project has no such GitLab link", code=ErrorCode.NOT_FOUND)
    return doc.payload


def _update(
    store: SqlAlchemyBetaFactoryStore,
    project_id: str,
    binding_id: str,
    metadata: dict[str, Any],
) -> dict[str, Any]:
    if not store.update_claim_metadata(
        project_id, BINDING_KIND, binding_id, metadata, claim_kind=CLAIM_KIND
    ):
        raise OmnigentError("The GitLab link changed; retry", code=ErrorCode.CONFLICT)
    return _binding(store, project_id, binding_id)


def ensure_worker(
    factory: FactoryRuntime, *, enabled: Callable[[], bool] | None = None
) -> asyncio.Task[None] | None:
    """Start the in-process intake worker once; it drains registered projects.

    Both *enabled* and the existing Factory beta gate are checked before
    any query: while Factory may not be enabled or beta storage is not
    ready, no boot scan runs and no loop starts; a later verified webhook
    (itself gated) starts it. Each tick re-checks the gate and exits the
    loop when it closes, so turning Factory off stops the work. Boot scan
    re-registers projects with durable channel work, so pending rows drain
    after a restart without waiting for the next webhook. Bounded
    concurrency across projects; per-project order is preserved in
    ``drain_project``.
    """
    if enabled is not None:
        factory._channel_worker_enabled = enabled  # type: ignore[attr-defined]
    gate = enabled if enabled is not None else getattr(factory, "_channel_worker_enabled", None)
    if not WORKER_AUTOSTART:
        return None
    existing = getattr(factory, "_channel_worker_task", None)
    if existing is not None and not existing.done():
        return existing
    if gate is not None and not gate():
        return None
    if not factory.may_be_enabled() or not factory.beta_ready():
        return None
    try:
        found = channels.boot_scan(factory.beta)
        if found:
            _logger.info("Channels boot scan registered %d project(s)", len(found))
    except Exception:
        _logger.warning("Channels boot scan failed", exc_info=True)
    loop = asyncio.get_running_loop()

    def is_open() -> bool:
        return (
            WORKER_AUTOSTART
            and (gate is None or gate())
            and factory.may_be_enabled()
            and factory.beta_ready()
        )

    async def run() -> None:
        semaphore = asyncio.Semaphore(WORKER_MAX_PROJECTS)

        async def drain_one(project_id: str) -> None:
            async with semaphore:

                def work() -> None:
                    project = factory.project(project_id)
                    if project is None or not factory.project_active(project):
                        _logger.info(
                            "Channels drain skipped inactive/deleted project %s", project_id
                        )
                        return
                    drain_project(
                        factory,
                        project,
                        lambda binding_id: _binding(factory.beta, project_id, binding_id),
                    )

                try:
                    await asyncio.to_thread(work)
                except Exception:
                    _logger.warning("Channels worker drain failed", exc_info=True)

        while is_open():
            await asyncio.gather(
                *(drain_one(project_id) for project_id in channels.registered_projects())
            )
            await asyncio.sleep(WORKER_TICK_SECONDS)

    task = loop.create_task(run())
    factory._channel_worker_task = task  # type: ignore[attr-defined]
    return task


async def stop_worker(factory: FactoryRuntime) -> None:
    """Cancel *factory*'s in-process intake worker on shutdown."""
    task = getattr(factory, "_channel_worker_task", None)
    factory._channel_worker_task = None  # type: ignore[attr-defined]
    if task is not None and not task.done():
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


def add_routes(router: APIRouter, gate: BetaGate) -> None:
    """GitLab link routes; writes under this path remain owner-only."""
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

        The response carries the webhook secret once: paste the webhook
        path and secret into GitLab (Settings, Webhooks) with the issue,
        merge request, pipeline and note triggers. A verified delivery
        activates the link. A GitLab project another Factory project
        holds is 409.
        """
        instance_url = _cleaned(body)
        return await asyncio.to_thread(
            _claim_link,
            beta(request),
            caller.project.id,
            body,
            instance_url,
            actor=caller.user_id,
            factory=request.app.state.factory,
        )

    @router.delete(base + "/links/{binding_id}")
    async def unlink_gitlab_project(
        request: Request, binding_id: str, caller: BetaCaller = owner
    ) -> dict[str, Any]:
        """Remove a link, freeing its GitLab project for another project."""
        key = parse_id(binding_id)
        if key is None:
            raise OmnigentError("This project has no such GitLab link", code=ErrorCode.NOT_FOUND)
        store = beta(request)
        removed = await asyncio.to_thread(
            store.delete_with_claim,
            caller.project.id,
            BINDING_KIND,
            key,
            claim_kind=CLAIM_KIND,
        )
        if removed is None:
            raise OmnigentError("This project has no such GitLab link", code=ErrorCode.NOT_FOUND)
        return {"object": "project.gitlab_link", "id": key, "deleted": True}

    @router.post(base + "/webhooks/{binding_id}")
    async def gitlab_webhook(request: Request, project_id: str, binding_id: str) -> dict[str, Any]:
        """Receive one GitLab delivery for a link; authenticated by its secret.

        No caller session: GitLab proves itself with the link secret.
        While Factory is off, or for an unknown link, this answers 404 as
        if the route weren't there (the beta gate, checked explicitly
        here because there is no caller to gate). Verified deliveries
        are durably queued and acked fast; the worker records them in
        the observe stream.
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
            if not verify_delivery(binding.get("secret") or "", request.headers, body):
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
            _update(
                store,
                project.id,
                binding_id,
                {"state": "active", "last_delivery_at": int(time.time())},
            )
            return result

        result = await asyncio.to_thread(process)
        ensure_worker(factory)
        return result
