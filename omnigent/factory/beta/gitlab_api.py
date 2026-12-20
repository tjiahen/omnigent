"""GitLab API calls for a linked project, using its service account token.

The token is a group access token or service-user token the owner configures;
it lives only in the link's sealed payload and is never serialised back.
Every call degrades gracefully: no token, a timeout or a provider error
returns ``None``/a failed outcome and inbound processing continues with the
webhook payload alone. A 401/403 marks the token as needing repair.
"""

from __future__ import annotations

import contextlib
import hashlib
import ipaddress
import logging
import socket
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Literal
from urllib.parse import quote, urlparse

import httpx

from omnigent.factory.beta.kinds import HASH, HOUR, REPLY_ID, key_format, literal, one_of
from omnigent.factory.beta.store import SqlAlchemyBetaFactoryStore
from omnigent.util.tls import client_ssl_context

_logger = logging.getLogger(__name__)

TIMEOUT = httpx.Timeout(connect=3.0, read=5.0, write=5.0, pool=3.0)
OUTBOUND_KIND = "gitlab_msg"
PROJECT_HOURLY_LIMIT = 20
TARGET_HOURLY_LIMIT = 10
POST_TIMEOUT_SECONDS = 60

#: Tests replace this with a factory returning an ``httpx.MockTransport``.
transport_factory: Any = None
#: Tests replace this to stub DNS. Production uses ``socket.getaddrinfo``.
resolve_host: Callable[[str], list[str]] | None = None


def _client() -> httpx.Client:
    if transport_factory is not None:
        return httpx.Client(transport=transport_factory(), timeout=TIMEOUT)
    return httpx.Client(timeout=TIMEOUT, follow_redirects=False, verify=client_ssl_context())


def _headers(token: str, *, bearer: bool = False) -> dict[str, str]:
    # OAuth user tokens authenticate as Bearer; personal/project tokens use
    # PRIVATE-TOKEN. GitLab refuses each in the other's header.
    if bearer:
        return {"Authorization": f"Bearer {token}", "Accept": "application/json"}
    return {"PRIVATE-TOKEN": token, "Accept": "application/json"}


@dataclass(frozen=True)
class ApiResult:
    """One GitLab API call's outcome; ``status`` 0 means it never answered."""

    status: int
    data: Any = None

    @property
    def ok(self) -> bool:
        return 200 <= self.status < 300

    @property
    def token_rejected(self) -> bool:
        return self.status in (401, 403)

    @property
    def unconfirmed(self) -> bool:
        """The call may have landed; never retry it as if it hadn't."""
        return self.status == 0 or self.status >= 500


#: Cloud metadata endpoints are never a GitLab instance, private opt-in or not.
_METADATA_HOSTS = {"metadata.google.internal", "metadata", "instance-data"}
_METADATA_IPS = {
    ipaddress.ip_address("169.254.169.254"),
    ipaddress.ip_address("fd00:ec2::254"),
    ipaddress.ip_address("100.100.100.200"),
}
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


def _is_internal(address: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    mapped = getattr(address, "ipv4_mapped", None)
    if mapped is not None:
        address = mapped
    return any(
        address in network for network in _INTERNAL_NETWORKS if network.version == address.version
    )


def _unwrap_mapped(
    address: ipaddress.IPv4Address | ipaddress.IPv6Address,
) -> ipaddress.IPv4Address | ipaddress.IPv6Address:
    mapped = getattr(address, "ipv4_mapped", None)
    return mapped if mapped is not None else address


def _resolved_ips(host: str) -> list[ipaddress.IPv4Address | ipaddress.IPv6Address] | None:
    """Resolved addresses, or None when the name does not resolve (fail closed)."""
    if resolve_host is not None:
        try:
            answers = resolve_host(host)
        except ValueError:
            return None
        found = []
        for raw in answers:
            with contextlib.suppress(ValueError):
                found.append(_unwrap_mapped(ipaddress.ip_address(raw)))
        return found or None
    try:
        answers = socket.getaddrinfo(host, 443, proto=socket.IPPROTO_TCP)
    except (OSError, UnicodeError):
        return None
    found = []
    for answer in answers:
        with contextlib.suppress(ValueError):
            found.append(_unwrap_mapped(ipaddress.ip_address(str(answer[4][0]))))
    return found or None


def host_is_metadata(host: str) -> bool:
    """True for cloud metadata names/IPs, including names resolving to one."""
    host = host.rstrip(".").lower()
    if host in _METADATA_HOSTS:
        return True
    with contextlib.suppress(ValueError):
        address = ipaddress.ip_address(host)
        return address in _METADATA_IPS or getattr(address, "ipv4_mapped", None) in _METADATA_IPS
    resolved = _resolved_ips(host)
    return bool(resolved) and any(
        address in _METADATA_IPS or getattr(address, "ipv4_mapped", None) in _METADATA_IPS
        for address in resolved
    )


def assert_safe_instance_url(instance_url: str, *, allow_private: bool = False) -> None:
    """Refuse a GitLab URL whose host is metadata, private, or unresolvable.

    :raises ValueError: When the host is missing, unresolvable, or unsafe.
    """
    host = (urlparse(instance_url).hostname or "").rstrip(".").lower()
    if not host:
        raise ValueError("The GitLab instance URL has no host")
    if host_is_metadata(host):
        raise ValueError("That GitLab host is a metadata endpoint")
    if outbound_blocked(instance_url, allow_private=allow_private):
        raise ValueError("That GitLab host resolves to a private address")


def outbound_blocked(url: str, *, allow_private: bool = False) -> bool:
    """Whether an outbound call to *url* must not carry a token.

    Rechecked at call time, not just link time, so DNS rebinding after
    linking cannot redirect the token. Metadata is always blocked;
    private/internal/unresolvable targets need the owner's explicit
    private-instance opt-in.
    """
    host = (urlparse(url).hostname or "").rstrip(".").lower()
    if not host or host_is_metadata(host):
        return True
    if allow_private:
        return False
    if host == "localhost" or host.endswith((".localhost", ".local")):
        return True
    with contextlib.suppress(ValueError):
        return _is_internal(ipaddress.ip_address(host))
    resolved = _resolved_ips(host)
    if resolved is None:
        return True
    return any(_is_internal(address) for address in resolved)


def binding_allows_private(binding: dict[str, Any]) -> bool:
    """The owner's private-instance opt-in for a stored binding.

    Bindings written before the flag was stored could only link a
    literal private/local host by opting in, so infer it for those.
    """
    if "allow_private_instance" in binding:
        return bool(binding["allow_private_instance"])
    host = (urlparse(str(binding.get("instance_url") or "")).hostname or "").lower()
    if host == "localhost" or host.endswith((".localhost", ".local")):
        return True
    with contextlib.suppress(ValueError):
        return _is_internal(ipaddress.ip_address(host))
    return False


def _call(
    method: str,
    url: str,
    token: str,
    *,
    bearer: bool = False,
    allow_private: bool = False,
    **kwargs: Any,
) -> ApiResult:
    if outbound_blocked(url, allow_private=allow_private):
        _logger.warning("GitLab API call refused by SSRF guard (%s)", method)
        return ApiResult(0)
    try:
        with _client() as client:
            response = client.request(
                method, url, headers=_headers(token, bearer=bearer), **kwargs
            )
    except httpx.HTTPError:
        _logger.warning("GitLab API call did not answer (%s)", method)
        return ApiResult(0)
    try:
        data = response.json()
    except ValueError:
        data = None
    return ApiResult(response.status_code, data)


def validate_token(
    instance_url: str, token: str, *, allow_private: bool = False, bearer: bool = False
) -> ApiResult:
    """Who the token acts as; the bot username comes from GitLab, not the owner."""
    return _call(
        "GET", f"{instance_url}/api/v4/user", token, bearer=bearer, allow_private=allow_private
    )


_ENRICH_QUERY = """
query($project: ID!, $iid: String!) {
  project(id: $project) {
    issue(iid: $iid) {
      labels { nodes { title } }
      assignees { nodes { username } }
    }
    mergeRequest(iid: $iid) {
      labels { nodes { title } }
      assignees { nodes { username } }
      approvedBy { nodes { username } }
      headPipeline { status jobs { nodes { name status } } }
    }
  }
}
"""


def enrich(binding: dict[str, Any], event: dict[str, Any]) -> tuple[dict[str, Any] | None, bool]:
    """One GraphQL query for the work item behind *event*, or None.

    Approvals are reported as facts for the ticket; they never count as
    Factory sign-offs. Any failure returns None and the webhook payload
    stands on its own.
    """
    token = binding.get("service_token")
    if not token or event.get("entity_number") is None or event.get("entity_kind") == "note":
        return None, False
    result = _call(
        "POST",
        f"{binding['instance_url']}/api/graphql",
        token,
        allow_private=binding_allows_private(binding),
        json={
            "query": _ENRICH_QUERY,
            "variables": {
                "project": f"gid://gitlab/Project/{binding['gitlab_project_id']}",
                "iid": str(event["entity_number"]),
            },
        },
    )
    if not result.ok or not isinstance(result.data, dict):
        return None, result.token_rejected
    project = (result.data.get("data") or {}).get("project") or {}
    item = project.get("mergeRequest" if event.get("entity_kind") != "issue" else "issue")
    if not isinstance(item, dict):
        return None, False

    def names(field: str) -> list[str]:
        nodes = (item.get(field) or {}).get("nodes") or []
        return [
            node.get("title") or node.get("username")
            for node in nodes
            if isinstance(node, dict) and (node.get("title") or node.get("username"))
        ]

    summary: dict[str, Any] = {
        "labels": names("labels"),
        "assignees": names("assignees"),
        "approved_by": names("approvedBy"),
    }
    pipeline = item.get("headPipeline") or {}
    jobs = (pipeline.get("jobs") or {}).get("nodes") or []
    summary["pipeline_status"] = pipeline.get("status")
    summary["failed_jobs"] = [
        job["name"] for job in jobs if isinstance(job, dict) and job.get("status") == "failed"
    ]
    return summary, False


def enrichment_text(summary: dict[str, Any]) -> str:
    """The enrichment as one ticket line; empty parts are left out."""
    parts = []
    if summary.get("labels"):
        parts.append("labels: " + ", ".join(summary["labels"][:20]))
    if summary.get("assignees"):
        parts.append("assignees: " + ", ".join(summary["assignees"][:10]))
    if summary.get("approved_by"):
        parts.append("approved by: " + ", ".join(summary["approved_by"][:10]))
    if summary.get("failed_jobs"):
        parts.append("failed jobs: " + ", ".join(summary["failed_jobs"][:20]))
    return "; ".join(parts)


# --- Outbound slot/record ledger, mirroring the Slack reply pattern. ---

OutboundStatus = Literal[
    "reserved", "in_progress", "posted", "failed", "unconfirmed", "conflict", "rate_limited"
]


@dataclass(frozen=True)
class OutboundReservation:
    """Only ``reserved`` permits one outbound attempt."""

    status: OutboundStatus
    retry_after: int | None = None


def outbound_id(*parts: object) -> str:
    """The deterministic dedup id for one outbound action."""
    return hashlib.sha256("|".join(str(part) for part in parts).encode()).hexdigest()[:32]


def reserve_outbound(
    store: SqlAlchemyBetaFactoryStore,
    project_id: str,
    action_id: str,
    digest: str,
    target: str,
) -> OutboundReservation:
    """Reserve one outbound action atomically, or return its stored outcome.

    Repeats never allow another attempt, including after an unconfirmed
    outcome; failed and unconfirmed attempts still consume hourly slots.
    """
    if not key_format(REPLY_ID).matches(action_id):
        raise ValueError("an outbound id is a lowercase token")
    now = int(store.now())
    hour = now // 3600
    prefix = f"h{hour:07d}:"
    bucket = hashlib.sha256(target.encode()).hexdigest()[:32]
    fingerprint = {"digest": digest, "target": target}
    reservation = store.reserve_doc(
        project_id,
        OUTBOUND_KIND,
        f"r:{action_id}",
        {"v": 1, **fingerprint, "status": "pending", "reserved_at": now},
        marker=f"{prefix}{bucket}:{action_id}",
        limits=(
            (prefix, PROJECT_HOURLY_LIMIT),
            (f"{prefix}{bucket}:", TARGET_HOURLY_LIMIT),
        ),
    )
    if reservation is None:
        return OutboundReservation("unconfirmed")
    if reservation.created:
        return OutboundReservation("reserved")
    if reservation.full is not None:
        return OutboundReservation("rate_limited", retry_after=(hour + 1) * 3600 - now)
    payload = reservation.existing or {}
    if any(payload.get(key) != value for key, value in fingerprint.items()):
        return OutboundReservation("conflict")
    status = payload.get("status")
    if status == "pending":
        reserved = payload.get("reserved_at")
        if type(reserved) is not int or now - reserved >= POST_TIMEOUT_SECONDS:
            return OutboundReservation("unconfirmed")
        return OutboundReservation("in_progress")
    if status in ("posted", "failed", "unconfirmed"):
        return OutboundReservation(status)
    return OutboundReservation("unconfirmed")


def record_outbound_outcome(
    store: SqlAlchemyBetaFactoryStore,
    project_id: str,
    action_id: str,
    outcome: Literal["posted", "failed", "unconfirmed"],
) -> bool:
    """Move a pending outbound action to its outcome once."""

    def change(payload: dict[str, Any]) -> dict[str, Any] | None:
        if payload.get("v") != 1 or payload.get("status") != "pending":
            return None
        return {**payload, "status": outcome}

    return store.update_doc(project_id, OUTBOUND_KIND, f"r:{action_id}", change)


def post_comment(binding: dict[str, Any], kind: str, iid: int, body: str) -> ApiResult:
    """Comment on an issue or merge request as the service account."""
    resource = "merge_requests" if kind == "merge_request" else "issues"
    return _call(
        "POST",
        f"{binding['instance_url']}/api/v4/projects/{binding['gitlab_project_id']}"
        f"/{resource}/{iid}/notes",
        binding["service_token"],
        allow_private=binding_allows_private(binding),
        json={"body": body},
    )


def set_labels(
    binding: dict[str, Any], kind: str, iid: int, *, add: str | None, remove: str | None
) -> ApiResult:
    """Add/remove one label on an issue or merge request."""
    resource = "merge_requests" if kind == "merge_request" else "issues"
    payload: dict[str, Any] = {}
    if add:
        payload["add_labels"] = add
    if remove:
        payload["remove_labels"] = remove
    return _call(
        "PUT",
        f"{binding['instance_url']}/api/v4/projects/{binding['gitlab_project_id']}"
        f"/{resource}/{iid}",
        binding["service_token"],
        allow_private=binding_allows_private(binding),
        json=payload,
    )


def create_webhook(
    binding: dict[str, Any],
    url: str,
    secret: str,
    *,
    signing: bool = True,
    bearer: bool = False,
) -> ApiResult:
    """Create the project webhook in GitLab with the service account token.

    A ``whsec_`` secret goes in ``signing_token`` (Standard Webhooks);
    anything else, or ``signing=False`` for instances without signing
    support, goes in the legacy plain ``token`` field.
    """
    auth = (
        {"signing_token": secret} if signing and secret.startswith("whsec_") else {"token": secret}
    )
    return _call(
        "POST",
        f"{binding['instance_url']}/api/v4/projects/{binding['gitlab_project_id']}/hooks",
        binding["service_token"],
        bearer=bearer,
        allow_private=binding_allows_private(binding),
        json={
            "url": url,
            **auth,
            "issues_events": True,
            "merge_requests_events": True,
            "pipeline_events": True,
            "note_events": True,
            "enable_ssl_verification": True,
        },
    )


def update_webhook(
    binding: dict[str, Any],
    hook_id: int,
    url: str,
    secret: str,
    *,
    signing: bool = True,
    bearer: bool = False,
) -> ApiResult:
    """Fix an existing webhook's URL, triggers and signing token in place."""
    auth = (
        {"signing_token": secret} if signing and secret.startswith("whsec_") else {"token": secret}
    )
    return _call(
        "PUT",
        f"{binding['instance_url']}/api/v4/projects/{binding['gitlab_project_id']}"
        f"/hooks/{hook_id}",
        binding["service_token"],
        bearer=bearer,
        allow_private=binding_allows_private(binding),
        json={
            "url": url,
            **auth,
            "issues_events": True,
            "merge_requests_events": True,
            "pipeline_events": True,
            "note_events": True,
            "enable_ssl_verification": True,
        },
    )


def create_project_access_token(
    binding: dict[str, Any],
    maintainer_token: str,
    expires_at: str,
    *,
    bearer: bool = False,
) -> ApiResult:
    """Create a project bot user + token with a maintainer's one-time token.

    The maintainer token (pasted, or a short-lived OAuth user token with
    ``bearer=True``) is used for this call (and possibly webhook creation)
    and never stored by the caller.
    """
    return _call(
        "POST",
        f"{binding['instance_url']}/api/v4/projects/{binding['gitlab_project_id']}/access_tokens",
        maintainer_token,
        bearer=bearer,
        allow_private=binding_allows_private(binding),
        json={
            "name": "factory-bot",
            "scopes": ["api"],
            "access_level": 30,
            "expires_at": expires_at,
        },
    )


def list_webhooks(binding: dict[str, Any], *, bearer: bool = False, page: int = 1) -> ApiResult:
    return _call(
        "GET",
        f"{binding['instance_url']}/api/v4/projects/{binding['gitlab_project_id']}"
        f"/hooks?per_page=100&page={page}",
        binding["service_token"],
        bearer=bearer,
        allow_private=binding_allows_private(binding),
    )


def list_protected_branches(binding: dict[str, Any]) -> ApiResult:
    """Protected branches, for the merge-gate prerequisite health item."""
    return _call(
        "GET",
        f"{binding['instance_url']}/api/v4/projects/"
        f"{binding['gitlab_project_id']}/protected_branches?per_page=100",
        binding["service_token"],
        allow_private=binding_allows_private(binding),
    )


def get_group(
    instance_url: str,
    group_id: int | str,
    token: str,
    *,
    bearer: bool = False,
    allow_private: bool = False,
) -> ApiResult:
    return _call(
        "GET",
        f"{instance_url}/api/v4/groups/{quote(str(group_id), safe='')}",
        token,
        bearer=bearer,
        allow_private=allow_private,
    )


def list_group_webhooks(
    instance_url: str,
    group_id: int,
    token: str,
    *,
    bearer: bool = False,
    allow_private: bool = False,
    page: int = 1,
) -> ApiResult:
    return _call(
        "GET",
        f"{instance_url}/api/v4/groups/{group_id}/hooks?per_page=100&page={page}",
        token,
        bearer=bearer,
        allow_private=allow_private,
    )


def create_group_webhook(
    instance_url: str,
    group_id: int,
    token: str,
    url: str,
    secret: str,
    *,
    signing: bool = True,
    bearer: bool = False,
    allow_private: bool = False,
) -> ApiResult:
    auth = (
        {"signing_token": secret} if signing and secret.startswith("whsec_") else {"token": secret}
    )
    return _call(
        "POST",
        f"{instance_url}/api/v4/groups/{group_id}/hooks",
        token,
        bearer=bearer,
        allow_private=allow_private,
        json={
            "url": url,
            **auth,
            "issues_events": True,
            "merge_requests_events": True,
            "pipeline_events": True,
            "note_events": True,
            "enable_ssl_verification": True,
        },
    )


def update_group_webhook(
    instance_url: str,
    group_id: int,
    hook_id: int,
    token: str,
    url: str,
    secret: str,
    *,
    signing: bool = True,
    bearer: bool = False,
    allow_private: bool = False,
) -> ApiResult:
    """Fix an existing group webhook's triggers and pasted signing secret."""
    auth = (
        {"signing_token": secret} if signing and secret.startswith("whsec_") else {"token": secret}
    )
    return _call(
        "PUT",
        f"{instance_url}/api/v4/groups/{group_id}/hooks/{hook_id}",
        token,
        bearer=bearer,
        allow_private=allow_private,
        json={
            "url": url,
            **auth,
            "issues_events": True,
            "merge_requests_events": True,
            "pipeline_events": True,
            "note_events": True,
            "enable_ssl_verification": True,
        },
    )


def delete_group_webhook(
    instance_url: str,
    group_id: int,
    hook_id: int,
    token: str,
    *,
    allow_private: bool = False,
) -> ApiResult:
    return _call(
        "DELETE",
        f"{instance_url}/api/v4/groups/{group_id}/hooks/{hook_id}",
        token,
        allow_private=allow_private,
    )


def delete_project_webhook(binding: dict[str, Any], hook_id: int) -> ApiResult:
    return _call(
        "DELETE",
        f"{binding['instance_url']}/api/v4/projects/{binding['gitlab_project_id']}/hooks/{hook_id}",
        binding["service_token"],
        allow_private=binding_allows_private(binding),
    )


def member_projects(
    instance_url: str,
    token: str,
    *,
    min_access_level: int = 40,
    allow_private: bool = False,
    page: int = 1,
    bearer: bool = False,
) -> ApiResult:
    """Projects token owner can select at the admin-set access floor."""
    return _call(
        "GET",
        f"{instance_url}/api/v4/projects?membership=true&min_access_level={min_access_level}&per_page=100&page={page}&order_by=path_with_namespace&sort=asc",
        token,
        bearer=bearer,
        allow_private=allow_private,
    )


def create_group_access_token(
    instance_url: str,
    group_id: int,
    owner_token: str,
    expires_at: str,
    *,
    allow_private: bool = False,
) -> ApiResult:
    """Create the subgroup bot user + token with an Owner OAuth token.

    The owner credential is used once by the caller and discarded; the
    returned bot token is the subgroup service account.
    """
    return _call(
        "POST",
        f"{instance_url}/api/v4/groups/{group_id}/access_tokens",
        owner_token,
        bearer=True,
        allow_private=allow_private,
        json={
            "name": "factory-bot",
            "scopes": ["api"],
            "access_level": 30,
            "expires_at": expires_at,
        },
    )


def exchange_oauth_code(
    instance_url: str,
    *,
    client_id: str,
    client_secret: str,
    code: str,
    redirect_uri: str,
    code_verifier: str,
    allow_private: bool = False,
) -> ApiResult:
    """Trade an OAuth authorization code for a short-lived user token.

    The caller uses the token once, to mint the bot token and webhook,
    then discards it; nothing here stores or logs it.
    """
    if outbound_blocked(instance_url, allow_private=allow_private):
        _logger.warning("GitLab OAuth token exchange refused by SSRF guard")
        return ApiResult(0)
    try:
        with _client() as client:
            response = client.post(
                f"{instance_url}/oauth/token",
                data={
                    "grant_type": "authorization_code",
                    "client_id": client_id,
                    "client_secret": client_secret,
                    "code": code,
                    "redirect_uri": redirect_uri,
                    "code_verifier": code_verifier,
                },
                headers={"Accept": "application/json"},
            )
    except httpx.HTTPError:
        _logger.warning("GitLab OAuth token exchange did not answer")
        return ApiResult(0)
    try:
        data = response.json()
    except ValueError:
        data = None
    return ApiResult(response.status_code, data)


def token_expired(binding: dict[str, Any], *, now: float | None = None) -> bool:
    expires = binding.get("service_token_expires_at")
    return bool(expires) and expires <= int(now if now is not None else time.time())


# Key shapes for the outbound ledger kind, registered in kinds.py.
OUTBOUND_KEY = one_of(
    key_format(literal("r"), REPLY_ID),
    key_format(HOUR, HASH, REPLY_ID),
)
