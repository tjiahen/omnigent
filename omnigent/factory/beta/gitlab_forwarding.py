"""GitLab connector for channel intake: verify, normalize, enqueue, drain.

Anti-corruption layer: ``normalize_gitlab_event`` is the only place GitLab
payload field names exist; it emits the generic ``channel_event`` envelope
:mod:`omnigent.factory.beta.channels` consumes. The receiver verifies the
delivery, durably enqueues it and acks fast; the worker drains the queue
into the observe stream. Nothing here acts on an event in this slice: no
Lead forward, no ticket, no outbound GitLab call.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import secrets
import time
from typing import TYPE_CHECKING, Any

from omnigent.errors import ErrorCode, OmnigentError
from omnigent.factory.beta import channels

if TYPE_CHECKING:
    from omnigent.entities import Project
    from omnigent.factory.runtime import FactoryRuntime


def claim_key(instance_url: str, gitlab_project_id: int) -> str:
    """The workspace claim key for one GitLab project on one instance."""
    return hashlib.sha256(f"{instance_url}|{gitlab_project_id}".encode()).hexdigest()[:32]


def new_signing_secret() -> str:
    """A Standard Webhooks signing token: ``whsec_`` + base64(32 bytes)."""
    return "whsec_" + base64.b64encode(secrets.token_bytes(32)).decode()


def verify_delivery(secret: str, headers: Any, body: bytes) -> bool:
    """Whether a delivery proves it came from GitLab with the link's secret.

    A ``webhook-signature`` header is verified the Standard Webhooks way
    and never falls back: strip ``whsec_``, base64-decode the key, HMAC
    ``{webhook-id}.{webhook-timestamp}.{raw body}``, compare ``v1,base64``
    against each space-separated candidate in constant time, and refuse
    timestamps over five minutes out. Without a signature header, the
    legacy plain secret token is compared (existing non-``whsec_`` links,
    and GitLab instances without signing-token support). An empty secret
    fails closed.
    """
    if not secret:
        return False
    signature = headers.get("webhook-signature")
    if signature:
        if not secret.startswith("whsec_"):
            return False
        message_id = headers.get("webhook-id") or ""
        timestamp = headers.get("webhook-timestamp") or ""
        if not message_id or not timestamp:
            return False
        try:
            age = abs(time.time() - int(timestamp))
            key = base64.b64decode(secret.removeprefix("whsec_"), validate=True)
        except (ValueError, binascii.Error):
            return False
        if age > 300 or len(key) < 16:
            return False
        signed = f"{message_id}.{timestamp}.".encode() + body
        expected = (
            "v1," + base64.b64encode(hmac.new(key, signed, hashlib.sha256).digest()).decode()
        )
        return any(hmac.compare_digest(expected, candidate) for candidate in signature.split())
    token = headers.get("x-gitlab-token") or headers.get("X-Gitlab-Token")
    return bool(token) and hmac.compare_digest(secret, token)


_ACTION_MAP = {
    "open": "opened",
    "reopen": "reopened",
    "close": "closed",
    "merge": "merged",
    "update": "updated",
}
_KIND_MAP = {"issue": "issue", "merge_request": "mr", "pipeline": "pipeline", "note": "note"}


def normalize_gitlab_event(payload: dict[str, Any]) -> dict[str, Any]:
    """GitLab preset: one webhook payload -> one Factory event.

    The only function that knows GitLab field names. An event with no
    Factory meaning becomes ``unmapped_event`` (stream-only, dropped),
    never force-fit into a rule.
    """
    raw_kind = str(payload.get("object_kind") or "")
    attrs = payload.get("object_attributes") or {}
    user = payload.get("user") or {}
    labels = [
        label.get("title")
        for label in payload.get("labels") or []
        if isinstance(label, dict) and isinstance(label.get("title"), str)
    ]
    entity_kind = _KIND_MAP.get(raw_kind, "unmapped")
    action = _ACTION_MAP.get(attrs.get("action") or "", attrs.get("action") or "")
    event: dict[str, Any] = {
        "source": "gitlab",
        "entity_kind": entity_kind,
        "action": action,
        "labels": labels,
        "branch": attrs.get("target_branch") or attrs.get("ref") or "",
        "draft": bool(attrs.get("draft") or attrs.get("work_in_progress")),
        "actor": user.get("username") or "",
        "confidential": bool(attrs.get("confidential")),
        "entity_number": attrs.get("iid"),
        "title": attrs.get("title") or "",
        "body": attrs.get("description") or attrs.get("note") or "",
        "url": attrs.get("url") or "",
        "status": attrs.get("status") or "",
        "commit": attrs.get("sha") or (payload.get("commit") or {}).get("id") or "",
        "project_ref": (payload.get("project") or {}).get("path_with_namespace") or "",
        "run_id": attrs.get("id") if raw_kind == "pipeline" else None,
        "failed_jobs": [],
    }
    if raw_kind == "note":
        # Note payloads carry the parent issue/MR as a sibling object; its
        # confidential flag and identity are the note's, not object_attributes.
        parent = payload.get("issue") or payload.get("merge_request") or {}
        event["confidential"] = bool(attrs.get("confidential") or parent.get("confidential"))
        event["entity_number"] = parent.get("iid") or attrs.get("noteable_iid")
        event["title"] = parent.get("title") or ""
        event["url"] = parent.get("url") or attrs.get("url") or ""
        event["labels"] = [
            label.get("title")
            for label in parent.get("labels") or payload.get("labels") or []
            if isinstance(label, dict) and isinstance(label.get("title"), str)
        ] or event["labels"]
    if raw_kind == "pipeline":
        merge_request = payload.get("merge_request") or {}
        event["entity_number"] = merge_request.get("iid")
        event["title"] = merge_request.get("title") or event["title"]
        event["url"] = merge_request.get("url") or event["url"]
        event["failed_jobs"] = [
            build.get("name")
            for build in payload.get("builds") or []
            if isinstance(build, dict) and build.get("status") == "failed"
        ]
    if event["confidential"]:
        # Confidential content never enters Factory language at all. Last,
        # so note/pipeline parent fields cannot re-add it.
        event.update(title="", body="", url="", labels=[])
    if (
        raw_kind == "pipeline"
        and event["status"] == "failed"
        and event["run_id"] is not None
        and event["commit"]
    ):
        event["business_key"] = (
            f"pipeline_failed:{(payload.get('project') or {}).get('id')}"
            f":{event['run_id']}:{event['commit']}"
        )
    if entity_kind == "unmapped":
        event["type"] = "unmapped_event"
    elif entity_kind == "pipeline":
        # Pending/running/canceled/skipped are state updates, not failures.
        event["type"] = {
            "failed": "pipeline_failed",
            "success": "pipeline_succeeded",
        }.get(event["status"], "pipeline_updated")
    elif entity_kind == "issue":
        event["type"] = {
            "opened": "issue_opened",
            "reopened": "issue_opened",
            "closed": "issue_closed",
        }.get(action, f"issue_{action or 'updated'}")
    elif entity_kind == "mr":
        event["type"] = {
            "opened": "mr_opened",
            "reopened": "mr_opened",
            "merged": "mr_merged",
            "closed": "mr_closed",
        }.get(action, f"mr_{action or 'updated'}")
    else:
        event["type"] = "note_created"
    return event


def handle_delivery(
    factory: FactoryRuntime,
    project: Project,
    binding_id: str,
    payload: dict[str, Any],
    delivery_id: str,
) -> dict[str, Any]:
    """Verify-time entry: translate, durably enqueue, ack. Work is async."""
    event = normalize_gitlab_event(payload)
    claim = channels.enqueue_delivery(factory.beta, project, binding_id, event, delivery_id)
    if claim is None:
        raise OmnigentError(
            "The delivery could not be recorded; retry", code=ErrorCode.FACTORY_ROUTER_UNAVAILABLE
        )
    return {
        "object": "gitlab_delivery",
        "status": "accepted" if claim["inserted"] else "duplicate",
        "queued": bool(claim["inserted"]),
    }


def drain_project(factory: FactoryRuntime, project: Project, binding_for: Any) -> int:
    """Drain due queued events for a project into the observe stream.

    Explicit and synchronous so tests drive it directly; the background
    worker calls this on a tick. Events whose link is gone drop as
    ``binding_gone``. Returns events processed.
    """

    def still_linked(binding_id: str) -> bool:
        binding_for(binding_id)
        return True

    return channels.drain_project(factory.beta, project.id, still_linked=still_linked)
