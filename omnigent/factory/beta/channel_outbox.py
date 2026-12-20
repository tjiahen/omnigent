"""Channels outbox: agent replies to GitLab, draft-approve first.

The model writes only the body. Destination is bound server-side from the
ticket's GitLab mapping; no project/iid/url argument exists. A durable
outbox row moves pending_draft -> approved -> sending -> sent/failed
(rejected/suppressed/outcome_unknown are terminal), reserved in the
outbound ledger before the service account posts, so duplicates,
retries and crashes never double-post.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import logging
import time
from typing import TYPE_CHECKING, Any

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from omnigent.errors import ErrorCode, OmnigentError
from omnigent.factory.beta import channels, gitlab_api
from omnigent.factory.beta.store import PAGE_MAX, BetaStoreError
from omnigent.factory.identity_store import LEAD_IDENTITY_UUID
from omnigent.factory.ticket_store import parse_id

if TYPE_CHECKING:
    from omnigent.factory.beta.tools import BetaToolCall

OUTBOX_KIND = "channel_outbox"
BODY_MAX = 4000
PENDING_PER_ENTITY_MAX = 5
RETRY_DELAYS = (30, 120, 600, 1800)
MAX_SEND_ATTEMPTS = 5
SENDING_LEASE_SECONDS = 180
DRAIN_MAX_PER_TICK = 20

_logger = logging.getLogger(__name__)


class ReplyInput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    ticket_id: str = Field(min_length=1, max_length=64)
    body: str = Field(min_length=1, max_length=BODY_MAX)


def _hash(*parts: object) -> str:
    return hashlib.sha256("|".join(str(part) for part in parts).encode()).hexdigest()[:32]


def _kind(raw: Any) -> str:
    return "merge_request" if raw in ("mr", "merge_request", "pipeline") else "issue"


def _bindings(store: Any, project_id: str) -> list[tuple[str, dict[str, Any]]]:
    found: list[tuple[str, dict[str, Any]]] = []
    after: str | None = None
    while True:
        page = store.list_docs(project_id, "gitlab_binding", after=after, limit=PAGE_MAX)
        found.extend((doc.key, doc.payload) for doc in page.items if doc.payload.get("v") == 1)
        if page.next_cursor is None:
            return found
        after = page.next_cursor


def resolve_destination(store: Any, project_id: str, ticket_id: str) -> dict[str, Any] | None:
    """Bound GitLab destination for a ticket, or None when unmapped.

    Reverse index first; older mappings are found by scan and indexed.
    The binding is matched by id, else by instance + project path in the
    mapping URL. The model never supplies any of this.
    """
    mapping: dict[str, Any] | None = None
    doc = store.get_doc(project_id, channels.INDEX_KIND, f"r:{_hash(ticket_id)}")
    if doc is not None and doc.payload.get("ticket_id") == ticket_id:
        mapping = doc.payload
    if mapping is None:
        after = None
        while mapping is None:
            page = store.list_docs(project_id, "gitlab_ticket", after=after, limit=PAGE_MAX)
            for item in page.items:
                if item.payload.get("ticket_id") == ticket_id:
                    mapping = item.payload
                    break
            if page.next_cursor is None:
                break
            after = page.next_cursor
        if mapping is not None:
            store.put_doc(
                project_id,
                channels.INDEX_KIND,
                f"r:{_hash(ticket_id)}",
                {"v": 1, **mapping},
            )
    if mapping is None or mapping.get("entity_number") is None:
        return None
    bindings = _bindings(store, project_id)
    binding_id = mapping.get("binding_id")
    binding = next((payload for key, payload in bindings if key == binding_id), None)
    if binding is None:
        url = str(mapping.get("url") or "")
        matches = [
            (key, payload)
            for key, payload in bindings
            if url.startswith(str(payload.get("instance_url") or "\0"))
            and (not payload.get("project_path") or f"/{payload['project_path']}/" in url)
        ]
        if len(matches) != 1:
            return None
        binding_id, binding = matches[0]
    return {
        "binding_id": binding_id,
        "binding": binding,
        "kind": _kind(mapping.get("kind")),
        "entity_number": int(mapping["entity_number"]),
        "url": mapping.get("url") or "",
        "confidential": bool(mapping.get("confidential")),
        "instance_url": binding.get("instance_url"),
        "gitlab_project_id": binding.get("gitlab_project_id"),
    }


def _pinned_destination(row: dict[str, Any]) -> dict[str, Any]:
    """Destination pinned at enqueue; legacy rows pin from their fields."""
    pinned = row.get("pinned_destination")
    if isinstance(pinned, dict) and pinned.get("binding_id"):
        return pinned
    return {
        "binding_id": row.get("binding_id"),
        "kind": row.get("kind"),
        "entity_number": row.get("entity_number"),
        "url": row.get("url") or "",
        "instance_url": None,
        "gitlab_project_id": None,
    }


def _binding_by_id(store: Any, project_id: str, binding_id: Any) -> dict[str, Any] | None:
    return next(
        (payload for key, payload in _bindings(store, project_id) if key == binding_id), None
    )


def _view(row: dict[str, Any]) -> dict[str, Any]:
    return {
        key: row.get(key)
        for key in (
            "id",
            "ticket_id",
            "binding_id",
            "kind",
            "entity_number",
            "url",
            "body",
            "original_body",
            "edited",
            "actor_role",
            "state",
            "mode",
            "attempts",
            "next_retry_at",
            "last_error",
            "approved_by",
            "approved_at",
            "rejected_by",
            "note_url",
            "created_at",
            "updated_at",
        )
    }


def list_rows(store: Any, project_id: str, *, limit: int = PAGE_MAX) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    after: str | None = None
    while len(rows) < 1000:
        page = store.list_docs(project_id, OUTBOX_KIND, after=after, limit=PAGE_MAX)
        rows.extend(doc.payload for doc in page.items if doc.payload.get("v") == 1)
        if page.next_cursor is None:
            break
        after = page.next_cursor
    rows.sort(key=lambda row: row.get("created_at") or 0, reverse=True)
    return [_view(row) for row in rows[:limit]]


def _get(store: Any, project_id: str, row_id: str) -> dict[str, Any] | None:
    doc = store.get_doc(project_id, OUTBOX_KIND, row_id)
    return doc.payload if doc is not None and doc.payload.get("v") == 1 else None


def _transition(store: Any, project_id: str, row_id: str, change: Any) -> dict[str, Any] | None:
    captured: dict[str, Any] = {}

    def apply(current: dict[str, Any]) -> dict[str, Any] | None:
        captured.clear()  # CAS may replay; only the final call counts.
        updated = change(current)
        if updated is None:
            return None
        captured.update(updated)
        return updated

    return captured if store.update_doc(project_id, OUTBOX_KIND, row_id, apply) else None


def enqueue(
    store: Any,
    project: Any,
    *,
    ticket_id: str,
    body: str,
    actor_role: str,
    session_id: str,
) -> dict[str, Any]:
    """Queue one reply draft (or approved row in auto mode); idempotent."""
    mode = channels.outbound_mode(project)
    if mode == "off":
        raise BetaStoreError("Outbound channel replies are off for this project")
    body = body.strip()
    if not body or len(body) > BODY_MAX:
        raise BetaStoreError(f"Reply body must be 1-{BODY_MAX} characters")
    destination = resolve_destination(store, project.id, ticket_id)
    if destination is None:
        raise BetaStoreError(
            "That ticket has no bound GitLab destination; replies go only to "
            "the mapped merge request or work item"
        )
    if destination["confidential"]:
        raise BetaStoreError("That GitLab work item is confidential; replies are blocked")
    channels.register_project(project.id, store)
    hour = int(time.time()) // 3600
    row_id = _hash(project.id, ticket_id, actor_role, body, hour)
    existing = _get(store, project.id, row_id)
    if existing is not None:
        return existing
    pending = [
        row
        for row in list_rows(store, project.id, limit=1000)
        if row["state"] == "pending_draft"
        and row["binding_id"] == destination["binding_id"]
        and row["entity_number"] == destination["entity_number"]
    ]
    if len(pending) >= PENDING_PER_ENTITY_MAX:
        raise BetaStoreError(
            f"Too many pending reply drafts for this item ({PENDING_PER_ENTITY_MAX}); "
            "wait for review"
        )
    now = int(time.time())
    row = {
        "v": 1,
        "id": row_id,
        "ticket_id": ticket_id,
        "binding_id": destination["binding_id"],
        "kind": destination["kind"],
        "entity_number": destination["entity_number"],
        "url": destination["url"],
        "pinned_destination": {
            "binding_id": destination["binding_id"],
            "kind": destination["kind"],
            "entity_number": destination["entity_number"],
            "url": destination["url"],
            "instance_url": destination.get("instance_url"),
            "gitlab_project_id": destination.get("gitlab_project_id"),
        },
        "body": body,
        "original_body": body,
        "edited": False,
        "actor_role": actor_role,
        "session_id": session_id,
        "state": "approved" if mode == "auto" else "pending_draft",
        "mode": mode,
        "attempts": 0,
        "next_retry_at": now if mode == "auto" else None,
        "last_error": None,
        "approved_by": "auto" if mode == "auto" else None,
        "approved_at": now if mode == "auto" else None,
        "rejected_by": None,
        "note_url": None,
        "created_at": now,
        "updated_at": now,
    }
    if not store.put_doc(project.id, OUTBOX_KIND, row_id, row, insert_only=True):
        return _get(store, project.id, row_id) or row
    channels.register_project(project.id, store)
    return row


def _audit(store: Any, project_id: str, action: str, row: dict[str, Any], actor: Any) -> None:
    with contextlib.suppress(Exception):
        store.append_events(
            project_id,
            "channel_audit",
            [
                {
                    "v": 1,
                    "action": action,
                    "outbox_id": row.get("id"),
                    "ticket_id": row.get("ticket_id"),
                    "actor": actor,
                    "state": row.get("state"),
                }
            ],
        )


def _terminal_audit(store: Any, project_id: str, row: dict[str, Any] | None) -> None:
    """Log + audit a terminal failed/suppressed/outcome_unknown row."""
    if row is None or row.get("state") not in ("failed", "suppressed", "outcome_unknown"):
        return
    _logger.warning(
        "Channel outbox row %s terminal: %s (%s)",
        row.get("id"),
        row.get("state"),
        row.get("last_error"),
    )
    _audit(store, project_id, f"outbound_{row['state']}", row, row.get("approved_by"))


def send_row(
    store: Any,
    project: Any,
    row_id: str,
    *,
    on_token_rejected: Any = None,
) -> dict[str, Any]:
    """Send one approved row once; gates rechecked at act time.

    Returns the row; ``last_error`` names why a send did not happen.
    Unknown outcomes are terminal, never reposted blindly.
    """
    row = _get(store, project.id, row_id)
    if row is None:
        raise OmnigentError("No such outbound reply", code=ErrorCode.NOT_FOUND)
    if row["state"] in ("sent", "rejected", "suppressed", "outcome_unknown"):
        return row
    if row["state"] == "pending_draft":
        return row
    if channels.outbound_mode(project) == "off":
        updated = _transition(
            store,
            project.id,
            row_id,
            lambda current: (
                {
                    **current,
                    "state": "suppressed",
                    "last_error": "suppressed_by_mode",
                    "updated_at": int(time.time()),
                }
                if current["state"] in ("approved", "failed")
                else None
            ),
        )
        _terminal_audit(store, project.id, updated)
        return updated or _get(store, project.id, row_id) or row
    # Destination was pinned at enqueue (what the approver saw); a later
    # ticket remap/relink must not redirect an approved reply.
    pinned = _pinned_destination(row)
    binding = _binding_by_id(store, project.id, pinned.get("binding_id"))
    current = resolve_destination(store, project.id, row["ticket_id"])
    same_destination = (
        current is not None
        and current["binding_id"] == pinned.get("binding_id")
        and current["kind"] == pinned.get("kind")
        and int(current["entity_number"]) == int(pinned.get("entity_number") or 0)
    )
    binding_matches_pin = binding is not None and (
        pinned.get("instance_url") is None
        or (
            binding.get("instance_url") == pinned.get("instance_url")
            and binding.get("gitlab_project_id") == pinned.get("gitlab_project_id")
        )
    )
    if (
        binding is None
        or not binding_matches_pin
        or (same_destination and current is not None and current["confidential"])
    ):
        updated = _transition(
            store,
            project.id,
            row_id,
            lambda current_row: (
                {
                    **current_row,
                    "state": "suppressed",
                    "last_error": "confidential_or_unbound"
                    if same_destination and current is not None and current["confidential"]
                    else "destination_changed",
                    "updated_at": int(time.time()),
                }
                if current_row["state"] in ("approved", "failed")
                else None
            ),
        )
        _terminal_audit(store, project.id, updated)
        return updated or row
    row = {
        **row,
        "binding_id": pinned["binding_id"],
        "kind": pinned["kind"],
        "entity_number": pinned["entity_number"],
        "url": pinned.get("url") or row.get("url"),
    }
    if not binding.get("service_token") or gitlab_api.token_expired(binding):
        if binding.get("service_token") and on_token_rejected is not None:
            on_token_rejected(row["binding_id"])
        return (
            _transition(
                store,
                project.id,
                row_id,
                lambda current: (
                    {
                        **current,
                        "state": "approved",
                        "last_error": "service_account_missing_or_expired",
                        "next_retry_at": int(time.time()) + RETRY_DELAYS[0],
                        "updated_at": int(time.time()),
                    }
                    if current["state"] in ("approved", "failed")
                    else None
                ),
            )
            or row
        )
    # Claim: only the approved/failed -> sending winner posts.
    now = int(time.time())

    def claim(current: dict[str, Any]) -> dict[str, Any] | None:
        if current["state"] not in ("approved", "failed"):
            return None
        return {
            **current,
            "state": "sending",
            "attempts": int(current.get("attempts") or 0) + 1,
            "sending_since": now,
            "updated_at": now,
        }

    claimed = _transition(store, project.id, row_id, claim)
    if claimed is None:
        return _get(store, project.id, row_id) or row
    attempt = int(claimed["attempts"])
    ledger_id = gitlab_api.outbound_id("channel_reply", row_id, attempt)
    digest = gitlab_api.outbound_id("channel_reply_body", claimed["body"])
    reservation = gitlab_api.reserve_outbound(
        store,
        project.id,
        ledger_id,
        digest,
        f"{row['binding_id']}:{row['kind']}:{row['entity_number']}",
    )
    if reservation.status == "rate_limited":
        retry_at = int(time.time()) + (reservation.retry_after or RETRY_DELAYS[0])
        return (
            _transition(
                store,
                project.id,
                row_id,
                lambda current: {
                    **current,
                    "state": "approved",
                    "attempts": attempt - 1,
                    "last_error": "rate_limited",
                    "next_retry_at": retry_at,
                    "updated_at": int(time.time()),
                },
            )
            or claimed
        )
    if reservation.status != "reserved":
        updated = _transition(
            store,
            project.id,
            row_id,
            lambda current: (
                {
                    **current,
                    "state": "outcome_unknown",
                    "last_error": f"ledger_{reservation.status}",
                    "updated_at": int(time.time()),
                }
                if current["state"] == "sending"
                else None
            ),
        )
        _terminal_audit(store, project.id, updated)
        return updated or claimed
    result = gitlab_api.post_comment(
        binding, row["kind"], int(row["entity_number"]), claimed["body"]
    )
    if result.ok:
        gitlab_api.record_outbound_outcome(store, project.id, ledger_id, "posted")
        note_id = result.data.get("id") if isinstance(result.data, dict) else None
        note_url = f"{row['url']}#note_{note_id}" if note_id and row.get("url") else row.get("url")
        updated = _transition(
            store,
            project.id,
            row_id,
            lambda current: {
                **current,
                "state": "sent",
                "note_url": note_url,
                "last_error": None,
                "next_retry_at": None,
                "updated_at": int(time.time()),
            },
        )
        _audit(store, project.id, "outbound_sent", updated or claimed, claimed.get("approved_by"))
        return updated or claimed
    if result.token_rejected and on_token_rejected is not None:
        on_token_rejected(row["binding_id"])
    retryable = result.status in (408, 429)
    if result.unconfirmed and not retryable:
        gitlab_api.record_outbound_outcome(store, project.id, ledger_id, "unconfirmed")
        updated = _transition(
            store,
            project.id,
            row_id,
            lambda current: (
                {
                    **current,
                    "state": "outcome_unknown",
                    "last_error": f"gitlab_{result.status or 'no_answer'}",
                    "updated_at": int(time.time()),
                }
                if current["state"] == "sending"
                else None
            ),
        )
        _terminal_audit(store, project.id, updated)
        return updated or claimed
    gitlab_api.record_outbound_outcome(store, project.id, ledger_id, "failed")
    exhausted = attempt >= MAX_SEND_ATTEMPTS
    delay = RETRY_DELAYS[min(attempt - 1, len(RETRY_DELAYS) - 1)]
    updated = _transition(
        store,
        project.id,
        row_id,
        lambda current: (
            {
                **current,
                "state": "failed" if exhausted or not retryable else "approved",
                "last_error": f"gitlab_{result.status}",
                "next_retry_at": None if exhausted or not retryable else int(time.time()) + delay,
                "updated_at": int(time.time()),
            }
            if current["state"] == "sending"
            else None
        ),
    )
    _terminal_audit(store, project.id, updated)
    return updated or claimed


def approve(
    store: Any,
    project: Any,
    row_id: str,
    *,
    actor: str | None,
    edited_body: str | None = None,
    on_token_rejected: Any = None,
) -> dict[str, Any]:
    """Approve a draft (optionally edited) and send; duplicate is a no-op.

    Only a pending draft may be approved or edited. An already-approved
    row cannot be edited (what was approved is what sends); approving
    it again just retries the send. A failed row may be re-approved
    unedited while attempts remain.
    """
    row = _get(store, project.id, row_id)
    if row is None:
        raise OmnigentError("No such outbound reply", code=ErrorCode.NOT_FOUND)
    if row["state"] in ("sent", "sending", "outcome_unknown"):
        return row
    if row["state"] in ("rejected", "suppressed"):
        raise OmnigentError(
            f"That reply is {row['state']} and cannot be approved", code=ErrorCode.CONFLICT
        )
    body = edited_body.strip() if edited_body is not None else None
    if body is not None and (not body or len(body) > BODY_MAX):
        raise OmnigentError(
            f"Reply body must be 1-{BODY_MAX} characters", code=ErrorCode.INVALID_INPUT
        )
    if row["state"] == "failed" and int(row.get("attempts") or 0) >= MAX_SEND_ATTEMPTS:
        raise OmnigentError(
            "That reply exhausted its send attempts and cannot be approved",
            code=ErrorCode.CONFLICT,
        )
    if row["state"] != "pending_draft" and body is not None and body != row["body"]:
        raise OmnigentError(
            "That reply is already approved and cannot be edited",
            code=ErrorCode.CONFLICT,
        )
    channels.register_project(project.id, store)
    if row["state"] == "approved":
        sent = send_row(store, project, row_id, on_token_rejected=on_token_rejected)
        if sent.get("last_error") == "service_account_missing_or_expired":
            raise OmnigentError(
                "Configure a service account token first; the approved reply is queued",
                code=ErrorCode.CONFLICT,
            )
        return sent
    now = int(time.time())

    def change(current: dict[str, Any]) -> dict[str, Any] | None:
        if current["state"] == "failed" and int(current.get("attempts") or 0) >= (
            MAX_SEND_ATTEMPTS
        ):
            return None
        if current["state"] not in ("pending_draft", "failed"):
            return None
        if current["state"] != "pending_draft" and body is not None and body != current["body"]:
            return None
        return {
            **current,
            "state": "approved",
            "body": body if body is not None else current["body"],
            "edited": bool(current.get("edited"))
            or (body is not None and body != current["body"]),
            "approved_by": actor,
            "approved_at": now,
            "pinned_destination": _pinned_destination(current),
            "destination_pinned_at": now,
            "next_retry_at": now,
            "updated_at": now,
        }

    updated = _transition(store, project.id, row_id, change)
    if updated is None:
        return _get(store, project.id, row_id) or row
    _audit(store, project.id, "outbound_approved", updated, actor)
    sent = send_row(store, project, row_id, on_token_rejected=on_token_rejected)
    if sent.get("last_error") == "service_account_missing_or_expired":
        raise OmnigentError(
            "Configure a service account token first; the approved reply is queued",
            code=ErrorCode.CONFLICT,
        )
    return sent


def reject(store: Any, project: Any, row_id: str, *, actor: str | None) -> dict[str, Any]:
    row = _get(store, project.id, row_id)
    if row is None:
        raise OmnigentError("No such outbound reply", code=ErrorCode.NOT_FOUND)
    updated = _transition(
        store,
        project.id,
        row_id,
        lambda current: (
            {
                **current,
                "state": "rejected",
                "rejected_by": actor,
                "updated_at": int(time.time()),
            }
            if current["state"] in ("pending_draft", "approved", "failed")
            else None
        ),
    )
    if updated is None:
        raise OmnigentError(
            f"That reply is {row['state']} and cannot be rejected", code=ErrorCode.CONFLICT
        )
    _audit(store, project.id, "outbound_rejected", updated, actor)
    return updated


def drain_due(store: Any, project: Any, *, on_token_rejected: Any = None) -> int:
    """Send due approved rows; stale sending becomes outcome_unknown.

    Works from the scanned payloads (no per-row refetch), oldest first,
    at most DRAIN_MAX_PER_TICK rows per tick; one row's failure never
    stops the rest. Returns how many rows actually sent.
    """
    now = int(time.time())
    rows: list[dict[str, Any]] = []
    after: str | None = None
    while len(rows) < 1000:
        page = store.list_docs(project.id, OUTBOX_KIND, after=after, limit=PAGE_MAX)
        rows.extend(doc.payload for doc in page.items if doc.payload.get("v") == 1)
        if page.next_cursor is None:
            break
        after = page.next_cursor
    due = [
        row
        for row in rows
        if (row.get("state") == "approved" and int(row.get("next_retry_at") or 0) <= now)
        or (
            row.get("state") == "sending"
            and now - int(row.get("sending_since") or now) > SENDING_LEASE_SECONDS
        )
    ]
    due.sort(key=lambda row: (row.get("created_at") or 0, row.get("id") or ""))
    sent = 0
    for row in due[:DRAIN_MAX_PER_TICK]:
        try:
            if row.get("state") == "sending":
                updated = _transition(
                    store,
                    project.id,
                    row["id"],
                    lambda current: (
                        {
                            **current,
                            "state": "outcome_unknown",
                            "last_error": "sending_stale",
                            "updated_at": int(time.time()),
                        }
                        if current["state"] == "sending"
                        else None
                    ),
                )
                _terminal_audit(store, project.id, updated)
                continue
            result = send_row(store, project, row["id"], on_token_rejected=on_token_rejected)
            if result.get("state") == "sent":
                sent += 1
        except Exception:
            _logger.warning("Channel outbox drain failed for row %s", row.get("id"), exc_info=True)
            _audit(store, project.id, "outbound_drain_error", row, None)
    return sent


def reply_tool(call: BetaToolCall) -> str:
    """``channel_reply``: queue a reply to the ticket's bound GitLab item."""
    try:
        body = ReplyInput.model_validate(call.arguments)
    except ValidationError as exc:
        raise BetaStoreError(f"Give ticket_id and body of 1-{BODY_MAX} characters") from exc
    ticket_id = parse_id(body.ticket_id)
    ticket = call.runtime.tickets.get_ticket(call.project.id, ticket_id) if ticket_id else None
    if ticket is None:
        raise BetaStoreError("Ticket not found in this project")
    try:
        identity_id = call.runtime.session_identity(call.conversation.id, call.project.id)
    except Exception:  # noqa: BLE001 - unknown session still gets a bound draft.
        identity_id = None
    actor_role = "lead" if identity_id == LEAD_IDENTITY_UUID else identity_id or "session"
    row = enqueue(
        call.runtime.beta,
        call.project,
        ticket_id=ticket.id,
        body=body.body,
        actor_role=str(actor_role),
        session_id=call.conversation.id,
    )
    if row["state"] == "approved":
        row = send_row(call.runtime.beta, call.project, row["id"])
    return json.dumps(
        {
            "outbox_id": row["id"],
            "state": row["state"],
            "destination": f"{row['kind']} !{row['entity_number']}"
            if row["kind"] == "merge_request"
            else f"{row['kind']} #{row['entity_number']}",
            "note_url": row.get("note_url"),
            "last_error": row.get("last_error"),
        }
    )
