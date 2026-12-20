"""GitLab preset + deterministic forwarding into Factory tickets.

Anti-corruption layer: ``normalize_gitlab_event`` is the only place GitLab
payload field names exist; everything downstream consumes Factory events.
The receiver verifies, durably enqueues and acks fast; a worker drains the
queue (Channels gate/act, then legacy forwarding), retrying known-not-acted
failures (Lead down/busy) with backoff instead of holding the webhook.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import logging
import re
import secrets
import time
from typing import TYPE_CHECKING, Any

from omnigent.errors import ErrorCode, OmnigentError
from omnigent.factory.beta import channels, gitlab_api
from omnigent.factory.beta.slack_forwarding import project_router
from omnigent.factory.instructions import WRAPPER_TAGS, defuse_tags, fenced_data
from omnigent.factory.project_settings import factory_settings
from omnigent.factory.stages import project_stages
from omnigent.factory.ticket_store import EventActor

if TYPE_CHECKING:
    from omnigent.entities import Project
    from omnigent.factory.beta.store import SqlAlchemyBetaFactoryStore
    from omnigent.factory.runtime import FactoryRuntime

_logger = logging.getLogger(__name__)

AUDIT_STREAM = "gitlab_audit"
DELIVERY_KIND = "gitlab_delivery"
TICKET_KIND = "gitlab_ticket"

#: Per-link event toggles and their defaults. Notes wait for the bot identity.
DEFAULT_POLICY: dict[str, bool] = {
    "issue_opened": True,
    "mr_lifecycle": True,
    "mr_updates": False,
    "pipeline_failed": True,
    "notes": False,
}


def claim_key(instance_url: str, gitlab_project_id: int) -> str:
    """The workspace claim key for one GitLab project on one instance."""
    return hashlib.sha256(f"{instance_url}|{gitlab_project_id}".encode()).hexdigest()[:32]


def _hash_key(*parts: object) -> str:
    return hashlib.sha256("|".join(str(part) for part in parts).encode()).hexdigest()[:32]


def record(store: SqlAlchemyBetaFactoryStore, project_id: str, action: str, **detail: Any) -> None:
    """Add a GitLab link event to the project's audit stream; it can be lost."""
    from sqlalchemy.exc import SQLAlchemyError

    from omnigent.db.envelope import EnvelopeCipherUnavailableError
    from omnigent.factory.beta.store import BetaStoreError

    try:
        store.append_events(project_id, AUDIT_STREAM, [{"v": 1, "action": action, **detail}])
    except (BetaStoreError, SQLAlchemyError, EnvelopeCipherUnavailableError) as error:
        _logger.warning("Couldn't record a GitLab event (%s)", type(error).__name__)


def new_signing_secret() -> str:
    """A Standard Webhooks signing token: ``whsec_`` + base64(32 bytes)."""
    return "whsec_" + base64.b64encode(secrets.token_bytes(32)).decode()


def _signatures_match(expected: str, candidate: str) -> bool:
    if len(expected) != len(candidate):
        return False
    return hmac.compare_digest(expected, candidate)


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
        return any(_signatures_match(expected, candidate) for candidate in signature.split())
    token = headers.get("x-gitlab-token") or headers.get("X-Gitlab-Token") or ""
    if not token or len(token) != len(secret):
        return False
    return hmac.compare_digest(secret, token)


def validate_cel_filter(expression: str) -> str | None:
    """An error message when *expression* is not a usable CEL filter, else None."""
    if len(expression) > 4096:
        return "The CEL filter is too long"
    if re.search(r"\bmatches\s*\(", expression):
        return "The CEL filter may not use matches() (regex is unbounded)"
    try:
        import celpy
        from celpy import Environment
        from celpy.celtypes import BoolType

        environment = Environment()
        runner = environment.program(environment.compile(expression))
        result = runner.evaluate({"event": celpy.json_to_cel(_sample_event())})
    except Exception as error:  # noqa: BLE001 - any compile/eval failure refuses the filter.
        return f"The CEL filter is not valid: {type(error).__name__}"
    if not isinstance(result, BoolType):
        return "The CEL filter must return true or false"
    return None


def _sample_event() -> dict[str, Any]:
    return {
        "entity_kind": "issue",
        "action": "opened",
        "labels": [],
        "branch": "",
        "draft": False,
        "actor": "",
        "tracked": False,
        "confidential": False,
    }


def _cel_allows(expression: str, event: dict[str, Any]) -> bool:
    """Evaluate the owner's CEL filter; any failure fails closed."""
    if len(expression) > 4096 or re.search(r"\bmatches\s*\(", expression):
        return False
    try:
        import celpy
        from celpy import Environment

        environment = Environment()
        runner = environment.program(environment.compile(expression))
        return bool(runner.evaluate({"event": celpy.json_to_cel(event)}))
    except Exception:  # noqa: BLE001 - a broken filter forwards nothing.
        _logger.warning("GitLab CEL filter failed to evaluate; event dropped")
        return False


_ACTION_MAP = {
    "open": "opened",
    "reopen": "reopened",
    "close": "closed",
    "merge": "merged",
    "update": "updated",
}
_KIND_MAP = {"issue": "issue", "merge_request": "mr", "pipeline": "pipeline", "note": "note"}


def _text(value: Any) -> str:
    """A GitLab string field, or "" for any other JSON type."""
    return value if isinstance(value, str) else ""


def _number(value: Any) -> int | None:
    """A GitLab integer field (digit strings coerce; bools do not)."""
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str) and value.isdigit():
        return int(value)
    return None


def _flag(value: Any) -> bool:
    """Only a real JSON true sets a flag; "false"/"yes" strings do not."""
    return value is True


def _mapping(value: Any) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _labels(value: Any) -> list[str]:
    if not isinstance(value, list):
        return []
    return [
        label["title"]
        for label in value[:100]
        if isinstance(label, dict) and isinstance(label.get("title"), str)
    ]


def normalize_gitlab_event(payload: dict[str, Any]) -> dict[str, Any]:
    """GitLab preset: one webhook payload -> one Factory event.

    The only function that knows GitLab field names. Border coercion:
    every field is type-checked here, so downstream only ever sees
    strings, ints, bools and lists of strings. An event with no Factory
    meaning becomes ``unmapped_event`` (stream-only, dropped), never
    force-fit into a rule.
    """
    raw_kind = _text(payload.get("object_kind"))
    attrs = _mapping(payload.get("object_attributes"))
    user = _mapping(payload.get("user"))
    project = _mapping(payload.get("project"))
    entity_kind = _KIND_MAP.get(raw_kind, "unmapped")
    raw_action = _text(attrs.get("action"))
    action = _ACTION_MAP.get(raw_action, raw_action)
    event: dict[str, Any] = {
        "source": "gitlab",
        "entity_kind": entity_kind,
        "action": action,
        "labels": _labels(payload.get("labels")),
        "branch": _text(attrs.get("target_branch")) or _text(attrs.get("ref")),
        "draft": _flag(attrs.get("draft")) or _flag(attrs.get("work_in_progress")),
        "actor": _text(user.get("username")),
        "tracked": False,
        "confidential": (
            _flag(attrs.get("confidential"))
            or _flag(_mapping(payload.get("merge_request")).get("confidential"))
            or _flag(_mapping(payload.get("issue")).get("confidential"))
        ),
        "entity_number": _number(attrs.get("iid")),
        "title": _text(attrs.get("title")),
        "body": _text(attrs.get("description")) or _text(attrs.get("note")),
        "url": _text(attrs.get("url")),
        "status": _text(attrs.get("status")),
        "commit": _text(attrs.get("sha")) or _text(_mapping(payload.get("commit")).get("id")),
        "project_ref": _text(project.get("path_with_namespace")),
        "run_id": _number(attrs.get("id")) if raw_kind == "pipeline" else None,
        "synthetic_test": _flag(payload.get("channel_test")),
        "failed_jobs": [],
    }
    if raw_kind == "note":
        # Note payloads carry the parent issue/MR as a sibling object; its
        # confidential flag and identity are the note's, not object_attributes.
        parent = _mapping(payload.get("issue")) or _mapping(payload.get("merge_request"))
        event["confidential"] = event["confidential"] or _flag(parent.get("confidential"))
        event["entity_number"] = _number(parent.get("iid"))
        if event["entity_number"] is None:
            event["entity_number"] = _number(attrs.get("noteable_iid"))
        event["title"] = _text(parent.get("title"))
        event["url"] = _text(parent.get("url")) or event["url"]
        event["labels"] = _labels(parent.get("labels")) or event["labels"]
    if raw_kind == "pipeline":
        merge_request = _mapping(payload.get("merge_request"))
        event["confidential"] = event["confidential"] or _flag(merge_request.get("confidential"))
        event["entity_number"] = _number(merge_request.get("iid"))
        event["title"] = _text(merge_request.get("title")) or event["title"]
        event["url"] = _text(merge_request.get("url")) or event["url"]
        builds = payload.get("builds")
        event["failed_jobs"] = [
            build["name"]
            for build in (builds[:100] if isinstance(builds, list) else [])
            if isinstance(build, dict)
            and build.get("status") == "failed"
            and isinstance(build.get("name"), str)
        ]
    if event["confidential"]:
        # Confidential content never enters Factory language at all. Last,
        # so note/pipeline parent fields cannot re-add it.
        event.update(title="", body="", url="", labels=[])
    if entity_kind == "unmapped":
        event["type"] = "unmapped_event"
    elif entity_kind == "pipeline":
        # Only a real success clears red / resets the attempt cap;
        # pending/running/canceled/skipped are state updates.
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


def _toggle_allows(policy: dict[str, Any], event: dict[str, Any]) -> bool:
    kind, action = event["entity_kind"], event["action"]
    if kind == "issue":
        return bool(policy.get("issue_opened", True)) and action in (
            "opened",
            "reopened",
            "closed",
        )
    if kind == "mr":
        if action in ("opened", "reopened", "merged", "closed"):
            return bool(policy.get("mr_lifecycle", True))
        return bool(policy.get("mr_updates", False))
    if kind == "pipeline":
        return bool(policy.get("pipeline_failed", True)) and event.get("status") in (
            "failed",
            "success",
        )
    if kind == "note":
        return bool(policy.get("notes", False))
    return False


def lead_available(factory: FactoryRuntime, project: Project) -> bool:
    """Whether the project's Lead/router has a live session to take input."""
    identity = project_router(factory, project)
    return identity is not None and factory.live_identity_session(project, identity) is not None


def _ticket_key(binding: dict[str, Any], kind: str, iid: Any) -> str:
    return _hash_key(binding["instance_url"], binding["gitlab_project_id"], kind, iid)


def _mapped_ticket(
    store: SqlAlchemyBetaFactoryStore,
    project_id: str,
    binding: dict[str, Any],
    event: dict[str, Any],
) -> dict[str, Any] | None:
    kinds = (
        ("merge_request", "issue")
        if event["entity_kind"] == "pipeline"
        else ("merge_request" if event["entity_kind"] == "mr" else event["entity_kind"],)
    )
    for kind in kinds:
        if event.get("entity_number") is None:
            continue
        doc = store.get_doc(
            project_id, TICKET_KIND, _ticket_key(binding, kind, event["entity_number"])
        )
        if doc is not None and doc.payload.get("v") == 1 and doc.payload.get("ticket_id"):
            return doc.payload
    if event["entity_kind"] == "pipeline" and event.get("commit"):
        doc = store.get_doc(
            project_id,
            TICKET_KIND,
            _hash_key(
                binding["instance_url"], binding["gitlab_project_id"], "sha", event["commit"]
            ),
        )
        if doc is not None and doc.payload.get("v") == 1 and doc.payload.get("ticket_id"):
            return doc.payload
    return None


def _create_ticket(
    factory: FactoryRuntime,
    project: Project,
    binding: dict[str, Any],
    event: dict[str, Any],
    enrichment: dict[str, Any] | None = None,
) -> str:
    label = "merge request" if event["entity_kind"] in ("mr", "pipeline") else "issue"
    title = defuse_tags(
        f"GitLab {label} !{event['entity_number']}: {event['title']}"[:200], WRAPPER_TAGS
    )
    description = fenced_data(
        "GITLAB_EVENT",
        defuse_tags(f"From GitLab {label} {event['url']} by {event['actor']}", WRAPPER_TAGS),
        event["body"][:8000]
        + (
            f"\n\nGitLab enrichment: {gitlab_api.enrichment_text(enrichment)}"
            if enrichment and gitlab_api.enrichment_text(enrichment)
            else ""
        ),
    )

    def choose(current: Project | None) -> tuple[str, dict[str, Any]]:
        if current is None:
            raise OmnigentError("Project not found", code=ErrorCode.NOT_FOUND)
        stage = project_stages(factory_settings(current.config)).initial
        return stage.id, {"stage": stage.snapshot()}

    ticket = factory.tickets.create_ticket(
        project.id,
        title=title,
        description=description,
        choose_stage=choose,
        actor=EventActor(user_id=project.user_id),
        # requested_by names the project owner's account (the relay/service
        # identity); the GitLab author is provenance, kept as a label.
        requested_by=project.user_id,
        labels=[
            *[{"key": "gitlab", "value": name} for name in event["labels"][:20]],
            *([{"key": "gitlab-author", "value": event["actor"]}] if event.get("actor") else []),
        ],
        payload={
            "source": {
                "gitlab": {
                    "instance_url": binding["instance_url"],
                    "project_id": binding["gitlab_project_id"],
                    "kind": event["entity_kind"],
                    "entity_number": event["entity_number"],
                    "url": event["url"],
                    "external_ref": event["url"],
                    "actor": event["actor"],
                }
            }
        },
    )
    factory.ticket_events_written(ticket)
    return ticket.id


def deliver_to_lead(
    factory: FactoryRuntime,
    project: Project,
    text: str,
    stable_id: str,
    lead_deliver: Any,
) -> tuple[str | None, str | None]:
    """Forward one message to the live Lead/router session.

    Returns ``(session_id, None)`` or ``(None, failure_reason)``. Audited
    refusal, Slack-watcher style: no live Lead or an offline runner records
    ``action_failed`` instead of silently dropping the event. A busy Lead is
    not a failure: turn delivery saves the message as a pending input and
    the session drain delivers it in order, so busy returns accepted.
    """
    identity = project_router(factory, project)
    session = factory.live_identity_session(project, identity) if identity is not None else None
    if session is None:
        return None, "lead_not_started"
    if lead_deliver is None:
        return None, "delivery_unavailable"
    try:
        accepted = lead_deliver(session.id, text, stable_id)
    except Exception:
        _logger.warning("Channels Lead delivery failed", exc_info=True)
        return None, "delivery_error"
    if accepted is True:
        return session.id, None
    return None, "runner_offline" if accepted is None else "delivery_refused"


def _claim_ticket_mapping(
    store: SqlAlchemyBetaFactoryStore,
    project_id: str,
    key: str,
    *,
    kind: str,
    entity_number: Any,
    url: str,
    force: bool = False,
) -> str | None:
    """Claim a ticket mapping before creating; returns the claim token.

    Insert-only placeholder wins. Losers wait briefly for the winner's
    ticket_id, then return it via ``_mapped_ticket``; a stale placeholder
    (creator died) is reclaimed with a fresh token. Returns None when
    another creator owns the mapping (caller re-reads the mapping).
    """
    import uuid as _uuid

    token = _uuid.uuid4().hex
    placeholder = {
        "v": 1,
        "state": "claiming",
        "claim_token": token,
        "claimed_at": int(time.time()),
        "kind": kind,
        "entity_number": entity_number,
        "url": url,
    }
    if force:
        # Replacing a mapping whose ticket is gone; caller verified staleness.
        store.put_doc(project_id, TICKET_KIND, key, placeholder)
        return token
    try:
        claimed = store.put_doc(project_id, TICKET_KIND, key, placeholder, insert_only=True)
    except TypeError:  # Minimal store doubles without insert-only support.
        claimed = store.get_doc(project_id, TICKET_KIND, key) is None
        if claimed:
            store.put_doc(project_id, TICKET_KIND, key, placeholder)
    if claimed:
        return token
    for _ in range(50):
        doc = store.get_doc(project_id, TICKET_KIND, key)
        if doc is None:
            if store.put_doc(project_id, TICKET_KIND, key, placeholder, insert_only=True):
                return token
            continue
        payload = doc.payload
        if payload.get("ticket_id"):
            return None
        if payload.get("state") == "claiming" and int(payload.get("claimed_at") or 0) < (
            int(time.time()) - 180
        ):
            captured: dict[str, Any] = {}

            def reclaim(
                current: dict[str, Any], captured: dict[str, Any] = captured
            ) -> dict[str, Any] | None:
                if current.get("ticket_id") or int(current.get("claimed_at") or 0) >= (
                    int(time.time()) - 180
                ):
                    return None
                captured.update(placeholder)
                return placeholder

            if store.update_doc(project_id, TICKET_KIND, key, reclaim) and captured:
                return token
            continue
        time.sleep(0.02)
    return None


def _finish_ticket_mapping(
    store: SqlAlchemyBetaFactoryStore,
    project_id: str,
    key: str,
    token: str,
    mapping: dict[str, Any],
) -> None:
    def finish(current: dict[str, Any]) -> dict[str, Any] | None:
        if current.get("claim_token") != token and current.get("ticket_id"):
            return None
        return {**mapping, "v": 1}

    if not hasattr(store, "update_doc") or not store.update_doc(
        project_id, TICKET_KIND, key, finish
    ):
        store.put_doc(project_id, TICKET_KIND, key, {**mapping, "v": 1})
    if mapping.get("ticket_id"):
        # Reverse index: ticket -> bound GitLab destination
        # with one read instead of scanning mappings.
        store.put_doc(
            project_id,
            channels.INDEX_KIND,
            f"r:{channels._hash(mapping['ticket_id'])}",
            {"v": 1, **mapping},
        )


def _channels_ticket(
    factory: FactoryRuntime,
    project: Project,
    binding: dict[str, Any],
    event: dict[str, Any],
    summaries: list[dict[str, Any]],
) -> str:
    """Deterministic ticket create-or-comment for a live ``do: ticket`` rule."""
    store = factory.beta
    mapped = _mapped_ticket(store, project.id, binding, event)
    if mapped is not None:
        ticket_id = mapped["ticket_id"]
        digest = "; ".join(
            f"{item['type']} !{item['entity_number']}"
            + (f" ({item['url']})" if item.get("url") else "")
            for item in summaries
        )
        appended = factory.tickets.append_event(
            project.id,
            ticket_id,
            kind="comment",
            payload={
                "text": defuse_tags(f"GitLab channel event: {digest}", WRAPPER_TAGS),
                "source": {"gitlab": True, "channels": True},
            },
            actor=EventActor(user_id=project.user_id),
        )
        if appended is not None:
            factory.ticket_events_written(appended)
            return ticket_id
        # Mapped ticket is gone: recreate and remap instead of failing.
    kind = "merge_request" if event["entity_kind"] in ("pipeline", "mr") else event["entity_kind"]
    key = _ticket_key(binding, kind, event["entity_number"])
    # A stale mapping (ticket deleted) is replaced, not claimed over.
    if mapped is not None and hasattr(store, "delete_doc"):
        store.delete_doc(project.id, TICKET_KIND, key)
    token = _claim_ticket_mapping(
        store,
        project.id,
        key,
        kind=kind,
        entity_number=event["entity_number"],
        url=event["url"],
        force=mapped is not None,
    )
    if token is None:
        winner = _mapped_ticket(store, project.id, binding, event)
        if winner is not None and winner.get("ticket_id"):
            return str(winner["ticket_id"])
        raise OmnigentError("Ticket creation in progress", code=ErrorCode.CONFLICT)
    try:
        ticket_id = _create_ticket(factory, project, binding, event)
    except Exception:
        if hasattr(store, "delete_doc"):
            store.delete_doc(project.id, TICKET_KIND, key)
        raise
    _finish_ticket_mapping(
        store,
        project.id,
        key,
        token,
        {
            "ticket_id": ticket_id,
            "kind": kind,
            "entity_number": event["entity_number"],
            "url": event["url"],
            "binding_id": binding.get("_id"),
            "instance_url": binding.get("instance_url"),
            "gitlab_project_id": binding.get("gitlab_project_id"),
            "confidential": bool(event.get("confidential")),
        },
    )
    return ticket_id


RETRYABLE_REASONS = frozenset(
    {"lead_not_started", "runner_offline", "delivery_unavailable", "delivery_refused"}
)


def _act(
    factory: FactoryRuntime,
    project: Project,
    binding: dict[str, Any],
    *,
    rule_name: str,
    action: str,
    instruction: str,
    version: int,
    event: dict[str, Any],
    summaries: list[dict[str, Any]],
    stable_id: str,
    lead_deliver: Any,
) -> dict[str, Any]:
    """Run one live action; outcome carries ``retryable`` when known not acted.

    ``delivery_error`` may have landed (response lost): outcome unknown,
    never retried, so the Lead is not woken twice.
    """
    try:
        if action == "ignore":
            return {"decision": "routed", "reason": "rule_ignore", "action": action}
        if action == "ticket":
            ticket_id = _channels_ticket(factory, project, binding, event, summaries)
            return {
                "decision": "routed",
                "reason": "mode_live",
                "action": action,
                "ticket_id": ticket_id,
            }
        enrichment_note = None
        if event.get("entity_kind") in ("pipeline", "mr"):
            enrichment, token_rejected = gitlab_api.enrich(binding, event)
            if token_rejected:
                _mark_token_needs_repair(factory.beta, project.id, str(binding.get("_id") or ""))
            jobs = (enrichment or {}).get("failed_jobs") or []
            if jobs:
                summaries = [{**item, "failed_jobs": jobs} for item in summaries]
            elif enrichment is None:
                enrichment_note = "unavailable"
        text = channels.lead_message(rule_name, version, summaries, instruction)
        session_id, failure = deliver_to_lead(factory, project, text, stable_id, lead_deliver)
        if failure is not None:
            return {
                "decision": "action_failed",
                "reason": failure,
                "action": action,
                "retryable": failure in RETRYABLE_REASONS,
                "enrichment": enrichment_note,
            }
        return {
            "decision": "routed",
            "reason": "mode_live",
            "action": action,
            "lead_session_id": session_id,
            "enrichment": enrichment_note,
        }
    except Exception:
        _logger.warning("Channels live action failed", exc_info=True)
        return {"decision": "action_failed", "reason": "action_error", "action": action}


def _escalate(
    factory: FactoryRuntime,
    project: Project,
    binding: dict[str, Any],
    event: dict[str, Any],
    *,
    rule_name: str,
    entity_key: str,
    cap: int,
    attempts: list[dict[str, Any]],
) -> dict[str, Any]:
    """Attempt cap reached: human-visible escalation, no further Lead wake.

    Stream row carries the evidence; a mapped ticket gets one deterministic
    comment per cap episode (reset by pipeline success).
    """
    evidence = {"cap": cap, "attempts": attempts, "needs_you": True}
    store = factory.beta
    # Comment first, mark after: marking first made the check below
    # always true, so the comment never posted. A crash between the
    # two may re-comment once; never commenting is worse.
    if not channels.escalated_since_success(store, project.id, rule_name, entity_key):
        mapped = _mapped_ticket(store, project.id, binding, event)
        if mapped is not None:
            lines = [
                f"Channels rule {rule_name} hit its attempt cap ({cap}) for "
                f"{entity_key}; no further Lead wakes until pipeline success.",
                "Attempts:",
            ]
            for attempt in attempts:
                lines.append(
                    f"- run {attempt.get('run_id')} at {attempt.get('commit')}: "
                    f"failed jobs {', '.join(attempt.get('failed_jobs') or []) or 'unknown'}"
                )
            appended = factory.tickets.append_event(
                project.id,
                mapped["ticket_id"],
                kind="comment",
                payload={
                    "text": defuse_tags("\n".join(lines), WRAPPER_TAGS),
                    "source": {"gitlab": True, "channels": "escalation"},
                },
                actor=EventActor(user_id=project.user_id),
                latest_update="Needs you: attempt cap",
            )
            if appended is not None:
                factory.ticket_events_written(appended)
                evidence["ticket_id"] = mapped["ticket_id"]
    channels.mark_escalated(store, project.id, rule_name, entity_key)
    return {"decision": "escalated", "reason": "attempt_cap", "escalation": evidence}


def _revoked(binding: dict[str, Any]) -> bool:
    """Bot token explicitly removed: pending live actions must not act."""
    return binding.get("token_state") == "removed"


def _budget_outcome(
    factory: FactoryRuntime, project: Project, action: str
) -> dict[str, Any] | None:
    """Reserve one daily wake, or the dropped outcome when spent."""
    if action != "lead_forward":
        return None
    cap = channels.budget_wakes_per_day(project)
    if cap is None or channels.reserve_wake(factory.beta, project.id, cap):
        return None
    return {
        "decision": "dropped",
        "reason": "budget_exceeded",
        "escalation": {"cap": cap, "needs_you": True, "budget": True},
    }


def _flush_batch(
    factory: FactoryRuntime,
    project: Project,
    binding: dict[str, Any],
    batch: dict[str, Any],
    lead_deliver: Any,
) -> None:
    # Kill switch: queued work rechecks current config before acting.
    current = channels.current_rule(project, batch.get("event_type") or "")
    latest = batch.get("latest_event") or {}
    if (
        current is None
        or current.mode != "live"
        or _revoked(binding)
        or channels.hard_rule_reason(latest, binding.get("bot_username"))
    ):
        channels.finish_batch(
            factory.beta,
            project.id,
            batch,
            decision="dropped",
            reason="revoked" if _revoked(binding) else "suppressed_by_mode",
        )
        return
    batch = {
        **batch,
        "rule": current.name,
        "do": current.do,
        "action": current.action,
        "max_attempts": current.max_attempts,
    }
    if batch.get("action") == "lead_forward":
        attempts = channels.attempt_history(
            factory.beta, project.id, batch["rule"], batch["entity_key"]
        )
        cap = int(batch.get("max_attempts") or 3)
        if len(attempts) >= cap:
            outcome = _escalate(
                factory,
                project,
                binding,
                batch.get("latest_event") or {},
                rule_name=batch["rule"],
                entity_key=batch["entity_key"],
                cap=cap,
                attempts=attempts,
            )
            channels.finish_batch(factory.beta, project.id, batch, **outcome)
            return
    budget = _budget_outcome(factory, project, batch["action"])
    if budget is not None:
        channels.finish_batch(factory.beta, project.id, batch, **budget)
        return
    outcome = _act(
        factory,
        project,
        binding,
        rule_name=batch["rule"],
        action=batch["action"],
        instruction=batch["do"],
        version=int(batch.get("config_version") or 0),
        event=batch.get("latest_event") or {},
        summaries=batch.get("events") or [],
        stable_id=batch["batch_id"],
        lead_deliver=lead_deliver,
    )
    if outcome.pop("retryable", False):
        if batch["action"] == "lead_forward":
            channels.refund_wake(factory.beta, project.id)
        channels.retry_batch(factory.beta, project.id, batch, outcome["reason"])
        return
    if outcome.get("decision") == "routed" and batch.get("action") == "lead_forward":
        latest = (batch.get("events") or [{}])[-1]
        channels.record_attempt(
            factory.beta,
            project.id,
            batch["rule"],
            batch["entity_key"],
            {
                "at": channels.now_seconds(),
                "run_id": latest.get("run_id"),
                "commit": latest.get("commit"),
                "failed_jobs": latest.get("failed_jobs") or [],
            },
            batch_id=batch.get("batch_id"),
        )
    channels.finish_batch(factory.beta, project.id, batch, **outcome)


def _channels_stage(
    factory: FactoryRuntime,
    project: Project,
    binding_id: str,
    binding: dict[str, Any],
    event: dict[str, Any],
    claim: dict[str, Any],
    lead_deliver: Any,
) -> bool:
    """Gate and act in the worker. True suppresses legacy forwarding.

    Retryable Lead failures reschedule the event; the recorded rule snapshot
    is reused so a config edit mid-retry does not change the action.
    """
    store = factory.beta
    payload = claim["payload"]
    if payload.get("channels_done"):
        return bool(payload.get("suppress_legacy"))
    if payload.get("gate_decision") is None:
        claim = channels.decide_and_record(store, project, binding, event, claim)
        payload = claim["payload"]
    if payload.get("reason") == "duplicate_business_key":
        channels.finish_event(
            store, project.id, claim["key"], channels_done=True, legacy_done=True
        )
        return True
    # Default and saved observe must not create tickets or write to GitLab.
    # Persist suppress_legacy so a retry after channels_done stays suppressed.
    # Bot MR open/reopen may still do tracking-only mapping maintenance.
    bot = binding.get("bot_username")
    tracking_only = bool(
        bot
        and event.get("actor") == bot
        and event.get("entity_kind") == "mr"
        and event.get("action") in ("opened", "reopened")
    )
    if payload.get("reason") == "invalid_config" or (
        payload.get("mode") == "observe" and not tracking_only
    ):
        channels.update_event(
            store,
            project.id,
            claim["key"],
            channels_done=True,
            suppress_legacy=True,
        )
        return True
    if payload.get("mode") == "observe" and tracking_only:
        channels.update_event(
            store,
            project.id,
            claim["key"],
            channels_done=True,
            suppress_legacy=False,
        )
        return False
    if payload.get("mode") != "live" or payload.get("gate_decision") not in ("routed", "batched"):
        # True shadow: configured intake is authoritative, so observe /
        # dropped / coalesced suppress legacy. Tracking-only bot MR opens
        # still run legacy mapping maintenance (not admission), and
        # unconfigured projects keep legacy forwarding entirely.
        suppress = (
            channels.intake_configured(project) or bool(event.get("synthetic_test"))
        ) and not tracking_only
        channels.update_event(
            store, project.id, claim["key"], channels_done=True, suppress_legacy=suppress
        )
        return suppress
    # Kill switch: retrying/queued live work rechecks current config.
    current = channels.current_rule(project, payload["type"])
    if (
        current is None
        or current.mode != "live"
        or _revoked(binding)
        or channels.hard_rule_reason(event, binding.get("bot_username"))
    ):
        channels.finish_event(
            store,
            project.id,
            claim["key"],
            decision="dropped",
            reason="revoked" if _revoked(binding) else "suppressed_by_mode",
            channels_done=True,
            legacy_done=True,
            suppress_legacy=True,
            expect_token=payload.get("claim_token"),
        )
        return True
    rule = channels.Rule(
        event_type=payload["type"],
        name=current.name,
        mode="live",
        when=None,
        do=current.do,
        batch_window=payload.get("rule_batch_window"),
        batch_max=payload.get("rule_batch_max") or channels.BATCH_MAX_DEFAULT,
        max_attempts=current.max_attempts,
    )
    if rule.batch_window is not None and not payload.get("batch_id"):
        batch = channels.join_batch(store, project, binding_id, rule, event, claim)
        if batch is None:
            # A flush held the batch past the join wait: known not acted,
            # so retry into the next batch instead of dropping acked work.
            channels.schedule_retry(
                store,
                project.id,
                claim["key"],
                payload,
                "batch_join_retry",
                expect_token=claim["payload"].get("claim_token"),
            )
            return True
        channels.update_event(
            store,
            project.id,
            claim["key"],
            channels_done=True,
            suppress_legacy=True,
            state="batched",
            decision="batched",
        )
        claimed = channels.claim_batch_flush(store, project.id, batch["key"])
        if claimed is not None:
            _flush_batch(factory, project, binding, claimed, lead_deliver)
        return True
    if rule.action == "lead_forward":
        attempts = channels.attempt_history(
            store,
            project.id,
            rule.name,
            claim["entity_key"] or payload.get("entity_key") or "",
        )
        if len(attempts) >= rule.max_attempts:
            outcome = _escalate(
                factory,
                project,
                binding,
                event,
                rule_name=rule.name,
                entity_key=claim["entity_key"] or payload.get("entity_key") or "",
                cap=rule.max_attempts,
                attempts=attempts,
            )
            channels.finish_event(
                store,
                project.id,
                claim["key"],
                channels_done=True,
                legacy_done=True,
                suppress_legacy=True,
                **outcome,
            )
            return True
    budget = _budget_outcome(factory, project, rule.action)
    if budget is not None:
        channels.finish_event(
            store,
            project.id,
            claim["key"],
            channels_done=True,
            legacy_done=True,
            suppress_legacy=True,
            **budget,
        )
        return True
    outcome = _act(
        factory,
        project,
        binding,
        rule_name=rule.name,
        action=rule.action,
        instruction=rule.do,
        version=int(payload.get("config_version") or 0),
        event=event,
        summaries=[channels.event_summary(event, payload["type"])],
        stable_id=claim["key"],
        lead_deliver=lead_deliver,
    )
    if outcome.pop("retryable", False):
        if rule.action == "lead_forward":
            channels.refund_wake(store, project.id)
        channels.schedule_retry(
            store,
            project.id,
            claim["key"],
            payload,
            outcome["reason"],
            expect_token=payload.get("claim_token"),
        )
        return True
    if outcome.get("decision") == "routed" and rule.action == "lead_forward":
        summary = channels.event_summary(event, payload["type"])
        channels.record_attempt(
            store,
            project.id,
            rule.name,
            claim["entity_key"] or payload.get("entity_key") or "",
            {
                "at": channels.now_seconds(),
                "run_id": summary.get("run_id"),
                "commit": summary.get("commit"),
                "failed_jobs": summary.get("failed_jobs") or [],
            },
        )
    channels.finish_event(
        store,
        project.id,
        claim["key"],
        channels_done=True,
        legacy_done=True,
        suppress_legacy=True,
        **outcome,
    )
    return True


class _LeadUnavailable(Exception):
    """Legacy forwarding cannot run yet; retry the whole event later."""


def _legacy_stage(
    factory: FactoryRuntime,
    project: Project,
    binding_id: str,
    binding: dict[str, Any],
    event: dict[str, Any],
    delivery_id: str,
) -> dict[str, Any]:
    """Legacy GitLab forwarding, in the worker. Raises _LeadUnavailable."""
    store = factory.beta
    mapped = _mapped_ticket(store, project.id, binding, event)
    if event["confidential"]:
        record(store, project.id, "delivery_skipped", binding_id=binding_id, reason="confidential")
        return {"status": "skipped", "reason": "confidential"}
    bot = binding.get("bot_username")
    tracking_only = bool(
        bot
        and event["actor"] == bot
        and event["entity_kind"] == "mr"
        and event["action"] in ("opened", "reopened")
    )
    if bot and event["actor"] == bot and event["entity_kind"] != "pipeline" and not tracking_only:
        return {"status": "ignored", "reason": "bot event"}
    if event["entity_kind"] == "pipeline" and not event["tracked"]:
        return {"status": "ignored", "reason": "untracked MR"}
    if tracking_only and event["tracked"]:
        key = _ticket_key(binding, "merge_request", event["entity_number"])
        updated = store.update_doc(
            project.id,
            TICKET_KIND,
            key,
            lambda current: {**current, "url": event["url"], "title": event["title"][:200]},
        )
        if not updated and mapped is not None:
            store.put_doc(
                project.id,
                TICKET_KIND,
                key,
                {
                    "v": 1,
                    "ticket_id": mapped["ticket_id"],
                    "kind": "merge_request",
                    "entity_number": event["entity_number"],
                    "url": event["url"],
                    "title": event["title"][:200],
                },
            )
        return {"status": "ignored", "reason": "already tracked"}
    if not tracking_only:
        policy = {**DEFAULT_POLICY, **(binding.get("policy") or {})}
        if not _toggle_allows(policy, event):
            return {"status": "ignored", "reason": "toggle off"}
        expression = binding.get("cel_filter")
        if expression and not _cel_allows(
            expression, {key: event[key] for key in _sample_event()}
        ):
            return {"status": "ignored", "reason": "CEL filter"}
    # Lead down never holds the webhook: the event is already acked and
    # durable, so retry from the queue instead of refusing the delivery.
    if not tracking_only and not lead_available(factory, project):
        record(store, project.id, "forwarding_deferred", binding_id=binding_id)
        raise _LeadUnavailable
    dedup_key = _hash_key(binding_id, delivery_id)
    if not store.put_doc(
        project.id,
        DELIVERY_KIND,
        dedup_key,
        {"v": 1, "binding_id": binding_id, "kind": event["entity_kind"], "at": int(time.time())},
        insert_only=True,
    ):
        return {"status": "duplicate"}
    enrichment, token_rejected = gitlab_api.enrich(binding, event)
    if token_rejected:
        _mark_token_needs_repair(store, project.id, binding_id)
    ticket_id = mapped.get("ticket_id") if mapped else None
    created = False
    if (
        ticket_id is None
        and event["entity_kind"] in ("issue", "mr")
        and event["action"] in ("opened", "reopened")
    ):
        kind = "merge_request" if event["entity_kind"] == "mr" else "issue"
        key = _ticket_key(binding, kind, event["entity_number"])
        token = _claim_ticket_mapping(
            store,
            project.id,
            key,
            kind=event["entity_kind"],
            entity_number=event["entity_number"],
            url=event["url"],
        )
        if token is None:
            winner = _mapped_ticket(store, project.id, binding, event)
            ticket_id = winner.get("ticket_id") if winner else None
        else:
            try:
                ticket_id = _create_ticket(factory, project, binding, event, enrichment)
            except Exception:
                store.delete_doc(project.id, TICKET_KIND, key)
                raise
            created = True
            _finish_ticket_mapping(
                store,
                project.id,
                key,
                token,
                {
                    "ticket_id": ticket_id,
                    "kind": event["entity_kind"],
                    "entity_number": event["entity_number"],
                    "url": event["url"],
                    "ci_state": None,
                    "binding_id": binding.get("_id") or binding_id,
                    "instance_url": binding.get("instance_url"),
                    "gitlab_project_id": binding.get("gitlab_project_id"),
                    "confidential": bool(event.get("confidential")),
                },
            )
    if ticket_id is not None and not created:
        _append_update(factory, project, ticket_id, event)
    if ticket_id is not None and event["entity_kind"] == "pipeline":
        _record_ci_state(store, project.id, binding, event, ticket_id)
        _outbound_ci(store, project, binding_id, binding, event, ticket_id, enrichment)
    record(
        store,
        project.id,
        "delivery_processed",
        binding_id=binding_id,
        kind=event["entity_kind"],
        event_action=event["action"],
        ticket_id=ticket_id,
        created=created,
        tracking_only=tracking_only,
    )
    return {
        "status": "processed",
        "ticket_id": ticket_id,
        "created": created,
        "tracking_only": tracking_only,
    }


def process_event(
    factory: FactoryRuntime,
    project: Project,
    payload: dict[str, Any],
    binding_for: Any,
    lead_deliver: Any,
) -> None:
    """Process one claimed pending event: Channels stage, then legacy."""
    store = factory.beta
    binding_id = payload.get("binding_id") or ""
    key = payload.get("key") or channels._event_key(
        binding_id, payload.get("source") or "gitlab", payload["external_id"]
    )
    event = dict(payload.get("pending_event") or {})
    try:
        binding = {**binding_for(binding_id), "_id": binding_id}
    except Exception:  # noqa: BLE001 - link gone; row must not retry forever.
        channels.finish_event(
            store,
            project.id,
            key,
            decision="action_failed",
            reason="binding_gone",
            channels_done=True,
            legacy_done=True,
        )
        return
    mapped = _mapped_ticket(store, project.id, binding, event)
    event["tracked"] = mapped is not None
    claim = {"key": key, "payload": payload, "entity_key": payload.get("entity_key")}
    # A stale processing claim whose live action may already have landed is
    # never re-acted: outcome unknown beats a duplicate Lead wake.
    if (
        payload.get("stale_reclaim")
        and not payload.get("channels_done")
        and payload.get("gate_decision") in ("routed", "batched")
        and not payload.get("batch_id")
    ):
        channels.finish_event(
            store,
            project.id,
            key,
            decision="action_failed",
            reason="outcome_unknown",
            channels_done=True,
            legacy_done=True,
        )
        return
    try:
        suppress = _channels_stage(
            factory, project, binding_id, binding, event, claim, lead_deliver
        )
    except Exception:
        _logger.warning("Channels stage failed", exc_info=True)
        channels.finish_event(
            store,
            project.id,
            key,
            decision="action_failed",
            reason="action_error",
            channels_done=True,
            legacy_done=True,
        )
        return
    # Re-read: the stage may have rescheduled (retrying) or finished the row.
    current = store.get_doc(project.id, channels.EVENT_KIND, key)
    current_payload = current.payload if current is not None else {}
    if current_payload.get("state") in ("retrying", "failed", "done", "batched"):
        return
    if suppress:
        channels.finish_event(store, project.id, key, channels_done=True, legacy_done=True)
        return
    try:
        _legacy_stage(factory, project, binding_id, binding, event, payload["delivery_id"])
    except _LeadUnavailable:
        channels.schedule_retry(store, project.id, key, payload, "lead_not_started")
        return
    except Exception:
        _logger.warning("Legacy GitLab forwarding failed", exc_info=True)
        channels.finish_event(
            store,
            project.id,
            key,
            decision="action_failed",
            reason="legacy_error",
            channels_done=True,
            legacy_done=True,
        )
        return
    channels.finish_event(
        store,
        project.id,
        key,
        decision=current_payload.get("gate_decision") or current_payload.get("decision"),
        channels_done=True,
        legacy_done=True,
    )


def drain_project(
    factory: FactoryRuntime,
    project: Project,
    binding_for: Any,
    lead_deliver: Any = None,
) -> int:
    """Drain due pending events (oldest first) and due batches for a project.

    Explicit and synchronous so tests drive it with an injected clock;
    the background worker calls this on a tick. Returns events processed.
    """
    store = factory.beta
    channels.ensure_index(store, project.id)
    processed = 0
    for item in channels.due_events(store, project.id):
        claimed = channels.claim_processing(
            store,
            project.id,
            item["key"],
        )
        if claimed is None:
            continue
        process_event(factory, project, claimed, binding_for, lead_deliver)
        processed += 1
    for batch in channels.pending_batches(store, project.id):
        claimed_batch = channels.claim_batch_flush(store, project.id, batch["key"])
        if claimed_batch is None:
            continue
        if claimed_batch.get("reclaimed"):
            channels._settle_reclaimed_batch(store, project.id, claimed_batch)
            continue
        try:
            binding = {
                **binding_for(claimed_batch.get("binding_id") or ""),
                "_id": claimed_batch.get("binding_id"),
            }
        except Exception:  # noqa: BLE001 - link gone; batch must not retry forever.
            channels.finish_batch(
                store, project.id, claimed_batch, decision="action_failed", reason="binding_gone"
            )
            continue
        _flush_batch(factory, project, binding, claimed_batch, lead_deliver)
    return processed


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


def _append_update(
    factory: FactoryRuntime, project: Project, ticket_id: str, event: dict[str, Any]
) -> None:
    if event["entity_kind"] == "pipeline":
        text = (
            f"GitLab pipeline {event.get('status')} for MR !{event['entity_number']}"
            + (
                f"; failed jobs: {', '.join(event.get('failed_jobs') or [])}"
                if event.get("failed_jobs")
                else ""
            )
            + f" ({event['url']})"
        )
        latest = "CI red" if event.get("status") == "failed" else "CI green"
    elif event["entity_kind"] == "note":
        text = f"GitLab note by {event['actor']}: {event['body'][:2000]}"
        latest = None
    else:
        text = (
            f"GitLab {event['entity_kind']} !{event['entity_number']} {event['action']} "
            f"by {event['actor']} ({event['url']})"
        )
        latest = None
    appended = factory.tickets.append_event(
        project.id,
        ticket_id,
        kind="comment",
        payload={"text": defuse_tags(text, WRAPPER_TAGS), "source": {"gitlab": True}},
        actor=EventActor(user_id=project.user_id),
        latest_update=latest,
    )
    if appended is not None:
        factory.ticket_events_written(appended)


def _record_ci_state(
    store: SqlAlchemyBetaFactoryStore,
    project_id: str,
    binding: dict[str, Any],
    event: dict[str, Any],
    ticket_id: str,
) -> None:
    """CI state as server state on the mapping, independent of the wake."""
    state = "red" if event.get("status") == "failed" else "green"
    key = _ticket_key(binding, "merge_request", event["entity_number"])

    def change(payload: dict[str, Any]) -> dict[str, Any]:
        return {**payload, "ci_state": state, "ci_sha": event.get("commit")}

    if not store.update_doc(project_id, TICKET_KIND, key, change):
        store.put_doc(
            project_id,
            TICKET_KIND,
            key,
            {
                "v": 1,
                "ticket_id": ticket_id,
                "kind": "merge_request",
                "entity_number": event["entity_number"],
                "url": event["url"],
                "ci_state": state,
                "ci_sha": event.get("commit"),
            },
        )
    if event.get("commit"):
        store.put_doc(
            project_id,
            TICKET_KIND,
            _hash_key(
                binding["instance_url"], binding["gitlab_project_id"], "sha", event["commit"]
            ),
            {
                "v": 1,
                "ticket_id": ticket_id,
                "kind": "merge_request",
                "entity_number": event["entity_number"],
                "url": event["url"],
                "ci_state": state,
            },
        )


def _mark_token_needs_repair(
    store: SqlAlchemyBetaFactoryStore, project_id: str, binding_id: str
) -> None:
    """Surface a rejected/expired service token as needs-repair on the link."""
    store.update_claim_metadata(
        project_id,
        "gitlab_binding",
        binding_id,
        {"state": "needs_repair", "token_state": "needs_repair"},
        claim_kind="gitlab_project",
    )
    record(store, project_id, "token_needs_repair", binding_id=binding_id)


def _outbound_ci(
    store: SqlAlchemyBetaFactoryStore,
    project: Project,
    binding_id: str,
    binding: dict[str, Any],
    event: dict[str, Any],
    ticket_id: str,
    enrichment: dict[str, Any] | None,
) -> None:
    """Comment and label the MR as the service account; never fail delivery.

    Each action is reserved in the outbound ledger first, so a redelivered
    webhook or a retry never double-posts, and an unknown outcome is
    recorded unconfirmed rather than retried. The bot's own resulting
    note/label events are ignored inbound by the bot hard rule.
    """
    if not binding.get("service_token") or gitlab_api.token_expired(binding):
        if binding.get("service_token"):
            _mark_token_needs_repair(store, project.id, binding_id)
        return
    failed = event.get("status") == "failed"
    jobs = (enrichment or {}).get("failed_jobs") or event.get("failed_jobs") or []
    body = (
        "Factory: CI is red for this merge request"
        + (f" (failed jobs: {', '.join(jobs)})" if jobs else "")
        + f". Tracked on Factory ticket {ticket_id}; the assigned role has been woken."
        if failed
        else f"Factory: CI is green again. Tracked on Factory ticket {ticket_id}."
    )
    actions = [
        (
            "comment",
            lambda: gitlab_api.post_comment(
                binding, "merge_request", event["entity_number"], body
            ),
        ),
        (
            "label",
            lambda: gitlab_api.set_labels(
                binding,
                "merge_request",
                event["entity_number"],
                add="factory::ci-red" if failed else None,
                remove=None if failed else "factory::ci-red",
            ),
        ),
    ]
    for action, call in actions:
        action_id = gitlab_api.outbound_id(
            binding_id,
            "merge_request",
            event["entity_number"],
            action,
            event.get("status"),
            event.get("commit"),
        )
        digest = gitlab_api.outbound_id(action, body if action == "comment" else "factory::ci-red")
        reservation = gitlab_api.reserve_outbound(
            store,
            project.id,
            action_id,
            digest,
            f"{binding_id}:merge_request:{event['entity_number']}",
        )
        if reservation.status != "reserved":
            record(
                store,
                project.id,
                "outbound_skipped",
                binding_id=binding_id,
                reason=reservation.status,
                ticket_id=ticket_id,
            )
            continue
        result = call()
        outcome = "posted" if result.ok else "unconfirmed" if result.unconfirmed else "failed"
        gitlab_api.record_outbound_outcome(store, project.id, action_id, outcome)
        record(
            store,
            project.id,
            "outbound_" + outcome,
            binding_id=binding_id,
            reason=action,
            ticket_id=ticket_id,
        )
        if result.token_rejected:
            _mark_token_needs_repair(store, project.id, binding_id)
            return
