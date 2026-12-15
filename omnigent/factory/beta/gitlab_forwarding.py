"""Deterministic GitLab webhook forwarding into Factory tickets.

Events are mapped by rule, never by a model: hard rules first (confidential
issues skipped, the bot's own notes and labels ignored, a bot-opened MR
tracked without forwarding), then the link's event
toggles, then the owner's optional CEL filter. A delivery that would forward
to the Lead is refused, audited and before anything is saved, while the Lead
cannot take input, so GitLab's webhook retry redelivers it instead of the
event being accepted and lost.
"""

from __future__ import annotations

import hashlib
import hmac
import logging
import time
from typing import TYPE_CHECKING, Any

from omnigent.errors import ErrorCode, OmnigentError
from omnigent.factory.beta import gitlab_api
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

_MR_LIFECYCLE_ACTIONS = {"open", "reopen", "merge", "close"}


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


def verify_delivery(secret: str, headers: Any, body: bytes) -> bool:
    """Whether a delivery proves it came from GitLab with the link's secret.

    Prefers the Standard Webhooks signing headers GitLab's signing token
    sends; falls back to the plain secret-token header.
    """
    signature = headers.get("webhook-signature")
    if signature:
        message_id = headers.get("webhook-id") or ""
        timestamp = headers.get("webhook-timestamp") or ""
        try:
            age = abs(time.time() - int(timestamp))
        except ValueError:
            return False
        if age > 300:
            return False
        signed = f"{message_id}.{timestamp}.".encode() + body
        expected = hmac.new(secret.encode(), signed, hashlib.sha256).hexdigest()
        candidates = [part.split(",", 1)[-1] for part in signature.split()]
        return any(hmac.compare_digest(expected, candidate) for candidate in candidates)
    token = headers.get("x-gitlab-token") or ""
    return bool(token) and hmac.compare_digest(secret, token)


def validate_cel_filter(expression: str) -> str | None:
    """An error message when *expression* is not a usable CEL filter, else None."""
    if len(expression) > 4096:
        return "The CEL filter is too long"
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
        "kind": "issue",
        "action": "open",
        "labels": [],
        "branch": "",
        "draft": False,
        "author": "",
        "tracked": False,
        "confidential": False,
    }


def _cel_allows(expression: str, event: dict[str, Any]) -> bool:
    """Evaluate the owner's CEL filter; any failure fails closed."""
    try:
        import celpy
        from celpy import Environment

        environment = Environment()
        runner = environment.program(environment.compile(expression))
        return bool(runner.evaluate({"event": celpy.json_to_cel(event)}))
    except Exception:  # noqa: BLE001 - a broken filter forwards nothing.
        _logger.warning("GitLab CEL filter failed to evaluate; event dropped")
        return False


def normalize(payload: dict[str, Any]) -> dict[str, Any] | None:
    """The deterministic event a GitLab payload describes, or None to ignore it."""
    kind = payload.get("object_kind")
    attrs = payload.get("object_attributes") or {}
    user = payload.get("user") or {}
    labels = [
        label.get("title")
        for label in payload.get("labels") or []
        if isinstance(label, dict) and isinstance(label.get("title"), str)
    ]
    event: dict[str, Any] = {
        "kind": kind,
        "action": attrs.get("action") or "",
        "labels": labels,
        "branch": attrs.get("target_branch") or attrs.get("ref") or "",
        "draft": bool(attrs.get("draft") or attrs.get("work_in_progress")),
        "author": user.get("username") or "",
        "tracked": False,
        "confidential": bool(attrs.get("confidential")),
        "iid": attrs.get("iid"),
        "title": attrs.get("title") or "",
        "description": attrs.get("description") or "",
        "url": attrs.get("url") or "",
        "state": attrs.get("state") or "",
        "sha": attrs.get("sha") or (payload.get("commit") or {}).get("id") or "",
    }
    if kind == "pipeline":
        merge_request = payload.get("merge_request") or {}
        event["iid"] = merge_request.get("iid")
        event["title"] = merge_request.get("title") or event["title"]
        event["url"] = merge_request.get("url") or event["url"]
        event["status"] = attrs.get("status") or ""
        event["failed_jobs"] = [
            build.get("name")
            for build in payload.get("builds") or []
            if isinstance(build, dict) and build.get("status") == "failed"
        ]
    if kind not in ("issue", "merge_request", "pipeline", "note"):
        return None
    return event


def _toggle_allows(policy: dict[str, Any], event: dict[str, Any]) -> bool:
    kind, action = event["kind"], event["action"]
    if kind == "issue":
        return bool(policy.get("issue_opened", True)) and action in ("open", "reopen", "close")
    if kind == "merge_request":
        if action in _MR_LIFECYCLE_ACTIONS:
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
    kinds = ("merge_request", "issue") if event["kind"] == "pipeline" else (event["kind"],)
    for kind in kinds:
        if event.get("iid") is None:
            continue
        doc = store.get_doc(project_id, TICKET_KIND, _ticket_key(binding, kind, event["iid"]))
        if doc is not None and doc.payload.get("v") == 1:
            return doc.payload
    if event["kind"] == "pipeline" and event.get("sha"):
        doc = store.get_doc(
            project_id,
            TICKET_KIND,
            _hash_key(binding["instance_url"], binding["gitlab_project_id"], "sha", event["sha"]),
        )
        if doc is not None and doc.payload.get("v") == 1:
            return doc.payload
    return None


def _create_ticket(
    factory: FactoryRuntime,
    project: Project,
    binding: dict[str, Any],
    event: dict[str, Any],
    enrichment: dict[str, Any] | None = None,
) -> str:
    label = "merge request" if event["kind"] == "merge_request" else "issue"
    title = defuse_tags(f"GitLab {label} !{event['iid']}: {event['title']}"[:200], WRAPPER_TAGS)
    description = fenced_data(
        "GITLAB_EVENT",
        f"From GitLab {label} {event['url']} by {event['author']}",
        event["description"][:8000]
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
        labels=[{"key": "gitlab", "value": name} for name in event["labels"][:20]],
        payload={
            "source": {
                "gitlab": {
                    "instance_url": binding["instance_url"],
                    "project_id": binding["gitlab_project_id"],
                    "kind": event["kind"],
                    "iid": event["iid"],
                    "url": event["url"],
                    "author": event["author"],
                }
            }
        },
    )
    factory.ticket_events_written(ticket)
    return ticket.id


def handle_delivery(
    factory: FactoryRuntime,
    project: Project,
    binding_id: str,
    binding: dict[str, Any],
    payload: dict[str, Any],
    delivery_id: str,
) -> dict[str, Any]:
    """Process one verified delivery. Refusals save nothing, so retries work."""
    store = factory.beta
    event = normalize(payload)
    if event is None:
        return {"object": "gitlab_delivery", "status": "ignored", "reason": "unsupported event"}
    # Hard rules the CEL filter cannot override.
    if event["confidential"]:
        record(store, project.id, "delivery_skipped", binding_id=binding_id, reason="confidential")
        return {"object": "gitlab_delivery", "status": "skipped", "reason": "confidential"}
    bot = binding.get("bot_username")
    # A bot-opened MR is tracked, not forwarded: the mapping must exist so
    # later pipeline events match, but it is not a person asking for work.
    tracking_only = bool(
        bot
        and event["author"] == bot
        and event["kind"] == "merge_request"
        and event["action"] in ("open", "reopen")
    )
    if bot and event["author"] == bot and event["kind"] != "pipeline" and not tracking_only:
        return {"object": "gitlab_delivery", "status": "ignored", "reason": "bot event"}

    mapped = _mapped_ticket(store, project.id, binding, event)
    event["tracked"] = mapped is not None
    if event["kind"] == "pipeline" and not event["tracked"]:
        return {"object": "gitlab_delivery", "status": "ignored", "reason": "untracked MR"}
    if tracking_only and event["tracked"]:
        return {"object": "gitlab_delivery", "status": "ignored", "reason": "already tracked"}

    if not tracking_only:
        policy = {**DEFAULT_POLICY, **(binding.get("policy") or {})}
        if not _toggle_allows(policy, event):
            return {"object": "gitlab_delivery", "status": "ignored", "reason": "toggle off"}
        expression = binding.get("cel_filter")
        if expression and not _cel_allows(
            expression, {key: event[key] for key in _sample_event()}
        ):
            return {"object": "gitlab_delivery", "status": "ignored", "reason": "CEL filter"}

    # Refuse before saving anything while the Lead cannot take input, so
    # GitLab's retry redelivers instead of the event being lost. Tracking a
    # bot MR forwards nothing, so it never waits on the Lead.
    if not tracking_only and not lead_available(factory, project):
        record(
            store,
            project.id,
            "forwarding_refused",
            binding_id=binding_id,
            code=ErrorCode.FACTORY_ROUTER_UNAVAILABLE,
        )
        raise OmnigentError(
            "The project Lead cannot take input now; retry the delivery",
            code=ErrorCode.FACTORY_ROUTER_UNAVAILABLE,
        )

    dedup_key = _hash_key(binding_id, delivery_id)
    if not store.put_doc(
        project.id,
        DELIVERY_KIND,
        dedup_key,
        {"v": 1, "binding_id": binding_id, "kind": event["kind"], "at": int(time.time())},
        insert_only=True,
    ):
        return {"object": "gitlab_delivery", "status": "duplicate"}

    enrichment, token_rejected = gitlab_api.enrich(binding, event)
    if token_rejected:
        _mark_token_needs_repair(store, project.id, binding_id)
    ticket_id = mapped.get("ticket_id") if mapped else None
    created = False
    if (
        ticket_id is None
        and event["kind"] in ("issue", "merge_request")
        and event["action"]
        in (
            "open",
            "reopen",
        )
    ):
        ticket_id = _create_ticket(factory, project, binding, event, enrichment)
        created = True
        store.put_doc(
            project.id,
            TICKET_KIND,
            _ticket_key(binding, event["kind"], event["iid"]),
            {
                "v": 1,
                "ticket_id": ticket_id,
                "kind": event["kind"],
                "iid": event["iid"],
                "url": event["url"],
                "ci_state": None,
            },
        )
    if ticket_id is not None and not created:
        _append_update(factory, project, ticket_id, event)
    if ticket_id is not None and event["kind"] == "pipeline":
        _record_ci_state(store, project.id, binding, event, ticket_id)
        _outbound_ci(store, project, binding_id, binding, event, ticket_id, enrichment)

    record(
        store,
        project.id,
        "delivery_processed",
        binding_id=binding_id,
        kind=event["kind"],
        event_action=event["action"],
        ticket_id=ticket_id,
        created=created,
        tracking_only=tracking_only,
    )
    return {
        "object": "gitlab_delivery",
        "status": "processed",
        "ticket_id": ticket_id,
        "created": created,
        "tracking_only": tracking_only,
    }


def _append_update(
    factory: FactoryRuntime, project: Project, ticket_id: str, event: dict[str, Any]
) -> None:
    if event["kind"] == "pipeline":
        text = (
            f"GitLab pipeline {event.get('status')} for MR !{event['iid']}"
            + (
                f"; failed jobs: {', '.join(event.get('failed_jobs') or [])}"
                if event.get("failed_jobs")
                else ""
            )
            + f" ({event['url']})"
        )
        latest = "CI red" if event.get("status") == "failed" else "CI green"
    elif event["kind"] == "note":
        text = f"GitLab note by {event['author']}: {event['description'][:2000]}"
        latest = None
    else:
        text = (
            f"GitLab {event['kind']} !{event['iid']} {event['action']} "
            f"by {event['author']} ({event['url']})"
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
    key = _ticket_key(binding, "merge_request", event["iid"])

    def change(payload: dict[str, Any]) -> dict[str, Any]:
        return {**payload, "ci_state": state, "ci_sha": event.get("sha")}

    if not store.update_doc(project_id, TICKET_KIND, key, change):
        store.put_doc(
            project_id,
            TICKET_KIND,
            key,
            {
                "v": 1,
                "ticket_id": ticket_id,
                "kind": "merge_request",
                "iid": event["iid"],
                "url": event["url"],
                "ci_state": state,
                "ci_sha": event.get("sha"),
            },
        )
    if event.get("sha"):
        store.put_doc(
            project_id,
            TICKET_KIND,
            _hash_key(binding["instance_url"], binding["gitlab_project_id"], "sha", event["sha"]),
            {
                "v": 1,
                "ticket_id": ticket_id,
                "kind": "merge_request",
                "iid": event["iid"],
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
            lambda: gitlab_api.post_comment(binding, "merge_request", event["iid"], body),
        ),
        (
            "label",
            lambda: gitlab_api.set_labels(
                binding,
                "merge_request",
                event["iid"],
                add="factory::ci-red" if failed else None,
                remove=None if failed else "factory::ci-red",
            ),
        ),
    ]
    for action, call in actions:
        action_id = gitlab_api.outbound_id(
            binding_id,
            "merge_request",
            event["iid"],
            action,
            event.get("status"),
            event.get("sha"),
        )
        digest = gitlab_api.outbound_id(action, body if action == "comment" else "factory::ci-red")
        reservation = gitlab_api.reserve_outbound(
            store,
            project.id,
            action_id,
            digest,
            f"{binding_id}:merge_request:{event['iid']}",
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
