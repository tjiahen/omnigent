"""Channels intake: gate decisions, event stream and live acting.

Anti-corruption layer: source presets translate external payloads into
Factory events (``pipeline_failed``, ``mr``, ``failed_jobs``) at the border;
rules, CEL, the Lead envelope and tickets only see Factory language.
Deliveries are durably recorded as pending and acked fast; a worker drains
the queue (gate, act, legacy forwarding), retrying known-not-acted failures
with backoff. Observe rules only record the decision. A live rule that
passes the gate acts exactly once, optionally batched per rule + entity;
acting suppresses legacy forwarding for that event.
"""

# No future annotations: FastAPI reads the dependency annotations.
import asyncio
import hashlib
import logging
import re
import time
from dataclasses import dataclass
from typing import Annotated, Any

import yaml
from fastapi import APIRouter, Depends, Query, Request
from pydantic import BaseModel, ConfigDict

from omnigent.errors import ErrorCode, OmnigentError
from omnigent.factory.beta.routes import BetaCaller, BetaGate
from omnigent.factory.beta.store import PAGE_MAX
from omnigent.factory.instructions import WRAPPER_TAGS, defuse_tags, fenced_data
from omnigent.factory.project_settings import factory_settings
from omnigent.server.auth import LEVEL_MANAGE

_logger = logging.getLogger(__name__)

SETTING_KEY = "channel_intake"
EVENT_KIND = "channel_event"
BATCH_KIND = "channel_batch"
BUILT_IN_ACTIONS = frozenset({"ticket", "lead", "ignore"})
RULE_KEYS = frozenset({"name", "mode", "when", "do", "batch", "max_attempts"})
MAX_YAML_BYTES = 16_000
STREAM_SCAN_MAX = 1_000
BATCH_WINDOW_MIN, BATCH_WINDOW_MAX = 10, 86_400
BATCH_MAX_MIN, BATCH_MAX_MAX, BATCH_MAX_DEFAULT = 1, 100, 20
RETRY_DELAYS = (30, 120, 600, 1800)
MAX_ATTEMPTS = 5
STALE_PROCESSING_SECONDS = 180
# Projects with pending work this process has seen; the worker drains these.
# Pending rows are durable, so a restart re-registers on the next delivery
# or stream read for that project.
_registered_projects: set[str] = set()


def register_project(project_id: str) -> None:
    _registered_projects.add(project_id)


def registered_projects() -> list[str]:
    return sorted(_registered_projects)


def now_seconds() -> int:
    """Clock for batch windows; tests monkeypatch this, never sleep."""
    return int(time.time())


DEFAULT_YAML = """\
# Common case is two lines; name/mode/when/batch are optional knobs.
#   pipeline_failed:
#     do: Keep factory MRs green. Human merges.
# Defaults: mode observe, no when = always, no batch = immediate.
# Event context is attached automatically; do: has no templating.
version: 1
intake:
  gitlab:
    pipeline_failed:
      name: factory-ci
      mode: observe
      when: "mr.tracked && !mr.draft"
      do: |
        Keep factory MRs green. Fix within mandate, human merges.
    issue_opened:
      mode: observe
      when: "'factory' in issue.labels"
      do: ticket
"""


@dataclass(frozen=True)
class Rule:
    event_type: str
    name: str
    mode: str
    when: str | None
    do: str
    batch_window: int | None = None
    batch_max: int = BATCH_MAX_DEFAULT
    max_attempts: int = 3

    @property
    def action(self) -> str:
        return {"ticket": "ticket", "ignore": "ignore"}.get(self.do, "lead_forward")


def _parse_batch(event_type: str, raw: object, text: str = "") -> tuple[int | None, int]:
    """Batch window seconds and max from ``batch: 5m`` or a mapping."""
    if raw is None:
        return None, BATCH_MAX_DEFAULT
    window: object = raw
    maximum: object = BATCH_MAX_DEFAULT
    if isinstance(raw, dict):
        unknown = set(raw) - {"window", "max"}
        if unknown:
            raise _unknown(text, f"Rule {event_type} batch", unknown)
        window, maximum = raw.get("window"), raw.get("max", BATCH_MAX_DEFAULT)
    match = re.fullmatch(r"(\d+)(s|m|h)", window) if isinstance(window, str) else None
    if match is None:
        raise ValueError(f"Rule {event_type}: batch window must look like 30s, 5m or 1h")
    seconds = int(match.group(1)) * {"s": 1, "m": 60, "h": 3600}[match.group(2)]
    if not BATCH_WINDOW_MIN <= seconds <= BATCH_WINDOW_MAX:
        raise ValueError(f"Rule {event_type}: batch window must be 10s to 24h")
    if type(maximum) is not int or not BATCH_MAX_MIN <= maximum <= BATCH_MAX_MAX:
        raise ValueError(f"Rule {event_type}: batch max must be 1 to 100")
    return seconds, maximum


def _sample_context() -> dict[str, Any]:
    return {
        "event": {"type": "pipeline_failed", "source": "gitlab"},
        "actor": {"username": "", "is_bot": False},
        "mr": {"number": 0, "tracked": False, "draft": False, "labels": []},
        "issue": {"number": 0, "labels": [], "confidential": False},
        "pipeline": {"ref": "", "status": ""},
    }


def _cel_compile(expression: str) -> Any:
    from celpy import Environment

    environment = Environment()
    return environment.program(environment.compile(expression))


def _cel_evaluate(expression: str, context: dict[str, Any]) -> bool:
    """CEL result; raises on any compile/eval failure so callers fail closed."""
    import celpy
    from celpy.celtypes import BoolType

    result = _cel_compile(expression).evaluate(
        {key: celpy.json_to_cel(value) for key, value in context.items()}
    )
    if not isinstance(result, BoolType):
        raise ValueError("CEL must return true or false")
    return bool(result)


CEL_FIELDS = {
    "event": {"type", "source"},
    "actor": {"username", "is_bot"},
    "mr": {"number", "tracked", "draft", "labels"},
    "issue": {"number", "labels", "confidential"},
    "pipeline": {"ref", "status"},
}


def _validate_cel_names(expression: str) -> None:
    """Reject raw external names in ``when:``; only Factory variables exist."""
    without_strings = re.sub(r"'[^']*'|\"[^\"]*\"", "''", expression)
    paths = re.findall(r"[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)*", without_strings)
    for path in paths:
        root, _, field = path.partition(".")
        if root in ("true", "false", "null", "in"):
            continue
        if root not in CEL_FIELDS:
            raise ValueError(
                f"unknown CEL variable {root!r}; use Factory names {sorted(CEL_FIELDS)}"
            )
        if field and field.split(".")[0] not in CEL_FIELDS[root]:
            raise ValueError(f"unknown CEL field {path!r}")


def _line_of(text: str, key: object) -> int | None:
    pattern = re.compile(rf"^\s*{re.escape(str(key))}\s*:")
    return next((n for n, line in enumerate(text.splitlines(), 1) if pattern.match(line)), None)


def _unknown(text: str, where: str, keys: set[Any]) -> ValueError:
    named = ", ".join(
        f"{key} (line {_line_of(text, key)})" if _line_of(text, key) else str(key)
        for key in sorted(map(str, keys))
    )
    return ValueError(f"{where}: unknown keys {named}")


def parse_intake_yaml(text: object) -> dict[str, Rule]:
    """Validated rules by event type from intake YAML text.

    :raises ValueError: With a message naming the first problem.
    """
    if not isinstance(text, str) or not text.strip():
        raise ValueError("Intake YAML must be non-empty text")
    if len(text.encode()) > MAX_YAML_BYTES:
        raise ValueError(f"Intake YAML can be at most {MAX_YAML_BYTES} bytes")
    try:
        document = yaml.safe_load(text)
    except yaml.YAMLError as error:
        raise ValueError(f"Intake YAML does not parse: {error}") from error
    if not isinstance(document, dict):
        raise ValueError("Intake YAML must be a mapping")
    unknown = set(document) - {"version", "intake"}
    if unknown:
        raise _unknown(text, "Intake YAML", unknown)
    if document.get("version") != 1:
        raise ValueError("Intake YAML version must be 1")
    intake = document.get("intake")
    if not isinstance(intake, dict) or set(intake) - {"gitlab"}:
        raise ValueError("intake must map sources; only gitlab is supported in slice 0")
    gitlab = intake.get("gitlab") or {}
    if not isinstance(gitlab, dict):
        raise ValueError("intake.gitlab must map event types to rules")
    rules: dict[str, Rule] = {}
    for event_type, raw in gitlab.items():
        if not isinstance(event_type, str) or not isinstance(raw, dict):
            raise ValueError("Each intake.gitlab rule must be a mapping")
        unknown = set(raw) - RULE_KEYS
        if unknown:
            raise _unknown(text, f"Rule {event_type}", unknown)
        mode = raw.get("mode", "observe")
        if mode not in ("observe", "live"):
            raise ValueError(f"Rule {event_type}: mode must be observe or live")
        do = raw.get("do")
        if not isinstance(do, str) or not do.strip():
            raise ValueError(f"Rule {event_type}: do is required")
        if "{{" in do or "}}" in do:
            raise ValueError(
                f"Rule {event_type}: do does not support templating; "
                "event context is attached automatically"
            )
        when = raw.get("when")
        if when is not None:
            if not isinstance(when, str) or not when.strip():
                raise ValueError(f"Rule {event_type}: when must be a CEL expression")
            try:
                _validate_cel_names(when)
                _cel_compile(when)
            except Exception as error:
                raise ValueError(f"Rule {event_type}: when is not valid CEL ({error})") from error
            try:
                _cel_evaluate(when, _sample_context())
            except ValueError as error:
                raise ValueError(f"Rule {event_type}: {error}") from error
            except Exception:  # noqa: BLE001 - sample-only failure; runtime fails closed.
                pass
        name = raw.get("name", f"gitlab.{event_type}")
        if not isinstance(name, str) or not name.strip():
            raise ValueError(f"Rule {event_type}: name must be text")
        batch_window, batch_max = _parse_batch(event_type, raw.get("batch"), text)
        max_attempts = raw.get("max_attempts", 3)
        if type(max_attempts) is not int or not 1 <= max_attempts <= 10:
            raise ValueError(f"Rule {event_type}: max_attempts must be 1 to 10")
        event_type = event_type.replace("merge_request_", "mr_", 1)
        rules[event_type] = Rule(
            event_type, name.strip(), mode, when, do.strip(), batch_window, batch_max, max_attempts
        )
    return rules


def validate_setting(value: object) -> dict[str, Any]:
    """The stored ``channel_intake`` setting, checked; raises OmnigentError."""
    if not isinstance(value, dict):
        raise OmnigentError("channel_intake must be a mapping", code=ErrorCode.INVALID_INPUT)
    unknown = set(value) - {"yaml", "version", "updated_by", "updated_at", "previous_yaml"}
    if unknown:
        raise OmnigentError(
            f"channel_intake has unknown keys: {', '.join(sorted(map(str, unknown)))}",
            code=ErrorCode.INVALID_INPUT,
        )
    try:
        parse_intake_yaml(value.get("yaml"))
        if value.get("previous_yaml") is not None:
            parse_intake_yaml(value["previous_yaml"])
    except ValueError as error:
        raise OmnigentError(str(error), code=ErrorCode.INVALID_INPUT) from error
    if type(value.get("version")) is not int or value["version"] < 1:
        raise OmnigentError(
            "channel_intake version must be a positive integer", code=ErrorCode.INVALID_INPUT
        )
    return dict(value)


def current_config(project: Any) -> tuple[str, int, dict[str, Rule]]:
    """Intake YAML, its version (0 = built-in default) and parsed rules.

    :raises ValueError: When stored YAML is present but invalid. Callers fail
        closed instead of silently substituting the built-in default.
    """
    setting = factory_settings(project.config).get(SETTING_KEY)
    if isinstance(setting, dict) and isinstance(setting.get("yaml"), str):
        return (
            setting["yaml"],
            int(setting.get("version") or 0),
            parse_intake_yaml(setting["yaml"]),
        )
    return DEFAULT_YAML, 0, parse_intake_yaml(DEFAULT_YAML)


def event_type(event: dict[str, Any]) -> str:
    """Factory event type of a normalised Factory event."""
    return str(event.get("type") or "unmapped_event")


def cel_context(event: dict[str, Any], *, is_bot: bool) -> dict[str, Any]:
    number = event.get("entity_number") or 0
    kind = event.get("entity_kind")
    return {
        "event": {"type": event_type(event), "source": event.get("source") or ""},
        "actor": {"username": event.get("actor") or "", "is_bot": is_bot},
        "mr": {
            "number": number if kind in ("mr", "pipeline") else 0,
            "tracked": bool(event.get("tracked")),
            "draft": bool(event.get("draft")),
            "labels": list(event.get("labels") or []),
        },
        "issue": {
            "number": number if kind == "issue" else 0,
            "labels": list(event.get("labels") or []),
            "confidential": bool(event.get("confidential")),
        },
        "pipeline": {"ref": event.get("branch") or "", "status": event.get("status") or ""},
    }


def decide(
    rules: dict[str, Rule], context: dict[str, Any], hard_reason: str | None
) -> dict[str, Any]:
    """Gate decision for one Factory event; acting happens in the worker."""
    dropped = {"decision": "dropped", "rule": None, "mode": None, "action": None}
    if context["event"]["type"] == "unmapped_event":
        return {**dropped, "reason": "unmapped_event"}
    if hard_reason:
        return {**dropped, "reason": hard_reason}
    rule = rules.get(context["event"]["type"])
    if rule is None:
        if context["event"]["type"] == "pipeline_succeeded":
            return {**dropped, "decision": "coalesced", "reason": "state_update"}
        return {**dropped, "reason": "no_rule"}
    base = {"rule": rule.name, "mode": rule.mode, "action": rule.action}
    type_name = context["event"]["type"]
    required = None
    if type_name.startswith(("pipeline_", "mr_")) and not context["mr"]["number"]:
        required = "mr.number"
    elif type_name.startswith("issue_") and not context["issue"]["number"]:
        required = "issue.number"
    if required is not None:
        return {**dropped, **base, "reason": f"missing_field:{required}"}
    if rule.when:
        try:
            allowed = _cel_evaluate(rule.when, context)
        except Exception:  # noqa: BLE001 - fail closed.
            return {**dropped, **base, "reason": "cel_error"}
        if not allowed:
            return {**dropped, **base, "reason": "cel_false"}
    if rule.mode == "observe":
        if rule.batch_window is not None:
            return {**base, "decision": "would_batch", "reason": f"batch_{rule.batch_window}s"}
        return {**base, "decision": "would_route", "reason": "mode_observe"}
    if rule.batch_window is not None:
        return {**base, "decision": "batched", "reason": f"batch_{rule.batch_window}s"}
    return {**base, "decision": "routed", "reason": "mode_live"}


def hard_rule_reason(event: dict[str, Any], bot_username: str | None) -> str | None:
    """Hard rules CEL cannot override, on Factory fields only."""
    if event.get("confidential"):
        return "confidential"
    author = event.get("actor") or ""
    if bot_username and author == bot_username and event.get("entity_kind") != "pipeline":
        tracking_only = event.get("entity_kind") == "mr" and event.get("action") in (
            "opened",
            "reopened",
        )
        return None if tracking_only else "bot_event"
    return None


def event_summary(event: dict[str, Any], type_name: str) -> dict[str, Any]:
    confidential = bool(event.get("confidential"))
    return {
        "entity_kind": event.get("entity_kind"),
        "type": type_name,
        "entity_number": event.get("entity_number"),
        "url": "" if confidential else event.get("url") or "",
        "title": "" if confidential else (event.get("title") or "")[:200],
        "status": event.get("status") or "",
        "actor": event.get("actor") or "",
        "failed_jobs": [job for job in event.get("failed_jobs") or [] if job],
        "project_ref": event.get("project_ref") or "",
        "branch": event.get("branch") or "",
        "commit": (event.get("commit") or "")[:12],
        "run_id": event.get("run_id"),
    }


def _event_key(source: str, external_id: str) -> str:
    return hashlib.sha256(f"{source}|{external_id}".encode()).hexdigest()[:32]


def enqueue_delivery(
    store: Any,
    project: Any,
    binding_id: str,
    event: dict[str, Any],
    delivery_id: str,
) -> dict[str, Any] | None:
    """Durably record one Factory event as pending; the receiver acks after this.

    Insert-only on (source, delivery id): a duplicate delivery only bumps
    the duplicate count and acks. Returns the claim, or None when recording
    failed (the receiver then refuses so the sender retries).
    """
    try:
        source = event.get("source") or "unknown"
        external_id = (
            delivery_id
            or hashlib.sha256(
                f"{event.get('entity_kind')}|{event.get('entity_number')}|{event.get('commit')}"
                f"|{time.time()}".encode()
            ).hexdigest()
        )
        key = _event_key(source, external_id)
        entity_key = f"{source}:{event.get('entity_kind')}:{event.get('entity_number')}"
        pending_event = dict(event)
        if pending_event.get("confidential"):
            pending_event.update(title="", body="", url="")
        pending_event["body"] = (pending_event.get("body") or "")[:8000]
        payload = {
            "v": 1,
            "source": source,
            "external_id": external_id,
            "entity_key": entity_key,
            "type": event_type(event),
            "actor": event.get("actor") or "",
            "decision": "pending",
            "state": "pending",
            "attempts": 0,
            "next_retry_at": now_seconds(),
            "last_error": None,
            "reason": "queued",
            "rule": None,
            "mode": None,
            "action": None,
            "config_version": None,
            "business_key": None,
            "duplicate_count": 0,
            "created_at": now_seconds(),
            "seq": time.time_ns(),
            "binding_id": binding_id,
            "delivery_id": external_id,
            "channels_done": False,
            "legacy_done": False,
            "pending_event": pending_event,
            "event": event_summary(event, event_type(event)),
        }
        inserted = store.put_doc(project.id, EVENT_KIND, key, payload, insert_only=True)
        if not inserted:
            captured: dict[str, Any] = {}

            def count_duplicate(current: dict[str, Any]) -> dict[str, Any]:
                updated = {
                    **current,
                    "duplicate_count": int(current.get("duplicate_count") or 0) + 1,
                    "last_duplicate_at": now_seconds(),
                }
                captured.update(updated)
                return updated

            store.update_doc(project.id, EVENT_KIND, key, count_duplicate)
            if captured:
                payload = captured
        register_project(project.id)
        return {
            "key": key,
            "inserted": bool(inserted),
            "payload": payload,
            "entity_key": entity_key,
        }
    except Exception:
        _logger.warning("Couldn't enqueue a channel event", exc_info=True)
        return None


def decide_and_record(
    store: Any,
    project: Any,
    binding: dict[str, Any],
    event: dict[str, Any],
    claim: dict[str, Any],
) -> dict[str, Any]:
    """Gate one pending event in the worker and stamp the decision."""
    try:
        _, version, rules = current_config(project)
    except ValueError:
        _logger.warning("Stored channel intake YAML is invalid; dropping the event")
        fields = {
            "decision": "dropped",
            "gate_decision": "dropped",
            "reason": "invalid_config",
            "rule": None,
            "mode": None,
            "action": None,
            "config_version": None,
        }
        update_event(store, project.id, claim["key"], **fields)
        return {**claim, "payload": {**claim["payload"], **fields}, "rule": None, "version": 0}
    bot = binding.get("bot_username")
    context = cel_context(event, is_bot=bool(bot and event.get("actor") == bot))
    hard = hard_rule_reason(event, bot)
    outcome = decide(rules, context, hard)
    rule = rules.get(context["event"]["type"])
    business_key = None
    if (
        context["event"]["type"] == "pipeline_failed"
        and event.get("run_id") is not None
        and event.get("commit")
    ):
        business_key = hashlib.sha256(
            "|".join(
                str(part)
                for part in (
                    binding.get("instance_url"),
                    binding.get("gitlab_project_id"),
                    event["run_id"],
                    event["commit"],
                )
            ).encode()
        ).hexdigest()[:32]
    if business_key and outcome["decision"] in ("routed", "batched"):
        prior = any(
            item.get("business_key") == business_key
            and item.get("decision") in ("routed", "batched", "retrying")
            and item.get("external_id") != claim["payload"].get("external_id")
            for item in _all_events(store, project.id)
        )
        if prior:
            outcome = {**outcome, "decision": "coalesced", "reason": "duplicate_business_key"}
    fields = {
        "decision": outcome["decision"],
        "gate_decision": outcome["decision"],
        "reason": outcome["reason"],
        "rule": outcome["rule"],
        "mode": outcome["mode"],
        "action": outcome["action"],
        "rule_do": rule.do if rule is not None else None,
        "rule_batch_window": rule.batch_window if rule is not None else None,
        "rule_batch_max": rule.batch_max if rule is not None else None,
        "rule_max_attempts": rule.max_attempts if rule is not None else None,
        "config_version": version,
        "business_key": business_key,
        "context": context,
        "hard_reason": hard,
        "event": event_summary(event, context["event"]["type"]),
    }
    update_event(store, project.id, claim["key"], **fields)
    return {**claim, "payload": {**claim["payload"], **fields}, "rule": rule, "version": version}


def attempt_history(
    store: Any,
    project_id: str,
    rule_name: str,
    entity_key: str,
    *,
    exclude_external_id: str | None = None,
) -> list[dict[str, Any]]:
    """Acted live wakes for rule+entity since the last pipeline success.

    Consecutive-failure counting: a ``pipeline_succeeded`` for the entity
    resets. Observe rows never count. One batch flush counts once.
    """
    events = sorted(
        _all_events(store, project_id),
        key=lambda item: (item.get("created_at") or 0, item.get("seq") or 0),
    )
    attempts: list[dict[str, Any]] = []
    seen_batches: set[str] = set()
    for item in events:
        if item.get("entity_key") != entity_key:
            continue
        if exclude_external_id and item.get("external_id") == exclude_external_id:
            continue
        if item.get("type") == "pipeline_succeeded":
            attempts, seen_batches = [], set()
            continue
        if (
            item.get("rule") == rule_name
            and item.get("mode") == "live"
            and item.get("action") == "lead_forward"
            and item.get("decision") == "routed"
        ):
            batch_id = item.get("batch_id")
            if batch_id:
                if batch_id in seen_batches:
                    continue
                seen_batches.add(batch_id)
            summary = item.get("event") or {}
            attempts.append(
                {
                    "at": item.get("created_at"),
                    "run_id": summary.get("run_id"),
                    "commit": summary.get("commit"),
                    "failed_jobs": summary.get("failed_jobs") or [],
                }
            )
    return attempts


def escalated_since_success(store: Any, project_id: str, rule_name: str, entity_key: str) -> bool:
    events = sorted(
        _all_events(store, project_id),
        key=lambda item: (item.get("created_at") or 0, item.get("seq") or 0),
    )
    escalated = False
    for item in events:
        if item.get("entity_key") != entity_key:
            continue
        if item.get("type") == "pipeline_succeeded":
            escalated = False
        elif item.get("rule") == rule_name and item.get("decision") == "escalated":
            escalated = True
    return escalated


def due_events(store: Any, project_id: str) -> list[dict[str, Any]]:
    """Pending/retrying events due now, oldest first (per-project order)."""
    now = now_seconds()
    due = []
    for item in _all_events(store, project_id):
        if item.get("batch_id") and item.get("channels_done"):
            continue  # Batched rows are driven by their batch, not the queue.
        state = item.get("state")
        if (state in ("pending", "retrying") and int(item.get("next_retry_at") or 0) <= now) or (
            state == "processing"
            and int(item.get("processing_started_at") or 0) < (now - STALE_PROCESSING_SECONDS)
        ):
            due.append(item)
    due.sort(key=lambda item: (item.get("created_at") or 0, item.get("seq") or 0))
    return due


def claim_processing(store: Any, project_id: str, key: str) -> dict[str, Any] | None:
    """Claim one due event for this worker; only one claimer wins."""
    captured: dict[str, Any] = {}

    def claim(payload: dict[str, Any]) -> dict[str, Any] | None:
        now = now_seconds()
        state = payload.get("state")
        due = state in ("pending", "retrying") and int(payload.get("next_retry_at") or 0) <= now
        stale = state == "processing" and int(payload.get("processing_started_at") or 0) < (
            now - STALE_PROCESSING_SECONDS
        )
        if not (due or stale):
            return None
        updated = {
            **payload,
            "state": "processing",
            "attempts": int(payload.get("attempts") or 0) + (0 if stale else 1),
            "processing_started_at": now,
            "stale_reclaim": bool(stale),
        }
        captured.update(updated)
        return updated

    try:
        if store.update_doc(project_id, EVENT_KIND, key, claim) and captured:
            return captured
    except Exception:
        _logger.warning("Couldn't claim a channel event", exc_info=True)
    return None


def schedule_retry(
    store: Any, project_id: str, key: str, payload: dict[str, Any], reason: str
) -> bool:
    """Back off a known-not-acted failure; False when attempts are spent."""
    attempts = int(payload.get("attempts") or 0)
    if attempts >= MAX_ATTEMPTS:
        update_event(
            store,
            project_id,
            key,
            decision="action_failed",
            state="failed",
            reason=reason,
            last_error=reason,
            next_retry_at=None,
            pending_event=None,
        )
        return False
    delay = RETRY_DELAYS[min(attempts - 1, len(RETRY_DELAYS) - 1)] if attempts else RETRY_DELAYS[0]
    update_event(
        store,
        project_id,
        key,
        decision="retrying",
        state="retrying",
        reason=reason,
        last_error=reason,
        next_retry_at=now_seconds() + delay,
    )
    return True


def finish_event(store: Any, project_id: str, key: str, **fields: Any) -> None:
    update_event(
        store, project_id, key, state="done", next_retry_at=None, pending_event=None, **fields
    )


def update_event(store: Any, project_id: str, key: str, **fields: Any) -> None:
    try:
        store.update_doc(project_id, EVENT_KIND, key, lambda payload: {**payload, **fields})
    except Exception:
        _logger.warning("Couldn't update a channel event", exc_info=True)


def _batch_key(project_id: str, rule_name: str, entity_key: str) -> str:
    return hashlib.sha256(f"{project_id}|{rule_name}|{entity_key}".encode()).hexdigest()[:32]


def join_batch(
    store: Any,
    project: Any,
    binding_id: str,
    rule: Rule,
    event: dict[str, Any],
    claim: dict[str, Any],
) -> dict[str, Any] | None:
    """Add a live event to its pending batch, opening one if needed."""
    key = _batch_key(project.id, rule.name, claim["entity_key"])
    summary = {**event_summary(event, claim["payload"]["type"]), "event_key": claim["key"]}
    for _attempt in range(50):
        existing = store.get_doc(project.id, BATCH_KIND, key)
        if existing is None:
            opened = now_seconds()
            batch = {
                "v": 1,
                "batch_id": hashlib.sha256(f"{key}|{opened}".encode()).hexdigest()[:32],
                "state": "pending",
                "binding_id": binding_id,
                "rule": rule.name,
                "event_type": rule.event_type,
                "entity_key": claim["entity_key"],
                "action": rule.action,
                "do": rule.do,
                "config_version": claim["version"],
                "opened_at": opened,
                "flush_at": opened + (rule.batch_window or 0),
                "max": rule.batch_max,
                "max_attempts": rule.max_attempts,
                "events": [summary],
                "latest_event": event,
                "attempts": 0,
                "next_retry_at": opened,
            }
            if store.put_doc(project.id, BATCH_KIND, key, batch, insert_only=True):
                update_event(
                    store,
                    project.id,
                    claim["key"],
                    batch_id=batch["batch_id"],
                    flush_at=batch["flush_at"],
                )
                return {**batch, "key": key}
            continue
        batch = existing.payload
        if batch.get("state") != "pending":
            time.sleep(0.02)  # A flush is finishing; then a fresh batch opens.
            continue
        if any(item.get("event_key") == claim["key"] for item in batch.get("events") or []):
            return {**batch, "key": key}
        captured: dict[str, Any] = {}

        def append(
            payload: dict[str, Any], captured: dict[str, Any] = captured
        ) -> dict[str, Any] | None:
            if payload.get("state") != "pending":
                return None
            if any(item.get("event_key") == claim["key"] for item in payload.get("events") or []):
                captured.update(payload)
                return None
            updated = {
                **payload,
                "events": [*(payload.get("events") or []), summary],
                "latest_event": event,
            }
            captured.update(updated)
            return updated

        if store.update_doc(project.id, BATCH_KIND, key, append) or captured:
            batch = captured or batch
            update_event(
                store,
                project.id,
                claim["key"],
                batch_id=batch.get("batch_id"),
                flush_at=batch.get("flush_at"),
            )
            return {**batch, "key": key}
    return None


def claim_batch_flush(
    store: Any, project_id: str, key: str, *, force: bool = False
) -> dict[str, Any] | None:
    """Claim a pending batch for flushing; only one flusher wins."""
    captured: dict[str, Any] = {}

    def claim(payload: dict[str, Any]) -> dict[str, Any] | None:
        if payload.get("state") != "pending":
            return None
        due = now_seconds() >= max(
            int(payload.get("flush_at") or 0), int(payload.get("next_retry_at") or 0)
        )
        full = len(payload.get("events") or []) >= int(payload.get("max") or BATCH_MAX_DEFAULT)
        if not (force or due or full):
            return None
        updated = {
            **payload,
            "state": "flushing",
            "flushed_at": now_seconds(),
            "attempts": int(payload.get("attempts") or 0) + 1,
        }
        captured.update(updated)
        return updated

    try:
        if store.update_doc(project_id, BATCH_KIND, key, claim) and captured:
            return {**captured, "key": key}
    except Exception:
        _logger.warning("Couldn't claim a channel batch flush", exc_info=True)
    return None


def pending_batches(store: Any, project_id: str) -> list[dict[str, Any]]:
    batches: list[dict[str, Any]] = []
    after: str | None = None
    while len(batches) < STREAM_SCAN_MAX:
        page = store.list_docs(project_id, BATCH_KIND, after=after, limit=PAGE_MAX)
        batches.extend(
            {**doc.payload, "key": doc.key}
            for doc in page.items
            if doc.payload.get("v") == 1 and doc.payload.get("state") == "pending"
        )
        if page.next_cursor is None:
            break
        after = page.next_cursor
    return batches


def retry_batch(store: Any, project_id: str, batch: dict[str, Any], reason: str) -> bool:
    """Back off a batch whose flush is known not to have acted."""
    attempts = int(batch.get("attempts") or 0)
    if attempts >= MAX_ATTEMPTS:
        finish_batch(
            store,
            project_id,
            batch,
            decision="action_failed",
            reason=reason,
            state="failed",
            last_error=reason,
            next_retry_at=None,
        )
        return False
    delay = RETRY_DELAYS[min(attempts - 1, len(RETRY_DELAYS) - 1)] if attempts else RETRY_DELAYS[0]
    next_retry = now_seconds() + delay
    try:
        store.update_doc(
            project_id,
            BATCH_KIND,
            batch["key"],
            lambda payload: {
                **payload,
                "state": "pending",
                "next_retry_at": next_retry,
                "last_error": reason,
            },
        )
    except Exception:
        _logger.warning("Couldn't reschedule a channel batch", exc_info=True)
    for item in batch.get("events") or []:
        if item.get("event_key"):
            update_event(
                store,
                project_id,
                item["event_key"],
                decision="retrying",
                state="retrying",
                reason=reason,
                last_error=reason,
                attempts=attempts,
                next_retry_at=next_retry,
            )
    return True


def finish_batch(store: Any, project_id: str, batch: dict[str, Any], **outcome: Any) -> None:
    """Stamp every batched row with the flush outcome, then free the group."""
    state = outcome.pop("state", "done")
    for item in batch.get("events") or []:
        if item.get("event_key"):
            update_event(
                store,
                project_id,
                item["event_key"],
                state=state,
                next_retry_at=None,
                pending_event=None,
                channels_done=True,
                legacy_done=True,
                **outcome,
            )
    try:
        store.delete_doc(project_id, BATCH_KIND, batch["key"])
    except Exception:
        _logger.warning("Couldn't clear a flushed channel batch", exc_info=True)


def lead_message(
    rule_name: str,
    version: int,
    summaries: list[dict[str, Any]],
    instruction: str,
) -> str:
    """The Lead envelope: trusted rule lines, external facts fenced untrusted."""
    lines = []
    for item in summaries:
        entity = (
            f"{item.get('entity_kind')} !{item.get('entity_number')}"
            if item.get("entity_number")
            else item.get("entity_kind")
        )
        line = f"- {item.get('type')} on {entity}"
        if item.get("title"):
            line += f": {item['title']}"
        if item.get("actor"):
            line += f" by {item['actor']}"
        if item.get("project_ref"):
            line += f" in {item['project_ref']}"
        if item.get("branch"):
            line += f" on {item['branch']}"
        if item.get("run_id"):
            line += f", run {item['run_id']}"
        if item.get("commit"):
            line += f" at {item['commit']}"
        if item.get("failed_jobs"):
            line += f"; failed jobs: {', '.join(item['failed_jobs'])}"
        if item.get("url"):
            line += f" ({item['url']})"
        lines.append(defuse_tags(line, WRAPPER_TAGS))
    count = len(summaries)
    header = f"[Channels rule {rule_name}, intake v{version}] " + (
        f"{count} GitLab events batched:" if count > 1 else "GitLab event:"
    )
    body = fenced_data("GITLAB_EVENT", "GitLab webhook", "\n".join(lines))
    return f"{header}\n{body}\n\nInstruction: {instruction}"


def _all_events(store: Any, project_id: str) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    after: str | None = None
    while len(events) < STREAM_SCAN_MAX:
        page = store.list_docs(project_id, EVENT_KIND, after=after, limit=PAGE_MAX)
        events.extend(doc.payload for doc in page.items if doc.payload.get("v") == 1)
        if page.next_cursor is None:
            break
        after = page.next_cursor
    events.sort(key=lambda item: (item.get("created_at") or 0, item.get("seq") or 0), reverse=True)
    return events[:STREAM_SCAN_MAX]


def _event_view(payload: dict[str, Any]) -> dict[str, Any]:
    return {
        key: payload.get(key)
        for key in (
            "source",
            "external_id",
            "entity_key",
            "type",
            "actor",
            "decision",
            "reason",
            "rule",
            "mode",
            "action",
            "batch_id",
            "flush_at",
            "state",
            "attempts",
            "next_retry_at",
            "last_error",
            "escalation",
            "ticket_id",
            "lead_session_id",
            "duplicate_count",
            "config_version",
            "created_at",
            "event",
        )
    }


class IntakeInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    yaml: str
    confirm_multi_live: bool = False


def add_routes(router: APIRouter, gate: BetaGate) -> None:
    """Channels stream and intake config routes."""
    base = "/v1/projects/{project_id}/factory/channels"
    reader = Annotated[BetaCaller, Depends(gate.project())]
    manager = Annotated[BetaCaller, Depends(gate.project(min_level=LEVEL_MANAGE))]

    @router.get(base + "/events")
    async def list_events(
        request: Request,
        caller: reader,
        decision: str | None = None,
        type: str | None = None,
        limit: int = Query(default=50, ge=1, le=PAGE_MAX),
        offset: int = Query(default=0, ge=0),
    ) -> dict[str, Any]:
        def load() -> dict[str, Any]:
            register_project(caller.project.id)
            events = _all_events(request.app.state.factory.beta, caller.project.id)
            dropped = sum(1 for item in events if item.get("decision") == "dropped")
            filtered = [
                item
                for item in events
                if (decision is None or item.get("decision") == decision)
                and (type is None or item.get("type") == type)
            ]
            page = filtered[offset : offset + limit]
            return {
                "items": [_event_view(item) for item in page],
                "next_offset": offset + limit if offset + limit < len(filtered) else None,
                "dropped_count": dropped,
                "observe_only": False,
            }

        return await asyncio.to_thread(load)

    @router.get(base + "/intake")
    async def get_intake(caller: reader) -> dict[str, Any]:
        setting = factory_settings(caller.project.config).get(SETTING_KEY) or {}
        try:
            text, version, _ = current_config(caller.project)
        except ValueError as error:
            raise OmnigentError(str(error), code=ErrorCode.INVALID_INPUT) from error
        return {
            "yaml": text,
            "version": version,
            "updated_by": setting.get("updated_by"),
            "updated_at": setting.get("updated_at"),
            "has_previous": bool(setting.get("previous_yaml")),
            "observe_only": False,
        }

    @router.put(base + "/intake")
    async def put_intake(request: Request, body: IntakeInput, caller: manager) -> dict[str, Any]:
        def save() -> dict[str, Any]:
            try:
                new_rules = parse_intake_yaml(body.yaml)
            except ValueError as error:
                raise OmnigentError(str(error), code=ErrorCode.INVALID_INPUT) from error
            try:
                current_text, version, old_rules = current_config(caller.project)
            except ValueError:
                setting = factory_settings(caller.project.config).get(SETTING_KEY) or {}
                current_text = str(setting.get("yaml") or "")
                version = int(setting.get("version") or 0)
                old_rules = {}
            # Small batches: one rule live at a time, with observe evidence.
            newly_live = [
                rule
                for event_type, rule in new_rules.items()
                if rule.mode == "live"
                and (event_type not in old_rules or old_rules[event_type].mode != "live")
            ]
            store = request.app.state.factory.beta
            observe_counts = {
                rule.name: sum(
                    1
                    for item in _all_events(store, caller.project.id)
                    if item.get("rule") == rule.name
                    and item.get("decision") in ("would_route", "would_batch")
                )
                for rule in newly_live
            }
            unproven = [rule.name for rule in newly_live if observe_counts[rule.name] == 0]
            if newly_live and (len(newly_live) > 1 or unproven) and not body.confirm_multi_live:
                names = ", ".join(
                    f"{rule.name} (observe decisions: {observe_counts[rule.name]})"
                    for rule in newly_live
                )
                raise OmnigentError(
                    f"Small batches: this save flips {len(newly_live)} rule(s) live: {names}. "
                    "Flip one proven rule at a time, or confirm to proceed.",
                    code=ErrorCode.CONFLICT,
                )
            setting = {
                "yaml": body.yaml,
                "version": version + 1,
                "updated_by": caller.user_id,
                "updated_at": int(time.time()),
                "previous_yaml": current_text if version else None,
            }
            project = request.app.state.factory.settings.update(
                caller.project.id,
                actor_user_id=caller.user_id,
                actor_level=caller.level,
                changes={SETTING_KEY: setting},
            )
            if project is None:
                raise OmnigentError("Project not found", code=ErrorCode.NOT_FOUND)
            try:
                store.append_events(
                    caller.project.id,
                    "channel_audit",
                    [
                        {
                            "v": 1,
                            "action": "intake_saved",
                            "version": version + 1,
                            "actor": caller.user_id,
                            "rules_live": [rule.name for rule in newly_live],
                            "observe_counts": observe_counts,
                            "confirmed": body.confirm_multi_live,
                        }
                    ],
                )
            except Exception:
                _logger.warning("Couldn't audit an intake save", exc_info=True)
            return {"yaml": body.yaml, "version": version + 1, "observe_only": False}

        return await asyncio.to_thread(save)

    @router.post(base + "/intake/rollback")
    async def rollback(request: Request, caller: manager) -> dict[str, Any]:
        def save() -> dict[str, Any]:
            setting = factory_settings(caller.project.config).get(SETTING_KEY) or {}
            previous = setting.get("previous_yaml")
            if not previous:
                raise OmnigentError("No previous intake config", code=ErrorCode.CONFLICT)
            version = int(setting.get("version") or 0)
            restored = {
                "yaml": previous,
                "version": version + 1,
                "updated_by": caller.user_id,
                "updated_at": int(time.time()),
                "previous_yaml": setting.get("yaml"),
            }
            request.app.state.factory.settings.update(
                caller.project.id,
                actor_user_id=caller.user_id,
                actor_level=caller.level,
                changes={SETTING_KEY: restored},
            )
            return {"yaml": previous, "version": version + 1, "observe_only": False}

        return await asyncio.to_thread(save)

    @router.post(base + "/intake/test")
    async def test_intake(request: Request, body: IntakeInput, caller: reader) -> dict[str, Any]:
        def run() -> dict[str, Any]:
            try:
                rules = parse_intake_yaml(body.yaml)
            except ValueError as error:
                raise OmnigentError(str(error), code=ErrorCode.INVALID_INPUT) from error
            events = _all_events(request.app.state.factory.beta, caller.project.id)[:100]
            results = []
            for item in events:
                outcome = decide(rules, item["context"], item.get("hard_reason"))
                results.append(
                    {
                        "external_id": item.get("external_id"),
                        "type": item.get("type"),
                        "before": item.get("decision"),
                        "after": outcome["decision"],
                        "reason": outcome["reason"],
                        "rule": outcome["rule"],
                    }
                )
            return {
                "tested": len(results),
                "would_route": sum(
                    1
                    for r in results
                    if r["after"] in ("would_route", "would_batch", "routed", "batched")
                ),
                "dropped": sum(1 for r in results if r["after"] == "dropped"),
                "coalesced": sum(1 for r in results if r["after"] == "coalesced"),
                "changed": sum(1 for r in results if r["before"] != r["after"]),
                "results": results,
            }

        return await asyncio.to_thread(run)
