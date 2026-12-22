"""Channels intake: gate decisions, event stream and live acting.

Anti-corruption layer: source presets translate external payloads into
Factory events (``pipeline_failed``, ``mr``, ``failed_jobs``) at the border;
rules, CEL and the Lead envelope only see Factory language.
Deliveries are durably recorded as pending and acked fast; a worker drains
the queue (gate, then act), retrying known-not-acted failures with
backoff. Observe rules only record the decision. A live rule that passes
the gate acts exactly once, optionally batched per rule + entity.
"""

# No future annotations: FastAPI reads the dependency annotations.
import asyncio
import functools
import hashlib
import logging
import re
import time
import uuid
from dataclasses import dataclass
from typing import Annotated, Any

import yaml
from fastapi import APIRouter, Depends, Query, Request
from pydantic import BaseModel, ConfigDict

from omnigent.errors import ErrorCode, OmnigentError
from omnigent.factory.beta.kinds import EVENT_STREAMS
from omnigent.factory.beta.routes import BetaCaller, BetaGate
from omnigent.factory.beta.store import PAGE_MAX, WORKSPACE_SCOPE, BetaCapError
from omnigent.factory.instructions import WRAPPER_TAGS, defuse_tags, fenced_data
from omnigent.factory.project_settings import factory_settings
from omnigent.server.auth import LEVEL_MANAGE

_logger = logging.getLogger(__name__)

SETTING_KEY = "channel_intake"
EVENT_KIND = "channel_event"
BATCH_KIND = "channel_batch"
INDEX_KIND = "channel_index"
KNOWN_SOURCES = frozenset({"gitlab", "slack"})
RULE_KEYS = frozenset({"on", "mode", "when", "do", "batch", "max_attempts"})
AUTOMATION_ID_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,63}$")
#: Factory events a rule may name; anything else is a typo that would
#: silently never fire. ``merge_request_*`` is an alias for ``mr_*``.
KNOWN_EVENTS = frozenset(
    {
        "issue_opened",
        "issue_closed",
        "issue_updated",
        "mr_opened",
        "mr_approved",
        "mr_unapproved",
        "mr_merged",
        "mr_closed",
        "mr_updated",
        "pipeline_failed",
        "pipeline_succeeded",
        "pipeline_updated",
        "note_created",
        "slack_mention",
        "slack_message",
        "slack_thread_reply",
    }
)
MAX_YAML_BYTES = 16_000
STREAM_SCAN_MAX = 1_000
BATCH_WINDOW_MIN, BATCH_WINDOW_MAX = 10, 86_400
DEFAULT_BATCH_WINDOW = 600
BATCH_MAX_MIN, BATCH_MAX_MAX, BATCH_MAX_DEFAULT = 1, 100, 20
RETRY_DELAYS = (30, 120, 600, 1800)
MAX_ATTEMPTS = 5
STALE_PROCESSING_SECONDS = 180
BATCH_LEASE_SECONDS = 180
REMOTE_HOST_FALLBACK_SECONDS = 30
DUE_PAGE = 200
INDEX_SCAN_MAX = 1_000
EVICT_BATCH_MAX = 100
EVICT_SCAN_TAIL = 1_000
TERMINAL_DECISIONS = frozenset({"observed", "would_route", "would_batch", "dropped", "coalesced"})
# Projects with pending work this process has seen; the worker drains these.
# A durable workspace registry mirrors the set, so a restart boot scan
# re-registers projects with pending rows without the next webhook.
_registered_projects: set[str] = set()
REGISTRY_KIND = "channel_registry"
REGISTRY_REFRESH_SECONDS = 86_400


def register_project(project_id: str, store: Any = None) -> None:
    _registered_projects.add(project_id)
    if store is None:
        return
    try:
        now = now_seconds()
        key = _hash(project_id)
        existing = store.get_doc(WORKSPACE_SCOPE, REGISTRY_KIND, key)
        last_seen = existing.payload.get("last_seen_at") if existing is not None else None
        if isinstance(last_seen, int) and (now - last_seen) < REGISTRY_REFRESH_SECONDS:
            return
        # put_doc (not update_doc) resets expires_day so active projects stay discoverable.
        store.put_doc(
            WORKSPACE_SCOPE,
            REGISTRY_KIND,
            key,
            {"v": 1, "project_id": project_id, "last_seen_at": now},
        )
    except Exception:
        _logger.warning("Couldn't write channel registry entry", exc_info=True)


def registered_projects() -> list[str]:
    return sorted(_registered_projects)


def boot_scan(store: Any) -> list[str]:
    """Register every project with channel work; returns project ids found.

    Called at worker startup after a restart. Inactive/deleted projects
    are reported by the caller when their drain is skipped; their rows
    stay durable and terminal handling is the drain's job.
    """
    found: list[str] = []
    after = None
    while True:
        page = store.list_docs(WORKSPACE_SCOPE, REGISTRY_KIND, after=after, limit=100)
        for doc in page.items:
            project_id = doc.payload.get("project_id")
            if isinstance(project_id, str) and project_id:
                _registered_projects.add(project_id)
                found.append(project_id)
        if page.next_cursor is None:
            return sorted(set(found))
        after = page.next_cursor


def _hash(*parts: object) -> str:
    return hashlib.sha256("|".join(str(part) for part in parts).encode()).hexdigest()[:32]


def now_seconds() -> int:
    """Clock for batch windows; tests monkeypatch this, never sleep."""
    return int(time.time())


@dataclass(frozen=True)
class AutomationPreset:
    """Built-in automation defaults hidden behind the narrow YAML interface."""

    source: str
    event_type: str
    when: str | None
    do: str
    batch_window: int | None = DEFAULT_BATCH_WINDOW
    max_attempts: int = 3


BUILTIN_AUTOMATIONS: dict[str, AutomationPreset] = {
    "factory-ci": AutomationPreset(
        source="gitlab",
        event_type="pipeline_failed",
        when="mr.tracked && !mr.draft",
        do="Keep factory MRs green. Human merges.",
    ),
    "work-item-to-lead": AutomationPreset(
        source="gitlab",
        event_type="issue_opened",
        when=None,
        do="Triage with external_ref. Lead decides ticket.",
    ),
    "slack-mention": AutomationPreset(
        source="slack",
        event_type="slack_mention",
        when=None,
        do="Triage the Slack thread. Reply only in the bound thread.",
        batch_window=None,
    ),
}


DEFAULT_YAML = """\
# Pick built-in automation IDs and their mode; custom IDs add on: + do:.
# Every rule starts in observe mode and batches for 10m by default.
# Override any knob inline (when:, batch: immediate | 5m, do: |).
version: 1
automations:
  factory-ci:
    mode: observe
  work-item-to-lead:
    mode: observe
  slack-mention:
    mode: observe
"""


@dataclass(frozen=True)
class Rule:
    id: str
    source: str
    event_type: str
    mode: str
    when: str | None
    do: str
    batch_window: int | None = None
    batch_max: int = BATCH_MAX_DEFAULT
    max_attempts: int = 3

    @property
    def name(self) -> str:
        return self.id

    @property
    def action(self) -> str:
        return "ignore" if self.do == "ignore" else "lead_forward"


def _parse_batch(
    event_type: str,
    raw: object,
    text: str = "",
    *,
    default_window: int | None = None,
) -> tuple[int | None, int]:
    """Batch window seconds and max from ``batch: 5m``, ``immediate``, or a mapping."""
    if raw is None:
        return default_window, BATCH_MAX_DEFAULT
    if raw == "immediate" or raw is False:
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
        raise ValueError(
            f"Rule {event_type}: batch window must look like immediate, 30s, 5m or 1h"
        )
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
        "slack": {"channel_id": "", "thread_ts": "", "is_thread": False},
    }


CEL_MAX_LENGTH = 1_000


@functools.lru_cache(maxsize=256)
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
    "slack": {"channel_id", "thread_ts", "is_thread"},
}


def _validate_cel_names(expression: str) -> None:
    """Reject raw external names in ``when:``; only Factory variables exist.

    ``matches()`` is banned in v0: CEL regex is unbounded and a nested
    quantifier hangs the worker (ReDoS). Use equality / ``in`` / contains.
    """
    if len(expression) > CEL_MAX_LENGTH:
        raise ValueError(f"when is too long (max {CEL_MAX_LENGTH} characters)")
    if re.search(r"\bmatches\s*\(", expression):
        raise ValueError("when may not use matches(); regex is unbounded in v0")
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


class _UniqueKeyLoader(yaml.SafeLoader):
    """SafeLoader that refuses duplicate keys and treats ``on`` as text (YAML 1.2 bools)."""


_UniqueKeyLoader.yaml_implicit_resolvers = {
    first: [(tag, regexp) for tag, regexp in resolvers if tag != "tag:yaml.org,2002:bool"]
    for first, resolvers in yaml.SafeLoader.yaml_implicit_resolvers.items()
}
_UniqueKeyLoader.add_implicit_resolver(
    "tag:yaml.org,2002:bool",
    re.compile(r"^(?:true|True|TRUE|false|False|FALSE)$"),
    list("tTfF"),
)


def _construct_unique_mapping(loader: Any, node: Any, deep: bool = False) -> dict[Any, Any]:
    mapping: dict[Any, Any] = {}
    for key_node, value_node in node.value:
        key = loader.construct_object(key_node, deep=deep)
        try:
            duplicate = key in mapping
        except TypeError:
            duplicate = False
        if duplicate:
            raise ValueError(f"Intake YAML has a duplicate key: {key!r}")
        mapping[key] = loader.construct_object(value_node, deep=deep)
    return mapping


_UniqueKeyLoader.add_constructor(
    yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, _construct_unique_mapping
)


def _parse_on(rule_id: str, raw: object) -> tuple[str, str]:
    """Parse ``<source>/<event_type>`` into validated ``(source, event_type)``."""
    if not isinstance(raw, str) or raw.count("/") != 1:
        raise ValueError(
            f"Automation {rule_id}: on must look like <source>/<event> "
            "(e.g. gitlab/pipeline_failed)"
        )
    source, ev_type = (part.strip() for part in raw.split("/", 1))
    if not source or not ev_type:
        raise ValueError(
            f"Automation {rule_id}: on must look like <source>/<event> "
            "(e.g. gitlab/pipeline_failed)"
        )
    if source not in KNOWN_SOURCES:
        raise ValueError(
            f"Automation {rule_id}: unknown source {source!r}; use one of {sorted(KNOWN_SOURCES)}"
        )
    event_type = ev_type.replace("merge_request_", "mr_", 1)
    if event_type not in KNOWN_EVENTS:
        raise ValueError(
            f"Automation {rule_id}: unknown event {event_type!r}; "
            f"use one of {sorted(KNOWN_EVENTS)}"
        )
    if (source == "slack") != event_type.startswith("slack_"):
        raise ValueError(f"Automation {rule_id}: event {event_type!r} is not a {source} event")
    return source, event_type


def parse_intake_yaml(text: object) -> dict[str, Rule]:
    """Validated rules keyed by automation ID from intake YAML text.

    :raises ValueError: With a message naming the first problem.
    """
    if not isinstance(text, str) or not text.strip():
        raise ValueError("Intake YAML must be non-empty text")
    if len(text.encode()) > MAX_YAML_BYTES:
        raise ValueError(f"Intake YAML can be at most {MAX_YAML_BYTES} bytes")
    try:
        document = yaml.load(text, Loader=_UniqueKeyLoader)
    except yaml.YAMLError as error:
        raise ValueError(f"Intake YAML does not parse: {error}") from error
    if not isinstance(document, dict):
        raise ValueError("Intake YAML must be a mapping")
    unknown = set(document) - {"version", "automations", "budget"}
    if unknown:
        raise _unknown(text, "Intake YAML", unknown)
    budget = document.get("budget")
    if budget is not None:
        if not isinstance(budget, dict) or set(budget) - {"wakes_per_day"}:
            raise ValueError("budget must be {wakes_per_day: N}")
        wakes = budget.get("wakes_per_day")
        if type(wakes) is not int or not 1 <= wakes <= 10_000:
            raise ValueError("budget.wakes_per_day must be 1 to 10000")
    if type(document.get("version")) is not int or document.get("version") != 1:
        raise ValueError("Intake YAML version must be 1")
    automations = document.get("automations")
    if automations is None:
        automations = {}
    if not isinstance(automations, dict):
        raise ValueError("automations must map automation IDs to rules")
    rules: dict[str, Rule] = {}
    for rule_id, raw in automations.items():
        if not isinstance(rule_id, str) or not AUTOMATION_ID_RE.fullmatch(rule_id):
            raise ValueError(
                f"Automation id {rule_id!r} must be lowercase letters, digits, '-' or '_'"
            )
        if raw is None:
            raw = {}
        if not isinstance(raw, dict):
            raise ValueError(f"Automation {rule_id}: must be a mapping")
        unknown = set(raw) - RULE_KEYS
        if unknown:
            raise _unknown(text, f"Automation {rule_id}", unknown)
        preset = BUILTIN_AUTOMATIONS.get(rule_id)
        if "on" in raw:
            source, event_type = _parse_on(rule_id, raw["on"])
        elif preset is not None:
            source, event_type = preset.source, preset.event_type
        else:
            raise ValueError(
                f"Automation {rule_id}: on is required for custom automations "
                "(e.g. gitlab/pipeline_failed)"
            )
        mode = raw.get("mode", "observe")
        if mode not in ("observe", "live"):
            raise ValueError(f"Automation {rule_id}: mode must be observe or live")
        if "do" in raw:
            do = raw["do"]
            if not isinstance(do, str) or not do.strip():
                raise ValueError(f"Automation {rule_id}: do is required")
            if do.strip() == "ticket":
                raise ValueError(
                    f"Automation {rule_id}: do: ticket is not supported; live rules pipe the "
                    "event envelope (with external_ref) to Lead — use do: lead or an "
                    "instruction, and Lead decides whether to create a ticket"
                )
            if "{{" in do or "}}" in do:
                raise ValueError(
                    f"Automation {rule_id}: do does not support templating; "
                    "event context is attached automatically"
                )
            do = do.strip()
        elif preset is not None:
            do = preset.do
        else:
            raise ValueError(f"Automation {rule_id}: do is required for custom automations")
        if "when" in raw:
            when = raw["when"]
        else:
            when = preset.when if preset is not None else None
        if when is not None:
            if not isinstance(when, str) or not when.strip():
                raise ValueError(f"Automation {rule_id}: when must be a CEL expression")
            try:
                _validate_cel_names(when)
                _cel_compile(when)
            except Exception as error:
                raise ValueError(
                    f"Automation {rule_id}: when is not valid CEL ({error})"
                ) from error
            try:
                _cel_evaluate(when, _sample_context())
            except ValueError as error:
                raise ValueError(f"Automation {rule_id}: {error}") from error
            except Exception:  # noqa: BLE001 - sample-only failure; runtime fails closed.
                pass
        batch_window, batch_max = _parse_batch(
            rule_id,
            raw.get("batch"),
            text,
            default_window=preset.batch_window if preset is not None else DEFAULT_BATCH_WINDOW,
        )
        max_attempts = raw.get("max_attempts", preset.max_attempts if preset is not None else 3)
        if type(max_attempts) is not int or not 1 <= max_attempts <= 10:
            raise ValueError(f"Automation {rule_id}: max_attempts must be 1 to 10")
        rules[rule_id] = Rule(
            id=rule_id,
            source=source,
            event_type=event_type,
            mode=mode,
            when=when,
            do=do,
            batch_window=batch_window,
            batch_max=batch_max,
            max_attempts=max_attempts,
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

    Stored YAML that no longer parses raises ValueError: callers fail
    closed (events drop as ``invalid_config``, GET intake 400s) instead
    of silently running the default rules. Saving valid YAML repairs it.
    """
    setting = factory_settings(project.config).get(SETTING_KEY)
    if isinstance(setting, dict) and isinstance(setting.get("yaml"), str):
        return (
            setting["yaml"],
            int(setting.get("version") or 0),
            parse_intake_yaml(setting["yaml"]),
        )
    return DEFAULT_YAML, 0, parse_intake_yaml(DEFAULT_YAML)


def intake_configured(project: Any) -> bool:
    """Whether intake YAML was saved for this project (not just the default).

    Unconfigured projects run the built-in observe defaults; either way
    intake YAML is the only admission policy.
    """
    setting = factory_settings(project.config).get(SETTING_KEY)
    return isinstance(setting, dict) and isinstance(setting.get("yaml"), str)


def current_rule(project: Any, rule_id: str) -> Rule | None:
    """The rule as configured now, for kill-switch rechecks at act time.

    Unconfigured or invalid config has no live rule, so queued live
    work is suppressed rather than acted on stale rules.
    """
    if not intake_configured(project):
        return None
    try:
        return current_config(project)[2].get(rule_id)
    except ValueError:
        return None


def budget_wakes_per_day(project: Any) -> int | None:
    """Hard daily Lead-wake cap from intake YAML, or None when unset."""
    try:
        text, _, _ = current_config(project)
    except ValueError:
        return None
    try:
        document = yaml.safe_load(text) or {}
    except yaml.YAMLError:
        return None
    budget = document.get("budget") if isinstance(document, dict) else None
    wakes = budget.get("wakes_per_day") if isinstance(budget, dict) else None
    return wakes if type(wakes) is int and wakes >= 1 else None


def _budget_key(day: int) -> str:
    return f"g:{_hash('wakes', day)}"


def reserve_wake(store: Any, project_id: str, cap: int) -> bool:
    """Atomically count one Lead wake today; False when the cap is spent."""
    key = _budget_key(now_seconds() // 86_400)
    for _ in range(10):
        captured: dict[str, Any] = {}

        def bump(
            payload: dict[str, Any], captured: dict[str, Any] = captured
        ) -> dict[str, Any] | None:
            captured.clear()
            used = int(payload.get("used") or 0)
            if used >= cap:
                return None
            captured.update(used=used + 1)
            return {"v": 1, "used": used + 1}

        if store.update_doc(project_id, INDEX_KIND, key, bump) and captured:
            return True
        doc = store.get_doc(project_id, INDEX_KIND, key)
        if doc is not None:
            if int(doc.payload.get("used") or 0) >= cap:
                return False
            continue
        if store.put_doc(project_id, INDEX_KIND, key, {"v": 1, "used": 1}, insert_only=True):
            return cap >= 1
    return False


def refund_wake(store: Any, project_id: str) -> None:
    """Give back a reserved wake that provably never landed."""
    key = _budget_key(now_seconds() // 86_400)
    store.update_doc(
        project_id,
        INDEX_KIND,
        key,
        lambda payload: {"v": 1, "used": max(0, int(payload.get("used") or 0) - 1)},
    )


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
            "number": number if kind in ("issue", "note") else 0,
            "labels": list(event.get("labels") or []),
            "confidential": bool(event.get("confidential")),
        },
        "pipeline": {"ref": event.get("branch") or "", "status": event.get("status") or ""},
        "slack": {
            "channel_id": event.get("channel_id") or "",
            "thread_ts": event.get("thread_ts") or "",
            "is_thread": bool(event.get("is_thread")),
        },
    }


def matching_rules(
    rules: dict[str, Rule],
    source: str,
    ev_type: str,
    *,
    pinned_rule_id: str | None = None,
) -> list[Rule]:
    """Rules targeting ``(source, ev_type)``, or only ``pinned_rule_id`` when pinned."""
    if pinned_rule_id is not None:
        rule = rules.get(pinned_rule_id)
        return (
            [rule]
            if rule is not None and rule.source == source and rule.event_type == ev_type
            else []
        )
    return [
        rule for rule in rules.values() if rule.source == source and rule.event_type == ev_type
    ]


def decide_for_rule(
    rule: Rule | None, context: dict[str, Any], hard_reason: str | None
) -> dict[str, Any]:
    """Gate decision for one ``(event, rule)`` pair; acting happens in the worker."""
    dropped = {"decision": "dropped", "rule": None, "mode": None, "action": None}
    type_name = context["event"]["type"]
    if type_name == "unmapped_event":
        return {**dropped, "reason": "unmapped_event"}
    if hard_reason:
        return {**dropped, "reason": hard_reason}
    if rule is None:
        if type_name in ("pipeline_succeeded", "pipeline_updated"):
            return {**dropped, "decision": "coalesced", "reason": "state_update"}
        return {**dropped, "reason": "no_rule"}
    base = {"rule": rule.id, "mode": rule.mode, "action": rule.action}
    required = None
    if type_name.startswith(("pipeline_", "mr_")) and not context["mr"]["number"]:
        required = "mr.number"
    elif type_name.startswith("issue_") and not context["issue"]["number"]:
        required = "issue.number"
    elif type_name.startswith("slack_") and not context["slack"]["channel_id"]:
        required = "slack.channel_id"
    elif type_name == "slack_thread_reply" and not context["slack"]["thread_ts"]:
        required = "slack.thread_ts"
    elif (
        type_name == "note_created"
        and not context["issue"]["number"]
        and not context["mr"]["number"]
    ):
        required = "entity.number"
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


def decide_all(
    rules: dict[str, Rule], context: dict[str, Any], hard_reason: str | None
) -> list[dict[str, Any]]:
    """Gate decisions for every automation matching one Factory event."""
    if context["event"]["type"] == "unmapped_event" or hard_reason:
        return [decide_for_rule(None, context, hard_reason)]
    matches = matching_rules(rules, context["event"]["source"], context["event"]["type"])
    if not matches:
        return [decide_for_rule(None, context, None)]
    return [decide_for_rule(rule, context, None) for rule in matches]


def decide(
    rules: dict[str, Rule], context: dict[str, Any], hard_reason: str | None
) -> dict[str, Any]:
    """First gate decision for one Factory event; acting happens in the worker."""
    return decide_all(rules, context, hard_reason)[0]


def hard_rule_reason(event: dict[str, Any], bot_username: str | None) -> str | None:
    """Hard rules CEL cannot override, on Factory fields only."""
    if event.get("synthetic_test"):
        return "synthetic_test"
    if event.get("confidential"):
        return "confidential"
    if event.get("is_bot"):
        return "bot_event"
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
        "source": event.get("source") or "",
        "entity_kind": event.get("entity_kind"),
        "type": type_name,
        "entity_number": event.get("entity_number"),
        "url": "" if confidential else event.get("url") or "",
        "external_ref": "" if confidential else event.get("url") or "",
        "title": "" if confidential else (event.get("title") or "")[:200],
        "status": event.get("status") or "",
        "actor": event.get("actor") or "",
        "failed_jobs": [job for job in event.get("failed_jobs") or [] if job],
        "project_ref": event.get("project_ref") or "",
        "branch": event.get("branch") or "",
        "commit": (event.get("commit") or "")[:12],
        "run_id": event.get("run_id"),
        "body": "" if confidential else (event.get("body") or "")[:2000],
        "channel_id": event.get("channel_id") or "",
        "thread_ts": event.get("thread_ts") or "",
        "team_id": event.get("team_id") or "",
        "reply_destination": event.get("reply_destination") or {},
    }


def _event_key(binding_id: str, source: str, external_id: str, rule_id: str | None = None) -> str:
    if rule_id is None:
        return _hash(binding_id, source, external_id)
    return _hash(binding_id, source, external_id, rule_id)


def _due_index_key(prefix: str, due: int, hashed: str) -> str:
    return f"{prefix}:{max(0, int(due)):010d}:{hashed}"


def _index_put(store: Any, project_id: str, key: str, payload: dict[str, Any]) -> bool:
    try:
        if store.put_doc(project_id, INDEX_KIND, key, {"v": 1, **payload}, insert_only=True):
            return True
        return store.get_doc(project_id, INDEX_KIND, key) is not None
    except Exception:
        _logger.warning("Couldn't write a channel index entry", exc_info=True)
        return False


def _index_delete(store: Any, project_id: str, key: str) -> None:
    try:
        store.delete_doc(project_id, INDEX_KIND, key)
    except Exception:
        _logger.warning("Couldn't delete a channel index entry", exc_info=True)


def _stream_index_key(payload: dict[str, Any], key: str) -> str:
    """Newest-first stream index key: inverted created_at + seq."""
    created = max(0, int(payload.get("created_at") or 0))
    seq = max(0, int(payload.get("seq") or 0))
    return f"s:{9_999_999_999 - created:010d}:{10**20 - 1 - seq:020d}:{key}"


def _sync_stream_index(store: Any, project_id: str, key: str, payload: dict[str, Any]) -> bool:
    return _index_put(store, project_id, _stream_index_key(payload, key), {"event_key": key})


def _ensure_stream_index(store: Any, project_id: str) -> None:
    """One-time backfill of stream index entries for pre-index rows."""
    marker = f"m:{_hash('stream-v2')}"
    try:
        if store.get_doc(project_id, INDEX_KIND, marker) is not None:
            return
    except Exception:  # noqa: BLE001 - listing falls back to a scan.
        return
    for item in _scan_all_docs(store, project_id, EVENT_KIND):
        if item.get("v") == 1:
            _sync_stream_index(store, project_id, item["key"], item)
    _index_put(store, project_id, marker, {"at": now_seconds()})


def _sync_event_index(store: Any, project_id: str, key: str, payload: dict[str, Any]) -> bool:
    """Queue index entry for a row's next due time; stale entries self-clean."""
    state = payload.get("state")
    if state in ("pending", "retrying"):
        due = int(payload.get("next_retry_at") or 0)
    elif state == "processing":
        due = int(payload.get("processing_started_at") or 0) + STALE_PROCESSING_SECONDS + 1
    else:
        return True
    return _index_put(
        store, project_id, _due_index_key("q", due, key), {"event_key": key, "due": due}
    )


def _get_docs_chunked(store: Any, project_id: str, kind: str, keys: list[str]) -> dict[str, Any]:
    """get_docs in PAGE_MAX chunks; the store refuses larger reads."""
    docs: dict[str, Any] = {}
    unique = list(dict.fromkeys(keys))
    for start in range(0, len(unique), PAGE_MAX):
        docs.update(store.get_docs(project_id, kind, unique[start : start + PAGE_MAX]))
    return docs


def _is_terminal(payload: dict[str, Any]) -> bool:
    """Finished rows only; pending/batching/retrying/processing never evict."""
    return payload.get("state") in ("done", "failed") and (
        payload.get("decision") in TERMINAL_DECISIONS
    )


def _claim_eviction(store: Any, project_id: str, key: str, seen: dict[str, Any]) -> bool:
    """Mark a terminal row evicting only if its state is unchanged since scan.

    Routed/action-failed/escalated/batched rows are never terminal here:
    deleting them would lose dedupe/replay evidence. The update callback
    rechecks state, decision and identity fields under the store's CAS, so
    a row that changed since the scan is left alone.
    """
    captured: dict[str, Any] = {}

    def claim(payload: dict[str, Any]) -> dict[str, Any] | None:
        captured.clear()
        if not _is_terminal(payload):
            return None
        if (payload.get("created_at"), payload.get("seq"), payload.get("binding_id")) != (
            seen.get("created_at"),
            seen.get("seq"),
            seen.get("binding_id"),
        ):
            return None
        updated = {**payload, "state": "evicting"}
        captured.update(updated)
        return updated

    try:
        return bool(store.update_doc(project_id, EVENT_KIND, key, claim) and captured)
    except Exception:
        _logger.warning("Couldn't claim a channel event for eviction", exc_info=True)
        return False


def evict_oldest_terminal(
    store: Any,
    project_id: str,
    *,
    binding_id: str | None = None,
    limit: int = EVICT_BATCH_MAX,
) -> int:
    """Evict oldest terminal event + stream-index rows; returns count evicted.

    Called only when a cap refuses a new event, so a flood keeps intake
    moving instead of refusing deliveries until TTL. Same-binding rows go
    first, so a noisy binding cannot evict a quiet binding's history while
    its own terminal rows remain. Orphan stream-index rows (event gone)
    are cleaned up and count toward the total. Business claims stay,
    preserving dedupe for evicted rows. The stream index is newest-first,
    so the oldest rows are its tail; scanning retains only that tail.
    """
    tail: list[tuple[str, str]] = []
    after: str | None = None
    try:
        while True:
            page = store.list_docs(
                project_id, INDEX_KIND, prefix="s:", after=after, limit=PAGE_MAX
            )
            tail.extend(
                (doc.key, doc.payload["event_key"])
                for doc in page.items
                if doc.payload.get("event_key")
            )
            tail = tail[-EVICT_SCAN_TAIL:]
            if page.next_cursor is None:
                break
            after = page.next_cursor
    except Exception:
        _logger.warning("Couldn't scan channel stream for eviction", exc_info=True)
        return 0
    docs = _get_docs_chunked(store, project_id, EVENT_KIND, [key for _, key in tail])
    candidates: list[dict[str, Any]] = []
    for index_key, key in tail:
        doc = docs.get(key)
        if doc is None:
            candidates.append(
                {
                    "index_key": index_key,
                    "key": key,
                    "orphan": True,
                    "binding_id": None,
                    "created_at": 0,
                    "seq": 0,
                }
            )
        elif _is_terminal(doc.payload):
            candidates.append(
                {
                    "index_key": index_key,
                    "key": key,
                    "orphan": False,
                    "binding_id": doc.payload.get("binding_id"),
                    "created_at": doc.payload.get("created_at") or 0,
                    "seq": doc.payload.get("seq") or 0,
                    "payload": doc.payload,
                }
            )
    # Oldest first (stream index key descending), then same-binding first.
    candidates.sort(key=lambda item: item["index_key"], reverse=True)
    candidates.sort(key=lambda item: item["binding_id"] != binding_id)
    evicted = 0
    for item in candidates[:limit]:
        try:
            if item["orphan"]:
                if store.delete_doc(project_id, INDEX_KIND, item["index_key"]):
                    evicted += 1
                continue
            if not _claim_eviction(store, project_id, item["key"], item["payload"]):
                continue
            if store.delete_doc(project_id, EVENT_KIND, item["key"]):
                _index_delete(store, project_id, item["index_key"])
                evicted += 1
            else:
                # Restore the claimed row so it is not stuck evicting.
                restored_state = item["payload"].get("state")
                store.update_doc(
                    project_id,
                    EVENT_KIND,
                    item["key"],
                    lambda payload, state=restored_state: {**payload, "state": state},
                )
        except Exception:
            _logger.warning("Couldn't evict a terminal channel event", exc_info=True)
    if evicted:
        _logger.warning(
            "Evicted %d oldest terminal channel events at cap for project %s",
            evicted,
            project_id,
        )
        if "channel_audit" in EVENT_STREAMS:
            try:
                store.append_events(
                    project_id,
                    "channel_audit",
                    [{"v": 1, "action": "channel_evicted", "count": evicted, "at": now_seconds()}],
                )
            except Exception:
                _logger.warning("Couldn't audit channel eviction", exc_info=True)
    return evicted


def _scan_index_due(store: Any, project_id: str, prefix: str) -> list[dict[str, Any]]:
    """Due index entries for *prefix*, oldest first, capped per scan.

    The cap keeps one drain tick bounded however deep the queue is; the
    next tick continues from the oldest remaining entries.
    """
    now = now_seconds()
    entries: list[dict[str, Any]] = []
    after: str | None = None
    while len(entries) < INDEX_SCAN_MAX:
        page = store.list_docs(
            project_id,
            INDEX_KIND,
            first_prefix=f"{prefix}:0000000000",
            last_prefix=f"{prefix}:{now:010d}",
            after=after,
            limit=100,
        )
        entries.extend({**doc.payload, "index_key": doc.key} for doc in page.items)
        if page.next_cursor is None:
            break
        after = page.next_cursor
    return entries[:INDEX_SCAN_MAX]


def _scan_all_docs(store: Any, project_id: str, kind: str) -> list[dict[str, Any]]:
    """Every document of a kind, paged. Backfill only; never the hot path."""
    docs: list[dict[str, Any]] = []
    after: str | None = None
    while True:
        page = store.list_docs(project_id, kind, after=after, limit=100)
        docs.extend({**doc.payload, "key": doc.key} for doc in page.items)
        if page.next_cursor is None:
            return docs
        after = page.next_cursor


def ensure_index(store: Any, project_id: str) -> None:
    """One-time backfill of index/claim/state docs from pre-index rows."""
    marker = f"m:{_hash('backfill-v1')}"
    try:
        if store.get_doc(project_id, INDEX_KIND, marker) is not None:
            return
    except Exception:  # noqa: BLE001 - index unavailable; hot path stays safe.
        return
    events = [item for item in _scan_all_docs(store, project_id, EVENT_KIND) if item.get("v") == 1]
    events.sort(key=lambda item: (item.get("created_at") or 0, item.get("seq") or 0))
    observe: dict[str, int] = {}
    for item in events:
        _sync_event_index(store, project_id, item["key"], item)
        if item.get("business_key") and item.get("decision") in ("routed", "batched", "retrying"):
            _index_put(
                store,
                project_id,
                f"b:{item['business_key']}",
                {"external_id": item.get("external_id"), "event_key": item["key"]},
            )
        if item.get("decision") in ("would_route", "would_batch") and item.get("rule_fingerprint"):
            fingerprint = item["rule_fingerprint"]
            observe[fingerprint] = observe.get(fingerprint, 0) + 1
        entity = item.get("entity_key") or ""
        if item.get("type") == "pipeline_succeeded":
            _reset_attempts(store, project_id, entity)
        elif (
            item.get("mode") == "live"
            and item.get("action") == "lead_forward"
            and item.get("decision") == "routed"
            and item.get("rule")
        ):
            summary = item.get("event") or {}
            record_attempt(
                store,
                project_id,
                item["rule"],
                entity,
                {
                    "at": item.get("created_at"),
                    "run_id": summary.get("run_id"),
                    "commit": summary.get("commit"),
                    "failed_jobs": summary.get("failed_jobs") or [],
                },
                batch_id=item.get("batch_id"),
            )
        elif item.get("decision") == "escalated" and item.get("rule"):
            mark_escalated(store, project_id, item["rule"], entity)
    for fingerprint, count in observe.items():
        _index_put(store, project_id, f"o:{fingerprint}", {"count": count})
    for batch in _scan_all_docs(store, project_id, BATCH_KIND):
        if batch.get("state") in ("pending", "flushing", "stamping"):
            due = max(int(batch.get("flush_at") or 0), int(batch.get("next_retry_at") or 0))
            _index_put(
                store,
                project_id,
                _due_index_key("f", due, batch["key"]),
                {"batch_key": batch["key"]},
            )
    _index_put(store, project_id, marker, {"at": now_seconds()})


def _attempt_state_key(entity_key: str) -> str:
    return f"a:{_hash(entity_key)}"


def _attempt_state(store: Any, project_id: str, entity_key: str) -> dict[str, Any]:
    doc = store.get_doc(project_id, INDEX_KIND, _attempt_state_key(entity_key))
    return dict(doc.payload.get("by_rule") or {}) if doc is not None else {}


def _update_attempt_state(store: Any, project_id: str, entity_key: str, change: Any) -> None:
    key = _attempt_state_key(entity_key)
    for _ in range(10):
        if store.update_doc(
            project_id,
            INDEX_KIND,
            key,
            lambda payload: {"v": 1, "by_rule": change(dict(payload.get("by_rule") or {}))},
        ):
            return
        if store.put_doc(
            project_id, INDEX_KIND, key, {"v": 1, "by_rule": change({})}, insert_only=True
        ):
            return


def record_attempt(
    store: Any,
    project_id: str,
    rule_name: str,
    entity_key: str,
    attempt: dict[str, Any],
    *,
    batch_id: str | None = None,
) -> None:
    def change(by_rule: dict[str, Any]) -> dict[str, Any]:
        entry = dict(by_rule.get(rule_name) or {"attempts": [], "escalated": False})
        if batch_id and any(item.get("batch_id") == batch_id for item in entry["attempts"]):
            return by_rule
        entry["attempts"] = [*entry["attempts"], {**attempt, "batch_id": batch_id}]
        by_rule[rule_name] = entry
        return by_rule

    _update_attempt_state(store, project_id, entity_key, change)


def mark_escalated(store: Any, project_id: str, rule_name: str, entity_key: str) -> None:
    def change(by_rule: dict[str, Any]) -> dict[str, Any]:
        entry = dict(by_rule.get(rule_name) or {"attempts": [], "escalated": False})
        entry["escalated"] = True
        by_rule[rule_name] = entry
        return by_rule

    _update_attempt_state(store, project_id, entity_key, change)


def _reset_attempts(store: Any, project_id: str, entity_key: str) -> None:
    _update_attempt_state(store, project_id, entity_key, lambda _by_rule: {})


def rule_fingerprint(rule: Rule) -> str:
    """Observe-proof identity: source+event+id+when+do+batch (mode excluded).

    Evidence gathered in observe only proves the exact rule that was
    observed; editing when/do/batch (or renaming) resets the proof, so
    a changed rule must be observed again before it may go live.
    """
    return _hash(
        rule.source,
        rule.event_type,
        rule.id,
        rule.when or "",
        rule.do,
        rule.batch_window or 0,
        rule.batch_max,
    )


def observe_count(store: Any, project_id: str, rule: Rule) -> int:
    ensure_index(store, project_id)
    doc = store.get_doc(project_id, INDEX_KIND, f"o:{rule_fingerprint(rule)}")
    return int(doc.payload.get("count") or 0) if doc is not None else 0


def _bump_observe_count(store: Any, project_id: str, rule: Rule) -> None:
    key = f"o:{rule_fingerprint(rule)}"
    for _ in range(10):
        if store.update_doc(
            project_id,
            INDEX_KIND,
            key,
            lambda payload: {"v": 1, "count": int(payload.get("count") or 0) + 1},
        ):
            return
        if store.put_doc(project_id, INDEX_KIND, key, {"v": 1, "count": 1}, insert_only=True):
            return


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
        # Only the digest is stored: the raw header is unbounded,
        # sender-chosen text and must not land in documents or views.
        external_id = (
            hashlib.sha256(delivery_id.encode()).hexdigest()
            if delivery_id
            else hashlib.sha256(
                f"{event.get('entity_kind')}|{event.get('entity_number')}|{event.get('commit')}"
                f"|{time.time()}".encode()
            ).hexdigest()
        )
        key = _event_key(binding_id, source, external_id)
        entity_key = event.get("entity_key") or (
            f"{binding_id}:{source}:{event.get('entity_kind')}:{event.get('entity_number')}"
        )
        pending_event = dict(event)
        if pending_event.get("confidential"):
            pending_event.update(title="", body="", url="", labels=[])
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
        evicted = 0
        try:
            inserted = store.put_doc(project.id, EVENT_KIND, key, payload, insert_only=True)
        except BetaCapError:
            evicted = evict_oldest_terminal(store, project.id, binding_id=binding_id)
            if not evicted:
                raise
            inserted = store.put_doc(project.id, EVENT_KIND, key, payload, insert_only=True)
        if inserted:
            indexed = _sync_event_index(store, project.id, key, payload)
            indexed = _sync_stream_index(store, project.id, key, payload) and indexed
            if not indexed:
                evicted += evict_oldest_terminal(store, project.id, binding_id=binding_id)
                _sync_event_index(store, project.id, key, payload)
                _sync_stream_index(store, project.id, key, payload)
        if not inserted:
            captured: dict[str, Any] = {}

            def count_duplicate(current: dict[str, Any]) -> dict[str, Any]:
                captured.clear()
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
                _sync_event_index(store, project.id, key, payload)
                _sync_stream_index(store, project.id, key, payload)
        register_project(project.id, store)
        return {
            "key": key,
            "inserted": bool(inserted),
            "payload": payload,
            "entity_key": entity_key,
            "evicted": evicted,
        }
    except Exception:
        _logger.warning("Couldn't enqueue a channel event", exc_info=True)
        return None


def _enqueue_fanout_sibling(
    store: Any,
    project: Any,
    claim: dict[str, Any],
    event: dict[str, Any],
    rule_id: str,
) -> None:
    """Insert an idempotent sibling row pinned to *rule_id* for multi-match fan-out."""
    parent = claim["payload"]
    binding_id = parent.get("binding_id") or ""
    source = parent.get("source") or event.get("source") or "unknown"
    external_id = parent.get("external_id") or ""
    key = _event_key(binding_id, source, external_id, rule_id)
    now = now_seconds()
    sibling = {
        "v": 1,
        "source": source,
        "external_id": external_id,
        "entity_key": parent.get("entity_key") or claim.get("entity_key"),
        "type": parent.get("type") or event_type(event),
        "actor": parent.get("actor") or event.get("actor") or "",
        "decision": "pending",
        "state": "pending",
        "attempts": 0,
        "next_retry_at": now,
        "last_error": None,
        "reason": "queued",
        "rule": rule_id,
        "mode": None,
        "action": None,
        "config_version": None,
        "business_key": None,
        "duplicate_count": 0,
        "created_at": now,
        "seq": time.time_ns(),
        "binding_id": binding_id,
        "delivery_id": parent.get("delivery_id") or external_id,
        "pinned_rule_id": rule_id,
        "parent_event_key": claim["key"],
        "channels_done": False,
        "legacy_done": False,
        "pending_event": dict(event),
        "event": parent.get("event") or event_summary(event, event_type(event)),
    }
    try:
        try:
            inserted = store.put_doc(project.id, EVENT_KIND, key, sibling, insert_only=True)
        except BetaCapError:
            evicted = evict_oldest_terminal(store, project.id, binding_id=binding_id)
            if not evicted:
                raise
            inserted = store.put_doc(project.id, EVENT_KIND, key, sibling, insert_only=True)
        if inserted:
            indexed = _sync_event_index(store, project.id, key, sibling)
            indexed = _sync_stream_index(store, project.id, key, sibling) and indexed
            if not indexed:
                evict_oldest_terminal(store, project.id, binding_id=binding_id)
                _sync_event_index(store, project.id, key, sibling)
                _sync_stream_index(store, project.id, key, sibling)
        register_project(project.id, store)
    except Exception:
        _logger.warning("Couldn't enqueue fan-out sibling for rule %s", rule_id, exc_info=True)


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
        version, rules = 0, {}
        context = cel_context(event, is_bot=False)
        fields = {
            "decision": "dropped",
            "gate_decision": "dropped",
            "reason": "invalid_config",
            "rule": None,
            "rule_fingerprint": None,
            "mode": "observe",
            "action": None,
            "rule_do": None,
            "rule_batch_window": None,
            "rule_batch_max": None,
            "rule_max_attempts": None,
            "config_version": version,
            "business_key": None,
            "context": context,
            "hard_reason": hard_rule_reason(event, binding.get("bot_username")),
            "event": event_summary(event, context["event"]["type"]),
        }
        update_event(store, project.id, claim["key"], **fields)
        return {**claim, "payload": {**claim["payload"], **fields}, "rule": None, "version": 0}
    bot = binding.get("bot_username")
    bot_user_id = binding.get("bot_user_id")
    context = cel_context(
        event,
        is_bot=bool(
            event.get("is_bot")
            or (bot and event.get("actor") == bot)
            or (bot_user_id and event.get("actor") == bot_user_id)
        ),
    )
    hard = hard_rule_reason(event, bot)
    if context["event"]["type"] == "unmapped_event" or hard:
        rule = None
        outcome = decide_for_rule(None, context, hard)
    else:
        pinned = claim["payload"].get("pinned_rule_id")
        matches = matching_rules(
            rules,
            context["event"]["source"],
            context["event"]["type"],
            pinned_rule_id=pinned,
        )
        if len(matches) > 1:
            for sib_rule in matches[1:]:
                _enqueue_fanout_sibling(store, project, claim, event, sib_rule.id)
        rule = matches[0] if matches else None
        outcome = decide_for_rule(rule, context, None)
    business_key = None
    if (
        rule is not None
        and context["event"]["type"] == "pipeline_failed"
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
                    rule.id,
                )
            ).encode()
        ).hexdigest()[:32]
    if business_key and outcome["decision"] in ("routed", "batched"):
        # Atomic claim: insert-only wins; a fresh delivery of the same
        # pipeline+commit+automation coalesces instead of acting a second time.
        external_id = claim["payload"].get("external_id")
        won = store.put_doc(
            project.id,
            INDEX_KIND,
            f"b:{business_key}",
            {"v": 1, "external_id": external_id, "event_key": claim["key"]},
            insert_only=True,
        )
        if not won:
            existing = store.get_doc(project.id, INDEX_KIND, f"b:{business_key}")
            owner = existing.payload.get("external_id") if existing is not None else None
            if owner != external_id:
                outcome = {**outcome, "decision": "coalesced", "reason": "duplicate_business_key"}
    fields = {
        "decision": outcome["decision"],
        "gate_decision": outcome["decision"],
        "reason": outcome["reason"],
        "rule": outcome["rule"],
        "rule_fingerprint": rule_fingerprint(rule) if rule is not None else None,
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
    if outcome["decision"] in ("would_route", "would_batch") and rule is not None:
        _bump_observe_count(store, project.id, rule)
    if context["event"]["type"] == "pipeline_succeeded" and not claim["payload"].get(
        "parent_event_key"
    ):
        _reset_attempts(store, project.id, claim["payload"].get("entity_key") or "")
    return {**claim, "payload": {**claim["payload"], **fields}, "rule": rule, "version": version}


def attempt_history(
    store: Any,
    project_id: str,
    rule_name: str,
    entity_key: str,
) -> list[dict[str, Any]]:
    """Acted live wakes for rule+entity since the last pipeline success.

    Maintained in an index state doc at act time, so counting never scans
    the stream. Observe rows never count. One batch flush counts once.
    """
    ensure_index(store, project_id)
    entry = _attempt_state(store, project_id, entity_key).get(rule_name) or {}
    return [
        {key: item.get(key) for key in ("at", "run_id", "commit", "failed_jobs")}
        for item in entry.get("attempts") or []
    ]


def escalated_since_success(store: Any, project_id: str, rule_name: str, entity_key: str) -> bool:
    ensure_index(store, project_id)
    entry = _attempt_state(store, project_id, entity_key).get(rule_name) or {}
    return bool(entry.get("escalated"))


def event_waiting_for_remote_host(payload: dict[str, Any], now: int) -> bool:
    """True while a deferred live Lead event still waits for its owner replica."""
    wait_since = payload.get("remote_wait_since")
    return (
        payload.get("state") == "pending"
        and payload.get("mode") == "live"
        and payload.get("gate_decision") == "routed"
        and wait_since is not None
        and (now - int(wait_since)) < REMOTE_HOST_FALLBACK_SECONDS
    )


def due_events(
    store: Any, project_id: str, *, skip_remote_deferred: bool = False
) -> list[dict[str, Any]]:
    """Due pending/retrying/stale events, oldest first, via the queue index.

    Index entries are time-prefixed, so due work is a key-range read that
    cannot starve behind newer rows however large the stream grows.
    Stale entries (row done, rescheduled, gone) are deleted as met.
    """
    ensure_index(store, project_id)
    now = now_seconds()
    entries = _scan_index_due(store, project_id, "q")
    keys = [entry["event_key"] for entry in entries if entry.get("event_key")]
    docs = _get_docs_chunked(store, project_id, EVENT_KIND, keys)
    due: list[dict[str, Any]] = []
    for entry in entries:
        key = entry.get("event_key")
        doc = docs.get(key) if key else None
        if doc is None:
            _index_delete(store, project_id, entry["index_key"])
            continue
        payload = doc.payload
        state = payload.get("state")
        is_due = (
            state in ("pending", "retrying") and int(payload.get("next_retry_at") or 0) <= now
        ) or (
            state == "processing"
            and int(payload.get("processing_started_at") or 0) < (now - STALE_PROCESSING_SECONDS)
        )
        if payload.get("batch_id") and payload.get("channels_done"):
            is_due = False
        if not is_due:
            _index_delete(store, project_id, entry["index_key"])
            _sync_event_index(store, project_id, key, payload)
            continue
        if skip_remote_deferred and event_waiting_for_remote_host(payload, now):
            continue
        due.append({**payload, "key": key})
    due.sort(key=lambda item: (item.get("created_at") or 0, item.get("seq") or 0))
    return due[:DUE_PAGE]


def claim_processing(store: Any, project_id: str, key: str) -> dict[str, Any] | None:
    """Claim one due event for this worker; only one claimer wins."""
    captured: dict[str, Any] = {}

    def claim(payload: dict[str, Any]) -> dict[str, Any] | None:
        captured.clear()  # CAS may replay; only the final call counts.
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
            "claim_token": uuid.uuid4().hex,
        }
        captured.update(updated)
        return updated

    try:
        if store.update_doc(project_id, EVENT_KIND, key, claim) and captured:
            _sync_event_index(store, project_id, key, captured)
            return {**captured, "key": key}
    except Exception:
        _logger.warning("Couldn't claim a channel event", exc_info=True)
    return None


def schedule_retry(
    store: Any,
    project_id: str,
    key: str,
    payload: dict[str, Any],
    reason: str,
    *,
    expect_token: str | None = None,
) -> bool:
    """Back off a known-not-acted failure; False when attempts are spent."""
    attempts = int(payload.get("attempts") or 0)
    if attempts >= MAX_ATTEMPTS:
        finish_event(
            store,
            project_id,
            key,
            decision="action_failed",
            state="failed",
            reason=reason,
            last_error=reason,
            expect_token=expect_token,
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
        expect_token=expect_token,
    )
    return True


def defer_event_for_remote_host(
    store: Any,
    project_id: str,
    key: str,
    *,
    expect_token: str | None = None,
) -> bool:
    """Release a live Lead event back to pending without spending an attempt.

    Lets the replica holding Lead's host claim it on its next tick while
    recording ``remote_wait_since`` so a fallback claim still runs after
    ``REMOTE_HOST_FALLBACK_SECONDS`` if the owner never picks it up.
    """
    captured: dict[str, Any] = {}

    def release(payload: dict[str, Any]) -> dict[str, Any] | None:
        captured.clear()
        if expect_token is not None and payload.get("claim_token") != expect_token:
            return None
        now = now_seconds()
        updated = {
            **payload,
            "state": "pending",
            "attempts": max(0, int(payload.get("attempts") or 0) - 1),
            "processing_started_at": None,
            "stale_reclaim": False,
            "remote_wait_since": int(payload.get("remote_wait_since") or now),
            "next_retry_at": now,
        }
        captured.update(updated)
        return updated

    try:
        if store.update_doc(project_id, EVENT_KIND, key, release) and captured:
            _sync_event_index(store, project_id, key, captured)
            return True
    except Exception:
        _logger.warning("Couldn't defer a channel event for remote host", exc_info=True)
    return False


def finish_event(
    store: Any, project_id: str, key: str, *, expect_token: str | None = None, **fields: Any
) -> bool:
    state = fields.pop("state", "done")
    done = update_event(
        store,
        project_id,
        key,
        state=state,
        next_retry_at=None,
        pending_event=None,
        expect_token=expect_token,
        **fields,
    )
    if done and fields.get("decision") == "action_failed":
        _release_business_claim(store, project_id, key)
    return done


def _release_business_claim(store: Any, project_id: str, event_key: str) -> None:
    """Final failure frees the business claim so a fresh delivery can retry."""
    doc = store.get_doc(project_id, EVENT_KIND, event_key)
    business_key = doc.payload.get("business_key") if doc is not None else None
    if not business_key:
        return
    claim = store.get_doc(project_id, INDEX_KIND, f"b:{business_key}")
    if claim is not None and claim.payload.get("event_key") == event_key:
        _index_delete(store, project_id, f"b:{business_key}")


def update_event(
    store: Any, project_id: str, key: str, *, expect_token: str | None = None, **fields: Any
) -> bool:
    captured: dict[str, Any] = {}

    def change(payload: dict[str, Any]) -> dict[str, Any] | None:
        captured.clear()
        if expect_token is not None and payload.get("claim_token") != expect_token:
            return None  # A newer claimer owns this row; stale stamps lose.
        updated = {**payload, **fields}
        captured.update(updated)
        return updated

    try:
        if store.update_doc(project_id, EVENT_KIND, key, change) and captured:
            _sync_event_index(store, project_id, key, captured)
            return True
    except Exception:
        _logger.warning("Couldn't update a channel event", exc_info=True)
    return False


def _batch_key(project_id: str, rule_name: str, entity_key: str) -> str:
    return hashlib.sha256(f"{project_id}|{rule_name}|{entity_key}".encode()).hexdigest()[:32]


def _stamp_event(store: Any, project_id: str, key: str, **fields: Any) -> bool:
    """Stamp a row, retrying transient store failures; never swallow silently."""
    for attempt in range(5):
        if update_event(store, project_id, key, **fields):
            return True
        time.sleep(0.02 * (attempt + 1))
    _logger.warning("Couldn't stamp channel event %s after retries", key)
    return False


def _batch_stale(batch: dict[str, Any]) -> bool:
    return batch.get("state") in ("flushing", "stamping") and int(batch.get("flushed_at") or 0) < (
        now_seconds() - BATCH_LEASE_SECONDS
    )


def _settle_reclaimed_batch(store: Any, project_id: str, batch: dict[str, Any]) -> None:
    """Settle a batch reclaimed after its flusher died.

    A ``stamping`` batch already acted: re-stamp its stored outcome only.
    A ``flushing`` batch may have acted: outcome unknown, never re-act.
    """
    if batch.get("state") == "stamping" or batch.get("stored_outcome"):
        outcome = dict(batch.get("stored_outcome") or {})
        finish_batch(store, project_id, batch, **outcome)
    else:
        finish_batch(store, project_id, batch, decision="action_failed", reason="outcome_unknown")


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
    summary.pop("body", None)
    for _attempt in range(50):
        existing = store.get_doc(project.id, BATCH_KIND, key)
        if existing is None:
            opened = now_seconds()
            batch = {
                "v": 1,
                "batch_id": _hash(key, opened, uuid.uuid4().hex),
                "state": "pending",
                "binding_id": binding_id,
                "rule": rule.name,
                "event_type": rule.event_type,
                "entity_key": claim["entity_key"],
                "action": rule.action,
                "do": rule.do,
                "config_version": claim.get("version") or claim["payload"].get("config_version"),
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
                _index_put(
                    store,
                    project.id,
                    _due_index_key("f", batch["flush_at"], key),
                    {"batch_key": key},
                )
                _stamp_event(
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
            if _batch_stale(batch):
                reclaimed = claim_batch_flush(store, project.id, key)
                if reclaimed is not None:
                    _settle_reclaimed_batch(store, project.id, reclaimed)
                continue
            time.sleep(0.02)  # A flush is finishing; then a fresh batch opens.
            continue
        if any(item.get("event_key") == claim["key"] for item in batch.get("events") or []):
            return {**batch, "key": key}
        if len(batch.get("events") or []) >= int(batch.get("max") or rule.batch_max):
            # Full: refuse the append (caller retries into the next
            # batch) instead of growing this payload past its max.
            return None
        captured: dict[str, Any] = {}

        def append(
            payload: dict[str, Any], captured: dict[str, Any] = captured
        ) -> dict[str, Any] | None:
            captured.clear()
            if payload.get("state") != "pending":
                return None
            if any(item.get("event_key") == claim["key"] for item in payload.get("events") or []):
                captured.update(payload)
                return None
            if len(payload.get("events") or []) >= int(payload.get("max") or rule.batch_max):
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
            _stamp_event(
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
    """Claim a batch for flushing; only one flusher wins, stale leases reclaim."""
    captured: dict[str, Any] = {}

    def claim(payload: dict[str, Any]) -> dict[str, Any] | None:
        captured.clear()
        state = payload.get("state")
        if state == "pending":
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
                "claim_token": uuid.uuid4().hex,
                "reclaimed": False,
            }
        elif _batch_stale(payload):
            updated = {
                **payload,
                "flushed_at": now_seconds(),
                "claim_token": uuid.uuid4().hex,
                "reclaimed": True,
            }
        else:
            return None
        captured.update(updated)
        return updated

    try:
        if store.update_doc(project_id, BATCH_KIND, key, claim) and captured:
            return {**captured, "key": key}
    except Exception:
        _logger.warning("Couldn't claim a channel batch flush", exc_info=True)
    return None


def pending_batches(store: Any, project_id: str) -> list[dict[str, Any]]:
    """Due batches via the flush index, including stale flushing/stamping."""
    ensure_index(store, project_id)
    entries = _scan_index_due(store, project_id, "f")
    keys = [entry["batch_key"] for entry in entries if entry.get("batch_key")]
    docs = _get_docs_chunked(store, project_id, BATCH_KIND, keys)
    batches: list[dict[str, Any]] = []
    seen: set[str] = set()
    for entry in entries:
        key = entry.get("batch_key")
        if not key or key in seen:
            continue
        seen.add(key)
        doc = docs.get(key)
        if doc is None:
            _index_delete(store, project_id, entry["index_key"])
            continue
        batch = doc.payload
        if batch.get("state") == "pending" or _batch_stale(batch):
            batches.append({**batch, "key": key})
        elif batch.get("state") not in ("flushing", "stamping"):
            _index_delete(store, project_id, entry["index_key"])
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
    token = batch.get("claim_token")

    def reschedule(payload: dict[str, Any]) -> dict[str, Any] | None:
        if token is not None and payload.get("claim_token") != token:
            return None
        return {**payload, "state": "pending", "next_retry_at": next_retry, "last_error": reason}

    try:
        if store.update_doc(project_id, BATCH_KIND, batch["key"], reschedule):
            _index_put(
                store,
                project_id,
                _due_index_key("f", next_retry, batch["key"]),
                {"batch_key": batch["key"]},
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


def defer_batch_for_remote_host(store: Any, project_id: str, batch: dict[str, Any]) -> bool:
    """Release a claimed batch back to pending without spending an attempt."""
    token = batch.get("claim_token")
    captured: dict[str, Any] = {}

    def release(payload: dict[str, Any]) -> dict[str, Any] | None:
        captured.clear()
        if token is not None and payload.get("claim_token") != token:
            return None
        now = now_seconds()
        updated = {
            **payload,
            "state": "pending",
            "attempts": max(0, int(payload.get("attempts") or 0) - 1),
            "remote_wait_since": int(payload.get("remote_wait_since") or now),
            "next_retry_at": now,
        }
        captured.update(updated)
        return updated

    try:
        if store.update_doc(project_id, BATCH_KIND, batch["key"], release) and captured:
            due = int(captured["next_retry_at"])
            _index_put(
                store,
                project_id,
                _due_index_key("f", due, batch["key"]),
                {"batch_key": batch["key"]},
            )
            return True
    except Exception:
        _logger.warning("Couldn't defer a channel batch for remote host", exc_info=True)
    return False


def finish_batch(store: Any, project_id: str, batch: dict[str, Any], **outcome: Any) -> bool:
    """Stamp every batched row with the flush outcome, then free the group.

    The outcome is stored on the batch (``stamping``) before rows are
    stamped, so a crash mid-stamp re-stamps only and never re-acts.
    Stamp failures keep the batch for reclaim instead of being swallowed.
    """
    state = outcome.pop("state", "done")
    token = batch.get("claim_token")
    stored = {**outcome, "state": state}
    captured: dict[str, Any] = {}

    def begin(payload: dict[str, Any]) -> dict[str, Any] | None:
        captured.clear()
        if token is not None and payload.get("claim_token") != token:
            return None
        updated = {**payload, "state": "stamping", "stored_outcome": stored}
        captured.update(updated)
        return updated

    try:
        if not store.update_doc(project_id, BATCH_KIND, batch["key"], begin):
            return False
    except Exception:
        _logger.warning("Couldn't store a channel batch outcome", exc_info=True)
        return False
    batch = {**captured, "key": batch["key"]}
    stamped = True
    for item in batch.get("events") or []:
        if item.get("event_key"):
            stamped = (
                _stamp_event(
                    store,
                    project_id,
                    item["event_key"],
                    state=state,
                    next_retry_at=None,
                    pending_event=None,
                    channels_done=True,
                    legacy_done=True,
                    suppress_legacy=True,
                    **outcome,
                )
                and stamped
            )
    if not stamped:
        return False
    try:
        store.delete_doc(project_id, BATCH_KIND, batch["key"])
    except Exception:
        _logger.warning("Couldn't clear a flushed channel batch", exc_info=True)
        return False
    if fields_decision := outcome.get("decision"):
        if fields_decision == "action_failed":
            for item in batch.get("events") or []:
                if item.get("event_key"):
                    _release_business_claim(store, project_id, item["event_key"])
    return True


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
        external_ref = item.get("external_ref") or item.get("url")
        if external_ref:
            line += f"; external_ref: {external_ref}"
        destination = item.get("reply_destination") or {}
        if destination:
            line += f"; reply_destination: {destination}"
        if item.get("body"):
            line += f"; body: {item['body']}"
        lines.append(defuse_tags(line, WRAPPER_TAGS))
    count = len(summaries)
    raw_source = summaries[0].get("source") if summaries else None
    source_name = {"gitlab": "GitLab", "slack": "Slack"}.get(raw_source or "", "Channel")
    header = f"[Channels rule {rule_name}, intake v{version}] " + (
        f"{count} {source_name} events batched:" if count > 1 else f"{source_name} event:"
    )
    body = fenced_data("CHANNEL_EVENT", f"{source_name} webhook", "\n".join(lines))
    return f"{header}\n{body}\n\nInstruction: {instruction}"


def _all_events(store: Any, project_id: str) -> list[dict[str, Any]]:
    """Newest STREAM_SCAN_MAX events, via the time-ordered stream index.

    Hash-ordered doc listing would return an arbitrary subset past the
    cap; the index guarantees the newest rows (incl. escalations) and a
    true last-100 for intake testing.
    """
    _ensure_stream_index(store, project_id)
    keys: list[str] = []
    after: str | None = None
    while len(keys) < STREAM_SCAN_MAX:
        page = store.list_docs(project_id, INDEX_KIND, prefix="s:", after=after, limit=PAGE_MAX)
        keys.extend(doc.payload["event_key"] for doc in page.items if doc.payload.get("event_key"))
        if page.next_cursor is None:
            break
        after = page.next_cursor
    if not keys:  # Index unavailable/empty: bounded scan fallback.
        events: list[dict[str, Any]] = []
        cursor: str | None = None
        while len(events) < STREAM_SCAN_MAX:
            page = store.list_docs(project_id, EVENT_KIND, after=cursor, limit=PAGE_MAX)
            events.extend(doc.payload for doc in page.items if doc.payload.get("v") == 1)
            if page.next_cursor is None:
                break
            cursor = page.next_cursor
    else:
        docs = _get_docs_chunked(store, project_id, EVENT_KIND, keys[:STREAM_SCAN_MAX])
        events = [docs[key].payload for key in keys[:STREAM_SCAN_MAX] if key in docs]
        events = [item for item in events if item.get("v") == 1]
    events.sort(key=lambda item: (item.get("created_at") or 0, item.get("seq") or 0), reverse=True)
    return events[:STREAM_SCAN_MAX]


def _event_view(payload: dict[str, Any]) -> dict[str, Any]:
    return {
        key: payload.get(key)
        for key in (
            "source",
            "binding_id",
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


class RollbackInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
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
        binding_id: str | None = None,
        limit: int = Query(default=50, ge=1, le=PAGE_MAX),
        offset: int = Query(default=0, ge=0),
    ) -> dict[str, Any]:
        def load() -> dict[str, Any]:
            register_project(caller.project.id)
            events = _all_events(request.app.state.factory.beta, caller.project.id)
            events.sort(
                key=lambda item: (item.get("created_at") or 0, item.get("seq") or 0),
                reverse=True,
            )
            if binding_id is not None:
                events = [item for item in events if item.get("binding_id") == binding_id]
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
        try:
            text, version, _ = current_config(caller.project)
        except ValueError as error:
            raise OmnigentError(
                f"Stored intake YAML is invalid: {error}. Save valid YAML to repair.",
                code=ErrorCode.INVALID_INPUT,
            ) from error
        setting = factory_settings(caller.project.config).get(SETTING_KEY) or {}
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
                # Repair path: invalid stored YAML has no live rules to
                # guard against; the valid save below replaces it.
                setting_now = factory_settings(caller.project.config).get(SETTING_KEY) or {}
                current_text = ""
                version = int(setting_now.get("version") or 0)
                old_rules = {}
            # Small batches: one rule live at a time, with observe evidence.
            newly_live = [
                rule
                for rule_id, rule in new_rules.items()
                if rule.mode == "live"
                and (rule_id not in old_rules or old_rules[rule_id].mode != "live")
            ]
            store = request.app.state.factory.beta
            observe_counts = {
                rule.name: observe_count(store, caller.project.id, rule) for rule in newly_live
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
                "previous_yaml": current_text if version and current_text else None,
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
    async def rollback(
        request: Request, caller: manager, body: RollbackInput | None = None
    ) -> dict[str, Any]:
        confirm = bool(body and body.confirm_multi_live)

        def save() -> dict[str, Any]:
            setting = factory_settings(caller.project.config).get(SETTING_KEY) or {}
            previous = setting.get("previous_yaml")
            if not previous:
                raise OmnigentError("No previous intake config", code=ErrorCode.CONFLICT)
            # Rollback is a save: same small-batch guard and audit as PUT.
            try:
                new_rules = parse_intake_yaml(previous)
            except ValueError as error:
                raise OmnigentError(str(error), code=ErrorCode.INVALID_INPUT) from error
            try:
                _, version, old_rules = current_config(caller.project)
            except ValueError:
                version = int(setting.get("version") or 0)
                old_rules = {}
            newly_live = [
                rule
                for rule_id, rule in new_rules.items()
                if rule.mode == "live"
                and (rule_id not in old_rules or old_rules[rule_id].mode != "live")
            ]
            store = request.app.state.factory.beta
            observe_counts = {
                rule.name: observe_count(store, caller.project.id, rule) for rule in newly_live
            }
            unproven = [rule.name for rule in newly_live if observe_counts[rule.name] == 0]
            if newly_live and (len(newly_live) > 1 or unproven) and not confirm:
                names = ", ".join(
                    f"{rule.name} (observe decisions: {observe_counts[rule.name]})"
                    for rule in newly_live
                )
                raise OmnigentError(
                    f"Small batches: this rollback flips {len(newly_live)} rule(s) live: {names}. "
                    "Flip one proven rule at a time, or confirm to proceed.",
                    code=ErrorCode.CONFLICT,
                )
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
            try:
                store.append_events(
                    caller.project.id,
                    "channel_audit",
                    [
                        {
                            "v": 1,
                            "action": "intake_rollback",
                            "version": version + 1,
                            "actor": caller.user_id,
                            "rules_live": [rule.name for rule in newly_live],
                            "observe_counts": observe_counts,
                            "confirmed": confirm,
                        }
                    ],
                )
            except Exception:
                _logger.warning("Couldn't audit an intake rollback", exc_info=True)
            return {"yaml": previous, "version": version + 1, "observe_only": False}

        return await asyncio.to_thread(save)

    @router.post(base + "/intake/test")
    async def test_intake(request: Request, body: IntakeInput, caller: manager) -> dict[str, Any]:
        def run() -> dict[str, Any]:
            try:
                rules = parse_intake_yaml(body.yaml)
            except ValueError as error:
                raise OmnigentError(str(error), code=ErrorCode.INVALID_INPUT) from error
            events = _all_events(request.app.state.factory.beta, caller.project.id)[:100]
            results = []
            for item in events:
                if item.get("parent_event_key"):
                    continue  # Fan-out siblings share the primary event's context.
                if not isinstance(item.get("context"), dict):
                    continue  # Pending rows have no gate context yet.
                outcomes = decide_all(rules, item["context"], item.get("hard_reason"))
                for index, outcome in enumerate(outcomes):
                    results.append(
                        {
                            "external_id": item.get("external_id"),
                            "type": item.get("type"),
                            "before": item.get("decision") if index == 0 else None,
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
