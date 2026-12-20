"""The beta document kinds and event streams, with the limits the store enforces.

This is the one registry of stored codes: features add their entries here and keep
none of their own. Codes are stored and imported by name, so entries are append-only:
never rename, reuse or renumber one. Codes below 100 are the store's own.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from enum import Enum
from functools import cached_property


class Scope(Enum):
    """Where a kind's documents live."""

    #: Under the project's own id, so they go with the project.
    PROJECT = "project"
    #: Under each user's own scope id, so each user has their own caps and counters.
    USER = "user"
    #: Under the workspace's scope id, shared by all of the workspace's projects.
    WORKSPACE = "workspace"


@dataclass(frozen=True)
class KeyPart:
    """One ``:``-separated part of a document key.

    :param name: How the part reads in a key format, e.g. ``"id"``.
    :param pattern: The regular expression the part must match in full.
    :param example: A value it matches.
    """

    name: str
    pattern: str
    example: str


#: A uuid in its bare 32-character hex form.
ID = KeyPart("id", "[0-9a-f]{32}", "6f1c0b8e2d4a4f0e9b7a3c5d1e2f4a6b")
#: A sha256 hex digest, cut to its first 32 characters.
HASH = KeyPart("hash", "[0-9a-f]{32}", "9f86d081884c7d659a2feaa0c55ad015")
#: A non-negative integer, such as a revision or a position. Its width varies, so keys
#: don't sort by its value.
REVISION = KeyPart("revision", "0|[1-9][0-9]{0,17}", "1")
#: A UTC day, counted in days since the Unix epoch and padded with zeros to six digits,
#: so keys sort by day.
DAY = KeyPart("day", "[0-9]{6}", "020790")


def external_id(name: str, pattern: str, example: str) -> KeyPart:
    """An id another system issued, in the form *pattern* matches in full."""
    return KeyPart(name, pattern, example)


def literal(text: str) -> KeyPart:
    """A fixed word defined in code."""
    return KeyPart(repr(text), re.escape(text), text)


GIT_SHA = external_id("git_sha", "[0-9a-f]{40}", "0123456789abcdef0123456789abcdef01234567")
SLACK_ID = external_id("slack_id", "[A-Z0-9]{1,32}", "C0123456789")
SLACK_TS = external_id("slack_ts", r"[0-9]{1,12}\.[0-9]{1,8}", "1700000000.000100")
#: Top-level hourly reply markers use this non-numeric thread component, never a Slack timestamp.
SLACK_TOP_LEVEL = "top-level"
#: A session id in its public form, kept as an opaque token and never parsed.
SESSION_ID = external_id("session_id", "[0-9A-Za-z_-]{1,64}", "0e5d2c9a7b8f4e3d9c1a2b3c4d5e6f70")

#: An opaque id for one reply from a deployment's reply tool.
REPLY_ID = external_id("reply_id", "[0-9a-z-]{1,64}", "reply-0e5d2c9a7b8f")
#: An hourly marker prefix, padded so that keys sort by UTC hour.
HOUR = KeyPart("hour", "h[0-9]{7}", "h0500000")


@dataclass(frozen=True)
class KeyFormat:
    """The keys a document kind allows: any one of *shapes*, its parts joined by ``:``.

    Keys are stored as plain text and indexed, so they hold only opaque values: ids,
    hashes, revisions, other systems' ids and fixed words. A name, title, path, URL or
    anything a person or agent wrote goes in the encrypted payload instead.
    """

    shapes: tuple[tuple[KeyPart, ...], ...]

    @cached_property
    def _pattern(self) -> re.Pattern[str]:
        return re.compile(
            "|".join(
                "(?:" + ":".join(f"(?:{part.pattern})" for part in shape) + ")"
                for shape in self.shapes
            )
        )

    def matches(self, key: str) -> bool:
        """Whether *key* has one of this format's shapes."""
        return self._pattern.fullmatch(key) is not None

    def example(self) -> str:
        """A key of the first shape."""
        return ":".join(part.example for part in self.shapes[0])

    def __str__(self) -> str:
        return " | ".join(":".join(part.name for part in shape) for shape in self.shapes)


def key_format(*parts: KeyPart) -> KeyFormat:
    """Keys of these parts, in order, joined by ``:``."""
    return KeyFormat((parts,))


def one_of(*formats: KeyFormat) -> KeyFormat:
    """Keys of any of these formats."""
    return KeyFormat(tuple(shape for format_ in formats for shape in format_.shapes))


@dataclass(frozen=True)
class HeldBy:
    """The project documents that hold a workspace-wide claim.

    A claim keeps one key, such as a Slack channel, to one project document in the
    workspace. The claim and its holder are written and deleted together. A claim whose
    holder is gone is released by the retention sweep, or expires.

    :param kind: The holder's kind, which lives under a project.
    :param key_field: The holder's payload field that names the claim's key.
    """

    kind: str
    key_field: str

    def __str__(self) -> str:
        return f"{self.kind}.{self.key_field}"


#: Most documents one project keeps across its kinds.
PROJECT_DOC_CAP = 50_000


@dataclass(frozen=True)
class DocKind:
    """A document kind.

    :param code: Stored kind code.
    :param cap: Most documents one scope keeps of this kind.
    :param key: What its document keys may hold.
    :param scope: Where its documents live. A kind outside the project's scope needs a
        TTL, since deleting the project doesn't remove it. User kinds always need a TTL
        of at most 30 days, so deleting their preference cannot leave documents behind
        indefinitely.
    :param writes_per_second: Per-pod token-bucket refill for each (scope, kind).
    :param burst: Per-pod token-bucket size.
    :param ttl_days: Days a document lives after its last write; ``None`` lives with
        its scope.
    :param project_total_cap: Shared total allowed when this kind inserts a new key.
        High-volume rows stop at 40,000 so ordinary writes retain headroom.
    :param held_by: For a workspace-wide claim, the project documents that hold it.
        The retention sweep renews a held claim, so only one whose holder is gone, or
        that the sweep can't check for *ttl_days*, expires.
    """

    code: int
    cap: int
    key: KeyFormat
    scope: Scope = Scope.PROJECT
    writes_per_second: float = 2.0
    burst: int = 20
    ttl_days: int | None = None
    held_by: HeldBy | None = None
    project_total_cap: int = PROJECT_DOC_CAP

    def __post_init__(self) -> None:
        if self.held_by is not None and self.scope is not Scope.WORKSPACE:
            raise ValueError(f"kind {self.code} isn't workspace-wide, so nothing holds it")
        if self.scope is Scope.USER and (self.ttl_days is None or not 0 < self.ttl_days <= 30):
            raise ValueError(f"user kind {self.code} needs ttl_days between 1 and 30")
        if self.scope is not Scope.PROJECT and self.ttl_days is None:
            raise ValueError(f"kind {self.code} lives outside a project, so it needs ttl_days")


@dataclass(frozen=True)
class EventStream:
    """An event stream.

    :param code: Stored stream code.
    :param ttl_days: Days its events are kept.
    :param day_cap: Most events per (project, stream, day), counted on each pod.
    :param rows_per_second: Per-pod token-bucket refill for each (project, stream).
    :param burst: Per-pod token-bucket size.
    """

    code: int
    ttl_days: int
    day_cap: int = 50_000
    rows_per_second: float = 5.0
    burst: int = 50


#: The store's own per-(scope, kind) and per-scope document counters.
COUNTER_KIND_CODE = 0
#: Reserved for old dead-letter documents. Never reuse this kind code.
DEAD_LETTER_KIND_CODE = 1
#: Worker leases, one queue row per worker.
LEASE_QUEUE_CODE = 0
#: Queue code 100 held slack_out. It must never be reused.
RESERVED_QUEUE_CODES = frozenset({100})
#: The first code a feature's kind or stream may take.
FEATURE_CODE_MIN = 100

#: Feature document kinds by name. A later change brings back the Inbox's attention
#: list, so its code, 109, stays reserved. Never give it to another kind.
DOC_KINDS: dict[str, DocKind] = {
    # KPI revisions: the project's, and each identity's.
    "kpi_rev": DocKind(code=100, cap=1_000, key=key_format(REVISION)),
    "role_kpi_rev": DocKind(code=101, cap=5_000, key=key_format(ID, REVISION)),
    # Rebuilt from ticket events: ticket, then position.
    "stage_moves": DocKind(code=102, cap=20_000, key=key_format(ID, REVISION)),
    # Keyed by the sha256 of the PR's canonical URL; the URL is in the payload.
    "merged_prs": DocKind(
        code=103,
        cap=4_000,
        key=key_format(ID, HASH),
        writes_per_second=100,
        burst=200,
        project_total_cap=40_000,
    ),
    "line_stats": DocKind(code=104, cap=5_000, key=key_format(GIT_SHA)),
    # The project counter enforces one binding in the channel claim transaction.
    "slack_binding": DocKind(code=105, cap=1, key=key_format(ID)),
    # Binding, then the thread's Slack timestamp.
    "slack_thread": DocKind(code=106, cap=10_000, key=key_format(ID, SLACK_TS), ttl_days=30),
    # Two documents per reply, enough for 20 replies an hour over 30 days.
    "slack_msg": DocKind(
        code=107,
        cap=30_000,
        key=one_of(
            key_format(literal("r"), REPLY_ID),
            key_format(HOUR, SLACK_ID, SLACK_TS, REPLY_ID),
            key_format(HOUR, SLACK_ID, literal(SLACK_TOP_LEVEL), REPLY_ID),
        ),
        ttl_days=30,
    ),
    "mandate_proposal": DocKind(code=108, cap=50, key=key_format(ID)),
    # How a person resolved a mandate proposal, and its text, keyed by its id, so its
    # chat card can still show them once the proposal is gone. Each holds up to a
    # mandate's 32 KB.
    "mandate_outcome": DocKind(code=121, cap=100, key=key_format(ID), ttl_days=30),
    # Keyed by the sha256 of the memory's path; the path is in the payload.
    "memory": DocKind(code=110, cap=1_000, key=key_format(HASH)),
    # Day, then root session. Each holds that session tree's integer micro-dollar
    # total for the day, which ``omnigent.factory.beta.cost`` adds to in place.
    "cost_day": DocKind(code=111, cap=20_000, key=key_format(DAY, SESSION_ID), ttl_days=400),
    # The current KPI revision: the project's, or an identity's.
    "kpi_head": DocKind(
        code=112, cap=50, key=one_of(key_format(literal("project")), key_format(ID))
    ),
    "merged_prs_refresh": DocKind(code=113, cap=1, key=key_format(literal("refresh"))),
    # Channel to binding, so each channel is linked to one project in the workspace.
    "slack_channel": DocKind(
        code=114,
        cap=10_000,
        key=key_format(SLACK_ID),
        scope=Scope.WORKSPACE,
        ttl_days=30,
        held_by=HeldBy("slack_binding", "channel_id"),
    ),
    # One rolling read window per source project, retained through a short outage.
    "board_read_window": DocKind(code=115, cap=500, key=key_format(ID), ttl_days=2),
    "ticket_intake_window": DocKind(code=116, cap=500, key=key_format(ID), ttl_days=2),
    "spend_attribution": DocKind(
        code=117,
        cap=20_000,
        key=one_of(
            key_format(ID, literal("r"), ID),
            key_format(ID, literal("r"), literal("orchestrator")),
            key_format(ID, literal("t"), ID),
            key_format(
                ID,
                literal("a"),
                external_id("session_id", "[0-9A-Za-z_-]{1,53}", SESSION_ID.example),
                DAY,
                ID,
            ),
            key_format(
                ID,
                literal("l"),
                external_id("session_id", "[0-9A-Za-z_-]{1,60}", SESSION_ID.example),
                ID,
            ),
            key_format(ID, literal("a"), literal("i"), ID, DAY, ID),
            key_format(ID, literal("l"), literal("i"), ID, ID),
            key_format(ID, literal("c"), ID),
            key_format(ID, literal("s"), DAY, SESSION_ID),
        ),
        writes_per_second=100,
        burst=200,
        project_total_cap=40_000,
    ),
    "spend_attribution_head": DocKind(
        code=118,
        cap=3,
        key=key_format(external_id("days", r"[1-9][0-9]?|[1-3][0-9]{2}|400", "30")),
        writes_per_second=100,
        burst=200,
        project_total_cap=40_000,
    ),
    "merged_prs_cursor": DocKind(
        code=120, cap=2_000, key=key_format(HASH), writes_per_second=10, burst=50, ttl_days=1
    ),
    "merged_prs_staging": DocKind(
        code=119,
        cap=2_000,
        key=key_format(ID, ID, HASH),
        writes_per_second=100,
        burst=200,
        project_total_cap=40_000,
    ),
    # A project's link to one GitLab project; its payload names the claim key.
    # Code 121 was briefly shared with mandate_outcome in an unreleased
    # prototype; bindings written then are unreadable as bindings and must
    # be re-linked. Never reuse 121 for a binding again.
    "gitlab_binding": DocKind(code=128, cap=50, key=key_format(ID), project_total_cap=40_000),
    # Hash of instance URL + GitLab project id, so each GitLab project is linked
    # to one Factory project in the workspace. The URL itself is in the payload.
    "gitlab_project": DocKind(
        code=122,
        cap=10_000,
        key=key_format(HASH),
        scope=Scope.WORKSPACE,
        ttl_days=30,
        held_by=HeldBy("gitlab_binding", "claim_key"),
    ),
    # One processed webhook delivery, keyed by a hash of its delivery id.
    "gitlab_delivery": DocKind(
        code=123,
        cap=20_000,
        key=key_format(HASH),
        ttl_days=30,
        writes_per_second=20,
        burst=100,
        project_total_cap=40_000,
    ),
    # GitLab work item to Factory ticket, keyed by a hash of instance, project,
    # kind and iid; the mapping itself is in the payload.
    "gitlab_ticket": DocKind(code=124, cap=20_000, key=key_format(HASH), project_total_cap=40_000),
    # Two documents per outbound action, enough for 20 an hour over 30 days.
    # One observed channel event decision, keyed by a hash of source + external id.
    # TTL 30d is the dedupe/replay and observe-history window (as
    # slack_thread/slack_msg); shorter would reopen duplicate deliveries.
    "channel_event": DocKind(
        code=126,
        cap=20_000,
        key=key_format(HASH),
        ttl_days=30,
        writes_per_second=20,
        burst=100,
        project_total_cap=40_000,
    ),
    # One pending Channels batch per rule + entity, keyed by their hash.
    "channel_batch": DocKind(
        code=127,
        # Pending-only (deleted on flush, window at most 24h): a small
        # cap and a week of TTL are ample; 20k/30d only hid stuck rows.
        cap=5_000,
        key=key_format(HASH),
        ttl_days=7,
        writes_per_second=20,
        burst=100,
        project_total_cap=40_000,
    ),
    # Channels index/claim/state documents, keyed by prefixed shapes:
    # q:<due>:<hash> queue, f:<due>:<hash> batch flush, b:<hash> business
    # claim, a:<hash> attempt state, o:<hash> observe count, m:<hash> marker,
    # r:<hash> ticket -> GitLab destination reverse index.
    "channel_index": DocKind(
        code=129,
        # At most the shared 40k channel total these rows insert under.
        cap=40_000,
        key=one_of(
            key_format(literal("q"), external_id("due", "[0-9]{10}", "1800000000"), HASH),
            key_format(literal("f"), external_id("due", "[0-9]{10}", "1800000000"), HASH),
            key_format(literal("b"), HASH),
            key_format(literal("a"), HASH),
            key_format(literal("o"), HASH),
            key_format(literal("m"), HASH),
            key_format(literal("r"), HASH),
            key_format(literal("g"), HASH),
            key_format(
                literal("s"),
                external_id("inv_created", "[0-9]{10}", "1800000000"),
                external_id("inv_seq", "[0-9]{20}", "0" * 20),
                HASH,
            ),
        ),
        ttl_days=30,
        writes_per_second=20,
        burst=100,
        project_total_cap=40_000,
    ),
    # Projects with channel work, so a restart boot scan finds pending rows
    # without waiting for the next webhook. Keyed by hash of project id.
    "channel_registry": DocKind(
        code=133, cap=10_000, key=key_format(HASH), scope=Scope.WORKSPACE, ttl_days=30
    ),
    # GitLab OAuth application credentials for one instance, keyed by a hash
    # of the instance URL; client secret lives only in the sealed payload.
    "gitlab_oauth_app": DocKind(code=131, cap=50, key=key_format(HASH), project_total_cap=40_000),
    # One pending GitLab OAuth setup, keyed by a hash of its state nonce;
    # single-use and short-lived, the payload carries the PKCE verifier.
    "gitlab_oauth_state": DocKind(
        code=132, cap=1_000, key=key_format(HASH), ttl_days=1, project_total_cap=40_000
    ),
    # Admin-connected GitLab subgroup (workspace scope): group webhook +
    # service-account bot shared by selected repo channels. Sealed payload.
    "gitlab_subgroup": DocKind(
        code=134, cap=50, key=key_format(HASH), scope=Scope.WORKSPACE, ttl_days=3650
    ),
    # Codes 130 (channel outbox) and 135 (subgroup OAuth state) were used by
    # unreleased prototypes; never reuse them.
    # Short-lived GitLab identity proof per Omnigent user + subgroup
    # (workspace scope): sealed read_api/read_user OAuth access token so
    # Add repo auto-loads eligible repos without a maintainer-token paste.
    "gitlab_subgroup_proof": DocKind(
        code=136, cap=10_000, key=key_format(HASH), scope=Scope.WORKSPACE, ttl_days=1
    ),
    # Pending subgroup/identity OAuth setup (workspace scope), single-use.
    "gitlab_workspace_oauth_state": DocKind(
        code=137, cap=1_000, key=key_format(HASH), scope=Scope.WORKSPACE, ttl_days=1
    ),
    "gitlab_msg": DocKind(
        code=125,
        cap=30_000,
        key=one_of(
            key_format(literal("r"), REPLY_ID),
            key_format(HOUR, HASH, REPLY_ID),
        ),
        ttl_days=30,
        project_total_cap=40_000,
    ),
}


def check_doc_kinds(registry: Mapping[str, DocKind]) -> None:
    """Refuse *registry* on duplicate codes or a claim holder outside a project.

    :raises ValueError: Naming the first duplicate code or such claim.
    """
    seen: dict[int, str] = {}
    for name, kind in registry.items():
        if kind.code in seen:
            raise ValueError(
                f"kind code {kind.code} is shared by {seen[kind.code]!r} and {name!r}"
            )
        seen[kind.code] = name
    for name, kind in registry.items():
        holder = kind.held_by
        if holder is not None and (
            holder.kind not in registry or registry[holder.kind].scope is not Scope.PROJECT
        ):
            raise ValueError(f"{name}'s holder {holder.kind!r} isn't a kind under a project")


check_doc_kinds(DOC_KINDS)

#: Retired stream codes. Never reuse one for another stream.
RESERVED_STREAM_CODES = frozenset({101})

#: Feature event streams by name.
EVENT_STREAMS: dict[str, EventStream] = {
    "usage": EventStream(code=100, ttl_days=30),
    "slack_audit": EventStream(code=102, ttl_days=90),
    "board_reads": EventStream(code=103, ttl_days=30),
    "ticket_intakes": EventStream(code=104, ttl_days=30),
    "gitlab_audit": EventStream(code=105, ttl_days=90),
    "channel_audit": EventStream(code=106, ttl_days=90),
}


def check_event_streams(registry: Mapping[str, EventStream]) -> None:
    """Refuse *registry* on duplicate or reserved stream codes.

    :raises ValueError: Naming the first duplicate or reserved code.
    """
    seen: dict[int, str] = {}
    for name, stream in registry.items():
        if stream.code < FEATURE_CODE_MIN or stream.code in RESERVED_STREAM_CODES:
            raise ValueError(f"stream code {stream.code} is reserved ({name!r} may not use it)")
        if stream.code in seen:
            raise ValueError(
                f"stream code {stream.code} is shared by {seen[stream.code]!r} and {name!r}"
            )
        seen[stream.code] = name


check_event_streams(EVENT_STREAMS)
