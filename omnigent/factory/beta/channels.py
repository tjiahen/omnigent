"""Channel intake, observe-only: durable queue and event stream.

A connector (GitLab first) translates each external delivery into a generic
``channel_event`` envelope at the border -- ``source``, ``type``,
``entity_kind``, ``entity_number``, ``action``, ``actor``, ``title``,
``body``, ``url``, ``labels``, ``branch``, ``draft``, ``confidential``,
``status``, ``commit``, ``run_id``, ``failed_jobs``, ``project_ref`` and an
optional ``business_key`` -- and nothing downstream knows the source's field
names. Deliveries are durably queued and acked fast; a worker drains the
queue and records each event in the observe stream. Observe is the whole
behaviour in this slice: no rule gate, and nothing acts on an event (no Lead
forward, no ticket). Routes sit behind the existing Factory beta gate
(:class:`~omnigent.factory.beta.routes.BetaGate`), so they answer 404 while
Factory is off for the caller or project.
"""

# No future annotations: FastAPI reads the dependency annotations.
import asyncio
import hashlib
import logging
import time
import uuid
from typing import Annotated, Any

from fastapi import APIRouter, Depends, Query, Request

from omnigent.factory.beta.kinds import EVENT_STREAMS
from omnigent.factory.beta.routes import BetaCaller, BetaGate
from omnigent.factory.beta.store import PAGE_MAX, WORKSPACE_SCOPE, BetaCapError

_logger = logging.getLogger(__name__)

EVENT_KIND = "channel_event"
INDEX_KIND = "channel_index"
STREAM_SCAN_MAX = 1_000
STALE_PROCESSING_SECONDS = 180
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


def register_project(project_id: str, store: Any = None) -> None:
    _registered_projects.add(project_id)
    if store is not None:
        try:
            store.put_doc(
                WORKSPACE_SCOPE,
                REGISTRY_KIND,
                _hash(project_id),
                {"v": 1, "project_id": project_id},
                insert_only=True,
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
    """Clock for queue due times; tests monkeypatch this, never sleep."""
    return int(time.time())


def event_type(event: dict[str, Any]) -> str:
    """Factory event type of a normalised Factory event."""
    return str(event.get("type") or "unmapped_event")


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


def _event_key(binding_id: str, source: str, external_id: str) -> str:
    return _hash(binding_id, source, external_id)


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
        entity_key = (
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
            "mode": "observe",
            # Scoped to the binding, so two links never share a claim.
            "business_key": (
                _hash(binding_id, event["business_key"]) if event.get("business_key") else None
            ),
            "duplicate_count": 0,
            "created_at": now_seconds(),
            "seq": time.time_ns(),
            "binding_id": binding_id,
            "delivery_id": external_id,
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


def due_events(store: Any, project_id: str) -> list[dict[str, Any]]:
    """Due pending/stale-processing events, oldest first, via the queue index.

    Index entries are time-prefixed, so due work is a key-range read that
    cannot starve behind newer rows however large the stream grows.
    Stale entries (row done, rescheduled, gone) are deleted as met.
    """
    now = now_seconds()
    entries = _scan_index_due(store, project_id, "q")
    keys = [entry["event_key"] for entry in entries if entry.get("event_key")]
    docs = _get_docs_chunked(store, project_id, EVENT_KIND, keys)
    due: list[dict[str, Any]] = []
    for entry in entries:
        key = entry.get("event_key")
        doc = docs.get(key) if key else None
        if doc is None or not key:
            _index_delete(store, project_id, entry["index_key"])
            continue
        payload = doc.payload
        state = payload.get("state")
        is_due = (state == "pending" and int(payload.get("next_retry_at") or 0) <= now) or (
            state == "processing"
            and int(payload.get("processing_started_at") or 0) < (now - STALE_PROCESSING_SECONDS)
        )
        if not is_due:
            _index_delete(store, project_id, entry["index_key"])
            _sync_event_index(store, project_id, key, payload)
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
        due = state == "pending" and int(payload.get("next_retry_at") or 0) <= now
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
    if done and fields.get("decision") == "dropped":
        _release_business_claim(store, project_id, key)
    return done


def _release_business_claim(store: Any, project_id: str, event_key: str) -> None:
    """A dropped row frees its business claim so a fresh delivery can record."""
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


def record_observed(store: Any, project_id: str, payload: dict[str, Any]) -> None:
    """Record one claimed event in the observe stream; nothing acts on it.

    Business dedupe: a fresh delivery carrying an already-claimed
    ``business_key`` (e.g. the same failed pipeline run and commit)
    coalesces instead of recording a second observed event. Confidential
    and unmapped events are dropped, with confidential content already
    blanked in the envelope and summary.
    """
    key = payload["key"]
    token = payload.get("claim_token")
    event = payload.get("pending_event") or {}
    business_key = payload.get("business_key")
    if business_key:
        won = store.put_doc(
            project_id,
            INDEX_KIND,
            f"b:{business_key}",
            {"v": 1, "external_id": payload.get("external_id"), "event_key": key},
            insert_only=True,
        )
        if not won:
            existing = store.get_doc(project_id, INDEX_KIND, f"b:{business_key}")
            owner = existing.payload.get("external_id") if existing is not None else None
            if owner != payload.get("external_id"):
                finish_event(
                    store,
                    project_id,
                    key,
                    decision="coalesced",
                    reason="duplicate_business_key",
                    mode="observe",
                    expect_token=token,
                )
                return
    if event.get("confidential"):
        decision, reason = "dropped", "confidential"
    elif payload.get("type") == "unmapped_event":
        decision, reason = "dropped", "unmapped_event"
    else:
        decision, reason = "observed", "observe_only"
    finish_event(
        store,
        project_id,
        key,
        decision=decision,
        reason=reason,
        mode="observe",
        expect_token=token,
    )


def drain_project(store: Any, project_id: str, *, still_linked: Any = None) -> int:
    """Drain due queued events into the observe stream, oldest first.

    Explicit and synchronous so tests drive it directly; the background
    worker calls this on a tick. ``still_linked(binding_id)`` returning
    False (or raising) drops the row as ``binding_gone`` instead of
    recording it. Returns events processed.
    """
    processed = 0
    for item in due_events(store, project_id):
        claimed = claim_processing(store, project_id, item["key"])
        if claimed is None:
            continue
        processed += 1
        if still_linked is not None:
            try:
                linked = bool(still_linked(claimed.get("binding_id") or ""))
            except Exception:
                # Transient lookup error: leave row processing so stale reclaim retries it.
                _logger.warning("Couldn't verify GitLab link for queued event", exc_info=True)
                continue
            if not linked:
                finish_event(
                    store,
                    project_id,
                    claimed["key"],
                    decision="dropped",
                    reason="binding_gone",
                    mode="observe",
                    expect_token=claimed.get("claim_token"),
                )
                continue
        try:
            record_observed(store, project_id, claimed)
        except Exception:
            # Row stays processing; stale reclaim re-records it, and the
            # business claim above makes that re-record idempotent.
            _logger.warning("Couldn't record an observed channel event", exc_info=True)
    return processed


def _all_events(store: Any, project_id: str) -> list[dict[str, Any]]:
    """Newest STREAM_SCAN_MAX events, via the time-ordered stream index.

    Hash-ordered doc listing would return an arbitrary subset past the
    cap; the index guarantees the newest rows.
    """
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
            "mode",
            "state",
            "attempts",
            "duplicate_count",
            "created_at",
            "event",
        )
    }


def add_routes(router: APIRouter, gate: BetaGate) -> None:
    """The observe stream: project readers list recorded channel events."""
    base = "/v1/projects/{project_id}/factory/channels"
    reader = Annotated[BetaCaller, Depends(gate.project())]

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
                "observe_only": True,
            }

        return await asyncio.to_thread(load)
