"""Opaque key formats and registry retention preserve their canonical boundaries."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import replace

import pytest

from omnigent.factory.beta import kinds
from omnigent.factory.beta import store as beta_store
from omnigent.factory.beta.kinds import DocKind, EventStream, HeldBy, Scope
from omnigent.factory.beta.store import BetaCapError, SqlAlchemyBetaFactoryStore


@pytest.fixture(autouse=True)
def _beta_registry() -> Iterator[None]:
    """The registry as shipped, without the test kinds this package's other tests add."""
    yield


def test_key_formats_combine_parts_and_alternatives() -> None:
    """Composite opaque keys preserve alternatives, canonical revisions and sortable days."""
    pair = kinds.key_format(kinds.ID, kinds.REVISION)
    assert pair.matches(f"{kinds.ID.example}:12") and not pair.matches("12")
    assert not pair.matches(f"{kinds.ID.example}:012")
    head = kinds.one_of(kinds.key_format(kinds.literal("project")), kinds.key_format(kinds.ID))
    assert head.matches("project") and head.matches(kinds.ID.example)
    assert not head.matches("project:x") and str(head) == "'project' | id"
    # A session id's public form passes as a token, whatever system issued it.
    session = kinds.key_format(kinds.SESSION_ID)
    assert all(session.matches(sid) for sid in ("conv_0e5d2c9a", "8123456789012345678"))
    # A day always has six digits, so days of different lengths still sort in order.
    day = kinds.key_format(kinds.DAY, kinds.SESSION_ID)
    assert day.matches("009999:root") and day.matches("010000:root")
    assert not any(day.matches(key) for key in ("9999:root", "1234567:root", "020790"))


def test_a_workspace_kind_needs_a_ttl() -> None:
    """Workspace documents cannot outlive all cleanup paths without an expiry."""
    scope, key = Scope.WORKSPACE, kinds.key_format(kinds.ID)
    with pytest.raises(ValueError, match="needs ttl_days"):
        DocKind(code=950, cap=1, key=key, scope=scope)
    assert DocKind(code=950, cap=1, key=key, scope=scope, ttl_days=30).ttl_days == 30


@pytest.mark.parametrize("ttl", [None, 0, -1, 31, 400])
def test_user_kinds_always_need_a_ttl_of_at_most_30_days(ttl: int | None) -> None:
    """User-scoped kinds require a positive retention period of at most thirty days."""
    with pytest.raises(ValueError, match="ttl_days between 1 and 30"):
        DocKind(code=950, cap=1, key=kinds.key_format(kinds.ID), scope=Scope.USER, ttl_days=ttl)


def test_a_claim_is_workspace_wide_and_held_by_a_project_kind() -> None:
    """Claim registration requires a workspace scope and a project-scoped holder."""
    key, held_by = kinds.key_format(kinds.ID), HeldBy("holder", "target")
    with pytest.raises(ValueError, match="isn't workspace-wide"):
        DocKind(code=950, cap=1, key=key, held_by=held_by)
    claim = DocKind(code=950, cap=1, key=key, scope=Scope.WORKSPACE, ttl_days=30, held_by=held_by)
    with pytest.raises(ValueError, match="'holder' isn't a kind under a project"):
        kinds.check_doc_kinds({"claim": claim})
    with pytest.raises(ValueError, match="'holder' isn't a kind under a project"):
        kinds.check_doc_kinds(
            {
                "claim": claim,
                "holder": DocKind(
                    code=952, cap=1, key=key, scope=Scope.WORKSPACE, ttl_days=30, held_by=held_by
                ),
            }
        )
    kinds.check_doc_kinds({"claim": claim, "holder": DocKind(code=951, cap=1, key=key)})


def test_every_doc_kind_has_a_unique_code() -> None:
    """Stored kind codes are the document identity and must never collide."""
    codes = [kind.code for kind in kinds.DOC_KINDS.values()]
    assert len(codes) == len(set(codes))
    assert kinds.DOC_KINDS["gitlab_binding"].code != kinds.DOC_KINDS["mandate_outcome"].code


def test_duplicate_kind_codes_are_refused() -> None:
    """Two kinds sharing a storage code would corrupt each other's documents."""
    key = kinds.key_format(kinds.ID)
    registry = {
        "first": DocKind(code=950, cap=1, key=key),
        "second": DocKind(code=950, cap=1, key=key),
    }
    with pytest.raises(ValueError, match="kind code 950 is shared by 'first' and 'second'"):
        kinds.check_doc_kinds(registry)


def test_channel_kinds_reserve_board_headroom(
    store: SqlAlchemyBetaFactoryStore,
    project: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Channel rows stop at 40k of the 50k project cap, leaving board room."""
    channel_kinds = (
        "gitlab_binding",
        "gitlab_delivery",
        "gitlab_ticket",
        "channel_event",
        "channel_batch",
        "channel_index",
        "gitlab_oauth_app",
        "gitlab_oauth_state",
        "gitlab_msg",
    )
    assert kinds.PROJECT_DOC_CAP == 50_000
    for name in channel_kinds:
        spec = kinds.DOC_KINDS[name]
        assert spec.scope is Scope.PROJECT
        assert spec.project_total_cap == 40_000

    # Scale the same 4:5 reserve down so the store behaviour is exercised
    # without writing tens of thousands of documents.
    monkeypatch.setattr(beta_store, "PROJECT_DOC_CAP", 5)
    event_spec = kinds.DOC_KINDS["channel_event"]
    monkeypatch.setitem(kinds.DOC_KINDS, "channel_event", replace(event_spec, project_total_cap=4))
    for index in range(4):
        assert store.put_doc(project, "channel_event", f"{index:032x}", {"v": 1})
    with pytest.raises(BetaCapError, match="at most 4 documents of all kinds") as error:
        store.put_doc(project, "channel_event", f"{4:032x}", {"v": 1})
    assert error.value.limit == "total"
    assert error.value.cap == 4

    # A board/ticket kind can still use the reserved headroom.
    assert store.put_doc(project, "stage_moves", f"{kinds.ID.example}:1", {"v": 1})


def test_duplicate_and_reserved_stream_codes_are_refused() -> None:
    """Streams sharing a code, or reusing a reserved one, would mix their events."""
    registry = {
        "first": EventStream(code=950, ttl_days=30),
        "second": EventStream(code=950, ttl_days=30),
    }
    with pytest.raises(ValueError, match="stream code 950 is shared by 'first' and 'second'"):
        kinds.check_event_streams(registry)
    # 101 is retired and codes below the feature minimum are the store's own.
    for code in (101, 99, 0):
        with pytest.raises(ValueError, match=f"stream code {code} is reserved"):
            kinds.check_event_streams({"only": EventStream(code=code, ttl_days=30)})
    kinds.check_event_streams({"only": EventStream(code=950, ttl_days=30)})


def test_channel_caps_fit_the_project_total_cap() -> None:
    """Channel kinds stay inside the shared total; pending batches stay small."""
    index = kinds.DOC_KINDS["channel_index"]
    assert index.cap <= index.project_total_cap
    batch = kinds.DOC_KINDS["channel_batch"]
    # Batches are pending-only (deleted on flush) and flush within a day;
    # they need neither a five-figure cap nor a month of TTL.
    assert batch.cap <= 5_000
    assert batch.ttl_days is not None and batch.ttl_days <= 7
