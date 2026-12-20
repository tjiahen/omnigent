"""GitLab secrets: credential-store encrypted, doc reference only."""

from __future__ import annotations

from typing import Any

import pytest

from omnigent.errors import OmnigentError
from omnigent.factory.beta import gitlab_link, gitlab_secrets
from omnigent.factory.beta.store import SqlAlchemyBetaFactoryStore


def _store(db_uri: str) -> SqlAlchemyBetaFactoryStore:
    return SqlAlchemyBetaFactoryStore(db_uri, gate=lambda _project: True)


def _legacy_binding(store: SqlAlchemyBetaFactoryStore, project: str = "b" * 32) -> str:
    binding_id = "a" * 32
    store.put_with_claim(
        project,
        gitlab_link.BINDING_KIND,
        binding_id,
        {
            "v": 1,
            "instance_url": "https://gitlab.example.com",
            "gitlab_project_id": 42,
            "secret": "whsec-legacy-signing",
            "service_token": "glpat-legacy-bot",
            "linked_by": "alice@example.com",
            "state": "active",
            "claim_key": "c" * 32,
        },
        claim_kind=gitlab_link.CLAIM_KIND,
    )
    return binding_id


def test_protect_stores_reference_only_and_resolves(db_uri: str) -> None:
    store = _store(db_uri)
    protected = gitlab_secrets.protect(
        store,
        {"v": 1, "secret": "whsec-x", "service_token": "glpat-x", "state": "active"},
        scope="p1",
        doc_id="b1",
        user_id="alice@example.com",
    )
    assert protected["secret"] is None and protected["service_token"] is None
    assert protected["secret_ref"]["provider"] == "factory_gitlab"
    assert "whsec-x" not in str(protected) and "glpat-x" not in str(protected)
    resolved = gitlab_secrets.resolve(
        store, protected, scope="p1", doc_id="b1", user_id="alice@example.com"
    )
    assert resolved["secret"] == "whsec-x" and resolved["service_token"] == "glpat-x"


def test_no_cipher_fails_closed_on_store_and_legacy_read(
    db_uri: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = _store(db_uri)
    monkeypatch.setattr(gitlab_secrets, "cipher_factory", lambda: None)
    with pytest.raises(OmnigentError, match="encrypted credential store"):
        gitlab_secrets.protect(
            store,
            {"secret": "whsec-x"},
            scope="p1",
            doc_id="b1",
            user_id="alice@example.com",
        )
    binding_id = _legacy_binding(store)
    with pytest.raises(OmnigentError, match="encrypted credential store"):
        gitlab_link._raw_binding(store, "b" * 32, binding_id)


def test_legacy_plaintext_doc_migrates_on_first_read(db_uri: str) -> None:
    store = _store(db_uri)
    binding_id = _legacy_binding(store)
    resolved = gitlab_link._raw_binding(store, "b" * 32, binding_id)
    assert resolved["secret"] == "whsec-legacy-signing"
    assert resolved["service_token"] == "glpat-legacy-bot"
    stored = store.get_doc("b" * 32, gitlab_link.BINDING_KIND, binding_id)
    assert stored is not None
    assert stored.payload["secret"] is None and stored.payload["service_token"] is None
    assert stored.payload["secret_ref"]["account_id"].endswith(":secret")
    assert "glpat-legacy-bot" not in str(stored.payload)
    # Second read resolves from the credential store, same values.
    again = gitlab_link._raw_binding(store, "b" * 32, binding_id)
    assert again["service_token"] == "glpat-legacy-bot"


def test_clearing_a_secret_deletes_its_credential_row(db_uri: str) -> None:
    store = _store(db_uri)
    protected = gitlab_secrets.protect(
        store,
        {"service_token": "glpat-x"},
        scope="p1",
        doc_id="b1",
        user_id="alice@example.com",
    )
    cleared = gitlab_secrets.protect(
        store,
        {"service_token": None},
        scope="p1",
        doc_id="b1",
        user_id="alice@example.com",
    )
    assert cleared["service_token_ref"] is None
    resolved = gitlab_secrets.resolve(
        store, protected, scope="p1", doc_id="b1", user_id="alice@example.com"
    )
    assert resolved["service_token"] is None
    assert resolved["_secret_unavailable"] is True


def test_missing_credential_row_resolves_unavailable_not_wrong(db_uri: str) -> None:
    store = _store(db_uri)
    payload: dict[str, Any] = {
        "secret": None,
        "secret_ref": {
            "provider": "gitlab",
            "account_id": "p1:gone:secret",
            "user_id": "alice@example.com",
        },
    }
    resolved = gitlab_secrets.resolve(
        store, payload, scope="p1", doc_id="gone", user_id="alice@example.com"
    )
    assert resolved["secret"] is None and resolved["_secret_unavailable"] is True


def test_repair_by_another_human_transfers_secret_ownership(db_uri: str) -> None:
    store = _store(db_uri)
    binding_id = _legacy_binding(store)
    gitlab_link._raw_binding(store, "b" * 32, binding_id)  # migrate under alice
    updated = gitlab_link._update(store, "b" * 32, binding_id, {}, actor="bob@example.com")
    assert updated["linked_by"] == "bob@example.com"
    assert updated["secret"] == "whsec-legacy-signing"
    stored = store.get_doc("b" * 32, gitlab_link.BINDING_KIND, binding_id)
    assert stored is not None
    assert stored.payload["secret_ref"]["user_id"] == "bob@example.com"
    assert stored.payload["service_token_ref"]["user_id"] == "bob@example.com"
    # Alice's rows are gone: her refs no longer resolve.
    stale = {
        "secret": None,
        "secret_ref": {**stored.payload["secret_ref"], "user_id": "alice@example.com"},
    }
    resolved = gitlab_secrets.resolve(
        store, stale, scope=f"repo:{'b' * 32}", doc_id=binding_id, user_id="alice@example.com"
    )
    assert resolved["secret"] is None and resolved["_secret_unavailable"] is True


def test_unlink_purges_secrets_keeps_binding_and_audit(
    db_uri: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    import asyncio

    from omnigent.factory.beta.gitlab_forwarding import AUDIT_STREAM, record
    from omnigent.factory.beta.kinds import EVENT_STREAMS
    from omnigent.factory.beta.store import day_of

    assert EVENT_STREAMS[AUDIT_STREAM].ttl_days == 90
    store = _store(db_uri)
    binding_id = _legacy_binding(store)
    gitlab_link._raw_binding(store, "b" * 32, binding_id)
    record(store, "b" * 32, "linked", actor="alice@example.com", binding_id=binding_id)

    async def no_webhook(binding: dict[str, Any], url: str) -> tuple[bool, str]:
        return True, "removed"

    monkeypatch.setattr(gitlab_link, "_remove_repo_webhook", no_webhook)
    result = asyncio.run(
        gitlab_link._unlink_link(
            store,
            project_id="b" * 32,
            binding_id=binding_id,
            base_url="https://omnigent.example.com",
            actor="bob@example.com",
        )
    )
    assert result["secrets_purged"] is True and result["disabled"] is True
    stored = store.get_doc("b" * 32, gitlab_link.BINDING_KIND, binding_id)
    assert stored is not None  # binding metadata kept
    assert stored.payload["secret"] is None and stored.payload["secret_ref"] is None
    assert stored.payload["service_token"] is None
    assert stored.payload["service_token_ref"] is None
    # Credential rows deleted, not just unreferenced.
    gone = {
        "secret": None,
        "secret_ref": {
            "provider": "factory_gitlab",
            "account_id": f"repo:{'b' * 32}:{binding_id}:secret",
            "user_id": "alice@example.com",
        },
    }
    resolved = gitlab_secrets.resolve(
        store, gone, scope=f"repo:{'b' * 32}", doc_id=binding_id, user_id="alice@example.com"
    )
    assert resolved["secret"] is None
    # Audit kept, including the unlink with secrets_purged.
    today = day_of(__import__("time").time())
    page = store.read_events("b" * 32, AUDIT_STREAM, first_day=today, last_day=today, limit=100)
    actions = [event.payload["action"] for event in page.items]
    assert actions == ["linked", "unlinked"]
    assert page.items[-1].payload["secrets_purged"] is True
    # Idempotent second unlink: no second audit row.
    asyncio.run(
        gitlab_link._unlink_link(
            store,
            project_id="b" * 32,
            binding_id=binding_id,
            base_url="https://omnigent.example.com",
            actor="bob@example.com",
        )
    )
    today = day_of(__import__("time").time())
    page = store.read_events("b" * 32, AUDIT_STREAM, first_day=today, last_day=today, limit=100)
    assert [event.payload["action"] for event in page.items] == ["linked", "unlinked"]


def test_subgroup_save_transfers_and_purge_clears_every_secret(db_uri: str) -> None:
    store = _store(db_uri)
    subgroup_id = "d" * 32
    payload = {
        "v": 1,
        "state": "connected",
        "connected_by": "alice@example.com",
        "secret": "whsec-group",
        "service_token": "glpat-group-bot",
        "oauth_client_id": "client-1",
        "oauth_client_secret": "group-app-secret",
    }
    gitlab_link._save_subgroup(store, subgroup_id, payload)
    resolved = gitlab_link._subgroup(store, subgroup_id)
    gitlab_link._save_subgroup(store, subgroup_id, {**resolved, "connected_by": "bob@example.com"})
    stored = store.get_doc(gitlab_link.WORKSPACE_SCOPE, gitlab_link.SUBGROUP_KIND, subgroup_id)
    assert stored is not None
    for field in ("secret", "service_token", "oauth_client_secret"):
        assert stored.payload[f"{field}_ref"]["user_id"] == "bob@example.com"
    purged = gitlab_secrets.purge(
        store,
        gitlab_link._subgroup(store, subgroup_id),
        scope="subgroup",
        doc_id=subgroup_id,
        user_id="bob@example.com",
    )
    gitlab_link._save_subgroup(store, subgroup_id, purged)
    stored = store.get_doc(gitlab_link.WORKSPACE_SCOPE, gitlab_link.SUBGROUP_KIND, subgroup_id)
    assert stored is not None
    for field in gitlab_secrets.SECRET_FIELDS:
        assert stored.payload.get(field) is None
        assert stored.payload.get(f"{field}_ref") is None
