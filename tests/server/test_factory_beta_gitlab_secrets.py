"""GitLab secrets: credential-store encrypted, doc reference only."""

from __future__ import annotations

from typing import Any

import pytest

from omnigent.errors import OmnigentError
from omnigent.factory.beta import gitlab_link, gitlab_secrets
from omnigent.factory.beta.store import SqlAlchemyBetaFactoryStore


def _store(db_uri: str, **kwargs: Any) -> SqlAlchemyBetaFactoryStore:
    # Mirror the runtime wiring: deleted secret docs purge their rows.
    return SqlAlchemyBetaFactoryStore(
        db_uri,
        gate=lambda _project: True,
        on_secret_docs_deleted=gitlab_secrets.purge_deleted_docs,
        **kwargs,
    )


def _credential_rows(store: SqlAlchemyBetaFactoryStore) -> list[Any]:
    return gitlab_secrets._credentials(store).list_all(provider=gitlab_secrets.PROVIDER)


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

    async def no_webhook(
        binding: dict[str, Any], url: str | None, *, receiver_path: str | None = None
    ) -> tuple[bool, str]:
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


def test_list_links_counts_service_token_ref_as_configured(db_uri: str) -> None:
    """GET links reads raw reference-only docs; configured follows the ref."""
    store = _store(db_uri)
    binding_id = _legacy_binding(store)
    gitlab_link._raw_binding(store, "b" * 32, binding_id)  # migrate to refs
    listed = gitlab_link.list_links(store, "b" * 32, owner=True).items
    assert listed[0]["service_account"]["configured"] is True
    # An expired ref-backed token still surfaces as needs_repair.
    gitlab_link._update(
        store, "b" * 32, binding_id, {"service_token_expires_at": 1}, actor="alice@example.com"
    )
    listed = gitlab_link.list_links(store, "b" * 32, owner=True).items
    assert listed[0]["service_account"]["configured"] is True
    assert listed[0]["service_account"]["token_state"] == "needs_repair"
    assert listed[0]["state"] == "needs_repair"


def test_delete_project_purges_binding_credential_rows(db_uri: str) -> None:
    store = _store(db_uri)
    binding_id = _legacy_binding(store)
    gitlab_link._raw_binding(store, "b" * 32, binding_id)  # migrate to refs
    assert len(_credential_rows(store)) == 2
    while store.delete_project("b" * 32):
        pass
    assert store.get_doc("b" * 32, gitlab_link.BINDING_KIND, binding_id) is None
    assert _credential_rows(store) == []


def test_ttl_purge_purges_expired_proof_credential_rows(db_uri: str) -> None:
    now = [1_800_000_000.0]
    store = _store(db_uri, clock=lambda: now[0])
    proof_id = "e" * 32
    store.put_doc(
        gitlab_link.WORKSPACE_SCOPE,
        gitlab_link.SUBGROUP_PROOF_KIND,
        proof_id,
        gitlab_secrets.protect(
            store,
            {"v": 1, "access_token": "glpat-proof", "username": "alice"},
            scope="proof",
            doc_id=proof_id,
            user_id="alice@example.com",
        ),
    )
    assert len(_credential_rows(store)) == 1
    now[0] += 3 * 86_400  # past the proof kind's 1-day TTL
    assert store.purge_steps()[0]().deleted >= 1
    assert (
        store.get_doc(gitlab_link.WORKSPACE_SCOPE, gitlab_link.SUBGROUP_PROOF_KIND, proof_id)
        is None
    )
    assert _credential_rows(store) == []


def test_failed_claim_rolls_back_credential_rows(db_uri: str) -> None:
    """protect commits before put_with_claim; a taken claim leaves no orphan."""
    from types import SimpleNamespace

    from omnigent.stores.project_store.sqlalchemy_store import SqlAlchemyProjectStore

    store = _store(db_uri)
    # The holder project must exist, else its claim is taken over.
    SqlAlchemyProjectStore(db_uri).create("b" * 32, "Holder", "alice@example.com")
    body = gitlab_link.GitLabLinkBody(
        instance_url="https://gitlab.example.com", gitlab_project_id=42
    )
    factory = SimpleNamespace(project=lambda *_a, **_k: None)
    gitlab_link._claim_link(
        store,
        "b" * 32,
        body,
        "https://gitlab.example.com",
        actor="alice@example.com",
        factory=factory,  # type: ignore[arg-type]
    )
    assert len(_credential_rows(store)) == 1  # the winner's signing secret
    with pytest.raises(OmnigentError, match="linked to another project"):
        gitlab_link._claim_link(
            store,
            "c" * 32,
            body,
            "https://gitlab.example.com",
            actor="bob@example.com",
            factory=factory,  # type: ignore[arg-type]
        )
    rows = _credential_rows(store)
    assert len(rows) == 1
    assert rows[0].account_id.startswith(f"repo:{'b' * 32}:")


def test_failed_update_restores_overwritten_and_cleared_secrets(
    db_uri: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = _store(db_uri)
    binding_id = _legacy_binding(store)
    gitlab_link._raw_binding(store, "b" * 32, binding_id)  # migrate to refs
    monkeypatch.setattr(store, "update_claim_metadata", lambda *_a, **_k: False)
    with pytest.raises(OmnigentError, match="changed; retry"):
        gitlab_link._update(
            store,
            "b" * 32,
            binding_id,
            {"service_token": None, "secret": "whsec-rotated"},
            actor="alice@example.com",
        )
    monkeypatch.undo()
    binding = gitlab_link._raw_binding(store, "b" * 32, binding_id)
    assert binding["service_token"] == "glpat-legacy-bot"  # clear undone
    assert binding["secret"] == "whsec-legacy-signing"  # overwrite undone


def test_vault_cipher_is_cached_and_invalidated_on_env_change(
    db_uri: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = _store(db_uri)
    monkeypatch.setattr(gitlab_secrets, "cipher_factory", None)
    monkeypatch.setattr(gitlab_secrets, "_cached_env_cipher", None)
    monkeypatch.setenv("OMNIGENT_CREDENTIAL_CIPHER", "vault")
    monkeypatch.setenv("OMNIGENT_CREDENTIAL_VAULT_KEY", "omnigent-credentials")
    first = gitlab_secrets._credentials(store)
    second = gitlab_secrets._credentials(store)
    assert first is second
    assert first._cipher is second._cipher
    monkeypatch.setenv("OMNIGENT_CREDENTIAL_VAULT_KEY", "omnigent-credentials-v2")
    third = gitlab_secrets._credentials(store)
    assert third is not first
    assert third._cipher is not first._cipher
