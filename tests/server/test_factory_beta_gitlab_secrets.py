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
