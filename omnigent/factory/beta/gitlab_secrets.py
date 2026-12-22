"""GitLab secret material lives in the encrypted credential store.

Beta doc payloads (binding, subgroup, OAuth state, identity proof)
carry only a reference per secret field — ``<field>_ref`` naming the
credential-store row — never the value. Values are encrypted by the
deployment's credential cipher (KMS/Vault, see
``omnigent/stores/credential_store``) bound to the owning user.

Fail closed: with no cipher configured, storing a secret is refused and
a legacy plaintext secret is never used. Legacy docs written before this
module are migrated on first read when a cipher is available: the value
moves into the credential store and the doc is rewritten reference-only.
"""

from __future__ import annotations

import logging
import os
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from omnigent.db.db_models import workspace_scope
from omnigent.errors import ErrorCode, OmnigentError
from omnigent.stores.credential_store.secret_cipher import SecretCipher, build_secret_cipher
from omnigent.stores.credential_store.sqlalchemy_store import CredentialStore

if TYPE_CHECKING:
    from omnigent.factory.beta.store import DeletedSecretDoc, SqlAlchemyBetaFactoryStore

_logger = logging.getLogger(__name__)

#: Namespaced so a future per-user GitLab connection (provider
#: ``"gitlab"``) never lists or vends Factory channel secrets.
PROVIDER = "factory_gitlab"

#: Payload fields that are secret material wherever they appear in a
#: GitLab beta doc. Everything else in the payload is metadata.
SECRET_FIELDS = (
    "secret",
    "service_token",
    "oauth_client_secret",
    "access_token",
    "code_verifier",
    "signing_secret",
    "bot_token",
    "admin_token",
)

#: Tests replace this with a fake-cipher factory (precedent:
#: ``gitlab_api.transport_factory``). Production reads deployment config.
cipher_factory: Callable[[], SecretCipher | None] | None = None

_stores: dict[str, CredentialStore] = {}
_cached_env_cipher: tuple[tuple[str, ...], SecretCipher | None] | None = None


def _env_key() -> tuple[str, ...]:
    return (
        os.environ.get("OMNIGENT_CREDENTIAL_CIPHER", ""),
        os.environ.get("OMNIGENT_CREDENTIAL_VAULT_KEY", ""),
        os.environ.get("OMNIGENT_CREDENTIAL_VAULT_MOUNT", ""),
        os.environ.get("VAULT_ADDR", ""),
        os.environ.get("VAULT_TOKEN", ""),
        os.environ.get("OMNIGENT_CREDENTIAL_KMS_KEY_ID", ""),
        os.environ.get("AWS_REGION", ""),
    )


def _cipher() -> SecretCipher | None:
    if cipher_factory is not None:
        return cipher_factory()
    global _cached_env_cipher
    key = _env_key()
    if _cached_env_cipher is None or _cached_env_cipher[0] != key:
        _cached_env_cipher = (key, build_secret_cipher())
    return _cached_env_cipher[1]


def _unavailable() -> OmnigentError:
    return OmnigentError(
        "GitLab secrets need an encrypted credential store: configure "
        "OMNIGENT_CREDENTIAL_CIPHER (kms or vault) and its key, then retry. "
        "Nothing was stored.",
        code=ErrorCode.STORAGE_UNAVAILABLE,
    )


def _credentials(store: SqlAlchemyBetaFactoryStore) -> CredentialStore:
    cipher = _cipher()
    if cipher is None:
        raise _unavailable()
    location = store.storage_location
    cached = _stores.get(location)
    if cached is None or cached._cipher is not cipher:
        cached = CredentialStore(location, cipher)
        _stores[location] = cached
    return cached


def _account(scope: str, doc_id: str, field: str) -> str:
    """Connections-table account id: ``repo:<project>:<binding>:<field>``,
    ``subgroup:<subgroup>:<field>``, ``proof:<key>:<field>``, …"""
    return f"{scope}:{doc_id}:{field}"


def protect(
    store: SqlAlchemyBetaFactoryStore,
    payload: dict[str, Any],
    *,
    scope: str,
    doc_id: str,
    user_id: str | None,
    provider: str = PROVIDER,
) -> dict[str, Any]:
    """Reference-only copy of *payload*; secret values move to the store.

    A field set to ``None``/``""`` deletes its credential row (unlink,
    disconnect, rotation to none). Fields absent from a partial payload
    are untouched. Raises when no cipher is configured and a real value
    would be stored — never falls back to plaintext in the doc.
    """
    result = dict(payload)
    owner = user_id or "local"
    for field in SECRET_FIELDS:
        if field not in result:
            continue
        value = result[field]
        account = _account(scope, doc_id, field)
        if value:
            _credentials(store).upsert(
                owner,
                provider,
                secret={"value": str(value)},
                metadata={"scope": scope, "doc_id": doc_id, "field": field},
                account_id=account,
            )
            result[field] = None
            result[f"{field}_ref"] = {
                "provider": provider,
                "account_id": account,
                "user_id": owner,
            }
        else:
            # Clearing: remove the row if a cipher exists to address it;
            # with no cipher there is no row this deployment could read.
            if _cipher() is not None:
                _credentials(store).delete(owner, provider, account_id=account)
                _credentials(store).delete(owner, "gitlab", account_id=account)
            result[field] = None
            result[f"{field}_ref"] = None
    return result


def secret_configured(payload: dict[str, Any], field: str) -> bool:
    """Whether *field* holds a value or a credential-store reference.

    Stored docs are reference-only, so display paths that read raw docs
    (the links list) must count the ref, not just a resolved value.
    """
    ref = payload.get(f"{field}_ref")
    return bool(payload.get(field)) or (isinstance(ref, dict) and bool(ref.get("account_id")))


@dataclass
class ProtectedWrite:
    """A :func:`protect` result whose credential writes can be undone.

    ``protect`` commits to the connections table before the doc write
    (``put_with_claim`` and friends) runs in its own transaction. If that
    write fails, :meth:`rollback` restores the rows as they were: newly
    written rows go, overwritten or cleared rows come back.
    """

    payload: dict[str, Any]
    _undo: Callable[[], None]

    def rollback(self) -> None:
        self._undo()


def protect_with_rollback(
    store: SqlAlchemyBetaFactoryStore,
    payload: dict[str, Any],
    *,
    scope: str,
    doc_id: str,
    user_id: str | None,
    previous: dict[str, Any] | None = None,
) -> ProtectedWrite:
    """Like :func:`protect`, snapshotting touched rows for rollback.

    *previous* is the doc being rewritten, when there is one; its refs
    name rows protect may overwrite, clear or supersede (owner transfer).
    """
    owner = user_id or "local"
    # (user_id, provider, account_id) -> (value, metadata) before protect.
    snapshot: dict[tuple[str, str, str], tuple[str | None, dict[str, Any]]] = {}
    if _cipher() is not None:
        identities: set[tuple[str, str, str]] = set()
        for field in SECRET_FIELDS:
            if field not in payload:
                continue
            account = _account(scope, doc_id, field)
            identities.add((owner, PROVIDER, account))
            if not payload[field]:
                # Clearing also deletes the legacy-provider row.
                identities.add((owner, "gitlab", account))
            ref = (previous or {}).get(f"{field}_ref")
            if isinstance(ref, dict) and ref.get("account_id"):
                identities.add(
                    (
                        str(ref.get("user_id") or owner),
                        str(ref.get("provider") or provider),
                        str(ref["account_id"]),
                    )
                )
        credentials = _credentials(store)
        for identity in identities:
            row = credentials.get(
                identity[0], identity[1], account_id=identity[2], with_secret=True
            )
            value = (row.secret or {}).get("value") if row is not None else None
            snapshot[identity] = (str(value) if value else None, row.metadata if row else {})

    def rollback() -> None:
        if not snapshot:
            return
        credentials = _credentials(store)
        for (row_owner, provider, account), (value, metadata) in snapshot.items():
            try:
                if value:
                    credentials.upsert(
                        row_owner,
                        provider,
                        secret={"value": value},
                        metadata=metadata,
                        account_id=account,
                    )
                else:
                    credentials.delete(row_owner, provider, account_id=account)
            except Exception:
                # Best effort: the doc write already failed; don't mask it.
                _logger.warning(
                    "Could not roll back GitLab credential row %s", account, exc_info=True
                )

    try:
        protected = protect(store, payload, scope=scope, doc_id=doc_id, user_id=user_id)
    except Exception:
        rollback()
        raise
    return ProtectedWrite(protected, rollback)


def resolve(
    store: SqlAlchemyBetaFactoryStore,
    payload: dict[str, Any],
    *,
    scope: str,
    doc_id: str,
    user_id: str | None,
    migrate_write: Callable[[dict[str, Any]], None] | None = None,
    provider: str = PROVIDER,
) -> dict[str, Any]:
    """Payload with secret fields decrypted in memory (never persisted).

    Legacy plaintext fields migrate into the credential store and the
    doc is rewritten reference-only via *migrate_write*; without a
    cipher they fail closed (refused, not used). A reference whose row
    is missing/undecryptable resolves to ``None`` plus
    ``_secret_unavailable`` so callers surface needs-repair instead of
    acting on a wrong or empty secret.
    """
    result = dict(payload)
    legacy = [field for field in SECRET_FIELDS if result.get(field)]
    if legacy:
        if _cipher() is None:
            raise _unavailable()
        protected = protect(
            store, result, scope=scope, doc_id=doc_id, user_id=user_id, provider=provider
        )
        if migrate_write is not None:
            migrate_write(protected)
        for field in legacy:
            result[f"{field}_ref"] = protected.get(f"{field}_ref")
        return result
    for field in SECRET_FIELDS:
        ref = result.get(f"{field}_ref")
        if not isinstance(ref, dict) or not ref.get("account_id"):
            continue
        if _cipher() is None:
            result[field] = None
            result["_secret_unavailable"] = True
            continue
        row = _credentials(store).get(
            str(ref.get("user_id") or user_id or "local"),
            str(ref.get("provider") or provider),
            account_id=str(ref["account_id"]),
            with_secret=True,
        )
        value = (row.secret or {}).get("value") if row is not None else None
        result[field] = value
        if not value:
            result["_secret_unavailable"] = True
    return result


def delete_refs(
    store: SqlAlchemyBetaFactoryStore,
    payload: dict[str, Any],
    *,
    scope: str,
    doc_id: str,
    user_id: str | None,
) -> None:
    """Delete credential rows for a doc being removed (best effort)."""
    if _cipher() is None or not any(
        isinstance(payload.get(f"{field}_ref"), dict) for field in SECRET_FIELDS
    ):
        return
    owner = user_id or "local"
    for field in SECRET_FIELDS:
        ref = payload.get(f"{field}_ref")
        account = (
            str(ref["account_id"])
            if isinstance(ref, dict) and ref.get("account_id")
            else _account(scope, doc_id, field)
        )
        ref_owner = str(ref.get("user_id") or owner) if isinstance(ref, dict) else owner
        provider = str(ref.get("provider") or PROVIDER) if isinstance(ref, dict) else PROVIDER
        _credentials(store).delete(ref_owner, provider, account_id=account)


def delete_stale_refs(
    store: SqlAlchemyBetaFactoryStore,
    old_payload: dict[str, Any],
    new_payload: dict[str, Any],
) -> None:
    """Delete credential rows a rewrite superseded (owner transfer).

    Secret ownership stays with a human: when another human repairs or
    reconnects, values are re-stored under them and the previous owner's
    rows are removed, so a deactivated owner cannot strand the channel.
    """
    if _cipher() is None:
        return
    for field in SECRET_FIELDS:
        old = old_payload.get(f"{field}_ref")
        if not isinstance(old, dict) or not old.get("account_id"):
            continue
        new = new_payload.get(f"{field}_ref")
        if isinstance(new, dict) and (
            str(new.get("user_id") or "local"),
            str(new.get("provider") or PROVIDER),
            str(new.get("account_id")),
        ) == (
            str(old.get("user_id") or "local"),
            str(old.get("provider") or PROVIDER),
            str(old["account_id"]),
        ):
            continue
        _credentials(store).delete(
            str(old.get("user_id") or "local"),
            str(old.get("provider") or PROVIDER),
            account_id=str(old["account_id"]),
        )


def purge(
    store: SqlAlchemyBetaFactoryStore,
    payload: dict[str, Any],
    *,
    scope: str,
    doc_id: str,
    user_id: str | None,
) -> dict[str, Any]:
    """Copy of *payload* with every secret value and row removed.

    Unlink/disconnect purge: signing secret, bot/service token and any
    OAuth client secret are deleted from the credential store and their
    refs cleared. Metadata and audit history are the caller's to keep
    (audit streams retain 90 days).
    """
    delete_refs(store, payload, scope=scope, doc_id=doc_id, user_id=user_id)
    result = dict(payload)
    for field in SECRET_FIELDS:
        result[field] = None
        result[f"{field}_ref"] = None
    result.pop("_secret_unavailable", None)
    return result


#: Secret-doc kind -> (account scope, payload field naming the owner).
#: The scope only rebuilds a fallback account id; refs name their rows.
_DELETED_DOC_SCOPES = {
    "gitlab_binding": ("repo:{project_id}", "linked_by"),
    "gitlab_subgroup": ("subgroup", "connected_by"),
    "gitlab_subgroup_proof": ("proof", "user_id"),
    "gitlab_workspace_oauth_state": ("workspace-oauth-state", "user_id"),
    "slack_workspace": ("slack-workspace", "connected_by"),
}


def purge_deleted_docs(
    store: SqlAlchemyBetaFactoryStore, docs: Iterable[DeletedSecretDoc]
) -> None:
    """Delete credential rows of docs a project delete / TTL purge removed.

    Wired as the beta store's ``on_secret_docs_deleted`` hook; it runs
    after the doc delete commits. Best effort per doc: a failure leaves
    an encrypted orphan row, never a doc pointing at a deleted secret.
    """
    for doc in docs:
        scope_template, owner_field = _DELETED_DOC_SCOPES.get(doc.kind, ("", "user_id"))
        try:
            with workspace_scope(doc.workspace_id):
                delete_refs(
                    store,
                    doc.payload,
                    scope=scope_template.format(project_id=doc.project_id),
                    doc_id=doc.key,
                    user_id=doc.payload.get(owner_field),
                )
        except Exception:
            _logger.warning(
                "Could not purge GitLab secrets of deleted %s doc", doc.kind, exc_info=True
            )
