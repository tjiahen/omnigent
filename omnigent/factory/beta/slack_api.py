"""Slack Web API calls for workspace setup and channel-manager checks."""

from __future__ import annotations

import logging
from typing import Any

import httpx

from omnigent.util.tls import client_ssl_context

_logger = logging.getLogger(__name__)
TIMEOUT = httpx.Timeout(connect=3.0, read=5.0, write=5.0, pool=3.0)
#: Tests replace this with a factory returning an ``httpx.MockTransport``.
transport_factory: Any = None
CHANNEL_MANAGER_ROLE = "Rl0A"
CHANNEL_ADMIN_ROLE = "Rl01"


def _client() -> httpx.Client:
    if transport_factory is not None:
        return httpx.Client(transport=transport_factory(), timeout=TIMEOUT)
    return httpx.Client(timeout=TIMEOUT, follow_redirects=False, verify=client_ssl_context())


def call(method: str, token: str, **params: Any) -> dict[str, Any] | None:
    """One Slack API call; None on transport/HTTP failure, else JSON body."""
    try:
        with _client() as client:
            response = client.post(
                f"https://slack.com/api/{method}",
                headers={"Authorization": f"Bearer {token}"},
                data={key: value for key, value in params.items() if value is not None},
            )
        if response.status_code != 200:
            return None
        data = response.json()
        return data if isinstance(data, dict) else None
    except Exception:
        _logger.warning("Slack API %s failed", method, exc_info=True)
        return None


def auth_test(token: str) -> dict[str, Any] | None:
    data = call("auth.test", token)
    return data if data and data.get("ok") else None


def channel_info(token: str, channel_id: str) -> dict[str, Any] | None:
    data = call("conversations.info", token, channel=channel_id)
    channel = data.get("channel") if data and data.get("ok") else None
    return channel if isinstance(channel, dict) else None


def is_channel_manager(
    admin_token: str, *, user_id: str, channel_id: str, team_id: str
) -> bool | None:
    """Whether user holds Channel Manager/Admin for channel/team.

    True/False from ``admin.roles.listAssignments``; None when Slack
    cannot answer (non-Enterprise, missing admin scope, transport).
    Callers fail closed on None: no proof, no connect.
    """
    cursor: str | None = None
    for _ in range(20):
        data = call(
            "admin.roles.listAssignments",
            admin_token,
            role_ids=f"{CHANNEL_MANAGER_ROLE},{CHANNEL_ADMIN_ROLE}",
            entity_ids=f"{channel_id},{team_id}",
            limit=200,
            cursor=cursor,
        )
        if not data or not data.get("ok"):
            return None
        for item in data.get("role_assignments") or []:
            if isinstance(item, dict) and item.get("user_id") == user_id:
                return True
        cursor = (data.get("response_metadata") or {}).get("next_cursor") or None
        if not cursor:
            return False
    return None
