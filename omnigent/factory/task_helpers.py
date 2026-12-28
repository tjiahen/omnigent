"""Server-side helper spawn for helper runs (flag-gated, additive).

Reuses the existing session-create handler registered on ``app.state``;
no new session storage, schema, or transport. Returns ``None`` when spawn
is unavailable so the run stays queued for Lead attach; create failures
raise so the caller can fail-with-result.
"""

from __future__ import annotations

import asyncio
from typing import Any


def helper_spawn_available(app: Any) -> bool:
    return app is not None and getattr(app.state, "session_create", None) is not None


async def spawn_helper_session(runtime: Any, app: Any, slip: Any) -> str | None:
    create = getattr(app.state, "session_create", None) if app is not None else None
    if create is None:
        return None
    parent = await asyncio.to_thread(runtime.session_conversation, slip.parent_session_id)
    project = await asyncio.to_thread(runtime.project, slip.project_id)
    if parent is None or project is None or not parent.agent_id:
        return None
    from fastapi import Request

    from omnigent.server.schemas import ProjectSessionCreateRequest

    skills = ", ".join(slip.skills) or "none"
    text = (
        f"You are a helper for ticket {slip.task_id} "
        f"(board stage {slip.stage_name}, access {slip.access}, skills: {skills}).\n"
        f"Brief:\n{slip.brief}\n\n"
        "Report progress with helper_progress(label, detail) as you work. "
        "Your final message is delivered to the Lead parent automatically "
        "when your turn ends; call helper_complete(result) only to save "
        "explicit evidence. You cannot approve or merge your own work; "
        "sign-off is human on exact SHA."
    )
    body = ProjectSessionCreateRequest.model_validate(
        {
            "agent_id": parent.agent_id,
            "project_id": slip.project_id,
            "parent_session_id": slip.parent_session_id,
            # Run id + attempt token: replacement/respawn sessions never
            # collide on the (parent_conversation_id, title) identity.
            "title": (
                f"{slip.stage_name} helper {slip.id[:8]}.{slip.attempt_token}: {slip.brief[:48]}"
            ),
            "initial_items": [
                {
                    "type": "message",
                    "data": {"role": "user", "content": [{"type": "input_text", "text": text}]},
                }
            ],
        }
    )
    # session_create is registered on app.state after Factory is built,
    # so it is read at spawn time, not configure time.
    request = Request({"type": "http", "app": app, "headers": [], "query_string": b""})
    session = await create(request, project.user_id, body)
    return str(session.id)


async def steer_helper_session(runtime: Any, app: Any, slip: Any, message: str) -> bool:
    """Deliver a Lead steer turn to the running helper via turn delivery."""
    delivery = getattr(app.state, "turn_delivery", None) if app is not None else None
    if delivery is None or not slip.worker_session_id:
        return False
    project = await asyncio.to_thread(runtime.project, slip.project_id)
    if project is None:
        return False
    import uuid

    from omnigent.db.db_models import current_workspace_id
    from omnigent.planes.api import TurnDeliveryRequest

    delivered = await delivery.deliver(
        slip.worker_session_id,
        TurnDeliveryRequest(
            workspace_id=current_workspace_id(),
            project_id=slip.project_id,
            stable_id=uuid.uuid4().hex,
            text=f"[Lead steer for ticket {slip.task_id}] {message}",
            user_id=project.user_id,
            automatic="ticket_update",
        ),
    )
    return bool(delivered)


async def cancel_helper_session(app: Any, slip: Any) -> bool:
    """Request ordinary Stop for the helper session; False when unavailable."""
    handler = getattr(app.state, "session_interrupt", None) if app is not None else None
    if handler is None or not slip.worker_session_id:
        return False
    from fastapi import Request

    request = Request({"type": "http", "app": app, "headers": [], "query_string": b""})
    try:
        await handler(request, slip.worker_session_id)
    except Exception:  # noqa: BLE001 - attempt cancel still records; stop is best effort
        return False
    return True
