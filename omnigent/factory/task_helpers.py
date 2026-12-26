"""Server-side helper spawn for task slips (flag-gated, additive).

Reuses the existing session-create handler registered on ``app.state``;
no new session storage, schema, or transport. Returns ``None`` when spawn
is unavailable so the slip stays queued for Lead attach; create failures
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

    from omnigent.factory.task_slip import BoardStage, preset_for_stage
    from omnigent.server.schemas import ProjectSessionCreateRequest

    instruction = preset_for_stage(
        BoardStage(slip.stage_id, slip.stage_name, slip.stage_instructions)
    )["instruction"]
    skills = ", ".join(slip.skills) or "none"
    text = (
        f"You are the {slip.preset} for ticket {slip.task_id} "
        f"(board stage {slip.stage_name}, access {slip.access}, skills: {skills}).\n"
        f"{instruction}\n\nBrief:\n{slip.brief}\n\n"
        "Before ending, call the Factory task_complete tool with your "
        "result; that report wakes the Lead parent. You cannot approve "
        "or merge your own work; sign-off is human on exact SHA."
    )
    body = ProjectSessionCreateRequest.model_validate(
        {
            "agent_id": parent.agent_id,
            "project_id": slip.project_id,
            "parent_session_id": slip.parent_session_id,
            "title": f"{slip.preset}: {slip.brief[:60]}",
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
