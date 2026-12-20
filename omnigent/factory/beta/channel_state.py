"""Onboarding and channel lifecycle statechart.

Subgroup: disconnected -> connecting -> connected | needs_repair;
connected -> needs_repair (token expired/rejected, webhook missing);
needs_repair -> connecting (admin reconnect) | disconnected (admin removes).
Repo: unselected -> selected_observe (maintainer selects) -> selected_live
(intake rule live) -> selected_observe (rule observe) | disabled
(subgroup disconnected/token expired, maintainer revoked at recheck);
disabled -> selected_observe only after subgroup connected and maintainer
reverified. Ingress is exactly one of repo (A) or subgroup (C); A -> C only
after the repo webhook is disabled, C -> A only after subgroup selection is
removed. No state allows both ingresses, live without selection, or
selection without maintainer proof.
"""

from __future__ import annotations

from enum import StrEnum


class SubgroupState(StrEnum):
    DISCONNECTED = "disconnected"
    CONNECTING = "connecting"
    CONNECTED = "connected"
    NEEDS_REPAIR = "needs_repair"


class RepoState(StrEnum):
    UNSELECTED = "unselected"
    SELECTED_OBSERVE = "selected_observe"
    SELECTED_LIVE = "selected_live"
    DISABLED = "disabled"


SUBGROUP_TRANSITIONS: dict[SubgroupState, frozenset[SubgroupState]] = {
    SubgroupState.DISCONNECTED: frozenset({SubgroupState.CONNECTING}),
    SubgroupState.CONNECTING: frozenset(
        {SubgroupState.CONNECTED, SubgroupState.NEEDS_REPAIR, SubgroupState.DISCONNECTED}
    ),
    SubgroupState.CONNECTED: frozenset(
        {SubgroupState.NEEDS_REPAIR, SubgroupState.CONNECTING, SubgroupState.DISCONNECTED}
    ),
    SubgroupState.NEEDS_REPAIR: frozenset({SubgroupState.CONNECTING, SubgroupState.DISCONNECTED}),
}

REPO_TRANSITIONS: dict[RepoState, frozenset[RepoState]] = {
    RepoState.UNSELECTED: frozenset({RepoState.SELECTED_OBSERVE}),
    RepoState.SELECTED_OBSERVE: frozenset(
        {RepoState.SELECTED_LIVE, RepoState.DISABLED, RepoState.UNSELECTED}
    ),
    RepoState.SELECTED_LIVE: frozenset(
        {RepoState.SELECTED_OBSERVE, RepoState.DISABLED, RepoState.UNSELECTED}
    ),
    RepoState.DISABLED: frozenset({RepoState.SELECTED_OBSERVE, RepoState.UNSELECTED}),
}


def subgroup_transition(current: str, target: SubgroupState) -> SubgroupState:
    """Validate a subgroup transition; unknown stored state needs repair."""
    try:
        state = SubgroupState(current)
    except ValueError:
        state = SubgroupState.NEEDS_REPAIR
    if target is not state and target not in SUBGROUP_TRANSITIONS[state]:
        raise ValueError(f"subgroup cannot go {state.value} -> {target.value}")
    return target


def repo_transition(current: str, target: RepoState) -> RepoState:
    """Validate a repo transition; unknown stored state is disabled."""
    try:
        state = RepoState(current)
    except ValueError:
        state = RepoState.DISABLED
    if target is not state and target not in REPO_TRANSITIONS[state]:
        raise ValueError(f"repo cannot go {state.value} -> {target.value}")
    return target
