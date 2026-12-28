# RFC: Task-Centric Factory on the Existing Omnigent Board (V1)

**Owner:** unknown **Team:** unknown **Status:** DRAFT **Project:** `omnigent-factory` (`exp/task-centric-board`, base `a407a3a1e`)  
**Sources:** `docs/specs/SPEC-task-centric-board.md`, `docs/specs/V1-measurement.md`, `docs/specs/pilot-cohort-template.csv`, [Atelier, not software factory](https://rednafi.com/ai/atelier-not-factory/)

## Summary

Omnigent Factory currently routes routine tickets through persistent role sessions (Lead, Engineer, Reviewer), adding handoff turns, context rebuilds, and drawer noise. This RFC proposes an opt-in, workshop-first (atelier) mode on the Omnigent Board: one task-scoped worker owns a ticket across configured `Stages`, and Lead or that worker can spawn optional depth-1 specialist helpers for independent checks. The drawer adds `Result & Runs` and collapses pure reminder noise, while GitLab branch protection, CI, and human review remain the merge gate. All behavior sits behind `OMNIGENT_FACTORY_TASK_SLIP=1` (off by default) with zero migrations and no edits to `tools.py`, `tickets.py`, or `signoffs.py`.

## Background

On `upstream/main` (`a407a3a1e`), tickets follow per-project `Stages` (`omnigent/factory/stages.py`), and `FactoryNotifications` dispatches updates to persistent role identities. Role handoffs force each session to rebuild context and stall when notifications or leases slip. An earlier prototype in MR `!9` (`a407a3a1e..bc62efa41`, 12 files, `+3,158 / -13`) tested durable task slips, but hardcoded six stage names, spawned a helper per stage, added 401 lines to `tools.py`, and added a separate `Tasks` tab (`FactoryTaskList.tsx`, 238 lines).

Redowan Delowar's [Atelier, not software factory](https://rednafi.com/ai/atelier-not-factory/) models coding-agent work as a workshop: engineers scope tasks, assistants execute bounded steps, teams revise the plan or checks when evidence exposes a wrong assumption, and humans inspect verified output before shipping. Probing `upstream/main` (`a407a3a1e`) also confirmed an upstream gap: `signoffs.given_sign_offs()` stops agents from forging `owner-ok` labels, yet `tickets.update_ticket()` allows an edit-level worker to move a ticket into an end stage (`is_complete=True, outcome="done"`) with pending sign-offs (`V1-measurement.md`). V1 leaves `tickets.py` and `signoffs.py` untouched so upstream owns stage-move checks and SCM plus CI govern merging.

## Goals

- Reuse each project's configured `Stages` (`omnigent/factory/stages.py`) with zero hardcoded stages and no `Tasks` tab.
- Let one task-scoped worker own a ticket across active stages and multi-turn pauses (CI waits or human steering).
- Allow Lead and the primary worker to spawn optional depth-1 helpers with fail-closed `allow_only_tools` enforcement.
- Show status, outcomes, and attempt history on the Board card and drawer (`Result & Runs`), collapsing only pure system reminders.

**Out of scope:**
- Database migrations: keep bounded `SqlPreference` storage until pilot load justifies dedicated SQL tables.
- Editing `tickets.py` or `signoffs.py`: stage-move enforcement belongs upstream; merge control stays in SCM and CI.
- New Board `Group by` modes or multi-branch candidate views: keep `None`, `Owner`, and `Kind` grouping.

## Proposal

When a ticket enters an opted-in project under `OMNIGENT_FACTORY_TASK_SLIP=1`, it stays on the Omnigent Board and follows the project's `Stages`. Lead starts a Task Worker (`depth = 0`) stored as an `ExecutionAttempt` in the Attempt Store with an opaque `attempt_token`, renewable lease, and the active stage's `name` and 500-character `instructions`. Across active stages, `FactoryNotifications` keeps the attempt open after ordinary turns and suppresses automatic persistent-Reviewer wakeups on that ticket.

When independent checks help, Lead or the Task Worker spawns a Specialist Helper (`depth = 1`). Before Turn 1, the spawner installs `allow_only_tools`, invalidates the session policy cache, and binds `worker_session_id`. Depth-1 helpers cannot spawn children. On finish, the Attempt Store saves `result` and `evidence` before marking `wake_pending`, then wakes the parent with a stable `wake_id` across retries; stale workers fail fencing on `attempt_token`. The Omnigent Board card shows one status line (`working · attempt N`, `waiting · attempt N`, or `read-only`), the drawer renders `Result & Runs` beside `FactoryTicketFinalResult`, and CI and Human Merge gate shipping.

```mermaid
flowchart LR
  Board["Omnigent Board"] --> Lead
  Lead --> Worker["Task Worker"]
  Lead --> Helper["Specialist Helper"]
  Worker --> Helper
  Worker --> Store["Attempt Store"]
  Helper --> Store
  Store --> Lead
  Worker --> CI["CI and Human Merge"]
```

## Changes by repo

- **`omnigent-factory` (backend):** Adds `task_attempts.py` (statechart, `SqlPreference` store, fencing, depth cap), `task_attempt_policy.py` (fail-closed `allow_only_tools`, cache invalidation, orphan cleanup), and `task_attempt_tools.py` (`FactoryToolProvider` via `register_tool_provider()`). Adds flag-gated hooks in `module.py`, `runtime.py`, and `notifications.py` for read-only routes, `settings.task_attempts_enabled`, multi-turn survival, and `_review` suppression. Leaves `tools.py`, `tickets.py`, `signoffs.py`, `app.py`, and migrations untouched.
- **`omnigent-factory` (web):** Converts `factoryTicketEvents.ts` and `FactoryTicketActivity.tsx` to a discriminated fold union collapsing only pure system reminders. Extends `FactoryTicketCardStatus.tsx` and `FactoryTicketCards.tsx` for one status line, and mounts `FactoryTicketRuns.tsx` in `FactoryTicketPanel.tsx`. Leaves `ProjectKanbanBoard.tsx` untouched.

## Details

<details>
<summary>omnigent-factory</summary>

- **Flag:** `OMNIGENT_FACTORY_TASK_SLIP=1` (off by default). When off, `settings_view()` omits `task_attempts_enabled`, read routes return `404`, no hooks subscribe, and the web client skips attempt fetches.
- **Storage & lifecycle:** `queued -> running <-> waiting -> wake_pending -> delivered -> completed | failed | cancelled`. Key `factory_task_attempts:<project_id>` (`SqlPreference`, max 200 attempts, 256 KB cap), `MAX_SPAWN_DEPTH = 1`, audit mirrored to `SqlProjectTicketEvent`. `result` persists before `wake_pending`; `ack()` never fails pruning.
- **HTTP (`LEVEL_READ`, `attempt_token` stripped):** `GET /v1/projects/{project_id}/factory/attempts` (`{by_ticket, attempts}`) and `GET /v1/projects/{project_id}/tickets/{ticket_id}/attempts` (`{ticket_id, attempts}`).
- **Policy:** `access="read"` installs `allow_only_tools` (`Skill`, `load_skill`, `read_skill_file` allowed), invalidates policy cache, binds `worker_session_id` before Turn 1, and fails closed without `turn_delivery`.

</details>

## Rollout

1. **Flag-dark merge:** Land behind `OMNIGENT_FACTORY_TASK_SLIP=1` (default off) once checks in `V1-measurement.md` pass.
2. **Controlled pilot:** Enable on one authorized sandbox repo and compare matched tickets in `docs/specs/pilot-cohort-template.csv` across three arms: Arm A (engineer-directed, agent-assisted maintenance under supervision, recording manual/no-agent effort separately if available), Arm B (existing role-centric Factory), and Arm C (task-centric V1). Revise the plan or checks when evidence exposes a wrong assumption; three human-merged MRs are the existing adoption milestone, not proof of superiority.
3. **Ramp:** Expand to more repos once pilot metrics clear the owner-approved gate.
4. **Revert:** Unset `OMNIGENT_FACTORY_TASK_SLIP` live (no restart or schema rollback) and cancel active attempts before routing tickets back to Arm B.

## Risks

- **Upstream end-stage move gap:** On `a407a3a1e`, `tickets.update_ticket()` allows edit-level workers into `outcome="done"` stages with pending sign-offs. *Mitigation:* enforce merges with GitLab branch protection, CI, and human review, and track an upstream fix separately.
- **`SqlPreference` contention:** Single-row project JSON faces compression overhead and write contention at scale. *Mitigation:* bound field sizes, keep `ack()` immune to pruning failure, mirror audit rows to `SqlProjectTicketEvent`, and move to SQL tables in V2 if pilot load demands it.
- **Read-only policy race:** Delivering Turn 1 before policy sync or cache invalidation leaves a read helper unrestricted for up to 30 seconds. *Mitigation:* fail closed without `turn_delivery`, invalidate cache after `sync_managed()`, and delete orphan sessions on attach failure.

## Alternatives considered

- **Keep MR `!9` (`Tasks` tab, six hardcoded stages, per-stage helpers):** Rejected because it duplicated the Board UI, ignored project `Stages`, added 401 lines to `tools.py`, and rebuilt context per stage.
- **Patch `tickets.py` and `signoffs.py` in V1:** Rejected to keep the fork thin and avoid diverging from upstream sign-off logic.
- **Add new SQL tables and migrations upfront:** Rejected because V1 is opt-in and schema rollouts should wait for pilot evidence.

## Open questions

- Who is the named RFC owner and approving team for `exp/task-centric-board`? (Answerer: unknown)
- What paired-ticket sample size, cost threshold, and human-effort threshold govern ramping beyond the pilot? (Answerer: project owner)
- Should the upstream `tickets.update_ticket()` end-stage sign-off gap on `a407a3a1e` be filed upstream before or after the pilot? (Answerer: project owner)
- If `SqlPreference` concurrency or row size bottlenecks the pilot, should V2 move to dedicated core SQL tables or to `BetaStore` per-ticket documents? (Answerer: unknown)
