# Spec: Task-Centric Factory on the Existing Board — V1

Status: approved (2026-12-28)

## Objective

Run routine engineering work (maintenance, dependency upgrades, red CI) directly on the **existing Omnigent Board** with:
- **Zero separate `Tasks` tab** (`FactoryTaskList.tsx` removed)
- **Zero hardcoded stages** — reuse Omnigent's per-project configurable `Stages` (`omnigent/factory/stages.py`), so Board columns *are* the workflow stages
- **Zero mandatory per-stage helper spawning** — **one primary task-scoped worker** owns a ticket across stages, reading each stage's `instructions`, and spawning optional specialist helpers only when independent review or parallel work is needed
- **No session-row UI** — the ticket drawer shows **Attempt / Run**, **Result**, and **Evidence** (`SHA`, `MR`, `CI`), not `MAIN` / `HELPER 01` session rows or noisy stall-scanner walls

**Who this is for:** Engineers operating Software Factory across multiple repositories who want Muse/Duet-style outcome tracking inside Omnigent's existing Board.

## Core Design: Four Separate Lifecycles

Keep these distinct in data and UI:

| Record | Responsibility | Lifecycle |
|---|---|---|
| **Ticket** | Requested outcome, acceptance criteria, current Board `stage_id`, ownership | Durable |
| **Execution attempt** | Logical run (`attempt #`), session ID (debug link only), status, lease/heartbeat, result | Until completed or superseded |
| **Sandbox** | Files, processes, compute environment | On demand |
| **Evidence** | Commit SHA, MR link, test results, human sign-off decisions | Retained for review/audit |

## Stage & Execution Semantics (No Hardcoding)

1. **Stages come from `project.stages` (`Stages` in `omnigent/factory/stages.py`).**
   - Do not hardcode `STAGES = ("triage", "implement", "test", "review", "sign-off", "done")` or `STAGE_PRESETS`.
   - Active stages (`is_complete=False`) supply `stage.name` and `stage.instructions` (≤500-char hints) to the worker.
   - **Leave `tickets.update_ticket` and `signoffs.py` untouched in V1** — let upstream own stage-move sign-off enforcement; GitLab/CI branch protection remains the real merge gate.
   - Do not assume `review_stage` is non-None on custom boards, and do not rely on `stage_settings_fingerprint` for end-stage `outcome` changes (`cancelled` ↔ `done`).
2. **Task-scoped worker is the default execution pattern.**
   - One primary session owns a ticket across active stage transitions (do **not** auto-finalize the attempt on ordinary `status="completed"` turn ends in `notifications.py`).
   - Suppress automatic persistent-Reviewer wakeup (`notifications._review`) for task-owned tickets unless explicitly requested.
   - Additional helper sessions are **optional** (e.g. independent security/review check, parallel candidate), not forced per stage. **Both Lead and the task-scoped worker** may spawn an optional specialist helper, with **spawn depth capped at `1`** (matches Muse/Duet; helpers cannot recursively spawn more helpers).
   - Replaceable attempts: explicit lease renewal (for CI waits/steering), interrupt prior session before respawn, strict `attempt_token` fencing so stale/superseded attempts cannot write results or progress, and no silent `attempts > 2` drop in `parse()`.
3. **Coordinator-owned durability (retained from the task-slip experiment).**
   - Persist result **before** notifying/waking parent; never let `ack()` fail the `fit()` size check.
   - Retry unacknowledged notifications with a stable idempotency key; scope dispatch passes to owned projects in one bounded pass.
   - Keep durable audit evidence on `SqlProjectTicketEvent` (not evictable `SqlPreference`).
   - Register tools via `FactoryRuntime.register_tool_provider()` (do not grow `tools.py`).
   - Enforce `allow_only_tools` at the tool & sandbox boundary: call `invalidate_session_policy_specs_cache(session_id)` after `sync_managed()`, fail closed when `turn_delivery is None`, bind `worker_session_id` before initial turn delivery (cleaning up orphans on attach failure), and allow read-only skill tools (`Skill`/`load_skill`/`read_skill_file`) where needed.

## Board & Ticket Drawer UX

- **Board surface (`FactoryTicketBoard.tsx`, `FactoryTicketCards.tsx`, `FactoryTicketCardStatus.tsx`, `FactoryTicketGroups.tsx`):**
  - Keep zero `Tasks` tab (`FactoryTaskList.tsx` absent). Note: `ProjectKanbanBoard.tsx` is the non-Factory sessions board — untouched.
  - Keep existing `Filter` and `Group by` (`None`, `Owner`, `Kind`) unchanged for V1.
  - Reuse/extend `Ticket.card_status` + `TicketCardStatusLine` for one quiet execution status line on the card face (reconciling precedence with `TicketCardAgents` and `AskAttentionMark`, without duplicating status lines or exposing session IDs).
- **Ticket drawer (`FactoryTicketPanel.tsx`, `FactoryTicketRuns.tsx`, `FactoryTicketFinalResult.tsx`, `FactoryTicketRoles.tsx`, `FactoryTicketActivity.tsx`, `FactoryTicketLayout.tsx`):**
  - Reuse/compose with existing `FactoryTicketFinalResult.tsx` (`"Final update"` on completed tickets), `FactoryTicketWaitCard.tsx`, and `FactoryTicketPullRequests.tsx` rather than adding a competing result panel.
  - Tuck raw session-row UI (`FactoryTicketRoles.tsx`) behind an expandable debug view when task-attempt runs are present.
  - Handle both 1-column and 2-column expanded layouts (`width >= 900px`, where `Attachments` portals into `properties`).
  - Collapse **only** pure reminder/stall noise (`event.system && !event.payload.changes && !event.payload.cleared_needs_human`) — never hide merge/ask-clearing audit events.
  - Convert `groupTicketEvents()` to a discriminated group union, preserve `shownUnread` divider splits, participate in `ticketEventFoldKeys`/`openFolds` inheritance across pagination (`TICKET_EVENTS_PAGE_SIZE=50`), and auto-expand on `?event=<pos>`.

## Tech Stack

- Backend: Python (`omnigent/factory/*`), FastAPI, existing `SqlPreference` (no DB migration for V1 experiment), flag-gated behind `OMNIGENT_FACTORY_TASK_SLIP=1`
- Frontend: React 19, TypeScript, Vite, Vitest (`Node >= 22.15`)

## Commands

Run inside the active `packages/omnigent-factory/.worktrees/<name>` worktree:

```sh
# Backend tests & lint
pytest tests/factory/ -q
ruff check omnigent/factory/ tests/factory/

# Frontend tests & typecheck (Node >= 22.15 required for Vitest)
cd web && npx vitest run src/projectHome/
cd web && npx tsc --noEmit
```

## Project Structure (Key Files)

- `omnigent/factory/stages.py` — authoritative per-project `Stage` / `Stages` definitions (read-only reuse)
- `omnigent/factory/signoffs.py`, `tickets.py`, & `tools.py` — untouched in V1 (let upstream own stage-move sign-off enforcement; register tools via `FactoryRuntime.register_tool_provider()`)
- `omnigent/factory/task_attempts.py` — `ExecutionAttempt` model + durable result/wake store (arbitrary `Stages`, no `MAX_ATTEMPTS=2` drop, `attempt_token` fencing, `MAX_SPAWN_DEPTH = 1`)
- `omnigent/factory/task_attempt_policy.py` — policy cache invalidation, fail-closed `turn_delivery`, bind `worker_session_id` before Turn 1, read-only skill tools
- `omnigent/factory/task_attempt_tools.py` — `FactoryToolProvider` registered via `FactoryRuntime.register_tool_provider()`
- `omnigent/factory/module.py`, `runtime.py`, & `notifications.py` — minimal flag-gated wiring (<60 lines combined)
- `web/src/projectHome/FactoryTicketPanel.tsx` & `FactoryTicketRuns.tsx` — compose `Result & Runs` with existing `FactoryTicketFinalResult.tsx`, `FactoryTicketWaitCard.tsx`, and `FactoryTicketRoles.tsx`
- `web/src/projectHome/FactoryTicketActivity.tsx` & `factoryTicketEvents.ts` — discriminated fold groups for pure reminder/stall noise only, preserving pagination & unread dividers
- `web/src/projectHome/FactoryTicketCardStatus.tsx` & `FactoryTicketCards.tsx` — extend existing `TicketCardStatusLine` (no duplicate status line)
- `docs/specs/V1-measurement.md` & `docs/specs/pilot-cohort-template.csv` — V1 acceptance report, MR baseline delta, and matched 3-arm pilot tracking sheet

## Code Style

- Match existing `Stages` and Pydantic v2 models (`ConfigDict(extra="forbid")`, explicit IDs, no magic stage strings).
- In React/TypeScript, render from explicit fields (`attempt_number`, `stage_id`, `status`, `result`, `evidence`, `debug_session_id`) — never zip arrays by index or sniff English strings from messages.
- Keep diffs surgical: register tool extensions through `FactoryRuntime.register_tool_provider()` rather than growing `tools.py`.

## Testing Strategy

- **Backend unit/state tests (`tests/factory/`):**
  - Arbitrary custom project `Stages` (e.g. `Intake → Build → Security → Ship`) advance without hardcoded names.
  - `tickets.py`, `signoffs.py`, and `tools.py` remain unchanged relative to `upstream/main`; upstream sign-off gap is documented in `docs/specs/V1-measurement.md`.
  - Expired/superseded attempt writes are rejected via `attempt_token`; `attempt_number > 2` parses cleanly; `MAX_SPAWN_DEPTH = 1` enforced; `ack()` succeeds near capacity; unacknowledged results redeliver with a stable `wake_id`.
  - Policy cache is invalidated on helper spawn, fails closed if `turn_delivery` is missing, permits read-only skill tools, and cleans up orphans on attach failure.
  - Flag-off has zero effect; ordinary `status="completed"` turn end keeps multi-turn task worker alive; `_review` suppressed for task-owned tickets; dispatch respects `_owned_projects`.
- **Frontend component tests (`web/src/projectHome/`):**
  - Ticket drawer renders `Result & Runs` composed cleanly with `FactoryTicketFinalResult`, tucks raw `FactoryTicketRoles` behind debug disclosure, and collapses only pure reminder/stall noise while preserving unread dividers, pagination, and `?event=<pos>`.
  - Board card renders the single quiet execution status line without session IDs; no `Tasks` tab exists.

## Boundaries

- **Always:**
  - Commit and open MRs inside `packages/omnigent-factory` (never `omnigent-monorepo`).
  - Gate new behavior behind `OMNIGENT_FACTORY_TASK_SLIP=1` (off by default).
  - Keep all third-party binary teardown / external gist references out of code, commits, and descriptions.
- **Ask first:**
  - Any database schema migration (moving off bounded `SqlPreference` JSON).
  - Any change to upstream sign-off authority (`signoffs.py`).
  - Merging any MR or pushing to `upstream` (`omnigent-ai/omnigent`).
- **Never:**
  - Hardcode workflow stage names in logic or UI.
  - Let an agent bypass exact-SHA human merge/sign-off controls.
  - Ship a separate `Tasks` tab or mandatory per-stage helper spawning.

## Success Criteria

- [ ] No `Tasks` tab exists; `FactoryTaskList.tsx` is absent.
- [ ] A project with custom `Stages` (not `triage/implement/test/review/sign-off/done`) runs a ticket end-to-end with **one** multi-turn task-scoped worker session without getting killed on Turn 1.
- [ ] Opening the ticket drawer shows `Result & Runs` composed cleanly with `FactoryTicketFinalResult`, collapses only pure reminder/stall noise without breaking pagination or unread dividers, and tucks raw session IDs behind a debug link.
- [ ] `tickets.update_ticket`, `signoffs.py`, and `tools.py` remain untouched (matching `upstream/main`).
- [ ] Result persistence before wake, `ack()` never blocked by `fit()`, stable-ID redelivery, unique attempt identity, `attempt_token` stale-write rejection, `MAX_SPAWN_DEPTH = 1`, and fail-closed tool policy with cache invalidation all pass automated tests.
- [ ] `pytest`, `ruff`, `vitest`, and `tsc --noEmit` exit 0.

## Out of Scope (Deferred to V2)

- **Database migration** — moving execution attempts out of the bounded `SqlPreference` JSON store (`256 KB` / `200` slips) to dedicated tables once scale requires it.
- **New `Group by` options (`Stage`, `Helper state`)** — keep existing `None / Owner / Kind` for V1; revisit only if sweeping active runs across columns becomes painful.
- **Orchestrator/parallel-candidate UI** — support multi-branch racing and large-migration fan-out after the single task-scoped worker baseline is measured against stage-scoped helpers.
- **Automated benchmarking harness** — full automated replay harness comparing arms at scale (V1 ships the manual/structured measurement protocol and CSV template below).

## Locked Decisions (2026-12-28)

1. **Branch strategy:** Open **one fresh thin MR** against `upstream/main` (`a407a3a1e`) in `packages/omnigent-factory/`. Leave MR `!9` and `!10` archived as historical stage-centric prototypes.
2. **`done` gate:** Leave `tickets.update_ticket` and `signoffs.py` untouched in V1; let upstream own stage-move sign-off enforcement.
3. **Optional helper spawning:** Both Lead and the task-scoped worker may spawn optional specialist helpers, **depth capped at `1`**.
4. **Spec location:** Ships with the new MR at `packages/omnigent-factory/docs/specs/SPEC-task-centric-board.md`.

---

## Appendix: Evaluation & Pilot Measurement Plan

### 1. Matched 3-Arm Cohort Design

Compare three execution modes on **identical seeded tasks** (same repository, identical `baseline_sha`, same model/harness configuration, same spend cap, same acceptance criteria, isolated branches, never enabling two arms on the same live ticket):

| Arm (`arm`) | Execution Topology | Purpose in Comparison |
|---|---|---|
| `roles` | Legacy persistent role sessions (Lead → Engineer → Reviewer handoffs) | Production baseline |
| `stage_helpers` | Per-stage ephemeral helper runs (historical MR `!9` prototype shape) | Tests whether stage-scoped helpers beat persistent roles |
| `task_scoped_board` | V1: one primary task-scoped worker owning the ticket across project `Stages`, spawning depth-1 specialist helpers only when needed | Primary hypothesis under test |

- **Initial cohort scope:** At least 3 paired tickets (expandable to 10) spanning low/medium-risk work classes: `docs`, `dependency_bump`, `red_ci`, and bounded `bugfix`. Exclude `high` / `critical` risk work from unattended V1 pilot runs.
- **Merge rule:** Human-merge only on exact-head green CI across all three arms.

### 2. V1 Thin-Fork & Correctness Gates (Pre-Pilot)

Before running live pilot tickets, V1 must pass every engineering gate tracked in `docs/specs/V1-measurement.md`:
- **Thin-fork surface:** Zero edits to `omnigent/factory/tools.py`, `tickets.py`, `signoffs.py`, `ProjectKanbanBoard.tsx`, or `omnigent/db/migrations/`; minimal flag-gated diff in `module.py`, `runtime.py`, and `notifications.py` (<60 lines combined); materially smaller than MR `!9` (`+3,158 / -13` across 12 files).
- **Durability & safety proofs:** Automated tests proving result-before-wake, unbrickable `ack()`, stable `wake_id` redelivery, `attempt_token` stale-write rejection, `MAX_SPAWN_DEPTH = 1`, fail-closed `allow_only_tools` with `invalidate_session_policy_specs_cache()`, multi-turn worker survival, and zero flag-off side effects.
- **Lint & type gates:** `pytest`, `ruff check`, `ruff format --check`, `vitest`, `tsc --noEmit`, `dev/lint/custom_lint.py`, and `dev/lint/lint_reference_policy.py` all exit 0.

### 3. Per-Ticket Telemetry & Cost / Effort Accounting

Record every attempted ticket—including failures, retries, and cancellations—in `docs/specs/pilot-cohort-template.csv` (one row per `(arm, ticket_id)`):
- **Identity & scope:** `arm`, `repo`, `baseline_sha`, `work_class`, `risk`, `ticket_id`, `mr_id`, `stage_ids`.
- **Cycle-time timestamps (ISO-8601 UTC):** `admitted_at`, `review_ready_at` (first exact-head green CI + evidence ready), `merged_at` (empty unless human-merged).
- **Coordination overhead:** `primary_attempt_ids`, `helper_purposes` (semicolon-separated reasons any depth-1 helper was spawned, empty when none), `coordination_turns` (non-implementation handoff/triage/wake turns), `coordination_tokens`, `total_cost_usd` (sum of model + sandbox cost across all attempts and helpers for the ticket).
- **Decomposed human effort (minutes):** `human_minutes_review`, `human_minutes_steer`, `human_minutes_rescue`, `human_minutes_rework`, `human_minutes_setup`.
- **Verification & reliability:** `ci_sha` (40-hex exact commit tested), `ci_status` (`green` | `red` | `canceled` | `missing`), `outcome` (`merged` | `ready_unmerged` | `needs_input` | `failed` | `cancelled`), `recovery_faults` (count of lease expiries, duplicate wakes, stale-attempt collisions, or orphan cleanups observed), `followup_defect_or_revert` (`none` | `defect` | `revert`).

### 4. Decision Gate, Stop Conditions & Rollback

- **Provisional promotion gate (directional evidence from matched cohort):** `task_scoped_board` achieves equivalent or higher human-accepted merge rate with **zero** safety/policy violations, meaningfully lower coordination overhead (`coordination_turns`, `coordination_tokens`) and lower median `total_cost_usd` per accepted MR (provisional target: ≥25% lower than `roles`), without increasing total human minutes (`review + steer + rescue + rework + setup`) or `followup_defect_or_revert` rate.
- **Immediate stop conditions:** Any unauthorized repository/branch mutation, policy-cache bypass, duplicate publication, cross-project leakage, or unbounded spend immediately halts the pilot—flip `OMNIGENT_FACTORY_TASK_SLIP` off, interrupt active attempts, preserve audit history, and investigate.
- **Rollback rule:** `OMNIGENT_FACTORY_TASK_SLIP` defaults to off and toggles live without restart or schema rollback. Drain or cancel active task attempts before returning a project to legacy `roles` routing so no pending ticket is ever worked by two executors simultaneously.
