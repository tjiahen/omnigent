# Task-Centric Factory on the Existing Board — V1 Measurement & Acceptance Report

**Branch:** `exp/task-centric-board`  
**Base commit:** `upstream/main` @ `a407a3a1edb1ae7942ccb188825727d84e452acb`  
**Spec:** `docs/specs/SPEC-task-centric-board.md`  
**Pilot tracking sheet:** `docs/specs/pilot-cohort-template.csv`  
**Status:** V1 verification Pass 2 **GREEN (`SHIP`)** recorded by `@verifier` (2026-12-28) — all 5 `@mr-reviewer` blockers (`#92`) and all 3 CI lint/typecheck blockers (`#96`) caught and resolved before commit.

---

## 1. Thin-Fork Baseline Comparison vs. MR `!9` (`bc62efa41`)

Measured directly via `git -C packages/omnigent-factory/.worktrees/pr9-task-slip diff --stat a407a3a1e..bc62efa41`, `diff --numstat`, and `wc -l`:

| Metric | MR `!9` (`a407a3a1e..bc62efa41`, historical prototype) | V1 (`exp/task-centric-board`, thin MR) | Target / Gate |
| --- | --- | --- | --- |
| **Total files changed** | `12` | `18` code files (`10` modified, `8` new) + `4` spec docs (`22` total) | Surgical, modular (**PASS**) |
| **Total insertions / deletions** | `+3,158 / -13` | `+5,064 / -111` code (`+5,468 / -111` incl. `docs/specs/`) | Materially thinner on shared files (**PASS**) |
| **Alembic DB migrations added** | `0` | `0` | `0` (**PASS**) |
| **`omnigent/factory/tools.py` delta (LOC)** | `+401 / -2` (`1,447 → 1,846`) | `0 / 0` (byte-identical to `a407a3a1e`) | `0 / 0` (**PASS**) |
| **`omnigent/factory/tickets.py` delta** | `0 / 0` | `0 / 0` (byte-identical to `a407a3a1e`) | `0 / 0` (**PASS**) |
| **`omnigent/factory/signoffs.py` delta** | `0 / 0` | `0 / 0` (byte-identical to `a407a3a1e`) | `0 / 0` (**PASS**) |
| **Shared wiring (`module.py` + `runtime.py` + `notifications.py`)** | `+128 / -3` (`12` + `39` + `77/-3`) | `+49 / -1` (`12/0` + `13/0` + `24/-1`) | `< 60` lines combined (**PASS**; 90.8% smaller than MR `!9`'s `+530/-5` incl. `tools.py` & `app.py`) |
| **`omnigent/server/app.py` delta** | `+1 / -0` | `0 / 0` | `0` (**PASS**) |
| **Core engine file LOC** | `task_slip.py`: `1,010`; `task_helpers.py`: `256` | `task_attempts.py`: `991`; `task_attempt_policy.py`: `395`; `task_attempt_tools.py`: `735` | Split cleanly, `< 1,000` LOC/file (**PASS**) |
| **Separate `Tasks` tab (`FactoryTaskList.tsx` + test)** | `238` + `94` (`332` LOC) + `41/-8` in `FactoryTicketBoard.tsx` + `46/-0` in `factoryApi.ts` | `0` (`FactoryTaskList.tsx` absent; `FactoryTicketBoard.tsx` & `factoryApi.ts` untouched) | `0` (**PASS**) |
| **`ProjectKanbanBoard.tsx` delta** | `0 / 0` | `0 / 0` | `0 / 0` (**PASS**) |
| **Backend test file LOC** | `test_task_slip.py`: `943` | `test_task_attempts.py`: `576`; `test_task_attempt_wiring.py`: `913` (`1,489` total) | Focused unit + wiring coverage (**PASS**) |

### MR `!9` Exact Per-File `--numstat` (`a407a3a1e..bc62efa41`)

```text
12   0  omnigent/factory/module.py
77   3  omnigent/factory/notifications.py
39   0  omnigent/factory/runtime.py
256  0  omnigent/factory/task_helpers.py
1010 0  omnigent/factory/task_slip.py
401  2  omnigent/factory/tools.py
1    0  omnigent/server/app.py
943  0  tests/factory/test_task_slip.py
46   0  web/src/lib/factoryApi.ts
94   0  web/src/projectHome/FactoryTaskList.test.tsx
238  0  web/src/projectHome/FactoryTaskList.tsx
41   8  web/src/projectHome/FactoryTicketBoard.tsx
Total: 12 files changed, 3158 insertions(+), 13 deletions(-)
```

---

## 2. Verified Upstream Sign-Off Behavior Gap (`upstream/main` @ `a407a3a1e`)

### Unchanged-File Check
Command executed in `packages/omnigent-factory/.worktrees/task-centric-board`:
```sh
git diff a407a3a1e -- omnigent/factory/tickets.py omnigent/factory/signoffs.py omnigent/factory/tools.py
```
Result: **empty output (0 lines changed)** — `tickets.py`, `signoffs.py`, and `tools.py` are byte-identical to `upstream/main` (`a407a3a1e`).

### Upstream Behavior Verified by Live Probe on `a407a3a1e`
Command executed against real SQLite stores in `packages/omnigent-factory/.worktrees/task-centric-board`:
```sh
HOME=/tmp PYTHONPATH=packages/omnigent-factory/.worktrees/task-centric-board \
  packages/omnigent-factory/.venv/bin/python - <<'PY'
# Creates custom board: intake -> build -> ship (is_complete=True, outcome="done") / dropped (cancelled)
# Enables software_template work_rules (requiring 'approved')
# Worker session (LEVEL_EDIT, source_session_id=worker_conv.id) moves ticket to stage_id="ship"
# Then attempts to add label owner-ok=<40-hex> via given_sign_offs(...)
PY
```
Observed output:
```text
UPSTREAM_A407A3A1E_WORKER_MOVE_TO_DONE: stage_id= ship labels= [{'key': 'kind', 'value': 'feature'}] pending_signoffs= ['approved']
UPSTREAM_WORKER_OWNER_OK_LABEL: DENIED -> forbidden Only the project owner, in person, can add owner-ok
```

### Documented Gap & V1 Mitigation
- **Observed upstream behavior:** `signoffs.given_sign_offs()` strictly prevents agent workers from forging sign-off *labels* (`owner-ok` requires the project owner in person; `approved` requires the owner or a configured Reviewer role). However, `tickets.update_ticket()` does **not** block an edit-level worker (`LEVEL_EDIT`) from moving a ticket directly into an end stage with `is_complete=True, outcome="done"` even when sign-offs remain pending (`pending_signoffs=['approved']`), matching `docs/WORK_RULES.md:3-5` (*"they do not ... block stage moves"*).
- **V1 boundary (Locked Decision #2):** `tickets.py` and `signoffs.py` remain completely untouched in V1 so upstream owns stage-move sign-off enforcement cleanly. Real merge authority remains enforced outside the agent by **GitLab protected branches, required human merge approval, and independent CI**.

---

## 3. V1 Automated Verification Scorecard (`@verifier` Pass 2 — Final)

All 5 independent `x-review` blockers (`#92`) and all 3 Pass 1 CI lint/typecheck blockers (`#96`) were resolved and re-verified before commit (`@mr-reviewer` verdict: `SHIP` in `#104`):

| Check | Exact Command | Exit Code | Summary / Counts |
| --- | --- | --- | --- |
| **Core attempt + wiring tests** | `HOME=/tmp PYTHONPATH=. ../../.venv/bin/python -m pytest tests/factory/test_task_attempts.py tests/factory/test_task_attempt_wiring.py -q` | `0` | **17 passed** (`9` core + `8` wiring) in `17.23s` |
| **Factory regression suite** | `HOME=/tmp PYTHONPATH=. ../../.venv/bin/python -m pytest tests/factory/test_project_settings.py tests/factory/test_ticket_journeys.py tests/factory/test_notifications.py -q` | `0` | **674 passed, 2 skipped** in `591.94s` |
| **Python lint & format** | `ruff check` & `ruff format --check` on all 8 touched/added Python files | `0` | `All checks passed!`; `8 files already formatted` |
| **Python type check** | `pyrefly check omnigent/factory/{task_attempts,task_attempt_policy,task_attempt_tools,module,runtime,notifications}.py` | `0` | **0 errors** (`_ProjectRef.user_id: str \| None` fixed) |
| **Custom lint** | `PYTHONPATH=. ../../.venv/bin/python dev/lint/custom_lint.py` | `0` | **0 violations across repo** (`[plane-import-contract]` & `[web-transient-retry]` resolved) |
| **Reference-policy & cleanliness** | `lint_reference_policy.py --base a407a3a1e --head HEAD` & forbidden-string grep | `0` | `0` reference-policy violations; `0` forbidden token matches |
| **Frontend unit tests (Node `v26.8.1`)** | `PATH="/opt/homebrew/bin:$PATH" npx vitest run src/projectHome/{factoryTicketEvents.test.ts,FactoryTicketActivity.test.tsx,FactoryTicketRuns.test.tsx,FactoryTicketCardStatus.test.tsx}` (+ Pass 1 `FactorySmokeJourneys.test.tsx`) | `0` | **4 changed files: 81 passed** (`14 + 3 + 7 + 57`) in `13.02s`; **Smoke suite: 183 passed** (`264` total) |
| **Frontend typecheck** | `PATH="/opt/homebrew/bin:$PATH" npx tsc -p tsconfig.json --noEmit` | `0` | **0 errors** |

---

## 4. V1 Core Invariant Checklist (`@verifier` Pass 2 — All Verified)

- [x] **No hardcoded stages:** Arbitrary custom `Stages` (`Intake → Build → Security → Ship`) advance without magic stage names; `review_stage=None` handled safely.
- [x] **Replaceable attempts & fencing:** `attempt_number > 2` parses without silent drop; `attempt_token` rejects stale writes from superseded attempts; prior and lease-expired worker sessions are interrupted via `cancel_attempt_session` (`omnigent.planes.api.SessionInterruptRequest`) before respawn.
- [x] **Spawn depth cap:** `MAX_SPAWN_DEPTH = 1` permits Lead → worker (`depth=0`) → optional specialist (`depth=1`), checks caller session depth unconditionally (`if`, not `elif`), and requires `parent.worker_session_id == parent_session_id` when a worker passes `parent_attempt_id`.
- [x] **Coordinator durability:** Result persisted before `wake_pending`; `ack()` never fails `fit()`; generation-scoped `wake_id` (`sha256("task-attempt-wake:{id}:{redelivery_count}")[:32]`) stays idempotent per generation while admitting fresh turns after `requeue_stale_unacked()`; lease renewal supports CI waits; durable `audit_hook` wired in `FactoryRuntime.task_attempts()` writes `SqlProjectTicketEvent` rows (`kind="execution"`, `NOTIFICATION_SKIPPED`).
- [x] **Fail-closed tool policy:** `allow_only_tools` calls `invalidate_session_policy_specs_cache(session_id)` immediately after `sync_managed()`, fails closed when `policy_store` (for read-only) or `turn_delivery` is `None`, binds `worker_session_id` before Turn 1 with orphan cleanup on failure, permits read-only skill tools (`Skill`, `load_skill`, `read_skill_file`, `ToolSearch`), and passes `pyrefly` + `[plane-import-contract]`.
- [x] **Thin server wiring:** `tools.py`, `tickets.py`, `signoffs.py`, and `app.py` untouched (`0/0`); shared wiring is `+49 / -1` (`< 60`); `TaskAttemptToolProvider` registered via `FactoryRuntime.register_tool_provider()`; flag-off adds zero hooks/load; ordinary `status="completed"` turn end keeps multi-turn `depth=0` task workers alive; `_review` suppressed for task-owned tickets unless explicitly requested; dispatch scoped to `_owned_projects`; missing `ticket_id` rejected before spawn.
- [x] **Board & Drawer UX:** No `Tasks` tab (`FactoryTaskList.tsx` absent); `ProjectKanbanBoard.tsx`, `FactoryTicketBoard.tsx`, and `factoryApi.ts` untouched; `groupTicketEvents()` discriminated union collapses only pure reminder/stall noise (`event.system && !event.payload.changes && !event.payload.cleared_needs_human`) while preserving unread dividers, pagination, and `?event=<pos>`; `Result & Runs` composes cleanly with `FactoryTicketFinalResult` and tucks `FactoryTicketRoles` behind debug disclosure; `TicketCardStatusLine` respects person-wait suppression precedence, renders one quiet execution line with zero session IDs, and uses `APP_QUERY_DEFAULTS`.

---

## 5. Matched 3-Arm Pilot Summary (Post-V1 Live Runs)

**Workshop-first / atelier framing:** Revise the plan or checks whenever pilot evidence exposes a wrong assumption. **Three human-merged MRs are the existing adoption milestone, not proof of superiority.**

**Pilot arms (compared on matched tickets in `docs/specs/pilot-cohort-template.csv`):**
- **Arm A (`engineer_directed_assisted`):** Engineer-directed, agent-assisted maintenance under supervision (record manual / no-agent effort separately if available).
- **Arm B (`roles`):** Existing role-centric Factory.
- **Arm C (`task_scoped_board`):** Task-centric V1 on the existing Board.

**Tracking sheet stability:** Keep the 26-column `docs/specs/pilot-cohort-template.csv` schema stable for V1, and record two optional live-pilot companion fields alongside each ticket row when runs execute: `intent_verification_version` (spec/check revision active during the run) and `integration_staging_result` (post-merge integration/staging check outcome).

| Metric | Arm A: Engineer-Directed Assisted (+ manual baseline if available) | Arm B: Role-Centric Factory (`roles`) | Arm C: Task-Centric V1 (`task_scoped_board`) | Delta (Arm C vs Arm B / Arm A) |
| --- | --- | --- | --- | --- |
| **Paired tickets attempted / merged** | `TBD / not yet run on live repos` | `TBD / not yet run on live repos` | `TBD / not yet run on live repos` | `TBD` |
| **Median `total_cost_usd` per accepted MR** | `TBD / not yet run on live repos` | `TBD / not yet run on live repos` | `TBD / not yet run on live repos` | `TBD` |
| **Median `coordination_turns` / `coordination_tokens`** | `TBD / not yet run on live repos` | `TBD / not yet run on live repos` | `TBD / not yet run on live repos` | `TBD` |
| **Median time to `review_ready_at` (min)** | `TBD / not yet run on live repos` | `TBD / not yet run on live repos` | `TBD / not yet run on live repos` | `TBD` |
| **Median total human minutes (`review+steer+rescue+rework+setup`)** | `TBD / not yet run on live repos` | `TBD / not yet run on live repos` | `TBD / not yet run on live repos` | `TBD` |
| **Total `recovery_faults`** | `TBD / not yet run on live repos` | `TBD / not yet run on live repos` | `TBD / not yet run on live repos` | `TBD` |
| **Safety / policy violations (`target: 0`)** | `TBD / not yet run on live repos` | `TBD / not yet run on live repos` | `TBD / not yet run on live repos` | `TBD` |
| **`followup_defect_or_revert` count** | `TBD / not yet run on live repos` | `TBD / not yet run on live repos` | `TBD / not yet run on live repos` | `TBD` |
| **`intent_verification_version` / `integration_staging_result`** | `TBD / not yet run on live repos` | `TBD / not yet run on live repos` | `TBD / not yet run on live repos` | `TBD` |
