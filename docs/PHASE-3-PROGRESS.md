# Phase 3 Progress Ledger — Human Interaction on One Engine

## Baseline
- **Branch**: `phase-3` (branched from accepted Phase 2 commit `ec9a6f2`)
- **Plan**: [PHASE-3-PLAN.md](PHASE-3-PLAN.md)
- **Status**: **ACCEPTED AT PHASE 3 GATE** (operator approved; all 3A–3D and Exit Check fixture verifications passed; independent Sonnet review verdict: **PASS**)

## Milestone Status

| Milestone | Status | Owner | Model / Effort | Summary |
| --- | --- | --- | --- | --- |
| 3A–3D Core contracts, journal v3, scheduler, cleanup (`interaction.rs`, `workflow.rs`, `reload.rs`, `agent.rs`, `journal.rs`, `scheduler.rs`, `cleanup.rs`) | Done | Coordinator | `antigravity/gemini-4-neon` (`thought_level=medium`) | Added `ExecutionMode`, `resolve_effective_mode`, `TaskOwner`, `ConsequentialAction`, `InteractionRequest`, `ApprovalGrant`, `LearnState`, `SubtaskSpec`, journal schema v3 (`journal_interaction_requests` + mode/owner/pending/grant/learn columns), `JournalState::AwaitingHuman`, safe-checkpoint mode switching, exact `(request_id, revision)` binding & obsolete replay refusal, edit ownership conflict checks, and human/Learn worktree retention in cleanup. |
| 3A–3D CLI & worker integration (`ipc.rs`, `views.rs`, `worker.rs`, `service.rs`, `main.rs`) | Done | Coordinator + Delegated (`phase3-cli-main-wiring-01`) | `antigravity/gemini-4-neon` (`medium`) + `opencode/deepseek-v4.1-flash-free` (`variant=high`) | Wired `symphony mode show\|set`, `task add --mode/--owner/--parent/--workspace-key`, `task mode`, `task owner`, `task approve/reject/respond`, `task decompose`, `task message`, `task learn hint\|submit` (online IPC + offline fallbacks) and mode-aware worker loop. |
| 3A–3D Core unit & contract tests (`phase3_interaction.rs`) | Done | Delegated (`phase3-core-tests-01`) | `opencode/deepseek-v4.1-flash-free` (`variant=high`) | Added 14 core tests covering mode precedence, reload expansion checks, safe-checkpoint mode tightening, approval persistence/replay refusal, ownership conflict refusal, session messaging gating, and Learn restart/hint/review flow. |
| Phase 3 CLI Exit Check tests (`phase3_exit_check.rs`) | Done | Delegated (`phase3-cli-exit-check-01`) | `antigravity/gemini-4-neon` (`thought_level=medium`) | Added end-to-end CLI tests in disposable Git repos driving the real `symphony` binary against a scripted stdio Codex server across all 4 modes, restart during approval wait, obsolete approval replay, live mode tightening, Collaborate decomposition/conflict/messaging refusal, Learn restart & intact attempt, plus Auto fixture rerun. |
| Documentation (`docs/SPEC.md`, `README.md`) | Done | Delegated (`phase3-docs-update-01`) | `opencode/deepseek-v4.1-flash-free` (`variant=high`) | Updated `docs/SPEC.md` and `README.md` with Phase 3 behavior and CLI commands while preserving `SPEC.md` and `docs/UPSTREAM-SPEC.md` untouched. |
| Independent Review & Enforcement Hardening (`phase3-sonnet-review-01` -> `phase3-review-fixes-01` -> `phase3-sonnet-rereview-01`) | Done (**PASS**) | Delegated (`claudeAgent` + `antigravity`) | `claudeAgent/claude-sonnet-5-5` (`effort=medium`) + `antigravity/gemini-4-neon` (`thought_level=medium`) | First Sonnet review returned `CHANGES_REQUESTED` (4 real enforcement findings). Hardened `RunContext.read_only` -> Codex `thread/start` `"sandbox": "read-only"` + `readOnly` confirmation, before/after worktree digest guard prior to `after_run`, shared `run_verification_suite` + `ReviewRecord` in Learn review, fail-closed rejection of unsupported `command` gate, and rogue-agent edit-blocking CLI tests. Fresh Sonnet re-review returned **PASS**. |

## Acceptance Checks
- [x] **3A · Policy and transitions**: `task > project > global > Auto` resolution; durable mode, owner, pending request, and task/journal revision persistence (journal schema v3); safe-checkpoint mode transitions exposing `immediate` vs `next_safe_checkpoint`; reload expansion checks on `interaction.mode` and `interaction.consequential_actions`; shared scheduling, worktrees, cancellation, budgets, and verification across all modes.
- [x] **3B · Supervised**: Autonomous read-only investigation & plan production (`sandbox: "read-only"` + before/after digest guard); pause in `AwaitingHuman` before configured consequential actions (`edit`, `delete`; unsupported `command` rejected with field error while `approval_policy` is `never`); exact `(request_id, revision)` binding and obsolete replay refusal; ambiguous requirements surfaced as `Input` requests.
- [x] **3C · Collaborate**: Explicit `agent` or `human` ownership; task decomposition into parallel subtasks with independent detached Git worktrees; conflicting edit ownership refused (duplicate `edit_workspace_key` and live worker transfer); live session communication (`task message`) exposed only when the adapter supports it (explicitly refused on Codex App Server).
- [x] **3D · Learn**: Codebase-grounded explanation and progressive hints before a solution (`task learn hint`); human implementation turn persisted across restart (`AwaitingHuman`, `owner = human`); read-only review + shared verification suite + short learning summary (`task learn submit`); human's worktree attempt verified intact and retained by cleanup.
- [x] **Exit check**: All 4 modes demonstrated via the real `symphony` CLI on disposable tasks; restart during approval wait; obsolete approval replay refused; running task switched to a more restrictive mode at safe checkpoint; stale approval and rogue-agent edits blocked; overlapping owners refused; Learn leaves human's attempt intact; Auto fixture (`unit_e_end_to_end`, `phase2_exit_check`) rerun and passing.

## Verification Evidence (Fixture Results; No Live Provider Calls)
- `cargo check --workspace --all-targets` — **PASS** (exit 0)
- `cargo clippy --workspace --all-targets -- -D warnings` — **PASS** (exit 0, 0 warnings, `#![forbid(unsafe_code)]` preserved in all 4 crates)
- `cargo test --workspace` — **PASS** (69 passed, 0 failed, 0 ignored):
  - `symphony-core`: `unit_a_contract` (7), `unit_b_scheduling` (8), `unit_c_worktrees` (1), `phase2_lifecycle` (8), `phase3_interaction` (14)
  - `symphony-cli`: `logging` (1), `preflight_cli` (2), `unit_b2_cli_and_journal` (3), `unit_c_supervision_and_recovery` (5), `unit_e_end_to_end` (4), `unit_e5_resources` (1), `phase2_exit_check` (3), `phase3_exit_check` (5)
  - `symphony-agents`: `codex_contract` (5)
  - `symphony-trackers`: `local_tracker_contract` (2)
- `git diff --check` — **PASS** (exit 0)

## Blockers / Non-Blocking Risks
- **Blockers**: None for the Phase 3 fixture acceptance gate. Live Codex provider check remains gated on separate operator authorization (all Phase 3 tests used deterministic scripted stdio Codex servers).
- **Non-blocking risks noted by Sonnet review**:
  - In Learn `Reviewing`, a failed `run_verification_suite` currently routes through `record_verification_failure` (bounded by `max_failure_retries`, never writing or marking verified) rather than handing straight back to `AwaitingHuman`; a follow-up phase can route Learn verification failures directly to the human turn.
  - The before/after read-only worktree digest guard runs on completed turns; aborted/stalled turns never record approval or verification, and any stray write would be caught on the next run.
- Existing untracked `docs/PHASE-3-PLAN.md`..`docs/PHASE-6-PLAN.md` preserved untouched; no `git commit` or `git push` performed.
