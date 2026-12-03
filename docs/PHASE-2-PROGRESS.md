# Phase 2 Progress Ledger — Workspace Lifecycle and Recovery

## Baseline
- **Branch**: `phase-2/workspace-lifecycle-and-recovery` (branched from accepted Phase 1 commit `3c3d24c`)
- **Plan**: [PHASE-2-PLAN.md](PHASE-2-PLAN.md)
- **Status**: **ACCEPTED AT PHASE 2 GATE** (operator approved; awaiting commit/merge instruction)

## Milestone Status

| Milestone | Status | Owner | Summary |
| --- | --- | --- | --- |
| Core foundations (`workflow`, `worktree`, `journal` v2, `hooks`, `reload`, `cleanup`, `scheduler`) | Done | Coordinator | Added `HooksConfig`, `PreparedWorktree`/`remove_worktree`, journal schema v2 (hook/cleanup/reload columns + startup recovery for interrupted hooks & cleanups), `hooks.rs`, `reload.rs`, `cleanup.rs`, `WorkerLaunch.workflow`, `SchedulerControl::ReloadWorkflow`/`ReconcileCleanup`. |
| 2A/2B/2C CLI integration (`worker.rs`, `service.rs`, `views.rs`, `main.rs`) | Done | Delegated (`aeb5027a`) | Wired 150ms fingerprint workflow watcher (atomic replace detection), fail-closed `CodexReloadAuthorizer`, `CleanupContext` on `Scheduler`, `StatusView`/`task show`/`preflight` output, and `after_run` across all `worker.rs` exit paths. |
| 2A/2B/2C Core unit tests (`unit_a_contract.rs`, `phase2_lifecycle.rs`) | Done | Delegated (`8d803d16`, free OpenCode) | Updated `unit_a_contract.rs` (7/7 pass) and added `phase2_lifecycle.rs` (8/8 pass) covering 2A/2B/2C policies, atomic rename fingerprint, snapshot pinning, permission expansion, startup hook/cleanup recovery, and disposable Git repo cleanup matrix. |
| Phase 2 Exit Check CLI integration tests (`phase2_exit_check.rs`, `e_codex_stdio.py`) | Done | Delegated (`845f697f`) | Added 3 end-to-end CLI tests (3/3 pass in 4.63s) driving real `symphony` binary in disposable Git repos for two-task hook order/timeout, valid/invalid/unauthorized atomic reload, snapshot pinning, cleanup after restart, interrupted hook, interrupted cleanup, and repeated reconciliation preserving uncertain work & review record with no duplicate worker. |
| Documentation (`docs/SPEC.md`, `README.md`) | Done | Delegated (`f7719fa9`, free OpenCode) | Documented implemented & verified Phase 2 hooks, reload, and cleanup/recovery behavior; preserved `SPEC.md` and `docs/UPSTREAM-SPEC.md`. |

## Active Workers
- None (all delegated workers completed).

## Acceptance Checks
- [x] **2A · Hooks**: `after_create`, `before_run`, `after_run`, `before_remove` bound to validated worktree, profile, timeout, and supervisor; §9.4 failure semantics (`after_create`/`before_run` fatal, `after_run`/`before_remove` logged & ignored); interrupted hooks durably recorded (`active_hook`/`interrupted_hook`) and fenced on restart without silent replay.
- [x] **2B · Reload**: 150ms fingerprint watcher detects editor-style atomic file replacement; complete candidate validation before publish; last valid configuration retained on error (`last_reload_error`); active attempts pinned to authorized `WorkerLaunch.workflow` snapshot; permission-expanding reloads require authorization before dispatch (`pending_reload_authorization`).
- [x] **2C · Cleanup and recovery**: Reconciles terminal work at startup and on state change (`task done`, `task cancel`, ticks); removes only positively owned, reviewed (`Done`) worktrees matching `verified_content_digest` with intact `evidence_path` and stopped workers; preserves independent `ReviewRecord`; retains dirty, unreviewed, human-owned, interrupted, or ambiguously owned worktrees with reported `cleanup_reason`.
- [x] **Exit check**: Two tasks driven via CLI in disposable Git repos demonstrating hook order & timeout, valid/invalid/unauthorized reload during a run, cleanup after restart, interrupted hook and interrupted cleanup separately, and repeated reconciliation preserving uncertain work, review record, and leaving no duplicate worker.

## Verification Evidence (Fixture Results; No Live Provider Calls)
- `cargo check --workspace --all-targets` — **PASS** (exit 0)
- `cargo clippy --workspace --all-targets -- -D warnings` — **PASS** (exit 0, 0 warnings, `#![forbid(unsafe_code)]` preserved)
- `cargo test --workspace` — **PASS** (50 passed, 0 failed, 0 ignored):
  - `symphony-core`: `unit_a_contract` (7), `unit_b_scheduling` (8), `unit_c_worktrees` (1), `phase2_lifecycle` (8)
  - `symphony-cli`: `logging` (1), `preflight_cli` (2), `unit_b2_cli_and_journal` (3), `unit_c_supervision_and_recovery` (5), `unit_e_end_to_end` (4), `unit_e5_resources` (1), `phase2_exit_check` (3)
  - `symphony-agents`: `codex_contract` (5)
  - `symphony-trackers`: `local_tracker_contract` (2)
- `git diff --check` — **PASS**

## Blockers / Risks
- No blockers. Live Codex provider discovery was not exercised (all tests use deterministic scripted fixtures per policy).
- Existing untracked `docs/PHASE-2-PLAN.md`..`docs/PHASE-6-PLAN.md` preserved untouched; no `git commit` or `git push` performed.
