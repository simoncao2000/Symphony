# Phase 6 Progress Ledger — External Task Source (Jira) and Optional Terminal UI

## Baseline
- **Branch**: `phase-6` (from `main` at `85069ac`)
- **Plan**: [PHASE-6-PLAN.md](PHASE-6-PLAN.md)
- **Status**: **ACCEPTED AT PHASE 6 GATE** (operator approved 2026-12-05; `phase-6` fast-forwarded into `main` and both pushed to origin). 6A–6H done: Jira read-only tracker (live probe passed, no dispatch), direct task submission (`run`, `run --plan`, drafts, edit), deterministic plan splitting, TUI, stacked autonomous plan runs with `symphony init`, usage by stage, verification reuse, benchmark harness with a live `gpt-6-luna` run, and Auto-mode native decline. The T3 delegation bench arm was not run. Deferred items are listed under risks.

## Operator decisions
- **6A tracker (2026-12-04):** Jira (Jira Cloud). One tracker only; no other tracker stubs.
- **Scope:** Read-only. No comments, transitions, or other writes to Jira.
- **Live target:** Fixtures first. The live check stays OPEN until the operator names a disposable Jira test project and supplies a credential through `request_secret`.
- **Live check plan (2026-12-04):** Use the operator's Jira Cloud site, sandbox project only, with synthetic issues. Symphony and the integration owner only read. The operator creates the test issues and makes every state transition in the Jira UI.
- **Redirect (2026-12-04):** Operator paused Jira and asked for tracker-agnostic direct task submission: `symphony run "<requirement>"`, `run --plan <file.md>`, `tasks` commands, edit, review, and a TUI, all on the existing pipeline and local tracker.
- **Ticket generation:** Deterministic by default (no model call). Markdown headings and checklists become scope and acceptance criteria. `--refine` makes one opt-in call through the configured provider.
- **Review:** `run` queues immediately. `--review` holds the ticket as a draft until started.
- **Modes:** No new mode. `--mode` takes the existing auto, supervised, collaborate, and learn. `rush` is not added.
- **TUI:** Approved (Ratatui), built in parallel with the CLI over the same IPC and status paths.
- **Autonomy (2026-12-04):** `symphony run "<idea>"` runs unattended to the end. Subtasks that pass verification auto-complete, and each dependent subtask's worktree branches from its predecessor's `symphony/<task-id>` branch (stacked). Only the final branch stops at `HumanReview` for one human review and merge. Symphony still never merges or pushes.
- **Auto-split (2026-12-04, supersedes opt-in `--refine`):** A plain-prose idea gets one planning call through the configured provider, producing ordered subtasks. Structured Markdown plans are used as-is with no model call. `--no-refine` disables it.
- **Token efficiency (2026-12-04, supersedes auto-split):** Minimize total tokens per successfully completed task. Deterministic code owns scheduling, dependencies, monitoring, retries, and routine routing. Plain ideas take a single-agent fast path (one session, no separate planning call). A Markdown plan with several sections or checklists becomes stacked subtasks, split by code with no model call. `--split` forces one planning call. Auto-split becomes the default only if the benchmark shows lower tokens per success. Transfer only relevant context between agents; reuse checkpoints and verification evidence.
- **Benchmark (2026-12-04):** Compare Symphony with manual single-agent CLI and T3 delegation on identical requirements, acceptance tests, and model `codex/gpt-6.2-sol`. Operator authorized Codex quota for it. Metric: tokens per successful task, plus success rate and wall time.
- **Init:** Add `symphony init` (git repo, default `WORKFLOW.md`, first commit) so an idea needs no manual project setup.
- **6C:** Superseded. The operator approved the TUI directly as 6F.
- **Security model:** Phase 4E native provider security unchanged. No Symphony-owned sandboxing, strict mode, or canary.

## Milestone status

| Milestone | Commit | Status | Implemented / reviewed by |
| --- | --- | --- | --- |
| 6A Select tracker (Jira, read-only) | — | Done (operator decision) | Operator |
| 6B Jira adapter: discovery, pagination, identity, priority, dependencies, refresh, retries, missing vs failed fetch | `15e97bb` | Done; review CHANGES_REQUESTED (bulkfetch 2xx without `issues` read as all-missing, plus 7 minor), fixed, re-review APPROVE | `antigravity/gemini-4-neon` high; fixes `antigravity/gemini-4-neon` medium; API fact-check `opencode/deepseek-v4.1-flash-free` high; review `claudeAgent/claude-sonnet-5-5` high, re-review medium |
| Jira live read probe (opt-in, no dispatch) | `444097b` | Run 2026-12-04 on the operator's assigned tickets (`assignee = currentUser()`), read-only: discovery 5 Open + 3 Done, `by_ids` 9 requested -> 8 returned (missing id omitted), states/priorities/eligibility normalized | `antigravity/gemini-4-neon` medium; run by integration owner |
| 6D Direct submission CLI: `run`, `--plan`, `--review` draft hold, `task start`, `task edit`, `tasks` / `task resume` aliases | `3963da7` | Done. Review CHANGES_REQUESTED x4 (old service queued drafts; edits in HumanReview; dispatch before interaction setup; replays ignored settings; routing edits under a route pin; legacy replay after upgrade; concurrent replay race), all fixed; final narrow check FIXED/FIXED. Operator chose one last narrow round, then commit | `antigravity/gemini-4-neon` high (build and 4 fix rounds); reviews `codex/gpt-6.2-sol` medium |
| 6E Deterministic fast path and plan splitting | `b71a8ca` | Done. Plain `run` is already the single-agent fast path (one task, no planning call). `run --plan` with 2+ `## ` sections creates an ordered dependency chain; `--no-split`; keyed `KEY-1..N` replay with plan ownership and digest; HTML comments and fences skipped, unclosed comment fails safe. Review CHANGES_REQUESTED (derived-key adoption, edited-plan replay, comment headings), fixed; check FIXED/FIXED, comment edge fixed by integration owner. `--split` planning call deferred: no one-shot provider path outside a worker session | `antigravity/gemini-4-neon` high; review `codex/gpt-6.2-sol` medium |
| 6G Stacked autonomous runs: verified subtasks auto-complete, dependents branch from predecessor's verified commit, one final HumanReview; `symphony init` | `9aee8e2`, `cbe1313` | Done. Review APPROVE (no must-fix); follow-ups: auto-accept failure falls back to HumanReview, neutral `init` template (preflight-valid, failing placeholder verification, unauthorized provider), predecessor matched by plan ownership. Fixture: 3-step chain to one review with predecessor commits on the final branch; failure pauses, `task retry` resumes; restart mid-chain without duplicate launch or accept; canceled predecessor gates successor; worktree retention until chain end; supervised keeps its gates; `init` never overwrites | `codex/gpt-6.2-astra` high (quota ran out after tests passed; no implementer report); review `claudeAgent/claude-opus-5-5` high |
| 6H Token accounting by role and stage, verification-evidence reuse, benchmark harness (Symphony vs manual vs T3) | `5fae694` | Done. Live benchmark recorded below. Journal v8 nullable `stage` (initial/retry/rework/fallback) on generations and thread usage; replay-safe; per-stage, per-provider, and chain totals in `task show`, per-stage in `status --json`; unknown stays unknown. No `role` column (every metered call is the agent). Passing evidence reused only for same task, content digest, and command digest. `fixtures/bench/` harness with dry run. Review CHANGES with no must-fix; should-fix items resolved by documenting digest scope and post-upgrade stage inference | `antigravity/gemini-4-neon` high (quota ran out mid-task), finished by `claudeAgent/claude-sonnet-5-5` high; review `opencode/deepseek-v4.1-flash-free` max |
| 6H follow-up: Auto mode declines native approval requests; live bench auth and approval fixes | `9fb5b79` | Done. Live `gpt-6-luna` run showed Auto tasks pausing in `AwaitingHuman` on Codex escalations, and `task reject` blocking them. Auto now answers with the native decline (Codex `decline`, Claude `deny`, ACP `reject_once`) and the turn continues; never auto-approves; unsupported declines pause. Supervised/Collaborate/Learn unchanged. Bench passes `SYMPHONY_CODEX_AUTH_FILE` (README documents it). Live smoke: symphony 01-count passed, 142,656 tokens. Review APPROVE | `claudeAgent/claude-sonnet-5-5` high; review `opencode/deepseek-v4.1-flash-free` max |
| 6F Ratatui TUI over existing IPC/status | `f69532f`, fixes `f00952a`, merged `21208ea` | Done. Review CHANGES_REQUESTED (actions lacked IPC deadline and could freeze input; `task add` extraction conflicted with 6D; 4 minor), fixed; re-review APPROVE. TUI create reuses 6D `submit_local_task_add`; `s` starts drafts. TUI editing deferred (`task edit` covers it) | `codex/gpt-6.2-sol` medium (build, fixes); review `claudeAgent/claude-sonnet-5-5` high, re-review medium; merge conflict resolved by integration owner |

## Acceptance checks

| Check | Result | Evidence label |
| --- | --- | --- |
| Tracker contract tests (pagination, duplicates -> one identity, priority, dependencies, retry/rate limits, missing vs failed fetch) | PASS: `cargo test -p symphony-trackers --test jira_tracker_contract` 17 passed, 0 failed | Fixture |
| Transient fetch failure preserves a running task | PASS: `cargo test -p symphony-cli --test phase6b_jira_service` 1 passed (bulkfetch 500s keep worker active, redacted `last_refresh_error`) | Fixture |
| Terminal transition stops work under the retention policy | PASS: same test; Done and Canceled stop workers and retain worktrees | Fixture |
| Authorized live discovery, dispatch, and reconciliation in a Jira test project | PARTIAL. Live read-only discovery and refresh PASS (`cargo test -p symphony-trackers --test jira_live_probe -- --ignored`: Open 5, Done 3, by_ids 9 -> 8 with the missing id omitted). Live dispatch not run: the operator's real tickets are never dispatched without consent. Terminal transition stays fixture-verified | Live (read-only probe) + Fixture |
| Odoo / database isolation | N/A (Jira selected) | — |
| Dashboard status agrees with CLI JSON; closing it leaves the scheduler running | PASS: `cargo test -p symphony-cli --bin symphony tui::tests` 5 passed (shared readers, IPC request parity, q/Ctrl-C leave a Running fixture service active, silent-service timeout) | Fixture |

## Live benchmark (6H, integration owner)

Codex `gpt-6-luna`, one run per arm and spec, same prompt and acceptance script. Live; single runs, so noise is high.

| Arm | Spec | Success | Total tokens | Wall s |
| --- | --- | --- | --- | --- |
| manual (`codex exec`) | 01-count | yes | 263,309 | 48.7 |
| manual | 02-done | yes | 395,030 | 110.5 |
| manual | 03-filter-plan | yes | 227,253 | 69.9 |
| symphony | 01-count | yes | 142,656 | 60.4 |
| symphony | 02-done | yes | 312,348 | 112.4 |
| symphony | 03-filter-plan (2-step chain) | yes | 333,037 | 158.2 |

Tokens per success: symphony 262,680; manual 295,197 (11% fewer for Symphony). Average wall time: symphony 110 s, manual 76 s. The T3 delegation arm was not run (manual protocol in `fixtures/bench/README.md`). Earlier attempts before the auth and Auto-decline fixes are excluded.

## Gate runs (6H, integration owner)
- `cargo fmt --all --check`: exit 0
- `cargo clippy --workspace --all-targets -- -D warnings`: exit 0
- `cargo test --workspace`: exit 0, 221 passed, 0 failed

## Gate runs (6G, integration owner)
- `cargo fmt --all --check`: exit 0
- `cargo clippy --workspace --all-targets -- -D warnings`: exit 0
- `cargo test --workspace`: exit 0, 211 passed, 0 failed (216 after follow-ups)

## Gate runs (6E, integration owner)
- `cargo fmt --all --check`: exit 0
- `cargo clippy --workspace --all-targets -- -D warnings`: exit 0
- `cargo test --workspace`: exit 0, 205 passed, 0 failed

## Gate runs (6F merge, integration owner)
- `cargo fmt --all --check`: exit 0
- `cargo clippy --workspace --all-targets -- -D warnings`: exit 0
- `cargo test --workspace`: exit 0, 191 passed, 0 failed

## Gate runs (6D, integration owner)
- `cargo fmt --all --check`: exit 0
- `cargo clippy --workspace --all-targets -- -D warnings`: exit 0
- `cargo test --workspace`: exit 0, 186 passed, 0 failed

## Gate runs (6B, integration owner)
- `cargo fmt --all --check`: exit 0
- `cargo clippy --workspace --all-targets -- -D warnings`: exit 0
- `cargo test --workspace`: exit 0, 164 passed, 0 failed

## Non-blocking risks
- Jira returns 404 for both deleted and permission-hidden issues, so a revoked permission reads as "missing".
- Status category `done` on issue payloads, `statusCategory` on link stubs, issue `id` stability across project moves, and bulkfetch `issueErrors` contents are inferred, not doc-guaranteed. The live check must confirm them.
- Offline `task list`/`task show` show the numeric Jira `id`, not the issue key, until the service runs.
- Renamed "Blocks" link types are not recognized.
- The display cache assumes one sequential caller (the scheduler). Documented in `jira/mod.rs`.
- One failing tracker call can hold the scheduler loop up to `call_timeout_ms` (max 60 s).
- 6D: local tracker schema V3 adds nullable `local_tasks.control_json` (draft and setup-hold state, original interaction options). Rows from before V3 keep legacy replay semantics; a pre-V3 keyed add that failed before journal setup is not completed on replay.
- 6D: `task decompose` still creates and initializes subtasks in two steps (pre-existing window before setup).
- 6D: `task edit --label` replaces user labels and cannot clear them to empty; `--plan` and `--description-file` cap at 256 KiB to stay under the IPC line cap.
- 6E: unkeyed split runs that fail midway leave earlier subtasks; rerun without `--id` duplicates them. `--split` needs a worktree-free one-shot provider call, planning-usage accounting, and provider resolution outside a worker launch.
- 6G: plans split with `--id` under 6E have no checkpoint commit, so a successor of a pre-6G accepted step blocks until re-run. Checkpoint commits use `git add -A` (local only, never pushed); untracked non-ignored files are included.
- 6H follow-up: an agent that keeps re-requesting a declined escalation is bounded only by the task deadline. Claude `deny` and ACP `reject_once` continuation are fixture-verified only. `approval_decline_unsupported` is also logged for decline write failures.
- 6H: evidence reuse trusts a pass when only gitignored files, file modes, `timeout_seconds`, or inputs outside the worktree changed (documented). Bench manual arm has no timeout, `task show` poll aborts on a transient failure, CSV fields unquoted. Symphony arm tokens include its prompt template.
- 6D grew to about 3,200 lines, mostly tests and replay/upgrade safety.
