# Phase 6 Progress Ledger — External Task Source (Jira) and Optional Terminal UI

## Baseline
- **Branch**: `phase-6` (from `main` at `85069ac`)
- **Plan**: [PHASE-6-PLAN.md](PHASE-6-PLAN.md)
- **Status**: **IN PROGRESS**. 6A decided; 6B committed (`15e97bb`, fixture-verified). Jira live check PAUSED by operator. Scope redirected to tracker-agnostic direct task submission (6D CLI, 6E opt-in LLM refine, 6F TUI).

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
- **6C:** Superseded by the TUI decision. Evaluate a terminal dashboard after 6B passes. Ask the operator before adding Ratatui.
- **Security model:** Phase 4E native provider security unchanged. No Symphony-owned sandboxing, strict mode, or canary.

## Milestone status

| Milestone | Commit | Status | Implemented / reviewed by |
| --- | --- | --- | --- |
| 6A Select tracker (Jira, read-only) | — | Done (operator decision) | Operator |
| 6B Jira adapter: discovery, pagination, identity, priority, dependencies, refresh, retries, missing vs failed fetch | `15e97bb` | Done; review CHANGES_REQUESTED (bulkfetch 2xx without `issues` read as all-missing, plus 7 minor), fixed, re-review APPROVE | `antigravity/gemini-4-neon` high; fixes `antigravity/gemini-4-neon` medium; API fact-check `opencode/deepseek-v4.1-flash-free` high; review `claudeAgent/claude-sonnet-5-5` high, re-review medium |
| Jira live read probe (opt-in, no dispatch) | pending | Written; not run (operator paused Jira) | `antigravity/gemini-4-neon` medium |
| 6D Direct submission CLI: `run`, `--plan`, `tasks`, edit, draft review | — | Planned | — |
| 6E Opt-in `--refine` ticket structuring via configured provider | — | Planned | — |
| 6F Ratatui TUI over existing IPC/status | — | Planned | — |

## Acceptance checks

| Check | Result | Evidence label |
| --- | --- | --- |
| Tracker contract tests (pagination, duplicates -> one identity, priority, dependencies, retry/rate limits, missing vs failed fetch) | PASS: `cargo test -p symphony-trackers --test jira_tracker_contract` 17 passed, 0 failed | Fixture |
| Transient fetch failure preserves a running task | PASS: `cargo test -p symphony-cli --test phase6b_jira_service` 1 passed (bulkfetch 500s keep worker active, redacted `last_refresh_error`) | Fixture |
| Terminal transition stops work under the retention policy | PASS: same test; Done and Canceled stop workers and retain worktrees | Fixture |
| Authorized live discovery, dispatch, and reconciliation in a Jira test project | OPEN (paused by operator). Status category keys `new`/`indeterminate`/`done` and link stubs with `statusCategory` confirmed read-only on the operator's assigned tickets | Live (connector, structural fields only) |
| Odoo / database isolation | N/A (Jira selected) | — |
| Dashboard status agrees with CLI JSON; closing it leaves the scheduler running | OPEN (pending 6C decision) | — |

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
