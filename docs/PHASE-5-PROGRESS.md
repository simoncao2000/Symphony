# Phase 5 Progress Ledger — Ordered Fallback, Shared Quotas, and Usage Visibility

## Baseline
- **Branch**: `phase-5` (from `main` at `4d8b6d4`)
- **Plan**: [PHASE-5-PLAN.md](PHASE-5-PLAN.md)
- **Status**: **READY FOR PHASE 5 GATE** (awaiting operator acceptance before fast-forward merge to `main`). 5A, 5B, 5C, scripted exit checks, M1 idle resource measurement, and live verification are complete and committed on `phase-5`.

## Operator decisions
- **Plan & live checks (2026-12-04):** Operator approved the Phase 5 plan and authorized live provider checks.
- **Phase 4 unknown-token fix:** Operator asked to fix Antigravity and OpenCode reporting `0` tokens where usage is unknown; fixed in 5C and live-verified on both providers (`usage: unknown`).
- **Provider-reported limits:** Operator asked to surface provider rate-limit / quota windows for Codex, Claude Code, and Antigravity (`agy`), leaving OpenCode as `unknown`. Implemented in 5C as strictly **advisory** snapshots (`ProviderLimitSnapshot`, `advisory: true`), never used as a hard dispatch gate unless rate-limited.
- **Security model:** Phase 4E native provider security remains unchanged. No Symphony-owned sandboxing, strict mode, or canary was reintroduced.

## Milestone status

| Milestone | Commit | Status | Implemented / reviewed by |
| --- | --- | --- | --- |
| 5A Ordered fallback policy, shared-quota cooldowns, SQLite V5 | `a35494a` | Done; independent review APPROVE | `codex/gpt-6.2-sol` high; review `claudeAgent/claude-sonnet-5-5` high |
| 5B Runtime fallback execution, outcome classification, teardown gating, bounded handoff, SQLite V6 | `4728722` | Done; independent review APPROVE | `antigravity/gemini-4-neon` high; review `claudeAgent/claude-sonnet-5-5` high |
| 5C Usage accounting rollups, unknown-usage fix, advisory provider limits, enforced vs advisory budgets, CLI visibility, SQLite V7 | `a577c99` | Done; independent review APPROVE (Findings 1 & 2 fixed before commit) | `codex/gpt-6.2-sol` high (partial, hit usage limit); handoff `antigravity/gemini-4-neon` high; review `claudeAgent/claude-sonnet-5-5` high |
| Phase 5 CLI exit-check suite and Phase 5 docs (`SPEC.md`, `README.md`) | `6afb464` | Done | `antigravity/gemini-4-neon` medium |
| Live-check bug fixes (`adapters.rs` `Unsupported` -> `MissingCapability`, live `agy usage --json` snake_case parser) | `5864457` | Done; live re-verified | `antigravity/gemini-4-neon` medium |

## Acceptance checks

| Check | Result | Evidence label |
| --- | --- | --- |
| 5A Ordered fallback policy, pinned default, shared-quota cooldowns, V4->V5 migration | PASS: `cargo test -p symphony-core --test unit_b_scheduling` (9 `phase5a_fallback` tests) | Fixture |
| 5B Runtime fallback, outcome classification (incl. OpenCode `"Free usage limit reached"`), teardown-before-transfer, handoff isolation, V5->V6 migration | PASS: `cargo test -p symphony-core --test unit_b_scheduling` (10 `phase5b_fallback` tests), `cargo test -p symphony-agents --lib acp::wire::tests` | Fixture |
| 5C Usage rollups, replay-safe dedup, unknown-usage preservation, advisory provider limits, enforced vs advisory CLI output, V6->V7 migration | PASS: `cargo test -p symphony-core --test unit_b_scheduling` (4 `phase5c_accounting` tests), `cargo test -p symphony-agents --test acp_contract` (6 passed), `cargo test -p symphony-cli --test phase5c_accounting_cli` | Fixture |
| Phase 5 CLI exit check: pinned zero-fallback, repeatable ordered fallback after teardown, shared vs independent quotas, auth/capability exclusions, empty eligible set, restart + usage replay, unknown usage, handoff isolation | PASS: `cargo test -p symphony-cli --test phase5_fallback_exit_check` (6 passed) | Fixture |
| Idle resource baseline vs Phase 1 M1 (`18,816–19,008 KiB`, `15` FDs, `0` children) | PASS: `cargo test -p symphony-cli --test unit_e5_resources -- --nocapture` — idle poll #2 `cpu=1.9% rss_kib=23632 open_fds=15 children=0`; idle poll #11 `cpu=0.9% rss_kib=21872 open_fds=15 children=0`; post-20 cycles `cpu=4.0% rss_kib=26080 open_fds=15 children=0 log_files=1 log_total_bytes=31606` | Fixture |
| Workspace gate | PASS: `cargo fmt --all --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace` (144 passed, 0 failed) | Fixture |
| Live: Ordered fallback `opencode` (unsupported model & unsupported mode) -> `antigravity-acp` | PASS (Runs 6 & 8). `opencode` excluded with `trigger=unsupported`, `FallbackDecision` recorded (`ordered_fallback`), `antigravity-acp` completed edit on `symphony/<task-id>`, passed verification, reached `HumanReview`, clean stop (`0` leftover children). | Live |
| Live: Unknown-token fix (OpenCode & Antigravity) | PASS (Runs 1, 6, 8). Both report `usage: unknown (coverage=unknown)` in `status` and `task show` (human and JSON), not `0 tokens`. | Live |
| Live: Advisory provider limits — Claude Code (`claude-code/rate_limit_event`) | PASS (Run 7). Populated `five_hour=36.0%` (300m), `seven_day=31.0%` (10080m), `status=allowed`, `advisory: true`; task reached `HumanReview` (`34593 tokens`, `coverage=complete`). | Live |
| Live: Advisory provider limits — Antigravity (`antigravity/agy-usage`) | PASS (Run 8). Populated `Weekly Limit Remaining=72.1%` (10080m), `Five Hour Limit Remaining=13.5%` (300m), `Weekly Limit Remaining=100.0%`, `Five Hour Limit Remaining=0.0% (disabled)`, `advisory: true`. | Live |
| Live: Codex `account/rateLimits/read` limits | OPEN (Run 2). Codex failed closed on authentication (`no authenticated account`) in the disposable environment, so Codex `advisory_limits` remained `unknown` live; sub-100% parsing is verified by fixture (`codex::wire::tests`). | Live / Fixture |
| Live: OpenCode `"Free usage limit reached"` rate-limit trigger | OPEN (Run 1). OpenCode free tier was not rate-limited during the run and succeeded directly (`HumanReview`). Rate-limit classification and fallback are verified by fixture (`acp::wire::tests`, `phase5_fallback_exit_check`). | Live / Fixture |

Live evidence: `/tmp/sym-p5-live/logs/`.

## Non-blocking risks
- **Codex live auth & limits:** Codex discovery failed closed (`no authenticated account`) during the live check; live Codex `account/rateLimits/read` advisory window display was not observed live (fixture-verified).
- **Claude Code unknown model classification:** Claude Code reports an unknown model as a terminal session failure (`Permanent`), blocking the task unless `permanent` is explicitly authorized in `on_failures`.
- **`PermissionDenied` under `Permanent`:** `AgentError::PermissionDenied` maps to `FailureClass::Permanent`; operators enabling `permanent` in `on_failures` should know it includes permission denials (5B review Finding 1).
- **Pre-V7 unattributed usage:** Legacy usage rows written before SQLite V7 without a `provider` column remain in task totals but are omitted from per-provider / per-quota-group rollups (5C review Finding 6).
- **Offline `SYMPHONY_ADVISORY_TOKEN_BUDGET`:** Offline `status` reads `SYMPHONY_ADVISORY_TOKEN_BUDGET` from the CLI process environment if set (5C review Finding 4).
- **Exhausted transfer `failed_providers`:** A task whose fallback list is exhausted stays `Queued` with `failed_providers` retained until operator `symphony task retry <ID>` clears the transfer state (5B review Finding 6).
