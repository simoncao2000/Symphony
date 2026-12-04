# Phase 4 Progress Ledger — Additional Adapters and Explicit Routing

## Baseline
- **Branch**: `phase-4` (from the Phase 4 plan commit `15e0c14`)
- **Plan**: [PHASE-4-PLAN.md](PHASE-4-PLAN.md)
- **Status**: **ACCEPTED AT PHASE 4 GATE** (operator approved; merged to `main`). 4A–4E are implemented, reviewed and committed. Live checks passed for Codex, Claude Code, Antigravity and OpenCode under the 4E security model.

## Security decisions (operator)
- **Original decision:** Phase 4 first shipped a strict-only policy. Symphony ran its own sandbox canary and refused any provider whose isolation it could not prove. That refused Claude Code and Antigravity.
- **Replacement (4E, 2026-12-04):** follows OpenAI Symphony's Elixir implementation and T3 Code's provider-specific permission model.
  - **Configuration only.** Symphony configures each provider's native sandbox and permission settings. It neither implements nor verifies enforcement, and it never refuses a provider because isolation is unverified. Strict mode, the canary, the OpenCode Seatbelt wrapper and the OpenCode effective-config probe are removed.
  - **Providers.** Codex, Claude Code, Antigravity and OpenCode run side by side with network access.
  - **Approvals.** An approval or input request pauses only its task as a durable pending approval. Other tasks keep running.
  - **Branches.** Each task runs in its own worktree on a `symphony/<task-id>` branch. Symphony never merges or pushes, and tasks stop at `HumanReview`.
  - **Reporting.** Preflight and status label each restriction as *enforced* or *advisory*.

## Milestone status

| Milestone | Commit | Status | Implemented by |
| --- | --- | --- | --- |
| 4A Contract suite, explicit routing, central security policy | `c32944e` | Done; independent review APPROVE | `codex/gpt-6.2-sol` high; `antigravity/gemini-4-neon` medium; `opencode/deepseek-v4.1-flash-free` |
| 4C Antigravity ACP adapter (generic ACP transport) | `04768c6` | Done | `antigravity/gemini-4-neon` medium |
| 4B Claude Code adapter | `8dc0290` | Done | `codex/gpt-6.2-sol` medium |
| 4D OpenCode adapter | `4ec5b51` | Done | `antigravity/gemini-4-neon` high |
| OpenCode Seatbelt hardening (superseded by 4E) | `7bb225b` | Removed in 4E | `codex/gpt-6.2-astra` high (partial); `claudeAgent/claude-opus-5-5` high |
| 4E Native provider security (strict mode and canary removed; net −2,886 lines) | `7aef0d4` | Done; review CHANGES_REQUESTED, fixed, re-review APPROVE | `codex/gpt-6.2-sol` high, fixes medium; reviews `claudeAgent/claude-sonnet-5-5` |

## Acceptance checks

| Check | Result | Evidence label |
| --- | --- | --- |
| Routing exit check: default, category and override routes; unauthorized, unavailable and at-capacity routes; a legacy Codex workflow | PASS: `cargo test -p symphony-cli --test phase4_routing_exit_check` | Fixture |
| Security exit check: all four adapters admitted with no verification step; native settings asserted per adapter; enforced/advisory labels; a second task runs while the first awaits approval, and the grant resumes it after restart | PASS: `native_routes_all_providers_and_approval_wait_releases_worker_slot`, adapter contract tests, `preflight_cli` | Fixture |
| Contract suites and crash teardown: Codex, Claude Code, Antigravity ACP, OpenCode | PASS | Fixture |
| Workspace gate | PASS: `cargo fmt --all --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace` (104 passed) | Fixture |
| Live: Codex 0.173.0 (`gpt-6.2-sol` low) | PASS. Admitted, edit on `symphony/<task-id>`, verification passed, `HumanReview`, 32,764 tokens, clean stop. | Live |
| Live: Claude Code 2.1.336 | PASS. Admitted, edit on `symphony/<task-id>`, verification passed, `HumanReview`, 34,736 tokens, clean stop. | Live |
| Live: Antigravity (`agy acp --sandbox`, `gemini-4-neon` low) | PASS. Generation 1 paused for an operator approval; after the grant, generation 2 made the edit; verification passed, `HumanReview`, clean stop. Usage reported as 0 tokens. | Live |
| Live: OpenCode v2.4.4 (free model) | PASS. Admitted, edit on `symphony/<task-id>`, verification passed, `HumanReview`, clean stop. Usage reported as 0 tokens. | Live |
| Earlier strict-mode live runs (pre-4E) | Codex PASS. OpenCode hit the free-tier limit. Claude Code and Antigravity were refused by policy. Superseded by the 4E runs above. | Live |

Live evidence: `/tmp/live-phase4/4e/<provider>/logs/`.

## Non-blocking risks
- **Advisory protection on OpenCode and Antigravity.** Their shells have host filesystem access. Credential and shared-ref protection depend on their own permission rules, and the reports say so.
- **Codex network and reads.** Codex network is open, and workspace-write still allows host reads. Both are reported as advisory.
- **Claude Code web tools.** WebFetch and WebSearch bypass the Claude Code Bash sandbox.
- **Codex file-change approvals.** They cannot be replayed, and the task asks the operator to re-run the operation.
- **Reused task branches.** A reused branch records the current base ref, so its diff can include base-ref movement.
- **Usage reporting.** Antigravity and OpenCode report 0 tokens where usage is really unknown. Phase 5 accounting should treat this as unknown.
- **Flaky test.** `codex_contract d3_transport_errors_and_limits` can time out under machine load. It passes when rerun and predates 4E.
- **Socket path limit.** `symphony start` fails cleanly when the `--state-dir` socket path exceeds the macOS 104-byte `SUN_LEN` limit.
