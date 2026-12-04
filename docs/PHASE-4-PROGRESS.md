# Phase 4 Progress Ledger — Additional Adapters and Explicit Routing

## Baseline
- **Branch**: `phase-4` (from the Phase 4 plan commit `15e0c14`)
- **Plan**: [PHASE-4-PLAN.md](PHASE-4-PLAN.md)
- **Status**: **Gate reached.** 4A–4D are implemented, reviewed and committed. The Codex live check passed. Three adapter live checks stay open: OpenCode (free-tier quota), and Claude Code and Antigravity (refused by strict policy). Per the plan, a missing entitlement leaves a live check open rather than blocking the gate.

## Security decisions (operator)
- Symphony owns one central `SecurityPolicy`. Enforcement reuses each provider's native sandbox and approval mechanism. There is no Symphony-owned sandbox launcher or inference proxy.
- Approval (tool permissions) and isolation (OS-level confinement) are separate axes. Approval never counts as isolation.
- `strict` mode, the default and only mode, refuses a provider unless Symphony's own runtime canary proves each of these:
  - outside-worktree write and read denial;
  - network denial for a tool command and for a spawned subprocess;
  - on macOS, detached-launch (LaunchServices) isolation.
- Strict mode needs a logged-in GUI session on macOS. Without one, providers other than Codex are refused.
- Claude Code and Antigravity cannot run the canary without a model turn, so they stay refused and their live checks stay open.
- OpenCode is accepted on these terms:
  - Shell commands are confined by Seatbelt at the OS level.
  - In-process tools are disabled by OpenCode's own config, which Symphony verifies before every session.
  - Read-only toolchain folders are allowed, with cargo credentials denied.

## Milestone status

| Milestone | Commit | Status | Implemented by |
| --- | --- | --- | --- |
| 4A Contract suite, explicit routing, central security policy, native-sandbox canary | `c32944e` | Done; independent review APPROVE | `codex/gpt-6.2-sol` high; `antigravity/gemini-4-neon` medium; `opencode/deepseek-v4.1-flash-free` |
| 4C Antigravity ACP adapter (generic ACP transport) | `04768c6` | Done; strict mode refuses (`native isolation unknown`) | `antigravity/gemini-4-neon` medium |
| 4B Claude Code adapter | `8dc0290` | Done; strict mode refuses (`native isolation unknown`) | `codex/gpt-6.2-sol` medium |
| 4D OpenCode adapter | `4ec5b51` | Done; strict mode admits on macOS | `antigravity/gemini-4-neon` high |
| OpenCode deny-default Seatbelt fix, canary read and detached-launch checks | `7bb225b` | Done; independent re-review APPROVE | `codex/gpt-6.2-astra` high (partial); `claudeAgent/claude-opus-5-5` high |

## Acceptance checks

| Check | Result | Evidence label |
| --- | --- | --- |
| Routing exit check: default, category, override; unauthorized, unavailable, at capacity; legacy Codex workflow | PASS: `cargo test -p symphony-cli --test phase4_routing_exit_check` (15) | Fixture |
| Contract suite, Codex | PASS: `cargo test -p symphony-agents --test codex_contract` (6) | Fixture |
| Contract suite and crash teardown, Antigravity ACP | PASS: `cargo test -p symphony-agents --test acp_contract` | Fixture |
| Contract suite and crash teardown, Claude Code | PASS: `cargo test -p symphony-agents --lib claude_contract` | Fixture |
| Contract suite and crash teardown, OpenCode; real zero-turn host canary | PASS: `cargo test -p symphony-agents --test opencode_contract -- --include-ignored` (7) | Fixture + host zero-turn |
| Workspace gate | PASS: `cargo fmt --all --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace` (111 passed) | Fixture |
| Live: OpenCode | OPEN. Canary admission, session open, rate-limit classification and teardown were observed. The first turn returned "Free usage limit reached" on four free models, so the shell edit and verification were not observed. A retry at 11:30 local got the same result on `deepseek-v4.1-flash-free` and `hy4-flash-free`: strict admission passed, the session opened, the task was released to `Queued` as rate limited, and teardown receipts showed `child_reaped` and `group_disappeared`. | Live |
| Live: Claude Code | OPEN by policy. Refused before launch with "native isolation unknown"; no process started. | Live |
| Live: Antigravity | OPEN by policy. Refused before launch with "native isolation unknown"; no process started. | Live |
| Live: Codex 0.173.0 | PASS. Strict admission with profile `symphony-worktree`; the session opened in write mode, which requires the exact sandbox echo including `excludeTmpdirEnvVar` and `excludeSlashTmp`. One-line edit in the disposable worktree; verification `grep -Fxq after TARGET.txt` passed; final state `HumanReview`, 1 turn; usage known (32,073 tokens); `stop` reported no unconfirmed workers and no Codex 0.173.0 process remained. Model `gpt-6.2-sol` low, ChatGPT account. | Live |
| Codex compatibility recheck | PASS: every method and field the adapter uses is present in 0.173.0; record updated | Zero-turn |

## Non-blocking risks
- **Git credentials:** the OpenCode shell can read the Git common dir, including `.git/config`. Credentials embedded there would be readable.
- **Homebrew contents:** all of `/opt/homebrew` is readable, including `var/` and `etc/` if services store data there. This could be narrowed later to the tool folders.
- **Untested launch paths:** only the LaunchServices detached-launch path is probed. The deny-default mach rules block other launchd paths, but nothing tests them.
- **Discovery suspension:** after a discovery teardown timeout, the provider stays suspended until a re-authorizing reload. `task retry` does not clear it.
- **Outside-write probe:** writes outside the worktree are probed at one location (a temp directory).
- **Socket path limit:** `symphony start` fails cleanly when the `--state-dir` socket path exceeds the macOS `SUN_LEN` limit of 104 bytes.
- **Flaky Codex test:** `codex_contract d3_transport_errors_and_limits` timed out once in review and passed on rerun. This is pre-existing.
- **File size:** `opencode/mod.rs` is 866 lines, over the 800-line guideline.
