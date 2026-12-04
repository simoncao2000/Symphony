# Local compatibility record

Observed on 2026-12-03 on an Apple M1 with 16 GiB of RAM, running Darwin arm64. This record describes discovery before implementation. Model catalogs and account state can change between dispatches.

## Coding agents

| Tool | Local evidence | Authentication and models | Phase 1 decision |
| --- | --- | --- | --- |
| Codex CLI 0.172.0 | A private `codex app-server --listen stdio://` in a temporary directory answered `initialize`, `account/read`, `model/list`, and `skills/list`. The installed binary exported its JSON schemas. Both probes closed on stdin EOF. | `codex login status` reported ChatGPT. App Server independently returned account type `chatgpt`. See the catalog below. | Implement this wire protocol. Recheck the account, model, and effective permissions before sending project material. |
| Claude Code 2.1.334 | CLI help exposes print mode, streaming JSON input/output, explicit model, effort, and session resume. | `claude auth status --json` reported first-party Claude.ai Pro. The local CLI accepts low, medium, high, xhigh, max. T3 lists Opus 5.5, Sonnet 5.5, Haiku 5.5, and Fable 5.2. Model-specific account entitlement remains untested. | Future candidate for native streaming CLI. Keep its account and model semantics in its adapter. [Claude Code documentation](https://code.claude.com/docs/en/headless) |
| Google Antigravity CLI 1.5.23 | `agy acp --stdio --sandbox --disable-telemetry --include-default-customizations=false --gemini-dir <tmp>` answered `initialize` (`protocolVersion: 1`), `session/new` (zero model turns), `session/set_config_option`, `session/cancel` as a JSON-RPC notification (request with `id` hangs), `session/close`, and exited `0` on stdin EOF (`observed`; upgraded from `1.5.22`). `agy help sandbox` returned `unknown subcommand: sandbox`: no standalone command exists to run Symphony's confinement canary through `--sandbox` without a model turn (`observed`). | `session/new` returned `_meta.antigravity.tier` (`g1-pro-tier`) with real `HOME` + `--gemini-dir <tmp>` and `-32000 Authentication required` under isolated `HOME` (`observed`). Offered 20 combined models (`gemini-4-neon`, `gemini-4-carbon`, `gemini-4-hydrogen`, `gemini-pro-orchestrator*`, `claude-opus-5-5`, `claude-sonnet-5-5`), 4 modes (`default`, `accept-edits`, `auto`, `plan`), and `configOptions` (`model`, `thought_level`, `mode`). ACP `usage_update` carries context occupancy (`used`/`size`) only; per-turn token counts and ACP wire rate limits remain `unknown` (`agy usage --json` reports shared Gemini and Claude/GPT quota groups separately). | Implemented in `symphony-agents::acp` (generic ACP stdio transport/session separated from `antigravity` config) and registered as `antigravity-acp`. Strict mode refuses dispatch (`isolation: Unknown`) because `agy 1.5.23` cannot run Symphony's sandbox canary without a model turn. Scripted contract suite passes; live model turn remains open pending separate operator authorization. |
| OpenCode 2.4.3 | Installed CLI advertises ACP, `serve`, and a v2 API. Local model discovery returned `opencode/deepseek-v4.1-flash-free` and `opencode/hy4-flash-free`. | `opencode auth list --format json` returned an empty list. T3 advertised low/high/max variants for the first entry. Catalog visibility alone establishes neither authentication nor an allowance. | Future candidate for the installed server API or ACP after protocol comparison. Verify the installed v2 contract before choosing an SDK. [OpenCode server documentation](https://opencode.ai/docs/server/) |

The installed Codex server returned the following complete page. Its next cursor was empty.

| Model IDs | Supported reasoning effort |
| --- | --- |
| `gpt-6.2-sol`, `gpt-6.2-astra`, `gpt-6.1-terra`, `gpt-6.1-sol`, `gpt-6-astra`, `gpt-6-sol` | low, medium, high, xhigh, max, ultra |
| `gpt-6-luna`, `gpt-5.6-luna` | low, medium, high, xhigh, max |

Codex 0.172.0 schemas expose `thread/start`, `thread/resume`, `turn/start`, `turn/interrupt`, `turn/completed`, and `thread/tokenUsage/updated`. The usage notification includes the thread ID, turn ID, cumulative totals, and last-turn counts. The schema also exposes `account/rateLimits/read` and server requests for command, file-change, and permission approvals and user input. Generation establishes wire shapes. Turn execution, enforcement, usage delivery, and cancellation still need behavioral tests. [App Server protocol](https://developers.openai.com/codex/app-server/)

ACP offers a possible common transport for Antigravity and OpenCode. Revisit it when both integrations are in scope. A shared adapter would still need provider-specific discovery, authorization, billing policy, and tests for optional session operations. Codex's native interface already supplies the Phase 1 data. [ACP initialization and capabilities](https://agentclientprotocol.com/protocol/v1/initialization)

## Engineering tools and portability

| Tool | Installed evidence | Use |
| --- | --- | --- |
| Rust and Git | rustc 1.100.1, Cargo 1.100.1, Clippy 0.1.100, rustfmt 1.11.0-stable, Apple Git 2.50.1. Git lists detached worktree support. | Native application and verification tools. Recheck the supported Rust floor when pinning dependencies. |
| T3 Code and T3 Pstack | T3 CLI and desktop report 0.1.13. Active Pstack package is 2.9.1. A local model sheet with per-role choices is present. | Interactive engineering only. Symphony starts private provider processes and owns its state. T3's model sheet and interactive sessions stay under operator control. |
| Graphify | CLI 0.9.115. Project graph query succeeded with zero matching scheduler nodes. | Optional code navigation in approved projects. Check index coverage before relying on results. |
| Context Mode | CLI 2.2.4. MCP executed bounded source and catalog inspections. | Optional research tool for an equipped harness. |
| Agent Browser | CLI 0.45.0. The global skill exists. | Optional for tasks that require browser verification. This research did not start a browser session. |
| Global engineering skills | Files exist under `~/.agents/skills/`. Codex App Server listed TDD, investigation, impact analysis, safe refactoring, Build the Lever, technical writing, Agent Browser, and verification-skill creation and maintenance. | Select relevant portable instructions per project. Tool availability and permissions need a separate check in the worker's restricted profile. A listed T3-specific skill still requires T3. |

The probes enumerated skills in the current user's Codex environment. The other providers' independent skill discovery and MCP connectivity remain unverified. Treat these tools as optional. The Rust scheduler must start and schedule local tasks without T3, Graphify, Context Mode, Agent Browser, or a global skill directory.

## Reproducing discovery

Use `--version` and `--help` on the named executables. Generate schemas with `codex app-server generate-json-schema --out <temporary-directory>`. Open a new stdio server in a disposable directory. Send `initialize` with a client name and version, send `initialized`, then call `account/read` with `refreshToken: false` and paginate `model/list`. Call `skills/list` with that directory as the only cwd. Close stdin and reap the child. Report only account type, capability fields, and model IDs. Account responses can contain personal information.
