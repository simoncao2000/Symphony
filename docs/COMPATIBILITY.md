# Local compatibility record

Observed on 2026-12-03 on an Apple M1 with 16 GiB of RAM, running Darwin arm64. This record describes discovery before implementation. Model catalogs and account state can change between dispatches.

## Coding agents

| Tool | Local evidence | Policy and limits |
| --- | --- | --- |
| Codex CLI 0.173.0 | The App Server has a zero-turn stdio handshake and exposes `thread/start`, `turn/start`, and command approval RPCs. The prior read-only thread probe echoed network disabled. | The scripted contract checks workspace-write, the worktree writable root, network enabled, and the human approval reviewer. Native workspace-write allows host reads. Authenticated dispatch still requires a ChatGPT account and the selected model and effort. [App Server protocol](https://developers.openai.com/codex/app-server/) |
| Claude Code 2.1.336 | The CLI exposes stream-json, permission modes, host permission prompts, and UUID resume. Prior zero-turn discovery reported native Bash sandbox enabled. | The scripted contract checks `acceptEdits`, host prompts, credential denies, and session resume. Worktree and Bash rules cover different tools. Dispatch requires a first-party subscription. [Claude Code permissions](https://code.claude.com/docs/en/permissions) |
| Google Antigravity CLI 1.5.24 | The installed version reports 1.5.24. Prior zero-turn observations on 1.5.23 cover ACP v1 session setup, mode and effort options, and cancellation over stdio. | The scripted contract checks native `default` mode and ACP permission forwarding. agy owns the enforcement behind `--sandbox`. Actual network, credential, and command-specific restrictions depend on agy. [ACP tool calls](https://agentclientprotocol.com/protocol/v1/tool-calls) |
| OpenCode 2.4.4 | The CLI exposes ACP v1 under an isolated HOME and XDG environment. The built-in free catalog exposes model and effort options in `session/new` and `session/set_config_option`. | Symphony uses the v2 ordered `permissions` rules, including the `shell` action and `external_directory`. The deployment accepts only the free account class. Native configuration is advisory for shell and subprocess behavior. [OpenCode permissions](https://opencode.ai/docs/permissions/) |

The updated adapter behavior is exercised by scripted providers. Authenticated live model turns require separate authorization.

The installed Codex server returned the following complete page. Its next cursor was empty.

| Model IDs | Supported reasoning effort |
| --- | --- |
| `gpt-6.2-sol`, `gpt-6.2-astra`, `gpt-6.1-terra`, `gpt-6.1-sol`, `gpt-6-astra`, `gpt-6-sol` | low, medium, high, xhigh, max, ultra |
| `gpt-6-luna`, `gpt-5.6-luna` | low, medium, high, xhigh, max |

Codex 0.172.0 and 0.173.0 schemas expose `thread/start`, `thread/resume`, `turn/start`, `turn/interrupt`, `turn/completed`, and `thread/tokenUsage/updated`. The usage notification includes the thread ID, turn ID, cumulative totals, and last-turn counts. The schema also exposes `account/rateLimits/read` and server requests for command, file-change, and permission approvals and user input. Generation establishes wire shapes. Turn execution, enforcement, usage delivery, and cancellation still need behavioral tests. [App Server protocol](https://developers.openai.com/codex/app-server/)

Antigravity and OpenCode share ACP transport and permission forwarding. Their adapters select account, model, effort, and native mode separately. [ACP capabilities](https://agentclientprotocol.com/protocol/v1/initialization)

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

## External trackers

| Tracker | Evidence | Policy and limits |
| --- | --- | --- |
| Jira Cloud REST API v3 (`kind: jira`) | **Fixture-verified; live check OPEN.** Local HTTP fixture contract tests verify `POST /rest/api/3/search/jql` (`nextPageToken`, `isLast`, empty pages, dedupe by `id`, explicit `fields`), `POST /rest/api/3/issue/bulkfetch` (<= 100 batching, absent-on-2xx omission, error-as-`Unavailable`), ADF description extraction, `statusCategory.key == "done"` terminal mapping, inward `Blocks` dependencies, `429`/`503` `Retry-After` backoff, no-retry `401`/`403`, gateway `base_url` path prefixes, credential redaction, and scheduler reconciliation. | Strictly read-only (no writes to Jira). Basic Auth (`email` + API token) loaded from named env vars only at tracker construction; `https://` required except loopback `http://` for fixtures. Live verification against an authorized Jira Cloud tenant (real pagination tokens, scoped gateway tokens, permission-hidden omission, what bulkfetch `issueErrors` actually contains — IDs listed there currently count as missing, real ADF edge shapes, and burst `Retry-After` headers) remains **OPEN** pending operator authorization. [Enhanced JQL search](https://developer.atlassian.com/cloud/jira/platform/rest/v3/api-group-issue-search/#api-rest-api-3-search-jql-post) · [Bulk fetch issues](https://developer.atlassian.com/cloud/jira/platform/rest/v3/api-group-issues/#api-rest-api-3-issue-bulkfetch-post) · [Basic auth](https://developer.atlassian.com/cloud/jira/platform/basic-auth-for-rest-apis/) · [Rate limiting](https://developer.atlassian.com/cloud/jira/platform/rate-limiting/) |

## Reproducing discovery

Use `--version` and `--help` on the named executables. Generate schemas with `codex app-server generate-json-schema --out <temporary-directory>`. Open a new stdio server in a disposable directory. Send `initialize` with a client name and version, send `initialized`, then call `account/read` with `refreshToken: false` and paginate `model/list`. Call `skills/list` with that directory as the only cwd. Close stdin and reap the child. Report only account type, capability fields, and model IDs. Account responses can contain personal information.
