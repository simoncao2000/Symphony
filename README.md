# Symphony

Symphony is a local Rust CLI that turns a plain-English idea into verified Git worktrees ready for your review. You run one command. Symphony plans larger ideas into parallel steps, gives each step its own branch and worktree, runs your chosen coding agent (`claude`, `codex`, `antigravity-acp`, or `opencode`) inside that provider's native sandbox, runs your test suite, and stops at `HumanReview`. It never merges or pushes. One foreground or background service per repository owns all scheduling, backed by a SQLite journal for crash and restart recovery.

Symphony is a Rust implementation of [openai/symphony](https://github.com/openai/symphony). See [License and attribution](#license-and-attribution).

## Quick start

You need a Rust toolchain (1.89 or newer, edition 2024), Git, and at least one supported coding agent CLI installed and logged in.

1. Install the CLI from this repository:

   ```bash
   cargo install --path crates/symphony-cli
   ```

2. Initialize your project once:

   ```bash
   cd your-project
   symphony init
   ```

   `symphony init` creates a Git repo if needed, detects an installed provider (`claude`, `codex`, `agy`, `opencode`), detects your test command (`cargo test`, `npm test`, `go test ./...`, `pytest`, or `make test`), and writes `WORKFLOW.md`.

3. Submit work:

   ```bash
   # Short task (runs directly without a planning call)
   symphony run "Add a --verbose flag to the export command"

   # Multi-part idea (auto-planned into parallel steps + one final review)
   symphony run "Extend the library with:
   - integration tests in tests/add_tests.rs
   - a runnable demo in examples/demo.rs
   - README usage examples for both"
   ```

   If no service is running for the repository, `run` starts one in the background and prints its PID, log path, and `symphony stop`.

4. Monitor and review:

   ```bash
   symphony status            # live tasks, routing, usage, limits
   symphony tui               # interactive terminal monitor
   symphony task show SYM-3   # inspect diff summary, test output, and handoff
   symphony task done SYM-3   # accept verified worktree (or: task retry SYM-3 --changes "...")
   ```

   Merge or push the `symphony/<task-id>` branch yourself when ready.

5. Stop the background service when finished:

   ```bash
   symphony stop
   ```

## How `symphony run` works

- **Short ideas stay one task.** A requirement under 30 words with no Markdown list lines (`- `, `* `, `+ `, or `1.`/`1)`) skips planning and queues a single task directly. Pass `--no-plan` to skip planning for any idea.
- **Longer or listed ideas plan automatically.** Symphony runs one bounded (180-second), read-only planning turn against the default provider to split the idea into 2–8 ordered steps, then cleans up the disposable planner worktree and branch. Any missing/invalid workflow, timeout, input request, or malformed output falls back cleanly to a single task.
- **Independent steps run in parallel.** Steps with no dependency path run concurrently up to `agent.max_concurrent_agents` (default: 1 worker per 4 logical CPUs, clamped to `1..=2`). Parallel steps are scoped to disjoint files; steps that must edit a shared registration or manifest file run sequentially so their test suites pass independently before merging.
- **Verified commits merge and pass handoffs forward.** Each passing step checkpoints its branch commit and writes a durable handoff summary. A dependent step starts from its dependency's verified commit (or a `git merge-tree --write-tree` merge of multiple dependencies, failing closed on conflicts) and receives the dependency handoffs via the `dependencies` Liquid template variable.
- **One review at the end.** In `auto` mode (the default), passing intermediate steps are accepted automatically and only the final sink stops in `HumanReview`. Use `symphony run --plan FILE` to split a Markdown plan deterministically on `## ` headings with no model call (`--no-split` keeps one task), or `--review` to hold created tasks as drafts until `symphony task start`.

## Features

The **Tested against** column says how each feature has been exercised. "Live" means a real provider or service completed the flow. "Fixtures" means scripted providers, local HTTP fixtures, and deterministic clocks only.

| Feature | What it does | Tested against |
| --- | --- | --- |
| Quick submission & DAG planning | `symphony run "<idea>"` queues short ideas directly, plans longer/listed ideas (up to 8 DAG steps, parallel roots, `git merge-tree` joins, `dependencies` handoffs, Auto-accept intermediate steps, one final `HumanReview`), and supports `--no-plan`, `--plan FILE` (`## ` split, `--no-split`), `--review` drafts, `--id` replay/conflict detection, and `task edit`. | Live for multi-step Codex (`gpt-6-luna`) DAG run end-to-end. Keyed option-conflict checks, `--plan FILE` splitting, `--review` drafts, and `task edit` against fixtures. |
| Local task tracker | SQLite task queue with priorities 1 to 4, labels, dependencies, and idempotent `--id` keys. | Live |
| Codex | Codex App Server over stdio (`codex app-server`). | Live |
| Claude Code | `claude` with stream-json and native permission modes. | Live |
| Antigravity | `agy acp` over the Agent Client Protocol (ACP). | Live |
| OpenCode | `opencode acp` with an isolated HOME and free-tier models. | Live |
| Provider routing | Per-task `--provider`, per-category route, or a default provider. | Live |
| Ordered fallback | Switch to the next authorized provider on configured failure classes. Shared `quota_group` cooldowns. | Live for an `unsupported` failure. `rate_limited` trigger against fixtures only. |
| Per-task worktrees | Each task runs in its own Git worktree on branch `symphony/<task-id>`, pinned to a base commit. | Live |
| Verification and review | Configured verification commands run after the agent finishes. Passing work enters `HumanReview` with durable evidence. | Live |
| Evidence reuse | `task verify` and no-change retries reuse a passing evidence record of the same task when both the worktree content digest and verification-command digest match. | Fixtures |
| Usage accounting | Replay-safe token totals per task, provider, quota group, and stage (`initial`, `retry`, `rework`, `fallback`). `task show` totals a whole plan chain. Unknown counts stay `unknown`, never `0`. | Live. Codex and Claude Code report tokens. Antigravity and OpenCode report `unknown`. |
| Advisory rate-limit windows | Provider-reported limit windows in `status`. | Live for Claude Code and Antigravity. Codex rate-limit reads untested live. |
| Execution modes | `auto`, `supervised`, `collaborate`, and `learn` on the same scheduler. | `auto` live. The other three against fixtures. |
| Workspace hooks | `after_create`, `before_run`, `after_run`, and `before_remove` shell hooks with a timeout. | Fixtures |
| Workflow reload | `WORKFLOW.md` changes apply to later dispatches. Changes that widen permissions wait for re-authorization. | Fixtures |
| Worktree cleanup | Removes only reviewed `Done` worktrees (once any owning plan finishes or cancels) whose contents match the verified revision. | Fixtures |
| Jira Cloud tracker | Read-only task source (`tracker.kind: jira`). Symphony never writes to Jira. | Fixtures. Not yet tested against a live Jira site. |
| Terminal monitor | `symphony tui` shows tasks, details, plan steps, and scheduler counts, and supports task creation/editing. | Fixtures |

## Setup and configuration

### Supported providers

| Provider ID | Executable | Account class |
| --- | --- | --- |
| `claude` | `claude` (Claude Code) | `subscription` |
| `codex` | `codex` (Codex CLI) | `chatgpt` |
| `antigravity-acp` | `agy` (Google Antigravity CLI) | `oauth` |
| `opencode` | `opencode` | `free` |

[docs/COMPATIBILITY.md](docs/COMPATIBILITY.md) lists tested provider versions and capability notes.

### What `symphony init` writes

`symphony init [PATH] [--provider ID]` initializes a Git repository if needed and writes `WORKFLOW.md` at its root, keeping existing files and creating an initial commit only when the repository has none:

- **Provider:** `--provider <claude|codex|antigravity-acp|opencode>` selects the provider explicitly; otherwise `init` picks the first executable found on `PATH` in `claude`, `codex`, `agy`, `opencode` order, sets `authorized: true`, and sets `routing.default_provider`. Run `symphony preflight` to validate configuration; live login is checked when tasks start. If no provider executable is on `PATH`, `init` writes an unauthorized `claude` template.
- **Verification:** Detects the first match at repo root (`Cargo.toml` -> `cargo test`, `package.json` with `scripts.test` -> `npm test`, `go.mod` -> `go test ./...`, `pyproject.toml`/`pytest.ini` -> `pytest`, `Makefile` `test:` -> `make test`), or writes a failing placeholder command so an unconfigured project cannot pass by accident.
- **Worktrees:** Omits `workspace.root` so worktrees default to `<state-dir>/worktrees` and `WORKFLOW.md` remains portable across machines. Sets `workspace.base_ref` to the current branch or commit.

### Codex login

Codex runs in a private Codex home with no inherited login. Symphony copies `${CODEX_HOME:-~/.codex}/auth.json` into that private home when present (`SYMPHONY_CODEX_AUTH_FILE` takes precedence). The auth file must be a regular, non-symlink file with `0600` permissions; otherwise the Codex route is suspended with `no authenticated account`.

### Background service, autostart, and offline mode

Commands that hand work to the scheduler (`run`, `task add`, `task start`, `task retry`, `task verify`, `task approve`, `task reject`, `task respond`, `task decompose`) automatically start `symphony start` in the background for `local` workflows if no service is running, logging to `<state-dir>/logs/service.log`. Read-only commands (`status`, `task list`, `task show`, `logs`, `tui`) never autostart. Jira workflows must be started explicitly with `symphony start`.

Set `SYMPHONY_NO_AUTOSTART=1` to keep commands offline. When stopped, `run`, `task add`, `task edit`, `task start`, `task priority`, `task done`, and `mode set` run offline under the project lock; `status`, `task list`, `task show`, and `logs` read the last committed snapshot; live controls (`task cancel`, `task retry`, `task verify`) require a running service.

State defaults to `$XDG_STATE_HOME/symphony/<project-id>/` (or `~/.local/state/symphony/<project-id>/`), overridable via `--state-dir DIR` or `SYMPHONY_STATE_DIR`. Note: because the control socket lives at `<state-dir>/ctl.sock`, `--state-dir` must keep the socket path within the OS Unix domain socket limit (103 bytes on macOS, 107 bytes on other Unix targets).

### Configuring `WORKFLOW.md`

`WORKFLOW.md` combines YAML front matter and a strictly validated Liquid prompt template. Unknown keys, unknown template variables, and empty verification commands are rejected at load/reload time.

| Key | Purpose |
| --- | --- |
| `tracker.kind` | `local` (default queue) or `jira`. |
| `tracker.required_labels` | Labels a task must carry to be dispatched. |
| `workspace.root` | Optional absolute directory for task worktrees (`<state-dir>/worktrees` when omitted or null). |
| `workspace.base_ref` | Ref that new task branches start from, for example `refs/heads/main`. |
| `polling.interval_seconds` | Tracker poll interval (default `30`). |
| `agent.*` | Concurrency (`max_concurrent_agents`, omitted = `1..=2` based on CPUs/4), turn limits (`max_turns: 100`, `max_task_turns: 100`), retries (`3`), backoff (`10s`–`300s`), inactivity timeout (`900s`), task timeout (`14400s`), `advisory_token_budget`. |
| `codex` | Legacy single-provider block for Codex (`command`, `account_class`, `model`, `effort`, `profile`). |
| `providers.<id>` | Explicit provider entries. Each requires `authorized: true` to dispatch. |
| `routing` | Default provider, category routes, and fallback policy. |
| `verification.commands` | List of argv arrays run in the worktree. All must pass. |
| `verification.timeout_seconds` | Timeout per verification run (default `300`). |
| `hooks` | Optional `after_create`, `before_run`, `after_run`, `before_remove` scripts and `timeout_ms`. |
| `interaction.mode` | Optional project default mode (`auto`, `supervised`, `collaborate`, `learn`). |

The prompt template receives `issue` (`id`, `identifier`, `title`, `description`, `state`, `priority`, `labels`, `blockers`, `created_at`, `updated_at`), `attempt` (`null` on first attempt, retry count on retries), and `dependencies` (each completed direct dependency with `id`, `identifier`, `title`, and `handoff`).

Example multi-provider configuration with category routing and fallback:

```yaml
agent:
  advisory_token_budget: 25000
providers:
  codex:
    command: [codex, app-server]
    account_class: chatgpt
    model: gpt-6.2-sol
    profile: symphony-worktree
    authorized: true
    quota_group: openai-pool
  claude:
    command: [claude]
    account_class: subscription
    model: sonnet
    authorized: true
  opencode:
    command: [opencode, acp]
    account_class: free
    model: opencode/deepseek-v4.1-flash-free
    profile: symphony-p1
    authorized: true
routing:
  default_provider: codex
  categories:
    docs: claude
  fallback:
    alternatives: [opencode]
    on_failures: [rate_limited, transient]
```

Routing checks `--provider`, then the task's `--category` route, then `routing.default_provider`. Providers sharing a subscription can share a `quota_group` so one rate limit cools down all siblings.

### Using Jira Cloud as a read-only task source

```yaml
tracker:
  kind: jira
  required_labels: [symphony]
  base_url: https://your-site.atlassian.net
  project: ENG
  # jql: "project = ENG AND issuetype = Task"
  email_env: SYMPHONY_JIRA_EMAIL
  api_token_env: SYMPHONY_JIRA_API_TOKEN
  canceled_statuses: [Canceled, "Won't Do"]
```

```bash
export SYMPHONY_JIRA_EMAIL=you@example.com
export SYMPHONY_JIRA_API_TOKEN=...
symphony start
```

`base_url` requires `https://` (including Atlassian gateway URLs). Missing credential env vars fail startup naming only the variable. Under `kind: jira`, task-mutating CLI commands (`run`, `task add`, `task edit`, `task start`, `task priority`, `task done`, `task decompose`) refuse while read commands work normally.

## How it works

### Task lifecycle

```text
            symphony run / task add
                      |
                      v
   +-------------- Queued (Open) <------------------------+
   |                  | claim (scheduler, one transaction) |
   |                  v                                    |
   |              Preparing   create worktree on           |
   |                  |       symphony/<task-id>           |
   |                  v                                    |
   |               Running    agent session, one or more   |
   |                  |       turns on the same thread     |
   |                  | ready_for_review                   |
   |                  v                                    |
   |              Verifying   your verification commands   |
   |             pass |   | fail                           |
   |                  |   +--> RetryWait (backoff) --------+
   |                  v
   |             HumanReview  you inspect the worktree
   |                  | symphony task done
   |                  v
   |                 Done
   |
   +--> Canceling --> Canceled          (symphony task cancel)
        Blocked, BudgetExhausted, AwaitingHuman   (wait for you)
```

One scheduler actor in `symphony-core` owns all lifecycle transitions and claims. Workers execute I/O, provider sessions, and verification outside scheduler transactions and report generation-scoped events back. On startup, Symphony reconciles the SQLite journal against teardown receipts and worktrees: in-flight attempts with a confirmed teardown receipt retry or finalize, while unconfirmed attempts fence as `Blocked` with the worktree preserved.

### State directory layout

| Path | Contents |
| --- | --- |
| `symphony.db` | Journal and local tracker tables. |
| `ctl.sock` | Private `0600` control socket for the running service. |
| `project.lock` | Exclusive project lock. |
| `receipts/` | Teardown receipts from worker supervisors. |
| `evidence/` | Verification and review records. |
| `logs/` | Structured, redacted, rotated logs, plus `service.log` for background services. |

## Architecture

Symphony is one Cargo workspace with four crates; every crate sets `#![forbid(unsafe_code)]`.

```text
                 symphony-cli  (binary: symphony)
                /       |       \
               v        |        v
  symphony-agents       |        symphony-trackers
               \        |        /
                v       v       v
                  symphony-core
```

| Crate | Owns |
| --- | --- |
| `symphony-core` | Domain contracts (`Tracker`, `AgentFactory`, `Agent`, `Session`), deterministic scheduler, SQLite `Journal`, workflow/Liquid validation, routing/fallback policy, Git worktree ownership and `merge_commits`, process supervisor, and verification policy. |
| `symphony-agents` | Provider adapters: `codex` (App Server JSON-RPC), `claude` (stream-json), `acp` (shared ACP transport + Antigravity), and `opencode`. |
| `symphony-trackers` | Local SQLite tracker and read-only Jira Cloud adapter. |
| `symphony-cli` | Clap CLI, project paths, planner, service/IPC, structured logging, evidence files, and TUI. `production_registry` in [adapters.rs](crates/symphony-cli/src/adapters.rs) registers all adapters. |

See [docs/SPEC.md](docs/SPEC.md) for full invariants and design details.

## Security model

Symphony configures each provider's native sandbox and permission rules and adds no OS sandbox of its own around the agent:

- Never merges, pushes, or opens pull requests. Successful runs stop in `HumanReview`.
- Validates worktree path ownership, `.git` pointer integrity, and base commits before use and before cleanup.
- Strips ambient API-key overrides from provider launchers; workflow files name credential env vars only for Jira, never raw secrets.
- Redacts credentials from logs, errors, and handoffs; excludes full prompts and raw frames from routine logs.
- Verification commands and hooks run unsandboxed as trusted workflow config under `clear_env: true`. Verification resolves executables on `PATH` by canonicalizing only the parent directory (preserving multicall symlink `argv[0]` such as `cargo -> rustup`) and passes `trusted_minimal_env(HOME, None)` plus `PATH` and a strict non-secret toolchain allowlist (`TMPDIR`, `TEMP`, `TMP`, `USER`, `LOGNAME`, `RUSTUP_HOME`, `CARGO_HOME`, `RUSTUP_TOOLCHAIN`, `GOPATH`, `GOMODCACHE`, `GOCACHE`, `VIRTUAL_ENV`).

| Provider | Native configuration | Shared Git ref protection |
| --- | --- | --- |
| Codex | `workspace-write` sandbox (`excludeTmpdirEnvVar: true`, `excludeSlashTmp: true`), `on-request` approvals with prefix prompts for destructive commands, `git push`, and `gh pr merge`. For writable sessions (`!read_only`), Symphony creates an owner-only, non-symlink `.symphony-tmp` dir inside the worktree, passes it as `TMPDIR`/`TEMP`/`TMP` plus an ephemeral `core.excludesFile` via `[shell_environment_policy.set]`, and removes it on confirmed teardown. | Enforced |
| Claude Code | `acceptEdits`, host permission prompts, Bash sandbox, and deny rules for credential paths and the Git common directory. WebFetch and WebSearch bypass the Bash network sandbox. | Enforced |
| Antigravity | `agy --sandbox` in its default mode. `agy` decides which operations prompt. Symphony forwards permission requests. | Advisory |
| OpenCode | OpenCode permission rules with `ask` for destructive commands, `git push`, and `gh pr merge`. Private HOME and XDG directories. Shell tools have host filesystem access. | Advisory |

In `auto` mode, Symphony declines native approval requests at the provider (`decline`/empty grant in Codex, `deny` in Claude Code, `reject_once` in ACP) and continues inside the provider sandbox. Requests without a native decline pause in `AwaitingHuman`. Controller limits (`max_concurrent_agents`, `max_task_turns`, `task_timeout_seconds`) are enforced independently of providers; `advisory_token_budget` is advisory. See [Provider trust posture](docs/SPEC.md#provider-trust-posture).

## CLI reference

Global option: `--state-dir DIR` (or `SYMPHONY_STATE_DIR`). `ID` accepts a task ID, an identifier (`SYM-1`), or an `--id` key. Most commands accept `--json`. `tasks` aliases `task`.

### Service

| Command | Purpose |
| --- | --- |
| `symphony init [PATH] [--provider ID]` | Initialize Git if needed and generate `WORKFLOW.md`. |
| `symphony preflight [--workflow FILE] [--json]` | Validate workflow, show provider controls, and render prompts without launching a provider. |
| `symphony start [--workflow FILE]` | Run the scheduler in the foreground and reload `WORKFLOW.md` on change. |
| `symphony stop [--reason TEXT] [--json]` | Stop the service gracefully and report teardown status. |
| `symphony status [--json]` | Live status or offline snapshot (routing, fallback, cooldowns, usage, limits, reload state, cleanup). |
| `symphony logs ID [--limit N] [--json]` | Structured, redacted task events. |
| `symphony tui` | Interactive terminal task monitor. |

### Creating, editing, and controlling tasks

| Command | Purpose |
| --- | --- |
| `symphony run "TEXT" \| --plan FILE [--id KEY] [--priority 1..4] [--mode MODE] [--provider ID] [--category NAME] [--label L]... [--dep REF]... [--review] [--no-split] [--no-plan] [--json]` | Queue a task or auto-plan longer/listed ideas into a parallel step DAG (`--no-plan` skips planning; `--split` is a deprecated alias forcing planning). `--plan FILE` deterministically splits `## ` headings (`--no-split` keeps one task). `--review` creates drafts. |
| `symphony task add --title T [--id KEY] [--description D] [--priority 1..4] [--label L]... [--depends-on REF]... [--provider ID] [--category NAME] [--mode MODE] [--owner agent\|human] [--parent ID] [--workspace-key KEY] [--json]` | Create a task with full options. |
| `symphony task start ID [--expected-revision N] [--json]` | Release a draft task for dispatch. |
| `symphony task edit ID [--title T] [--description D \| --description-file FILE] [--priority 1..4] [--label L]... [--provider ID] [--category NAME] [--expected-revision N] [--json]` | Edit an unclaimed `Open` task not running or in review. |
| `symphony task priority ID 1..4 [--expected-revision N]` | Reprioritize an `Open` task. |
| `symphony task list [--state Open\|Done\|Canceled]` | List tasks with eligibility and journal state. |
| `symphony task show ID` | Show task details, plan steps, handoff, usage by stage/provider, chain totals, and change inventory. |
| `symphony task cancel ID [--reason TEXT]` | Cancel a task safely (needs live service). |
| `symphony task retry ID [--changes TEXT] [--add-turns N] [--add-seconds N] [--add-tokens N] [--expected-revision N]` | Retry a `Blocked`, `BudgetExhausted`, or `HumanReview` task (`task resume` aliases `task retry`). Needs live service. |
| `symphony task verify ID` | Re-run verification on a `HumanReview` task without starting an agent. Needs live service. |
| `symphony task done ID [--expected-revision N]` | Accept a verified `HumanReview` task (works offline). |

### Modes and human interaction

| Command | Purpose |
| --- | --- |
| `symphony mode show` | Show global, project, and effective mode. |
| `symphony mode set auto\|supervised\|collaborate\|learn [--global\|--project]` | Persist a global or project default mode. |
| `symphony task mode ID MODE` | Change a task's mode (immediate when queued, next safe checkpoint when live). |
| `symphony task owner ID agent\|human` | Transfer edit ownership. |
| `symphony task approve ID --request-id R --revision N [--note TEXT]` | Approve a pending Supervised request. |
| `symphony task reject ID --request-id R --revision N [--reason TEXT]` | Reject a pending request (`Blocked`). |
| `symphony task respond ID --request-id R --revision N --answer TEXT` | Answer an input request. |
| `symphony task decompose ID --subtask "TITLE[:agent\|human[:KEY]]"...` | Split a Collaborate task into linked subtasks with independent worktrees. |
| `symphony task message ID --text TEXT` | Send a live message when supported by the adapter (Codex does not). |
| `symphony task learn hint ID` | Reveal the next hint in `learn` mode. |
| `symphony task learn submit ID [--notes TEXT]` | Submit your human attempt for review and verification. |

### TUI keys

| Key | Action |
| --- | --- |
| Up, Down | Select a task. |
| Page Up, Page Down | Scroll the detail pane. |
| `a` | Add a task (`Tab` switches fields, `F2` saves, `Esc` closes). |
| `e` | Edit the selected task's title, priority, and description (`Tab` switches fields, `F2` saves, `Esc` closes). |
| `1` to `4` | Set priority. |
| `s` | Start the selected draft. |
| `c` | Cancel the selected task (confirm with `y`). |
| `r` | Retry the selected task. |
| `q`, Ctrl-C | Quit (the scheduler keeps running). |

## Testing and verification

```bash
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
```

The workspace test suite uses scripted provider executables, local HTTP fixtures, real disposable Git repositories, and deterministic clocks; it starts no live provider and contacts no Jira site.

[fixtures/verify_cli_recipe.sh](fixtures/verify_cli_recipe.sh) exercises the compiled binary end to end with a scripted Codex server and checks for leaked processes:

```bash
cargo build --workspace && fixtures/verify_cli_recipe.sh   # prints RECIPE OK
```

[fixtures/bench/](fixtures/bench/README.md) compares tokens per successful task against a single `codex exec` session (`BENCH_DRY_RUN=1` spends no quota).

## License and attribution

Symphony implements the behavior described by [openai/symphony](https://github.com/openai/symphony) at revision `be10a1b79df723d6d7612b5651c8522704dafb2e`, licensed under the Apache License 2.0.

- Upstream specification: [SPEC.md](SPEC.md), archived as [docs/UPSTREAM-SPEC.md](docs/UPSTREAM-SPEC.md).
- Upstream Elixir README: [docs/upstream/README-ELIXIR.md](docs/upstream/README-ELIXIR.md).
- Rust design and deviations from upstream: [docs/SPEC.md](docs/SPEC.md).
- License: [docs/upstream/LICENSE](docs/upstream/LICENSE). Notice: [docs/upstream/NOTICE](docs/upstream/NOTICE).
