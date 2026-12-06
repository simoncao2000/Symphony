# Symphony

Symphony is a local Rust CLI that runs coding agents on your tasks and stops each one at a verified Git worktree for you to review. You queue a task. Symphony gives it its own branch and worktree, starts a coding agent (Codex, Claude Code, Antigravity, or OpenCode) with that provider's native sandbox, runs your verification commands, and parks the result in `HumanReview`. It never merges or pushes. One foreground service per repository owns all scheduling, and a SQLite journal lets it recover cleanly after a crash or restart.

Symphony is a Rust implementation of [openai/symphony](https://github.com/openai/symphony). See [License and attribution](#license-and-attribution).

## Features

The **Tested against** column says how each feature has been exercised. "Live" means a real provider or service completed the flow. "Fixtures" means scripted providers, local HTTP fixtures, and deterministic clocks only.

| Feature | What it does | Tested against |
| --- | --- | --- |
| Local task tracker | SQLite task queue with priorities 1 to 4, labels, dependencies, and idempotent `--id` keys. | Live |
| Quick submission | `symphony run "<idea>"` queues one task without a model call when the idea is short (under 30 words, no list lines). A longer or listed idea gets one read-only planning call that splits it into up to 8 steps; independent steps run in parallel (up to 2 by default), and each dependent step starts from its dependencies' verified commits with their handoff summaries. An invalid plan or failed call falls back to one task. `--no-plan` forces one task; `--split` is a deprecated alias that forces planning. `symphony run --plan FILE` makes no model call for a Markdown plan; a plan with two or more `## ` sections becomes an ordered chain of subtasks, each building on the previous verified commit (`--no-split` keeps one task). Auto mode accepts passing intermediate steps and leaves the final worktree for human review. `--review` holds tasks as drafts until `symphony task start`. `symphony task edit` changes an unclaimed `Open` task. | Fixtures |
| Codex | Codex App Server over stdio (`codex app-server`). | Live |
| Claude Code | `claude` with stream-json and native permission modes. | Live |
| Antigravity | `agy acp` over the Agent Client Protocol (ACP). | Live |
| OpenCode | `opencode acp` with an isolated HOME and free-tier models. | Live |
| Provider routing | Per task `--provider`, per category route, or a default provider. | Live |
| Ordered fallback | Switch to the next authorized provider on configured failure classes. Shared `quota_group` cooldowns. | Live for an `unsupported` failure. The `rate_limited` trigger is tested against fixtures only. |
| Per-task worktrees | Each task runs in its own Git worktree on branch `symphony/<task-id>`, pinned to a base commit. | Live |
| Verification and review | Your verification commands run after the agent finishes. Passing work enters `HumanReview` with an evidence record. | Live |
| Evidence reuse | `task verify` and no-change retries reuse a passing evidence record of the same task when the worktree content digest and the verification-command digest both match. The record shows `reused_evidence`, and the log shows `verification_reused`. | Fixtures |
| Usage accounting | Replay-safe token totals per task, provider, quota group, and stage (`initial`, `retry`, `rework`, `fallback`). `task show` also totals a whole `run --plan` chain. Providers that report no token counts show `unknown`, never `0`. | Live. Codex and Claude Code report tokens. Antigravity and OpenCode report `unknown`. |
| Advisory rate-limit windows | Provider-reported limit windows in `status`. | Live for Claude Code and Antigravity. Codex rate-limit reads are untested live. |
| Execution modes | `auto`, `supervised`, `collaborate`, and `learn` on the same scheduler. | `auto` live. The other three against fixtures. |
| Workspace hooks | `after_create`, `before_run`, `after_run`, and `before_remove` shell hooks with a timeout. | Fixtures |
| Workflow reload | `WORKFLOW.md` changes apply to later dispatches. Changes that widen permissions wait for re-authorization. | Fixtures |
| Worktree cleanup | Removes only reviewed `Done` worktrees whose contents still match the verified revision. | Fixtures |
| Jira Cloud tracker | Read-only task source (`tracker.kind: jira`). Symphony never writes to Jira. | Fixtures. Not yet tested against a live Jira site. |
| Terminal monitor | `symphony tui` shows tasks, details, and scheduler counts. | Fixtures |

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

1. The scheduler polls the tracker on an interval (30 seconds by default). It ranks eligible tasks by priority, then by age.
2. It commits a claim and an attempt generation to the journal before it touches the filesystem.
3. It creates a Git worktree under `workspace.root` on branch `symphony/<task-id>`, pinned to the base commit from `workspace.base_ref`.
4. It resolves the provider route and pins the provider, model, account class, effort, and profile for the task. Retries and restarts reuse that pin.
5. A worker supervisor process starts the agent in its own process group. The agent runs turns until it reports `ready_for_review`, `blocked`, or `continue`.
6. After the agent's process group has stopped, Symphony runs `verification.commands`. All pass: the task enters `HumanReview`. One fails: the task enters `RetryWait` with exponential backoff and the redacted failure as feedback. At `agent.max_failure_retries` it enters `Blocked`.
7. You review the worktree and run `symphony task done ID`. Done tasks unblock their dependents.

Other exits:

- A provider input request moves the task to `AwaitingHuman` and frees its worker slot. So does a native approval request outside Auto mode. In Auto mode Symphony declines the request at the provider and the agent continues.
- Exhausting the task's turn or time allowance moves it to `BudgetExhausted`. Extend it with `task retry --add-turns` or `--add-seconds`.
- `symphony task cancel` records the intent, tears down the worker, and then marks the task `Canceled`.

### The scheduler owns every transition

One scheduler actor makes all lifecycle changes. CLI commands submit requests to it, and workers send typed events back. Events carry the attempt generation, so a late completion or a stale timer cannot reopen a stopped run. Disk I/O, provider waits, and verification run outside the scheduler's decision loop.

### Journal and restart recovery

The journal is a SQLite database in the per-user state directory. It stores claims, generations, retry deadlines, route pins, usage high-water marks, and block reasons. Each worker supervisor writes a teardown receipt after it confirms its process group is gone.

On startup, Symphony reconciles the journal with the tracker and the worktrees. An in-flight attempt with a current teardown receipt is retried or finalized. An attempt without that proof is fenced as `Blocked`, and its worktree is kept for you to inspect.

### Service, socket, and offline mode

`symphony start` runs the service in the foreground and holds an exclusive project lock. Commands that hand work to the scheduler start it in the background when it is not running (see [Running the service yourself](#running-the-service-yourself)). The project identity comes from the Git common directory, so a second `start` from another worktree of the same repository fails. While the service runs, CLI commands talk to it over a private Unix socket (`ctl.sock`).

When the service is stopped and autostart is off (`SYMPHONY_NO_AUTOSTART=1`) or fails, some commands still work. They take the same project lock and use the same SQLite transactions. `run`, `task add`, `task edit`, `task start`, `task priority`, `task done`, and `mode set` work offline. `status`, `task list`, `task show`, and `logs` read the last committed snapshot and label it offline. Commands that control a running agent, such as `task cancel`, `task retry`, and `task verify`, need the live service.

State lives in `$XDG_STATE_HOME/symphony/<project-id>/` (default `~/.local/state/symphony/<project-id>/`). Override it with `--state-dir DIR` or `SYMPHONY_STATE_DIR`.

| Path | Contents |
| --- | --- |
| `symphony.db` | Journal and local tracker tables. |
| `ctl.sock` | Control socket for the running service. |
| `project.lock` | Exclusive service lock. |
| `receipts/` | Teardown receipts from worker supervisors. |
| `evidence/` | Verification and review records. |
| `logs/` | Structured, redacted, rotated logs, plus `service.log` with the output of a background service. |

## Architecture

Symphony is one Cargo workspace with four crates. Every crate sets `#![forbid(unsafe_code)]`.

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
| `symphony-core` | Domain types, the `Tracker`, `AgentFactory`, `Agent`, and `Session` traits, the scheduler, the SQLite `Journal`, workflow parsing, routing and fallback, worktree ownership, the process supervisor, and verification policy. It depends on no concrete provider or tracker. |
| `symphony-agents` | Provider adapters: `codex` (App Server JSON-RPC), `claude` (stream-json), `acp` (shared ACP transport, plus the Antigravity adapter), and `opencode`. |
| `symphony-trackers` | The local SQLite tracker and the read-only Jira Cloud adapter. |
| `symphony-cli` | Clap commands, project paths, service composition, the IPC socket, structured logging, evidence files, and the TUI. `production_registry` in [adapters.rs](crates/symphony-cli/src/adapters.rs) registers the four agent factories. |

Key contracts in `symphony-core`:

| Contract | Role |
| --- | --- |
| `Tracker` (`tracker.rs`) | `by_states` discovers candidates and returns complete results. `by_ids` refreshes known tasks. An ID missing from a successful refresh means the task is gone. An error says nothing about membership. |
| `AgentFactory`, `Agent`, `Session` (`agent.rs`) | The factory validates configuration and declares native security controls. `Agent::discover` reports account, models, efforts, and capabilities as `Supported`, `Unsupported`, or `Unknown`. `Agent::open` binds one session to one worktree and attempt. A session runs one turn at a time and emits typed events. |
| `Journal` (`journal.rs`) | Durable scheduler state in SQLite. Uniqueness constraints prevent duplicate claims. |
| `Scheduler` (`scheduler.rs`) | Owns claims, transitions, retries, and deadlines. |

Provider wire types stay inside their adapters. JSON-RPC IDs, child handles, Jira HTTP payloads, and provider error objects never cross into `symphony-core`. Core sees normalized `Task` values and typed agent events and errors.

The full design is in [docs/SPEC.md](docs/SPEC.md).

## Security model

Symphony targets a trusted local developer machine. It configures each provider's native sandbox and permission settings, and adds no sandbox of its own around the agent.

- Symphony never merges, pushes, or opens pull requests. Every successful task stops at `HumanReview`. You decide what happens to the branch.
- Each task runs in its own registered worktree on `symphony/<task-id>`. Symphony validates the path and ownership before use and before cleanup.
- Credentials come only from environment variables. The workflow file names the variables, never the values. Provider launchers drop ambient API-key overrides and use the provider's own login.
- Logs and errors redact credentials. Routine logs exclude full prompts and raw protocol frames.
- Hooks and verification commands are trusted configuration. They run unsandboxed, with a minimal environment.

Symphony labels each control as **enforced** or **advisory**. An enforced control is applied by the provider's OS sandbox or by the Symphony controller. An advisory control depends on a provider setting or the prompt, and a program the agent runs may bypass it. Run `symphony preflight --json` or `symphony status --json` to see the controls for each provider.

| Provider | Native configuration | Shared Git ref protection |
| --- | --- | --- |
| Codex | `workspace-write` sandbox, `on-request` approvals with prompts for destructive commands, `git push`, and `gh pr merge`. Network is allowed. | Enforced |
| Claude Code | `acceptEdits`, host permission prompts, Bash sandbox, and deny rules for credential paths and the Git common directory. WebFetch and WebSearch bypass the Bash network sandbox. | Enforced |
| Antigravity | `agy --sandbox` in its default mode. agy decides which operations prompt. Symphony forwards permission requests. | Advisory |
| OpenCode | OpenCode permission rules with `ask` for destructive commands, `git push`, and `gh pr merge`. Private HOME and XDG directories. Shell tools have host filesystem access. | Advisory |

A native approval request asks to run something outside these settings. Auto mode never approves one. Symphony answers with the provider's native decline (Codex `decline`, or an empty grant for a Codex permission request; Claude Code `deny`; ACP `reject_once`), logs `approval_declined` with the redacted request, and the turn continues. The work stays inside the provider sandbox, so the sandbox boundary is enforced. Supervised, Collaborate, and Learn modes pause the task in `AwaitingHuman` and ask a human. A request the adapter cannot decline natively pauses in every mode: an ACP request that offers no `reject_once` option, and a Codex server request Symphony answers with an RPC error.

Symphony's controller enforces its own limits independently of providers: `agent.max_concurrent_agents`, `agent.max_task_turns`, and `agent.task_timeout_seconds`. Token budgets (`agent.advisory_token_budget`) are advisory, because providers report usage after the fact.

See [Provider trust posture](docs/SPEC.md#provider-trust-posture) for the full table.

## Setup

You need a Rust toolchain (1.89 or newer, edition 2024), Git, and at least one provider CLI installed and logged in with its own login:

| Provider ID | Executable | Account class |
| --- | --- | --- |
| `claude` | `claude` (Claude Code) | `subscription` |
| `codex` | `codex` (Codex CLI) | `chatgpt` |
| `antigravity-acp` | `agy` (Google Antigravity CLI) | `oauth` |
| `opencode` | `opencode` | `free` |

[docs/COMPATIBILITY.md](docs/COMPATIBILITY.md) lists the provider versions that have been tested.

### Quick start

1. Install the CLI from this repository:

   ```bash
   cargo install --path crates/symphony-cli
   ```

2. In your project, create the workflow:

   ```bash
   cd your-project
   symphony init
   ```

   Init finds a provider on your `PATH`, authorizes it, and picks a test command from your project files. It prints both choices.

3. Queue work:

   ```bash
   symphony run "Add a --verbose flag to the export command"
   ```

   If no service runs for the project, `run` starts one in the background and prints its PID and log path.

4. Watch progress with `symphony status` or `symphony tui`. When the task reaches `HumanReview`, inspect it with `symphony task show SYM-1`. Then accept it with `symphony task done SYM-1`, or send it back with `symphony task retry SYM-1 --changes "..."`. Merge or push the `symphony/<task-id>` branch yourself.
5. Stop the background service with `symphony stop`.

`task done` refuses if the worktree changed after verification. Run `symphony task verify ID` to re-verify first.

### Advanced setup

#### What `symphony init` writes

`symphony init [PATH]` creates a Git repository if needed and writes `WORKFLOW.md` at its root. It keeps existing files, and it makes an initial commit only when the repository has no commits.

- **Provider.** `--provider <claude|codex|antigravity-acp|opencode>` picks the provider. Without the flag, init looks for `claude`, `codex`, `agy`, and `opencode` on `PATH`, in that order of preference, and uses the first one it finds. It writes that provider with `authorized: true` and sets `routing.default_provider`. Detection checks only that the executable exists, not that you are logged in; `--provider` skips even that check. Run `symphony preflight` to check the workflow; the provider's login is checked when a task starts. If no provider is found, init writes an unauthorized `claude` entry for you to edit.
- **Verification.** Init checks the repository root and uses the first match: `Cargo.toml` gives `cargo test`; `package.json` with a `scripts.test` entry gives `npm test`; `go.mod` gives `go test ./...`; `pyproject.toml` or `pytest.ini` gives `pytest`; a `Makefile` with a `test:` target gives `make test`. With no match, it writes a placeholder command that always fails, so an unedited project cannot pass verification by accident.
- **Worktrees.** Init leaves out `workspace.root`. Task worktrees then go to `<state-dir>/worktrees`, so `WORKFLOW.md` holds no machine-specific path and can be committed. `workspace.base_ref` is set to the current branch, or to the current commit if `HEAD` is detached.

#### Codex login

Codex runs in a private Codex home with no login of its own. Symphony copies `${CODEX_HOME:-~/.codex}/auth.json` into that home when the file exists. To use another login file, set `SYMPHONY_CODEX_AUTH_FILE`; it takes precedence. The login file must be a regular file, not a symlink, readable only by you (for example `chmod 600`); Symphony refuses any other file. Without a login file, the Codex route is suspended with `no authenticated account`.

#### Running the service yourself

Commands that hand work to the scheduler (`run`, `task add`, `task start`, `task retry`, `task verify`, `task approve`, `task reject`, `task respond`, `task decompose`) start the service when none is running. The service runs detached, in its own process group, and logs to `<state-dir>/logs/service.log`. It keeps running after the command exits, until `symphony stop`. Autostart applies to the local tracker only; start a Jira service with `symphony start`. Read-only commands (`status`, `task list`, `task show`, `logs`, `tui`) never start the service.

To keep commands offline, set `SYMPHONY_NO_AUTOSTART=1`. To run the service in the foreground, use `symphony start` in its own terminal. If the background service fails to start, for example because `WORKFLOW.md` is invalid, the command prints a warning and runs as it does with the service stopped.

To build without installing:

```bash
cargo build --release -p symphony-cli
target/release/symphony --help
```

#### Configure `WORKFLOW.md`

The file has YAML front matter and a Liquid prompt body. Symphony rejects unknown keys, unknown template variables, and empty verification commands, and names the offending field.

| Key | Purpose |
| --- | --- |
| `tracker.kind` | `local` (default queue) or `jira`. |
| `tracker.required_labels` | Labels a task must carry to be dispatched. |
| `workspace.root` | Optional absolute directory for task worktrees. Defaults to `<state-dir>/worktrees` when omitted or null (`root:` with no value). An empty string is rejected. |
| `workspace.base_ref` | Ref that new task branches start from, for example `refs/heads/main`. |
| `polling.interval_seconds` | Tracker poll interval. |
| `agent.*` | Concurrency, turn limits, retries, backoff, inactivity timeout, and task timeout. |
| `codex` | Legacy single-provider block for Codex: `command` argv, `account_class`, `model`, `effort`, `profile`. |
| `providers.<id>` | Explicit provider entries. Each needs `authorized: true` to dispatch. |
| `routing` | Default provider, category routes, and fallback policy. |
| `verification.commands` | List of argv arrays run in the worktree. All must pass. |
| `verification.timeout_seconds` | Timeout per verification run. |
| `hooks` | Optional shell hooks and `timeout_ms`. |
| `interaction.mode` | Optional project default mode. |

The prompt body receives `issue` (identifier, title, description, state, priority, labels, blockers) and `attempt` (null on the first attempt).

To use several providers, add `providers` and `routing`:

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

Routing checks `--provider`, then the task's `--category` route, then `routing.default_provider`. A top-level `codex` block acts as the default when `routing.default_provider` is unset. Fallback is off unless `routing.fallback` is set. Available failure classes are `transient`, `rate_limited`, `authentication`, `unsupported`, and `permanent`. `routing.category_fallbacks.<category>` overrides the policy for one category. Providers that share a subscription should share a `quota_group`, so one rate limit cools down all of them.

### Use Jira Cloud as the task source

Symphony reads Jira issues and never writes to Jira. Put credentials in environment variables, and reference only the variable names in the workflow:

```yaml
tracker:
  kind: jira
  required_labels: [symphony]
  base_url: https://your-site.atlassian.net
  project: ENG
  # jql: "project = ENG AND issuetype = Task"   # project, jql, or both
  email_env: SYMPHONY_JIRA_EMAIL
  api_token_env: SYMPHONY_JIRA_API_TOKEN
  canceled_statuses: [Canceled, "Won't Do"]
```

```bash
export SYMPHONY_JIRA_EMAIL=you@example.com
export SYMPHONY_JIRA_API_TOKEN=...   # an Atlassian API token
symphony start
```

- `base_url` must use `https://`. An Atlassian gateway URL such as `https://api.atlassian.com/ex/jira/<cloudId>` also works.
- Symphony reads the credentials once, when the service starts. To switch to another Jira account, change the environment values and restart the service. To use different variable names, edit `email_env` and `api_token_env`.
- A missing variable fails startup and names the variable, not its value.
- Jira status category `done` maps to `Done`, or to `Canceled` when the status name is in `canceled_statuses`. Inward "Blocks" links become dependencies. Jira priorities map to 1 to 4.
- Under `kind: jira`, commands that change tasks (`run`, `task add`, `task edit`, `task start`, `task priority`, `task done`, `task decompose`) refuse. Read commands keep working.

Normalization and reconciliation details are in [docs/SPEC.md](docs/SPEC.md).

## CLI reference

Global option: `--state-dir DIR` (or `SYMPHONY_STATE_DIR`). Run commands from inside the project repository. `ID` accepts a task ID, an identifier such as `SYM-1`, or an `--id` key. Most commands accept `--json`. `tasks` is an alias for `task`.

### Service

| Command | Purpose |
| --- | --- |
| `symphony preflight [--workflow FILE] [--json]` | Validate the workflow, show provider controls, and render example prompts. Launches no provider. |
| `symphony start [--workflow FILE]` | Run the scheduler in the foreground. Reloads the workflow on change. |
| `symphony stop [--reason TEXT] [--json]` | Stop the service and report teardown status. |
| `symphony status [--json]` | Live status, or the last committed snapshot when offline. Includes routing decisions, fallback, cooldowns, usage, limits, reload errors, and cleanup. |
| `symphony logs ID [--limit N] [--json]` | Structured, redacted task events. |
| `symphony tui` | Terminal task monitor. |

### Creating and editing tasks

| Command | Purpose |
| --- | --- |
| `symphony run "TEXT" \| --plan FILE [--id KEY] [--priority 1..4] [--mode MODE] [--provider ID] [--category NAME] [--label L]... [--dep REF]... [--review] [--no-split] [--no-plan] [--json]` | Queue a task from text or a Markdown file. Text of 30 or more words, or with list lines, is planned automatically into up to 8 dependent steps with one final review; `--no-plan` keeps one task. The title is the first line or first `# ` heading. A plan with two or more `## ` sections (outside code fences and HTML comments) becomes one subtask per section, in order, each depending on the previous; each gets the plan's preamble plus its section. With `--id KEY`, subtasks get `KEY-1`, `KEY-2`, ..., and replaying the same plan creates nothing new; replaying an edited plan is refused. `--no-split` forces one task. `--review` creates drafts. |
| `symphony task add --title T [--id KEY] [--description D] [--priority 1..4] [--label L]... [--depends-on REF]... [--provider ID] [--category NAME] [--mode MODE] [--owner agent\|human] [--parent ID] [--workspace-key KEY] [--json]` | Create a task with full options. |
| `symphony task start ID [--expected-revision N] [--json]` | Release a draft for dispatch. |
| `symphony task edit ID [--title T] [--description D \| --description-file FILE] [--priority 1..4] [--label L]... [--provider ID] [--category NAME] [--expected-revision N] [--json]` | Edit an `Open` task that is not claimed, running, or in review. |
| `symphony task priority ID 1..4 [--expected-revision N]` | Reprioritize an `Open` task. |
| `symphony task list [--state Open\|Done\|Canceled]` | List tasks with eligibility and journal state. |
| `symphony task show ID` | Show one task, including route, usage by stage and provider, chain totals for plan subtasks, pending requests, and change inventory. |

For a split plan in Auto mode, each passing step leaves a local commit on `symphony/<task-id>`. The next step starts from that commit. Review the final task branch against the plan’s starting commit to see all changes, then use `task done`. Interactive modes keep their human gates. Verification failures pause dependent steps. After fixing an exhausted step, use `task retry ID`. Symphony never merges or pushes.

### Controlling tasks

| Command | Purpose |
| --- | --- |
| `symphony task cancel ID [--reason TEXT]` | Cancel safely. Needs the live service. |
| `symphony task retry ID [--changes TEXT] [--add-turns N] [--add-seconds N] [--add-tokens N] [--expected-revision N]` | Retry a `Blocked`, `BudgetExhausted`, or `HumanReview` task, or clear a waiting task's route pin. `task resume` is an alias. Needs the live service. |
| `symphony task verify ID` | Re-run verification on a `HumanReview` task without starting an agent. Needs the live service. |
| `symphony task done ID [--expected-revision N]` | Accept a verified `HumanReview` task. Works offline. |

### Modes and human interaction

| Command | Purpose |
| --- | --- |
| `symphony mode show` | Show the global, project, and effective mode. |
| `symphony mode set auto\|supervised\|collaborate\|learn [--global\|--project]` | Set a default mode. |
| `symphony task mode ID MODE` | Change a task's mode. A running task applies it at its next safe checkpoint. |
| `symphony task owner ID agent\|human` | Transfer edit ownership. |
| `symphony task approve ID --request-id R --revision N [--note TEXT]` | Approve a pending request. |
| `symphony task reject ID --request-id R --revision N [--reason TEXT]` | Reject a pending request. The task enters `Blocked`. |
| `symphony task respond ID --request-id R --revision N --answer TEXT` | Answer an input request. |
| `symphony task decompose ID --subtask "TITLE[:agent\|human[:KEY]]"...` | Split a task into linked subtasks, each with its own worktree. |
| `symphony task message ID --text TEXT` | Send a message to a live session, when the adapter supports it. Codex does not. |
| `symphony task learn hint ID` | Show the next hint in `learn` mode. |
| `symphony task learn submit ID [--notes TEXT]` | Submit your attempt for review and verification. |

The modes:

- `auto`: the agent works without stopping. Symphony declines native approval requests where the adapter can, so the agent stays inside the provider sandbox. This is the default.
- `supervised`: the agent plans in a read-only sandbox, then waits for your approval before it edits. Native approval requests also wait for you.
- `collaborate`: tasks have an explicit `agent` or `human` owner and can be split into subtasks.
- `learn`: the agent explains the code and gives hints. You write the change, and Symphony reviews and verifies it.

The effective mode resolves as task, then project, then global, then `auto`.

### TUI keys

| Key | Action |
| --- | --- |
| Up, Down | Select a task. |
| Page Up, Page Down | Scroll the detail pane. |
| `a` | Add a task. Tab switches fields, F2 saves, Esc closes. |
| `e` | Edit the selected task's title, priority, and description. Tab switches fields, F2 saves, Esc closes. Refusals, such as a claimed task or one in review, show in the status line. |
| `1` to `4` | Set priority. |
| `s` | Start the selected draft. |
| `c` | Cancel the selected task. Confirm with `y`. |
| `r` | Retry the selected task. |
| `q`, Ctrl-C | Quit. The scheduler keeps running. |

## Testing and verification

```bash
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
```

The test suite uses scripted provider executables, local HTTP fixtures, real disposable Git repositories, and deterministic clocks. It starts no live provider and contacts no Jira site.

[fixtures/verify_cli_recipe.sh](fixtures/verify_cli_recipe.sh) checks the real binary end to end. It builds a disposable repository and workflow, runs `preflight`, `start`, `task add`, `task show`, `logs`, `task verify`, `task done`, and `stop` against a scripted Codex server, and checks that no processes leak.

```bash
cargo build --workspace && fixtures/verify_cli_recipe.sh   # prints RECIPE OK
```

[fixtures/bench/](fixtures/bench/README.md) compares tokens per successful task for Symphony against a single `codex exec` session on the same prompt, model, and acceptance test. `BENCH_DRY_RUN=1` uses scripted providers and spends no quota.

Run the adapter contract suite with `cargo test -p symphony-agents`. Live provider runs need a real login and are run by hand. The [Features](#features) table shows which paths have been tested live.

## License and attribution

Symphony implements the behavior described by [openai/symphony](https://github.com/openai/symphony) at revision `be10a1b79df723d6d7612b5651c8522704dafb2e`, licensed under the Apache License 2.0.

- Upstream specification: [SPEC.md](SPEC.md), archived as [docs/UPSTREAM-SPEC.md](docs/UPSTREAM-SPEC.md).
- Upstream Elixir README: [docs/upstream/README-ELIXIR.md](docs/upstream/README-ELIXIR.md).
- Rust design and deviations from upstream: [docs/SPEC.md](docs/SPEC.md).
- License: [docs/upstream/LICENSE](docs/upstream/LICENSE). Notice: [docs/upstream/NOTICE](docs/upstream/NOTICE).
