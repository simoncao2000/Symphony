<h1 align="center">Symphony</h1>

<p align="center">
  Turn one idea into verified, reviewable branches.
</p>

<p align="center">
  <a href="#install">Install</a> ·
  <a href="#quick-start">Quick start</a> ·
  <a href="#how-it-works">How it works</a> ·
  <a href="#commands">Commands</a> ·
  <a href="#configuration">Configuration</a>
</p>

<p align="center">
  <img src="docs/images/tui-list.png" alt="The Symphony TUI task list, grouped into Running, Needs you, Queued, and Done" width="820">
</p>

<p align="center"><em>The TUI groups every task by what needs your attention.</em></p>

> [!NOTE]
> Symphony never merges or pushes. It stops at `HumanReview`, and you review every result.

Symphony is a local CLI. It turns a plain-English idea into verified Git worktrees. It plans larger ideas into parallel steps and gives each step its own branch and worktree. It runs your coding agent (`claude`, `codex`, `agy`, or `opencode`) in that agent's own sandbox, then runs your tests. One background service per repository schedules the work and survives crashes and restarts.

Symphony is a Rust implementation of [openai/symphony](https://github.com/openai/symphony). See [License and attribution](#license-and-attribution).

## Install

You need Git and at least one coding-agent CLI that is installed and logged in (`claude`, `codex`, `agy`, or `opencode`). You do not need Rust for the binary install.

```bash
curl -fsSL https://raw.githubusercontent.com/simoncao2000/Symphony/main/install.sh | sh
```

The script downloads a prebuilt binary for macOS or Linux (arm64 or x86_64), verifies its SHA-256 checksum, and installs it to `~/.local/bin`. Make sure that directory is on your `PATH`. Windows is not supported.

<details>
<summary>Other ways to install</summary>

<br>

Set `SYMPHONY_INSTALL_DIR` to choose another install directory. Set `SYMPHONY_VERSION=v0.1.0` to pin a version.

Without the script, build from source. This needs Rust 1.89 or newer:

```bash
cargo install --locked --git https://github.com/simoncao2000/Symphony symphony-cli
```

</details>

<details>
<summary>Uninstall</summary>

<br>

1. In each project that used Symphony, stop its service: `symphony stop`.
2. Remove the binary: `rm ~/.local/bin/symphony`. If you set `SYMPHONY_INSTALL_DIR`, remove it from there. If you used cargo, run `cargo uninstall symphony-cli`.
3. Optional: delete all task journals, logs, and worktrees with `rm -rf ~/.local/state/symphony` (or `$XDG_STATE_HOME/symphony`). Then run `git worktree prune` in each project.

Symphony leaves the rest alone. Each project keeps its `WORKFLOW.md` and any `symphony/*` branches until you delete them.

</details>

## Quick start

**1. Set up your project once.** `init` creates a Git repo if needed, picks the first installed provider, detects your test command, and writes `WORKFLOW.md`.

```bash
cd your-project
symphony init
```

**2. Submit work.** If no service is running, `run` starts one in the background and prints its PID and log path.

```bash
# One short task
symphony run "Add a --verbose flag to the export command"

# A multi-part idea: planned into steps, one final review
symphony run "Extend the library with:
- integration tests in tests/add_tests.rs
- a runnable demo in examples/demo.rs
- README usage examples for both"
```

**3. Watch, then review.** The TUI starts as a calm task list. Press `space` for a LazyVim-style menu, `enter` to open a task, and `?` for every key.

```bash
symphony tui      # interactive monitor
symphony status   # live tasks, routing, usage, limits
```

| `space` menu | `space p` plan view |
|---|---|
| ![The space menu listing detail, plan, usage, task actions, filter, and keys](docs/images/tui-menu.png) | ![The plan view showing three steps, their dependencies, and the selected step's handoff](docs/images/tui-plan.png) |

When a task reaches `HumanReview`, inspect it, then accept it:

```bash
symphony task show SYM-3   # state, worktree, review result, handoff
symphony task done SYM-3   # mark the reviewed worktree Done
```

`task done` removes the worktree but keeps its branch. Merge or push that branch yourself. It is named `symphony/<task-id>`, using the long ID that `task show` prints in parentheses, for example `symphony/task-8b100437-…`. List them with `git branch --list 'symphony/*'`.

To ask for changes instead, run `symphony task retry SYM-3 --changes "..."`.

## How it works

```mermaid
flowchart LR
    A[idea] --> B[plan]
    B --> C["parallel steps<br/>own worktree + sandbox"]
    C --> D[tests]
    D --> E[handoff]
    E --> F[one review]
```

- **Short ideas run as one task.** An idea under 30 words with no Markdown list lines skips planning. `--no-plan` skips planning for any idea.
- **Longer ideas are planned.** List-style or longer ideas become 2 to 8 ordered steps. The planner is one read-only turn of up to 180 seconds. If it fails or times out, Symphony falls back to a single task.
- **Independent steps run in parallel,** up to `agent.max_concurrent_agents`. The default is one worker per 4 CPUs, from 1 to 2.
- **Dependent steps build on verified work.** A step starts from its dependencies' verified commits. Several dependencies are merged with `git merge-tree`, and a conflict stops the step.
- **Steps hand off.** Each passing step writes a short summary that its dependents receive in the prompt.
- **One final review.** In `auto` mode, passing intermediate steps are accepted for you, and only the last step waits in `HumanReview`.
- **A step blocks instead of guessing.** If a step cannot finish, it moves to `Blocked` or `AwaitingHuman` with its worktree kept. Resume a `Blocked` step with `symphony task retry ID`.

## Commands

`ID` is a task ID or identifier such as `SYM-3`. Every command below except `init` and `tui` accepts `--json`.

| Command | What it does |
| --- | --- |
| `symphony init [PATH] [--provider ID]` | Create `WORKFLOW.md`. `ID` is `claude`, `codex`, `antigravity-acp` (the `agy` CLI), or `opencode`. |
| `symphony run "TEXT"` | Queue a task, or plan a longer idea into steps. |
| `symphony run --plan FILE` | Split a Markdown plan on `## ` headings, with no model call. |
| `symphony run ... --review` | Create drafts. Release them with `symphony task start ID`. |
| `symphony tui` | Interactive monitor. `space` opens the menu: detail, plan, usage, task actions, filter. |
| `symphony status` | Live status, or the last snapshot when stopped. |
| `symphony task list [--state Open\|Done\|Canceled]` | List tasks. |
| `symphony task show ID` | Details, plan steps, handoff, and usage. |
| `symphony logs ID [--limit N]` | Task events, with secrets redacted. |
| `symphony task done ID` | Accept a verified `HumanReview` task. |
| `symphony task retry ID [--changes TEXT]` | Retry a blocked task, or send review feedback. |
| `symphony task verify ID` | Re-run your tests on a `HumanReview` task. |
| `symphony task cancel ID [--reason TEXT]` | Cancel a task. |
| `symphony preflight` | Check `WORKFLOW.md` without starting an agent. |
| `symphony stop` | Stop the background service. |

`task retry`, `task verify`, and `task cancel` need a running service. Run `symphony --help` or `symphony task --help` for the rest.

## Configuration

`symphony init` writes `WORKFLOW.md`. It has YAML front matter and a prompt template. Unknown keys and template variables are rejected. Changes apply to later dispatches without a restart.

```yaml
---
tracker:
  kind: local
workspace:
  base_ref: "refs/heads/main"
agent:
  max_task_turns: 100
  task_timeout_seconds: 14400
providers:
  claude:
    command: [claude]
    account_class: subscription
    model: sonnet
    authorized: true
routing:
  default_provider: claude
verification:
  commands:
    - [cargo, test]
  timeout_seconds: 300
---
You are an autonomous Symphony worker.
Task: {{ issue.identifier }} - {{ issue.title }}
{{ issue.description }}
```

| Key | Purpose |
| --- | --- |
| `providers.<id>` | A provider entry. It needs `authorized: true` before Symphony will use it. |
| `routing.default_provider` | The provider used when a task names none. |
| `verification.commands` | Argv arrays run in each worktree. All must pass. |
| `verification.timeout_seconds` | Time limit for each verification run. The default is `300`. |
| `workspace.base_ref` | The ref new task branches start from. |
| `workspace.root` | Optional absolute directory for worktrees. The default is `<state-dir>/worktrees`. |
| `agent.max_concurrent_agents` | Parallel workers. The default is one per 4 CPUs, from 1 to 2. |
| `agent.max_task_turns`, `agent.task_timeout_seconds` | Per-task limits. The defaults are `100` turns and `14400` seconds (4 hours). |
| `hooks` | Optional `after_create`, `before_run`, `after_run`, and `before_remove` shell snippets. Each runs as `/bin/sh -lc` in the task worktree. `hooks.timeout_ms` defaults to `60000`. |

`<state-dir>` is where Symphony keeps each repo's journal, socket, logs, and worktrees: `~/.local/state/symphony/<project-id>/` (or `$XDG_STATE_HOME/symphony/<project-id>/`). Override it with `--state-dir` or `SYMPHONY_STATE_DIR`.

`init` detects the verification command from the first match at the repo root: `Cargo.toml` (`cargo test`), `package.json` with a `test` script (`npm test`), `go.mod` (`go test ./...`), `pyproject.toml` or `pytest.ini` (`pytest`), or a `Makefile` `test:` target (`make test`). If none match, it writes a placeholder that fails, so an unconfigured project cannot pass by accident.

The prompt template can use `issue`, `attempt`, and `dependencies`. See [docs/SPEC.md](docs/SPEC.md) for every key, default, and variable.

### Advanced

<details>
<summary><strong>Providers and routing</strong></summary>

<br>

Add one `providers.<id>` entry per agent CLI. Each needs `authorized: true`.

```yaml
providers:
  claude:
    command: [claude]
    account_class: subscription
    model: sonnet
    authorized: true
  codex:
    command: [codex, app-server]
    account_class: chatgpt
    model: gpt-6.2-sol
    effort: medium
    profile: symphony-worktree
    authorized: true
  antigravity-acp:              # the agy CLI
    command: [agy, acp]
    account_class: oauth
    model: gemini-4-neon
    authorized: true
  opencode:
    command: [opencode, acp]
    account_class: free
    model: opencode/deepseek-v4.1-flash-free
    authorized: true
routing:
  default_provider: claude
  categories:                   # symphony run --category docs "..."
    docs: opencode
  fallback:                     # optional; off unless set
    alternatives: [codex]
    on_failures: [rate_limited, transient]
```

Symphony picks a provider from `--provider`, then the `--category` route, then `routing.default_provider`. Fallback is opt-in. `on_failures` takes `transient`, `rate_limited`, `authentication`, `unsupported`, or `permanent`. Providers that share one subscription can set the same `quota_group` so they cool down together. See [docs/SPEC.md](docs/SPEC.md) and [docs/COMPATIBILITY.md](docs/COMPATIBILITY.md) for tested provider versions.

</details>

<details>
<summary><strong>Jira (read-only)</strong></summary>

<br>

Symphony can read tasks from Jira Cloud. It never writes to Jira.

```yaml
tracker:
  kind: jira
  base_url: https://your-site.atlassian.net
  project: ENG                  # project, jql, or both
  jql: "assignee = currentUser()"
  email_env: JIRA_EMAIL         # names of env vars, not the values
  api_token_env: JIRA_API_TOKEN
```

Task-changing commands such as `run`, `task add`, and `task done` are refused in this mode. Start the service yourself with `symphony start`. See [docs/SPEC.md](docs/SPEC.md).

</details>

<details>
<summary><strong>Modes</strong></summary>

<br>

- `auto` (default): the agent works alone and stops at `HumanReview`.
- `supervised`: the agent plans read-only first, then waits in `AwaitingHuman` for `symphony task approve` before it edits.
- `collaborate`: each task has an owner, `agent` or `human`. Human-owned tasks wait for you.
- `learn`: the agent explains the code and gives hints, then hands the worktree to you to write the solution.

Set a default with `symphony mode set MODE [--global|--project]`, or per task with `symphony run --mode MODE`. See [docs/SPEC.md](docs/SPEC.md).

</details>

<details>
<summary><strong>Budgets</strong></summary>

<br>

`agent.max_task_turns`, `agent.task_timeout_seconds`, and `agent.max_concurrent_agents` are enforced. `agent.advisory_token_budget` is advisory, because providers report usage late. Unknown token counts show as `unknown`, never `0`. A task that runs out of budget stops in `BudgetExhausted`. Extend it with `symphony task retry ID --expected-revision REV --add-turns N`, where `REV` is the `rev` number `task show` prints, as in `Done (rev 2)`. `--add-seconds` and `--add-tokens` also work. See [docs/SPEC.md](docs/SPEC.md).

</details>

<details>
<summary><strong>Security</strong></summary>

<br>

Symphony uses each provider's native sandbox and adds none of its own. Verification commands and hooks run unsandboxed as trusted config. See [Provider trust posture](docs/SPEC.md#provider-trust-posture).

</details>

## Troubleshooting

<details>
<summary><strong>Provider not logged in</strong></summary>

<br>

Log in with the provider's own CLI (`claude`, `codex`, `agy`, or `opencode`), then retry the task with `symphony task retry ID`. `symphony preflight` checks the configuration but not the login. The login is checked when a task starts. Codex uses `${CODEX_HOME:-~/.codex}/auth.json`, which must be a regular file with `0600` permissions. Set `SYMPHONY_CODEX_AUTH_FILE` to use another file.

</details>

<details>
<summary><strong>Stop the service</strong></summary>

<br>

Run `symphony stop`. It stops gracefully and reports teardown status.

</details>

<details>
<summary><strong>No background service wanted</strong></summary>

<br>

Set `SYMPHONY_NO_AUTOSTART=1` to keep commands from starting one. Read commands and `task done` still work offline. `task retry`, `task verify`, and `task cancel` need a service. Run `symphony start` to run one in the foreground.

</details>

<details>
<summary><strong>Socket path too long</strong></summary>

<br>

The control socket is `<state-dir>/ctl.sock`. Unix limits its path to 103 bytes on macOS and 107 on other systems. If `SYMPHONY_STATE_DIR` or `--state-dir` is long, pick a shorter directory.

</details>

<details>
<summary><strong>Where are the logs?</strong></summary>

<br>

The background service logs to `<state-dir>/logs/service.log`. Task events are in `symphony logs ID`. The state directory is `$XDG_STATE_HOME/symphony/<project-id>/`, or `~/.local/state/symphony/<project-id>/`.

</details>

## License and attribution

Symphony implements the behavior described by [openai/symphony](https://github.com/openai/symphony) at revision `be10a1b79df723d6d7612b5651c8522704dafb2e`, licensed under the Apache License 2.0.

- Upstream specification: [SPEC.md](SPEC.md), archived as [docs/UPSTREAM-SPEC.md](docs/UPSTREAM-SPEC.md).
- Upstream Elixir README: [docs/upstream/README-ELIXIR.md](docs/upstream/README-ELIXIR.md).
- Rust design and deviations from upstream: [docs/SPEC.md](docs/SPEC.md).
- License: [docs/upstream/LICENSE](docs/upstream/LICENSE). Notice: [docs/upstream/NOTICE](docs/upstream/NOTICE).
