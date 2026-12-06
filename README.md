# Symphony

Symphony is a local CLI that turns a plain-English idea into verified Git worktrees for you to review. It plans larger ideas into parallel steps, gives each step its own branch and worktree, runs your coding agent (`claude`, `codex`, `agy`, or `opencode`) in that agent's own sandbox, runs your tests, and stops at `HumanReview`. It never merges or pushes. One background service per repository schedules the work and survives crashes and restarts.

Symphony is a Rust implementation of [openai/symphony](https://github.com/openai/symphony). See [License and attribution](#license-and-attribution).

## Quick start

You need Git and at least one coding-agent CLI that is installed and logged in (`claude`, `codex`, `agy`, or `opencode`). You do not need Rust for the binary install.

1. Install:

   ```bash
   curl -fsSL https://raw.githubusercontent.com/simoncao2000/Symphony/main/install.sh | sh
   ```

   The script downloads a prebuilt binary for macOS or Linux (arm64 or x86_64), verifies its SHA-256 checksum, and installs it to `~/.local/bin`. Set `SYMPHONY_INSTALL_DIR` to choose another directory. Set `SYMPHONY_VERSION=v0.1.0` to pin a version. Make sure the install directory is on your `PATH`.

   Without the script, you can build from source. This needs Rust 1.89 or newer:

   ```bash
   cargo install --locked --git https://github.com/simoncao2000/Symphony symphony-cli
   ```

   Windows is not supported.

2. Set up your project once:

   ```bash
   cd your-project
   symphony init
   ```

   `init` creates a Git repo if needed, picks the first installed provider, detects your test command, and writes `WORKFLOW.md`.

3. Submit work:

   ```bash
   # One short task
   symphony run "Add a --verbose flag to the export command"

   # A multi-part idea: planned into steps, one final review
   symphony run "Extend the library with:
   - integration tests in tests/add_tests.rs
   - a runnable demo in examples/demo.rs
   - README usage examples for both"
   ```

   If no service is running, `run` starts one in the background and prints its PID and log path.

4. Watch it work:

   ```bash
   symphony tui      # interactive monitor
   symphony status   # live tasks, routing, usage, limits
   ```

   ![The TUI after a three-step run: tasks on the left, the selected step's handoff, usage, and budgets on the right](docs/images/tui-tasks.png)

   The final step of a plan shows the handoff it built on and the token usage for the whole chain:

   ![The TUI with the final plan step selected, showing its handoff and chain usage](docs/images/tui-plan-step.png)

5. Review the result. When a task reaches `HumanReview`, inspect it, then accept it:

   ```bash
   symphony task show SYM-3   # diff summary, test output, handoff
   symphony task done SYM-3   # mark the reviewed worktree Done
   ```

   Merge or push the `symphony/<task-id>` branch yourself. To ask for changes instead, run `symphony task retry SYM-3 --changes "..."`.

## How a run works

- Short ideas run as one task. An idea under 30 words with no Markdown list lines skips planning. `--no-plan` skips planning for any idea.
- Longer or list-style ideas are planned into 2 to 8 ordered steps. The planner is one read-only turn of up to 180 seconds. If it fails or times out, Symphony falls back to a single task.
- Independent steps run in parallel, up to `agent.max_concurrent_agents`. The default is one worker per 4 CPUs, from 1 to 2.
- A dependent step starts from its dependencies' verified commits. Several dependencies are merged with `git merge-tree`, and a conflict stops the step.
- Steps hand off to each other. Each passing step writes a short summary that its dependents receive in the prompt.
- There is one final review. In `auto` mode, passing intermediate steps are accepted for you, and only the last step waits in `HumanReview`.
- A step blocks instead of guessing. If a step cannot finish, it moves to `Blocked` or `AwaitingHuman` with its worktree kept.

## Everyday commands

`ID` is a task ID or identifier such as `SYM-3`. Most commands accept `--json`.

| Command | What it does |
| --- | --- |
| `symphony init [PATH] [--provider ID]` | Create `WORKFLOW.md`. `ID` is `claude`, `codex`, `antigravity-acp` (the `agy` CLI), or `opencode`. |
| `symphony run "TEXT"` | Queue a task, or plan a longer idea into steps. |
| `symphony run --plan FILE` | Split a Markdown plan on `## ` headings, with no model call. |
| `symphony run ... --review` | Create drafts. Release them with `symphony task start ID`. |
| `symphony tui` | Interactive monitor. Add, edit, cancel, and retry tasks. |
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
| `agent.max_concurrent_agents` | Parallel workers. |
| `agent.max_task_turns`, `agent.task_timeout_seconds` | Per-task limits on turns and time. |
| `hooks` | Optional `after_create`, `before_run`, `after_run`, and `before_remove` scripts. |

`init` detects the verification command from the first match at the repo root: `Cargo.toml` (`cargo test`), `package.json` with a `test` script (`npm test`), `go.mod` (`go test ./...`), `pyproject.toml` or `pytest.ini` (`pytest`), or a `Makefile` `test:` target (`make test`). If none match, it writes a placeholder that fails, so an unconfigured project cannot pass by accident.

The prompt template can use `issue`, `attempt`, and `dependencies`. See [docs/SPEC.md](docs/SPEC.md) for every key, default, and variable.

## Troubleshooting

- **Provider not logged in.** Log in with the provider's own CLI (`claude`, `codex`, `agy`, or `opencode`), then retry the task with `symphony task retry ID`. `symphony preflight` checks the configuration but not the login. The login is checked when a task starts. Codex uses `${CODEX_HOME:-~/.codex}/auth.json`, which must be a regular file with `0600` permissions. Set `SYMPHONY_CODEX_AUTH_FILE` to use another file.
- **Stop the service.** Run `symphony stop`. It stops gracefully and reports teardown status.
- **No background service wanted.** Set `SYMPHONY_NO_AUTOSTART=1` to keep commands from starting one. Read commands and `task done` still work offline. `task retry`, `task verify`, and `task cancel` need a service. Run `symphony start` to run one in the foreground.
- **Socket path too long.** The control socket is `<state-dir>/ctl.sock`. Unix limits its path to 103 bytes on macOS and 107 on other systems. If `SYMPHONY_STATE_DIR` or `--state-dir` is long, pick a shorter directory.
- **Logs.** The background service logs to `<state-dir>/logs/service.log`. Task events are in `symphony logs ID`. The state directory is `$XDG_STATE_HOME/symphony/<project-id>/`, or `~/.local/state/symphony/<project-id>/`.

## Advanced

- **Multiple providers and routing.** Add several `providers.<id>` entries. Symphony picks a provider from `--provider`, then the task's `--category` route, then `routing.default_provider`. `routing.fallback` lists alternatives and the failures that trigger them. Providers that share a subscription can share a `quota_group`. See [docs/SPEC.md](docs/SPEC.md) and [docs/COMPATIBILITY.md](docs/COMPATIBILITY.md) for tested provider versions.
- **Jira.** Set `tracker.kind: jira` to read tasks from Jira Cloud. Symphony never writes to Jira. Task-changing commands such as `run` and `task add` are refused in this mode. Start the service yourself with `symphony start`. Credentials come from the environment variables named in `email_env` and `api_token_env`. See [docs/SPEC.md](docs/SPEC.md).
- **Modes.** `auto` is the default. `supervised`, `collaborate`, and `learn` add human steps on the same scheduler. Use `symphony mode set MODE [--global|--project]` or `symphony run --mode MODE`. See [docs/SPEC.md](docs/SPEC.md).
- **Budgets.** `agent.max_task_turns`, `agent.task_timeout_seconds`, and `agent.max_concurrent_agents` are enforced. `agent.advisory_token_budget` is advisory, because providers report usage late. Unknown token counts show as `unknown`, never `0`. A task that runs out of budget stops in `BudgetExhausted`. Extend it with `symphony task retry ID --expected-revision N --add-turns N`. `--add-seconds` and `--add-tokens` also work.
- **Security.** Symphony uses each provider's native sandbox and adds none of its own. Verification commands and hooks run unsandboxed as trusted config. See [Provider trust posture](docs/SPEC.md#provider-trust-posture).

## License and attribution

Symphony implements the behavior described by [openai/symphony](https://github.com/openai/symphony) at revision `be10a1b79df723d6d7612b5651c8522704dafb2e`, licensed under the Apache License 2.0.

- Upstream specification: [SPEC.md](SPEC.md), archived as [docs/UPSTREAM-SPEC.md](docs/UPSTREAM-SPEC.md).
- Upstream Elixir README: [docs/upstream/README-ELIXIR.md](docs/upstream/README-ELIXIR.md).
- Rust design and deviations from upstream: [docs/SPEC.md](docs/SPEC.md).
- License: [docs/upstream/LICENSE](docs/upstream/LICENSE). Notice: [docs/upstream/NOTICE](docs/upstream/NOTICE).
