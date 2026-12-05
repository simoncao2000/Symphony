# Symphony (Rust, Phases 1–5)

A local-first Rust CLI that takes an eligible task from a queue to a **verified Git worktree ready for human review**. One foreground service runs the scheduling loop; its registered agents use authorized native logins (`codex`, `claude`, `antigravity-acp`, `opencode`), and its only tracker is a local SQLite task queue.

Phase 1 and Phase 2 are accepted on fixture-verified evidence; the live subscription-backed Codex check (F2) is **still open** pending separate operator authorization; see [docs/PHASE-1-PROGRESS.md](docs/PHASE-1-PROGRESS.md). Phase 2 adds supervised workspace lifecycle hooks, validated live workflow reload, and conservative terminal workspace cleanup with restart recovery; see [docs/PHASE-2-PROGRESS.md](docs/PHASE-2-PROGRESS.md). Phase 3 adds four human-interaction modes on the same engine (`auto`, `supervised`, `collaborate`, `learn`), verified with scripted providers and deterministic fixtures; no live provider check for Phase 3 has run yet. See [docs/PHASE-3-PLAN.md](docs/PHASE-3-PLAN.md). Phase 4 adds explicit provider routing, multi-provider adapters, and the reusable scripted adapter contract; see [docs/PHASE-4-PLAN.md](docs/PHASE-4-PLAN.md). Phase 5 adds ordered fallback, shared-quota cooldowns, teardown-confirmed transfer, and replay-safe usage/limit visibility, verified with scripted providers and deterministic fixtures (live multi-provider fallback remains open pending separate operator authorization); see [docs/PHASE-5-PLAN.md](docs/PHASE-5-PLAN.md).

## Attribution

This project implements the behavior described by [openai/symphony](https://github.com/openai/symphony) at revision `be10a1b79df723d6d7612b5651c8522704dafb2e` (Apache License 2.0).

- Upstream specification (reference): [`SPEC.md`](SPEC.md), archived as [`docs/UPSTREAM-SPEC.md`](docs/UPSTREAM-SPEC.md)
- License: [`docs/upstream/LICENSE`](docs/upstream/LICENSE) · Notice: [`docs/upstream/NOTICE`](docs/upstream/NOTICE)
- Upstream Elixir README, preserved verbatim: [`docs/upstream/README-ELIXIR.md`](docs/upstream/README-ELIXIR.md)
- Rust design and deviations: [`docs/SPEC.md`](docs/SPEC.md) · Plan: [`docs/PHASE-1-PLAN.md`](docs/PHASE-1-PLAN.md) · Phase 3 plan: [`docs/PHASE-3-PLAN.md`](docs/PHASE-3-PLAN.md) · Compatibility record: [`docs/COMPATIBILITY.md`](docs/COMPATIBILITY.md)

## Install and build

Requires a Rust toolchain (see `docs/COMPATIBILITY.md`), Git, and, for real runs, a Codex CLI (0.172.0 observed) logged in with ChatGPT.

```bash
cargo build --workspace            # debug binary: target/debug/symphony
cargo build --release -p symphony-cli   # optional: target/release/symphony
target/debug/symphony --help
```

Workspace crates: `symphony-core` (contracts, scheduler, journal, worktrees, supervision), `symphony-trackers` (local tracker), `symphony-agents` (Codex App Server, Antigravity ACP, and OpenCode ACP adapters), `symphony-cli` (binary `symphony`). All forbid `unsafe` code.

## Usage

Global option: `--state-dir <DIR>` (or `SYMPHONY_STATE_DIR`) overrides the per-user project state directory (database, socket, worktrees, evidence, logs). Run commands from inside the project repository. Most commands accept `--json`.

| Command | Purpose |
| --- | --- |
| `symphony preflight [--workflow WORKFLOW.md] [--json]` | Validate the workflow, including configured hooks and their timeout, and render deterministic example prompts. Launches no provider and mutates nothing. |
| `symphony start [--workflow WORKFLOW.md]` | Run the foreground scheduler. Watches the workflow for validated reloads. Holds an exclusive project lock; a second `start` fails before dispatch. |
| `symphony stop [--reason TEXT] [--json]` | Gracefully stop the service and report teardown status. |
| `symphony run "<REQUIREMENT>" \| --plan <FILE> [--id KEY] [--priority 1..4] [--mode MODE] [--provider ID] [--category NAME] [--label L]... [--dep REF]... [--review] [--json]` | Queue a local task directly from requirement text or a UTF-8 Markdown plan file (bounded size, deterministic title extraction, verbatim description, no model call). `--id` deduplicates replays; `--review` holds the task as a draft (`draft: awaiting review`) until `task start`. Works live via IPC or offline under the project lock (printing `symphony start` guidance when offline). |
| `symphony task add --title T [--id KEY] [--description D] [--priority 1..4] [--label L]... [--depends-on REF]... [--provider ID] [--category NAME] [--mode MODE] [--owner agent\|human] [--parent ID] [--workspace-key KEY] [--json]` | Create a task (`tasks` is a visible alias for `task`, e.g. `symphony tasks list`). `--id` makes replays idempotent. Use `--provider` to select a provider or `--category` to match a configured route. |
| `symphony task start <ID> [--expected-revision N] [--json]` | Release a draft task created with `run --review` for dispatch (idempotent; refuses non-draft or terminal tasks; online or offline under the project lock). |
| `symphony task edit <ID> [--title T] [--description D \| --description-file FILE] [--priority 1..4] [--label L]... [--provider ID] [--category NAME] [--expected-revision N] [--json]` | Edit an `Open` task that is not claimed, running, in `HumanReview`, or holding a verification record (use `task retry <ID> --changes <TEXT>` for review changes), honoring optimistic `expected_revision` checks (online or offline under the project lock). |
| `symphony task list` / `tasks list` / `task show <ID>` | Tracker eligibility and journal state (`tasks` is a visible alias for `task`). |
| `symphony task priority <ID> <1..4>` | Reprioritize an Open task. |
| `symphony task cancel <ID>` | Cancel safely (needs a live service). |
| `symphony task retry <ID>` / `task resume <ID>` | Retry a Blocked, BudgetExhausted, or HumanReview task, or clear the route pin of a waiting task (`resume` is an alias for `retry`; live service). |
| `symphony task verify <ID>` | Re-run verification on a HumanReview task without starting Codex (live service). |
| `symphony task done <ID>` | Mark a verified HumanReview task Done (online, or offline under the project lock). Unblocks dependents. |
| `symphony status [--json]` | Live status, or the last committed offline snapshot (`snapshot_mode: offline_last_committed_snapshot`). Includes workflow digest, reload errors and pending reload authorization, and the last cleanup report. Unknown usage is reported as unknown. |
| `symphony logs <ID> [--limit N] [--json]` | Structured, redacted task events. |
| `symphony mode show [--json]` / `symphony mode set <auto\|supervised\|collaborate\|learn> [--global\|--project] [--json]` | Show global, project, and effective mode with its source; persist a project or global default (online, or offline under the project lock). |
| `symphony task mode <ID> <MODE>` / `symphony task owner <ID> <agent\|human>` | Change a task's mode (immediate, or at the next safe checkpoint when live) or transfer edit ownership; conflicting ownership is refused. |
| `symphony task approve\|reject\|respond <ID> --request-id <ID> --revision <N> ...` | Resolve one pending Supervised approval, rejection, or input request bound to the exact request and journal revision; obsolete replays are refused. `approve`/`reject` take `--note`/`--reason`; `respond` takes `--answer`. |
| `symphony task decompose <ID> --subtask "TITLE[:agent\|human[:KEY]]"...` | Create Collaborate subtasks linked to a parent; each dispatched subtask gets its own Git worktree. |
| `symphony task message <ID> --text TEXT` | Deliver a live message only when the active adapter supports it; the Codex App Server session does not, so it refuses explicitly. Needs a live service. |
| `symphony task learn hint <ID>` / `symphony task learn submit <ID> [--notes TEXT]` | Reveal the next progressive hint, or submit the human attempt for read-only review, shared verification, and a learning summary. |

Typical flow: copy [`WORKFLOW.md`](WORKFLOW.md) into your repo, edit `verification.commands`, optional `hooks`, optional `interaction`, and the prompt, run `symphony preflight`, then `symphony start` in one terminal and `symphony task add ...` in another. When a task reaches `HumanReview`, inspect its worktree and `task show --json` change inventory, then `task done`. Phase 2 automatically removes only positively owned, reviewed `Done` worktrees whose contents still match the accepted revision and whose workers have stopped; unreviewed, dirty, human-owned, interrupted, or ambiguous worktrees and their evidence are retained. Phase 3 adds `mode show|set`, per-task `--mode`/`--owner`, `task approve|reject|respond`, `task decompose`, `task message`, and `task learn hint|submit` on the same service and worktrees.

### Terminal task monitor

Run `symphony tui` in an interactive terminal. It refreshes every 1.5 seconds and after task changes. When the scheduler is down, the footer labels the last committed snapshot as offline.

| Key | Action |
| --- | --- |
| Up / Down | Select a task. |
| Page Up / Page Down | Scroll the task detail. |
| `a` | Add a task. Tab switches between title and description, Enter inserts a line in the description, F2 saves, and Esc closes the form. |
| `1`–`4` | Set the selected task’s priority. |
| `c` | Ask to cancel the selected task. Press `y` to confirm or `n` / Esc to go back. |
| `s` | Start the selected draft. |
| `r` | Request a retry of the selected task. |
| `q` / Ctrl-C | Close the monitor. The scheduler keeps running. Press Esc first to use `q` from a form. |

Creation, draft starts, and priority changes work offline for local tasks. Use `symphony task edit` to edit a task. Cancel and retry require a live scheduler. Use `symphony task retry` when a retry needs review feedback or a budget extension.

### Provider routing

Symphony checks `--provider`, the task's configured category route, and `routing.default_provider` in that order. A top-level `codex` block supplies the legacy default. Choose routing fields only if you need to override that behavior. This example routes `--category docs` to the existing Codex adapter.

```yaml
routing:
  default_provider: codex
  categories:
    docs: codex
```

Use `providers.<id>` for explicit provider entries. Set `authorized: true` to permit dispatch. Each entry has a command argv, an account class, a model, and a profile. It can also set effort, allowed modes, and a provider concurrency limit. The legacy top-level `codex` block keeps its existing authorization default.

Run `symphony preflight --json` to check the workflow and see which adapters are registered. For queued tasks, `symphony status` and `symphony task show ID` report the selected provider, the matched rule, and any reason dispatch is blocked. Both commands expose these fields with `--json`. Discovery runs separately for each provider. Ordinary refusals such as a missing executable expire after the initial discovery cooldown. Transient failures use the workflow retry backoff settings.

### Provider permissions

Symphony runs in a trusted local developer environment. It creates a `symphony/<task-id>` branch and configures each provider's native controls. Codex uses workspace-write with network access. Claude Code uses `acceptEdits` and host prompts. Antigravity uses `agy --sandbox` in the provider's default mode. OpenCode uses its v2 permission rules with an isolated HOME and XDG directories.

Use `symphony preflight --json` or `symphony status --json` to see each provider's workspace, network, credentials, approval, and branch controls. For workflows with an explicit `approval_policy: never`, remove it or set `approval_policy: on-request`. Symphony stops completed work at `HumanReview` and performs no merges or pushes. Agent-side shared Git ref protection is reported as enforced for Codex and Claude Code, and advisory for OpenCode and Antigravity. Codex network access is unrestricted. Claude Code's WebFetch and WebSearch bypass its Bash network sandbox. [Provider trust posture](docs/SPEC.md#provider-trust-posture)

When a provider asks for approval, the task waits in `AwaitingHuman` and releases its worker slot. Use `symphony task show ID --json` to find the pending request and revision. Resume with `symphony task approve ID --request-id REQUEST --revision REVISION`, or use `task reject`. Use `task respond` when the task requests input.

A task keeps its pinned provider, model, account class, effort, and profile across automatic retries, continuations, and service restarts. If the workflow no longer authorizes a waiting task's pin, run `symphony task retry ID` to resolve the next attempt under the current workflow. A successful retry clears the discovery cache for the newly selected provider. The task keeps its existing explicit provider and category selections and any scheduled retry delay.

Raising or removing a provider concurrency limit requires reload authorization. Removing a category route also requires it when tasks would move to a different default provider. The service keeps using the active workflow while it checks the providers affected by the change.

### Ordered fallback, shared quotas, and usage visibility (Phase 5)

Routes stay pinned to a single provider by default. To permit deterministic switching on specific failures, configure `routing.fallback` (and optional `routing.category_fallbacks.<category>`), assign shared-pool providers to a common `providers.<id>.quota_group`, and optionally set an advisory token threshold via `agent.advisory_token_budget` (or `SYMPHONY_ADVISORY_TOKEN_BUDGET`):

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
  opencode:
    command: [opencode, acp]
    account_class: oauth
    model: opencode/deepseek-v4.1-flash-free
    profile: symphony-p1
    authorized: true
    quota_group: opencode-free
routing:
  default_provider: codex
  fallback:
    alternatives: [opencode]
    on_failures: [rate_limited, transient]
```

Runtime fallback waits for a confirmed teardown receipt from the prior worker before launching the next eligible authorized alternative with a fresh session and bounded, redacted handoff feedback. Shared `quota_group` cooldowns persist in SQLite and exclude sibling providers in the same group without affecting independent groups.

`symphony status [--json]` and `symphony task show <ID> [--json]` report:
- Fallback decisions (trigger class, ordered excluded candidates, chosen route, or `fallback_exhausted` stop reason when no eligible alternative remains).
- Active quota-group cooldowns and advisory provider-reported rate-limit windows.
- Replay-safe usage rollups per task, provider, and `quota_group`, preserving `unknown` coverage (never coerced to `0`) and reporting mixed totals as `partial`.
- Independently `[enforced]` ceilings (`max_concurrent_agents`, `max_task_turns`, `task_timeout_seconds`) distinct from `[advisory]` budgets and provider-reported limits.

### Jira Cloud tracker (read-only, Phase 6B)

Symphony also supports Jira Cloud as a read-only external task source (`tracker.kind: jira`, fixture-verified; live Jira Cloud verification remains open pending separate operator authorization). Keep credentials in environment variables and reference only the variable names in your workflow file (not the root [`WORKFLOW.md`](WORKFLOW.md)):

```yaml
tracker:
  kind: jira
  required_labels: [symphony]
  base_url: https://your-site.atlassian.net # or https://api.atlassian.com/ex/jira/<cloudId>
  project: ENG
  # Optional additional JQL filter (at least one of `project` or `jql` is required):
  # jql: "project = ENG AND issuetype = Task"
  email_env: SYMPHONY_JIRA_EMAIL
  api_token_env: SYMPHONY_JIRA_API_TOKEN
  canceled_statuses:
    - Canceled
    - "Won't Do"
```

When `tracker.kind: jira` is active, Symphony discovers issues via `POST /rest/api/3/search/jql` and refreshes active issues via `POST /rest/api/3/issue/bulkfetch`. Local-only mutating commands (`run`, `task add`, `task edit`, `task start`, `task priority`, `task done`, `task decompose`) refuse cleanly because Jira is read-only; `status`, `task list`, `task show`, and `logs` keep working from the journal. See [docs/SPEC.md](docs/SPEC.md#jira-cloud-read-only-tracker-phase-6b) for normalization and reconciliation details.

## Verification recipe

[`fixtures/verify_cli_recipe.sh`](fixtures/verify_cli_recipe.sh) is the single executable CLI check. It builds a disposable Git repo and workflow, runs the real binary against the scripted Codex fixture (`crates/symphony-cli/tests/e_codex_stdio.py`) through `preflight`, `start`, `status --json`, `task add`, `task show --json`, `logs --json`, `task verify`, `task done`, and `stop`, then asserts no leaked processes. It uses no live provider.

```bash
cargo build --workspace && fixtures/verify_cli_recipe.sh   # prints RECIPE OK, exit 0
```

Phase 2 policy and recovery fixtures: `cargo test -p symphony-core --test phase2_lifecycle` and `cargo test -p symphony-cli --test phase2_exit_check`.

Phase 3 policy and interaction fixtures: `cargo test -p symphony-core --test phase3_interaction`. These use scripted providers and deterministic clocks; they are fixture-verified behavior, not a live provider check.

Phase 5 ordered fallback, shared-quota, and accounting fixtures: `cargo test -p symphony-cli --test phase5_fallback_exit_check` and `cargo test -p symphony-cli --test phase5c_accounting_cli`. These use scripted providers and deterministic fixtures, not live providers.

Phase 6D quick-run (`run`, `run --plan`, `--review`), `task start`, `task edit`, and `tasks`/`task resume` aliases are **implemented and fixture-verified** via `cargo test -p symphony-trackers` and `cargo test -p symphony-cli --test phase6d_run_and_task_cli` (using fixture workers, not live providers).

Full gate: `cargo fmt --all -- --check`, `cargo check --workspace --all-targets`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace`, `cargo build --workspace`.

## Scope and deviations from upstream §18.1

In scope: local tracker, native Codex App Server adapter, one worker by default, persistent claims/retries/usage, verification, review handoff, Phase 2 workspace lifecycle hooks, reload, recovery, and Phase 3 human-interaction modes on the same engine. Remaining differences are documented in [`docs/SPEC.md`](docs/SPEC.md); unsupported configuration is rejected with its field name:

- **Workflow reload**: a background watcher publishes complete valid candidates. Active attempts stay pinned to their authorized snapshot, and permission-expanding reloads require re-authorization before dispatch.
- **Hooks**: `after_create`, `before_run`, `after_run`, and `before_remove` run under `symphony __worker-supervisor`; `timeout_ms` defaults to `60000`. `after_create`/`before_run` failures are fatal; `after_run`/`before_remove` failures are logged and ignored. Interrupted hooks are recorded and never replayed automatically.
- **`codex.command`**: a pinned argv executable, not a shell command string.
- **`$VAR` resolution**: dollar-variable environment resolution is not supported.
- **Workspace cleanup**: only positively owned, reviewed `Done` worktrees whose contents still match the accepted revision and whose workers have stopped are removed. Unreviewed, dirty, human-owned, interrupted, or ambiguous worktrees and independent evidence are retained.
- **Interaction modes (Phase 3)**: `auto`, `supervised`, `collaborate`, and `learn` share one scheduler, worktree model, cancellation path, budget, and verifier. Effective mode is `task > project > global > Auto`; a live task applies a mode change at its next safe checkpoint.
- **Supervised approvals**: a pending approval binds to the exact `(request_id, journal revision)`. The worker pauses in `AwaitingHuman` before applying edits when `edit` is a configured consequential action; a replayed obsolete request cannot authorize an edit.
- **Live session messaging**: `task message` works only when the active adapter supports it. The Codex App Server session does not, so the command is refused rather than faked.
- **Operator blocks** persist across restarts (upstream keeps them in memory).
- **No** web dashboard/HTTP status server, and no additional providers or trackers.

## Adding an adapter

Core stays independent of concrete adapters; `symphony-cli` composes them by static construction. Do not add placeholder integrations.

**Tracker** — implement `symphony_core::tracker::Tracker` (`tracker_id`, `by_states`, `by_ids`, optional `local_tx_hook`) in `symphony-trackers`, returning normalized `Task`s. `by_states` must return complete results (empty is valid); success omitting an ID means missing, while an error says nothing about membership. Keep provider eligibility rules in the adapter, then register it where `symphony-cli` builds the tracker for `tracker.kind`. Required tests: model them on `crates/symphony-trackers/tests/local_tracker_contract.rs`, `crates/symphony-core/tests/unit_a_contract.rs`, and `unit_b_scheduling.rs`.

**Agent.** Implement `AgentFactory`, `Agent`, and `Session` in `symphony-agents`. Set the native permission configuration and declare its controls in `AgentFactory::native_security`. Discovery reports account, model, effort, and capability evidence. Session open revalidates the registered workspace and pinned authorization. Forward native permission and input requests to the worker as typed events.

Register the factory in `production_registry` in [adapters.rs](crates/symphony-cli/src/adapters.rs). Use the scripted [contract suite](crates/symphony-agents/tests/support/contract.rs) to exercise supported capabilities, including approval forwarding and teardown. Run `cargo test -p symphony-agents` for the four adapter contracts and `cargo test -p symphony-cli --test phase4_routing_exit_check` for routing. Live provider checks require separate authorization.

On Darwin, the supervisor treats `EPERM` from a process-group check as unconfirmed. It requires `ESRCH` to confirm group absence. Restart fences a generation without a complete teardown receipt.

## License

Apache License 2.0; see [`docs/upstream/LICENSE`](docs/upstream/LICENSE) and [`docs/upstream/NOTICE`](docs/upstream/NOTICE).
