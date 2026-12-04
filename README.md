# Symphony (Rust, Phases 1–3)

A local-first Rust CLI that takes an eligible task from a queue to a **verified Git worktree ready for human review**. One foreground service runs the scheduling loop; its registered agent is a private [Codex App Server](https://developers.openai.com/codex/app-server/) process using an authorized ChatGPT login, and its only tracker is a local SQLite task queue.

Phase 1 and Phase 2 are accepted on fixture-verified evidence; the live subscription-backed Codex check (F2) is **still open** pending separate operator authorization; see [docs/PHASE-1-PROGRESS.md](docs/PHASE-1-PROGRESS.md). Phase 2 adds supervised workspace lifecycle hooks, validated live workflow reload, and conservative terminal workspace cleanup with restart recovery; see [docs/PHASE-2-PROGRESS.md](docs/PHASE-2-PROGRESS.md). Phase 3 adds four human-interaction modes on the same engine (`auto`, `supervised`, `collaborate`, `learn`), verified with scripted providers and deterministic fixtures; no live provider check for Phase 3 has run yet. See [docs/PHASE-3-PLAN.md](docs/PHASE-3-PLAN.md). Phase 4A adds explicit provider routing and a reusable scripted adapter contract. See [docs/PHASE-4-PLAN.md](docs/PHASE-4-PLAN.md).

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
| `symphony task add --title T [--id KEY] [--description D] [--priority 1..4] [--label L]... [--depends-on REF]... [--provider ID] [--category NAME] [--mode MODE] [--owner agent\|human] [--parent ID] [--workspace-key KEY] [--json]` | Create a task. `--id` makes replays idempotent. Use `--provider` to select a provider or `--category` to match a configured route. |
| `symphony task list` / `task show <ID>` | Tracker eligibility and journal state. |
| `symphony task priority <ID> <1..4>` | Reprioritize an Open task. |
| `symphony task cancel <ID>` | Cancel safely (needs a live service). |
| `symphony task retry <ID>` | Retry a Blocked, BudgetExhausted, or HumanReview task, or clear the route pin of a waiting task (live service). |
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

A task keeps its pinned provider, model, account class, effort, and profile across automatic retries, continuations, and service restarts. If the workflow no longer authorizes a waiting task's pin, run `symphony task retry ID` to resolve the next attempt under the current workflow. A successful retry clears the discovery cache for the newly selected provider. The task keeps its existing explicit provider and category selections and any scheduled retry delay.

Raising or removing a provider concurrency limit requires reload authorization. Removing a category route also requires it when tasks would move to a different default provider. The service keeps using the active workflow while it checks the providers affected by the change.

## Verification recipe

[`fixtures/verify_cli_recipe.sh`](fixtures/verify_cli_recipe.sh) is the single executable CLI check. It builds a disposable Git repo and workflow, runs the real binary against the scripted Codex fixture (`crates/symphony-cli/tests/e_codex_stdio.py`) through `preflight`, `start`, `status --json`, `task add`, `task show --json`, `logs --json`, `task verify`, `task done`, and `stop`, then asserts no leaked processes. It uses no live provider.

```bash
cargo build --workspace && fixtures/verify_cli_recipe.sh   # prints RECIPE OK, exit 0
```

Phase 2 policy and recovery fixtures: `cargo test -p symphony-core --test phase2_lifecycle` and `cargo test -p symphony-cli --test phase2_exit_check`.

Phase 3 policy and interaction fixtures: `cargo test -p symphony-core --test phase3_interaction`. These use scripted providers and deterministic clocks; they are fixture-verified behavior, not a live provider check.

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

**Claude Code (4B).** The CLI registers provider `claude` for first-party Claude subscriptions. Its command takes a single executable, and `approval_policy: never` maps to `dontAsk` with prompts disabled. The adapter supplies its own settings file and excludes user and project settings. Claude Code 2.1.336 confirms that its native sandbox is enabled at startup. Symphony leaves isolation unknown and refuses dispatch because it has no verified zero-turn invocation for running its canary in that sandbox. See the [compatibility record](docs/COMPATIBILITY.md).

**Tracker** — implement `symphony_core::tracker::Tracker` (`tracker_id`, `by_states`, `by_ids`, optional `local_tx_hook`) in `symphony-trackers`, returning normalized `Task`s. `by_states` must return complete results (empty is valid); success omitting an ID means missing, while an error says nothing about membership. Keep provider eligibility rules in the adapter, then register it where `symphony-cli` builds the tracker for `tracker.kind`. Required tests: model them on `crates/symphony-trackers/tests/local_tracker_contract.rs`, `crates/symphony-core/tests/unit_a_contract.rs`, and `unit_b_scheduling.rs`.

**Agent.** Implement `AgentFactory`, `Agent`, and `Session` in a provider module in `symphony-agents`. In discovery, report a typed provider ID, account evidence, model and effort support, effective confinement controls, and a status for each capability. In `open`, verify the pinned execution values and effective confinement in the validated worktree. Own and reap subprocesses under a bounded teardown deadline. Return `TeardownUnconfirmed` when a failed startup leaves process ownership unresolved.

For a non-Codex agent, implement `Agent::native_security` to declare the native approval mapping and isolation capability. Implement `Agent::sandbox_probe_command` to supply the native command prefix with the session's security settings. Symphony appends the canary argv. Preserve the canary's stdout and wait for its exit. Symphony requires evidence of outside-worktree write denial and network denial from both the tool and its spawned subprocess. The CLI reports the missing guarantee when a probe fails. Unknown isolation blocks dispatch even when approval is set to `never`.

Register the factory in `production_registry` in [`crates/symphony-cli/src/adapters.rs`](crates/symphony-cli/src/adapters.rs) (currently `codex`, `antigravity-acp`, `claude`, and `opencode`). Add an integration test under `crates/symphony-agents/tests`. Include [`support/contract.rs`](crates/symphony-agents/tests/support/contract.rs), implement `AdapterContractDriver` with your scripted executable, and call `run_adapter_contract_suite`. Exercise supported capabilities and provide explicit reasons for unsupported or unknown ones. The contract requires a real native probe for non-Codex drivers. A scripted provider cannot establish confinement for an installed provider CLI. Protocol fixtures for adapters with unknown isolation must verify strict refusal and leave OS enforcement open. Run the Claude protocol fixture with `cargo test -p symphony-agents --lib claude_contract`. Run the Codex example with `cargo test -p symphony-agents --test codex_contract`, the Antigravity ACP example with `cargo test -p symphony-agents --test acp_contract`, and the OpenCode ACP example with `cargo test -p symphony-agents --test opencode_contract`. Strict mode currently refuses `claude` on this host because Claude Code 2.1.336 cannot run Symphony's canary through its sandbox without a model turn. It also refuses `antigravity-acp` because `agy` 1.5.23 exposes `--sandbox` only for agent tool turns and provides no standalone sandbox command to run Symphony's confinement canary without a model turn. On macOS, `opencode` runs tool commands through a per-worker Seatbelt profile and shell wrapper configured via `OPENCODE_CONFIG_CONTENT` (`shell`) with in-process bypass tools (`read`, `glob`, `grep`, `edit`, `write`, `patch`, `webfetch`, `websearch`, MCP, plugins, LSP, formatter, `external_directory`, automations, share, update) disabled, verifies effective config via `opencode debug config --standalone`, and runs Symphony's canary through that exact wrapper in both read-write and read-only modes (off macOS, Linux `bwrap` is out of scope and declared `Unsupported`). Run routing and CLI reporting with `cargo test -p symphony-cli --test phase4_routing_exit_check`. Live provider checks require separate authorization.

## macOS platform and confinement limits

- Process groups: the supervisor owns the group it creates. On Darwin, `kill(-pgid, 0)` may return `EPERM`; treat that as **unconfirmed** and require `ESRCH` to confirm group absence. Never signal a PID recovered from the journal; restart fences any generation lacking a complete teardown receipt. `fixtures/macos_canary.py` exercises these behaviors.
- Codex confinement uses the named permission profile `symphony-worktree`. Launch the **canonical** executable path (resolve symlinks, e.g. Homebrew's `codex`) and grant it `read` in that profile's filesystem permissions; otherwise the sandbox helper fails (`sandbox-exec: execvp() failed: Operation not permitted`).
- A Git worktree isolates edits only; filesystem and network confinement are enforced separately. Keep credentials and production data out of workflows and logs.
- Verified on Apple Silicon, one worker, 16 GB. Other platforms are unverified.

## License

Apache License 2.0; see [`docs/upstream/LICENSE`](docs/upstream/LICENSE) and [`docs/upstream/NOTICE`](docs/upstream/NOTICE).
