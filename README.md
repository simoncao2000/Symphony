# Symphony (Rust, Phase 1 and Phase 2)

A local-first Rust CLI that takes an eligible task from a queue to a **verified Git worktree ready for human review**. One foreground service runs the scheduling loop; its only agent is a private [Codex App Server](https://developers.openai.com/codex/app-server/) process using an authorized ChatGPT login, and its only tracker is a local SQLite task queue.

Phase 1 is a fixture-verified engineering baseline. The live subscription-backed Codex check (F2) is **still open** pending separate operator authorization; see [docs/PHASE-1-PROGRESS.md](docs/PHASE-1-PROGRESS.md). Phase 2 adds supervised workspace lifecycle hooks, validated live workflow reload, and conservative terminal workspace cleanup with restart recovery; see [docs/PHASE-2-PROGRESS.md](docs/PHASE-2-PROGRESS.md).

## Attribution

This project implements the behavior described by [openai/symphony](https://github.com/openai/symphony) at revision `be10a1b79df723d6d7612b5651c8522704dafb2e` (Apache License 2.0).

- Upstream specification (reference): [`SPEC.md`](SPEC.md), archived as [`docs/UPSTREAM-SPEC.md`](docs/UPSTREAM-SPEC.md)
- License: [`docs/upstream/LICENSE`](docs/upstream/LICENSE) · Notice: [`docs/upstream/NOTICE`](docs/upstream/NOTICE)
- Upstream Elixir README, preserved verbatim: [`docs/upstream/README-ELIXIR.md`](docs/upstream/README-ELIXIR.md)
- Rust design and deviations: [`docs/SPEC.md`](docs/SPEC.md) · Plan: [`docs/PHASE-1-PLAN.md`](docs/PHASE-1-PLAN.md) · Compatibility record: [`docs/COMPATIBILITY.md`](docs/COMPATIBILITY.md)

## Install and build

Requires a Rust toolchain (see `docs/COMPATIBILITY.md`), Git, and, for real runs, a Codex CLI (0.172.0 observed) logged in with ChatGPT.

```bash
cargo build --workspace            # debug binary: target/debug/symphony
cargo build --release -p symphony-cli   # optional: target/release/symphony
target/debug/symphony --help
```

Workspace crates: `symphony-core` (contracts, scheduler, journal, worktrees, supervision), `symphony-trackers` (local tracker), `symphony-agents` (Codex App Server adapter), `symphony-cli` (binary `symphony`). All forbid `unsafe` code.

## Usage

Global option: `--state-dir <DIR>` (or `SYMPHONY_STATE_DIR`) overrides the per-user project state directory (database, socket, worktrees, evidence, logs). Run commands from inside the project repository. Most commands accept `--json`.

| Command | Purpose |
| --- | --- |
| `symphony preflight [--workflow WORKFLOW.md] [--json]` | Validate the workflow, including configured hooks and their timeout, and render deterministic example prompts. Launches no provider and mutates nothing. |
| `symphony start [--workflow WORKFLOW.md]` | Run the foreground scheduler. Watches the workflow for validated reloads. Holds an exclusive project lock; a second `start` fails before dispatch. |
| `symphony stop [--reason TEXT] [--json]` | Gracefully stop the service and report teardown status. |
| `symphony task add --title T [--id KEY] [--description D] [--priority 1..4] [--label L]... [--depends-on REF]... [--json]` | Create a task; `--id` makes replays idempotent. |
| `symphony task list` / `task show <ID>` | Tracker eligibility and journal state. |
| `symphony task priority <ID> <1..4>` | Reprioritize an Open task. |
| `symphony task cancel <ID>` | Cancel safely (needs a live service). |
| `symphony task retry <ID>` | Retry a Blocked, BudgetExhausted, or HumanReview task (live service). |
| `symphony task verify <ID>` | Re-run verification on a HumanReview task without starting Codex (live service). |
| `symphony task done <ID>` | Mark a verified HumanReview task Done (online, or offline under the project lock). Unblocks dependents. |
| `symphony status [--json]` | Live status, or the last committed offline snapshot (`snapshot_mode: offline_last_committed_snapshot`). Includes workflow digest, reload errors and pending reload authorization, and the last cleanup report. Unknown usage is reported as unknown. |
| `symphony logs <ID> [--limit N] [--json]` | Structured, redacted task events. |

Typical flow: copy [`WORKFLOW.md`](WORKFLOW.md) into your repo, edit `verification.commands`, optional `hooks`, and the prompt, run `symphony preflight`, then `symphony start` in one terminal and `symphony task add ...` in another. When a task reaches `HumanReview`, inspect its worktree and `task show --json` change inventory, then `task done`. Phase 2 automatically removes only positively owned, reviewed `Done` worktrees whose contents still match the accepted revision and whose workers have stopped; unreviewed, dirty, human-owned, interrupted, or ambiguous worktrees and their evidence are retained.

## Verification recipe

[`fixtures/verify_cli_recipe.sh`](fixtures/verify_cli_recipe.sh) is the single executable CLI check. It builds a disposable Git repo and workflow, runs the real binary against the scripted Codex fixture (`crates/symphony-cli/tests/e_codex_stdio.py`) through `preflight`, `start`, `status --json`, `task add`, `task show --json`, `logs --json`, `task verify`, `task done`, and `stop`, then asserts no leaked processes. It uses no live provider.

```bash
cargo build --workspace && fixtures/verify_cli_recipe.sh   # prints RECIPE OK, exit 0
```

Phase 2 policy and recovery fixtures: `cargo test -p symphony-core --test phase2_lifecycle` and `cargo test -p symphony-cli --test phase2_exit_check`.

Full gate: `cargo fmt --all -- --check`, `cargo check --workspace --all-targets`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace`, `cargo build --workspace`.

## Scope and deviations from upstream §18.1

In scope: local tracker, native Codex App Server adapter, one worker by default, persistent claims/retries/usage, verification, review handoff, and Phase 2 workspace lifecycle hooks, reload, and recovery. Remaining differences are documented in [`docs/SPEC.md`](docs/SPEC.md); unsupported configuration is rejected with its field name:

- **Workflow reload**: a background watcher publishes complete valid candidates. Active attempts stay pinned to their authorized snapshot, and permission-expanding reloads require re-authorization before dispatch.
- **Hooks**: `after_create`, `before_run`, `after_run`, and `before_remove` run under `symphony __worker-supervisor`; `timeout_ms` defaults to `60000`. `after_create`/`before_run` failures are fatal; `after_run`/`before_remove` failures are logged and ignored. Interrupted hooks are recorded and never replayed automatically.
- **`codex.command`**: a pinned argv executable, not a shell command string.
- **`$VAR` resolution**: dollar-variable environment resolution is not supported.
- **Workspace cleanup**: only positively owned, reviewed `Done` worktrees whose contents still match the accepted revision and whose workers have stopped are removed. Unreviewed, dirty, human-owned, interrupted, or ambiguous worktrees and independent evidence are retained.
- **Operator blocks** persist across restarts (upstream keeps them in memory).
- **No** web dashboard/HTTP status server, and no additional providers, trackers, or operating modes.

## Adding an adapter

Core stays independent of concrete adapters; `symphony-cli` composes them by static construction. Do not add placeholder integrations.

**Tracker** — implement `symphony_core::tracker::Tracker` (`tracker_id`, `by_states`, `by_ids`, optional `local_tx_hook`) in `symphony-trackers`, returning normalized `Task`s. `by_states` must return complete results (empty is valid); success omitting an ID means missing, while an error says nothing about membership. Keep provider eligibility rules in the adapter, then register it where `symphony-cli` builds the tracker for `tracker.kind`. Required tests: model them on `crates/symphony-trackers/tests/local_tracker_contract.rs`, `crates/symphony-core/tests/unit_a_contract.rs`, and `unit_b_scheduling.rs`.

**Agent** — implement `symphony_core::agent::Agent` (`discover`, `open`) and `Session` (`start_turn`, `next_event`, `interrupt`, `close`) in `symphony-agents`. Keep wire types, JSON-RPC IDs, and child handles inside the adapter; report typed events and map errors to authentication, unsupported capability, transient, or permanent. Register it where `symphony-cli` constructs the agent from `codex`-style config. Required tests: a scripted-provider contract like `crates/symphony-agents/tests/codex_contract.rs` (+ `codex_stdio.py`, `validate_codex_trace.py`), `unit_c_supervision_and_recovery.rs`, `unit_e_end_to_end.rs`, `unit_e5_resources.rs`, and `fixtures/verify_cli_recipe.sh`. A live provider check needs separate authorization and is labeled apart from fixture results.

## macOS platform and confinement limits

- Process groups: the supervisor owns the group it creates. On Darwin, `kill(-pgid, 0)` may return `EPERM`; treat that as **unconfirmed** and require `ESRCH` to confirm group absence. Never signal a PID recovered from the journal; restart fences any generation lacking a complete teardown receipt. `fixtures/macos_canary.py` exercises these behaviors.
- Codex confinement uses the named permission profile `symphony-worktree`. Launch the **canonical** executable path (resolve symlinks, e.g. Homebrew's `codex`) and grant it `read` in that profile's filesystem permissions; otherwise the sandbox helper fails (`sandbox-exec: execvp() failed: Operation not permitted`).
- A Git worktree isolates edits only; filesystem and network confinement are enforced separately. Keep credentials and production data out of workflows and logs.
- Verified on Apple Silicon, one worker, 16 GB. Other platforms are unverified.

## License

Apache License 2.0; see [`docs/upstream/LICENSE`](docs/upstream/LICENSE) and [`docs/upstream/NOTICE`](docs/upstream/NOTICE).
