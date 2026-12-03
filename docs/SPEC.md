# Rust Symphony, Phases 1 through 3

**Status: Phase 1 and Phase 2 accepted; Phase 3 implemented and fixture-verified.** The deliverable is a local CLI that can take an eligible task from a queue to a verified worktree ready for human review. One Rust service runs the scheduling loop. Its only agent is Codex App Server, using an authorized ChatGPT login. Phase 2 adds supervised workspace lifecycle hooks, validated live workflow reload, and conservative terminal workspace cleanup with restart recovery. Phase 3 adds four human-interaction modes on the same engine, verified with scripted providers and deterministic fixtures. The live subscription-backed Codex check remains open.

The repository's [specification](../SPEC.md) supplies the behavioral contract. Its [README](../README.md) describes the Elixir reference. Both match the corresponding files at upstream revision `be10a1b79df723d6d7612b5651c8522704dafb2e`. The [archived specification](UPSTREAM-SPEC.md), [license](upstream/LICENSE), and [notice](upstream/NOTICE) preserve that revision. The [compatibility record](COMPATIBILITY.md) distinguishes local observations from capabilities that need a live test.

## Reference behavior and Phase 1 decisions

| Reference behavior | Rust decision |
| --- | --- |
| One orchestrator owns claims, workers, and retry timers. Each poll reconciles active work before discovering candidates. | Keep this order. Persist the current claim, attempt generation, retry deadline, and halt reason. |
| Tracker adapters fetch by state and by ID. The adapter decides whether an issue is routable. | Keep both reads. The local tracker owns dependency semantics. A failed refresh and a successful refresh that omits an ID have different meanings. |
| A normal turn refreshes the issue and can continue on the same thread. A clean worker exit schedules a short recheck. | Keep same-thread continuation and the one-second recheck for still-active work. Add a durable task-wide turn limit. Verification and human review supply a completion path for the local tracker. |
| The reference keeps operator blocks in memory. A restart can rediscover blocked work. Terminal issues normally trigger workspace cleanup. | Persist operator blocks across restarts. Retain unreviewed terminal worktrees, diffs, and evidence. Phase 2 removes only positively owned, reviewed worktrees whose contents still match the accepted revision and whose workers have stopped. |
| Upstream accepts a shell launch command, four workspace hooks, dynamic workflow reload, and additional tracker adapters. | Use a pinned executable and argv, Git worktrees. Phase 2 adds the four supervised hooks, watched reload with snapshot pinning, and conservative cleanup; additional trackers stay deferred. Reject unsupported configuration with its field name. |
| The reference can expose authorized tracker tools and a web status service. | The local CLI owns tracker mutations. A private local socket serves controls. Status requires no HTTP listener. |

These decisions target the initial scope. Phase 1 deferred dynamic reload, all four hooks and hook timeouts, and terminal workspace cleanup. Phase 2 implements them with the constraints in [workspace lifecycle and recovery](#workspace-lifecycle-and-recovery-phase-2). The arbitrary shell form of `codex.command` remains deferred. Phase 1 accepts literal configured paths and rejects unsupported environment-variable references with a field error. Upstream’s documented dollar-variable resolution is deferred. The reference paths that determine scheduling order, continuation, tracker operations, and App Server framing are [orchestrator.ex](https://github.com/openai/symphony/blob/be10a1b79df723d6d7612b5651c8522704dafb2e/elixir/lib/symphony_elixir/orchestrator.ex), [agent_runner.ex](https://github.com/openai/symphony/blob/be10a1b79df723d6d7612b5651c8522704dafb2e/elixir/lib/symphony_elixir/agent_runner.ex), [tracker.ex](https://github.com/openai/symphony/blob/be10a1b79df723d6d7612b5651c8522704dafb2e/elixir/lib/symphony_elixir/tracker.ex), and [app_server.ex](https://github.com/openai/symphony/blob/be10a1b79df723d6d7612b5651c8522704dafb2e/elixir/lib/symphony_elixir/codex/app_server.ex).

## Process and crate boundaries

Run one foreground service per canonical project. `start` holds an exclusive OS file lock until shutdown. Resolve the project identity from the Git common directory so alternate worktrees cannot start competing schedulers for the same project. Store the database, socket, worktrees, and evidence in a private per-user project directory outside the checkout. The lock file has a stable path and inode. Only its holder may bind or replace the socket. A second service fails before dispatch.

| Crate | Owns | Depends on |
| --- | --- | --- |
| `symphony-core` | Typed tasks and events, tracker and agent contracts, pure scheduling decisions, runtime journal, workflow, worktree ownership, deadlines, and verification policy | No concrete agent or tracker |
| `symphony-trackers` | Local task schema, task creation and closure, dependency checks, normalized tracker reads | Core |
| `symphony-agents` | Private Codex subprocess, typed protocol subset, framing, session handle, capability and error mapping | Core |
| `symphony-cli` | Clap commands, project paths, SQLite setup, service composition, Unix socket, signals, and output formatting | All three libraries |

The journal and local tracker own separate tables in one SQLite database. SQLite transactions, uniqueness constraints, and the project lock cover different failures. Transactions protect durable updates. A unique active generation per task prevents duplicate claims. The lock prevents two services from launching children. Atomic replacement of a JSON file was the other design considered. It would also need a journal protocol for concurrent commands, retry deadlines, and usage checkpoints.

Use Tokio with bounded channels and supervised child tasks. Use Clap, Serde, serde_json, tracing, tracing-subscriber, and thiserror. Keep anyhow at the binary boundary. Use rusqlite on a serialized blocking database executor, with foreign keys, bounded busy waits, durable transactions, and schema versions. Use safe standard-library file locking on the supported toolchain and the safe `nix::sys::signal::killpg` wrapper for signaling an owned Unix process group. Use stable `CommandExt::process_group` to create the group. Forbid unsafe code in workspace crates.

Use serde-saphyr for bounded YAML parsing and liquid for prompts, subject to executable strict-variable and strict-filter tests. Choose dependency versions and features against the installed toolchain in the first build. Reqwest becomes relevant with an HTTP adapter and Notify with hot reload. Neither belongs in the initial runtime. [YAML parser](https://docs.rs/serde-saphyr/latest/serde_saphyr/) · [Liquid](https://docs.rs/liquid/latest/liquid/) · [SQLite binding](https://docs.rs/rusqlite/latest/rusqlite/)

## Contracts

These are proposed async Rust signatures in shorthand. Concrete adapters implement them through static composition. Types crossing the boundary contain domain values. JSON-RPC IDs, child handles, SQL rows, and provider error objects stay inside their adapters.

| Operation | Contract |
| --- | --- |
| `Tracker::by_states(&[TrackerState]) -> Result<Vec<Task>, TrackerError>` | Discover active candidates or terminal issues. Return complete results, including an empty result. |
| `Tracker::by_ids(&[TaskId]) -> Result<Vec<Task>, TrackerError>` | Refresh a bounded batch by immutable ID. Omission on success means missing. An error makes no statement about membership. |
| Local CLI mutations | Add, reprioritize, and mark reviewed work done through the local adapter. Reject a cycle, a missing dependency, or an invalid state transition. Future read-only adapters need only the two reads. |
| `Agent::discover() -> Result<Availability, AgentError>` | Return authentication class, visible models and efforts, and supported, unsupported, or unknown capabilities. Record an optional quota reset. |
| `Agent::open(RunContext) -> Result<Session, AgentError>` | Bind one authorized model, effort, validated worktree, permission profile, and attempt to one owned process. Handshake failure tears down the process. |
| `Session::start_turn(TurnInput)`, `Session::next_event()`, `Session::interrupt()` | One in-flight turn per session. Emit typed events for start, output, tool activity, usage, limit updates, permission/input requests, completion, or transport failure. Interruption identifies the exact active thread and turn. |
| `Session::close()` | Bound shutdown time and reap owned processes. Session events carry the attempt generation. A closed session cannot launch another turn. |

`Task` includes immutable ID, display identifier, title, description, tracker state, revision, creation time, optional priority, labels, dependency references, and a tracker-computed dispatchability result with a displayable reason. The local tracker exposes `Open` (active), `Done` and `Canceled` (terminal). HumanReview and other execution holds belong to the journal. Local dependencies are satisfied only by reviewed tasks marked done. A canceled predecessor leaves its dependent ineligible with a visible reason. Persist identities independently of display text. Key task records by tracker identity and immutable ID.

`RunContext` carries only the inputs needed to start a session. `TurnInput` distinguishes the rendered initial prompt from short continuation guidance. `TurnOutcome` reports completion, interruption, or failure. A separate validated final result expresses `continue`, `ready_for_review`, or `blocked` and a bounded summary. Request it with the installed Codex `outputSchema`. Buffer a bounded candidate from a matching `item/completed` agent message marked `final_answer`. Ignore commentary, partial answers, and deltas for this purpose. Consume the candidate only after matching successful `turn/completed`, including when its item view is `notLoaded`. Treat an absent or ambiguous final item as a protocol result error. Reserve one task turn before sending its request, even if the result is lost. A missing, ambiguous, or malformed result closes the attempt and takes the failure-backoff path. Charge elapsed time and one failure retry if available. It cannot complete a task.

The scheduler branches on `Transient`, `RateLimited { reset_at }`, `Authentication`, `Unsupported`, `PermissionDenied`, `ProtocolMismatch`, and `Permanent` errors. Authentication and incompatible protocols suspend that provider until an explicit recheck succeeds. A task-specific permanent error blocks only that task. Expected interruption follows the recorded cancellation or shutdown intent. Account cooldown applies across tasks. Unknown or incompatible account types fail closed.

## Scheduling and persistence

The scheduler actor owns all lifecycle mutations. The CLI submits commands, and workers return events. Disk I/O, subprocess reads, and verification run outside the decision loop. Keep lossless terminal/control events separate from coalescible progress output. A full output queue cannot prevent cancellation or child reaping. One attempt worker owns its session and child handles. A bounded command channel delivers cancellation to that owner. The scheduler never holds a session lock or a database transaction across a provider await.

1. On startup, lock the project, validate the workflow, and reconcile the journal with the tracker and owned worktrees. A recovered in-flight attempt enters interrupted recovery. Re-dispatch requires proof the previous worker stopped. An ambiguous owner or partial external action becomes a durable operator block.
2. On each tick, process cancellation and deadlines, refresh active IDs, then fetch candidates. Refresh failure keeps existing workers under their deadlines. A missing, inactive, terminal, or newly unroutable task stops its worker and retains its workspace. Recheck eligibility after every normal turn and before retry.
3. Join the tracker snapshot to the journal by tracker identity and immutable ID. Require an active, nonterminal tracker state. Only Queued with no claim, or the exact due RetryWait generation reclaiming its reservation, may dispatch. Exclude fenced, halted, live, and terminal generations. Revalidate the local tracker revision and all admission conditions with the journal claim in one serialized transaction. Rank eligible tasks by priority 1 through 4, then unranked. Break ties by oldest creation time, missing times last, then identifier. Require dispatchability, all required labels, and available global and configured per-state slots.
4. Select the sole configured Codex model and effort if the project allows it, the account type matches, the model is visible, mandatory capabilities are present, and no known cooldown applies. Otherwise expose the reason. Never select another model, provider, or billing method implicitly.
5. Commit the claim and generation before preparing a workspace or starting a child. Persist the resolved base commit, workspace identity, attempts, task-wide turns, deadlines, and workflow digest. Record session and turn IDs when learned. Accept events only for the current generation and matching turn. A stale timer, late completion, or repeated command cannot reopen a stopped run.

| Current state | Event | Durable result |
| --- | --- | --- |
| Queued or due retry | Eligible and capacity available | Preparing, with an exclusive claim |
| Preparing | Owned worktree and preflight ready | Running |
| Running | Continue, task eligible, session has turns left | Next turn on the same thread, within task limits |
| Running | Continue, session turn limit reached, task allowance remains | Clean teardown, then RetryWait for one second. Refresh by ID before opening a new session. Charge zero failure retries. |
| Running | Agent reports blocked | Close the attempt and enter Blocked with the reason. |
| Running | Ready for review | Verifying, after the agent session closes and the supervisor confirms the agent process group has stopped. Start the verifier under the same supervisor. Only the verifier deadline and remaining task allowance run during verification |
| Verifying | All required checks pass | HumanReview, with worktree and evidence |
| Verifying | A check fails | Charge one failure retry and enter RetryWait with failure backoff. Pass the redacted check result as controller-supplied feedback after rendering the next prompt. Block at the retry cap. Task allowance exhaustion takes precedence. |
| Active attempt | Transient transport error, crash, or stall | RetryWait with durable due time, or Blocked after the retry cap |
| Active attempt | Input, permission, permanent error, or ambiguous ownership | Blocked with a specific reason and retained evidence |
| Eligible or active | Task-wide time, turn, or configured usage allowance exhausted | BudgetExhausted |
| Any state except Done or Canceled | Operator cancels | Persist intent and enter Canceling if a worker may exist. Without a worker, finalize Canceled immediately. |
| Canceling | Confirmed teardown | Atomically mark journal and local tracker Canceled. Repeat cancel returns current state. |
| Live or Canceling at restart | Startup reconciliation | Recovering holds the reservation. A current teardown receipt permits cancellation finalization or a bounded retry after refreshing eligibility. Missing proof enters fenced Blocked. |
| Blocked | Explicit retry after cause resolved | Requeue once within task allowances. A fence additionally requires independent proof of teardown. |
| BudgetExhausted | Operator extends the exhausted allowance at the expected revision | Requeue only if all limits permit. Preserve usage and counters. |
| HumanReview | Operator requests changes with a reason | Requeue with bounded feedback, subject to remaining task allowance. |
| HumanReview | Contents changed since verification | Refuse completion. An explicit verification request enters Verifying without starting an agent. A failed human-requested verification returns to review with the failed check and requires another explicit request. |
| HumanReview | Human marks the reviewed revision done against a current passing record | Done in the local tracker, no further dispatch |

Done and Canceled have no automatic exits. A retry deadline never confers eligibility on another generation. Phase 1 exposes input and approval requests as distinct block reasons. Only an explicit operator retry can reopen a recoverable block. An operator retry after the failure-retry cap authorizes one attempt and retains the cumulative failure count. Budget exhaustion requires an explicit new allowance. Generation counters are monotonic. Failure counts and task-wide limits survive normal continuations, service restarts, and session replacement. Cancellation takes precedence over queued success. Shutdown stops intake, interrupts workers, and checkpoints interrupted attempts without converting them into user cancellations.

Use an immediate first poll and a default 30-second interval. Start with one worker on this Mac. Proposed defaults are three failure retries after the first attempt, 10-second exponential backoff capped at five minutes, a five-minute inactivity timeout, and 20 turns and 60 minutes of active execution per task. Upstream’s separate `agent.max_turns` limits each worker session (default 20). A smaller session limit or a larger task allowance makes the clean continuation path reachable. If both limits expire together, the task allowance wins. Charge setup, turns, verification, and teardown to the execution allowance. Use monotonic time within a process and durable checkpoints plus a conservative restart deadline across processes. Waiting for capacity consumes no failure retry. Known rate limits suspend dispatch until reset. An unknown reset uses a bounded recheck with no work submission.

## Worktrees, child ownership, and trust

An operator authorizes one local repository, base ref, provider account class, model, and worker permission profile. Pin each task's base commit on its first claim. Create a detached Git worktree from that commit under an owner-only root. Name it from the immutable task key. Exclude uncommitted edits in the human checkout. Record the path and Git worktree registration before launch. Reuse requires a matching record, canonical parent, Git common directory, and identity. Reject symlink substitutions, path collisions, and unowned directories. Pin the validated Git admin directory and worktree path in controller-owned state. For every controller Git inspection, including verification evidence collection, pass explicit `--git-dir` and `--work-tree`. Revalidate the linked pointer, disable hooks, fsmonitor and unapproved external helpers, and use the trusted configuration. Keep the worktree pointer and shared Git metadata read-only to workers. Staging, committing, and stashing are outside the worker contract. Preserve all unreviewed work. Phase 2 removes only positively owned, reviewed terminal worktrees under the cleanup rules below; it never deletes independent verification evidence.

The controller starts the native App Server with explicit stdio pipes in the validated cwd. It never attaches to the user's Codex daemon or T3 session. Limit frame sizes, bound stderr capture, correlate responses by request ID, and handle interleaved notifications and server requests. Treat malformed frames, EOF, stale IDs, and incompatible required fields explicitly. Unknown optional notifications can be skipped. Generate or validate the used wire types against the installed binary's JSON schema during development. Shipping the targeted types keeps schema tooling out of service startup.

The controller may contact Codex using authorized native login. Worker commands and project verification programs receive a restricted environment, a worktree-only write boundary, approved toolchain reads, and no network or production sockets. Deny unrelated project and credential reads. Exclude inherited API-key overrides, external tool servers, plugins, unapproved skills, and permission escalation. Keep Git metadata, the control socket, journal, and evidence outside worker write access. Treat the source workflow and verification argv as operator-controlled inputs, pinned outside the task worktree. The agent can edit project tests, so store the diff with the evidence for review.

Use an operator-owned named permissions profile for both App Server and verification. On Codex 0.172.0 the legacy workspace-write turn policy lists writable roots and network settings. It cannot express a read allowlist. Verify the effective named profile on the App Server path and use `codex sandbox -P <name>` with direct argv for the verifier. Protect the linked worktree’s `.git` pointer, permit only the necessary authorized Git metadata reads, and test an ordinary Git status operation under the effective policy. If that read scope exceeds project authorization, decline dispatch. Set approval policy explicitly to `never` for unattended execution and reject escalation requests. Confirm effective restrictions on this Mac before enabling execution. If the installed combination cannot enforce the requested profile, fail preflight and report the unsupported constraint. A worktree on its own provides neither confidentiality nor database isolation. Client repositories, production changes, merges, deployment, and Odoo database provisioning require separate authorization and remain outside this phase.

Give each attempt an owned process group and a small worker supervisor in the same executable. The supervisor uses its stdin as the dedicated controller-lifetime pipe, owns children and deadlines, and holds the worktree execution lock through teardown. On cancellation, interrupt the turn, close input, signal the group, escalate after a bounded grace interval, and reap. EOF on the control pipe triggers the same teardown after a controller crash. Restrict descriptor inheritance. Before releasing its lock, the supervisor durably writes a generation-scoped teardown receipt outside the worktree only after confirmed termination of the supported child tree. The scheduler alone consumes the receipt and transitions state. An unlocked worktree is insufficient proof when a potentially launched generation has a missing, stale, or incomplete receipt. Fence that workspace, retain evidence, and require operator resolution. Reconciliation must never signal a recycled PID from a journal entry. Test abrupt supervisor death and descendants that outlive the leader. Acceptance requires evidence for supported child trees on macOS.

## Workspace lifecycle and recovery (Phase 2)

### Hooks

`WORKFLOW.md` accepts a `hooks` section with `after_create`, `before_run`, `after_run`, and `before_remove` scripts plus `timeout_ms` (default `60000`, must be positive). Each script runs as `/bin/sh -lc <script>` under the private `symphony __worker-supervisor`, bound to the revalidated task worktree, permission profile, restricted environment, owned process group, execution lock, and timeout. `after_create` runs only for a newly created worktree; `before_run` runs before each attempt; `after_run` runs on every attempt exit path; `before_remove` runs before removal.

Failure semantics follow upstream §9.4. `after_create` and `before_run` failure, timeout, or interruption is fatal to workspace creation or the current attempt. `after_run` and `before_remove` failure or timeout is logged and ignored. The journal records `active_hook` before the supervisor spawns. Startup recovery marks an in-flight hook as `interrupted_hook`, clears the active marker, and retains the worktree. An interrupted hook is never replayed automatically because its side effects are uncertain.

### Workflow reload

A background watcher polls the workflow file every 150 ms and compares device, inode, length, modification time, and SHA-256 content digest, so editor-style write-temp-and-rename replacement is detected. The complete candidate is parsed and validated before publication. An invalid candidate keeps the last valid configuration and reports `last_reload_error` in `status`. Active attempts stay pinned to their authorized `WorkerLaunch.workflow` snapshot; a published configuration applies only to later dispatch.

A reload that expands permissions or execution surface requires re-authorization before use. Expansion covers `codex.*` authorization fields, `workspace.root`, added or modified hook scripts, an increased hook timeout, and added or modified verification commands. Without successful authorization the candidate is rejected, the last valid configuration stays active, and `status` exposes `pending_reload_authorization` with the expansion reasons. Narrowing changes and ordinary scheduling or prompt changes publish without re-authorization.

### Cleanup and recovery

Terminal worktree cleanup reconciles at startup, on each tick, and after `task done` or `task cancel`. It removes only worktrees that are positively owned, journal state `Done`, have a trusted Git `content_digest` matching `verified_content_digest`, have an intact independent `evidence_path` review record, and have stopped workers: no active worker, no claim, not fenced, and the execution lock is free. `before_remove` runs first; its failure is ignored. Independent verification evidence is always preserved.

Dirty, unreviewed (`Canceled`, or `Done` without a digest or evidence), human-owned, interrupted, or ambiguously owned worktrees are retained with `cleanup_reason` in the journal and status. Cleanup records `running_before_remove` when that hook is configured, records `removing` before Git removal, and records `cleaned` after success. An interrupted transition becomes `cleanup_state = "interrupted"` on restart. Repeated reconciliation is idempotent and leaves interrupted or uncertain work preserved.

## Human interaction on one engine (Phase 3)

Phase 3 adds four operating modes without a second engine. `symphony-core` owns mode policy and transitions; the CLI owns the human commands. Scheduling, worktrees, cancellation, budgets, and verification stay common to every mode. The mode, approval, ownership, messaging, and Learn transitions below are exercised by scripted-provider and deterministic fixtures with `cargo test -p symphony-core --test phase3_interaction`. This is fixture-verified behavior, not a live provider check. The F2 live Codex check remains open.

### Policy and transitions (3A)

`WORKFLOW.md` accepts an optional `interaction` section with an optional project `mode` and a `consequential_actions` list drawn from `edit` and `delete`; the list defaults to both (`edit`, `delete`), enforced via the `read-only` Codex sandbox and before/after worktree content digests. Configuring `command` in `interaction.consequential_actions` is rejected fail-closed while `codex.approval_policy` is pinned to `never`. The effective mode resolves in `task > project > global > Auto` order and reports its `ModeSource`. The modes are `auto`, `supervised`, `collaborate`, and `learn`. `symphony mode show` prints the global, project, and effective mode with its source. `symphony mode set MODE [--global|--project]` persists a scope default; `task add --mode` and `task mode` persist a task override.

The journal schema is version 3. It persists the effective mode, task override, pending mode, owner, pending interaction request, task revision, journal revision, and Learn state. A restart keeps them.

`symphony task mode ID MODE` returns a receipt. A queued or otherwise non-live task changes immediately. A live task in `Preparing`, `Running`, or `Verifying` records `pending_mode` and reports `takes_effect: next_safe_checkpoint`; the worker applies it at its next safe checkpoint and the journal records `mode_checkpoint_applied`. Tightening to a more restrictive mode marks the pending request obsolete and invalidates unused approval grants, so an older approval cannot authorize an edit. The restrictiveness order is `Auto < Collaborate < Supervised < Learn`.

Workflow reload treats a relaxed `interaction.mode` or the removal of a configured `consequential_actions` gate as permission expansion. It stays pending until the operator authorizes it, like the Phase 2 expansions. Narrowing changes publish without re-authorization.

### Supervised (3B)

The agent investigates and produces a plan autonomously inside a `read-only` sandbox with before/after worktree content-digest verification. Any unauthorized worktree modification during unapproved planning blocks the task instead of requesting approval. When `edit` is a configured consequential action and the worktree remained untouched, the worker closes the session, publishes a teardown receipt, and enters `AwaitingHuman` before applying edits. The journal stores an `Approval` request with the plan, summary, detail, task revision, and journal revision.

`symphony task approve ID --request-id ID --revision N` records a proof-carrying `ApprovalGrant` for the exact request, action, and revision, then requeues the task. `task reject` moves it to `Blocked` with the reason. `task respond` answers an `Input` request and appends the answer to controller feedback before requeueing.

Resolution is bound to the exact `(request_id, revision)` pair. A resolved, obsolete, superseded, or revision-mismatched replay is refused with an obsolete-request or stale-revision error and never authorizes an edit. `AwaitingHuman`, the pending request, and the receipt survive a restart. Ambiguous requirements surface as `Input` requests rather than invented answers.

### Collaborate (3C)

Ownership is explicit and durable: `agent` or `human`. `task add --owner` and `task owner` set or transfer it. A human-owned task enters `AwaitingHuman` and is excluded from agent admission. Ownership cannot transfer away from a live worker; a human-to-agent transfer requeues only when no interaction request and no pending Learn human turn exists.

`symphony task decompose ID --subtask "TITLE[:agent|human[:WORKSPACE_KEY]]"` creates child tasks linked to the parent, tagged `collaborate`, in `Collaborate` mode. Each dispatched child gets its own Git worktree, so independent subtasks can run in parallel under the shared scheduler.

The journal refuses conflicting edit ownership. A duplicate active workspace key, or a transfer while a worker is live, returns an ownership conflict rather than allowing two writers.

`symphony task message ID --text TEXT` sends a live message only to an active worker whose adapter supports it. The Codex App Server session does not, so the command is refused with an explicit unsupported error; the host never fakes delivery. With no active session it is also refused.

### Learn (3D)

Learn produces a codebase-grounded explanation, grounded file list, and progressive hints before any solution. At the end of the explanation turn the worker closes the session, records the explanation in journal Learn state, and hands the worktree to the human: `AwaitingHuman`, `owner = human`, `LearnStage::AwaitingHumanAttempt`. This state survives restart.

`symphony task learn hint` reveals the next hint only while the human turn is open; no solution is revealed, and the command refuses outside the human turn. The human edits the task worktree. `symphony task learn submit --notes TEXT` records the notes and, when the service can inspect the worktree, the attempt digest, then starts a read-only review (`read-only` sandbox plus before/after worktree content-digest guard; any unauthorized write blocks the task). After confirming the human's worktree was not modified, the worker runs the shared verification suite against the human's worktree, writes an independent review evidence record, and only records `verified_content_digest`, review feedback, and a short learning summary before entering `HumanReview` if verification passes; verification failure emits `VerificationFailed` without marking the task verified. The human's attempt is left intact. Cleanup also retains human-owned and unreviewed worktrees, so the attempt is not removed.

## Workflow, CLI, and evidence

Read `./WORKFLOW.md` or the explicit workflow path. Parse YAML front matter and a strict Liquid body. The template receives `issue` and `attempt`, null on the first attempt. Refuse an unknown variable or filter, invalid limit, unsupported adapter or configuration key, empty verification command, or ambiguous repository base. Run in the effective interaction mode; `Auto` is the default and preserves autonomous execution. Store the effective workflow digest with each attempt. Phase 2 watches the file and publishes only complete, valid candidates. An active attempt stays pinned to the snapshot authorized at dispatch. A change to the authorization boundary requires fresh operator authorization before dispatch; otherwise the last valid configuration stays active and `status` reports `last_reload_error` or `pending_reload_authorization`.

The example workflow will name the local tracker, workspace root, explicit base ref, poll interval, concurrency, retry and execution limits, Codex model and effort, and required verification commands as argv arrays. Secrets stay outside the workflow. Agent suggestions cannot change verification commands, limits, or permissions.

| CLI | Observable result |
| --- | --- |
| `symphony start [--workflow PATH]`, `symphony stop` | Foreground service; stop returns final teardown status or a bounded error. SIGINT and SIGTERM follow the same path. |
| `symphony task add [--id KEY]`, `task list`, `task show ID`, `task priority ID N` | Create tasks with optional dependencies, inspect queue and eligibility, and reprioritize pending work. |
| `symphony task cancel ID`, `task retry ID`, `task verify ID`, `task retry ID --changes TEXT`, `task done ID` | Cancel safely, recover a block, rerun checks without using Codex, request changes on a reviewed task, or accept a verified revision. For BudgetExhausted, retry requires a positive explicit extension of the exhausted resource via `--add-turns`, `--add-seconds`, or `--add-tokens` and the expected task revision. |
| `symphony status`, `symphony logs ID` | Show active agents, task, attempt, last activity, retry deadline or block reason, usage coverage, worktree, and evidence location. Status also reports the workflow digest, reload outcome and errors, pending reload authorization, and the last cleanup report. Support `--json` on task reads and status. |
| `symphony mode show [--json]`, `symphony mode set MODE [--global\|--project] [--json]` | Show global, project, and effective mode with its source, or persist a scope default. Works online, or offline under the project lock. |
| `symphony task add ... [--mode MODE] [--owner agent\|human] [--parent ID] [--workspace-key KEY]` | Create a task with a per-task mode override, explicit owner, Collaborate parent link, and optional explicit edit workspace key. |
| `symphony task mode ID MODE`, `symphony task owner ID OWNER` | Change a task's mode (immediate, or at the next safe checkpoint when live) or transfer edit ownership. Conflicting ownership is refused. |
| `symphony task approve\|reject\|respond ID --request-id ID --revision N` | Resolve one pending Supervised request bound to the exact request and journal revision; replay of an obsolete request is refused. `approve`/`reject` add `--note`/`--reason`; `respond` takes `--answer`. |
| `symphony task decompose ID --subtask "TITLE[:agent\|human[:KEY]]"...` | Create Collaborate subtasks with a parent link and independent worktrees. |
| `symphony task message ID --text TEXT` | Deliver a live session message only when the active adapter supports it; otherwise refuse explicitly. Requires a live service. |
| `symphony task learn hint ID`, `symphony task learn submit ID [--notes TEXT]` | Reveal the next progressive hint, or submit the human attempt for read-only review and a learning summary. |

While the service runs, send mutations to its private socket. When stopped, a short-lived CLI handler can acquire the same project lock to add, reprioritize, or close an already verified task. It uses the same validation and SQLite transaction as the service. If the lock is held but the socket is unavailable, return a retryable service error. Execution controls require a live scheduler. Offline reads label the last committed snapshot.

Use a unique caller-supplied task key to make `add --id KEY` replayable. An identical replay returns the task and conflicting contents return a conflict. An unkeyed add creates a new task. For existing tasks, use conditional transitions and expected revisions. A lost acknowledgement can be resolved by reading back state. Replaying an allowance extension against an old revision must never increase the budget twice. These operations need no general ledger of RPC requests and responses.

Record structured metadata with project, task, run, session, and turn IDs. Coalesce progress. Redact credentials and exclude full prompts and raw protocol frames from routine logs. Bound output and rotate logs. Retain a review record containing the pinned base, complete change inventory including untracked files, verification argv, exit status, bounded output, and the identity of the verified worktree contents. Invalidate that record if contents change before human completion.

Derive task usage from differences between cumulative thread high-water marks. Persist the high-water mark and its aggregate in one transaction. Repeated or out-of-order totals cannot double-charge. Preserve unknown usage as unknown. A reported-usage threshold can interrupt future work or a current turn after notification. It cannot enforce an exact token ceiling. Wall-time, process concurrency, and turn limits are independently enforceable.

## Growth boundary

Add another tracker by implementing the two reads and normalized eligibility. Add another agent by implementing discovery and the session contract and passing its contract tests. Register adapters in the CLI. Later modes can govern the existing transitions at dispatch, before edits, or before handoff. A later routing policy may order explicitly authorized providers using their availability. Phase 1 contains one selection rule, one operating policy, and no placeholder implementations for future integrations.

The [architecture review](PHASE-1-REVIEW.md) records the evidence behind these decisions. The [Phase 1 implementation plan](PHASE-1-PLAN.md) defines the evidence required to accept this design as working software.
