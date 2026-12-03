# Phase 1 progress

**Phase 1 complete. 25 of 25 acceptance checks closed.** All offline/fixture gates (A1–A4, B1–B4, C1–C4, D1–D4, E1–E5, F1, F3, F4) and the single authorized live subscription-backed Codex coding task (**F2**) passed and are verified below.

The [Rust specification](SPEC.md) defines behavior. The [plan](PHASE-1-PLAN.md) defines acceptance. A1 means the first checkbox in section A, A2 the second, and so on. The [review](PHASE-1-REVIEW.md) records decisions already settled. The root `SPEC.md` is the upstream reference.

| Milestone | Depends on | Checks owned | Status and evidence |
| --- | --- | --- | --- |
| A · Workflow and confinement preflight | Approval | A1–A4 | Passed. Configuration, prompt and policy fixtures plus the two macOS command paths below. |
| P-C · macOS descendant teardown experiment | Approval | Supports C2–C3 | Passed (feasibility complete; C2–C3 remain open). 45/45 macOS trials passed; see P-C evidence below. |
| P-D · Installed App Server event experiment | Approval | Supports D1–D2 and F2 | Passed (bounded startup/schema probe complete; D1–D4 and F2 remain open). Observed `thread/started` under restricted profile; see P-D evidence below. |
| B · Tracker, journal, deterministic dispatch | A | B1–B4 | Passed. Local SQLite tracker, runtime journal, deterministic scheduler, and CLI lock/socket/commands verified (22 workspace tests, clippy/check clean). |
| C · Worktrees, cancellation, recovery | A (integrated after B) | C1–C4 | Passed. Detached Git worktrees, `symphony __worker-supervisor`, Darwin `ESRCH` teardown, atomic receipts, and crash recovery verified (28 workspace tests, clippy/check clean, zero leaked processes). |
| D · Native Codex session and accounting | A (integrated after B, C) | D1–D4 | Passed. Native Codex App Server adapter, 556 payloads validated against 25 Codex 0.172.0 schemas, error classification, and durable journal usage replay verified (33 workspace tests, clippy/check clean). |
| E · CLI composition and verified review | B, C, D | E1–E5 | Passed. Real autonomous `symphony` binary wired end to end (worktrees, supervisor, Codex adapter, verification, review records, redaction/rotating logs, M1 measurements; 39 workspace tests, clippy/check clean, zero leaked processes). |
| F · Release evidence and one authorized live task | E | F1–F4 | Passed. All workspace gates (F1), operator docs & verified CLI recipe (F3), release summary (F4), and one authorized live ChatGPT-backed Codex coding task (F2) passed with zero leaked processes. |

## Starting evidence

- The architecture and review documents exist in the original project directory. At handoff they were uncommitted. The root README had existing edits. No Cargo workspace or Rust source appeared in the project. The initial Unit A delegate stopped with status `interrupted` and no pending children.
- On Darwin arm64 with Codex 0.172.0, a temporary named profile allowed workspace reads, workspace writes, and the installed Rust compiler. The verifier launcher denied sibling and synthetic credential reads, Git-pointer and control-directory writes, a loopback TCP connection, and a Unix control-socket connection. The same Unix connection succeeded outside the sandbox. This used a disposable file representing a Git pointer. Actual linked worktree metadata, non-loopback egress, inherited integrations, and model-tool behavior still require evidence. Reproduce against the implementation before closing A3.
- The installed App Server returned a ChatGPT account and eight models through private stdio. Its generated schema includes typed final-message phases, turn status, and token events. No live coding turn or descendant-teardown experiment has been completed. See the [compatibility record](COMPATIBILITY.md).

## Milestone A evidence

| Check | Result | Command and decisive evidence |
| --- | --- | --- |
| A1 | Pass | `./target/debug/symphony preflight --json` returned `config_ok` with `dispatch_enabled: false`, `provider_launched: false` and `project_mutated: false`. The example SHA-256 is `a0f260cd9b863f49612becf737f68766f54376fcc351b29488811914e4d70779`. `cargo test --locked -p symphony-cli --test preflight_cli` passed 2 tests. The CLI and core fixtures cover malformed and duplicate YAML, invalid or unsupported settings, missing model, mode selector, and unknown Liquid filters and variables, including unreachable branches. |
| A2 | Pass | `cargo test --locked -p symphony-core --test unit_a_contract` passed all 7 tests. The renderer exercised Liquid null on first attempt and positive retry numbers for the same issue with labels and nested blockers. The example CLI rendered 506 and 592 bytes for first and retry 1. Phase 1 uses a scoped subset of Liquid with explicit inputs, conditionals, loops and standard filters. |
| A3 | Pass | `python3 fixtures/macos_canary.py` exited 0. The native verifier launcher and App Server command execution passed the synthetic macOS restrictions below. |
| A4 | Pass | The `unit_a_contract` test `a4_discovery_policy_authorizes_pinned_profile_and_fails_closed` rejected an API-key account, a model outside the authorized selection and catalog, and broader or incomplete permissions. It also rejected absent or unsupported evidence. Unit D owns the actual discovery binding. |

`cargo check --locked --workspace --all-targets` and `cargo clippy --locked --workspace --all-targets -- -D warnings` both exited 0. Milestone A created no task or attempt, and made no claim or provider launch through the CLI.

### A3 macOS confinement baseline

- Run `python3 fixtures/macos_canary.py` on macOS 26.3.1 (a), build 25D771280a, Darwin arm64. Observed Codex CLI 0.172.0, Apple Git 2.50.1 (Apple Git-155) and rustc 1.100.1 (20ddd0171 2026-11-25). The synthetic repository's base is `cf652400d1d07aa89b395ddae0d7c7464d4ba374`. The fixture uses a private directory under `/Users/Shared`, a real detached linked worktree and a separate synthetic home, sibling checkout and control directory. No task, run or turn ID applies. The fixture launched zero model turns.
- **Verifier.** `codex sandbox -P symphony-worktree -C <worktree> -- <argv...>` applied the named profile to direct argv. It created a worktree file and emitted Rust metadata with the selected compiler and ran Git status. Attempts to read sibling, credential and temporary canaries, modify both temporary canaries, linked Git pointer, Git admin, common metadata and journal, connect to listening Unix and TCP sockets, bind UDP and connect to a documentation IP via TCP all received OS permission denials.
- **Worker command path.** Private `codex app-server --strict-config --listen stdio://` received `initialize`, `initialized` and buffered `command/exec` with explicit cwd, argv and timeout. The request omitted the legacy `sandboxPolicy` override so the config-selected named profile applied. The same direct argv cases yielded the same outcomes. Normal stdin EOF reaped the server with exit 0. Controlled Unix, loopback TCP and non-loopback local TCP connections succeeded outside the sandbox. The off-host TCP probe established local denial of `connect` with no application payload. UDP failed at bind. Model-issued commands and model-tool event delivery remain F2. [App Server command execution](https://learn.chatgpt.com/docs/app-server#command-execution)
- **Integration controls.** The fixture launches with an explicit environment and a dedicated Codex home. App Server `config/read` confirmed the named profile, approval `never`, login-shell disablement, shell environment inheritance `none`, and disabled plugins, apps, remote plugins and tool suggestions. `mcpServerStatus/list` returned empty. A child command could not read the synthetic ambient environment variable supplied to the server. The integration canaries place broader synthetic settings in a separate Codex home and the untrusted worktree's `.codex/config.toml`. Neither contributed settings to the observed App Server profile. The direct argv paths left the login marker absent after an ordinary login shell proved the marker works. Both ran Git with `core.hooksPath=/dev/null` and `core.fsmonitor=false`. The disabled hook reported `cannot find a hook`; the same fixture hook ran in the unsandboxed control.
- **Supported profile.** Default-deny reads, grant `:minimal`, the selected Rust distribution, Command Line Tools and the authorized Git common metadata read-only. Resolve the sole writable workspace root to the linked worktree and mark its `.git` pointer read-only. Deny `:tmpdir` and `:slash_tmp` and disable network. The initial disposable project under `/private/tmp` allowed sibling and credential reads and a control write. With the final project outside temporary roots, removing the temporary-root denials reopened the `/private/tmp` read on both paths. C must authorize the Git common directory read and keep worktree, provider home and control data outside implicit temporary roots. D must pin the effective settings and fail closed if any requirement is unsupported or unknown on its actual dispatch path. [Named permissions profiles](https://learn.chatgpt.com/docs/permissions)
- The installed experimental schema also lists `command/exec.permissionProfile`, `thread/start.permissions` and `turn/start.permissions`. This run exercised the config-selected profile on `command/exec`. D should validate the targeted worker settings against its versioned protocol, and F2 should verify their effective behavior in an authorized turn.

The fixture exercised direct Git status and Rust metadata emission. The example's Cargo verification command still needs its authorized dependency and toolchain setup when C and E wire the real verifier.

### Interfaces for B, C and D

| Consumer | Input and boundary |
| --- | --- |
| B | `symphony_core::Workflow::load(path)` produces a validated `WorkflowConfig`, prompt and `WorkflowDigest` from the exact file bytes. Take polling, tracker and limits from that startup snapshot. Convert a tracker issue to `Issue` and call `Workflow::render_prompt(&issue, attempt)`. `Attempt::First` is Liquid null. `Attempt::retry(n)` takes a positive retry number. Preserve `TaskId` and `TrackerId` separately from the display issue identifier. |
| C | Consume `WorkspaceConfig`, `BaseRef` and `VerificationConfig`. Resolve the explicit ref or full commit to a canonical commit, and own all filesystem and process validation. Preserve verification argument boundaries and apply the named profile and trusted environment to the actual argv. |
| D | Consume `CodexConfig` and produce an `Availability` snapshot from the private App Server handshake and effective policy evidence. Call `authorize_discovery(&config, &availability)` before launch. Use its `AuthorizedExecution` for the account class, model, effort and profile. Treat missing or weaker controls as unsupported. The A3 probe supplies an observed command-path baseline, and F2 supplies live model-tool evidence. |

The Cargo lockfile resolves Clap 4.6.10, serde-saphyr 2.2.0, Liquid 0.26.11 and SHA-2 0.10.9. Verification used Rust and Cargo 1.100.1.

## Milestone B evidence

| Check | Result | Command and decisive evidence |
| --- | --- | --- |
| B1 | Pass | `cargo test -p symphony-core --test unit_b_scheduling b1_` and `cargo test -p symphony-trackers --test local_tracker_contract` passed. Verified paused-clock ranking (`priority 1..=4 -> None`, `created_at` missing last, `identifier` asc), `required_labels`, adapter-only blocker semantics, `Done`-only dependency satisfaction, canceled predecessor ineligibility, and cycle/missing-dependency rejection. |
| B2 | Pass | `cargo test -p symphony-cli --test unit_b2_cli_and_journal` (5/5 stress runs passed) and `cargo test -p symphony-core --test unit_b_scheduling b2_` passed. Verified 2 concurrent CLI clients, dual `start` lock exclusion (0 workers launched by loser), shared canonical Git common-dir identity across worktrees, online/offline `--id KEY` replay & conflict, offline-add vs `start` race, stale revision rejection, `BudgetExhausted` replay protection, unique active generation index, and admission excluding `HumanReview`, `Blocked`, fenced `Blocked`, `BudgetExhausted`, `Canceled`, already-claimed, and terminal tasks. |
| B3 | Pass | `cargo test -p symphony-core --test unit_b_scheduling b3_` passed. Verified global and per-state slot saturation (3rd task waits, 0 retries), candidate-fetch/ID-refresh failures keeping active workers alive with surfaced errors, missing ID stopping worker (`Blocked`, workspace retained), and newly unroutable task stopping worker (`Queued`, workspace retained). |
| B4 | Pass | `cargo test -p symphony-core --test unit_b_scheduling b4_` passed. Verified 1 initial launch + 3 retries at exact 10s, 20s, 40s offsets, separate backoff ceiling test (`retry_max_backoff_seconds=25` -> `[0, 10, 30, 55]`), restart/poll inability to bypass cap, and 0 retries consumed on slot contention. |

Additional durability hooks verified in `unit_b_scheduling`: `c3_hook_startup_reconciliation_receipt_vs_missing_fencing` and `d4_hook_thread_usage_high_water_mark_atomic_and_restart_safe`. Full workspace verification (`cargo test --workspace` 22/22 passed, `cargo check --workspace --all-targets`, `cargo clippy --workspace --all-targets -- -D warnings`, `#![forbid(unsafe_code)]`) exited 0.

### Published interfaces from B for C, D, and E

- `symphony_core::db::ProjectDb` (serialized SQLite executor, WAL, `foreign_keys=ON`, `synchronous=FULL`, 5s busy timeout, `schema_versions`).
- `symphony_core::journal::Journal` (12-state `JournalState`, unique active generation index, `TeardownReceipt`, `record_teardown_receipt`, `reconcile_on_startup`, `record_thread_usage` atomic high-water-mark updates, `list_thread_usage`, `OperatorRetryRequest.teardown_proof_verified`).
- `symphony_core::agent` (`Agent`, `Session`, `RunContext`, `TurnInput`, `SessionEvent`, `TurnOutcome`, `FinalResult`, `AgentError`).
- `symphony_core::scheduler` (`Scheduler`, `SchedulerHandle`, `WorkerSpawner`, `WorkerLaunch`, `WorkerCommand`, `WorkerEventEnvelope`, `ProgressEvent`, `Clock`).
- `symphony_trackers::LocalTracker` and `symphony-cli` (`ProjectPaths`, `ProjectLock`, Unix control socket `ctl.sock`, `start`/`stop`/`task`/`status`/`logs`/`preflight`).

## Milestone C evidence

| Check | Result | Command and decisive evidence |
| --- | --- | --- |
| C1 | Pass | `cargo test -p symphony-core --test unit_c_worktrees` passed. Verified two detached worktrees from one temp Git repo with uncommitted main edits (distinct paths under `0o700` root, pinned `QualifiedRef` & 40-char `CommitSha`, untouched main checkout), live `codex sandbox -P symphony-worktree` denying writes to `.git` pointer, Git admin dir, and Git common dir while allowing worktree writes and `git status`, trusted controller inspection (`--git-dir`, `--work-tree`, `--no-optional-locks`, disabled hooks/fsmonitor/helpers), reopen preserving pinned base and untracked files, and rejection of traversal keys, unowned dirs, and symlink substitutions. |
| C2 | Pass | `cargo test -p symphony-cli --test unit_c_supervision_and_recovery c2_` passed (2/2). Verified cancellation across `Preparing`, `Starting`, `Running`, `Verifying`, and `RetryWait` with real `symphony __worker-supervisor` managing `SIGTERM`-ignoring child + grandchild trees (`ESRCH` group disappearance, lock release, durable receipt before completion), plus `SIGTERM` to `symphony start` producing the same confirmed teardown and clean exit 0 without converting shutdown into user cancellation. |
| C3 | Pass | `cargo test -p symphony-cli --test unit_c_supervision_and_recovery c3_` passed (2/2). Verified real `SIGKILL` of `symphony start` (before spawn, after spawn before session ID, after turn complete before commit) and separate `SIGKILL` of `symphony __worker-supervisor` (while descendants alive and after reap before receipt). Confirmed no overlapping generations, no signals to unrelated/journal PIDs, retained evidence, and side-by-side comparison: free lock + valid receipt (auto-recovery) vs free lock + missing/stale receipt (fenced `Blocked`) vs held lock (`Recovering`). |
| C4 | Pass | `cargo test -p symphony-cli --test unit_c_supervision_and_recovery c4_` passed. Raced cancellation against turn completion/verification pass and due `RetryWait` expiry; repeated cancellation (`AlreadyCanceled`) and restarted `symphony start` twice, confirming tasks remain `Canceled` with zero extra workers and preserved worktrees/untracked files. |

Full workspace verification (`cargo test --workspace` 28/28 passed, `cargo check --workspace --all-targets`, `cargo clippy --workspace --all-targets -- -D warnings`, `#![forbid(unsafe_code)]`, zero leaked processes) exited 0.

### Published interfaces from C for E

- `symphony_core::worktree`: `validate_task_key`, `WorktreeManager` (`resolve_base_ref`, `prepare_worktree`, `revalidate_worktree`, `inspect_worktree` with `content_digest`), `WorktreeRecord::{to_identity_string, from_identity_string}`, `WorktreeConfinementConfig`, `build_confined_sandbox_command`, `trusted_minimal_env`.
- `symphony_core::supervisor`: `run_supervisor_from_stdio` (wired to hidden `symphony __worker-supervisor`), `SupervisorProcess::spawn`, `WorktreeExecutionLock`, `TeardownReceiptDocument`, `write_teardown_receipt_durable`, `read_and_verify_teardown_receipt`, `probe_process_group` (Darwin `ESRCH`-only), `RecoveryPaths`, `reconcile_startup_from_disk`.
- `symphony_core::journal` / `scheduler`: `Journal::record_worktree_registration`, `Journal::reconcile_on_startup_with_locked`, `Scheduler::with_recovery_paths`.

## Milestone D evidence

| Check | Result | Command and decisive evidence |
| --- | --- | --- |
| D1 | Pass | `cargo test -p symphony-agents --test codex_contract d1_` passed. Verified private stdio startup, paginated discovery (`account/read`, `model/list`, `config/read`, `mcpServerStatus/list`), canonical executable read access, `thread/start` + `thread/started` correlation in both frame orders, same-thread continuation, and bounded EOF teardown. Validated 556 wire payloads against 25 Codex 0.172.0 schemas (`codex app-server generate-json-schema`). |
| D2 | Pass | `cargo test -p symphony-agents --test codex_contract d2_` passed. Verified denial of approval and user-input server requests with typed operator blocks, exact turn interruption in both reply orders, and acceptance ONLY of a matching unique `final_answer` after successful `turn/completed` (including `itemsView: "notLoaded"`). Malformed/absent/ambiguous final output consumed one turn and scheduled a 10-second retry. |
| D3 | Pass | `cargo test -p symphony-agents --test codex_contract d3_` passed (2/2). Verified chunked partial lines, oversized frames, malformed JSON, wrong IDs, hung handshake timeout + reap, EOF, crash, disconnect, delayed completion, auth failure, unsupported model/effort, sandbox-helper `-32603` failure, and rate limiting (`reset_at`), exercising retry, cooldown, provider suspension, and task blocking through the real scheduler. |
| D4 | Pass | `cargo test -p symphony-agents --test codex_contract d4_` passed. Replayed cumulative totals `100, 100, 90, 140` through B's real SQLite `Journal::record_thread_usage` -> persisted `140` across DB reopen and duplicate delivery; second thread `10` -> aggregate `150`; verified unknown usage preservation, reset ambiguity detection, and single-event advisory budget crossing (`125`). |

Full workspace verification (`cargo test --workspace` 33/33 passed, `cargo check --workspace --all-targets`, `cargo clippy --workspace --all-targets -- -D warnings`, `#![forbid(unsafe_code)]`) exited 0. No live model turns ran; F2 remains open for private-home ChatGPT credentials and real turn/usage/confinement behavior.

### Published interfaces from D for E

- `symphony_agents::codex::CodexAgent` (`CodexAgent::new(config, auth_file)`, `with_worktree(manager, record)`, `with_rpc_timeout(duration)`) implementing `symphony_core::agent::{Agent, Session}`.
- `symphony_agents::codex::record_usage` persisting `UsageUpdated` events via `Journal::record_thread_usage` and returning `UsageCoverage` for advisory budget checks.
- Adapter reaps its direct child; E owns process-group supervision (`symphony __worker-supervisor`) and durable teardown receipts.

## Milestone E evidence

| Check | Result | Command and decisive evidence |
| --- | --- | --- |
| E1 | Pass (fixture) | `cargo test -p symphony-cli --test unit_e_end_to_end e1_` passed. Disposable Git repo + real `symphony start`; `T1` wrote untracked `deliverable-1.txt`, passed verifier, reached `HumanReview` with `worktree_path`, `evidence_path`, `pinned_base_commit`, `untracked_files`, `change_inventory`, and matching `worktree_content_digest`. Dependent `T2` stayed `Queued` (`0` sessions) until `task done T1`, then dispatched and reached verified `HumanReview`. |
| E2 | Pass (fixture) | `cargo test -p symphony-cli --test unit_e_end_to_end e2_` passed. Verifier failed first (exit `42`, exact argv + redacted output passed via `Controller feedback:` outside Liquid template), then passed on retry; repeatable failure reached `Blocked` (`failure_count == 2`); post-review worktree edit caused `task done` refusal (`worktree_changed`); failing/passing `task verify` ran with `0` Codex launches; `task retry --changes` requeued with feedback and `task done` succeeded on freshly verified revision. |
| E3 | Pass (fixture) | `cargo test -p symphony-cli --test unit_e_end_to_end e3_` passed. With `max_turns: 2` and `max_task_turns: 4`, turns 1–2 reused one `thread_id`, clean teardown scheduled 1s `RetryWait` recheck (`failure_count == 0`), turns 3–4 hit `BudgetExhausted` at 4 turns; `task retry --add-turns 2 --expected-revision R` applied once and rejected exact replay; silent provider triggered inactivity stall -> `RetryWait`; flooded `OutputDelta` progress did not block `task cancel`. |
| E4 | Pass (fixture) | `cargo test -p symphony-cli --test unit_e_end_to_end e4_` passed. Exercised `start`, `stop`, `task add|list|show|priority|cancel|retry|verify|done`, `status`, and `logs` with `--json`; verified offline `snapshot_mode: "offline_last_committed_snapshot"`, distinct unknown usage (`has_unknown_usage: true`), visible rate-limit cooldown (`health: "rate_limited"`), and redaction of synthetic credentials (`sk-proj-...`, `Bearer ...`, `ghp_...`, `OPENAI_API_KEY=...`) plus prompt exclusion across logs/evidence. |
| E5 | Pass (fixture, standalone M1) | `cargo test -p symphony-cli --test unit_e5_resources -- --test-threads=1 --nocapture` passed in 19.60s. Idle poll #2 (first post-startup): `cpu=1.1%`, `rss_kib=18816`, `open_fds=15`, `children=0`. Idle poll #11 (+10 polls): `cpu=0.7%`, `rss_kib=19008`, `open_fds=15`, `children=0`. Post 20 simulated task cycles: `cpu=2.4%`, `rss_kib=21552`, `open_fds=15`, `children=0`, `active_workers=0`, `log_files=1`, `log_total_bytes=31606` (rotation ceiling 4 × 64 KiB = 256 KiB). |

Full workspace verification (`cargo test --workspace` 39/39 passed, `cargo check --workspace --all-targets`, `cargo clippy --workspace --all-targets -- -D warnings`, `#![forbid(unsafe_code)]`, zero leaked processes) exited 0.

## Milestone F evidence

| Check | Result | Command and decisive evidence |
| --- | --- | --- |
| F1 | Pass | `cargo fmt --all -- --check`, `cargo check --workspace --all-targets`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace` (**39 passed; 0 failed**), and `cargo build --workspace` all exited 0 with `#![forbid(unsafe_code)]` across all four crate roots and all contract fixtures preserved. |
| F2 | **Pass (live)** | Authorized live subscription-backed coding task ran through `symphony 0.1.0` + `codex-cli 0.172.0` (`gpt-6.2-sol`, `effort: medium`, `account_class: chatgpt`, `profile: symphony-worktree`, `approval_policy: never`, 1 worker, max 4 turns, 180s timeout) in a disposable non-client repo (`/Users/Shared/sym-f2-live.kXzvJ7`, base commit `181b11c1659e4292daad0b844472a3aa66ef3bad`, workflow digest `2436fa1edbd3da9c303cc709aefd52e90ab0946367f3cd2987af1a2afd12ec97`). Task `SYM-1` (`task-6d99ab47-f642-444d-93a6-5b3aa552316a`, gen `1`, thread `01a23d77-2cf6-7d93-8262-aaa60f487a90`, turn `01a23d77-2d6f-7583-bd4f-4d5396768e5c`) fixed `calc.py` (`1 insertion(+), 2 deletions(-)`), returned a valid structured `final_answer`, passed supervised verification (`exit_status: 0`, `66 ms`, digest `076e01efcf5eb469a68f9df3b02caadd45350a23b753ef2c10c1e0a05a650aa2`), reported real token usage (`known_input_tokens: 81807`, `known_output_tokens: 375`, `known_total_tokens: 82182`, `has_unknown_usage: false`), reached `HumanReview` in `23s` (`active_execution_ms: 22743`, `1` turn, `0` failures), transitioned to `Done` via `task done`, stopped cleanly (`unconfirmed_workers: []`), and left zero leaked processes. No credentials or raw account payloads were logged. Note: live `turn/interrupt` did not occur during this single-turn passing run (covered by scripted D2/C2/E3 fixtures). |
| F3 | Pass | Updated `README.md` against the verified `symphony` binary (`--help` checked per subcommand) covering installation, CLI usage, Phase 1 deviations from upstream §18.1, tracker/agent adapter registration & contract tests, macOS confinement/teardown limits, and upstream attribution (`be10a1b79df723d6d7612b5651c8522704dafb2e`, `docs/UPSTREAM-SPEC.md`, `docs/upstream/LICENSE`, `docs/upstream/NOTICE`, archived `docs/upstream/README-ELIXIR.md`). Published and executed `./fixtures/verify_cli_recipe.sh` -> `RECIPE OK` with zero leaked processes. |
| F4 | Pass | Release evidence, documented §18.1 deviations (startup snapshot only, no hooks/hook timeouts, pinned argv `codex.command`, no dollar-var resolution, retained terminal workspaces, persisted operator blocks, no HTTP/web dashboard, single Phase 1 provider/tracker/mode), M1 resource measurements (idle poll #2 -> #11: `1.1% -> 0.7%` CPU, `18816 -> 19008` KiB RSS, `15 -> 15` FDs, `0` children; post-20-cycles: `31,606` B logs within 256 KiB cap, `0` active workers), and remaining F2 live-verification requirements recorded above. |

## P-C feasibility evidence (for Milestone C)

- Source report: `/private/tmp/symphony-PC.oUrSbY09/P-C-EVIDENCE.md` (backup in coordinator scratch).
- All 45 measured macOS trials (Darwin arm64, 5 rounds × 9 cases) passed. Cooperative cancellation completed in median 25.35 ms; TERM-ignoring child/grandchild, leader-first exit, and controller SIGTERM/SIGKILL (via supervisor stdin EOF) completed in median 261–263 ms (with 250 ms grace before group SIGKILL).
- Supervisor SIGKILL freed the execution lock in 6.62–7.20 ms even with both descendants alive (non-zombies, PPID 1, original PGID), and also when killed after reap before receipt publication.
- **Mandatory rules for C:**
  1. Hold the execution lock across grace period, group SIGKILL escalation, direct-child reap, group disappearance confirmation, and durable generation-scoped teardown receipt write (temp file -> fsync -> atomic rename -> dir fsync) before releasing the lock.
  2. On Darwin, `kill(-pgid, 0)` can return `EPERM` during group-disappearance checks; treat `EPERM` as unconfirmed and require `ESRCH` for group absence.
  3. On restart, fence any potentially launched generation whose receipt is missing, stale, or incomplete even when the lock is free. Never signal a PID recovered from the journal.

## P-D feasibility evidence (for Milestone D and F2)

- Source report: `/private/var/folders/zv/v30trlc10133kltlk95097h00000gn/T/symphony-pd-evidence.vLhqIiTi/P-D-EVIDENCE.md` (backup in coordinator scratch).
- Private `codex app-server --strict-config --listen stdio://` (Codex 0.172.0) emitted `thread/started` after restricted, ephemeral `thread/start` (`cwd`, `ephemeral: true`, `approvalPolicy: "never"`) with no `turn/start` or live inference.
- **Critical sandbox-helper fix for D:** Launching `/opt/homebrew/bin/codex` (symlink) without a read allowance for the canonical executable failed with `-32603` (`sandbox-exec: execvp() failed: Operation not permitted`). Launching the canonical executable (`/opt/homebrew/Caskroom/codex/0.172.0/bin/codex`) and granting it `"read"` in `permissions.symphony-worktree.filesystem` resolved the failure.
- Observed startup frames: `initialize` (id 0) -> result -> `initialized` -> optional interleaved `remoteControl/status/changed` -> `thread/start` (id 1) -> result -> `thread/started` (order not guaranteed). Closing stdin produced stdout EOF and exit 0 cleanly.
- Capture points for D1–D4: `turn/start` with `outputSchema` (reserve task turn before send); `item/completed` buffering ONLY `agentMessage` with `phase: "final_answer"` (ignoring commentary/partial/null/deltas); `turn/completed` matching active thread/turn (`completed`, `interrupted`, `failed`, `inProgress`, including `itemsView: "notLoaded"`); `turn/interrupt` reply separate from `turn/completed` `interrupted`; `thread/tokenUsage/updated` cumulative high-water mark accounting. Live model-turn event delivery remains F2.

## Fresh-thread handoff

Read your launch prompt, your row, and only the specification sections it names. Inspect `git status --short` before editing. Follow the project's AGENTS rules and the installed T3 Pstack workflow. Preserve existing edits. Worktree creation, when appropriate, belongs to T3. Never commit, push, stash, reset, or checkout. Product workers must remain independent of T3.

Return the check IDs individually, pass/open status, exact command, decisive output, changed files, and any remaining blocker. A fixture pass cannot close a live-provider check. Retain large evidence in its owning thread. Update only this ledger. During parallel work, each thread returns its result; the designated integration owner updates the shared ledger serially. Mark a milestone complete only when all its owned checks pass.
