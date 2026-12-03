# Independent review of the Phase 1 design

**Decision.** Keep one scheduler, one SQLite database, and one private worker supervisor per active attempt. Remove the general RPC replay ledger and the single-value mode selector. The supervisor earns its place by giving cancellation and controller death a common teardown path. Its guarantees still need testing on macOS.

The review covered the proposed [architecture](SPEC.md) and [acceptance plan](PHASE-1-PLAN.md). The reviewed spec had SHA-256 `323013a199bf6f644b4cd0fef57451a07b6e3863bea606fa0a7a1180a1020bcb`. The reviewed plan had SHA-256 `fca9a13e1a972fc642a25cdbe402cbc59c7aea7c2428b1b5c382287f3b14d035`.

Two independent reviewers completed the work: [Review Symphony with Opus via Antigravity](t3-thread://v2/98476361-3d34-42fb-91b0-c1366d4894a2/thread:delegated-task:command%3Amcp%3A2ed94be0-6802-43da-a76c-82bf773647c3%3Adelegate-task%3Asymphony-interrogate-opus-ag-fallback-01) used Claude Opus 5.5 High. [Audit Symphony design and acceptance criteria](t3-thread://v2/98476361-3d34-42fb-91b0-c1366d4894a2/thread:delegated-task:command%3Amcp%3A2ed94be0-6802-43da-a76c-82bf773647c3%3Adelegate-task%3Asymphony-interrogate-neon-phase1-01) used Gemini 4 Neon Medium. The initial native Claude attempt hit its weekly limit before producing findings. The parent reran the checks against frozen copies, generated schemas, and local Rust documentation. The lifecycle scripts model the written rules. They do not execute a Symphony implementation.

## Findings and dispositions

| Finding | Observed evidence | Change to the plan |
| --- | --- | --- |
| Halted work could reenter dispatch. Opus | The literal admission predicate selected T1 through T5. Checking the journal admitted only queued T5. | Define local tracker states. Admit only unclaimed Queued or the matching due retry. Check revision, reservation, and eligibility before launch. |
| The continuation retry lacked a trigger. Gemini | The reachability model returned `1s_continuation_recheck_reachable: False`. The only specified turn cap stopped the entire task. | Separate upstream’s per-session cap from the durable task cap. Test a two-turn session and a four-turn task. |
| Review and verification paths lacked exits. Both | The transition table omitted the agent’s blocked result. It gave failed verification no exact destination or counter. The review state had only a completion row. | Specify teardown, RetryWait, retry charges, runtime feedback, re-verification, changes requested, and revision-checked allowance extensions. Keep the strict Liquid variables unchanged. |
| Crash recovery lacked positive teardown evidence. Gemini | A clean exit and abrupt supervisor death both modeled `Running` with a free worktree lock. | Write a durable generation-specific teardown receipt after confirming child termination. Fence uncertain work. Test stale and missing receipts. |
| The Git boundary ended too early. Both | A real linked worktree had an owner-writable `.git` pointer into the common Git directory. The generated workspace-write policy listed no read restriction field. | Protect the pointer and metadata. Pin controller Git paths and configuration for every inspection. Validate a named permission profile separately for App Server and the verifier. |
| Completion could arrive without the final message payload. Gemini | Codex 0.172.0 lists `notLoaded`, `summary`, and `full` item views, plus commentary, partial, and final message phases. | Correlate a completed final item with successful turn completion. Test unloaded item views and malformed or absent final messages. Pin the approval policy to a supported value. |
| Core eligibility repeated tracker logic. Gemini | The proposal assigned dependency semantics to the tracker and also required the scheduler to check satisfied dependencies. Upstream §11 confines provider-specific blocker rules to adapters. | The adapter computes dispatchability. The scheduler checks that result, lifecycle, labels, reservations, and capacity. |
| The control protocol was larger than the local workflow required. Both | Every mutation required a live socket. The CLI provided no stable caller key for replaying an add after a lost acknowledgement. | Reuse the project lock for offline tracker edits. Use keyed adds and conditional revisions. Remove the generic request/result ledger. Keep live execution controls with the scheduler. |
| Stable Rust process ownership needed a concrete path. Opus | Installed std documentation marks process-group creation and file locking stable, and its group-signaling convenience methods nightly-only. | Use stable process-group creation, safe group signaling via `nix`, and supervisor stdin as the lifetime pipe. Keep workspace Rust free of unsafe code. |
| Phase 1 boundaries were underspecified. Opus | Upstream §18.1 requires reload, hooks, hook timeouts, configurable launch command, path/config resolution, and terminal cleanup. The proposal left some deviations implicit. One accepted mode had no behavior choice. | List each deviation. Use autonomous operation without a mode selector. Keep the required compatibility matrix. Make verification-skill packaging optional. |

## Reproducing the evidence

Run the following in each reviewer's frozen review directory. The linked threads contain the full commands and outputs. The paths below identify the files relative to each reviewer’s directory.

| Reviewer | Command | Decisive output |
| --- | --- | --- |
| Opus | `python3 repro/eligibility_model.py` | Literal predicate admitted five tasks. Journal-aware predicate admitted T5. |
| Opus | `python3 repro/transitions_model.py` | No literal matching event for `blocked`. The script also flagged `continue`, which prose already covered. |
| Opus | `cat repro/gitmodel/wt-T1/.git` and `ls -l repro/gitmodel/wt-T1/.git` | A regular file with owner write permission pointed into the source repository's worktree admin directory. |
| Opus | `python3 repro/std_api_check.py` | `send_process_group_signal nightly-only`; `process_group stable since 1.64.0`; `lock stable since 1.89.0`. |
| Opus | `sed -n '2212,2231p' SPEC.md` and `sed -n '99,110p' docs/SPEC.md` | Upstream requirements, single accepted mode, socket-only mutations, and no allowance extension control. |
| Opus | `python3 repro/numeric_model.py` | Backoff 10, 20, 40 seconds. Usage 140 on thread A and 150 across A and B. |
| Gemini | `python3 repro/check_continuation_reachability.py` | No path to a one-second continuation retry in the modeled transitions. |
| Gemini | `python3 repro/check_verification_loop.py` | Its example template rejected `verification_failure`. That example introduced a variable. The actual finding was the unspecified channel for feedback. |
| Gemini | `python3 repro/check_crash_recovery_ambiguity.py` | `Observations indistinguishable: True`. |
| Gemini | `sed -n '12p;51p;63p;103,110p' review_snapshot/docs/SPEC.md` and `sed -n '1243,1244p' review_snapshot/SPEC.md` | Duplicate dependency ownership and socket-only mutation policy. |

The schema checks read `definitions.SandboxPolicy` in `TurnStartParams.json`, `definitions.TurnItemsView` in `TurnCompletedNotification.json`, `definitions.MessagePhase` in `ItemCompletedNotification.json`, and `definitions.AskForApproval` in `ThreadStartParams.json`. Generate them with `codex app-server generate-json-schema --out <temporary-directory>` and inspect its `v2` directory.

## Dropped and unresolved claims

Gemini dropped three preliminary concerns: a supposed need for unsafe Rust, missing token-reset coverage, and omission of already-deferred features. Opus dropped six: removing the supervisor, resumed-counter undercount as a newly discovered gap, credential exposure as an observed result, actual Codex descendant grouping, socket permissions, and the default retry schedule never reaching the configurable cap. The parent kept the verification-feedback ambiguity and discarded the claim that strict Liquid itself caused a failure. The token-reset case remains an implementation test.

The compatibility matrix was explicitly requested. Its length does not establish runtime scope creep. The available evidence also does not establish that a free lock proves teardown, that every terminal state needs an exit, or that the named Codex permission profile enforces confinement throughout a real turn.

The remaining gates are platform enforcement, actual descendant teardown, availability of final-message and usage events under the authorized account, and measured idle and active resource use. All product acceptance checks remain open.
