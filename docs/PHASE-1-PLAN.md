# Phase 1 implementation and acceptance plan

**Units A through F are approved.** The target is one Rust CLI, one local tracker, and one autonomous Codex worker by default. The [proposed specification](SPEC.md) defines the contracts. The [compatibility record](COMPATIBILITY.md) documents the machine used for discovery. Use the [progress record](PHASE-1-PROGRESS.md) for current acceptance status and fresh-thread handoffs.

## Delivery order

| Unit | Requires | Owned files during implementation | Result |
| --- | --- | --- | --- |
| A. Workflow and safety preflight | Design approval | Cargo workspace, core config and domain, CLI preflight, example `WORKFLOW.md` | Operator can validate the exact workflow and confinement profile before submitting work. |
| B. Local queue and scheduler | A | Core scheduler and journal, local tracker, CLI service and task commands | Real CLI can schedule local tasks against a test-only worker. |
| C. Worktrees and child supervision | A | Core workspace and process management, private CLI worker entry point | A disposable Git task has an isolated worktree and a bounded worker lifetime. |
| D. Codex protocol | A | Agent adapter, protocol fixtures and adapter contract tests | A scripted App Server can drive the real adapter through multiple turns. |
| E. Autonomous handoff and controls | B, C, D | CLI composition, verification, controls, status and logs | A local task can reach verified human review through the real executable. |
| F. Acceptance and operator documentation | E | Integration fixtures, README, example workflow, adapter instructions and verification recipe | Reproducible offline evidence and, when authorized, one real-provider result. |

B, C, and D can proceed independently after A. Each unit must pass its own gate before a dependent unit starts. These are units of work, without a requirement to create branches, commits, or PRs. Changes to the operator-facing workflow, CLI, or permission model are review points.

### A. Validate configuration and access

- [ ] Parse the example through the actual CLI. Reject malformed YAML, duplicate or invalid configured values, unknown filters and variables, missing model, a mode selector, and unsupported profile settings. Report the field or template error before any claim.
- [ ] Exercise first-run and retry prompts with the same issue, including nested labels and blockers. Confirm retry numbers at the renderer boundary. Unit D verifies actual same-thread continuation.
- [ ] Use a disposable macOS project and synthetic canaries. Prove permitted worktree writes and required toolchain reads. Prove denial of reads of a sibling checkout and credential canary, writes to Git metadata and control state, local socket access, and outbound connections in worker commands and verification. Check for inherited MCP, plugin, login-shell, and Git-hook escape paths through supported configuration. Use test data only.
- [ ] Test policy decisions using discovery fixtures for an API-key account, a non-allowlisted model, and a broader profile. Each must fail preflight. Unit D binds these checks to the actual metadata handshake. If safe worker reads cannot be expressed on the installed version, record the unsupported profile and stop real-agent dispatch.

### B. Prove deterministic scheduling

- [ ] Use a paused Tokio clock and scripted tracker inputs. Insert tasks out of order. Verify exact dispatch order by priority, creation time, and identifier, including missing values. Check required labels, dependency completion, cancellation of a dependency, and cycle rejection. Use a tracker fixture with advisory blocker metadata and confirmed dispatchability. Only the adapter interprets blocker semantics.
- [ ] Drive two concurrent CLI clients and two service starts against one project. All acknowledged mutations survive a restart. Each eligible task has at most one active generation. The losing service launches zero workers. Replay keyed adds online and offline, race an offline add with start, and send stale revisions. Admit one queued control task alongside Open tracker tasks held in HumanReview, Blocked, BudgetExhausted, and Canceled journal fixtures. Only the queued control may start. Also exclude already claimed tasks and terminal tracker states.
- [ ] Saturate global and per-state slots. Starting a third eligible task must wait for capacity. Inject candidate-fetch and ID-refresh failures, a missing ID, and an unroutable task. Verify which workers continue, which stop, and what the operator sees.
- [ ] Fail a worker repeatedly. With the proposed defaults, observe one initial launch plus at most three failure retries after 10, 20, and 40 seconds. Test the configured backoff ceiling separately. Repeated polls and service restart cannot bypass the cap. Slot contention consumes zero retries.

### C. Prove worktree and process ownership

- [ ] Run two tasks from one temporary Git repository with an uncommitted edit in the main checkout. Verify distinct paths, the exact pinned base, and an untouched main checkout. Verify the worktree pointer and Git admin directory are read-only under the required profile. Exercise trusted controller status and diff collection both before and after the worker runs. Reopen a task and verify its untracked file survives. Reject a traversal identifier as a path component, a symlink substitution, and a pre-existing unowned directory.
- [ ] Exercise cancellation while preparing, starting, running, verifying, and waiting to retry. Include a fixture child and grandchild that ignore graceful termination. Check process disappearance and the execution lock before reporting teardown complete. Observe the same outcome on SIGTERM to the service.
- [ ] Kill the controller just before spawn, after spawn before session ID persistence, and after a turn completes before its outcome commits. Kill a supervisor separately. On restart, inspect the real process tree and journal. Require no overlapping generation, no signals to an unrelated PID, retained evidence, and a visible block for ambiguous ownership. Compare a free lock with a valid teardown receipt against a free lock with a missing or stale receipt. Only the former permits automatic recovery.
- [ ] Race cancellation with turn completion and retry expiry. Repeat cancellation and restart twice. A canceled task must remain canceled, with no extra worker or worktree deletion.

### D. Prove the adapter without consuming a subscription

- [ ] Run a scripted stdio executable through the native process boundary. Assert startup order, negotiated account/model, validated cwd, explicit permission policy, request IDs, thread and turn correlation, short continuation on the same thread, and bounded teardown. Compare used payloads against Codex 0.172.0 generated schemas.
- [ ] Interleave output, tool notifications, an approval request, and a final result. Interrupt the correct turn. Deny unsupported requests and expose operator blocks. Use final, partial, and commentary items followed by completed, failed, or interrupted turns with an unloaded items view. Only a matching final answer and successful completion may request verification. One malformed final consumes a turn and enters failure backoff.
- [ ] Inject partial lines, oversized frames, malformed JSON, a hung handshake, EOF, child crash, delayed completion, authentication failure, unsupported model, transient disconnect, and rate limiting. Assert the specific retry, cooldown, or halt decision.
- [ ] Replay cumulative totals 100, 100, 90, 140 on one thread. Expect 140, including after process restart and duplicate delivery. A new thread reporting 10 brings the aggregate to 150. Check missing usage, reset ambiguity, and an advisory budget crossed by one event.

### E. Drive the actual CLI end to end

- [ ] Start in a disposable repo with an approved local test workflow. Add two tasks with a dependency. Have the scripted agent write a file and request review. Require the configured verifier to pass and `task show --json` to identify the worktree, diff inventory, and evidence. The dependent task must remain idle until the operator marks the first one done.
- [ ] Make verification fail, then succeed after a correction. Check the exact failing command and exit status. A repeatable verifier failure consumes failure retries and reaches Blocked. Confirm the next attempt receives bounded verifier feedback outside the Liquid template. Modify reviewed contents, confirm `task done` refuses, and run `task verify` without starting Codex. Exercise both explicit changes requested and acceptance of a freshly verified revision.
- [ ] Complete a turn while work remains active. Confirm same-session continuation, a one-second recheck with two turns per session and four per task, and task-wide exhaustion at four. A due recheck consumes no failure retry. Extend a depleted allowance at its expected revision and replay that request. Only one extension may apply. Silence the provider to trigger a stall. Flood progress output and confirm cancellation still takes effect.
- [ ] Exercise `start`, `stop`, add/list/show/priority/cancel/retry/verify/done, status, and logs through the binary. Verify machine-readable records, offline status, distinct unknown usage, a visible cooldown, and redaction of synthetic credentials.
- [ ] Record idle service CPU, RSS, file descriptors, and child count on this M1 over ten idle polls. Compare the first and last samples after startup. Accept zero agent processes and zero accumulating per-poll file descriptors. Run twenty simulated task cycles. Confirm bounded log retention and worker count returns to zero. Record CPU and RSS as measurements before setting regression thresholds.

### F. Close the gate

- [ ] Run focused tests for each changed crate and fix failures. Run `cargo check --workspace --all-targets` and `cargo clippy --workspace --all-targets -- -D warnings`. The runner records `cargo fmt --all -- --check`, `cargo test --workspace`, and `cargo build --workspace`. Use a failing behavior test first where practical. Keep the executable contract fixtures for future adapters.
- [ ] After simulated gates pass, obtain authorization for one live subscription-backed coding task in a disposable, non-client repository. Run through the same CLI with one approved model, one worker, and a small time and turn allowance. Capture the real diff, verifier exit status, reported usage or explicit absence, handoff state, and child teardown. If authorization, permissions, or entitlement prevent the run, report the exact unverified capability and leave the live gate open.
- [ ] Update README installation and usage against the verified executable. Keep upstream attribution. Document how to register an adapter, its required contract tests, and platform limits. Publish one executable CLI verification recipe. If packaged as a project skill, point it to that same recipe. Skill packaging and ongoing maintenance are optional.
- [ ] Present the evidence, deviations, resource measurements, and unresolved failures. Stop before additional providers, operating modes, trackers, hooks, dashboards, or unattended cleanup.

## Evidence to retain

Apply **Build the Lever** to nontrivial verification. Prove one case, then capture it in the smallest repeatable command, fixture, or test that another engineer can run. Reuse existing fixtures first. For example, extend Unit D’s scripted App Server to emit a duplicate usage event, then rerun the same check after restart to verify the total is charged once. Record the command and expected result with its acceptance check.

For each acceptance run, record the CLI and provider versions, workflow digest, fixture base commit, task and run IDs, final status JSON, expected and actual launch counts, verifier output, change inventory, and process teardown result. Keep temporary credentials and raw account responses out of reports. Deterministic contract tests and a real subscription-backed coding turn establish different claims. Label each result with its source.
