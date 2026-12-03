# Phase 1 thread launch packet

**Launch A first.** P-C and P-D can run immediately in separate scratch directories. Their findings inform C and D without changing the approved design. Queue them if resource usage on the M1 makes concurrent probes unrepresentative. Run the resource measurements in E alone.

After A passes, B, C, and D may develop against the same accepted A baseline in isolated T3 worktrees. B owns the durable journal. C needs B's real journal and control path to close its restart and cancellation checks. D needs B's journal to close durable usage replay. E integrates the three verified components. F collects release evidence and runs the single authorized real task after simulated gates pass.

**Shared-files rule.** A owns the initial workspace manifest, lockfile, core types, configuration, and CLI entry point. B owns tracker storage, migrations, the scheduler, and queue/service commands. C owns worktree management and process supervision. D owns the agent adapter and its protocol fixtures. E owns final composition and public CLI verification. F owns operator docs and the release evidence. Capability owners can add package manifests and module registrations inside an isolated copy. In the shared project, only the current integration owner applies manifest, lockfile, module-export, CLI registration, and ledger edits. Apply B, then C, then D for integration. Hand integration ownership to the next unit only after the previous writer stops.

Start each fresh thread with the project's [AGENTS.md](../AGENTS.md). The instructions, approved docs, and prerequisite changes may be uncommitted. When supplying a baseline to an isolated worktree, copy the current root `AGENTS.md` with the required inputs and verify it matches the original. Transfer only reviewed, scoped file changes back to the shared project. Rerun the affected checks there. If the common baseline cannot be shared reliably, use separate fresh threads sequentially in the original checkout. Overlapping writers in that checkout are unnecessary.

The model below is the **main-thread** recommendation. Keep Pstack's configured implementation and verification roles. The feature role currently selects Antigravity Gemini 4 Neon Medium. Use the existing model-sheet fallback on an actual provider limit. Each block is a standalone launch prompt.

### A · Workflow and macOS confinement

Main thread: Codex GPT-6.2 Astra High. The permission decision gates all dispatch.

```text
Implement approved Symphony milestone A only. Read docs/PHASE-1-PROGRESS.md, docs/PHASE-1-PLAN.md section A, and docs/SPEC.md sections “Process and crate boundaries”, “Worktrees, child ownership, and trust”, and the workflow paragraph under “Workflow, CLI, and evidence”. Inspect current files before scaffolding. Use T3 Pstack Feature. Own workspace setup, core configuration/domain inputs, CLI preflight, WORKFLOW.md, and focused fixtures. Implement A1 parser/CLI rejection, A2 strict first/retry rendering, A3 actual macOS confinement, and A4 auth/model/profile policy fixtures. Start by reproducing the partial canary evidence on both execution paths. Exercise the real native sandbox launcher and a documented App Server command-execution path using harmless commands without inference. Record exactly what each path proves; real model-tool event delivery remains F2. Fail closed for unsupported permissions. Use synthetic fixtures, no coding turn or global configuration edits. Publish the exact baseline and interfaces B/C/D can consume. Report A1–A4 separately in the progress ledger.
```

### P-C · Descendant teardown feasibility

Main thread: Codex GPT-6.2 Astra High. macOS process ownership is the main uncertainty.

```text
Run a disposable macOS feasibility experiment for Symphony C2 and C3. Read docs/PHASE-1-PROGRESS.md, the supervisor paragraph of docs/SPEC.md under “Worktrees, child ownership, and trust”, and C2–C3 in docs/PHASE-1-PLAN.md. Use T3 Pstack's Prototype workflow. Own a private scratch directory only. With harmless child/grandchild fixtures, compare graceful cancellation, controller death, and supervisor death. Observe child liveness, execution lock, and generation receipt independently. Use deadlines and reap every fixture you own. Return reproducible commands, elapsed teardown, and which outcomes require fencing. Send evidence to C. Leave product files and acceptance statuses untouched.
```

### P-D · Installed Codex event feasibility

Main thread: Codex GPT-6.2 Sol Medium. This is a bounded protocol investigation.

```text
Investigate actual event delivery from the installed Codex App Server for Symphony. Read docs/PHASE-1-PROGRESS.md, the Codex rows of docs/COMPATIBILITY.md, the TurnInput/TurnOutcome contract in docs/SPEC.md, and D1–D2 plus F2 in docs/PHASE-1-PLAN.md. Use Pstack Investigation in a private temporary directory. Reuse existing version, account, and schema evidence. Through a private stdio instance, try an ephemeral thread/start in the disposable cwd under the restricted profile and observe thread/started, if supported, without sending turn/start. Record the exact event, request correlation, and teardown. Separate observed notifications, schema-only claims, and events requiring a live turn. Give D a minimal sanitized transcript or a specific unsupported outcome. Define the capture points for final item, completion, interruption, and usage. The first real coding turn belongs to F2 after simulated checks and task-specific authorization. No source edits, shared daemon attachment, credential dumps, or extra live tasks.
```

### B · Local tracker, SQLite journal, and scheduling

Main thread: Codex GPT-6.2 Astra High. Claims and restart ordering share durable state.

```text
Implement approved Symphony B after A. Read docs/PHASE-1-PROGRESS.md, docs/PHASE-1-PLAN.md section B, and docs/SPEC.md “Contracts”, “Scheduling and persistence”, and the offline-mutation paragraphs under “Workflow, CLI, and evidence”. Inspect A's real types and CLI. Use Pstack Feature. Own symphony-trackers, core scheduler/journal, migrations, and queue/service command handlers. Use a scripted worker and paused clock. Close B1 ordering, labels and adapter-owned dependencies; B2 claims, duplicate starts, offline/online replay and restart; B3 slots and tracker refresh errors; B4 bounded retries and deadlines. Publish journal and command interfaces C/D need. Follow the shared-files rule in docs/PHASE-1-THREADS.md. Report individual B1–B4 evidence and integration status.
```

### C · Git worktrees, process ownership, and restart

Main thread: Codex GPT-6.2 Astra High. Cancellation and crash recovery need OS-level evidence.

```text
Implement approved Symphony C after A. Read docs/PHASE-1-PROGRESS.md including P-C results, docs/PHASE-1-PLAN.md section C, and docs/SPEC.md “Worktrees, child ownership, and trust” plus cancellation and recovery rows in “Scheduling and persistence”. Use Pstack Feature. Own core worktree/process modules, the private worker entry point, and child-tree fixtures. Close C1 pinned, reusable worktrees and protected Git metadata; C2 cancellation and SIGTERM; C3 crash recovery, receipts and fencing; C4 cancellation races and repeated restart. Work against real Git and disposable macOS processes. Coordinate journal/CLI integration through B. Close cross-component checks only against the integrated baseline. Preserve unreviewed files and verify actual process disappearance. Follow the shared-files rule in docs/PHASE-1-THREADS.md. Return C1–C4 evidence.
```

### D · Codex App Server and usage

Main thread: Codex GPT-6.2 Astra High. Protocol ordering, cancellation, and replay affect scheduler decisions.

```text
Implement approved Symphony D after A. Read docs/PHASE-1-PROGRESS.md including P-D evidence, docs/PHASE-1-PLAN.md section D, docs/SPEC.md “Contracts” and final usage paragraph, and only the Codex entries in docs/COMPATIBILITY.md. Use Pstack Feature. Own symphony-agents/Codex, typed protocol mapping, and scripted stdio fixtures. Use installed authoritative schemas. Close D1 handshake, account/model policy, same-thread continuation and teardown; D2 interleaved notifications, final outcome and approvals; D3 malformed transport, cancellation and error classes; D4 cumulative usage, replay, unknowns and caps. Use B's journal for the durable usage assertion. No real model turn or new provider. Follow the shared-files rule in docs/PHASE-1-THREADS.md. Return D1–D4 evidence and identify any live-only assumptions for F2.
```

### E · Autonomous CLI, review, and resource measurements

Main thread: Codex GPT-6.2 Astra High. This thread owns the end-to-end lifecycle.

```text
Compose approved Symphony E after B, C, and D pass on the shared baseline. Read docs/PHASE-1-PROGRESS.md, docs/PHASE-1-PLAN.md section E, docs/SPEC.md “Workflow, CLI, and evidence” and the lifecycle transition table. Use Pstack Feature. Own CLI composition, verifier, review records, status/log output, and end-to-end fixtures. Close E1 dependency-to-review handoff; E2 failed verification, correction and fresh human review; E3 continuation/backoff, task caps, stall and flood cancellation; E4 public CLI, offline JSON and redaction; E5 ten idle polls and twenty task cycles on the M1. Use the actual binary with a scripted agent. Measure resources without concurrent probes. Record evidence per E1–E5 and hand F a repeatable command for the disposable-repository run.
```

### F · Release evidence and authorized real-provider run

Main thread: Codex GPT-6.2 Sol Medium. This thread follows the verified CLI recipe.

```text
Close the approved Symphony Phase 1 acceptance gate after E. Read docs/PHASE-1-PROGRESS.md, docs/PHASE-1-PLAN.md section F and “Evidence to retain”, and only the CLI usage contract and documented deviations in docs/SPEC.md. Use the existing Pstack CLI verification and technical-writing workflows. Own operator docs, adapter contribution instructions and the release evidence. F1 collect focused tests, check/lint and the runner's format/full-suite/build results. F2 after simulated gates and specific operator authorization, run one bounded ChatGPT-backed Codex coding task in a disposable non-client repo. Capture sanitized real tool/final-item/turn event order, usage or its absence, diff, verifier status, review state, and teardown. F3 verify installation, usage and adapter instructions. F4 report evidence, deviations, measurements and unresolved failures in the progress record. Keep F2 open if unavailable; finish independent documentation and verification work. Stop at Phase 1.
```
