# Phase 4. Additional agent adapters and explicit provider routing

**Proposed phase.** Uses the existing agent contract and Phase 3 capability requirements. Core resolves the configured route, the CLI registers available adapters, and each adapter has one owner in `symphony-agents`. Begin implementation after operator approval. Follow [AGENTS.md](../AGENTS.md) for verification and handoff.

1. **4A · Contract suite.** Extract the reusable parts of the existing scripted Codex fixture. Cover discovery, auth, model and effort, session start, continuation or resume, streamed output, tools, input and approval requests, usage, rate limits, cancellation, and teardown. Each optional capability needs an explicit unsupported or unknown result.
   Include explicit routing in this first milestone so each adapter can ship independently. Resolve a task's provider from its explicit selection, then its configured category route, then the project default. Existing Codex workflows keep their current route. Before dispatch, check the selected provider, account, and model against project authorization, operating mode, required capabilities, authentication, capacity, and known limits. If the selected route is ineligible, report the reason and keep the task on that route.
2. **4B · Claude Code.** Verify the installed native streaming interface, supported account class, model choices, and session semantics. Map its events and failures inside its adapter.
3. **4C · Antigravity ACP.** Probe ACP initialization, advertised capabilities, permissions, and cancellation in a private process. Implement and verify the ACP adapter against the installed executable.
4. **4D · OpenCode.** Verify the installed server protocol and authentication. Compare its supported interface with the ACP behavior observed in 4C. Share transport code only where the fixtures demonstrate equivalent behavior.

5. **4E · Security posture.** Follow [OpenAI Symphony's Elixir implementation](https://github.com/openai/symphony/tree/main/elixir) and T3 Code's provider-specific permission model.
   - **Configuration only.** Symphony sets each provider's native sandbox and permission settings. It never builds sandbox enforcement or checks it before launch, and it never refuses a provider because its isolation is unverified. It builds no inference proxy and no sandbox engine. Strict mode and the canary are removed.
   - **Development and network.** Codex, Claude Code, Antigravity and OpenCode can run side by side. Normal development work has internet access.
   - **Codex.** `workspace-write`, rooted at the task worktree, with network access.
   - **Other providers.** They use their own permission rules:
     - ask before destructive commands, writes outside the project, system changes, `git push` and PR merges;
     - deny credential paths where the provider supports it.
   - **Approvals.** An approval or input request pauses only that task. The task keeps its claim and appears to the operator as a pending approval. Other tasks keep running.
   - **Workspace and branch.** Each task runs in its own validated Git worktree on its own branch. Symphony never merges or pushes, and tasks stop at human review.
   - **Reporting.** Preflight and status show each provider's restrictions, labelled *enforced* or *advisory*.
     - *Enforced* means the provider's OS sandbox, or Symphony's own code, applies the restriction.
     - *Advisory* means only a permission setting or a prompt applies it.
     - The report covers workspace, network, credentials, destructive-command approval and branch protection.

**Routing exit check.** With two scripted adapters, exercise a project default, a category route, and a task override through normal dispatch. Assert which adapter received each task. Repeat with the selected route unauthorized, unavailable, and at capacity. Assert neither adapter starts and CLI status gives the reason. Include an existing Codex workflow with no routing fields.

**Security exit check.** Run these checks with scripted providers:
- All four adapters pass routing without any verification step.
- Each adapter's tests confirm that it sends its intended native security settings.
- Each provider's status report labels every restriction as enforced or advisory.
- While one task waits for an approval, a second task dispatches and runs. Approving resumes the first task.
- The removed probe code is gone, and the diff deletes more lines than it adds.

**Exit check per adapter.** Pass the contract suite, demonstrate bounded teardown after a simulated crash, then run a separately authorized task in a disposable repository. Report which capabilities were actually observed, including the security report. Missing entitlement or authorization leaves that live check open. Never substitute a paid API. After 4A the adapters can be built independently; serialize registry edits and live turns. Use [the compatibility record](COMPATIBILITY.md) as discovery history and recheck the installed versions.
