# Symphony Project Agent Instructions

## Starting a milestone

Read your row in [the progress ledger](docs/PHASE-1-PROGRESS.md) and the corresponding checkboxes in [the Phase 1 plan](docs/PHASE-1-PLAN.md). Read only the relevant sections of [the Rust specification](docs/SPEC.md). The root [SPEC.md](SPEC.md) is the upstream reference. Reopen a reviewed decision only when new evidence changes it.

Inspect `git status --short` before editing. Use Graphify first for unfamiliar code, then read the relevant definitions and callers. Coordinate shared manifest, lockfile, CLI registration, and ledger edits through the integration owner. Prefer direct work for small changes.

## Product boundaries

- Phase 1 delivers the autonomous Rust CLI, local tracker, and native Codex App Server adapter. Stop at its acceptance gate. Additional providers, trackers, modes, dashboards, and desktop interfaces require a later brief. Avoid placeholder integrations.
- Keep one local-first Cargo workspace. `symphony-core` owns typed contracts and orchestration. `symphony-agents` and `symphony-trackers` implement those contracts. `symphony-cli` composes them. Adding an adapter must leave the core independent of concrete providers. Future modes share the same execution engine.
- Prefer maintained Rust crates already in the workspace. Keep Node.js, Python, and Elixir out of the application's required runtimes. External agent executables and engineering tools may use their own runtimes.
- Use the project-owned [WORKFLOW.md](WORKFLOW.md) for runtime configuration, strict Liquid prompts, and verification commands. Keep background execution independent of interactive T3 sessions. Run T3-specific skills only inside a supported harness.

## Provider access and resource limits

- Consult [the compatibility record](docs/COMPATIBILITY.md) for prior observations. Before relying on a capability, confirm the installed version, official protocol or schema, supported authentication, and model or effort in the actual worker environment. Record unsupported and unknown capabilities explicitly.
- The free-first policy below governs development delegation. Symphony itself selects only explicitly authorized providers, accounts, and models by deterministic configuration. Phase 1 has no provider fallback. Never switch billing methods silently or assume subscriptions have independent quotas.
- Default to one worker on the 16 GB M1. Bound concurrency, task time, turns, retries, and subprocess output. Reuse sessions when supported. Honor rate limits and distinguish authentication, unsupported capability, transient, and permanent errors.
- Report unavailable token counts as unknown. Treat limits based on delayed provider usage reports as advisory. Prevent automatic redispatch of blocked, canceled, completed, or budget-exhausted tasks.

## Engineering quality

- Keep orchestration deterministic. The scheduler owns lifecycle transitions and claims. Workers report typed events. Keep provider wire types and tracker-specific eligibility rules in their adapters.
- Use explicit Rust ownership, typed domain errors, and small public interfaces. Give child processes and asynchronous tasks a clear owner responsible for cancellation and teardown. Keep blocking I/O and provider waits outside scheduler transactions.
- Enforce invariants where state changes. Claims, retries, usage accounting, and restart recovery must tolerate duplicate or stale events. Preserve unreviewed work and verification evidence.
- Prefer the smallest working change that meets the assigned checks. Reuse existing contracts and tools. Use relevant engineering skills for investigation, impact analysis, test-first changes, safe refactoring, and repeatable verification. Load a skill only when needed.
- Run workers with the approved repository, account, and permission profile. Test confinement with disposable fixtures. Keep customer data and credentials out of prompts, logs, and test evidence. Require separate authorization for the live provider check.
- Validate workspace paths and ownership before use or cleanup. A Git worktree isolates edits only. Enforce filesystem and network permissions independently, keep production databases inaccessible, and isolate test databases when a task uses them.
- Obtain authorization before accessing company repositories, trackers, or client environments. Send project data only to authorized providers. For client work, require human approval before merging, deploying, or changing production.
- Document non-obvious state and ownership invariants beside the enforcing code. Exercise invalid configuration, retry exhaustion, cancellation races, process death, and restart recovery where the change affects them. Verify adapter contracts with scripted providers before authorized live tests.

## Verification and handoff

1. Test observable behavior through the relevant public interface. Use deterministic clocks and scripted providers for scheduling and protocol checks. Use real disposable Git worktrees and processes for isolation, cancellation, and recovery. Cover the failure paths named in your milestone.
2. Run the focused tests for changed behavior, then `cargo check --workspace --all-targets` and `cargo clippy --workspace --all-targets -- -D warnings`. Fix failures in scope. The runner handles workspace formatting, the full test suite, and the build.
3. Report each assigned check ID, pass or open status, exact command, decisive output, files changed, assumptions, and outstanding risks. Label fixture results and live observations separately. Only the integration owner records acceptance in the shared ledger.
4. When behavior changes, update the affected Rust spec, README usage, workflow example, or adapter contribution instructions. Preserve [the archived upstream specification](docs/UPSTREAM-SPEC.md), license, and attribution. Document deviations and distinguish planned, implemented, and verified behavior before claiming conformance.

## Free-First Model Usage Policy

Conserve paid and subscription-backed quota across all agents working on this repository.

1. **Discover and validate free models first.** Before delegating, verify available `opencode` free model IDs via T3 `orchestrator_capabilities` rather than guessing IDs. Currently validated free models on this host:
   - `opencode/deepseek-v4.1-flash-free` (`variant`: `low`, `high`, `max`)
   - `opencode/hy4-flash-free` (`variant`: `none`, `high`)
2. **Prefer free OpenCode models first** for bounded research, repository exploration, documentation lookup, mechanical edits, fixture scaffolding, and straightforward implementation.
3. **Use mid-tier engineering models when justified:**
   - `antigravity/gemini-4-neon` (`thought_level=medium`) or `codex/gpt-6.2-sol` (`reasoningEffort=medium`) for multi-file engineering, state machines, and non-trivial implementation or debugging. Prefer Antigravity-hosted models over Codex when equivalent.
4. **Reserve high-tier models for genuinely hard problems:**
   - `codex/gpt-6.2-astra` or `claude-opus-5-5` (preferring Antigravity-hosted if native Claude is rate-limited) only for difficult concurrency, OS confinement/process-ownership, security, or unresolved architectural problems.
5. **Use Sonnet for consequential review and judgment:**
   - `claude-sonnet-5-5` (preferring Antigravity-hosted when native Claude is rate-limited) for independent review, acceptance auditing, and operator-facing prose.
6. **Verify before trusting.** Independently verify important code, tests, or claims produced by free models (run `cargo test`, `cargo clippy`, and inspect critical boundaries) before accepting or integrating.
7. **Escalate only on evidence.** Escalate model tier only when task complexity, failed verification, or concrete implementation evidence justifies it.
8. **No silent paid usage.** Never silently use paid APIs or paid OpenCode models. Never modify the global Pstack model sheet (`~/.config/t3-pstack/models.md`) without explicit user approval.

## Pstack Integration Guidance

Respect existing Pstack workflows and roles without inventing unsupported roles:

- For direct `delegate_task` calls (research, exploration, docs lookup, mechanical edits, straightforward implementation), target validated free `opencode` models directly and verify results in the parent/integrator.
- Keep existing Pstack workflow roles (`feature, refactoring`, `bug-fix`, `perf-issue`, `hillclimb`, `judgment and prose`, `arena runners`, `arena cross-judge pool`, `swarm workers`, `interrogate reviewers`) intact.
- Do not edit `~/.config/t3-pstack/models.md` unless the user explicitly approves changes.

## Skill Discovery and Pstack Compatibility

Observed local skill and plugin locations on this host (do not repeat discovery unless the installation changes):

- **T3 Pstack (`t3-pstack` 2.9.1, including `skills/poteto-mode/SKILL.md` and `.antigravity-plugin/plugin.json`)**:
  - `~/.codex/plugins/cache/t3-pstack/t3-pstack/2.9.1/`
  - `~/.claude/plugins/cache/t3-pstack/t3-pstack/2.9.1/`
  - `~/.claude/plugins/marketplaces/t3-pstack/plugins/pstack/`
  - Shared model sheet: `~/.config/t3-pstack/models.md` (legacy fallback `~/.codex/t3-pstack-models.md`)
- **Legacy `pstack-claude` (0.9.162)**: `~/.claude/plugins/cache/pstack-claude/pstack/0.9.162/`
- **Portable standalone engineering skills**: `~/.agents/skills/` (contains `principle-*`, `tdd`, `deslop`, `unslop`, `blast-radius`, `benchmark-checklist`, `technical-writing`, `create-verification-skill`, `maintain-verification-skill`, etc.); `~/.gemini/antigravity/skills/` symlinks a subset of these into `~/.agents/skills/`.
- **Antigravity discovery locations**:
  - Workspace-local (walking up from CWD to repo root): `.agents/` (or `.agent/`, `_agents/`, `_agent/`) containing `skills/*/SKILL.md`, `skills.json`, or `plugins.json`.
  - Global machine-local: `~/.gemini/config/` (and under T3 Code's isolated Antigravity profile: `~/.t3/userdata/providers/antigravity/<profile-hash>/config/`).
  - T3's Antigravity profile does **not** automatically scan `~/.codex/plugins/cache/` or `~/.claude/plugins/cache/`, and `config/plugins/` is absent by default, so `t3-pstack` / `poteto-mode` is not auto-discovered by Antigravity unless explicitly linked or registered via `plugins.json` (with operator authorization).
- **Compatibility and portability**:
  - Full `poteto-mode` is **not** standalone-portable: it requires the T3 Code MCP orchestration harness (`delegate_task`, `orchestrator_capabilities`, `task_status`, `task_cancel`, `t3_thread_send`, `t3_worktree_status`, `watch_pull_request`, `preview_*`, `device_*`), `~/.config/t3-pstack/models.md`, and the sibling Pstack plugin layout (`../<skill>/SKILL.md`, `playbooks/*.md`, `worker.md`, `agents/*.md`).
  - Individual leaf skills in `~/.agents/skills/` (such as `principle-*`, `tdd`, `deslop`, `unslop`, `blast-radius`, `benchmark-checklist`, `technical-writing`, and verification skills) are portable standalone engineering skills usable in any harness.
  - Never claim to have loaded or executed `poteto-mode` (or any other skill) unless its `SKILL.md` was actually read and its required runtime capabilities are present.

## Repository Rules

- Preserve existing uncommitted edits; never run `git commit`, `git push`, `git stash`, `git reset`, or `git checkout` unless explicitly requested.
- Keep `#![forbid(unsafe_code)]` across all workspace crates.
- Do not weaken security requirements, confinement checks, or acceptance criteria to make tests pass.
- Update only `docs/PHASE-1-PROGRESS.md` as the single progress ledger (serially by the integration owner).
