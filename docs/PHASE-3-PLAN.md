# Phase 3. Human interaction on one engine

**Proposed phase.** Uses Phase 2 configuration and the existing execution engine. Core owns transitions; CLI owns human commands. Begin implementation after operator approval. Follow [AGENTS.md](../AGENTS.md) for verification and handoff.

1. **3A · Policy and transitions.** Resolve effective mode in task, project, then global order, defaulting to Auto. Persist the mode, owner, pending request, and task revision. Apply a mode change at a safe checkpoint and expose when it takes effect. Keep scheduling, worktrees, cancellation, budgets, and verification common to all modes.
2. **3B · Supervised.** Discover and investigate autonomously, produce a plan, then pause before configured consequential actions. Bind approval or rejection to the exact request and revision. Surface ambiguous requirements as input requests.
3. **3C · Collaborate.** Support explicit human or agent ownership, decomposition, and independent workspaces for parallel subtasks. Expose session communication only when the adapter supports it. Refuse conflicting edit ownership.
4. **3D · Learn.** Support a codebase-grounded explanation, hints before a solution, a human implementation attempt, review, and a short learning summary. Persist the human's turn across restart.

**Exit check.** Demonstrate each mode through the CLI on a disposable task. Restart during an approval wait, replay an obsolete approval, and switch a running task to a more restrictive mode. Verify that a stale approval cannot authorize an edit, overlapping owners cannot both write, and Learn leaves the human's attempt intact. Rerun the Auto fixture. B, C, and D may develop against the accepted 3A contract with one integration owner for shared state and CLI registration.
