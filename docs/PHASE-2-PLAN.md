# Phase 2. Workspace lifecycle and recovery

**Proposed phase.** Builds on the existing supervisor and journal. Core owns policy; CLI exposes status and configuration errors. Begin implementation after operator approval. Follow [AGENTS.md](../AGENTS.md) for verification and handoff.

1. **2A · Hooks.** Implement `after_create`, `before_run`, `after_run`, and `before_remove` from the trusted project workflow. Bind execution to the validated task directory, permission profile, timeout, and supervisor. Follow [upstream §9.4](UPSTREAM-SPEC.md) for failure handling. Record interrupted hooks so restart cannot silently replay an uncertain side effect.
2. **2B · Reload.** Watch the workflow, including editor-style file replacement. Parse and validate a complete candidate before publishing it. Keep the last valid configuration on error. Pin active attempts to their authorized snapshot. A reload that expands permissions must go through authorization before dispatch.
3. **2C · Cleanup and recovery.** Reconcile terminal work at startup and on state change. Remove only positively owned, reviewed worktrees whose contents still match the accepted revision and whose workers have stopped. Preserve independent verification evidence. Retain dirty, unreviewed, human-owned, or ambiguously owned worktrees and report the reason.

**Exit check.** Drive two tasks through the CLI in a disposable repository. Demonstrate hook order and timeout behavior, valid and invalid reload during a run, and cleanup after restart. Interrupt a hook and interrupt cleanup separately. Repeated reconciliation must preserve uncertain work, leave no duplicate worker, and retain the review record. Hook and reload fixtures can be developed independently; integrate cleanup after both policies are stable.
