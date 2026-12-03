use std::fs;
use std::path::Path;
use std::time::SystemTime;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::domain::WorkflowDigest;
use crate::tracker::BoxFuture;
use crate::workflow::WorkflowConfig;

#[cfg(unix)]
use std::os::unix::fs::MetadataExt;

/// Result of comparing an active `WorkflowConfig` against a reload candidate
/// to determine whether the reload expands execution permissions or surface area.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PermissionChange {
    UnchangedOrNarrowed,
    Expanded { reasons: Vec<String> },
}

impl PermissionChange {
    pub fn is_expanded(&self) -> bool {
        matches!(self, Self::Expanded { .. })
    }

    pub fn reasons(&self) -> &[String] {
        match self {
            Self::UnchangedOrNarrowed => &[],
            Self::Expanded { reasons } => reasons,
        }
    }
}

/// Evaluates whether switching from `old` to `new` expands permissions, execution surface,
/// or provider authorization requirements.
///
/// Any expansion requires explicit re-authorization before the candidate can be dispatched.
/// Narrowing (e.g., removing a hook, shortening hook timeout) or non-permission scheduling
/// changes (polling interval, concurrency limits, turn limits, retry backoff, prompt body,
/// required labels) do not expand permissions.
pub fn check_permission_expansion(old: &WorkflowConfig, new: &WorkflowConfig) -> PermissionChange {
    let mut reasons = Vec::new();

    if old.codex.profile != new.codex.profile {
        reasons.push(format!(
            "codex.profile changed from `{}` to `{}`",
            old.codex.profile, new.codex.profile
        ));
    }
    if old.codex.approval_policy != new.codex.approval_policy {
        reasons.push(format!(
            "codex.approval_policy changed from `{}` to `{}`",
            old.codex.approval_policy, new.codex.approval_policy
        ));
    }
    if old.codex.account_class != new.codex.account_class {
        reasons.push(format!(
            "codex.account_class changed from `{}` to `{}`",
            old.codex.account_class, new.codex.account_class
        ));
    }
    if old.codex.model != new.codex.model {
        reasons.push(format!(
            "codex.model changed from `{}` to `{}`",
            old.codex.model, new.codex.model
        ));
    }
    if old.codex.effort != new.codex.effort {
        reasons.push(format!(
            "codex.effort changed from `{}` to `{}`",
            old.codex.effort, new.codex.effort
        ));
    }
    if old.codex.command != new.codex.command {
        reasons.push("codex.command argv changed".to_owned());
    }
    if old.workspace.root != new.workspace.root {
        reasons.push(format!(
            "workspace.root changed from `{}` to `{}`",
            old.workspace.root.display(),
            new.workspace.root.display()
        ));
    }

    check_hook_expansion(
        "hooks.after_create",
        old.hooks.after_create.as_deref(),
        new.hooks.after_create.as_deref(),
        &mut reasons,
    );
    check_hook_expansion(
        "hooks.before_run",
        old.hooks.before_run.as_deref(),
        new.hooks.before_run.as_deref(),
        &mut reasons,
    );
    check_hook_expansion(
        "hooks.after_run",
        old.hooks.after_run.as_deref(),
        new.hooks.after_run.as_deref(),
        &mut reasons,
    );
    check_hook_expansion(
        "hooks.before_remove",
        old.hooks.before_remove.as_deref(),
        new.hooks.before_remove.as_deref(),
        &mut reasons,
    );
    if new.hooks.timeout_ms > old.hooks.timeout_ms && new.hooks.has_any_hook() {
        reasons.push(format!(
            "hooks.timeout_ms increased from {}ms to {}ms",
            old.hooks.timeout_ms, new.hooks.timeout_ms
        ));
    }

    if old.verification.commands != new.verification.commands {
        let is_subset = new
            .verification
            .commands
            .iter()
            .all(|cmd| old.verification.commands.contains(cmd));
        if !is_subset {
            reasons.push("verification.commands added or modified executable commands".to_owned());
        }
    }

    // Phase 3A: relaxing interaction.mode to a less restrictive mode or removing supervised
    // consequential-action gates expands execution authority and requires re-authorization.
    let old_mode = old.interaction.mode.unwrap_or_default();
    let new_mode = new.interaction.mode.unwrap_or_default();
    if new_mode.is_less_restrictive_than(old_mode) {
        reasons.push(format!(
            "interaction.mode relaxed from `{old_mode}` to `{new_mode}`"
        ));
    }
    if old
        .interaction
        .consequential_actions
        .iter()
        .any(|action| !new.interaction.consequential_actions.contains(action))
    {
        reasons.push("interaction.consequential_actions removed a supervised approval gate".to_owned());
    }

    if reasons.is_empty() {
        PermissionChange::UnchangedOrNarrowed
    } else {
        PermissionChange::Expanded { reasons }
    }
}

fn check_hook_expansion(
    field: &str,
    old: Option<&str>,
    new: Option<&str>,
    reasons: &mut Vec<String>,
) {
    match (old, new) {
        (None, Some(_)) => reasons.push(format!("{field} added")),
        (Some(a), Some(b)) if a != b => reasons.push(format!("{field} script modified")),
        _ => {}
    }
}

/// Authorizes workflow reloads that expand permissions or provider execution requirements.
pub trait ReloadAuthorizer: Send + Sync {
    fn authorize_reload<'a>(
        &'a self,
        old: &'a WorkflowConfig,
        new: &'a WorkflowConfig,
        expansion_reasons: &'a [String],
    ) -> BoxFuture<'a, Result<(), String>>;
}

/// Default fail-closed authorizer: rejects any permission-expanding reload until an
/// explicit authorization policy is wired and succeeds.
#[derive(Debug, Default, Clone, Copy)]
pub struct FailClosedReloadAuthorizer;

impl ReloadAuthorizer for FailClosedReloadAuthorizer {
    fn authorize_reload<'a>(
        &'a self,
        _old: &'a WorkflowConfig,
        _new: &'a WorkflowConfig,
        expansion_reasons: &'a [String],
    ) -> BoxFuture<'a, Result<(), String>> {
        let detail = expansion_reasons.join("; ");
        Box::pin(async move {
            Err(format!(
                "reload expands permissions and requires authorization before dispatch: {detail}"
            ))
        })
    }
}

/// Outcome of attempting to reload a candidate workflow into the scheduler.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReloadOutcome {
    Unchanged,
    Published {
        old_digest: WorkflowDigest,
        new_digest: WorkflowDigest,
        reauthorized: bool,
    },
    RejectedInvalid {
        active_digest: WorkflowDigest,
        error: String,
    },
    RejectedUnauthorized {
        active_digest: WorkflowDigest,
        reasons: Vec<String>,
        error: String,
    },
}

/// Path-based file fingerprint that reliably detects editor-style atomic file replacement
/// (write temp file + rename over target, which changes inode/dev as well as content).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowFileFingerprint {
    #[cfg(unix)]
    pub dev: u64,
    #[cfg(unix)]
    pub ino: u64,
    pub len: u64,
    pub modified: Option<SystemTime>,
    pub sha256: [u8; 32],
}

impl WorkflowFileFingerprint {
    pub fn probe(path: &Path) -> Result<Self, std::io::Error> {
        let meta = fs::metadata(path)?;
        let bytes = fs::read(path)?;
        let digest = Sha256::digest(&bytes);
        let mut sha256 = [0u8; 32];
        sha256.copy_from_slice(&digest);
        Ok(Self {
            #[cfg(unix)]
            dev: meta.dev(),
            #[cfg(unix)]
            ino: meta.ino(),
            len: meta.len(),
            modified: meta.modified().ok(),
            sha256,
        })
    }
}
