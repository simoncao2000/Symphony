use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use std::time::SystemTime;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::domain::WorkflowDigest;
use crate::interaction::ExecutionMode;
use crate::policy::ProviderId;
use crate::tracker::BoxFuture;
use crate::workflow::{FallbackPolicyConfig, ProviderConfig, WorkflowConfig};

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
/// changes (polling interval, global concurrency, turn limits, retry backoff, prompt body,
/// required labels) do not expand permissions.
pub fn check_permission_expansion(old: &WorkflowConfig, new: &WorkflowConfig) -> PermissionChange {
    let (reasons, _) = permission_expansion(old, new);
    if reasons.is_empty() {
        PermissionChange::UnchangedOrNarrowed
    } else {
        PermissionChange::Expanded { reasons }
    }
}

/// Authorized providers whose dispatch surface expands in the candidate.
pub fn reload_providers_to_check(
    old: &WorkflowConfig,
    new: &WorkflowConfig,
) -> BTreeSet<ProviderId> {
    let (_, providers) = permission_expansion(old, new);
    providers
}

fn permission_expansion(
    old: &WorkflowConfig,
    new: &WorkflowConfig,
) -> (Vec<String>, BTreeSet<ProviderId>) {
    let mut reasons = Vec::new();
    let mut providers = BTreeSet::new();

    // Phase 4A: adding or changing default provider or category routes expands dispatch surface.
    let old_default = old.effective_default_provider();
    let new_default = new.effective_default_provider();
    if old_default != new_default
        && let Some(provider) = &new_default
    {
        reasons.push(format!(
            "routing.default_provider changed from `{}` to `{provider}`",
            old_default.as_ref().map_or("<none>", |p| p.as_str()),
        ));
        providers.insert(provider.clone());
    }

    for (category, new_provider) in &new.routing.categories {
        let before = reasons.len();
        match old.routing.categories.get(category) {
            None => reasons.push(format!(
                "routing.categories.{category} added route to `{new_provider}`"
            )),
            Some(old_provider) if old_provider != new_provider => reasons.push(format!(
                "routing.categories.{category} changed from `{old_provider}` to `{new_provider}`"
            )),
            _ => {}
        }
        if reasons.len() > before {
            providers.insert(new_provider.clone());
        }
    }
    if let Some(default) = &new_default {
        for (category, old_provider) in &old.routing.categories {
            if old_provider != default && !new.routing.categories.contains_key(category) {
                reasons.push(format!(
                    "routing.categories.{category} removed, changing provider from `{old_provider}` to `{default}`"
                ));
                providers.insert(default.clone());
            }
        }
    }

    let fallback_categories: BTreeSet<_> = old
        .routing
        .category_fallbacks
        .keys()
        .chain(new.routing.category_fallbacks.keys())
        .collect();
    for category in std::iter::once(None).chain(fallback_categories.into_iter().map(Some)) {
        let old_policy = old.routing.fallback_for(category);
        let new_policy = new.routing.fallback_for(category);
        let expanded = expanded_fallback_providers(old_policy, new_policy);
        if !expanded.is_empty() {
            let field = category.map_or_else(
                || "routing.fallback".to_owned(),
                |category| format!("routing.category_fallbacks.{category}"),
            );
            reasons.push(format!("{field} expands fallback authorization"));
            providers.extend(expanded);
        }
    }

    // Phase 4A: adding a provider or widening any provider's authorization, account, model,
    // effort, profile, approval policy, command argv, or allowed modes requires re-authorization.
    for (provider_id, new_cfg) in &new.providers {
        let before = reasons.len();
        let prefix = if provider_id.is_codex()
            && old.uses_legacy_codex_default()
            && new.uses_legacy_codex_default()
        {
            "codex".to_owned()
        } else {
            format!("providers.{provider_id}")
        };
        match old.providers.get(provider_id) {
            None => {
                reasons.push(format!("provider `{provider_id}` added"));
            }
            Some(old_cfg) => {
                check_provider_expansion(&prefix, old_cfg, new_cfg, &mut reasons);
            }
        }
        if reasons.len() > before {
            providers.insert(provider_id.clone());
        }
    }

    if old.tracker.kind != new.tracker.kind {
        reasons.push(format!(
            "tracker.kind changed from `{}` to `{}`",
            old.tracker.kind, new.tracker.kind
        ));
    } else if old.tracker.settings != new.tracker.settings {
        reasons.push("tracker settings changed".to_owned());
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
        providers.extend(
            new.providers
                .iter()
                .filter(|(_, config)| config.allows_mode(new_mode))
                .map(|(id, _)| id.clone()),
        );
    }
    if old
        .interaction
        .consequential_actions
        .iter()
        .any(|action| !new.interaction.consequential_actions.contains(action))
    {
        reasons.push(
            "interaction.consequential_actions removed a supervised approval gate".to_owned(),
        );
    }

    providers.retain(|id| new.provider(id).is_some_and(|config| config.authorized));
    (reasons, providers)
}

fn check_provider_expansion(
    prefix: &str,
    old: &ProviderConfig,
    new: &ProviderConfig,
    reasons: &mut Vec<String>,
) {
    if !old.authorized && new.authorized {
        reasons.push(format!(
            "{prefix}.authorized widened from `false` to `true`"
        ));
    }
    if old.profile != new.profile {
        reasons.push(format!(
            "{prefix}.profile changed from `{}` to `{}`",
            old.profile, new.profile
        ));
    }
    if old.approval_policy != new.approval_policy {
        reasons.push(format!(
            "{prefix}.approval_policy changed from `{}` to `{}`",
            old.approval_policy, new.approval_policy
        ));
    }
    if old.account_class != new.account_class {
        reasons.push(format!(
            "{prefix}.account_class changed from `{}` to `{}`",
            old.account_class, new.account_class
        ));
    }
    if old.model != new.model {
        reasons.push(format!(
            "{prefix}.model changed from `{}` to `{}`",
            old.model, new.model
        ));
    }
    if old.effort != new.effort {
        reasons.push(format!(
            "{prefix}.effort changed from `{}` to `{}`",
            old.effort
                .map_or_else(|| "<none>".to_owned(), |e| e.to_string()),
            new.effort
                .map_or_else(|| "<none>".to_owned(), |e| e.to_string()),
        ));
    }
    if old.command != new.command {
        reasons.push(format!("{prefix}.command argv changed"));
    }
    if old.quota_group.is_some() && old.quota_group != new.quota_group {
        reasons.push(format!("{prefix}.quota_group changed"));
    }
    if let Some(old_cap) = old.max_concurrent_agents
        && new
            .max_concurrent_agents
            .is_none_or(|new_cap| new_cap > old_cap)
    {
        reasons.push(format!(
            "{prefix}.max_concurrent_agents widened from {old_cap} to {}",
            new.max_concurrent_agents
                .map_or_else(|| "unlimited".to_owned(), |cap| cap.to_string())
        ));
    }
    let all_modes = [
        ExecutionMode::Auto,
        ExecutionMode::Supervised,
        ExecutionMode::Collaborate,
        ExecutionMode::Learn,
    ];
    let newly_allowed: Vec<String> = all_modes
        .into_iter()
        .filter(|&m| new.allows_mode(m) && !old.allows_mode(m))
        .map(|m| m.to_string())
        .collect();
    if !newly_allowed.is_empty() {
        reasons.push(format!(
            "{prefix}.allowed_modes widened to allow {}",
            newly_allowed.join(", ")
        ));
    }
}

fn expanded_fallback_providers(
    old: &FallbackPolicyConfig,
    new: &FallbackPolicyConfig,
) -> Vec<ProviderId> {
    new.alternatives
        .iter()
        .filter(|provider| {
            new.on_failures
                .iter()
                .any(|&trigger| !old.permits(trigger) || !old.alternatives.contains(provider))
        })
        .cloned()
        .collect()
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
