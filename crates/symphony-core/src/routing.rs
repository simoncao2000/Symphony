use std::collections::HashMap;
use std::fmt;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::domain::TaskId;
use crate::interaction::ExecutionMode;
use crate::journal::{ProviderHealth, QuotaCooldown, RoutingProviderStatus};
use crate::policy::{
    AccountClass, AuthorizedExecution, FailureClass, ModelId, ProfileName, ProviderId,
    ProviderLimitSnapshot, QuotaGroupId, ReasoningEffort, TaskCategory,
};
use crate::tracker::{BoxFuture, Task};
use crate::workflow::{ProviderConfig, WorkflowConfig};

/// Which deterministic precedence rule matched when resolving a task's provider route.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "rule", rename_all = "snake_case")]
pub enum RouteMatchRule {
    /// Task explicitly requested a provider (`task.provider`).
    TaskSelection,
    /// Task category matched a configured `routing.categories` entry.
    CategoryRoute { category: TaskCategory },
    /// Project default provider configured at `routing.default_provider`.
    ProjectDefault,
    /// Existing Codex workflow with no routing fields (implicit `codex` route).
    LegacyCodexDefault,
    /// An explicitly authorized alternative selected before the first claim.
    OrderedFallback,
}

impl fmt::Display for RouteMatchRule {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TaskSelection => f.write_str("task_selection"),
            Self::CategoryRoute { category } => write!(f, "category_route({category})"),
            Self::ProjectDefault => f.write_str("project_default"),
            Self::LegacyCodexDefault => f.write_str("legacy_codex_default"),
            Self::OrderedFallback => f.write_str("ordered_fallback"),
        }
    }
}

/// Deterministic resolved route pinned to a claimed attempt generation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolvedRoute {
    pub provider: ProviderId,
    pub matched_rule: RouteMatchRule,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<ModelId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_class: Option<AccountClass>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<ReasoningEffort>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<ProfileName>,
}

impl ResolvedRoute {
    pub(crate) fn fallback(provider: ProviderId, config: &WorkflowConfig) -> Self {
        Self::from_config(provider, RouteMatchRule::OrderedFallback, config)
    }

    fn from_config(
        provider: ProviderId,
        matched_rule: RouteMatchRule,
        config: &WorkflowConfig,
    ) -> Self {
        let cfg = config.provider(&provider);
        Self {
            provider,
            matched_rule,
            model: cfg.map(|c| c.model.clone()),
            account_class: cfg.map(|c| c.account_class.clone()),
            effort: cfg.and_then(|c| c.effort),
            profile: cfg.map(|c| c.profile.clone()),
        }
    }

    pub fn matches_config(&self, config: &ProviderConfig) -> bool {
        self.model.as_ref() == Some(&config.model)
            && self.account_class.as_ref() == Some(&config.account_class)
            && self.effort == config.effort
            && self.profile.as_ref() == Some(&config.profile)
    }
}

/// Categorized reason a resolved route is ineligible for dispatch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RouteIneligibleKind {
    NoRoute,
    Unauthorized,
    Unavailable,
    ModeUnsupported,
    MissingCapability,
    AuthenticationFailed,
    AtCapacity,
    RateLimited,
    QuotaCooldown,
    Suspended,
    ConfinementFailed,
    PrimaryProvider,
    FallbackExhausted,
}

impl RouteIneligibleKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NoRoute => "no_route",
            Self::Unauthorized => "unauthorized",
            Self::Unavailable => "unavailable",
            Self::ModeUnsupported => "mode_unsupported",
            Self::MissingCapability => "missing_capability",
            Self::AuthenticationFailed => "authentication_failed",
            Self::AtCapacity => "at_capacity",
            Self::RateLimited => "rate_limited",
            Self::QuotaCooldown => "quota_cooldown",
            Self::Suspended => "suspended",
            Self::ConfinementFailed => "confinement_failed",
            Self::PrimaryProvider => "primary_provider",
            Self::FallbackExhausted => "fallback_exhausted",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExcludedCandidate {
    pub provider: ProviderId,
    pub kind: RouteIneligibleKind,
    pub reason: String,
    pub quota_group: Option<QuotaGroupId>,
}

/// Durable, teardown-confirmed fallback transfer awaiting dispatch to an authorized alternative.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingFallbackTransfer {
    /// Original primary route that was pinned before fallback began.
    pub primary_route: ResolvedRoute,
    /// Provider route that failed on `failed_generation`.
    pub failed_route: ResolvedRoute,
    /// Generation whose teardown was confirmed before authorizing transfer.
    pub failed_generation: u64,
    /// Classified failure trigger permitting this fallback transfer.
    pub trigger_class: FailureClass,
    /// Bounded, redacted reason for the failure trigger.
    pub trigger_reason: String,
    /// Providers that have already failed during this unresolved fallback chain.
    #[serde(default)]
    pub failed_providers: Vec<ExcludedCandidate>,
    /// Cumulative attempts already executed before this transfer.
    pub prior_attempts: u32,
    /// Timestamp when this teardown-confirmed transfer was recorded.
    pub recorded_at: DateTime<Utc>,
}

pub(crate) const fn route_ineligible_kind_for_failure(class: FailureClass) -> RouteIneligibleKind {
    match class {
        FailureClass::RateLimited => RouteIneligibleKind::RateLimited,
        FailureClass::Authentication => RouteIneligibleKind::AuthenticationFailed,
        FailureClass::Unsupported => RouteIneligibleKind::MissingCapability,
        FailureClass::Transient | FailureClass::Permanent => RouteIneligibleKind::Unavailable,
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FallbackDecision {
    pub task_id: TaskId,
    pub generation: Option<u64>,
    pub trigger_class: FailureClass,
    pub trigger_reason: String,
    pub primary_provider: ProviderId,
    pub chosen_route: Option<ResolvedRoute>,
    pub excluded_candidates: Vec<ExcludedCandidate>,
    pub exhausted: bool,
    pub stop_reason: Option<String>,
    pub created_at: DateTime<Utc>,
}

impl FallbackDecision {
    pub(crate) fn new(
        task_id: TaskId,
        primary_provider: ProviderId,
        trigger_class: FailureClass,
        trigger_reason: String,
        chosen_route: Option<ResolvedRoute>,
        excluded_candidates: Vec<ExcludedCandidate>,
        created_at: DateTime<Utc>,
    ) -> Self {
        let exhausted = chosen_route.is_none();
        let stop_reason = exhausted.then(|| {
            let excluded = excluded_candidates
                .iter()
                .map(|candidate| format!("{}: {}", candidate.provider, candidate.reason))
                .collect::<Vec<_>>()
                .join("; ");
            format!(
                "fallback exhausted for `{primary_provider}` after {trigger_class}: {trigger_reason}. Excluded alternatives: [{excluded}]"
            )
        });
        Self {
            task_id,
            generation: None,
            trigger_class,
            trigger_reason,
            primary_provider,
            chosen_route,
            excluded_candidates,
            exhausted,
            stop_reason,
            created_at,
        }
    }
}

pub(crate) struct RouteRejection {
    pub candidate: ExcludedCandidate,
    pub trigger: Option<FailureClass>,
}

pub(crate) fn ordered_fallback_routes<'a>(
    config: &'a WorkflowConfig,
    task: &Task,
    primary: &'a ResolvedRoute,
    trigger: FailureClass,
) -> Option<impl Iterator<Item = Result<ResolvedRoute, ExcludedCandidate>> + 'a> {
    let policy = config.routing.fallback_for(task.category.as_ref());
    policy.permits(trigger).then(|| {
        policy.alternatives.iter().map(|provider| {
            if provider == &primary.provider {
                Err(ExcludedCandidate {
                    provider: provider.clone(),
                    kind: RouteIneligibleKind::PrimaryProvider,
                    reason: "provider is the primary route".to_owned(),
                    quota_group: None,
                })
            } else {
                Ok(ResolvedRoute::fallback(provider.clone(), config))
            }
        })
    })
}

impl RouteRejection {
    pub fn new(
        route: &ResolvedRoute,
        kind: RouteIneligibleKind,
        reason: impl Into<String>,
    ) -> Self {
        let trigger = match kind {
            RouteIneligibleKind::RateLimited | RouteIneligibleKind::QuotaCooldown => {
                Some(FailureClass::RateLimited)
            }
            RouteIneligibleKind::AuthenticationFailed => Some(FailureClass::Authentication),
            RouteIneligibleKind::ModeUnsupported | RouteIneligibleKind::MissingCapability => {
                Some(FailureClass::Unsupported)
            }
            RouteIneligibleKind::Unavailable => Some(FailureClass::Permanent),
            _ => None,
        };
        Self {
            candidate: ExcludedCandidate {
                provider: route.provider.clone(),
                kind,
                reason: reason.into(),
                quota_group: None,
            },
            trigger,
        }
    }
}

#[derive(Default)]
pub(crate) struct RouteAvailability {
    pub providers: HashMap<String, RoutingProviderStatus>,
    pub quota_groups: HashMap<QuotaGroupId, QuotaCooldown>,
}

impl RouteAvailability {
    pub fn check<'a>(
        &self,
        workflow: &'a WorkflowConfig,
        route: &ResolvedRoute,
        mode: ExecutionMode,
        retry_hint: &str,
    ) -> Result<&'a ProviderConfig, RouteRejection> {
        use RouteIneligibleKind::*;

        let provider = &route.provider;
        let rule = &route.matched_rule;
        let reject = |kind, reason| RouteRejection::new(route, kind, reason);
        let Some(config) = workflow.provider(provider) else {
            return Err(reject(
                Unauthorized,
                format!(
                    "provider `{provider}` selected via {rule} is not configured or authorized in workflow{retry_hint}"
                ),
            ));
        };
        if !config.authorized {
            return Err(reject(
                Unauthorized,
                format!(
                    "provider `{provider}` selected via {rule} is unauthorized in workflow configuration{retry_hint}"
                ),
            ));
        }
        if !route.matches_config(config) {
            return Err(reject(
                Unauthorized,
                format!(
                    "provider `{provider}` no longer authorizes the pinned model, account class, effort, or profile. Run `symphony task retry <ID>` to resolve the route again"
                ),
            ));
        }
        if !config.allows_mode(mode) {
            return Err(reject(
                ModeUnsupported,
                format!(
                    "provider `{provider}` is not authorized for operating mode `{mode}`{retry_hint}"
                ),
            ));
        }

        if let Some(record) = self.providers.get(provider.as_str()) {
            let status = &record.status;
            match status.health {
                ProviderHealth::Suspended => {
                    let mut failure = reject(
                        Suspended,
                        status
                            .reason
                            .clone()
                            .unwrap_or_else(|| format!("provider `{provider}` is suspended")),
                    );
                    failure.trigger = record.precheck_failure;
                    return Err(failure);
                }
                ProviderHealth::RateLimited => {
                    let mut reason = format!("provider `{provider}` is rate-limited");
                    if let Some(reset) = status.rate_limit_reset_at {
                        reason.push_str(&format!(" until {}", reset.to_rfc3339()));
                    }
                    if let Some(detail) = &status.reason {
                        reason.push_str(&format!(": {detail}"));
                    }
                    let mut failure = reject(RateLimited, reason);
                    failure.candidate.quota_group = config.quota_group.clone();
                    return Err(failure);
                }
                ProviderHealth::Ok => {}
            }
        }
        if let Some(group) = &config.quota_group
            && let Some(cooldown) = self.quota_groups.get(group)
        {
            let mut reason = format!(
                "quota group `{group}` is in cooldown from `{}`",
                cooldown.source_provider
            );
            if let Some(reset) = cooldown.reset_at {
                reason.push_str(&format!(" until {}", reset.to_rfc3339()));
            }
            reason.push_str(&format!(": {}", cooldown.reason));
            let mut failure = reject(QuotaCooldown, reason);
            failure.candidate.quota_group = Some(group.clone());
            return Err(failure);
        }
        Ok(config)
    }
}

impl fmt::Display for RouteIneligibleKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Observable per-task routing status exposed in `status`, `task show`, and the journal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskRouteStatus {
    pub task_id: TaskId,
    pub identifier: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<ProviderId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub matched_rule: Option<RouteMatchRule>,
    pub eligible: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ineligible_kind: Option<RouteIneligibleKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub checked_at: DateTime<Utc>,
}

impl TaskRouteStatus {
    pub fn eligible(
        task_id: TaskId,
        identifier: String,
        route: &ResolvedRoute,
        checked_at: DateTime<Utc>,
    ) -> Self {
        Self {
            task_id,
            identifier,
            provider: Some(route.provider.clone()),
            matched_rule: Some(route.matched_rule.clone()),
            eligible: true,
            ineligible_kind: None,
            reason: None,
            checked_at,
        }
    }

    pub fn ineligible(
        task_id: TaskId,
        identifier: String,
        route: Option<&ResolvedRoute>,
        kind: RouteIneligibleKind,
        reason: impl Into<String>,
        checked_at: DateTime<Utc>,
    ) -> Self {
        Self {
            task_id,
            identifier,
            provider: route.map(|r| r.provider.clone()),
            matched_rule: route.map(|r| r.matched_rule.clone()),
            eligible: false,
            ineligible_kind: Some(kind),
            reason: Some(reason.into()),
            checked_at,
        }
    }
}

/// Result of running provider pre-dispatch checks outside scheduler transactions.
#[derive(Debug, Clone, PartialEq)]
pub enum RouteCheckOutcome {
    Eligible {
        execution: Option<AuthorizedExecution>,
        limits: Option<ProviderLimitSnapshot>,
    },
    Transient {
        reason: String,
    },
    Ineligible {
        kind: RouteIneligibleKind,
        reason: String,
        rate_limit_reset_at: Option<DateTime<Utc>>,
        suspend_provider: bool,
        limits: Option<ProviderLimitSnapshot>,
    },
}

/// Pre-dispatch provider eligibility checker executed outside SQLite transactions.
///
/// The scheduler may drop an in-progress check during reload or shutdown. The CLI
/// wires a registry-backed implementation.
pub trait RoutePrecheck: Send + Sync {
    fn check_route<'a>(
        &'a self,
        workflow: &'a WorkflowConfig,
        provider: &'a ProviderId,
        provider_config: &'a ProviderConfig,
        mode: ExecutionMode,
    ) -> BoxFuture<'a, RouteCheckOutcome>;
}

/// Resolves a task's provider route deterministically with NO fallback:
///
/// 1. Explicit task provider selection (`task.provider`)
/// 2. Configured category route matching `task.category` (`workflow.routing.categories`)
/// 3. Project default provider (`workflow.routing.default_provider`)
/// 4. Existing top-level `codex` block when no routing rule matched
///
/// If a route resolves to an unconfigured or unauthorized provider, that provider is still
/// returned with its matched rule for pre-dispatch eligibility checks.
pub fn resolve_task_route(task: &Task, config: &WorkflowConfig) -> Result<ResolvedRoute, String> {
    let (provider, matched_rule) = if let Some(selected) = &task.provider {
        (selected.clone(), RouteMatchRule::TaskSelection)
    } else if let Some(category) = &task.category
        && let Some(routed) = config.routing.categories.get(category)
    {
        (
            routed.clone(),
            RouteMatchRule::CategoryRoute {
                category: category.clone(),
            },
        )
    } else if let Some(default_provider) = &config.routing.default_provider {
        (default_provider.clone(), RouteMatchRule::ProjectDefault)
    } else if config.uses_legacy_codex_default() {
        (ProviderId::codex(), RouteMatchRule::LegacyCodexDefault)
    } else {
        let detail = match &task.category {
            Some(cat) => format!(
                "no provider selected, no category route configured for `{cat}`, and no `routing.default_provider` configured"
            ),
            None => "no provider selected and no `routing.default_provider` configured".to_owned(),
        };
        return Err(detail);
    };

    Ok(ResolvedRoute::from_config(provider, matched_rule, config))
}
