use std::fmt;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::domain::TaskId;
use crate::interaction::ExecutionMode;
use crate::policy::{
    AccountClass, AuthorizedExecution, ModelId, ProfileName, ProviderId, ReasoningEffort,
    TaskCategory,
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
}

impl fmt::Display for RouteMatchRule {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TaskSelection => f.write_str("task_selection"),
            Self::CategoryRoute { category } => write!(f, "category_route({category})"),
            Self::ProjectDefault => f.write_str("project_default"),
            Self::LegacyCodexDefault => f.write_str("legacy_codex_default"),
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
    Suspended,
    ConfinementFailed,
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
            Self::Suspended => "suspended",
            Self::ConfinementFailed => "confinement_failed",
        }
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
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RouteCheckOutcome {
    Eligible {
        execution: Option<AuthorizedExecution>,
    },
    Transient {
        reason: String,
    },
    Ineligible {
        kind: RouteIneligibleKind,
        reason: String,
        rate_limit_reset_at: Option<DateTime<Utc>>,
        suspend_provider: bool,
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
/// returned with its matched rule so pre-dispatch rejects it without falling back.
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

    let cfg = config.provider(&provider);
    Ok(ResolvedRoute {
        provider,
        matched_rule,
        model: cfg.map(|c| c.model.clone()),
        account_class: cfg.map(|c| c.account_class.clone()),
        effort: cfg.and_then(|c| c.effort),
        profile: cfg.map(|c| c.profile.clone()),
    })
}
