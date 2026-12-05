use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use symphony_core::{
    ActiveWorkerSummary, ChainUsageSummary, CleanupReport, ExcludedCandidate, ExecutionMode,
    FallbackDecision, JournalEventRecord, JournalState, JournalTaskRecord, ModeSource, ProviderId,
    ProviderStatus, QuotaCooldown, QuotaGroupId, ReconciliationReport, RouteIneligibleKind,
    SchedulerStatus, ServiceMetaRecord, Task, TaskFallbackSummary, TaskProviderUsage,
    TaskRouteStatus, TaskStageUsage, UsageCoverage, UsageCoverageKind, UsageReport, UsageStage,
    WorkflowConfig,
};

use crate::evidence::ReviewRecord;
use crate::logging::redact_secrets;

pub const SNAPSHOT_MODE_LIVE: &str = "live";
pub const SNAPSHOT_MODE_OFFLINE: &str = "offline_last_committed_snapshot";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BudgetEnforcement {
    Enforced,
    Advisory,
}

impl std::fmt::Display for BudgetEnforcement {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Enforced => f.write_str("enforced"),
            Self::Advisory => f.write_str("advisory"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BudgetCeilingView {
    pub name: String,
    pub enforcement: BudgetEnforcement,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub used: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extra_allowance: Option<u64>,
    pub unit: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsageSummaryView {
    pub coverage: UsageCoverageKind,
    pub display: String,
    pub known_input_tokens: u64,
    pub known_output_tokens: u64,
    pub known_total_tokens: u64,
    pub has_unknown_usage: bool,
    pub reset_anomaly_detected: bool,
}

impl From<UsageCoverage> for UsageSummaryView {
    fn from(usage: UsageCoverage) -> Self {
        Self {
            coverage: usage.coverage_kind(),
            display: format_usage_coverage(&usage),
            known_input_tokens: usage.known_input_tokens,
            known_output_tokens: usage.known_output_tokens,
            known_total_tokens: usage.known_total_tokens,
            has_unknown_usage: usage.has_unknown_usage,
            reset_anomaly_detected: usage.reset_anomaly_detected,
        }
    }
}

pub fn format_usage_coverage(usage: &UsageCoverage) -> String {
    if usage.has_unknown_usage && usage.known_total_tokens == 0 {
        "unknown".to_owned()
    } else if usage.has_unknown_usage {
        format!("{} known (+ unknown)", usage.known_total_tokens)
    } else {
        format!("{} tokens", usage.known_total_tokens)
    }
}

pub fn env_advisory_token_budget() -> Option<u64> {
    std::env::var("SYMPHONY_ADVISORY_TOKEN_BUDGET")
        .ok()
        .and_then(|raw| raw.trim().parse::<u64>().ok())
        .filter(|&v| v > 0)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProviderUsageView {
    pub provider: ProviderId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quota_group: Option<QuotaGroupId>,
    pub usage: UsageSummaryView,
    pub task_count: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuotaGroupUsageView {
    pub quota_group: QuotaGroupId,
    pub providers: Vec<ProviderId>,
    pub usage: UsageSummaryView,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_cooldown: Option<QuotaCooldown>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskProviderUsageView {
    pub provider: ProviderId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quota_group: Option<QuotaGroupId>,
    pub usage: UsageSummaryView,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskStageUsageView {
    pub stage: UsageStage,
    pub usage: UsageSummaryView,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub by_provider: Vec<TaskProviderUsageView>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StageUsageView {
    pub stage: UsageStage,
    pub usage: UsageSummaryView,
    pub task_count: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChainUsageView {
    pub task_count: usize,
    pub usage: UsageSummaryView,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stage_usage: Vec<TaskStageUsageView>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub provider_usage: Vec<TaskProviderUsageView>,
}

fn map_provider_usage(entries: Vec<TaskProviderUsage>) -> Vec<TaskProviderUsageView> {
    entries
        .into_iter()
        .map(|entry| TaskProviderUsageView {
            provider: entry.provider,
            quota_group: entry.quota_group,
            usage: UsageSummaryView::from(entry.usage),
        })
        .collect()
}

fn map_stage_usage(entries: Vec<TaskStageUsage>) -> Vec<TaskStageUsageView> {
    entries
        .into_iter()
        .map(|entry| TaskStageUsageView {
            stage: entry.stage,
            usage: UsageSummaryView::from(entry.usage),
            by_provider: map_provider_usage(entry.by_provider),
        })
        .collect()
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExhaustedLimitView {
    pub task_id: String,
    pub identifier: String,
    pub kind: String,
    pub enforcement: BudgetEnforcement,
    pub reason: String,
}

/// Unified task view combining tracker fields and durable runtime journal metadata.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskView {
    pub service_running: bool,
    pub snapshot_mode: String,
    pub task: Task,
    pub journal_state: JournalState,
    pub journal: Option<JournalTaskRecord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub route: Option<TaskRouteStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review: Option<ReviewRecord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage_summary: Option<UsageSummaryView>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stage_usage: Vec<TaskStageUsageView>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub provider_usage: Vec<TaskProviderUsageView>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chain_usage: Option<ChainUsageView>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fallback_decisions: Vec<FallbackDecision>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub failed_providers: Vec<ExcludedCandidate>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub budgets: Vec<BudgetCeilingView>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub exhausted_limits: Vec<ExhaustedLimitView>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskAddView {
    pub service_running: bool,
    pub replayed: bool,
    pub task: Task,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlanSubtaskView {
    pub index: usize,
    pub id: String,
    pub identifier: String,
    pub title: String,
    pub replayed: bool,
    pub depends_on: Vec<String>,
    pub task: Task,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlanRunView {
    pub service_running: bool,
    pub split: bool,
    pub subtasks: Vec<PlanSubtaskView>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskListView {
    pub service_running: bool,
    pub snapshot_mode: String,
    pub tasks: Vec<TaskView>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskSummaryCounts {
    pub total: usize,
    pub queued: usize,
    pub active: usize,
    pub retry_wait: usize,
    #[serde(default)]
    pub awaiting_human: usize,
    pub human_review: usize,
    pub blocked: usize,
    pub budget_exhausted: usize,
    pub done: usize,
    pub canceled: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ModeView {
    pub service_running: bool,
    pub global_mode: Option<ExecutionMode>,
    pub project_mode: Option<ExecutionMode>,
    pub effective_mode: ExecutionMode,
    pub source: ModeSource,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DecomposeView {
    pub service_running: bool,
    pub parent_task_id: String,
    pub subtasks: Vec<TaskView>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LearnHintView {
    pub service_running: bool,
    pub task_id: String,
    pub hint: Option<String>,
    pub hints_revealed: usize,
    pub hints_total: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StatusView {
    pub service_running: bool,
    pub snapshot_mode: String,
    pub project_id: String,
    pub state_dir: String,
    pub workflow_digest: Option<String>,
    pub poll_count: Option<u64>,
    pub last_poll_at: Option<DateTime<Utc>>,
    pub last_candidate_error: Option<String>,
    pub last_refresh_error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_reload_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_reload_error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_reload_authorization: Option<String>,
    #[serde(default)]
    pub provider_security: crate::adapters::ProviderSecurityReports,
    pub provider_status: Option<ProviderStatus>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub provider_statuses: Vec<ProviderStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_provider: Option<ProviderId>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub route_diagnostics: Vec<TaskRouteStatus>,
    pub active_workers: Vec<ActiveWorkerSummary>,
    pub max_concurrent_agents: Option<u32>,
    pub reconciliation: Option<ReconciliationReport>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_cleanup: Option<CleanupReport>,
    pub counts: TaskSummaryCounts,
    pub recent_stop_reasons: std::collections::BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub budgets: Vec<BudgetCeilingView>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total_usage: Option<UsageSummaryView>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub usage_by_stage: Vec<StageUsageView>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub usage_by_provider: Vec<ProviderUsageView>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub usage_by_quota_group: Vec<QuotaGroupUsageView>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub active_quota_cooldowns: Vec<QuotaCooldown>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fallback_decisions: Vec<TaskFallbackSummary>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub exhausted_limits: Vec<ExhaustedLimitView>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogsView {
    pub service_running: bool,
    pub snapshot_mode: String,
    pub task_id: String,
    pub identifier: String,
    pub events: Vec<JournalEventRecord>,
}

impl TaskView {
    pub fn from_parts(
        service_running: bool,
        task: Task,
        mut journal: Option<JournalTaskRecord>,
    ) -> Self {
        if let Some(j) = journal.as_mut() {
            if let Some(reason) = j.block_reason.as_mut() {
                *reason = redact_secrets(reason);
            }
            if let Some(reason) = j.retry_reason.as_mut() {
                *reason = redact_secrets(reason);
            }
            if let Some(fb) = j.controller_feedback.as_mut() {
                *fb = redact_secrets(fb);
            }
            if let Some(route) = j.route_status.as_mut() {
                route.identifier.clone_from(&task.identifier);
                redact_route_reason(route);
            }
            if let Some(reason) = j.cleanup_reason.as_mut() {
                *reason = redact_secrets(reason);
            }
        }
        let review = journal
            .as_ref()
            .and_then(|j| j.evidence_path.as_deref())
            .and_then(|p| ReviewRecord::load(p).ok());
        let journal_state = match &journal {
            Some(j) => j.state,
            None => match task.state {
                symphony_core::TrackerState::Open => JournalState::Queued,
                symphony_core::TrackerState::Done => JournalState::Done,
                symphony_core::TrackerState::Canceled => JournalState::Canceled,
            },
        };
        let usage_summary = journal.as_ref().map(|j| UsageSummaryView::from(j.usage));
        let route = journal
            .as_ref()
            .and_then(|record| record.route_status.clone());
        let mut view = Self {
            service_running,
            snapshot_mode: if service_running {
                SNAPSHOT_MODE_LIVE.to_owned()
            } else {
                SNAPSHOT_MODE_OFFLINE.to_owned()
            },
            task,
            journal_state,
            route,
            journal,
            review,
            usage_summary,
            stage_usage: Vec::new(),
            provider_usage: Vec::new(),
            chain_usage: None,
            fallback_decisions: Vec::new(),
            failed_providers: Vec::new(),
            budgets: Vec::new(),
            exhausted_limits: Vec::new(),
        };
        view.refresh_task_budgets_and_exhaustion(None, None);
        view
    }

    pub fn with_route_status(mut self, status: Option<TaskRouteStatus>) -> Self {
        if let Some(mut status) = status {
            redact_route_reason(&mut status);
            self.route = Some(status);
        }
        self.refresh_task_budgets_and_exhaustion(None, None);
        self
    }

    pub fn with_accounting(
        mut self,
        provider_usage: Vec<TaskProviderUsage>,
        mut fallback_decisions: Vec<FallbackDecision>,
        mut failed_providers: Vec<ExcludedCandidate>,
        workflow_config: Option<&WorkflowConfig>,
        env_advisory_budget: Option<u64>,
    ) -> Self {
        for decision in &mut fallback_decisions {
            redact_fallback_decision(decision);
        }
        for candidate in &mut failed_providers {
            candidate.reason = redact_secrets(&candidate.reason);
        }
        self.provider_usage = map_provider_usage(provider_usage);
        self.fallback_decisions = fallback_decisions;
        self.failed_providers = failed_providers;
        self.refresh_task_budgets_and_exhaustion(workflow_config, env_advisory_budget);
        self
    }

    pub fn with_stage_and_chain_usage(
        mut self,
        stage_usage: Vec<TaskStageUsage>,
        chain_usage: Option<ChainUsageSummary>,
    ) -> Self {
        self.stage_usage = map_stage_usage(stage_usage);
        self.chain_usage = chain_usage
            .filter(|summary| summary.task_count > 0)
            .map(|summary| ChainUsageView {
                task_count: summary.task_count,
                usage: UsageSummaryView::from(summary.usage),
                stage_usage: map_stage_usage(summary.stages),
                provider_usage: map_provider_usage(summary.providers),
            });
        self
    }

    fn refresh_task_budgets_and_exhaustion(
        &mut self,
        workflow_config: Option<&WorkflowConfig>,
        env_advisory_budget: Option<u64>,
    ) {
        self.budgets.clear();
        if let Some(j) = &self.journal {
            let max_turns = workflow_config.map(|cfg| {
                u64::from(cfg.agent.max_task_turns)
                    .saturating_add(u64::from(j.extra_turns_allowance))
            });
            self.budgets.push(BudgetCeilingView {
                name: "task_turns".to_owned(),
                enforcement: BudgetEnforcement::Enforced,
                limit: max_turns,
                used: Some(u64::from(j.task_turns_used)),
                extra_allowance: (j.extra_turns_allowance > 0)
                    .then_some(u64::from(j.extra_turns_allowance)),
                unit: "turns".to_owned(),
                detail: None,
            });

            let max_seconds = workflow_config.map(|cfg| {
                cfg.agent
                    .task_timeout_seconds
                    .saturating_add(j.extra_seconds_allowance)
            });
            self.budgets.push(BudgetCeilingView {
                name: "task_execution_time".to_owned(),
                enforcement: BudgetEnforcement::Enforced,
                limit: max_seconds,
                used: Some(j.active_execution_ms / 1000),
                extra_allowance: (j.extra_seconds_allowance > 0)
                    .then_some(j.extra_seconds_allowance),
                unit: "seconds".to_owned(),
                detail: None,
            });

            let advisory_base = env_advisory_budget
                .or_else(|| workflow_config.and_then(|cfg| cfg.agent.advisory_token_budget));
            let advisory_limit =
                advisory_base.map(|base| base.saturating_add(j.extra_tokens_allowance));
            let known_used = (!j.usage.has_unknown_usage || j.usage.known_total_tokens > 0)
                .then_some(j.usage.known_total_tokens);
            self.budgets.push(BudgetCeilingView {
                name: "advisory_token_budget".to_owned(),
                enforcement: BudgetEnforcement::Advisory,
                limit: advisory_limit,
                used: known_used,
                extra_allowance: (j.extra_tokens_allowance > 0).then_some(j.extra_tokens_allowance),
                unit: "tokens".to_owned(),
                detail: Some(format!("coverage={}", j.usage.coverage_kind())),
            });
        }

        self.exhausted_limits.clear();
        if self.journal_state == JournalState::BudgetExhausted {
            let reason = self
                .journal
                .as_ref()
                .and_then(|j| j.block_reason.clone())
                .unwrap_or_else(|| "task budget exhausted".to_owned());
            let enforcement = if reason.to_ascii_lowercase().contains("advisory token") {
                BudgetEnforcement::Advisory
            } else {
                BudgetEnforcement::Enforced
            };
            self.exhausted_limits.push(ExhaustedLimitView {
                task_id: self.task.id.as_str().to_owned(),
                identifier: self.task.identifier.clone(),
                kind: "budget_exhausted".to_owned(),
                enforcement,
                reason,
            });
        }

        let exhausted_fallback_reason = self
            .fallback_decisions
            .last()
            .filter(|decision| decision.exhausted)
            .map(|decision| {
                decision
                    .stop_reason
                    .clone()
                    .unwrap_or_else(|| decision.trigger_reason.clone())
            })
            .or_else(|| {
                self.route
                    .as_ref()
                    .filter(|route| {
                        route.ineligible_kind == Some(RouteIneligibleKind::FallbackExhausted)
                    })
                    .and_then(|route| route.reason.clone())
            });
        if let Some(reason) = exhausted_fallback_reason {
            self.exhausted_limits.push(ExhaustedLimitView {
                task_id: self.task.id.as_str().to_owned(),
                identifier: self.task.identifier.clone(),
                kind: "fallback_exhausted".to_owned(),
                enforcement: BudgetEnforcement::Enforced,
                reason,
            });
        }
    }
}

pub fn summarize_counts(views: &[TaskView]) -> TaskSummaryCounts {
    let mut counts = TaskSummaryCounts {
        total: views.len(),
        queued: 0,
        active: 0,
        retry_wait: 0,
        awaiting_human: 0,
        human_review: 0,
        blocked: 0,
        budget_exhausted: 0,
        done: 0,
        canceled: 0,
    };
    for v in views {
        match v.journal_state {
            JournalState::Queued => counts.queued += 1,
            JournalState::Preparing
            | JournalState::Running
            | JournalState::Verifying
            | JournalState::Canceling
            | JournalState::Recovering => counts.active += 1,
            JournalState::RetryWait => counts.retry_wait += 1,
            JournalState::AwaitingHuman => counts.awaiting_human += 1,
            JournalState::HumanReview => counts.human_review += 1,
            JournalState::Blocked => counts.blocked += 1,
            JournalState::BudgetExhausted => counts.budget_exhausted += 1,
            JournalState::Done => counts.done += 1,
            JournalState::Canceled => counts.canceled += 1,
        }
    }
    counts
}

pub fn build_live_status_view(
    project_id: String,
    state_dir: String,
    mut scheduler: SchedulerStatus,
    views: &[TaskView],
) -> StatusView {
    for route in &mut scheduler.route_diagnostics {
        redact_route_reason(route);
    }
    StatusView {
        service_running: scheduler.running,
        snapshot_mode: SNAPSHOT_MODE_LIVE.to_owned(),
        project_id,
        state_dir,
        workflow_digest: Some(scheduler.workflow_digest),
        poll_count: Some(scheduler.poll_count),
        last_poll_at: scheduler.last_poll_at,
        last_candidate_error: scheduler.last_candidate_error,
        last_refresh_error: scheduler.last_refresh_error,
        last_reload_at: scheduler.last_reload_at,
        last_reload_error: scheduler.last_reload_error.map(|err| redact_secrets(&err)),
        pending_reload_authorization: scheduler.pending_reload_authorization,
        provider_security: Default::default(),
        provider_status: scheduler.provider_status,
        provider_statuses: scheduler.provider_statuses,
        default_provider: scheduler.default_provider,
        route_diagnostics: scheduler.route_diagnostics,
        active_workers: scheduler.active_workers,
        max_concurrent_agents: Some(scheduler.max_concurrent_agents),
        reconciliation: Some(scheduler.reconciliation),
        last_cleanup: scheduler.last_cleanup,
        counts: summarize_counts(views),
        recent_stop_reasons: scheduler.recent_stop_reasons,
        budgets: Vec::new(),
        total_usage: None,
        usage_by_stage: Vec::new(),
        usage_by_provider: Vec::new(),
        usage_by_quota_group: Vec::new(),
        active_quota_cooldowns: Vec::new(),
        fallback_decisions: Vec::new(),
        exhausted_limits: Vec::new(),
    }
}

pub fn build_offline_status_view(
    project_id: String,
    state_dir: String,
    meta: ServiceMetaRecord,
    provider_statuses: Vec<ProviderStatus>,
    views: &[TaskView],
) -> StatusView {
    let mut route_diagnostics: Vec<_> = views
        .iter()
        .filter(|view| {
            matches!(
                view.journal_state,
                JournalState::Queued | JournalState::RetryWait
            )
        })
        .filter_map(|view| view.route.as_ref().filter(|route| !route.eligible).cloned())
        .collect();
    route_diagnostics.sort_by(|a, b| {
        a.identifier
            .cmp(&b.identifier)
            .then_with(|| a.task_id.cmp(&b.task_id))
    });
    StatusView {
        service_running: false,
        snapshot_mode: SNAPSHOT_MODE_OFFLINE.to_owned(),
        project_id,
        state_dir,
        workflow_digest: meta.workflow_digest,
        poll_count: None,
        last_poll_at: meta.last_poll_at,
        last_candidate_error: meta.last_candidate_error,
        last_refresh_error: meta.last_refresh_error,
        last_reload_at: meta.last_reload_at,
        last_reload_error: meta.last_reload_error.map(|err| redact_secrets(&err)),
        pending_reload_authorization: meta.pending_reload_authorization,
        provider_security: Default::default(),
        provider_status: provider_statuses
            .iter()
            .find(|status| status.provider == "codex")
            .or(provider_statuses.first())
            .cloned(),
        provider_statuses,
        default_provider: None,
        route_diagnostics,
        active_workers: Vec::new(),
        max_concurrent_agents: None,
        reconciliation: None,
        last_cleanup: None,
        counts: summarize_counts(views),
        recent_stop_reasons: std::collections::BTreeMap::new(),
        budgets: Vec::new(),
        total_usage: None,
        usage_by_stage: Vec::new(),
        usage_by_provider: Vec::new(),
        usage_by_quota_group: Vec::new(),
        active_quota_cooldowns: Vec::new(),
        fallback_decisions: Vec::new(),
        exhausted_limits: Vec::new(),
    }
}

impl StatusView {
    pub fn apply_accounting(
        &mut self,
        usage_report: UsageReport,
        mut active_cooldowns: Vec<QuotaCooldown>,
        mut fallback_decisions: Vec<TaskFallbackSummary>,
        views: &[TaskView],
        workflow_config: Option<&WorkflowConfig>,
        env_advisory_budget: Option<u64>,
    ) {
        for status in &mut self.provider_statuses {
            if let Some(reason) = status.reason.as_mut() {
                *reason = redact_secrets(reason);
            }
        }
        if let Some(status) = self.provider_status.as_mut()
            && let Some(reason) = status.reason.as_mut()
        {
            *reason = redact_secrets(reason);
        }

        let mut total = UsageCoverage::default();
        let mut saw_any_journal = false;
        for view in views {
            if let Some(j) = &view.journal {
                saw_any_journal = true;
                total.merge(j.usage);
            }
        }
        if !saw_any_journal && !usage_report.providers.is_empty() {
            saw_any_journal = true;
            for entry in &usage_report.providers {
                total.merge(entry.usage);
            }
        }
        self.total_usage = saw_any_journal.then(|| UsageSummaryView::from(total));

        self.usage_by_stage = usage_report
            .stages
            .into_iter()
            .map(|entry| StageUsageView {
                stage: entry.stage,
                usage: UsageSummaryView::from(entry.usage),
                task_count: entry.task_count,
            })
            .collect();

        self.usage_by_provider = usage_report
            .providers
            .into_iter()
            .map(|entry| ProviderUsageView {
                provider: entry.provider,
                quota_group: entry.quota_group,
                usage: UsageSummaryView::from(entry.usage),
                task_count: entry.task_count,
            })
            .collect();

        self.usage_by_quota_group = usage_report
            .quota_groups
            .into_iter()
            .map(|mut entry| {
                if let Some(cd) = entry.active_cooldown.as_mut() {
                    cd.reason = redact_secrets(&cd.reason);
                }
                QuotaGroupUsageView {
                    quota_group: entry.quota_group,
                    providers: entry.providers,
                    usage: UsageSummaryView::from(entry.usage),
                    active_cooldown: entry.active_cooldown,
                }
            })
            .collect();

        for cd in &mut active_cooldowns {
            cd.reason = redact_secrets(&cd.reason);
        }
        self.active_quota_cooldowns = active_cooldowns;

        for summary in &mut fallback_decisions {
            redact_fallback_decision(&mut summary.decision);
            for candidate in &mut summary.failed_providers {
                candidate.reason = redact_secrets(&candidate.reason);
            }
        }
        self.fallback_decisions = fallback_decisions;

        // Build exhausted_limits from BudgetExhausted tasks and exhausted fallback decisions.
        let id_map: std::collections::HashMap<&str, &str> = views
            .iter()
            .map(|v| (v.task.id.as_str(), v.task.identifier.as_str()))
            .collect();
        let mut exhausted = Vec::new();
        let mut fallback_exhausted_tasks = std::collections::HashSet::new();
        for view in views {
            if view.journal_state == JournalState::BudgetExhausted {
                let reason = view
                    .journal
                    .as_ref()
                    .and_then(|j| j.block_reason.clone())
                    .unwrap_or_else(|| "task budget exhausted".to_owned());
                let enforcement = if reason.to_ascii_lowercase().contains("advisory token") {
                    BudgetEnforcement::Advisory
                } else {
                    BudgetEnforcement::Enforced
                };
                exhausted.push(ExhaustedLimitView {
                    task_id: view.task.id.as_str().to_owned(),
                    identifier: view.task.identifier.clone(),
                    kind: "budget_exhausted".to_owned(),
                    enforcement,
                    reason,
                });
            }
        }
        for summary in &self.fallback_decisions {
            if summary.decision.exhausted {
                let task_id = summary.decision.task_id.as_str().to_owned();
                let identifier = id_map
                    .get(task_id.as_str())
                    .copied()
                    .unwrap_or(task_id.as_str())
                    .to_owned();
                let reason = summary
                    .decision
                    .stop_reason
                    .clone()
                    .unwrap_or_else(|| summary.decision.trigger_reason.clone());
                fallback_exhausted_tasks.insert(task_id.clone());
                exhausted.push(ExhaustedLimitView {
                    task_id,
                    identifier,
                    kind: "fallback_exhausted".to_owned(),
                    enforcement: BudgetEnforcement::Enforced,
                    reason,
                });
            }
        }
        for route in &self.route_diagnostics {
            if route.ineligible_kind == Some(RouteIneligibleKind::FallbackExhausted)
                && !fallback_exhausted_tasks.contains(route.task_id.as_str())
            {
                exhausted.push(ExhaustedLimitView {
                    task_id: route.task_id.as_str().to_owned(),
                    identifier: route.identifier.clone(),
                    kind: "fallback_exhausted".to_owned(),
                    enforcement: BudgetEnforcement::Enforced,
                    reason: route
                        .reason
                        .clone()
                        .unwrap_or_else(|| "authorized fallback alternatives exhausted".to_owned()),
                });
            }
        }
        exhausted.sort_by(|a, b| {
            a.identifier
                .cmp(&b.identifier)
                .then_with(|| a.kind.cmp(&b.kind))
        });
        self.exhausted_limits = exhausted;

        // Build enforced vs advisory ceiling summary.
        let mut budgets = Vec::new();
        let global_limit = workflow_config
            .map(|cfg| u64::from(cfg.agent.max_concurrent_agents))
            .or_else(|| self.max_concurrent_agents.map(u64::from));
        if let Some(limit) = global_limit {
            budgets.push(BudgetCeilingView {
                name: "max_concurrent_agents".to_owned(),
                enforcement: BudgetEnforcement::Enforced,
                limit: Some(limit),
                used: Some(self.active_workers.len() as u64),
                extra_allowance: None,
                unit: "workers".to_owned(),
                detail: None,
            });
        }
        if let Some(cfg) = workflow_config {
            for (state, limit) in &cfg.agent.max_concurrent_agents_by_state {
                let used = self
                    .active_workers
                    .iter()
                    .filter(|w| w.tracker_state.as_str() == state.as_str())
                    .count() as u64;
                budgets.push(BudgetCeilingView {
                    name: format!("max_concurrent_agents_by_state.{state}"),
                    enforcement: BudgetEnforcement::Enforced,
                    limit: Some(u64::from(*limit)),
                    used: Some(used),
                    extra_allowance: None,
                    unit: "workers".to_owned(),
                    detail: None,
                });
            }
            for (provider, provider_cfg) in &cfg.providers {
                if let Some(limit) = provider_cfg.max_concurrent_agents {
                    let used = self
                        .active_workers
                        .iter()
                        .filter(|w| w.provider == *provider)
                        .count() as u64;
                    budgets.push(BudgetCeilingView {
                        name: format!("provider.{provider}.max_concurrent_agents"),
                        enforcement: BudgetEnforcement::Enforced,
                        limit: Some(u64::from(limit)),
                        used: Some(used),
                        extra_allowance: None,
                        unit: "workers".to_owned(),
                        detail: None,
                    });
                }
            }
            budgets.push(BudgetCeilingView {
                name: "max_task_turns".to_owned(),
                enforcement: BudgetEnforcement::Enforced,
                limit: Some(u64::from(cfg.agent.max_task_turns)),
                used: None,
                extra_allowance: None,
                unit: "turns".to_owned(),
                detail: Some("per task (+ operator extra_turns_allowance)".to_owned()),
            });
            budgets.push(BudgetCeilingView {
                name: "task_timeout_seconds".to_owned(),
                enforcement: BudgetEnforcement::Enforced,
                limit: Some(cfg.agent.task_timeout_seconds),
                used: None,
                extra_allowance: None,
                unit: "seconds".to_owned(),
                detail: Some("per task (+ operator extra_seconds_allowance)".to_owned()),
            });
        }
        let advisory_limit = env_advisory_budget
            .or_else(|| workflow_config.and_then(|cfg| cfg.agent.advisory_token_budget));
        budgets.push(BudgetCeilingView {
            name: "advisory_token_budget".to_owned(),
            enforcement: BudgetEnforcement::Advisory,
            limit: advisory_limit,
            used: None,
            extra_allowance: None,
            unit: "tokens".to_owned(),
            detail: Some(if advisory_limit.is_some() {
                "per task (+ operator extra_tokens_allowance); delayed/partial provider counts"
                    .to_owned()
            } else {
                "unconfigured; provider token reports remain advisory".to_owned()
            }),
        });
        budgets.push(BudgetCeilingView {
            name: "provider_reported_limits".to_owned(),
            enforcement: BudgetEnforcement::Advisory,
            limit: None,
            used: None,
            extra_allowance: None,
            unit: "percent".to_owned(),
            detail: Some(
                "provider-reported quota windows are advisory and may be unknown".to_owned(),
            ),
        });
        self.budgets = budgets;
    }
}

fn redact_fallback_decision(decision: &mut FallbackDecision) {
    decision.trigger_reason = redact_secrets(&decision.trigger_reason);
    if let Some(stop) = decision.stop_reason.as_mut() {
        *stop = redact_secrets(stop);
    }
    for candidate in &mut decision.excluded_candidates {
        candidate.reason = redact_secrets(&candidate.reason);
    }
}

fn redact_route_reason(route: &mut TaskRouteStatus) {
    if let Some(reason) = route.reason.as_mut() {
        *reason = redact_secrets(reason);
    }
}
