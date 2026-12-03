use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use symphony_core::{
    ActiveWorkerSummary, CleanupReport, ExecutionMode, JournalEventRecord, JournalState,
    JournalTaskRecord, ModeSource, ProviderStatus, ReconciliationReport, SchedulerStatus,
    ServiceMetaRecord, Task,
};

use crate::evidence::ReviewRecord;
use crate::logging::redact_secrets;

pub const SNAPSHOT_MODE_LIVE: &str = "live";
pub const SNAPSHOT_MODE_OFFLINE: &str = "offline_last_committed_snapshot";

/// Unified task view combining tracker fields and durable runtime journal metadata.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskView {
    pub service_running: bool,
    pub snapshot_mode: String,
    pub task: Task,
    pub journal_state: JournalState,
    pub journal: Option<JournalTaskRecord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review: Option<ReviewRecord>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskAddView {
    pub service_running: bool,
    pub replayed: bool,
    pub task: Task,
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
    pub provider_status: Option<ProviderStatus>,
    pub active_workers: Vec<ActiveWorkerSummary>,
    pub max_concurrent_agents: Option<u32>,
    pub reconciliation: Option<ReconciliationReport>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_cleanup: Option<CleanupReport>,
    pub counts: TaskSummaryCounts,
    pub recent_stop_reasons: std::collections::BTreeMap<String, String>,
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
        Self {
            service_running,
            snapshot_mode: if service_running {
                SNAPSHOT_MODE_LIVE.to_owned()
            } else {
                SNAPSHOT_MODE_OFFLINE.to_owned()
            },
            task,
            journal_state,
            journal,
            review,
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
    scheduler: SchedulerStatus,
    views: &[TaskView],
) -> StatusView {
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
        last_reload_error: scheduler
            .last_reload_error
            .map(|err| redact_secrets(&err)),
        pending_reload_authorization: scheduler.pending_reload_authorization,
        provider_status: scheduler.provider_status,
        active_workers: scheduler.active_workers,
        max_concurrent_agents: Some(scheduler.max_concurrent_agents),
        reconciliation: Some(scheduler.reconciliation),
        last_cleanup: scheduler.last_cleanup,
        counts: summarize_counts(views),
        recent_stop_reasons: scheduler.recent_stop_reasons,
    }
}

pub fn build_offline_status_view(
    project_id: String,
    state_dir: String,
    meta: ServiceMetaRecord,
    provider_status: Option<ProviderStatus>,
    views: &[TaskView],
) -> StatusView {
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
        provider_status,
        active_workers: Vec::new(),
        max_concurrent_agents: None,
        reconciliation: None,
        last_cleanup: None,
        counts: summarize_counts(views),
        recent_stop_reasons: std::collections::BTreeMap::new(),
    }
}
