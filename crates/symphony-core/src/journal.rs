use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Arc;

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use rusqlite::{OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::agent::{TeardownReceipt, ThreadUsage, UsageCoverage, UsageSnapshot};
use crate::db::{DbError, ProjectDb};
use crate::domain::{Attempt, TaskId, TrackerId, WorkflowDigest};
use crate::interaction::{
    ApprovalGrant, ConsequentialAction, ExecutionMode, InteractionDecision, InteractionRequest,
    InteractionRequestKind, InteractionRequestStatus, LearnStage, LearnState, ModeChangeReceipt,
    ModeChangeTiming, TaskOwner,
};
use crate::policy::{FailureClass, ProviderId, ProviderLimitSnapshot, QuotaGroupId};
use crate::routing::{
    ExcludedCandidate, FallbackDecision, PendingFallbackTransfer, ResolvedRoute, TaskRouteStatus,
};
use crate::tracker::{LocalTrackerTxHook, TrackerError};

const JOURNAL_SCHEMA_COMPONENT: &str = "journal";
const JOURNAL_SCHEMA_VERSION: i64 = 8;
const MAX_EVENTS_PER_TASK: i64 = 500;
const MAX_FALLBACK_DECISIONS_PER_TASK: i64 = 100;
const CHANGES_REQUESTED_RETRY_REASON: &str = "operator requested changes";

/// Full durable lifecycle states owned by the Symphony runtime journal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum JournalState {
    Queued,
    Preparing,
    Running,
    Verifying,
    RetryWait,
    AwaitingHuman,
    HumanReview,
    Blocked,
    BudgetExhausted,
    Canceling,
    Recovering,
    Done,
    Canceled,
}

impl JournalState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "Queued",
            Self::Preparing => "Preparing",
            Self::Running => "Running",
            Self::Verifying => "Verifying",
            Self::RetryWait => "RetryWait",
            Self::AwaitingHuman => "AwaitingHuman",
            Self::HumanReview => "HumanReview",
            Self::Blocked => "Blocked",
            Self::BudgetExhausted => "BudgetExhausted",
            Self::Canceling => "Canceling",
            Self::Recovering => "Recovering",
            Self::Done => "Done",
            Self::Canceled => "Canceled",
        }
    }

    pub const fn is_live(self) -> bool {
        matches!(
            self,
            Self::Preparing | Self::Running | Self::Verifying | Self::Canceling
        )
    }

    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Done | Self::Canceled)
    }

    pub const fn is_halted(self) -> bool {
        matches!(
            self,
            Self::AwaitingHuman | Self::HumanReview | Self::Blocked | Self::BudgetExhausted
        )
    }
}

impl fmt::Display for JournalState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for JournalState {
    type Err = JournalError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "Queued" => Ok(Self::Queued),
            "Preparing" => Ok(Self::Preparing),
            "Running" => Ok(Self::Running),
            "Verifying" => Ok(Self::Verifying),
            "RetryWait" => Ok(Self::RetryWait),
            "AwaitingHuman" => Ok(Self::AwaitingHuman),
            "HumanReview" => Ok(Self::HumanReview),
            "Blocked" => Ok(Self::Blocked),
            "BudgetExhausted" => Ok(Self::BudgetExhausted),
            "Canceling" => Ok(Self::Canceling),
            "Recovering" => Ok(Self::Recovering),
            "Done" => Ok(Self::Done),
            "Canceled" => Ok(Self::Canceled),
            other => Err(JournalError::CorruptState {
                detail: format!("unknown journal state `{other}`"),
            }),
        }
    }
}

#[derive(Debug, Error)]
pub enum JournalError {
    #[error(transparent)]
    Db(#[from] DbError),

    #[error("SQLite error: {0}")]
    Sqlite(#[from] rusqlite::Error),

    #[error(transparent)]
    Tracker(#[from] TrackerError),

    #[error("task `{task_id}` is not admissible for dispatch: {reason}")]
    NotAdmissible { task_id: String, reason: String },

    #[error("task `{task_id}` already has an active generation")]
    AlreadyClaimed { task_id: String },

    #[error("task `{task_id}` is fenced and requires independent proof of teardown: {reason}")]
    Fenced { task_id: String, reason: String },

    #[error("task `{task_id}` generation {generation} is stale (current is {current})")]
    StaleGeneration {
        task_id: String,
        generation: u64,
        current: u64,
    },

    #[error("task `{task_id}` exhausted its execution allowance: {reason}")]
    BudgetExhausted { task_id: String, reason: String },

    #[error("invalid journal transition for task `{task_id}` from `{from}`: {reason}")]
    InvalidTransition {
        task_id: String,
        from: String,
        reason: String,
    },

    #[error("stale revision for task `{task_id}`: expected {expected}, actual {actual}")]
    StaleRevision {
        task_id: String,
        expected: u64,
        actual: u64,
    },

    #[error("ownership conflict for task `{task_id}`: {reason}")]
    OwnershipConflict { task_id: String, reason: String },

    #[error(
        "obsolete or unknown interaction request `{request_id}` for task `{task_id}`: {reason}"
    )]
    ObsoleteRequest {
        task_id: String,
        request_id: String,
        reason: String,
    },

    #[error("unsupported operation: {reason}")]
    UnsupportedOperation { reason: String },

    #[error("corrupt journal state: {detail}")]
    CorruptState { detail: String },
}

/// Durable orchestration state for one `(tracker_id, task_id)` pair.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JournalTaskRecord {
    pub tracker_id: TrackerId,
    pub task_id: TaskId,
    pub state: JournalState,
    pub journal_revision: u64,
    pub current_generation: u64,
    pub claimed_generation: Option<u64>,
    pub tracker_revision_at_claim: Option<u64>,
    pub base_commit: Option<String>,
    pub worktree_path: Option<PathBuf>,
    pub worktree_identity: Option<String>,
    pub workflow_digest: Option<WorkflowDigest>,
    pub cumulative_attempts: u32,
    pub task_turns_used: u32,
    pub extra_turns_allowance: u32,
    pub active_execution_ms: u64,
    pub extra_seconds_allowance: u64,
    pub extra_tokens_allowance: u64,
    pub failure_count: u32,
    pub operator_retry_budget: u32,
    pub retry_due_at: Option<DateTime<Utc>>,
    pub retry_reason: Option<String>,
    pub retry_is_recheck: bool,
    pub block_reason: Option<String>,
    pub fenced: bool,
    pub controller_feedback: Option<String>,
    pub verified_content_digest: Option<String>,
    pub evidence_path: Option<PathBuf>,
    pub session_id: Option<String>,
    pub thread_id: Option<String>,
    pub turn_id: Option<String>,
    pub usage: UsageCoverage,
    pub last_activity_at: Option<DateTime<Utc>>,
    pub updated_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_hook: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_hook_generation: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interrupted_hook: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cleanup_state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cleanup_reason: Option<String>,
    #[serde(default)]
    pub effective_mode: ExecutionMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_mode_override: Option<ExecutionMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_mode: Option<ExecutionMode>,
    #[serde(default)]
    pub owner: TaskOwner,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_task_id: Option<TaskId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub edit_workspace_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_request: Option<InteractionRequest>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval_grant: Option<ApprovalGrant>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub learn_state: Option<LearnState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pinned_route: Option<ResolvedRoute>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub route_status: Option<TaskRouteStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_fallback_transfer: Option<PendingFallbackTransfer>,
}

/// Durable history row for one monotonic attempt generation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GenerationRecord {
    pub tracker_id: TrackerId,
    pub task_id: TaskId,
    pub generation: u64,
    pub active: bool,
    pub state: JournalState,
    pub attempt_number: u32,
    pub workflow_digest: WorkflowDigest,
    pub base_commit: Option<String>,
    pub worktree_path: Option<PathBuf>,
    pub worktree_identity: Option<String>,
    pub session_id: Option<String>,
    pub thread_id: Option<String>,
    pub turn_id: Option<String>,
    pub started_at: DateTime<Utc>,
    pub ended_at: Option<DateTime<Utc>>,
    pub outcome: Option<String>,
    pub teardown_confirmed_at: Option<DateTime<Utc>>,
    pub teardown_exit_status: Option<i32>,
    pub teardown_signal: Option<i32>,
    pub teardown_group_disappeared: Option<bool>,
    pub teardown_receipt_path: Option<PathBuf>,
    pub teardown_receipt_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pinned_route: Option<ResolvedRoute>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stage: Option<UsageStage>,
}

/// Structured durable log entry persisted per task (bounded retention).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JournalEventRecord {
    pub id: i64,
    pub tracker_id: TrackerId,
    pub task_id: TaskId,
    pub generation: Option<u64>,
    pub session_id: Option<String>,
    pub turn_id: Option<String>,
    pub level: String,
    pub event_kind: String,
    pub message: String,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderHealth {
    Ok,
    RateLimited,
    Suspended,
}

impl ProviderHealth {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::RateLimited => "rate_limited",
            Self::Suspended => "suspended",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProviderStatus {
    pub provider: String,
    pub health: ProviderHealth,
    pub reason: Option<String>,
    pub rate_limit_reset_at: Option<DateTime<Utc>>,
    pub updated_at: DateTime<Utc>,
    #[serde(default)]
    pub limits: Option<ProviderLimitSnapshot>,
}

pub(crate) struct RoutingProviderStatus {
    pub status: ProviderStatus,
    pub precheck_failure: Option<FailureClass>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuotaCooldown {
    pub quota_group: QuotaGroupId,
    pub source_provider: ProviderId,
    pub reason: String,
    pub reset_at: Option<DateTime<Utc>>,
    pub updated_at: DateTime<Utc>,
}

/// Execution stage deterministically attributed to an attempt generation and its usage.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UsageStage {
    Initial,
    Retry,
    Rework,
    Fallback,
}

impl UsageStage {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Initial => "initial",
            Self::Retry => "retry",
            Self::Rework => "rework",
            Self::Fallback => "fallback",
        }
    }
}

impl fmt::Display for UsageStage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for UsageStage {
    type Err = JournalError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "initial" => Ok(Self::Initial),
            "retry" => Ok(Self::Retry),
            "rework" => Ok(Self::Rework),
            "fallback" => Ok(Self::Fallback),
            other => Err(JournalError::CorruptState {
                detail: format!("unknown usage stage `{other}`"),
            }),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskProviderUsage {
    pub provider: ProviderId,
    pub quota_group: Option<QuotaGroupId>,
    pub usage: UsageCoverage,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskStageUsage {
    pub stage: UsageStage,
    pub usage: UsageCoverage,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub by_provider: Vec<TaskProviderUsage>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StageUsageSummary {
    pub stage: UsageStage,
    pub usage: UsageCoverage,
    pub task_count: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct ChainUsageSummary {
    pub task_count: usize,
    pub usage: UsageCoverage,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stages: Vec<TaskStageUsage>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub providers: Vec<TaskProviderUsage>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProviderUsageSummary {
    pub provider: ProviderId,
    pub quota_group: Option<QuotaGroupId>,
    pub usage: UsageCoverage,
    pub task_count: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuotaGroupUsageSummary {
    pub quota_group: QuotaGroupId,
    pub providers: Vec<ProviderId>,
    pub usage: UsageCoverage,
    pub active_cooldown: Option<QuotaCooldown>,
}

#[derive(Debug, Default)]
pub struct UsageReport {
    pub tasks: BTreeMap<TaskId, Vec<TaskProviderUsage>>,
    pub providers: Vec<ProviderUsageSummary>,
    pub quota_groups: Vec<QuotaGroupUsageSummary>,
    pub stages: Vec<StageUsageSummary>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskFallbackSummary {
    pub decision: FallbackDecision,
    pub failed_providers: Vec<ExcludedCandidate>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct ServiceMetaRecord {
    pub workflow_digest: Option<String>,
    pub last_poll_at: Option<DateTime<Utc>>,
    pub last_candidate_error: Option<String>,
    pub last_refresh_error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_reload_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_reload_error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_reload_authorization: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub global_mode: Option<ExecutionMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_mode: Option<ExecutionMode>,
    pub updated_at: Option<DateTime<Utc>>,
}

/// Request to atomically admit and claim a task generation in SQLite.
#[derive(Debug, Clone)]
pub struct ClaimRequest {
    pub tracker_id: TrackerId,
    pub task_id: TaskId,
    pub expected_tracker_revision: u64,
    pub expected_retry_generation: Option<u64>,
    pub required_labels: Vec<String>,
    pub workflow_digest: WorkflowDigest,
    pub max_task_turns: u32,
    pub task_timeout_seconds: u64,
    pub resolved_route: Option<ResolvedRoute>,
    pub now: DateTime<Utc>,
}

/// Proof of an atomically committed journal claim.
#[derive(Debug, Clone)]
pub struct ClaimReceipt {
    pub generation: u64,
    pub attempt: Attempt,
    pub stage: UsageStage,
    pub record: JournalTaskRecord,
}

/// Request for operator `task retry`.
#[derive(Debug, Clone, Default)]
pub struct OperatorRetryRequest {
    pub changes: Option<String>,
    pub add_turns: Option<u32>,
    pub add_seconds: Option<u64>,
    pub add_tokens: Option<u64>,
    pub expected_revision: Option<u64>,
    pub teardown_proof_verified: bool,
}

/// Result of `Journal::request_cancel`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CancelOutcome {
    /// No worker was running; journal and local tracker were atomically finalized to `Canceled`.
    CanceledNow,
    /// Task was already `Canceled`.
    AlreadyCanceled,
    /// A worker may exist; journal transitioned to `Canceling` for `generation`.
    Canceling { generation: u64 },
}

/// Summary of startup reconciliation actions (supports Milestone B and C3).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconciliationReport {
    pub finalized_canceled: Vec<TaskId>,
    pub recovered_to_retry: Vec<TaskId>,
    pub fenced_blocked: Vec<TaskId>,
    #[serde(default)]
    pub locked_recovering: Vec<TaskId>,
    #[serde(default)]
    pub interrupted_hooks: Vec<TaskId>,
    #[serde(default)]
    pub interrupted_cleanups: Vec<TaskId>,
}

/// Parameters for seeding a task into a specific durable journal state in tests/fixtures.
#[derive(Debug, Clone)]
pub struct SeedJournalTask {
    pub tracker_id: TrackerId,
    pub task_id: TaskId,
    pub state: JournalState,
    pub current_generation: u64,
    pub claimed_generation: Option<u64>,
    pub failure_count: u32,
    pub task_turns_used: u32,
    pub retry_due_at: Option<DateTime<Utc>>,
    pub block_reason: Option<String>,
    pub fenced: bool,
    pub verified_content_digest: Option<String>,
    pub evidence_path: Option<PathBuf>,
    pub worktree_path: Option<PathBuf>,
    pub base_commit: Option<String>,
    pub now: DateTime<Utc>,
}

/// Pure exponential failure backoff calculation: `base * 2^(retry_number - 1)`
/// clamped to `max_seconds`, saturating on overflow.
pub fn compute_failure_backoff_seconds(
    retry_number: u32,
    base_seconds: u64,
    max_seconds: u64,
) -> u64 {
    let shift = retry_number.saturating_sub(1).min(63);
    let multiplier = 1u64.checked_shl(shift).unwrap_or(u64::MAX);
    base_seconds.saturating_mul(multiplier).min(max_seconds)
}

/// Durable SQLite runtime journal shared across scheduler, CLI, and Milestone C/D hooks.
#[derive(Debug, Clone)]
pub struct Journal {
    db: ProjectDb,
}

impl Journal {
    /// Creates or migrates the journal tables inside `db`.
    pub fn new(db: ProjectDb) -> Result<Self, JournalError> {
        db.ensure_component_schema(
            JOURNAL_SCHEMA_COMPONENT,
            JOURNAL_SCHEMA_VERSION,
            |tx, current| {
                if current < 1 {
                    tx.execute_batch(JOURNAL_SCHEMA_V1)?;
                }
                if current < 2 {
                    tx.execute_batch(JOURNAL_SCHEMA_V2)?;
                }
                if current < 3 {
                    tx.execute_batch(JOURNAL_SCHEMA_V3)?;
                }
                if current < 4 {
                    tx.execute_batch(JOURNAL_SCHEMA_V4)?;
                }
                if current < 5 {
                    tx.execute_batch(JOURNAL_SCHEMA_V5)?;
                }
                if current < 6 {
                    tx.execute_batch(JOURNAL_SCHEMA_V6)?;
                }
                if current < 7 {
                    migrate_journal_v7(tx)?;
                }
                if current < 8 {
                    migrate_journal_v8(tx)?;
                }
                Ok(())
            },
        )?;
        Ok(Self { db })
    }

    /// Wraps an existing read-only database handle without running migrations.
    pub fn from_read_only(db: ProjectDb) -> Self {
        Self { db }
    }

    pub fn db(&self) -> &ProjectDb {
        &self.db
    }

    /// Reads the journal record for `(tracker_id, task_id)` if present.
    pub async fn get_task(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
    ) -> Result<Option<JournalTaskRecord>, JournalError> {
        let tracker_id = tracker_id.as_str().to_owned();
        let task_id = task_id.as_str().to_owned();
        self.db
            .interact(move |conn| load_task_record(conn, &tracker_id, &task_id))
            .await
    }

    /// Synchronous variant of `get_task` for offline CLI reads.
    pub fn get_task_blocking(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
    ) -> Result<Option<JournalTaskRecord>, JournalError> {
        let tracker_id = tracker_id.as_str().to_owned();
        let task_id = task_id.as_str().to_owned();
        self.db
            .interact_blocking(move |conn| load_task_record(conn, &tracker_id, &task_id))
    }

    /// Lists all journal task records for `tracker_id`.
    pub async fn list_tasks(
        &self,
        tracker_id: &TrackerId,
    ) -> Result<Vec<JournalTaskRecord>, JournalError> {
        let tracker_id = tracker_id.as_str().to_owned();
        self.db
            .interact(move |conn| load_all_task_records(conn, &tracker_id))
            .await
    }

    /// Synchronous variant of `list_tasks` for offline CLI reads.
    pub fn list_tasks_blocking(
        &self,
        tracker_id: &TrackerId,
    ) -> Result<Vec<JournalTaskRecord>, JournalError> {
        let tracker_id = tracker_id.as_str().to_owned();
        self.db
            .interact_blocking(move |conn| load_all_task_records(conn, &tracker_id))
    }

    /// Lists all monotonic generations recorded for a task.
    pub async fn list_generations(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
    ) -> Result<Vec<GenerationRecord>, JournalError> {
        let tracker_id = tracker_id.as_str().to_owned();
        let task_id = task_id.as_str().to_owned();
        self.db
            .interact(move |conn| {
                let has_v4 = journal_has_routing_columns(conn);
                let has_v8 = journal_has_v8_stage_accounting(conn);
                let sql = if has_v8 {
                    "SELECT tracker_id, task_id, generation, active, state, attempt_number,
                            workflow_digest, base_commit, worktree_path, worktree_identity,
                            session_id, thread_id, turn_id, started_at, ended_at, outcome,
                            teardown_confirmed_at, teardown_exit_status, teardown_signal,
                            teardown_group_disappeared, teardown_receipt_path, teardown_receipt_sha256,
                            pinned_route_json, stage
                     FROM journal_generations
                     WHERE tracker_id = ?1 AND task_id = ?2
                     ORDER BY generation ASC"
                } else if has_v4 {
                    "SELECT tracker_id, task_id, generation, active, state, attempt_number,
                            workflow_digest, base_commit, worktree_path, worktree_identity,
                            session_id, thread_id, turn_id, started_at, ended_at, outcome,
                            teardown_confirmed_at, teardown_exit_status, teardown_signal,
                            teardown_group_disappeared, teardown_receipt_path, teardown_receipt_sha256,
                            pinned_route_json, NULL
                     FROM journal_generations
                     WHERE tracker_id = ?1 AND task_id = ?2
                     ORDER BY generation ASC"
                } else {
                    "SELECT tracker_id, task_id, generation, active, state, attempt_number,
                            workflow_digest, base_commit, worktree_path, worktree_identity,
                            session_id, thread_id, turn_id, started_at, ended_at, outcome,
                            teardown_confirmed_at, teardown_exit_status, teardown_signal,
                            teardown_group_disappeared, teardown_receipt_path, teardown_receipt_sha256,
                            NULL, NULL
                     FROM journal_generations
                     WHERE tracker_id = ?1 AND task_id = ?2
                     ORDER BY generation ASC"
                };
                let mut stmt = conn.prepare(sql)?;
                let rows = stmt.query_map(params![tracker_id, task_id], parse_generation_row)?;
                let mut out = Vec::new();
                for row in rows {
                    out.push(row?);
                }
                Ok(out)
            })
            .await
    }

    /// Lists per-thread cumulative high-water marks for a task.
    pub async fn list_thread_usage(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
    ) -> Result<Vec<ThreadUsage>, JournalError> {
        let tracker_id = tracker_id.as_str().to_owned();
        let task_id = task_id.as_str().to_owned();
        self.db
            .interact(move |conn| {
                let mut stmt = conn.prepare(
                    "SELECT thread_id, high_water_input_tokens, high_water_output_tokens,
                            high_water_total_tokens, last_reported_total_tokens,
                            reset_anomaly_detected, updated_at
                     FROM journal_thread_usage
                     WHERE tracker_id = ?1 AND task_id = ?2
                     ORDER BY thread_id ASC",
                )?;
                let rows = stmt.query_map(params![tracker_id, task_id], |row| {
                    let updated_str: String = row.get(6)?;
                    Ok(ThreadUsage {
                        thread_id: row.get(0)?,
                        high_water_input_tokens: row.get::<_, i64>(1)? as u64,
                        high_water_output_tokens: row.get::<_, i64>(2)? as u64,
                        high_water_total_tokens: row.get::<_, i64>(3)? as u64,
                        last_reported_total_tokens: row.get::<_, Option<i64>>(4)?.map(|v| v as u64),
                        reset_anomaly_detected: row.get::<_, i64>(5)? != 0,
                        updated_at: parse_rfc3339(&updated_str),
                    })
                })?;
                let mut out = Vec::new();
                for row in rows {
                    out.push(row?);
                }
                Ok(out)
            })
            .await
    }

    /// Lists recent structured events for a task (newest last, capped at `limit`).
    pub async fn list_events(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        limit: usize,
    ) -> Result<Vec<JournalEventRecord>, JournalError> {
        let tracker_id = tracker_id.as_str().to_owned();
        let task_id = task_id.as_str().to_owned();
        self.db
            .interact(move |conn| load_task_events(conn, &tracker_id, &task_id, limit))
            .await
    }

    /// Synchronous variant of `list_events` for offline CLI `logs`.
    pub fn list_events_blocking(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        limit: usize,
    ) -> Result<Vec<JournalEventRecord>, JournalError> {
        let tracker_id = tracker_id.as_str().to_owned();
        let task_id = task_id.as_str().to_owned();
        self.db
            .interact_blocking(move |conn| load_task_events(conn, &tracker_id, &task_id, limit))
    }

    /// Appends a bounded structured log entry for a task.
    #[allow(clippy::too_many_arguments)]
    pub async fn append_event(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        generation: Option<u64>,
        session_id: Option<String>,
        turn_id: Option<String>,
        level: &str,
        event_kind: &str,
        message: String,
        now: DateTime<Utc>,
    ) -> Result<(), JournalError> {
        let tracker_id = tracker_id.as_str().to_owned();
        let task_id = task_id.as_str().to_owned();
        let level = level.to_owned();
        let event_kind = event_kind.to_owned();
        self.db
            .interact(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                insert_event_tx(
                    &tx,
                    &tracker_id,
                    &task_id,
                    generation,
                    session_id.as_deref(),
                    turn_id.as_deref(),
                    &level,
                    &event_kind,
                    &message,
                    now,
                )?;
                tx.commit()?;
                Ok(())
            })
            .await
    }

    /// Seeds a durable journal task record (for tests, fixtures, and Milestone C/D/E harness setup).
    pub async fn seed_task_record(
        &self,
        seed: SeedJournalTask,
    ) -> Result<JournalTaskRecord, JournalError> {
        self.db
            .interact(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let now_str = seed.now.to_rfc3339();
                tx.execute(
                    "INSERT INTO journal_tasks (
                        tracker_id, task_id, state, journal_revision, current_generation,
                        claimed_generation, base_commit, worktree_path, cumulative_attempts,
                        task_turns_used, failure_count, retry_due_at, block_reason, fenced,
                        verified_content_digest, evidence_path, updated_at
                    ) VALUES (?1, ?2, ?3, 1, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16)
                    ON CONFLICT(tracker_id, task_id) DO UPDATE SET
                        state = excluded.state,
                        current_generation = excluded.current_generation,
                        claimed_generation = excluded.claimed_generation,
                        base_commit = excluded.base_commit,
                        worktree_path = excluded.worktree_path,
                        task_turns_used = excluded.task_turns_used,
                        failure_count = excluded.failure_count,
                        retry_due_at = excluded.retry_due_at,
                        block_reason = excluded.block_reason,
                        fenced = excluded.fenced,
                        verified_content_digest = excluded.verified_content_digest,
                        evidence_path = excluded.evidence_path,
                        updated_at = excluded.updated_at",
                    params![
                        seed.tracker_id.as_str(),
                        seed.task_id.as_str(),
                        seed.state.as_str(),
                        seed.current_generation as i64,
                        seed.claimed_generation.map(|g| g as i64),
                        seed.base_commit,
                        seed.worktree_path.as_ref().map(|p| p.to_string_lossy().into_owned()),
                        seed.current_generation as i64,
                        seed.task_turns_used as i64,
                        seed.failure_count as i64,
                        seed.retry_due_at.map(|ts| ts.to_rfc3339()),
                        seed.block_reason,
                        i64::from(seed.fenced),
                        seed.verified_content_digest,
                        seed.evidence_path.as_ref().map(|p| p.to_string_lossy().into_owned()),
                        now_str,
                    ],
                )?;
                let record = load_task_record(&tx, seed.tracker_id.as_str(), seed.task_id.as_str())?
                    .ok_or_else(|| JournalError::CorruptState {
                        detail: "seeded record vanished".to_owned(),
                    })?;
                tx.commit()?;
                Ok(record)
            })
            .await
    }

    /// Atomically revalidates local tracker preconditions (if hooked), checks journal
    /// admission rules, verifies task-wide allowances, enforces the unique active
    /// generation constraint, and commits a new `Preparing` generation in one transaction.
    pub async fn claim_task_atomic(
        &self,
        req: ClaimRequest,
        tx_hook: Option<Arc<dyn LocalTrackerTxHook>>,
    ) -> Result<ClaimReceipt, JournalError> {
        self.claim_routed_task_atomic(req, tx_hook, None).await
    }

    pub(crate) async fn claim_routed_task_atomic(
        &self,
        req: ClaimRequest,
        tx_hook: Option<Arc<dyn LocalTrackerTxHook>>,
        fallback: Option<FallbackDecision>,
    ) -> Result<ClaimReceipt, JournalError> {
        self.db
            .interact(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let tracker_str = req.tracker_id.as_str();
                let task_str = req.task_id.as_str();
                let now_str = req.now.to_rfc3339();

                // 1. Revalidate local tracker revision, Open state, labels, and dispatchability
                //    in the exact same serialized SQLite transaction.
                if let Some(hook) = tx_hook.as_deref() {
                    hook.verify_claim_preconditions_in_tx(
                        &tx,
                        &req.task_id,
                        req.expected_tracker_revision,
                        &req.required_labels,
                    )?;
                }

                // 2. Load existing journal row (if any) and enforce admission rules.
                let existing = load_task_record(&tx, tracker_str, task_str)?;
                let prev_retry_reason = existing
                    .as_ref()
                    .and_then(|rec| rec.retry_reason.clone());
                let mut native_grant_current = false;
                let mut fallback_transfer_active = false;
                let (
                    prev_gen,
                    cumulative_attempts,
                    task_turns_used,
                    extra_turns,
                    active_exec_ms,
                    extra_secs,
                ) = match existing {
                    None => {
                        if req.expected_retry_generation.is_some() {
                            return Err(JournalError::NotAdmissible {
                                task_id: task_str.to_owned(),
                                reason: "expected RetryWait reservation but task has no journal entry"
                                    .to_owned(),
                            });
                        }
                        (0u64, 0u32, 0u32, 0u32, 0u64, 0u64)
                    }
                    Some(rec) => {
                        if rec.fenced {
                            return Err(JournalError::Fenced {
                                task_id: task_str.to_owned(),
                                reason: rec
                                    .block_reason
                                    .unwrap_or_else(|| "task workspace is fenced".to_owned()),
                            });
                        }
                        match rec.state {
                            JournalState::Queued => {
                                if rec.claimed_generation.is_some() {
                                    return Err(JournalError::AlreadyClaimed {
                                        task_id: task_str.to_owned(),
                                    });
                                }
                                if req.expected_retry_generation.is_some() {
                                    return Err(JournalError::NotAdmissible {
                                        task_id: task_str.to_owned(),
                                        reason: "expected RetryWait generation for a Queued task"
                                            .to_owned(),
                                    });
                                }
                            }
                            JournalState::RetryWait => {
                                let Some(expected_gen) = req.expected_retry_generation else {
                                    return Err(JournalError::NotAdmissible {
                                        task_id: task_str.to_owned(),
                                        reason: "RetryWait task requires matching retry generation reservation"
                                            .to_owned(),
                                    });
                                };
                                if rec.claimed_generation != Some(expected_gen) {
                                    return Err(JournalError::StaleGeneration {
                                        task_id: task_str.to_owned(),
                                        generation: expected_gen,
                                        current: rec.claimed_generation.unwrap_or(0),
                                    });
                                }
                                let Some(due_at) = rec.retry_due_at else {
                                    return Err(JournalError::NotAdmissible {
                                        task_id: task_str.to_owned(),
                                        reason: "RetryWait task has no retry_due_at timestamp"
                                            .to_owned(),
                                    });
                                };
                                if req.now < due_at {
                                    return Err(JournalError::NotAdmissible {
                                        task_id: task_str.to_owned(),
                                        reason: format!(
                                            "retry not yet due until {}",
                                            due_at.to_rfc3339()
                                        ),
                                    });
                                }
                            }
                            other => {
                                return Err(JournalError::NotAdmissible {
                                    task_id: task_str.to_owned(),
                                    reason: format!("task is in non-admissible journal state `{other}`"),
                                });
                            }
                        }

                        if let Some(transfer) = rec.pending_fallback_transfer.as_ref() {
                            let valid_decision = fallback.as_ref().is_some_and(|decision| {
                                !decision.exhausted && decision.chosen_route == req.resolved_route
                            });
                            if !valid_decision {
                                return Err(JournalError::NotAdmissible {
                                    task_id: task_str.to_owned(),
                                    reason: "pending fallback transfer requires a matching authorized fallback decision".to_owned(),
                                });
                            }
                            if !generation_teardown_confirmed(
                                &tx,
                                tracker_str,
                                task_str,
                                transfer.failed_generation,
                            )? {
                                return Err(JournalError::Fenced {
                                    task_id: task_str.to_owned(),
                                    reason: format!(
                                        "cannot transfer from generation {} without confirmed teardown receipt",
                                        transfer.failed_generation
                                    ),
                                });
                            }
                            fallback_transfer_active = true;
                        } else if rec.pinned_route.is_some()
                            && rec.pinned_route != req.resolved_route
                        {
                            return Err(JournalError::NotAdmissible {
                                task_id: task_str.to_owned(),
                                reason: "claim does not match the pinned route".to_owned(),
                            });
                        }

                        native_grant_current = !fallback_transfer_active
                            && rec.workflow_digest.as_ref() == Some(&req.workflow_digest)
                            && rec.tracker_revision_at_claim == Some(req.expected_tracker_revision);
                        (
                            rec.current_generation,
                            rec.cumulative_attempts,
                            rec.task_turns_used,
                            rec.extra_turns_allowance,
                            rec.active_execution_ms,
                            rec.extra_seconds_allowance,
                        )
                    }
                };

                // 3. Enforce task-wide turn and execution time budgets before claiming.
                let allowed_turns = req.max_task_turns.saturating_add(extra_turns);
                let allowed_ms = req
                    .task_timeout_seconds
                    .saturating_add(extra_secs)
                    .saturating_mul(1000);
                if task_turns_used >= allowed_turns {
                    let reason = format!(
                        "task turn allowance exhausted ({task_turns_used}/{allowed_turns})"
                    );
                    mark_budget_exhausted_tx(&tx, tracker_str, task_str, &reason, &now_str)?;
                    tx.commit()?;
                    return Err(JournalError::BudgetExhausted {
                        task_id: task_str.to_owned(),
                        reason,
                    });
                }
                if active_exec_ms >= allowed_ms {
                    let reason = format!(
                        "task execution time allowance exhausted ({active_exec_ms}ms/{allowed_ms}ms)"
                    );
                    mark_budget_exhausted_tx(&tx, tracker_str, task_str, &reason, &now_str)?;
                    tx.commit()?;
                    return Err(JournalError::BudgetExhausted {
                        task_id: task_str.to_owned(),
                        reason,
                    });
                }

                // 4. Allocate monotonic generation and commit claim.
                let next_gen = prev_gen.saturating_add(1);
                let attempt = if cumulative_attempts == 0 {
                    Attempt::First
                } else {
                    Attempt::retry(cumulative_attempts).unwrap_or(Attempt::First)
                };
                let attempt_number = attempt.number().unwrap_or(0);
                let new_cumulative_attempts = cumulative_attempts.saturating_add(1);
                let stage = if fallback_transfer_active
                    || fallback
                        .as_ref()
                        .is_some_and(|decision| !decision.exhausted && decision.chosen_route.is_some())
                {
                    UsageStage::Fallback
                } else if prev_retry_reason.as_deref() == Some(CHANGES_REQUESTED_RETRY_REASON) {
                    UsageStage::Rework
                } else if cumulative_attempts == 0 {
                    UsageStage::Initial
                } else {
                    UsageStage::Retry
                };

                let pinned_route_json = req
                    .resolved_route
                    .as_ref()
                    .and_then(|r| serde_json::to_string(r).ok());
                tx.execute(
                    "INSERT INTO journal_tasks (
                        tracker_id, task_id, state, journal_revision, current_generation,
                        claimed_generation, tracker_revision_at_claim, workflow_digest,
                        cumulative_attempts, last_activity_at, updated_at,
                        pinned_route_json
                    ) VALUES (?1, ?2, 'Preparing', 1, ?3, ?3, ?4, ?5, ?6, ?7, ?7, ?8)
                    ON CONFLICT(tracker_id, task_id) DO UPDATE SET
                        state = 'Preparing',
                        current_generation = ?3,
                        claimed_generation = ?3,
                        tracker_revision_at_claim = ?4,
                        workflow_digest = ?5,
                        cumulative_attempts = ?6,
                        retry_due_at = NULL,
                        retry_reason = NULL,
                        retry_is_recheck = 0,
                        block_reason = NULL,
                        session_id = NULL,
                        thread_id = NULL,
                        turn_id = NULL,
                        last_activity_at = ?7,
                        updated_at = ?7,
                        pinned_route_json = COALESCE(?8, journal_tasks.pinned_route_json)",
                    params![
                        tracker_str,
                        task_str,
                        next_gen as i64,
                        req.expected_tracker_revision as i64,
                        req.workflow_digest.as_str(),
                        new_cumulative_attempts as i64,
                        now_str,
                        pinned_route_json,
                    ],
                )?;

                if let Some(route) = &req.resolved_route {
                    store_route_status(
                        &tx,
                        tracker_str,
                        &TaskRouteStatus::eligible(
                            req.task_id.clone(),
                            req.task_id.as_str().to_owned(),
                            route,
                            req.now,
                        ),
                    )?;
                }

                // Unique partial index `idx_journal_generations_one_active` enforces
                // at most one active generation per `(tracker_id, task_id)` at the DB level.
                let insert_res = tx.execute(
                    "INSERT INTO journal_generations (
                        tracker_id, task_id, generation, active, state, attempt_number,
                        workflow_digest, started_at, pinned_route_json, stage
                    ) VALUES (?1, ?2, ?3, 1, 'Preparing', ?4, ?5, ?6, ?7, ?8)",
                    params![
                        tracker_str,
                        task_str,
                        next_gen as i64,
                        attempt_number as i64,
                        req.workflow_digest.as_str(),
                        now_str,
                        pinned_route_json,
                        stage.as_str(),
                    ],
                );
                if let Err(err) = insert_res {
                    if is_unique_constraint(&err) {
                        return Err(JournalError::AlreadyClaimed {
                            task_id: task_str.to_owned(),
                        });
                    }
                    return Err(JournalError::Sqlite(err));
                }

                if let Some(mut decision) = fallback {
                    decision.generation = Some(next_gen);
                    store_fallback_decision(&tx, &decision)?;
                }
                if fallback_transfer_active {
                    clear_pending_fallback_transfer_tx(&tx, tracker_str, task_str, &now_str)?;
                }

                insert_event_tx(
                    &tx,
                    tracker_str,
                    task_str,
                    Some(next_gen),
                    None,
                    None,
                    "info",
                    "claimed",
                    &format!(
                        "claimed generation {next_gen} ({attempt}) at tracker revision {}",
                        req.expected_tracker_revision
                    ),
                    req.now,
                )?;

                let mut record = load_task_record(&tx, tracker_str, task_str)?.ok_or_else(|| {
                    JournalError::CorruptState {
                        detail: "claimed task missing after insert".to_owned(),
                    }
                })?;
                if fallback_transfer_active
                    || record
                        .approval_grant
                        .as_ref()
                        .is_some_and(|grant| grant.native_approval.is_some())
                {
                    // A crash before replay or a provider switch requires fresh approval so
                    // prior provider grants never leak across providers.
                    tx.execute(
                        "UPDATE journal_tasks SET approval_grant_json = NULL WHERE tracker_id = ?1 AND task_id = ?2",
                        params![tracker_str, task_str],
                    )?;
                    if fallback_transfer_active || !native_grant_current {
                        record.approval_grant = None;
                    }
                }
                tx.commit()?;
                Ok(ClaimReceipt {
                    generation: next_gen,
                    attempt,
                    stage,
                    record,
                })
            })
            .await
    }

    /// Persists resolved base commit, worktree path, and controller-owned worktree
    /// registration BEFORE launching the worker subprocess while remaining in `Preparing`.
    #[allow(clippy::too_many_arguments)]
    pub async fn record_worktree_registration(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        generation: u64,
        base_commit: String,
        worktree_path: PathBuf,
        worktree_identity: String,
        now: DateTime<Utc>,
    ) -> Result<JournalTaskRecord, JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let task_str = task_id.as_str().to_owned();
        self.db
            .interact(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let rec = require_current_generation(&tx, &tracker_str, &task_str, generation)?;
                if !matches!(rec.state, JournalState::Preparing | JournalState::Running) {
                    return Err(JournalError::InvalidTransition {
                        task_id: task_str,
                        from: rec.state.to_string(),
                        reason: "worktree registration requires Preparing or Running state"
                            .to_owned(),
                    });
                }
                let now_str = now.to_rfc3339();
                let wt_str = worktree_path.to_string_lossy().into_owned();
                tx.execute(
                    "UPDATE journal_tasks
                     SET base_commit = COALESCE(base_commit, ?3),
                         worktree_path = ?4,
                         worktree_identity = ?5,
                         last_activity_at = ?6,
                         updated_at = ?6
                     WHERE tracker_id = ?1 AND task_id = ?2",
                    params![
                        tracker_str,
                        task_str,
                        base_commit,
                        wt_str,
                        worktree_identity,
                        now_str
                    ],
                )?;
                tx.execute(
                    "UPDATE journal_generations
                     SET base_commit = COALESCE(?4, base_commit),
                         worktree_path = ?5,
                         worktree_identity = ?6
                     WHERE tracker_id = ?1 AND task_id = ?2 AND generation = ?3",
                    params![
                        tracker_str,
                        task_str,
                        generation as i64,
                        base_commit,
                        wt_str,
                        worktree_identity
                    ],
                )?;
                insert_event_tx(
                    &tx,
                    &tracker_str,
                    &task_str,
                    Some(generation),
                    None,
                    None,
                    "info",
                    "worktree_registered",
                    &format!("recorded worktree `{wt_str}` at pinned commit `{base_commit}`"),
                    now,
                )?;
                let updated = load_task_record(&tx, &tracker_str, &task_str)?.ok_or_else(|| {
                    JournalError::CorruptState {
                        detail: "task missing after record_worktree_registration".to_owned(),
                    }
                })?;
                tx.commit()?;
                Ok(updated)
            })
            .await
    }

    /// Transitions a claimed generation from `Preparing` to `Running` and persists
    /// pinned base commit and worktree identity.
    #[allow(clippy::too_many_arguments)]
    pub async fn mark_prepared(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        generation: u64,
        base_commit: Option<String>,
        worktree_path: Option<PathBuf>,
        worktree_identity: Option<String>,
        now: DateTime<Utc>,
    ) -> Result<JournalTaskRecord, JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let task_str = task_id.as_str().to_owned();
        self.db
            .interact(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let rec = require_current_generation(&tx, &tracker_str, &task_str, generation)?;
                if rec.state != JournalState::Preparing {
                    return Err(JournalError::InvalidTransition {
                        task_id: task_str,
                        from: rec.state.to_string(),
                        reason: "expected Preparing before Running".to_owned(),
                    });
                }
                let now_str = now.to_rfc3339();
                let wt_str = worktree_path
                    .as_ref()
                    .map(|p| p.to_string_lossy().into_owned());
                tx.execute(
                    "UPDATE journal_tasks
                     SET state = 'Running',
                         base_commit = COALESCE(base_commit, ?3),
                         worktree_path = COALESCE(?4, worktree_path),
                         worktree_identity = COALESCE(?5, worktree_identity),
                         last_activity_at = ?6,
                         updated_at = ?6
                     WHERE tracker_id = ?1 AND task_id = ?2",
                    params![
                        tracker_str,
                        task_str,
                        base_commit,
                        wt_str,
                        worktree_identity,
                        now_str
                    ],
                )?;
                tx.execute(
                    "UPDATE journal_generations
                     SET state = 'Running',
                         base_commit = COALESCE(?4, base_commit),
                         worktree_path = COALESCE(?5, worktree_path),
                         worktree_identity = COALESCE(?6, worktree_identity)
                     WHERE tracker_id = ?1 AND task_id = ?2 AND generation = ?3",
                    params![
                        tracker_str,
                        task_str,
                        generation as i64,
                        base_commit,
                        wt_str,
                        worktree_identity
                    ],
                )?;
                insert_event_tx(
                    &tx,
                    &tracker_str,
                    &task_str,
                    Some(generation),
                    None,
                    None,
                    "info",
                    "running",
                    "workspace prepared; worker running",
                    now,
                )?;
                let updated = load_task_record(&tx, &tracker_str, &task_str)?.ok_or_else(|| {
                    JournalError::CorruptState {
                        detail: "task missing after mark_prepared".to_owned(),
                    }
                })?;
                tx.commit()?;
                Ok(updated)
            })
            .await
    }

    /// Persists learned session and thread IDs for the current generation.
    pub async fn record_session_opened(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        generation: u64,
        session_id: String,
        thread_id: Option<String>,
        now: DateTime<Utc>,
    ) -> Result<(), JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let task_str = task_id.as_str().to_owned();
        self.db
            .interact(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let _rec = require_current_generation(&tx, &tracker_str, &task_str, generation)?;
                let now_str = now.to_rfc3339();
                tx.execute(
                    "UPDATE journal_tasks
                     SET session_id = ?3,
                         thread_id = COALESCE(?4, thread_id),
                         last_activity_at = ?5,
                         updated_at = ?5
                     WHERE tracker_id = ?1 AND task_id = ?2",
                    params![tracker_str, task_str, session_id, thread_id, now_str],
                )?;
                tx.execute(
                    "UPDATE journal_generations
                     SET session_id = ?4,
                         thread_id = COALESCE(?5, thread_id)
                     WHERE tracker_id = ?1 AND task_id = ?2 AND generation = ?3",
                    params![
                        tracker_str,
                        task_str,
                        generation as i64,
                        session_id,
                        thread_id
                    ],
                )?;
                insert_event_tx(
                    &tx,
                    &tracker_str,
                    &task_str,
                    Some(generation),
                    Some(&session_id),
                    None,
                    "info",
                    "session_opened",
                    &format!("session `{session_id}` opened"),
                    now,
                )?;
                tx.commit()?;
                Ok(())
            })
            .await
    }

    /// Atomically reserves one task-wide turn before sending a turn request (SPEC §Contracts).
    #[allow(clippy::too_many_arguments)]
    pub async fn reserve_turn(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        generation: u64,
        turn_id: String,
        thread_id: Option<String>,
        max_task_turns: u32,
        now: DateTime<Utc>,
    ) -> Result<u32, JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let task_str = task_id.as_str().to_owned();
        self.db
            .interact(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let rec = require_current_generation(&tx, &tracker_str, &task_str, generation)?;
                let allowed_turns = max_task_turns.saturating_add(rec.extra_turns_allowance);
                if rec.task_turns_used >= allowed_turns {
                    return Err(JournalError::BudgetExhausted {
                        task_id: task_str,
                        reason: format!(
                            "task turn allowance exhausted ({}/{allowed_turns})",
                            rec.task_turns_used
                        ),
                    });
                }
                let next_turns = rec.task_turns_used.saturating_add(1);
                let now_str = now.to_rfc3339();
                tx.execute(
                    "UPDATE journal_tasks
                     SET task_turns_used = ?3,
                         turn_id = ?4,
                         thread_id = COALESCE(?5, thread_id),
                         last_activity_at = ?6,
                         updated_at = ?6
                     WHERE tracker_id = ?1 AND task_id = ?2",
                    params![
                        tracker_str,
                        task_str,
                        next_turns as i64,
                        turn_id,
                        thread_id,
                        now_str
                    ],
                )?;
                tx.execute(
                    "UPDATE journal_generations
                     SET turn_id = ?4,
                         thread_id = COALESCE(?5, thread_id)
                     WHERE tracker_id = ?1 AND task_id = ?2 AND generation = ?3",
                    params![tracker_str, task_str, generation as i64, turn_id, thread_id],
                )?;
                insert_event_tx(
                    &tx,
                    &tracker_str,
                    &task_str,
                    Some(generation),
                    rec.session_id.as_deref(),
                    Some(&turn_id),
                    "info",
                    "turn_started",
                    &format!("reserved turn {next_turns}/{allowed_turns} (`{turn_id}`)"),
                    now,
                )?;
                tx.commit()?;
                Ok(next_turns)
            })
            .await
    }

    /// Updates the observed server `turn_id` (and optional `thread_id`) for an already-reserved turn.
    pub async fn record_turn_id(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        generation: u64,
        turn_id: String,
        thread_id: Option<String>,
        now: DateTime<Utc>,
    ) -> Result<(), JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let task_str = task_id.as_str().to_owned();
        self.db
            .interact(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let _rec = require_current_generation(&tx, &tracker_str, &task_str, generation)?;
                let now_str = now.to_rfc3339();
                tx.execute(
                    "UPDATE journal_tasks
                     SET turn_id = ?3,
                         thread_id = COALESCE(?4, thread_id),
                         last_activity_at = ?5,
                         updated_at = ?5
                     WHERE tracker_id = ?1 AND task_id = ?2",
                    params![tracker_str, task_str, turn_id, thread_id, now_str],
                )?;
                tx.execute(
                    "UPDATE journal_generations
                     SET turn_id = ?4,
                         thread_id = COALESCE(?5, thread_id)
                     WHERE tracker_id = ?1 AND task_id = ?2 AND generation = ?3",
                    params![tracker_str, task_str, generation as i64, turn_id, thread_id],
                )?;
                tx.commit()?;
                Ok(())
            })
            .await
    }

    /// Atomically updates per-thread cumulative usage high-water marks AND the task-wide
    /// aggregate in ONE SQLite transaction (Milestone D4 hook).
    ///
    /// Repeated or out-of-order cumulative totals cannot double-charge. Missing usage
    /// sets `has_unknown_usage = true`. Decreased totals set `reset_anomaly_detected = true`.
    pub async fn record_thread_usage(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        thread_id: &str,
        snapshot: UsageSnapshot,
        now: DateTime<Utc>,
    ) -> Result<UsageCoverage, JournalError> {
        self.record_routed_thread_usage(tracker_id, task_id, thread_id, snapshot, None, now)
            .await
    }

    pub async fn record_routed_thread_usage(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        thread_id: &str,
        snapshot: UsageSnapshot,
        attribution: Option<(&ProviderId, Option<&QuotaGroupId>)>,
        now: DateTime<Utc>,
    ) -> Result<UsageCoverage, JournalError> {
        self.record_routed_thread_usage_with_stage(
            tracker_id,
            task_id,
            thread_id,
            snapshot,
            attribution,
            None,
            now,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn record_routed_thread_usage_with_stage(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        thread_id: &str,
        snapshot: UsageSnapshot,
        attribution: Option<(&ProviderId, Option<&QuotaGroupId>)>,
        explicit_stage: Option<UsageStage>,
        now: DateTime<Utc>,
    ) -> Result<UsageCoverage, JournalError> {
        let (provider, quota_group) = attribution.map_or((None, None), |(provider, group)| {
            (Some(provider.to_string()), group.map(ToString::to_string))
        });
        let tracker_str = tracker_id.as_str().to_owned();
        let task_str = task_id.as_str().to_owned();
        let thread_id = thread_id.to_owned();
        self.db
            .interact(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let now_str = now.to_rfc3339();

                // Ensure journal_tasks row exists.
                let rec = load_task_record(&tx, &tracker_str, &task_str)?.ok_or_else(|| {
                    JournalError::NotAdmissible {
                        task_id: task_str.clone(),
                        reason: "cannot record usage for unknown journal task".to_owned(),
                    }
                })?;

                let stage = match explicit_stage {
                    Some(stage) => stage,
                    None => resolve_generation_stage(&tx, &tracker_str, &task_str, &rec)?,
                };

                let existing_thread: Option<(u64, u64, u64, Option<u64>, bool)> = tx
                    .query_row(
                        "SELECT high_water_input_tokens, high_water_output_tokens,
                                high_water_total_tokens, last_reported_total_tokens,
                                reset_anomaly_detected
                         FROM journal_thread_usage
                         WHERE tracker_id = ?1 AND task_id = ?2 AND thread_id = ?3",
                        params![tracker_str, task_str, thread_id],
                        |row| {
                            Ok((
                                row.get::<_, i64>(0)? as u64,
                                row.get::<_, i64>(1)? as u64,
                                row.get::<_, i64>(2)? as u64,
                                row.get::<_, Option<i64>>(3)?.map(|v| v as u64),
                                row.get::<_, i64>(4)? != 0,
                            ))
                        },
                    )
                    .optional()?;

                let (hw_in, hw_out, hw_total, prev_reported, prev_anomaly) =
                    existing_thread.unwrap_or((0, 0, 0, None, false));

                let missing_any = snapshot.total_tokens.is_none()
                    && snapshot.input_tokens.is_none()
                    && snapshot.output_tokens.is_none();

                let unknown_report = snapshot.total_tokens.is_none()
                    && (snapshot.input_tokens.is_none() || snapshot.output_tokens.is_none());
                let has_unknown = rec.usage.has_unknown_usage || unknown_report;
                let mut reset_anomaly = rec.usage.reset_anomaly_detected;
                let mut thread_anomaly = prev_anomaly;

                let (
                    delta_in,
                    delta_out,
                    delta_total,
                    new_hw_in,
                    new_hw_out,
                    new_hw_total,
                    reported_total_opt,
                ) = if missing_any {
                    (0, 0, 0, hw_in, hw_out, hw_total, prev_reported)
                } else {
                    let rep_in = snapshot.input_tokens.unwrap_or(0);
                    let rep_out = snapshot.output_tokens.unwrap_or(0);
                    let rep_total = snapshot
                        .total_tokens
                        .unwrap_or_else(|| rep_in.saturating_add(rep_out));

                    if rep_total < hw_total || prev_reported.is_some_and(|prev| rep_total < prev) {
                        thread_anomaly = true;
                        reset_anomaly = true;
                    }

                    let d_in = rep_in.saturating_sub(hw_in);
                    let d_out = rep_out.saturating_sub(hw_out);
                    let d_total = rep_total.saturating_sub(hw_total);

                    (
                        d_in,
                        d_out,
                        d_total,
                        hw_in.saturating_add(d_in),
                        hw_out.saturating_add(d_out),
                        hw_total.saturating_add(d_total),
                        Some(rep_total),
                    )
                };

                // Preserve the original stage recorded for a thread across replay/dedupe so
                // replaying an older thread's cumulative report after a later generation
                // neither double-charges tokens nor reclassifies its stage.
                tx.execute(
                    "INSERT INTO journal_thread_usage (
                        tracker_id, task_id, thread_id,
                        high_water_input_tokens, high_water_output_tokens, high_water_total_tokens,
                        last_reported_total_tokens, reset_anomaly_detected, updated_at,
                        provider, quota_group, has_unknown_usage, stage
                    ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
                    ON CONFLICT(tracker_id, task_id, thread_id) DO UPDATE SET
                        high_water_input_tokens = excluded.high_water_input_tokens,
                        high_water_output_tokens = excluded.high_water_output_tokens,
                        high_water_total_tokens = excluded.high_water_total_tokens,
                        last_reported_total_tokens = excluded.last_reported_total_tokens,
                        reset_anomaly_detected = excluded.reset_anomaly_detected,
                        updated_at = excluded.updated_at,
                        provider = COALESCE(journal_thread_usage.provider, excluded.provider),
                        quota_group = CASE WHEN journal_thread_usage.provider IS NULL
                            THEN excluded.quota_group ELSE journal_thread_usage.quota_group END,
                        has_unknown_usage = MAX(journal_thread_usage.has_unknown_usage, excluded.has_unknown_usage),
                        stage = COALESCE(journal_thread_usage.stage, excluded.stage)",
                    params![
                        tracker_str,
                        task_str,
                        thread_id,
                        new_hw_in as i64,
                        new_hw_out as i64,
                        new_hw_total as i64,
                        reported_total_opt.map(|v| v as i64),
                        i64::from(thread_anomaly),
                        now_str,
                        provider,
                        quota_group,
                        i64::from(unknown_report),
                        stage.as_str(),
                    ],
                )?;

                let agg_in = rec.usage.known_input_tokens.saturating_add(delta_in);
                let agg_out = rec.usage.known_output_tokens.saturating_add(delta_out);
                let agg_total = rec.usage.known_total_tokens.saturating_add(delta_total);

                tx.execute(
                    "UPDATE journal_tasks
                     SET known_input_tokens = ?3,
                         known_output_tokens = ?4,
                         known_total_tokens = ?5,
                         has_unknown_usage = ?6,
                         usage_reset_anomaly = ?7,
                         last_activity_at = ?8,
                         updated_at = ?8
                     WHERE tracker_id = ?1 AND task_id = ?2",
                    params![
                        tracker_str,
                        task_str,
                        agg_in as i64,
                        agg_out as i64,
                        agg_total as i64,
                        i64::from(has_unknown),
                        i64::from(reset_anomaly),
                        now_str,
                    ],
                )?;

                tx.commit()?;
                Ok(UsageCoverage {
                    known_input_tokens: agg_in,
                    known_output_tokens: agg_out,
                    known_total_tokens: agg_total,
                    has_unknown_usage: has_unknown,
                    reset_anomaly_detected: reset_anomaly,
                })
            })
            .await
    }

    /// Persists teardown receipt metadata for a generation (Milestone C3 hook).
    pub async fn record_teardown_receipt(
        &self,
        tracker_id: &TrackerId,
        receipt: TeardownReceipt,
    ) -> Result<(), JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        self.db
            .interact(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                apply_teardown_receipt_tx(&tx, &tracker_str, &receipt)?;
                tx.commit()?;
                Ok(())
            })
            .await
    }

    /// Charges a failure retry and enters `RetryWait` with exponential backoff, or
    /// enters `Blocked` once `max_failure_retries` is exhausted.
    #[allow(clippy::too_many_arguments)]
    pub async fn record_failure_and_schedule_retry(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        generation: u64,
        reason: String,
        max_failure_retries: u32,
        base_backoff_seconds: u64,
        max_backoff_seconds: u64,
        elapsed_ms: u64,
        teardown_receipt: Option<TeardownReceipt>,
        now: DateTime<Utc>,
    ) -> Result<JournalTaskRecord, JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let task_str = task_id.as_str().to_owned();
        self.db
            .interact(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let rec = require_current_generation(&tx, &tracker_str, &task_str, generation)?;
                let now_str = now.to_rfc3339();
                let new_failures = rec.failure_count.saturating_add(1);
                let new_elapsed = rec.active_execution_ms.saturating_add(elapsed_ms);

                // Determine whether another failure retry is permitted.
                let (next_state, next_claimed_gen, retry_due, block_reason, retry_reason, next_op_budget) =
                    if rec.operator_retry_budget > 0 {
                        // Operator retry past the failure cap authorizes strictly one attempt.
                        if new_failures <= max_failure_retries {
                            let backoff_secs = compute_failure_backoff_seconds(
                                new_failures,
                                base_backoff_seconds,
                                max_backoff_seconds,
                            );
                            let due = now + ChronoDuration::seconds(backoff_secs as i64);
                            (
                                JournalState::RetryWait,
                                Some(generation),
                                Some(due),
                                None,
                                Some(reason.clone()),
                                rec.operator_retry_budget.saturating_sub(1),
                            )
                        } else {
                            (
                                JournalState::Blocked,
                                None,
                                None,
                                Some(format!(
                                    "failure retry cap reached ({max_failure_retries} retries exhausted): {reason}"
                                )),
                                None,
                                0,
                            )
                        }
                    } else if new_failures <= max_failure_retries {
                        let backoff_secs = compute_failure_backoff_seconds(
                            new_failures,
                            base_backoff_seconds,
                            max_backoff_seconds,
                        );
                        let due = now + ChronoDuration::seconds(backoff_secs as i64);
                        (
                            JournalState::RetryWait,
                            Some(generation),
                            Some(due),
                            None,
                            Some(reason.clone()),
                            0,
                        )
                    } else {
                        (
                            JournalState::Blocked,
                            None,
                            None,
                            Some(format!(
                                "failure retry cap reached ({max_failure_retries} retries exhausted): {reason}"
                            )),
                            None,
                            0,
                        )
                    };

                close_generation_tx(
                    &tx,
                    &tracker_str,
                    &task_str,
                    generation,
                    next_state,
                    &reason,
                    teardown_receipt.as_ref(),
                    &now_str,
                )?;

                tx.execute(
                    "UPDATE journal_tasks
                     SET state = ?3,
                         claimed_generation = ?4,
                         failure_count = ?5,
                         operator_retry_budget = ?6,
                         active_execution_ms = ?7,
                         retry_due_at = ?8,
                         retry_reason = ?9,
                         retry_is_recheck = 0,
                         block_reason = ?10,
                         last_activity_at = ?11,
                         updated_at = ?11
                     WHERE tracker_id = ?1 AND task_id = ?2",
                    params![
                        tracker_str,
                        task_str,
                        next_state.as_str(),
                        next_claimed_gen.map(|g| g as i64),
                        new_failures as i64,
                        next_op_budget as i64,
                        new_elapsed as i64,
                        retry_due.map(|ts| ts.to_rfc3339()),
                        retry_reason,
                        block_reason,
                        now_str,
                    ],
                )?;

                let event_msg = match retry_due {
                    Some(due) => format!(
                        "failure #{new_failures} (cap {max_failure_retries}): {reason}; retry due at {}",
                        due.to_rfc3339()
                    ),
                    None => format!(
                        "failure #{new_failures} exceeded cap {max_failure_retries}: {reason}; entering Blocked"
                    ),
                };
                insert_event_tx(
                    &tx,
                    &tracker_str,
                    &task_str,
                    Some(generation),
                    rec.session_id.as_deref(),
                    rec.turn_id.as_deref(),
                    "warn",
                    if next_state == JournalState::Blocked {
                        "blocked"
                    } else {
                        "retry_scheduled"
                    },
                    &event_msg,
                    now,
                )?;

                let updated = load_task_record(&tx, &tracker_str, &task_str)?.ok_or_else(|| {
                    JournalError::CorruptState {
                        detail: "task missing after failure update".to_owned(),
                    }
                })?;
                tx.commit()?;
                Ok(updated)
            })
            .await
    }

    /// Records a verification failure: enforces task-wide budget exhaustion precedence,
    /// persists bounded redacted `controller_feedback` for the next attempt, charges one
    /// failure retry, and schedules exponential backoff or enters `Blocked` at the cap.
    #[allow(clippy::too_many_arguments)]
    pub async fn record_verification_failure(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        generation: u64,
        reason: String,
        controller_feedback: String,
        max_failure_retries: u32,
        base_backoff_seconds: u64,
        max_backoff_seconds: u64,
        max_task_turns: u32,
        task_timeout_seconds: u64,
        elapsed_ms: u64,
        teardown_receipt: Option<TeardownReceipt>,
        now: DateTime<Utc>,
    ) -> Result<JournalTaskRecord, JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let task_str = task_id.as_str().to_owned();
        self.db
            .interact(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let rec = require_current_generation(&tx, &tracker_str, &task_str, generation)?;
                let now_str = now.to_rfc3339();
                let new_elapsed = rec.active_execution_ms.saturating_add(elapsed_ms);

                // SPEC: Task allowance exhaustion takes precedence over verification retry/Blocked.
                let allowed_turns = max_task_turns.saturating_add(rec.extra_turns_allowance);
                let allowed_ms = task_timeout_seconds
                    .saturating_add(rec.extra_seconds_allowance)
                    .saturating_mul(1000);
                if rec.task_turns_used >= allowed_turns || new_elapsed >= allowed_ms {
                    let budget_reason = if rec.task_turns_used >= allowed_turns {
                        format!(
                            "task turn allowance exhausted ({}/{allowed_turns}) after verification failure: {reason}",
                            rec.task_turns_used
                        )
                    } else {
                        format!(
                            "task execution time allowance exhausted ({new_elapsed}ms/{allowed_ms}ms) after verification failure: {reason}"
                        )
                    };
                    close_generation_tx(
                        &tx,
                        &tracker_str,
                        &task_str,
                        generation,
                        JournalState::BudgetExhausted,
                        &budget_reason,
                        teardown_receipt.as_ref(),
                        &now_str,
                    )?;
                    tx.execute(
                        "UPDATE journal_tasks
                         SET state = 'BudgetExhausted',
                             claimed_generation = NULL,
                             active_execution_ms = ?3,
                             controller_feedback = ?4,
                             retry_due_at = NULL,
                             retry_reason = NULL,
                             block_reason = ?5,
                             last_activity_at = ?6,
                             updated_at = ?6
                         WHERE tracker_id = ?1 AND task_id = ?2",
                        params![
                            tracker_str,
                            task_str,
                            new_elapsed as i64,
                            controller_feedback,
                            budget_reason,
                            now_str,
                        ],
                    )?;
                    insert_event_tx(
                        &tx,
                        &tracker_str,
                        &task_str,
                        Some(generation),
                        rec.session_id.as_deref(),
                        rec.turn_id.as_deref(),
                        "warn",
                        "budget_exhausted",
                        &budget_reason,
                        now,
                    )?;
                    let updated = load_task_record(&tx, &tracker_str, &task_str)?.ok_or_else(|| {
                        JournalError::CorruptState {
                            detail: "task missing after verification budget exhaustion".to_owned(),
                        }
                    })?;
                    tx.commit()?;
                    return Ok(updated);
                }

                let new_failures = rec.failure_count.saturating_add(1);
                let (next_state, next_claimed_gen, retry_due, block_reason, retry_reason, next_op_budget) =
                    if new_failures <= max_failure_retries {
                        let backoff_secs = compute_failure_backoff_seconds(
                            new_failures,
                            base_backoff_seconds,
                            max_backoff_seconds,
                        );
                        let due = now + ChronoDuration::seconds(backoff_secs as i64);
                        (
                            JournalState::RetryWait,
                            Some(generation),
                            Some(due),
                            None,
                            Some(reason.clone()),
                            rec.operator_retry_budget.saturating_sub(1),
                        )
                    } else {
                        (
                            JournalState::Blocked,
                            None,
                            None,
                            Some(format!(
                                "failure retry cap reached ({max_failure_retries} retries exhausted): {reason}"
                            )),
                            None,
                            0,
                        )
                    };

                close_generation_tx(
                    &tx,
                    &tracker_str,
                    &task_str,
                    generation,
                    next_state,
                    &reason,
                    teardown_receipt.as_ref(),
                    &now_str,
                )?;

                tx.execute(
                    "UPDATE journal_tasks
                     SET state = ?3,
                         claimed_generation = ?4,
                         failure_count = ?5,
                         operator_retry_budget = ?6,
                         active_execution_ms = ?7,
                         retry_due_at = ?8,
                         retry_reason = ?9,
                         retry_is_recheck = 0,
                         block_reason = ?10,
                         controller_feedback = ?11,
                         last_activity_at = ?12,
                         updated_at = ?12
                     WHERE tracker_id = ?1 AND task_id = ?2",
                    params![
                        tracker_str,
                        task_str,
                        next_state.as_str(),
                        next_claimed_gen.map(|g| g as i64),
                        new_failures as i64,
                        next_op_budget as i64,
                        new_elapsed as i64,
                        retry_due.map(|ts| ts.to_rfc3339()),
                        retry_reason,
                        block_reason,
                        controller_feedback,
                        now_str,
                    ],
                )?;

                let event_msg = match retry_due {
                    Some(due) => format!(
                        "verification failure #{new_failures} (cap {max_failure_retries}): {reason}; retry due at {}",
                        due.to_rfc3339()
                    ),
                    None => format!(
                        "verification failure #{new_failures} exceeded cap {max_failure_retries}: {reason}; entering Blocked"
                    ),
                };
                insert_event_tx(
                    &tx,
                    &tracker_str,
                    &task_str,
                    Some(generation),
                    rec.session_id.as_deref(),
                    rec.turn_id.as_deref(),
                    "warn",
                    if next_state == JournalState::Blocked {
                        "blocked"
                    } else {
                        "verification_failed"
                    },
                    &event_msg,
                    now,
                )?;

                let updated = load_task_record(&tx, &tracker_str, &task_str)?.ok_or_else(|| {
                    JournalError::CorruptState {
                        detail: "task missing after verification failure update".to_owned(),
                    }
                })?;
                tx.commit()?;
                Ok(updated)
            })
            .await
    }
    pub async fn schedule_continuation_recheck(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        generation: u64,
        summary: String,
        elapsed_ms: u64,
        now: DateTime<Utc>,
    ) -> Result<JournalTaskRecord, JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let task_str = task_id.as_str().to_owned();
        self.db
            .interact(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let rec = require_current_generation(&tx, &tracker_str, &task_str, generation)?;
                let now_str = now.to_rfc3339();
                let due = now + ChronoDuration::seconds(1);
                let new_elapsed = rec.active_execution_ms.saturating_add(elapsed_ms);

                close_generation_tx(
                    &tx,
                    &tracker_str,
                    &task_str,
                    generation,
                    JournalState::RetryWait,
                    &summary,
                    None,
                    &now_str,
                )?;

                tx.execute(
                    "UPDATE journal_tasks
                     SET state = 'RetryWait',
                         claimed_generation = ?3,
                         active_execution_ms = ?4,
                         retry_due_at = ?5,
                         retry_reason = ?6,
                         retry_is_recheck = 1,
                         last_activity_at = ?7,
                         updated_at = ?7
                     WHERE tracker_id = ?1 AND task_id = ?2",
                    params![
                        tracker_str,
                        task_str,
                        generation as i64,
                        new_elapsed as i64,
                        due.to_rfc3339(),
                        summary,
                        now_str,
                    ],
                )?;

                insert_event_tx(
                    &tx,
                    &tracker_str,
                    &task_str,
                    Some(generation),
                    rec.session_id.as_deref(),
                    rec.turn_id.as_deref(),
                    "info",
                    "recheck_scheduled",
                    &format!(
                        "session turn limit reached; recheck scheduled for {}",
                        due.to_rfc3339()
                    ),
                    now,
                )?;

                let updated = load_task_record(&tx, &tracker_str, &task_str)?.ok_or_else(|| {
                    JournalError::CorruptState {
                        detail: "task missing after recheck".to_owned(),
                    }
                })?;
                tx.commit()?;
                Ok(updated)
            })
            .await
    }

    /// Transitions an active generation into `Verifying`.
    pub async fn enter_verifying(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        generation: u64,
        teardown_receipt: Option<TeardownReceipt>,
        now: DateTime<Utc>,
    ) -> Result<JournalTaskRecord, JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let task_str = task_id.as_str().to_owned();
        self.db
            .interact(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let rec = require_current_generation(&tx, &tracker_str, &task_str, generation)?;
                let now_str = now.to_rfc3339();
                if let Some(receipt) = teardown_receipt.as_ref() {
                    apply_teardown_receipt_tx(&tx, &tracker_str, receipt)?;
                }
                tx.execute(
                    "UPDATE journal_tasks
                     SET state = 'Verifying', last_activity_at = ?3, updated_at = ?3
                     WHERE tracker_id = ?1 AND task_id = ?2",
                    params![tracker_str, task_str, now_str],
                )?;
                tx.execute(
                    "UPDATE journal_generations
                     SET state = 'Verifying'
                     WHERE tracker_id = ?1 AND task_id = ?2 AND generation = ?3",
                    params![tracker_str, task_str, generation as i64],
                )?;
                insert_event_tx(
                    &tx,
                    &tracker_str,
                    &task_str,
                    Some(generation),
                    rec.session_id.as_deref(),
                    rec.turn_id.as_deref(),
                    "info",
                    "verifying",
                    "entering verification",
                    now,
                )?;
                let updated = load_task_record(&tx, &tracker_str, &task_str)?.ok_or_else(|| {
                    JournalError::CorruptState {
                        detail: "task missing after enter_verifying".to_owned(),
                    }
                })?;
                tx.commit()?;
                Ok(updated)
            })
            .await
    }

    /// Record verification and, for an unattended intermediate step, accept it in the same transaction.
    #[allow(clippy::too_many_arguments)]
    pub async fn finish_verification(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        generation: u64,
        verified_content_digest: String,
        evidence_path: Option<PathBuf>,
        auto_accept: Option<Arc<dyn LocalTrackerTxHook>>,
        summary: String,
        elapsed_ms: u64,
        now: DateTime<Utc>,
    ) -> Result<JournalTaskRecord, JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let task_str = task_id.as_str().to_owned();
        self.db
            .interact(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let rec = require_current_generation(&tx, &tracker_str, &task_str, generation)?;
                let now_str = now.to_rfc3339();
                let new_elapsed = rec.active_execution_ms.saturating_add(elapsed_ms);

                let accept = auto_accept.filter(|_| {
                    rec.effective_mode == ExecutionMode::Auto
                        && rec
                            .pending_mode
                            .is_none_or(|mode| mode == ExecutionMode::Auto)
                        && rec.owner == TaskOwner::Agent
                });
                close_generation_tx(
                    &tx,
                    &tracker_str,
                    &task_str,
                    generation,
                    if accept.is_some() {
                        JournalState::Done
                    } else {
                        JournalState::HumanReview
                    },
                    &summary,
                    None,
                    &now_str,
                )?;

                tx.execute(
                    "UPDATE journal_tasks
                     SET state = 'HumanReview',
                         claimed_generation = NULL,
                         active_execution_ms = ?3,
                         verified_content_digest = ?4,
                         evidence_path = COALESCE(?5, evidence_path),
                         controller_feedback = NULL,
                         block_reason = NULL,
                         last_activity_at = ?6,
                         updated_at = ?6
                     WHERE tracker_id = ?1 AND task_id = ?2",
                    params![
                        tracker_str,
                        task_str,
                        new_elapsed as i64,
                        verified_content_digest,
                        evidence_path
                            .as_ref()
                            .map(|p| p.to_string_lossy().into_owned()),
                        now_str,
                    ],
                )?;
                delete_fallback_transfer_tx(&tx, &tracker_str, &task_str)?;

                if let Some(hook) = accept {
                    // HumanReview above is private to this transaction. Neither readers nor
                    // recovery can observe a half-accepted predecessor.
                    let (done, _) = mark_done_tx(
                        &tx,
                        &tracker_str,
                        &rec.task_id,
                        None,
                        Some(hook.as_ref()),
                        now,
                        "accepted verified intermediate plan task",
                    )?;
                    tx.commit()?;
                    return Ok(done);
                }

                insert_event_tx(
                    &tx,
                    &tracker_str,
                    &task_str,
                    Some(generation),
                    rec.session_id.as_deref(),
                    rec.turn_id.as_deref(),
                    "info",
                    "human_review",
                    &format!("verification passed; ready for human review: {summary}"),
                    now,
                )?;

                let updated = load_task_record(&tx, &tracker_str, &task_str)?.ok_or_else(|| {
                    JournalError::CorruptState {
                        detail: "task missing after verification".to_owned(),
                    }
                })?;
                tx.commit()?;
                Ok(updated)
            })
            .await
    }

    /// Transitions a task into durable `Blocked` (optionally fenced).
    #[allow(clippy::too_many_arguments)]
    pub async fn enter_blocked(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        generation: Option<u64>,
        reason: String,
        fenced: bool,
        elapsed_ms: u64,
        teardown_receipt: Option<TeardownReceipt>,
        now: DateTime<Utc>,
    ) -> Result<JournalTaskRecord, JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let task_str = task_id.as_str().to_owned();
        self.db
            .interact(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let now_str = now.to_rfc3339();
                let prev = if let Some(gen_id) = generation {
                    let rec = require_current_generation(&tx, &tracker_str, &task_str, gen_id)?;
                    close_generation_tx(
                        &tx,
                        &tracker_str,
                        &task_str,
                        gen_id,
                        JournalState::Blocked,
                        &reason,
                        teardown_receipt.as_ref(),
                        &now_str,
                    )?;
                    Some(rec)
                } else {
                    load_task_record(&tx, &tracker_str, &task_str)?
                };
                let new_elapsed = prev.as_ref().map_or(elapsed_ms, |r| {
                    r.active_execution_ms.saturating_add(elapsed_ms)
                });

                tx.execute(
                    "INSERT INTO journal_tasks (
                        tracker_id, task_id, state, journal_revision, current_generation,
                        claimed_generation, active_execution_ms, block_reason, fenced,
                        last_activity_at, updated_at
                    ) VALUES (?1, ?2, 'Blocked', 1, 0, NULL, ?3, ?4, ?5, ?6, ?6)
                    ON CONFLICT(tracker_id, task_id) DO UPDATE SET
                        state = 'Blocked',
                        claimed_generation = NULL,
                        active_execution_ms = ?3,
                        retry_due_at = NULL,
                        retry_reason = NULL,
                        block_reason = ?4,
                        fenced = CASE WHEN fenced = 1 OR ?5 = 1 THEN 1 ELSE 0 END,
                        last_activity_at = ?6,
                        updated_at = ?6",
                    params![
                        tracker_str,
                        task_str,
                        new_elapsed as i64,
                        reason,
                        i64::from(fenced),
                        now_str,
                    ],
                )?;
                delete_fallback_transfer_tx(&tx, &tracker_str, &task_str)?;

                insert_event_tx(
                    &tx,
                    &tracker_str,
                    &task_str,
                    generation,
                    prev.as_ref().and_then(|r| r.session_id.as_deref()),
                    prev.as_ref().and_then(|r| r.turn_id.as_deref()),
                    "warn",
                    if fenced { "fenced_blocked" } else { "blocked" },
                    &reason,
                    now,
                )?;

                let updated = load_task_record(&tx, &tracker_str, &task_str)?.ok_or_else(|| {
                    JournalError::CorruptState {
                        detail: "task missing after enter_blocked".to_owned(),
                    }
                })?;
                tx.commit()?;
                Ok(updated)
            })
            .await
    }

    /// Transitions a task into durable `BudgetExhausted`.
    #[allow(clippy::too_many_arguments)]
    pub async fn enter_budget_exhausted(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        generation: Option<u64>,
        reason: String,
        elapsed_ms: u64,
        teardown_receipt: Option<TeardownReceipt>,
        now: DateTime<Utc>,
    ) -> Result<JournalTaskRecord, JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let task_str = task_id.as_str().to_owned();
        self.db
            .interact(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let now_str = now.to_rfc3339();
                let prev = if let Some(gen_id) = generation {
                    let rec = require_current_generation(&tx, &tracker_str, &task_str, gen_id)?;
                    close_generation_tx(
                        &tx,
                        &tracker_str,
                        &task_str,
                        gen_id,
                        JournalState::BudgetExhausted,
                        &reason,
                        teardown_receipt.as_ref(),
                        &now_str,
                    )?;
                    Some(rec)
                } else {
                    load_task_record(&tx, &tracker_str, &task_str)?
                };
                let new_elapsed = prev.as_ref().map_or(elapsed_ms, |r| {
                    r.active_execution_ms.saturating_add(elapsed_ms)
                });

                tx.execute(
                    "INSERT INTO journal_tasks (
                        tracker_id, task_id, state, journal_revision, current_generation,
                        claimed_generation, active_execution_ms, block_reason,
                        last_activity_at, updated_at
                    ) VALUES (?1, ?2, 'BudgetExhausted', 1, 0, NULL, ?3, ?4, ?5, ?5)
                    ON CONFLICT(tracker_id, task_id) DO UPDATE SET
                        state = 'BudgetExhausted',
                        claimed_generation = NULL,
                        active_execution_ms = ?3,
                        retry_due_at = NULL,
                        retry_reason = NULL,
                        block_reason = ?4,
                        last_activity_at = ?5,
                        updated_at = ?5",
                    params![tracker_str, task_str, new_elapsed as i64, reason, now_str],
                )?;
                delete_fallback_transfer_tx(&tx, &tracker_str, &task_str)?;

                insert_event_tx(
                    &tx,
                    &tracker_str,
                    &task_str,
                    generation,
                    prev.as_ref().and_then(|r| r.session_id.as_deref()),
                    prev.as_ref().and_then(|r| r.turn_id.as_deref()),
                    "warn",
                    "budget_exhausted",
                    &reason,
                    now,
                )?;

                let updated = load_task_record(&tx, &tracker_str, &task_str)?.ok_or_else(|| {
                    JournalError::CorruptState {
                        detail: "task missing after enter_budget_exhausted".to_owned(),
                    }
                })?;
                tx.commit()?;
                Ok(updated)
            })
            .await
    }

    /// Releases an active claim back to `Queued` without consuming a failure retry
    /// (used for newly unroutable tasks, rate limits, provider suspension, or graceful shutdown).
    #[allow(clippy::too_many_arguments)]
    pub async fn release_to_queued(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        generation: u64,
        reason: String,
        elapsed_ms: u64,
        teardown_receipt: Option<TeardownReceipt>,
        now: DateTime<Utc>,
    ) -> Result<JournalTaskRecord, JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let task_str = task_id.as_str().to_owned();
        self.db
            .interact(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let rec = require_current_generation(&tx, &tracker_str, &task_str, generation)?;
                let now_str = now.to_rfc3339();
                let new_elapsed = rec.active_execution_ms.saturating_add(elapsed_ms);

                close_generation_tx(
                    &tx,
                    &tracker_str,
                    &task_str,
                    generation,
                    JournalState::Queued,
                    &reason,
                    teardown_receipt.as_ref(),
                    &now_str,
                )?;

                tx.execute(
                    "UPDATE journal_tasks
                     SET state = 'Queued',
                         claimed_generation = NULL,
                         active_execution_ms = ?3,
                         retry_due_at = NULL,
                         retry_reason = ?4,
                         retry_is_recheck = 0,
                         last_activity_at = ?5,
                         updated_at = ?5
                     WHERE tracker_id = ?1 AND task_id = ?2",
                    params![tracker_str, task_str, new_elapsed as i64, reason, now_str],
                )?;

                insert_event_tx(
                    &tx,
                    &tracker_str,
                    &task_str,
                    Some(generation),
                    rec.session_id.as_deref(),
                    rec.turn_id.as_deref(),
                    "info",
                    "released",
                    &reason,
                    now,
                )?;

                let updated = load_task_record(&tx, &tracker_str, &task_str)?.ok_or_else(|| {
                    JournalError::CorruptState {
                        detail: "task missing after release_to_queued".to_owned(),
                    }
                })?;
                tx.commit()?;
                Ok(updated)
            })
            .await
    }

    /// Persists cancellation intent. If no worker exists, atomically finalizes both the
    /// journal and local tracker to `Canceled`; otherwise transitions to `Canceling`.
    pub async fn request_cancel(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        reason: String,
        tx_hook: Option<Arc<dyn LocalTrackerTxHook>>,
        now: DateTime<Utc>,
    ) -> Result<CancelOutcome, JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let task_str = task_id.as_str().to_owned();
        let task_id_owned = task_id.clone();
        self.db
            .interact(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let now_str = now.to_rfc3339();
                let existing = load_task_record(&tx, &tracker_str, &task_str)?;

                match existing {
                    Some(rec) if rec.state == JournalState::Done => Err(
                        JournalError::InvalidTransition {
                            task_id: task_str,
                            from: "Done".to_owned(),
                            reason: "cannot cancel a task that is already Done".to_owned(),
                        },
                    ),
                    Some(rec) if rec.state == JournalState::Canceled => {
                        tx.commit()?;
                        Ok(CancelOutcome::AlreadyCanceled)
                    }
                    Some(rec) if rec.state.is_live() || rec.state == JournalState::Recovering => {
                        let gen_id = rec.claimed_generation.unwrap_or(rec.current_generation);
                        tx.execute(
                            "UPDATE journal_tasks
                             SET state = 'Canceling', block_reason = ?3, last_activity_at = ?4, updated_at = ?4
                             WHERE tracker_id = ?1 AND task_id = ?2",
                            params![tracker_str, task_str, reason, now_str],
                        )?;
                        tx.execute(
                            "UPDATE journal_generations
                             SET state = 'Canceling'
                             WHERE tracker_id = ?1 AND task_id = ?2 AND generation = ?3",
                            params![tracker_str, task_str, gen_id as i64],
                        )?;
                        insert_event_tx(
                            &tx,
                            &tracker_str,
                            &task_str,
                            Some(gen_id),
                            rec.session_id.as_deref(),
                            rec.turn_id.as_deref(),
                            "info",
                            "canceling",
                            &format!("cancellation requested: {reason}"),
                            now,
                        )?;
                        tx.commit()?;
                        Ok(CancelOutcome::Canceling { generation: gen_id })
                    }
                    _ => {
                        if let Some(hook) = tx_hook.as_deref() {
                            hook.mark_canceled_in_tx(&tx, &task_id_owned, now)?;
                        }
                        tx.execute(
                            "INSERT INTO journal_tasks (
                                tracker_id, task_id, state, journal_revision, current_generation,
                                claimed_generation, block_reason, last_activity_at, updated_at
                            ) VALUES (?1, ?2, 'Canceled', 1, 0, NULL, ?3, ?4, ?4)
                            ON CONFLICT(tracker_id, task_id) DO UPDATE SET
                                state = 'Canceled',
                                claimed_generation = NULL,
                                retry_due_at = NULL,
                                retry_reason = NULL,
                                block_reason = ?3,
                                last_activity_at = ?4,
                                updated_at = ?4",
                            params![tracker_str, task_str, reason, now_str],
                        )?;
                        delete_fallback_transfer_tx(&tx, &tracker_str, &task_str)?;
                        insert_event_tx(
                            &tx,
                            &tracker_str,
                            &task_str,
                            None,
                            None,
                            None,
                            "info",
                            "canceled",
                            &format!("canceled immediately (no active worker): {reason}"),
                            now,
                        )?;
                        tx.commit()?;
                        Ok(CancelOutcome::CanceledNow)
                    }
                }
            })
            .await
    }

    /// Finalizes a `Canceling` (or externally terminal `Canceled`) generation atomically
    /// in both the journal and local tracker once teardown is confirmed.
    #[allow(clippy::too_many_arguments)]
    pub async fn finalize_cancel_atomic(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        generation: u64,
        reason: String,
        elapsed_ms: u64,
        receipt: Option<TeardownReceipt>,
        tx_hook: Option<Arc<dyn LocalTrackerTxHook>>,
        now: DateTime<Utc>,
    ) -> Result<JournalTaskRecord, JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let task_str = task_id.as_str().to_owned();
        let task_id_owned = task_id.clone();
        self.db
            .interact(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let rec = require_current_generation(&tx, &tracker_str, &task_str, generation)?;
                let now_str = now.to_rfc3339();
                let new_elapsed = rec.active_execution_ms.saturating_add(elapsed_ms);

                if let Some(hook) = tx_hook.as_deref() {
                    hook.mark_canceled_in_tx(&tx, &task_id_owned, now)?;
                }

                close_generation_tx(
                    &tx,
                    &tracker_str,
                    &task_str,
                    generation,
                    JournalState::Canceled,
                    &reason,
                    receipt.as_ref(),
                    &now_str,
                )?;

                tx.execute(
                    "UPDATE journal_tasks
                     SET state = 'Canceled',
                         claimed_generation = NULL,
                         active_execution_ms = ?3,
                         retry_due_at = NULL,
                         retry_reason = NULL,
                         block_reason = ?4,
                         last_activity_at = ?5,
                         updated_at = ?5
                     WHERE tracker_id = ?1 AND task_id = ?2",
                    params![tracker_str, task_str, new_elapsed as i64, reason, now_str],
                )?;
                delete_fallback_transfer_tx(&tx, &tracker_str, &task_str)?;

                insert_event_tx(
                    &tx,
                    &tracker_str,
                    &task_str,
                    Some(generation),
                    rec.session_id.as_deref(),
                    rec.turn_id.as_deref(),
                    "info",
                    "canceled",
                    &format!("teardown confirmed; finalized Canceled: {reason}"),
                    now,
                )?;

                let updated = load_task_record(&tx, &tracker_str, &task_str)?.ok_or_else(|| {
                    JournalError::CorruptState {
                        detail: "task missing after finalize_cancel".to_owned(),
                    }
                })?;
                tx.commit()?;
                Ok(updated)
            })
            .await
    }

    /// Finalizes a generation whose tracker became `Done` externally (stopping worker, retaining workspace).
    pub async fn finalize_external_done(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        generation: u64,
        elapsed_ms: u64,
        receipt: Option<TeardownReceipt>,
        now: DateTime<Utc>,
    ) -> Result<JournalTaskRecord, JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let task_str = task_id.as_str().to_owned();
        self.db
            .interact(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let rec = require_current_generation(&tx, &tracker_str, &task_str, generation)?;
                let now_str = now.to_rfc3339();
                let new_elapsed = rec.active_execution_ms.saturating_add(elapsed_ms);

                close_generation_tx(
                    &tx,
                    &tracker_str,
                    &task_str,
                    generation,
                    JournalState::Done,
                    "tracker became Done",
                    receipt.as_ref(),
                    &now_str,
                )?;

                tx.execute(
                    "UPDATE journal_tasks
                     SET state = 'Done',
                         claimed_generation = NULL,
                         active_execution_ms = ?3,
                         retry_due_at = NULL,
                         last_activity_at = ?4,
                         updated_at = ?4
                     WHERE tracker_id = ?1 AND task_id = ?2",
                    params![tracker_str, task_str, new_elapsed as i64, now_str],
                )?;
                delete_fallback_transfer_tx(&tx, &tracker_str, &task_str)?;

                insert_event_tx(
                    &tx,
                    &tracker_str,
                    &task_str,
                    Some(generation),
                    rec.session_id.as_deref(),
                    rec.turn_id.as_deref(),
                    "info",
                    "done",
                    "stopped worker because tracker state became Done (workspace retained)",
                    now,
                )?;

                let updated = load_task_record(&tx, &tracker_str, &task_str)?.ok_or_else(|| {
                    JournalError::CorruptState {
                        detail: "task missing after finalize_external_done".to_owned(),
                    }
                })?;
                tx.commit()?;
                Ok(updated)
            })
            .await
    }

    /// Marks a verified `HumanReview` task `Done` atomically across journal and local tracker.
    pub async fn mark_done_atomic(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        expected_revision: Option<u64>,
        tx_hook: Option<Arc<dyn LocalTrackerTxHook>>,
        now: DateTime<Utc>,
    ) -> Result<(JournalTaskRecord, u64), JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let task_id_owned = task_id.clone();
        self.db
            .interact(move |conn| {
                mark_done_atomic_conn(
                    conn,
                    &tracker_str,
                    &task_id_owned,
                    expected_revision,
                    tx_hook.as_deref(),
                    now,
                )
            })
            .await
    }

    /// Synchronous variant of `mark_done_atomic` for offline CLI closure of already verified tasks.
    pub fn mark_done_atomic_blocking(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        expected_revision: Option<u64>,
        tx_hook: Option<&dyn LocalTrackerTxHook>,
        now: DateTime<Utc>,
    ) -> Result<(JournalTaskRecord, u64), JournalError> {
        // Use a single blocking transaction without moving non-'static tx_hook by running
        // through a scoped helper on the DB executor when tx_hook is None, or callers pass Arc.
        let _ = tx_hook;
        let tracker_str = tracker_id.as_str().to_owned();
        let task_id_owned = task_id.clone();
        self.db.interact_blocking(move |conn| {
            mark_done_atomic_conn(
                conn,
                &tracker_str,
                &task_id_owned,
                expected_revision,
                None,
                now,
            )
        })
    }

    /// Synchronous variant of `mark_done_atomic` taking an `Arc<dyn LocalTrackerTxHook>`
    /// so offline CLI handlers run the exact same atomic transaction as the service.
    pub fn mark_done_atomic_blocking_with_hook(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        expected_revision: Option<u64>,
        tx_hook: Arc<dyn LocalTrackerTxHook>,
        now: DateTime<Utc>,
    ) -> Result<(JournalTaskRecord, u64), JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let task_id_owned = task_id.clone();
        self.db.interact_blocking(move |conn| {
            mark_done_atomic_conn(
                conn,
                &tracker_str,
                &task_id_owned,
                expected_revision,
                Some(tx_hook.as_ref()),
                now,
            )
        })
    }

    /// Handles operator `task retry` for halted tasks or waiting tasks with a route pin.
    ///
    /// Enforces expected revision checks and bumps revision atomically so replaying a
    /// budget extension against an old revision never increases the budget twice.
    pub async fn operator_retry(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        req: OperatorRetryRequest,
        tx_hook: Option<Arc<dyn LocalTrackerTxHook>>,
        now: DateTime<Utc>,
    ) -> Result<(JournalTaskRecord, u64), JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let task_str = task_id.as_str().to_owned();
        let task_id_owned = task_id.clone();
        self.db
            .interact(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let now_str = now.to_rfc3339();
                let rec = load_task_record(&tx, &tracker_str, &task_str)?.ok_or_else(|| {
                    JournalError::InvalidTransition {
                        task_id: task_str.clone(),
                        from: "Queued".to_owned(),
                        reason: "task has no halted journal state to retry".to_owned(),
                    }
                })?;

                tx.execute(
                    "DELETE FROM journal_route_statuses WHERE tracker_id = ?1 AND task_id = ?2",
                    params![tracker_str, task_str],
                )?;
                delete_fallback_transfer_tx(&tx, &tracker_str, &task_str)?;
                match rec.state {
                    JournalState::Queued | JournalState::RetryWait
                        if rec.pinned_route.is_some()
                            && !rec.fenced
                            && (rec.state == JournalState::RetryWait
                                || rec.claimed_generation.is_none())
                            && req.changes.is_none()
                            && req.add_turns.is_none()
                            && req.add_seconds.is_none()
                            && req.add_tokens.is_none() =>
                    {
                        let new_rev = check_and_bump_revision(
                            &tx,
                            &rec,
                            &task_id_owned,
                            req.expected_revision,
                            tx_hook.as_deref(),
                            now,
                        )?;
                        // Preserve a RetryWait reservation, due time, and all attempt budgets.
                        tx.execute(
                            "UPDATE journal_tasks
                             SET pinned_route_json = NULL,
                                 journal_revision = journal_revision + 1,
                                 last_activity_at = ?3,
                                 updated_at = ?3
                             WHERE tracker_id = ?1 AND task_id = ?2",
                            params![tracker_str, task_str, now_str],
                        )?;
                        insert_event_tx(
                            &tx,
                            &tracker_str,
                            &task_str,
                            None,
                            None,
                            None,
                            "info",
                            "operator_retry",
                            "operator cleared the pinned route for the next attempt",
                            now,
                        )?;
                        let updated = load_task_record(&tx, &tracker_str, &task_str)?
                            .ok_or_else(|| JournalError::CorruptState {
                                detail: "task missing after clearing the pinned route".to_owned(),
                            })?;
                        tx.commit()?;
                        Ok((updated, new_rev))
                    }
                    JournalState::Blocked => {
                        if rec.fenced && !req.teardown_proof_verified {
                            return Err(JournalError::Fenced {
                                task_id: task_str,
                                reason: rec.block_reason.unwrap_or_else(|| {
                                    "workspace is fenced pending independent proof of teardown"
                                        .to_owned()
                                }),
                            });
                        }
                        let new_rev = check_and_bump_revision(
                            &tx,
                            &rec,
                            &task_id_owned,
                            req.expected_revision,
                            tx_hook.as_deref(),
                            now,
                        )?;
                        tx.execute(
                            "UPDATE journal_tasks
                             SET state = 'Queued',
                                 journal_revision = journal_revision + 1,
                                 claimed_generation = NULL,
                                 pinned_route_json = NULL,
                                 operator_retry_budget = 1,
                                 fenced = 0,
                                 block_reason = NULL,
                                 retry_due_at = NULL,
                                 retry_reason = 'operator retry from Blocked',
                                 last_activity_at = ?3,
                                 updated_at = ?3
                             WHERE tracker_id = ?1 AND task_id = ?2",
                            params![tracker_str, task_str, now_str],
                        )?;
                        insert_event_tx(
                            &tx,
                            &tracker_str,
                            &task_str,
                            None,
                            None,
                            None,
                            "info",
                            "operator_retry",
                            "operator requeued task from Blocked (1 attempt authorized; failure count retained)",
                            now,
                        )?;
                        let updated = load_task_record(&tx, &tracker_str, &task_str)?
                            .ok_or_else(|| JournalError::CorruptState {
                                detail: "task missing after operator_retry".to_owned(),
                            })?;
                        tx.commit()?;
                        Ok((updated, new_rev))
                    }
                    JournalState::BudgetExhausted => {
                        let expected_rev = req.expected_revision.ok_or_else(|| {
                            JournalError::InvalidTransition {
                                task_id: task_str.clone(),
                                from: "BudgetExhausted".to_owned(),
                                reason: "retrying a BudgetExhausted task requires --expected-revision"
                                    .to_owned(),
                            }
                        })?;
                        let add_turns = req.add_turns.unwrap_or(0);
                        let add_seconds = req.add_seconds.unwrap_or(0);
                        let add_tokens = req.add_tokens.unwrap_or(0);
                        if add_turns == 0 && add_seconds == 0 && add_tokens == 0 {
                            return Err(JournalError::InvalidTransition {
                                task_id: task_str,
                                from: "BudgetExhausted".to_owned(),
                                reason: "extending a BudgetExhausted task requires a positive --add-turns, --add-seconds, or --add-tokens"
                                    .to_owned(),
                            });
                        }
                        let new_rev = check_and_bump_revision(
                            &tx,
                            &rec,
                            &task_id_owned,
                            Some(expected_rev),
                            tx_hook.as_deref(),
                            now,
                        )?;
                        tx.execute(
                            "UPDATE journal_tasks
                             SET state = 'Queued',
                                 journal_revision = journal_revision + 1,
                                 claimed_generation = NULL,
                                 pinned_route_json = NULL,
                                 extra_turns_allowance = extra_turns_allowance + ?3,
                                 extra_seconds_allowance = extra_seconds_allowance + ?4,
                                 extra_tokens_allowance = extra_tokens_allowance + ?5,
                                 block_reason = NULL,
                                 retry_due_at = NULL,
                                 retry_reason = 'operator extended budget allowance',
                                 last_activity_at = ?6,
                                 updated_at = ?6
                             WHERE tracker_id = ?1 AND task_id = ?2",
                            params![
                                tracker_str,
                                task_str,
                                add_turns as i64,
                                add_seconds as i64,
                                add_tokens as i64,
                                now_str,
                            ],
                        )?;
                        insert_event_tx(
                            &tx,
                            &tracker_str,
                            &task_str,
                            None,
                            None,
                            None,
                            "info",
                            "budget_extended",
                            &format!(
                                "operator extended budget (+{add_turns} turns, +{add_seconds}s, +{add_tokens} tokens) at revision {expected_rev} -> {new_rev}"
                            ),
                            now,
                        )?;
                        let updated = load_task_record(&tx, &tracker_str, &task_str)?
                            .ok_or_else(|| JournalError::CorruptState {
                                detail: "task missing after budget extension".to_owned(),
                            })?;
                        tx.commit()?;
                        Ok((updated, new_rev))
                    }
                    JournalState::HumanReview => {
                        let changes = req
                            .changes
                            .as_deref()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .ok_or_else(|| JournalError::InvalidTransition {
                                task_id: task_str.clone(),
                                from: "HumanReview".to_owned(),
                                reason: "retrying a HumanReview task requires --changes TEXT"
                                    .to_owned(),
                            })?;
                        let new_rev = check_and_bump_revision(
                            &tx,
                            &rec,
                            &task_id_owned,
                            req.expected_revision,
                            tx_hook.as_deref(),
                            now,
                        )?;
                        tx.execute(
                            "UPDATE journal_tasks
                             SET state = 'Queued',
                                 journal_revision = journal_revision + 1,
                                 claimed_generation = NULL,
                                 pinned_route_json = NULL,
                                 verified_content_digest = NULL,
                                 controller_feedback = ?3,
                                 block_reason = NULL,
                                 retry_due_at = NULL,
                                 retry_reason = ?4,
                                 last_activity_at = ?5,
                                 updated_at = ?5
                             WHERE tracker_id = ?1 AND task_id = ?2",
                            params![
                                tracker_str,
                                task_str,
                                changes,
                                CHANGES_REQUESTED_RETRY_REASON,
                                now_str
                            ],
                        )?;
                        insert_event_tx(
                            &tx,
                            &tracker_str,
                            &task_str,
                            None,
                            None,
                            None,
                            "info",
                            "changes_requested",
                            &format!("operator requested changes: {changes}"),
                            now,
                        )?;
                        let updated = load_task_record(&tx, &tracker_str, &task_str)?
                            .ok_or_else(|| JournalError::CorruptState {
                                detail: "task missing after changes request".to_owned(),
                            })?;
                        tx.commit()?;
                        Ok((updated, new_rev))
                    }
                    other => Err(JournalError::InvalidTransition {
                        task_id: task_str,
                        from: other.to_string(),
                        reason: "operator retry requires Blocked, BudgetExhausted, HumanReview, or a waiting task with a pinned route"
                            .to_owned(),
                    }),
                }
            })
            .await
    }

    /// Transitions a `HumanReview` task into `Verifying` without starting an agent.
    pub async fn operator_verify(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        now: DateTime<Utc>,
    ) -> Result<JournalTaskRecord, JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let task_str = task_id.as_str().to_owned();
        self.db
            .interact(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let rec = load_task_record(&tx, &tracker_str, &task_str)?.ok_or_else(|| {
                    JournalError::InvalidTransition {
                        task_id: task_str.clone(),
                        from: "Queued".to_owned(),
                        reason: "task must be in HumanReview to request verification".to_owned(),
                    }
                })?;
                if rec.state != JournalState::HumanReview {
                    return Err(JournalError::InvalidTransition {
                        task_id: task_str,
                        from: rec.state.to_string(),
                        reason: "explicit verification is only permitted from HumanReview"
                            .to_owned(),
                    });
                }
                let now_str = now.to_rfc3339();
                tx.execute(
                    "UPDATE journal_tasks
                     SET state = 'Verifying',
                         verified_content_digest = NULL,
                         last_activity_at = ?3,
                         updated_at = ?3
                     WHERE tracker_id = ?1 AND task_id = ?2",
                    params![tracker_str, task_str, now_str],
                )?;
                insert_event_tx(
                    &tx,
                    &tracker_str,
                    &task_str,
                    None,
                    None,
                    None,
                    "info",
                    "operator_verify",
                    "operator requested verification without starting agent",
                    now,
                )?;
                let updated = load_task_record(&tx, &tracker_str, &task_str)?.ok_or_else(|| {
                    JournalError::CorruptState {
                        detail: "task missing after operator_verify".to_owned(),
                    }
                })?;
                tx.commit()?;
                Ok(updated)
            })
            .await
    }

    /// Completes an operator-requested verification (`task verify`) that passed,
    /// returning the task to `HumanReview` with the fresh verified content digest.
    #[allow(clippy::too_many_arguments)]
    pub async fn complete_operator_verify_passed(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        verified_content_digest: String,
        evidence_path: Option<PathBuf>,
        summary: String,
        elapsed_ms: u64,
        now: DateTime<Utc>,
    ) -> Result<JournalTaskRecord, JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let task_str = task_id.as_str().to_owned();
        self.db
            .interact(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let rec = load_task_record(&tx, &tracker_str, &task_str)?.ok_or_else(|| {
                    JournalError::InvalidTransition {
                        task_id: task_str.clone(),
                        from: "Queued".to_owned(),
                        reason: "task must be in Verifying to complete operator verification"
                            .to_owned(),
                    }
                })?;
                if rec.state != JournalState::Verifying {
                    return Err(JournalError::InvalidTransition {
                        task_id: task_str,
                        from: rec.state.to_string(),
                        reason: "complete_operator_verify_passed requires Verifying state"
                            .to_owned(),
                    });
                }
                let now_str = now.to_rfc3339();
                let new_elapsed = rec.active_execution_ms.saturating_add(elapsed_ms);
                tx.execute(
                    "UPDATE journal_tasks
                     SET state = 'HumanReview',
                         active_execution_ms = ?3,
                         verified_content_digest = ?4,
                         evidence_path = COALESCE(?5, evidence_path),
                         block_reason = NULL,
                         last_activity_at = ?6,
                         updated_at = ?6
                     WHERE tracker_id = ?1 AND task_id = ?2",
                    params![
                        tracker_str,
                        task_str,
                        new_elapsed as i64,
                        verified_content_digest,
                        evidence_path
                            .as_ref()
                            .map(|p| p.to_string_lossy().into_owned()),
                        now_str,
                    ],
                )?;
                insert_event_tx(
                    &tx,
                    &tracker_str,
                    &task_str,
                    None,
                    None,
                    None,
                    "info",
                    "operator_verify_passed",
                    &format!("operator verification passed: {summary}"),
                    now,
                )?;
                let updated = load_task_record(&tx, &tracker_str, &task_str)?.ok_or_else(|| {
                    JournalError::CorruptState {
                        detail: "task missing after complete_operator_verify_passed".to_owned(),
                    }
                })?;
                tx.commit()?;
                Ok(updated)
            })
            .await
    }

    /// Completes an operator-requested verification (`task verify`) that failed,
    /// returning the task to `HumanReview` with `verified_content_digest = NULL` so
    /// another explicit passing verification is required before `task done` succeeds.
    #[allow(clippy::too_many_arguments)]
    pub async fn complete_operator_verify_failed(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        evidence_path: Option<PathBuf>,
        reason: String,
        elapsed_ms: u64,
        now: DateTime<Utc>,
    ) -> Result<JournalTaskRecord, JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let task_str = task_id.as_str().to_owned();
        self.db
            .interact(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let rec = load_task_record(&tx, &tracker_str, &task_str)?.ok_or_else(|| {
                    JournalError::InvalidTransition {
                        task_id: task_str.clone(),
                        from: "Queued".to_owned(),
                        reason: "task must be in Verifying to complete operator verification"
                            .to_owned(),
                    }
                })?;
                if rec.state != JournalState::Verifying {
                    return Err(JournalError::InvalidTransition {
                        task_id: task_str,
                        from: rec.state.to_string(),
                        reason: "complete_operator_verify_failed requires Verifying state"
                            .to_owned(),
                    });
                }
                let now_str = now.to_rfc3339();
                let new_elapsed = rec.active_execution_ms.saturating_add(elapsed_ms);
                tx.execute(
                    "UPDATE journal_tasks
                     SET state = 'HumanReview',
                         active_execution_ms = ?3,
                         verified_content_digest = NULL,
                         evidence_path = COALESCE(?4, evidence_path),
                         block_reason = ?5,
                         last_activity_at = ?6,
                         updated_at = ?6
                     WHERE tracker_id = ?1 AND task_id = ?2",
                    params![
                        tracker_str,
                        task_str,
                        new_elapsed as i64,
                        evidence_path
                            .as_ref()
                            .map(|p| p.to_string_lossy().into_owned()),
                        reason,
                        now_str,
                    ],
                )?;
                insert_event_tx(
                    &tx,
                    &tracker_str,
                    &task_str,
                    None,
                    None,
                    None,
                    "warn",
                    "operator_verify_failed",
                    &format!("operator verification failed: {reason}"),
                    now,
                )?;
                let updated = load_task_record(&tx, &tracker_str, &task_str)?.ok_or_else(|| {
                    JournalError::CorruptState {
                        detail: "task missing after complete_operator_verify_failed".to_owned(),
                    }
                })?;
                tx.commit()?;
                Ok(updated)
            })
            .await
    }

    /// Reconciles interrupted live/canceling generations on service startup (SPEC §Scheduling & C3).
    ///
    /// Any live or `Canceling` generation transitions through `Recovering`:
    /// - Valid teardown receipt + was `Canceling` -> atomically finalized to `Canceled`.
    /// - Valid teardown receipt + was live -> `RetryWait` (due immediately, recheck, 0 failures)
    ///   so eligibility is refreshed before redispatch.
    /// - Missing/incomplete teardown receipt -> fenced `Blocked` (`fenced = true`),
    ///   retaining all evidence and never signaling a recycled PID.
    pub async fn reconcile_on_startup(
        &self,
        tracker_id: &TrackerId,
        tx_hook: Option<Arc<dyn LocalTrackerTxHook>>,
        now: DateTime<Utc>,
    ) -> Result<ReconciliationReport, JournalError> {
        let locked = HashSet::new();
        let reasons = HashMap::new();
        self.reconcile_on_startup_with_locked(tracker_id, tx_hook, &locked, &reasons, now)
            .await
    }

    /// Reconciles interrupted live/canceling/recovering generations on startup with
    /// lock-probe awareness (`locked_tasks` stay reserved in `Recovering` without
    /// launching a replacement; unlocked tasks without a valid receipt enter fenced `Blocked`).
    pub async fn reconcile_on_startup_with_locked(
        &self,
        tracker_id: &TrackerId,
        tx_hook: Option<Arc<dyn LocalTrackerTxHook>>,
        locked_tasks: &HashSet<TaskId>,
        fencing_reasons: &HashMap<TaskId, String>,
        now: DateTime<Utc>,
    ) -> Result<ReconciliationReport, JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let locked_tasks = locked_tasks.clone();
        let fencing_reasons = fencing_reasons.clone();
        self.db
            .interact(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let now_str = now.to_rfc3339();
                let records = load_all_task_records(&tx, &tracker_str)?;
                let mut report = ReconciliationReport::default();

                for rec in records {
                    // Check for in-flight cleanup interrupted by an abrupt restart (even on terminal tasks).
                    if matches!(
                        rec.cleanup_state.as_deref(),
                        Some("running_before_remove" | "removing")
                    ) && !locked_tasks.contains(&rec.task_id)
                    {
                        let prev_stage = rec
                            .cleanup_state
                            .as_deref()
                            .unwrap_or("unknown");
                        let reason = format!(
                            "interrupted cleanup ({prev_stage}) on restart; preserving worktree for operator inspection"
                        );
                        let interrupted_hook = if prev_stage == "running_before_remove"
                            || rec.active_hook.as_deref() == Some("before_remove")
                        {
                            Some("before_remove".to_owned())
                        } else {
                            rec.interrupted_hook.clone()
                        };
                        tx.execute(
                            "UPDATE journal_tasks
                             SET cleanup_state = 'interrupted',
                                 cleanup_reason = ?3,
                                 active_hook = NULL,
                                 active_hook_generation = NULL,
                                 interrupted_hook = COALESCE(?4, interrupted_hook),
                                 updated_at = ?5
                             WHERE tracker_id = ?1 AND task_id = ?2",
                            params![
                                tracker_str,
                                rec.task_id.as_str(),
                                reason,
                                interrupted_hook,
                                now_str
                            ],
                        )?;
                        insert_event_tx(
                            &tx,
                            &tracker_str,
                            rec.task_id.as_str(),
                            None,
                            None,
                            None,
                            "warn",
                            "startup_interrupted_cleanup",
                            &reason,
                            now,
                        )?;
                        report.interrupted_cleanups.push(rec.task_id.clone());
                    }

                    if !matches!(
                        rec.state,
                        JournalState::Preparing
                            | JournalState::Running
                            | JournalState::Verifying
                            | JournalState::Canceling
                            | JournalState::Recovering
                    ) {
                        continue;
                    }

                    let gen_id = rec.claimed_generation.unwrap_or(rec.current_generation);
                    let gen_state: Option<String> = tx
                        .query_row(
                            "SELECT state FROM journal_generations
                             WHERE tracker_id = ?1 AND task_id = ?2 AND generation = ?3",
                            params![tracker_str, rec.task_id.as_str(), gen_id as i64],
                            |row| row.get::<_, String>(0),
                        )
                        .optional()?;
                    let was_canceling = rec.state == JournalState::Canceling
                        || gen_state.as_deref() == Some("Canceling");

                    // Enter Recovering first (holds reservation during inspection).
                    tx.execute(
                        "UPDATE journal_tasks SET state = 'Recovering', updated_at = ?3
                         WHERE tracker_id = ?1 AND task_id = ?2",
                        params![tracker_str, rec.task_id.as_str(), now_str],
                    )?;

                    // If the outside-the-worktree execution lock is still held by a live
                    // supervisor, hold the Recovering reservation and NEVER launch a replacement.
                    if locked_tasks.contains(&rec.task_id) {
                        insert_event_tx(
                            &tx,
                            &tracker_str,
                            rec.task_id.as_str(),
                            Some(gen_id),
                            None,
                            None,
                            "info",
                            "startup_recovering_locked",
                            "execution lock still held on restart; holding Recovering reservation without starting replacement",
                            now,
                        )?;
                        report.locked_recovering.push(rec.task_id);
                        continue;
                    }

                    let receipt_valid: bool = tx
                        .query_row(
                            "SELECT teardown_confirmed_at IS NOT NULL
                                    AND COALESCE(teardown_group_disappeared, 0) = 1
                             FROM journal_generations
                             WHERE tracker_id = ?1 AND task_id = ?2 AND generation = ?3",
                            params![tracker_str, rec.task_id.as_str(), gen_id as i64],
                            |row| row.get::<_, i64>(0),
                        )
                        .optional()?
                        .is_some_and(|v| v != 0);

                    // If a workspace lifecycle hook was in-flight when the controller died,
                    // NEVER silently replay it on restart — record the interrupted hook and
                    // fence the task (or finalize Canceled while preserving the worktree).
                    if let Some(hook_name) = rec.active_hook.clone() {
                        let hook_reason = format!(
                            "interrupted hook `{hook_name}` on restart left uncertain side effects; operator inspection required before retry"
                        );
                        if was_canceling && receipt_valid {
                            if let Some(hook) = tx_hook.as_deref() {
                                hook.mark_canceled_in_tx(&tx, &rec.task_id, now)?;
                            }
                            close_generation_tx(
                                &tx,
                                &tracker_str,
                                rec.task_id.as_str(),
                                gen_id,
                                JournalState::Canceled,
                                &hook_reason,
                                None,
                                &now_str,
                            )?;
                            tx.execute(
                                "UPDATE journal_tasks
                                 SET state = 'Canceled',
                                     claimed_generation = NULL,
                                     active_hook = NULL,
                                     active_hook_generation = NULL,
                                     interrupted_hook = ?3,
                                     updated_at = ?4
                                 WHERE tracker_id = ?1 AND task_id = ?2",
                                params![tracker_str, rec.task_id.as_str(), hook_name, now_str],
                            )?;
                            insert_event_tx(
                                &tx,
                                &tracker_str,
                                rec.task_id.as_str(),
                                Some(gen_id),
                                None,
                                None,
                                "warn",
                                "startup_interrupted_hook",
                                &hook_reason,
                                now,
                            )?;
                            report.finalized_canceled.push(rec.task_id.clone());
                            report.interrupted_hooks.push(rec.task_id);
                        } else {
                            close_generation_tx(
                                &tx,
                                &tracker_str,
                                rec.task_id.as_str(),
                                gen_id,
                                JournalState::Blocked,
                                &hook_reason,
                                None,
                                &now_str,
                            )?;
                            tx.execute(
                                "UPDATE journal_tasks
                                 SET state = 'Blocked',
                                     claimed_generation = NULL,
                                     fenced = 1,
                                     block_reason = ?3,
                                     active_hook = NULL,
                                     active_hook_generation = NULL,
                                     interrupted_hook = ?4,
                                     updated_at = ?5
                                 WHERE tracker_id = ?1 AND task_id = ?2",
                                params![
                                    tracker_str,
                                    rec.task_id.as_str(),
                                    hook_reason,
                                    hook_name,
                                    now_str
                                ],
                            )?;
                            insert_event_tx(
                                &tx,
                                &tracker_str,
                                rec.task_id.as_str(),
                                Some(gen_id),
                                None,
                                None,
                                "error",
                                "startup_interrupted_hook",
                                &hook_reason,
                                now,
                            )?;
                            report.fenced_blocked.push(rec.task_id.clone());
                            report.interrupted_hooks.push(rec.task_id);
                        }
                        continue;
                    }

                    if receipt_valid {
                        if was_canceling {
                            if let Some(hook) = tx_hook.as_deref() {
                                hook.mark_canceled_in_tx(&tx, &rec.task_id, now)?;
                            }
                            close_generation_tx(
                                &tx,
                                &tracker_str,
                                rec.task_id.as_str(),
                                gen_id,
                                JournalState::Canceled,
                                "recovered confirmed cancellation teardown",
                                None,
                                &now_str,
                            )?;
                            tx.execute(
                                "UPDATE journal_tasks
                                 SET state = 'Canceled', claimed_generation = NULL, updated_at = ?3
                                 WHERE tracker_id = ?1 AND task_id = ?2",
                                params![tracker_str, rec.task_id.as_str(), now_str],
                            )?;
                            insert_event_tx(
                                &tx,
                                &tracker_str,
                                rec.task_id.as_str(),
                                Some(gen_id),
                                None,
                                None,
                                "info",
                                "startup_reconcile",
                                "finalized Canceled from valid teardown receipt on startup",
                                now,
                            )?;
                            report.finalized_canceled.push(rec.task_id);
                        } else {
                            close_generation_tx(
                                &tx,
                                &tracker_str,
                                rec.task_id.as_str(),
                                gen_id,
                                JournalState::RetryWait,
                                "recovered confirmed teardown; scheduling eligibility refresh",
                                None,
                                &now_str,
                            )?;
                            tx.execute(
                                "UPDATE journal_tasks
                                 SET state = 'RetryWait',
                                     claimed_generation = ?3,
                                     retry_due_at = ?4,
                                     retry_reason = 'startup recovery with confirmed teardown receipt',
                                     retry_is_recheck = 1,
                                     updated_at = ?4
                                 WHERE tracker_id = ?1 AND task_id = ?2",
                                params![tracker_str, rec.task_id.as_str(), gen_id as i64, now_str],
                            )?;
                            insert_event_tx(
                                &tx,
                                &tracker_str,
                                rec.task_id.as_str(),
                                Some(gen_id),
                                None,
                                None,
                                "info",
                                "startup_reconcile",
                                "recovered interrupted generation via valid teardown receipt",
                                now,
                            )?;
                            report.recovered_to_retry.push(rec.task_id);
                        }
                    } else {
                        let reason = fencing_reasons
                            .get(&rec.task_id)
                            .map(String::as_str)
                            .unwrap_or(
                                "ambiguous ownership on restart: missing confirmed teardown receipt",
                            );
                        close_generation_tx(
                            &tx,
                            &tracker_str,
                            rec.task_id.as_str(),
                            gen_id,
                            JournalState::Blocked,
                            reason,
                            None,
                            &now_str,
                        )?;
                        tx.execute(
                            "UPDATE journal_tasks
                             SET state = 'Blocked',
                                 claimed_generation = NULL,
                                 fenced = 1,
                                 block_reason = ?3,
                                 updated_at = ?4
                             WHERE tracker_id = ?1 AND task_id = ?2",
                            params![tracker_str, rec.task_id.as_str(), reason, now_str],
                        )?;
                        insert_event_tx(
                            &tx,
                            &tracker_str,
                            rec.task_id.as_str(),
                            Some(gen_id),
                            None,
                            None,
                            "error",
                            "startup_fenced",
                            reason,
                            now,
                        )?;
                        report.fenced_blocked.push(rec.task_id);
                    }
                }

                tx.commit()?;
                Ok(report)
            })
            .await
    }

    /// Returns the earliest unscanned `retry_due_at` among unfenced `RetryWait` tasks.
    pub async fn earliest_retry_due(
        &self,
        tracker_id: &TrackerId,
        after: DateTime<Utc>,
    ) -> Result<Option<DateTime<Utc>>, JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        self.db
            .interact(move |conn| {
                let mut stmt = conn.prepare(
                    "SELECT retry_due_at FROM journal_tasks
                     WHERE tracker_id = ?1 AND state = 'RetryWait' AND fenced = 0 AND retry_due_at IS NOT NULL",
                )?;
                let mut earliest: Option<DateTime<Utc>> = None;
                let rows = stmt.query_map(params![tracker_str], |row| row.get::<_, String>(0))?;
                for row in rows {
                    let ts = parse_rfc3339(&row?);
                    if ts <= after {
                        continue;
                    }
                    earliest = Some(match earliest {
                        Some(cur) if cur <= ts => cur,
                        _ => ts,
                    });
                }
                Ok(earliest)
            })
            .await
    }

    /// Persists provider health/cooldown status (e.g., `RateLimited` or `Suspended`).
    pub async fn set_provider_status(
        &self,
        provider: &str,
        health: ProviderHealth,
        reason: Option<String>,
        rate_limit_reset_at: Option<DateTime<Utc>>,
        now: DateTime<Utc>,
    ) -> Result<(), JournalError> {
        self.store_provider_status(
            ProviderStatus {
                provider: provider.to_owned(),
                health,
                reason,
                rate_limit_reset_at,
                updated_at: now,
                limits: None,
            },
            None,
            None,
        )
        .await
    }

    pub(crate) async fn store_provider_status(
        &self,
        status: ProviderStatus,
        precheck_failure: Option<FailureClass>,
        cooldown: Option<QuotaCooldown>,
    ) -> Result<(), JournalError> {
        self.db
            .interact(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                // Preserve the exact precheck trigger across restart. Legacy suspensions have no class.
                let health = if let (ProviderHealth::Suspended, Some(failure)) =
                    (status.health, precheck_failure)
                {
                    format!("suspended:{failure}")
                } else {
                    status.health.as_str().to_owned()
                };
                tx.execute(
                    "INSERT INTO journal_provider_state (provider, status, reason, rate_limit_reset_at, updated_at)
                     VALUES (?1, ?2, ?3, ?4, ?5)
                     ON CONFLICT(provider) DO UPDATE SET
                         status = excluded.status,
                         reason = excluded.reason,
                         rate_limit_reset_at = excluded.rate_limit_reset_at,
                         updated_at = excluded.updated_at",
                    params![
                        status.provider,
                        health,
                        status.reason,
                        status.rate_limit_reset_at.map(|ts| ts.to_rfc3339()),
                        status.updated_at.to_rfc3339(),
                    ],
                )?;
                if let Some(cooldown) = &cooldown {
                    store_quota_cooldown(&tx, cooldown)?;
                }
                if let Some(limits) = status.limits {
                    store_provider_limits(&tx, &status.provider, limits)?;
                }
                tx.commit()?;
                Ok(())
            })
            .await
    }

    pub async fn record_provider_limits(
        &self,
        provider: &ProviderId,
        limits: ProviderLimitSnapshot,
    ) -> Result<(), JournalError> {
        let provider = provider.to_string();
        self.db
            .interact(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                store_provider_limits(&tx, &provider, limits)?;
                tx.commit()?;
                Ok(())
            })
            .await
    }

    pub async fn usage_report(
        &self,
        tracker_id: &TrackerId,
        now: DateTime<Utc>,
    ) -> Result<UsageReport, JournalError> {
        let tracker_id = tracker_id.clone();
        self.db
            .interact(move |conn| load_usage_report(conn, &tracker_id, now))
            .await
    }

    pub fn usage_report_blocking(
        &self,
        tracker_id: &TrackerId,
        now: DateTime<Utc>,
    ) -> Result<UsageReport, JournalError> {
        let tracker_id = tracker_id.clone();
        self.db
            .interact_blocking(move |conn| load_usage_report(conn, &tracker_id, now))
    }

    pub async fn task_provider_usage(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
    ) -> Result<Vec<TaskProviderUsage>, JournalError> {
        let tracker_id = tracker_id.clone();
        let task_id = task_id.clone();
        self.db
            .interact(move |conn| {
                load_task_provider_usage(conn, &tracker_id, Some(&task_id))
                    .map(|mut report| report.remove(&task_id).unwrap_or_default())
            })
            .await
    }

    pub fn task_provider_usage_blocking(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
    ) -> Result<Vec<TaskProviderUsage>, JournalError> {
        let tracker_id = tracker_id.clone();
        let task_id = task_id.clone();
        self.db.interact_blocking(move |conn| {
            load_task_provider_usage(conn, &tracker_id, Some(&task_id))
                .map(|mut report| report.remove(&task_id).unwrap_or_default())
        })
    }

    pub async fn task_stage_usage(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
    ) -> Result<Vec<TaskStageUsage>, JournalError> {
        let tracker_id = tracker_id.clone();
        let task_id = task_id.clone();
        self.db
            .interact(move |conn| {
                load_task_stage_usage(conn, &tracker_id, Some(&task_id))
                    .map(|mut report| report.remove(&task_id).unwrap_or_default())
            })
            .await
    }

    pub fn task_stage_usage_blocking(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
    ) -> Result<Vec<TaskStageUsage>, JournalError> {
        let tracker_id = tracker_id.clone();
        let task_id = task_id.clone();
        self.db.interact_blocking(move |conn| {
            load_task_stage_usage(conn, &tracker_id, Some(&task_id))
                .map(|mut report| report.remove(&task_id).unwrap_or_default())
        })
    }

    pub async fn chain_usage_summary(
        &self,
        tracker_id: &TrackerId,
        task_ids: &[TaskId],
    ) -> Result<ChainUsageSummary, JournalError> {
        let tracker_id = tracker_id.clone();
        let task_ids = task_ids.to_vec();
        self.db
            .interact(move |conn| load_chain_usage_summary(conn, &tracker_id, &task_ids))
            .await
    }

    pub fn chain_usage_summary_blocking(
        &self,
        tracker_id: &TrackerId,
        task_ids: &[TaskId],
    ) -> Result<ChainUsageSummary, JournalError> {
        let tracker_id = tracker_id.clone();
        let task_ids = task_ids.to_vec();
        self.db
            .interact_blocking(move |conn| load_chain_usage_summary(conn, &tracker_id, &task_ids))
    }

    pub async fn fallback_summaries(
        &self,
        tracker_id: &TrackerId,
        task_id: Option<&TaskId>,
    ) -> Result<Vec<TaskFallbackSummary>, JournalError> {
        let tracker_id = tracker_id.clone();
        let task_id = task_id.cloned();
        self.db
            .interact(move |conn| load_fallback_summaries(conn, &tracker_id, task_id.as_ref()))
            .await
    }

    pub fn fallback_summaries_blocking(
        &self,
        tracker_id: &TrackerId,
        task_id: Option<&TaskId>,
    ) -> Result<Vec<TaskFallbackSummary>, JournalError> {
        let tracker_id = tracker_id.clone();
        let task_id = task_id.cloned();
        self.db.interact_blocking(move |conn| {
            load_fallback_summaries(conn, &tracker_id, task_id.as_ref())
        })
    }

    pub async fn set_quota_cooldown(&self, cooldown: QuotaCooldown) -> Result<(), JournalError> {
        self.db
            .interact(move |conn| store_quota_cooldown(conn, &cooldown))
            .await
    }

    pub async fn clear_quota_cooldown(
        &self,
        quota_group: &QuotaGroupId,
    ) -> Result<(), JournalError> {
        let quota_group = quota_group.clone();
        self.db
            .interact(move |conn| {
                conn.execute(
                    "DELETE FROM journal_quota_cooldowns WHERE quota_group = ?1",
                    [quota_group.as_str()],
                )?;
                Ok(())
            })
            .await
    }

    pub async fn list_active_quota_cooldowns(
        &self,
        now: DateTime<Utc>,
    ) -> Result<Vec<QuotaCooldown>, JournalError> {
        self.db
            .interact(move |conn| load_active_quota_cooldowns(conn, now))
            .await
    }

    pub fn list_active_quota_cooldowns_blocking(
        &self,
        now: DateTime<Utc>,
    ) -> Result<Vec<QuotaCooldown>, JournalError> {
        self.db
            .interact_blocking(move |conn| load_active_quota_cooldowns(conn, now))
    }

    /// Records a teardown-confirmed runtime fallback transfer and releases the task back to
    /// `Queued` (or `Blocked` when `charge_failure` exhausts `max_failure_retries`), preserving
    /// all task-wide counts and allowances.
    ///
    /// Fails closed with `JournalError::Fenced` if teardown is not confirmed for `generation`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn record_fallback_transfer(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        generation: u64,
        failed_route: ResolvedRoute,
        trigger_class: FailureClass,
        trigger_reason: String,
        failed_candidate: ExcludedCandidate,
        charge_failure: bool,
        max_failure_retries: u32,
        elapsed_ms: u64,
        teardown_receipt: Option<TeardownReceipt>,
        now: DateTime<Utc>,
    ) -> Result<JournalTaskRecord, JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let task_str = task_id.as_str().to_owned();
        let task_id_owned = task_id.clone();
        self.db
            .interact(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let rec = require_current_generation(&tx, &tracker_str, &task_str, generation)?;

                // Enforce confirmed teardown BEFORE authorizing any provider transfer.
                let confirmed = match teardown_receipt.as_ref() {
                    Some(receipt) => receipt.confirms_generation(&task_id_owned, generation),
                    None => generation_teardown_confirmed(&tx, &tracker_str, &task_str, generation)?,
                };
                if !confirmed {
                    return Err(JournalError::Fenced {
                        task_id: task_str,
                        reason: format!(
                            "cannot authorize fallback transfer from generation {generation} without confirmed teardown receipt"
                        ),
                    });
                }

                let now_str = now.to_rfc3339();
                let new_elapsed = rec.active_execution_ms.saturating_add(elapsed_ms);

                let (new_failures, next_op_budget, cap_exhausted) = if charge_failure {
                    let failures = rec.failure_count.saturating_add(1);
                    if rec.operator_retry_budget > 0 {
                        if failures <= max_failure_retries {
                            (failures, rec.operator_retry_budget.saturating_sub(1), false)
                        } else {
                            (failures, 0, true)
                        }
                    } else if failures <= max_failure_retries {
                        (failures, 0, false)
                    } else {
                        (failures, 0, true)
                    }
                } else {
                    (rec.failure_count, rec.operator_retry_budget, false)
                };

                if cap_exhausted {
                    let block_reason = format!(
                        "failure retry cap reached ({max_failure_retries} retries exhausted): {trigger_reason}"
                    );
                    close_generation_tx(
                        &tx,
                        &tracker_str,
                        &task_str,
                        generation,
                        JournalState::Blocked,
                        &block_reason,
                        teardown_receipt.as_ref(),
                        &now_str,
                    )?;
                    tx.execute(
                        "UPDATE journal_tasks
                         SET state = 'Blocked',
                             claimed_generation = NULL,
                             failure_count = ?3,
                             operator_retry_budget = ?4,
                             active_execution_ms = ?5,
                             retry_due_at = NULL,
                             retry_reason = NULL,
                             retry_is_recheck = 0,
                             block_reason = ?6,
                             last_activity_at = ?7,
                             updated_at = ?7
                         WHERE tracker_id = ?1 AND task_id = ?2",
                        params![
                            tracker_str,
                            task_str,
                            new_failures as i64,
                            next_op_budget as i64,
                            new_elapsed as i64,
                            block_reason,
                            now_str,
                        ],
                    )?;
                    delete_fallback_transfer_tx(&tx, &tracker_str, &task_str)?;
                    insert_event_tx(
                        &tx,
                        &tracker_str,
                        &task_str,
                        Some(generation),
                        rec.session_id.as_deref(),
                        rec.turn_id.as_deref(),
                        "warn",
                        "blocked",
                        &block_reason,
                        now,
                    )?;
                } else {
                    let existing_row: Option<(Option<String>, String)> = tx
                        .query_row(
                            "SELECT pending_transfer_json, failed_providers_json
                             FROM journal_fallback_transfers
                             WHERE tracker_id = ?1 AND task_id = ?2",
                            params![tracker_str, task_str],
                            |row| Ok((row.get(0)?, row.get(1)?)),
                        )
                        .optional()?;

                    let mut failed_providers: Vec<ExcludedCandidate> = existing_row
                        .as_ref()
                        .and_then(|(_, json)| serde_json::from_str(json).ok())
                        .unwrap_or_default();
                    if !failed_providers
                        .iter()
                        .any(|candidate| candidate.provider == failed_candidate.provider)
                    {
                        failed_providers.push(failed_candidate);
                    }

                    let primary_route = existing_row
                        .as_ref()
                        .and_then(|(pending_json, _)| pending_json.as_deref())
                        .and_then(|json| serde_json::from_str::<PendingFallbackTransfer>(json).ok())
                        .map(|prev| prev.primary_route);
                    let initial_route = if primary_route.is_none()
                        && failed_route.matched_rule == crate::routing::RouteMatchRule::OrderedFallback
                    {
                        load_first_generation_route(&tx, &tracker_str, &task_str)?
                    } else {
                        None
                    };
                    let primary_route = primary_route
                        .or(initial_route)
                        .unwrap_or_else(|| failed_route.clone());

                    let transfer = PendingFallbackTransfer {
                        primary_route,
                        failed_route: failed_route.clone(),
                        failed_generation: generation,
                        trigger_class,
                        trigger_reason: trigger_reason.clone(),
                        failed_providers: failed_providers.clone(),
                        prior_attempts: rec.cumulative_attempts,
                        recorded_at: now,
                    };

                    let transfer_json =
                        serde_json::to_string(&transfer).map_err(|error| {
                            JournalError::CorruptState {
                                detail: format!("failed to serialize fallback transfer: {error}"),
                            }
                        })?;
                    let failed_json =
                        serde_json::to_string(&failed_providers).map_err(|error| {
                            JournalError::CorruptState {
                                detail: format!(
                                    "failed to serialize failed fallback providers: {error}"
                                ),
                            }
                        })?;

                    let release_reason = format!(
                        "fallback transfer authorized from `{}` after {trigger_class}: {trigger_reason}",
                        failed_route.provider
                    );

                    close_generation_tx(
                        &tx,
                        &tracker_str,
                        &task_str,
                        generation,
                        JournalState::Queued,
                        &release_reason,
                        teardown_receipt.as_ref(),
                        &now_str,
                    )?;

                    tx.execute(
                        "UPDATE journal_tasks
                         SET state = 'Queued',
                             claimed_generation = NULL,
                             failure_count = ?3,
                             operator_retry_budget = ?4,
                             active_execution_ms = ?5,
                             retry_due_at = NULL,
                             retry_reason = ?6,
                             retry_is_recheck = 0,
                             last_activity_at = ?7,
                             updated_at = ?7
                         WHERE tracker_id = ?1 AND task_id = ?2",
                        params![
                            tracker_str,
                            task_str,
                            new_failures as i64,
                            next_op_budget as i64,
                            new_elapsed as i64,
                            release_reason,
                            now_str,
                        ],
                    )?;

                    tx.execute(
                        "INSERT INTO journal_fallback_transfers (
                             tracker_id, task_id, pending_transfer_json, failed_providers_json, updated_at
                         ) VALUES (?1, ?2, ?3, ?4, ?5)
                         ON CONFLICT(tracker_id, task_id) DO UPDATE SET
                             pending_transfer_json = excluded.pending_transfer_json,
                             failed_providers_json = excluded.failed_providers_json,
                             updated_at = excluded.updated_at",
                        params![tracker_str, task_str, transfer_json, failed_json, now_str],
                    )?;

                    insert_event_tx(
                        &tx,
                        &tracker_str,
                        &task_str,
                        Some(generation),
                        rec.session_id.as_deref(),
                        rec.turn_id.as_deref(),
                        "info",
                        "fallback_transfer_queued",
                        &release_reason,
                        now,
                    )?;
                }

                let updated = load_task_record(&tx, &tracker_str, &task_str)?.ok_or_else(|| {
                    JournalError::CorruptState {
                        detail: "task missing after record_fallback_transfer".to_owned(),
                    }
                })?;
                tx.commit()?;
                Ok(updated)
            })
            .await
    }

    pub async fn record_fallback_decision(
        &self,
        decision: FallbackDecision,
    ) -> Result<(), JournalError> {
        self.db
            .interact(move |conn| store_fallback_decision(conn, &decision))
            .await
    }

    pub(crate) async fn record_fallback_exhaustion(
        &self,
        tracker_id: &TrackerId,
        status: TaskRouteStatus,
        decision: FallbackDecision,
    ) -> Result<(), JournalError> {
        let tracker_id = tracker_id.clone();
        self.db
            .interact(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let previous = latest_fallback_decision(&tx, &decision.task_id)?;
                let already_recorded = previous
                    .as_ref()
                    .is_some_and(|previous| same_fallback_decision_shape(previous, &decision));
                if !already_recorded {
                    store_fallback_decision(&tx, &decision)?;
                }
                store_route_status(&tx, tracker_id.as_str(), &status)?;
                tx.commit()?;
                Ok(())
            })
            .await
    }

    pub async fn list_fallback_decisions_for_task(
        &self,
        task_id: &TaskId,
    ) -> Result<Vec<FallbackDecision>, JournalError> {
        let task_id = task_id.clone();
        self.db
            .interact(move |conn| load_fallback_decisions_for_task(conn, &task_id))
            .await
    }

    pub fn list_fallback_decisions_for_task_blocking(
        &self,
        task_id: &TaskId,
    ) -> Result<Vec<FallbackDecision>, JournalError> {
        let task_id = task_id.clone();
        self.db
            .interact_blocking(move |conn| load_fallback_decisions_for_task(conn, &task_id))
    }

    pub async fn latest_fallback_decision(
        &self,
        task_id: &TaskId,
    ) -> Result<Option<FallbackDecision>, JournalError> {
        let task_id = task_id.clone();
        self.db
            .interact(move |conn| latest_fallback_decision(conn, &task_id))
            .await
    }

    /// Reads the durable provider status if present.
    pub async fn get_provider_status(
        &self,
        provider: &str,
    ) -> Result<Option<ProviderStatus>, JournalError> {
        let provider = provider.to_owned();
        self.db
            .interact(move |conn| load_provider_status(conn, &provider))
            .await
    }

    /// Synchronous variant of `get_provider_status` for offline CLI `status`.
    pub fn get_provider_status_blocking(
        &self,
        provider: &str,
    ) -> Result<Option<ProviderStatus>, JournalError> {
        let provider = provider.to_owned();
        self.db
            .interact_blocking(move |conn| load_provider_status(conn, &provider))
    }

    /// Lists all recorded per-provider health/cooldown rows ordered by provider id.
    pub async fn list_provider_statuses(&self) -> Result<Vec<ProviderStatus>, JournalError> {
        self.db.interact(load_all_provider_statuses).await
    }

    pub(crate) async fn list_routing_provider_statuses(
        &self,
    ) -> Result<Vec<RoutingProviderStatus>, JournalError> {
        self.db.interact(load_routing_provider_statuses).await
    }

    /// Synchronous variant of `list_provider_statuses` for offline CLI `status`.
    pub fn list_provider_statuses_blocking(&self) -> Result<Vec<ProviderStatus>, JournalError> {
        self.db.interact_blocking(load_all_provider_statuses)
    }

    /// Persists a dispatch diagnostic independently of task admission and lifecycle state.
    pub async fn record_route_status(
        &self,
        tracker_id: &TrackerId,
        status: TaskRouteStatus,
    ) -> Result<(), JournalError> {
        let tracker_id = tracker_id.clone();
        self.db
            .interact(move |conn| store_route_status(conn, tracker_id.as_str(), &status))
            .await
    }

    pub async fn get_route_status(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
    ) -> Result<Option<TaskRouteStatus>, JournalError> {
        let (tracker_id, task_id) = (tracker_id.clone(), task_id.clone());
        self.db
            .interact(move |conn| load_route_status(conn, &tracker_id, &task_id))
            .await
    }

    pub fn get_route_status_blocking(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
    ) -> Result<Option<TaskRouteStatus>, JournalError> {
        let (tracker_id, task_id) = (tracker_id.clone(), task_id.clone());
        self.db
            .interact_blocking(move |conn| load_route_status(conn, &tracker_id, &task_id))
    }

    pub fn list_route_statuses_blocking(
        &self,
        tracker_id: &TrackerId,
    ) -> Result<Vec<TaskRouteStatus>, JournalError> {
        let tracker_id = tracker_id.clone();
        self.db.interact_blocking(move |conn| {
            if !journal_has_routing_columns(conn) {
                return Ok(Vec::new());
            }
            let mut stmt = conn
                .prepare("SELECT status_json FROM journal_route_statuses WHERE tracker_id = ?1")?;
            let rows = stmt.query_map(params![tracker_id.as_str()], |row| {
                parse_route_status(row.get(0)?)
            })?;
            Ok(rows.collect::<Result<_, _>>()?)
        })
    }

    /// Durably records that a workspace lifecycle hook has started execution.
    /// Must be called BEFORE spawning the hook supervisor so an abrupt crash leaves
    /// an unambiguous in-flight hook marker for startup recovery.
    pub async fn record_hook_started(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        generation: Option<u64>,
        hook_name: &str,
        now: DateTime<Utc>,
    ) -> Result<(), JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let task_str = task_id.as_str().to_owned();
        let hook_name = hook_name.to_owned();
        self.db
            .interact(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let now_str = now.to_rfc3339();
                tx.execute(
                    "UPDATE journal_tasks
                     SET active_hook = ?3,
                         active_hook_generation = ?4,
                         updated_at = ?5
                     WHERE tracker_id = ?1 AND task_id = ?2",
                    params![
                        tracker_str,
                        task_str,
                        hook_name,
                        generation.map(|g| g as i64),
                        now_str
                    ],
                )?;
                insert_event_tx(
                    &tx,
                    &tracker_str,
                    &task_str,
                    generation,
                    None,
                    None,
                    "info",
                    "hook_started",
                    &format!("starting workspace hook `{hook_name}`"),
                    now,
                )?;
                tx.commit()?;
                Ok(())
            })
            .await
    }

    /// Durably records that a workspace lifecycle hook finished (succeeded, failed, or timed out).
    #[allow(clippy::too_many_arguments)]
    pub async fn record_hook_finished(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        generation: Option<u64>,
        hook_name: &str,
        event_kind: &str,
        level: &str,
        message: &str,
        now: DateTime<Utc>,
    ) -> Result<(), JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let task_str = task_id.as_str().to_owned();
        let event_kind = event_kind.to_owned();
        let level = level.to_owned();
        let message = message.to_owned();
        let hook_name = hook_name.to_owned();
        self.db
            .interact(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let now_str = now.to_rfc3339();
                tx.execute(
                    "UPDATE journal_tasks
                     SET active_hook = CASE WHEN active_hook = ?3 THEN NULL ELSE active_hook END,
                         active_hook_generation = CASE WHEN active_hook = ?3 THEN NULL ELSE active_hook_generation END,
                         updated_at = ?4
                     WHERE tracker_id = ?1 AND task_id = ?2",
                    params![tracker_str, task_str, hook_name, now_str],
                )?;
                insert_event_tx(
                    &tx,
                    &tracker_str,
                    &task_str,
                    generation,
                    None,
                    None,
                    &level,
                    &event_kind,
                    &message,
                    now,
                )?;
                tx.commit()?;
                Ok(())
            })
            .await
    }

    /// Durably records that a workspace lifecycle hook was interrupted before completion
    /// (by cancellation, service shutdown, or crash), preventing silent replay.
    pub async fn record_hook_interrupted(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        generation: Option<u64>,
        hook_name: &str,
        reason: &str,
        now: DateTime<Utc>,
    ) -> Result<(), JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let task_str = task_id.as_str().to_owned();
        let hook_name = hook_name.to_owned();
        let reason = reason.to_owned();
        self.db
            .interact(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let now_str = now.to_rfc3339();
                tx.execute(
                    "UPDATE journal_tasks
                     SET active_hook = NULL,
                         active_hook_generation = NULL,
                         interrupted_hook = ?3,
                         updated_at = ?4
                     WHERE tracker_id = ?1 AND task_id = ?2",
                    params![tracker_str, task_str, hook_name, now_str],
                )?;
                insert_event_tx(
                    &tx,
                    &tracker_str,
                    &task_str,
                    generation,
                    None,
                    None,
                    "warn",
                    "hook_interrupted",
                    &format!("workspace hook `{hook_name}` interrupted: {reason}"),
                    now,
                )?;
                tx.commit()?;
                Ok(())
            })
            .await
    }

    /// Durably records worktree cleanup progress or retention reason for a task.
    pub async fn record_cleanup_state(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        cleanup_state: &str,
        cleanup_reason: Option<String>,
        event_kind: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<(), JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let task_str = task_id.as_str().to_owned();
        let cleanup_state = cleanup_state.to_owned();
        let event_kind = event_kind.map(str::to_owned);
        self.db
            .interact(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let now_str = now.to_rfc3339();
                tx.execute(
                    "UPDATE journal_tasks
                     SET cleanup_state = ?3,
                         cleanup_reason = ?4,
                         updated_at = ?5
                     WHERE tracker_id = ?1 AND task_id = ?2",
                    params![
                        tracker_str,
                        task_str,
                        cleanup_state,
                        cleanup_reason,
                        now_str
                    ],
                )?;
                if let Some(kind) = event_kind {
                    let msg = cleanup_reason.as_deref().unwrap_or(&cleanup_state);
                    insert_event_tx(
                        &tx,
                        &tracker_str,
                        &task_str,
                        None,
                        None,
                        None,
                        "info",
                        &kind,
                        msg,
                        now,
                    )?;
                }
                tx.commit()?;
                Ok(())
            })
            .await
    }

    /// Updates durable service metadata (workflow digest, last poll time, reload status, last errors).
    pub async fn update_service_meta(&self, meta: ServiceMetaRecord) -> Result<(), JournalError> {
        self.db
            .interact(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let existing = load_service_meta_tx(&tx)?;
                let global_mode = meta.global_mode.or(existing.global_mode);
                let project_mode = meta.project_mode.or(existing.project_mode);
                tx.execute(
                    "INSERT INTO journal_service_meta (
                        id, workflow_digest, last_poll_at, last_candidate_error, last_refresh_error,
                        last_reload_at, last_reload_error, pending_reload_authorization,
                        global_mode, project_mode, updated_at
                    ) VALUES (1, ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
                    ON CONFLICT(id) DO UPDATE SET
                        workflow_digest = excluded.workflow_digest,
                        last_poll_at = excluded.last_poll_at,
                        last_candidate_error = excluded.last_candidate_error,
                        last_refresh_error = excluded.last_refresh_error,
                        last_reload_at = excluded.last_reload_at,
                        last_reload_error = excluded.last_reload_error,
                        pending_reload_authorization = excluded.pending_reload_authorization,
                        global_mode = excluded.global_mode,
                        project_mode = excluded.project_mode,
                        updated_at = excluded.updated_at",
                    params![
                        meta.workflow_digest,
                        meta.last_poll_at.map(|ts| ts.to_rfc3339()),
                        meta.last_candidate_error,
                        meta.last_refresh_error,
                        meta.last_reload_at.map(|ts| ts.to_rfc3339()),
                        meta.last_reload_error,
                        meta.pending_reload_authorization,
                        global_mode.map(|m| m.as_str().to_owned()),
                        project_mode.map(|m| m.as_str().to_owned()),
                        meta.updated_at.map(|ts| ts.to_rfc3339()),
                    ],
                )?;
                tx.commit()?;
                Ok(())
            })
            .await
    }

    /// Reads the last committed service metadata snapshot asynchronously.
    pub async fn get_service_meta(&self) -> Result<ServiceMetaRecord, JournalError> {
        self.db.interact(load_service_meta).await
    }

    /// Reads the last committed service metadata snapshot.
    pub fn get_service_meta_blocking(&self) -> Result<ServiceMetaRecord, JournalError> {
        self.db.interact_blocking(load_service_meta)
    }

    /// Persists the global execution mode default (Phase 3A).
    pub async fn set_global_mode(
        &self,
        mode: Option<ExecutionMode>,
        now: DateTime<Utc>,
    ) -> Result<ServiceMetaRecord, JournalError> {
        self.db
            .interact(move |conn| set_meta_mode_conn(conn, true, mode, now))
            .await
    }

    pub fn set_global_mode_blocking(
        &self,
        mode: Option<ExecutionMode>,
        now: DateTime<Utc>,
    ) -> Result<ServiceMetaRecord, JournalError> {
        self.db
            .interact_blocking(move |conn| set_meta_mode_conn(conn, true, mode, now))
    }

    /// Persists the project execution mode override (Phase 3A).
    pub async fn set_project_mode(
        &self,
        mode: Option<ExecutionMode>,
        now: DateTime<Utc>,
    ) -> Result<ServiceMetaRecord, JournalError> {
        self.db
            .interact(move |conn| set_meta_mode_conn(conn, false, mode, now))
            .await
    }

    pub fn set_project_mode_blocking(
        &self,
        mode: Option<ExecutionMode>,
        now: DateTime<Utc>,
    ) -> Result<ServiceMetaRecord, JournalError> {
        self.db
            .interact_blocking(move |conn| set_meta_mode_conn(conn, false, mode, now))
    }

    /// Initializes or updates a task's durable Phase 3 interaction metadata (mode, owner,
    /// parent subtask link, workspace key) with edit-ownership conflict enforcement.
    #[allow(clippy::too_many_arguments)]
    pub async fn initialize_task_interaction(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        mode_override: Option<ExecutionMode>,
        effective_mode: ExecutionMode,
        owner: TaskOwner,
        parent_task_id: Option<TaskId>,
        edit_workspace_key: Option<String>,
        now: DateTime<Utc>,
    ) -> Result<JournalTaskRecord, JournalError> {
        self.initialize_task_interaction_atomic(
            tracker_id,
            task_id,
            mode_override,
            effective_mode,
            owner,
            parent_task_id,
            edit_workspace_key,
            now,
            None,
        )
        .await
    }

    /// Atomically initializes durable interaction metadata and, when `tx_hook` is supplied,
    /// releases the local tracker's setup-pending hold in the same SQLite transaction.
    #[allow(clippy::too_many_arguments)]
    pub async fn initialize_task_interaction_atomic(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        mode_override: Option<ExecutionMode>,
        effective_mode: ExecutionMode,
        owner: TaskOwner,
        parent_task_id: Option<TaskId>,
        edit_workspace_key: Option<String>,
        now: DateTime<Utc>,
        tx_hook: Option<Arc<dyn LocalTrackerTxHook>>,
    ) -> Result<JournalTaskRecord, JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let task_str = task_id.as_str().to_owned();
        let parent_str = parent_task_id.map(|id| id.as_str().to_owned());
        self.db
            .interact(move |conn| {
                initialize_task_interaction_conn(
                    conn,
                    &tracker_str,
                    &task_str,
                    mode_override,
                    effective_mode,
                    owner,
                    parent_str.as_deref(),
                    edit_workspace_key.as_deref(),
                    now,
                    tx_hook.as_deref(),
                )
            })
            .await
    }

    #[allow(clippy::too_many_arguments)]
    pub fn initialize_task_interaction_blocking(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        mode_override: Option<ExecutionMode>,
        effective_mode: ExecutionMode,
        owner: TaskOwner,
        parent_task_id: Option<TaskId>,
        edit_workspace_key: Option<String>,
        now: DateTime<Utc>,
    ) -> Result<JournalTaskRecord, JournalError> {
        self.initialize_task_interaction_atomic_blocking(
            tracker_id,
            task_id,
            mode_override,
            effective_mode,
            owner,
            parent_task_id,
            edit_workspace_key,
            now,
            None,
        )
    }

    /// Synchronous variant of `initialize_task_interaction_atomic` for offline CLI mutations.
    #[allow(clippy::too_many_arguments)]
    pub fn initialize_task_interaction_atomic_blocking(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        mode_override: Option<ExecutionMode>,
        effective_mode: ExecutionMode,
        owner: TaskOwner,
        parent_task_id: Option<TaskId>,
        edit_workspace_key: Option<String>,
        now: DateTime<Utc>,
        tx_hook: Option<Arc<dyn LocalTrackerTxHook>>,
    ) -> Result<JournalTaskRecord, JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let task_str = task_id.as_str().to_owned();
        let parent_str = parent_task_id.map(|id| id.as_str().to_owned());
        self.db.interact_blocking(move |conn| {
            initialize_task_interaction_conn(
                conn,
                &tracker_str,
                &task_str,
                mode_override,
                effective_mode,
                owner,
                parent_str.as_deref(),
                edit_workspace_key.as_deref(),
                now,
                tx_hook.as_deref(),
            )
        })
    }

    /// Changes a task's execution mode (Phase 3A).
    ///
    /// - When the task is not live, applies immediately and increments `journal_revision`.
    /// - When the task is live (`Preparing`/`Running`/`Verifying`), records `pending_mode`
    ///   to take effect at the next safe checkpoint and returns `ModeChangeTiming::NextSafeCheckpoint`.
    /// - Tightening to a more restrictive mode invalidates any unused approval grants.
    pub async fn set_task_mode(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        new_mode: ExecutionMode,
        now: DateTime<Utc>,
    ) -> Result<ModeChangeReceipt, JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let task_str = task_id.as_str().to_owned();
        self.db
            .interact(move |conn| set_task_mode_conn(conn, &tracker_str, &task_str, new_mode, now))
            .await
    }

    pub fn set_task_mode_blocking(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        new_mode: ExecutionMode,
        now: DateTime<Utc>,
    ) -> Result<ModeChangeReceipt, JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let task_str = task_id.as_str().to_owned();
        self.db.interact_blocking(move |conn| {
            set_task_mode_conn(conn, &tracker_str, &task_str, new_mode, now)
        })
    }

    /// Promotes a queued `pending_mode` to `effective_mode` at a safe worker checkpoint (Phase 3A).
    pub async fn apply_pending_mode_checkpoint(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        generation: u64,
        new_mode: ExecutionMode,
        now: DateTime<Utc>,
    ) -> Result<JournalTaskRecord, JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let task_str = task_id.as_str().to_owned();
        self.db
            .interact(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let rec = load_task_record(&tx, &tracker_str, &task_str)?.ok_or_else(|| {
                    JournalError::InvalidTransition {
                        task_id: task_str.clone(),
                        from: "missing".to_owned(),
                        reason: "task record not found".to_owned(),
                    }
                })?;
                if rec.current_generation != generation {
                    return Err(JournalError::StaleGeneration {
                        task_id: task_str,
                        generation,
                        current: rec.current_generation,
                    });
                }
                let applied = rec.pending_mode.unwrap_or(new_mode);
                let more_restrictive = applied.is_more_restrictive_than(rec.effective_mode);
                let now_str = now.to_rfc3339();
                if more_restrictive {
                    mark_task_pending_requests_obsolete_tx(&tx, &tracker_str, &task_str, &now_str)?;
                }
                let clear_grant = if more_restrictive {
                    None
                } else {
                    rec.approval_grant.as_ref()
                };
                let grant_json =
                    clear_grant
                        .map(serde_json::to_string)
                        .transpose()
                        .map_err(|e| JournalError::CorruptState {
                            detail: e.to_string(),
                        })?;
                tx.execute(
                    "UPDATE journal_tasks
                     SET effective_mode = ?3,
                         task_mode_override = ?3,
                         pending_mode = NULL,
                         approval_grant_json = ?4,
                         journal_revision = journal_revision + 1,
                         last_activity_at = ?5,
                         updated_at = ?5
                     WHERE tracker_id = ?1 AND task_id = ?2",
                    params![tracker_str, task_str, applied.as_str(), grant_json, now_str],
                )?;
                insert_event_tx(
                    &tx,
                    &tracker_str,
                    &task_str,
                    Some(generation),
                    rec.session_id.as_deref(),
                    rec.turn_id.as_deref(),
                    "info",
                    "mode_checkpoint_applied",
                    &format!("applied mode `{applied}` at safe checkpoint"),
                    now,
                )?;
                let updated = load_task_record(&tx, &tracker_str, &task_str)?
                    .expect("updated task must exist");
                tx.commit()?;
                Ok(updated)
            })
            .await
    }

    /// Updates explicit human/agent edit ownership for a task (Phase 3A & 3C).
    ///
    /// Refuses conflicting edit ownership: cannot hand ownership to a human while an agent
    /// worker is live, and cannot assign overlapping edit ownership to a workspace key already
    /// held by another active task.
    pub async fn set_task_owner(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        new_owner: TaskOwner,
        now: DateTime<Utc>,
    ) -> Result<JournalTaskRecord, JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let task_str = task_id.as_str().to_owned();
        self.db
            .interact(move |conn| {
                set_task_owner_conn(conn, &tracker_str, &task_str, new_owner, now)
            })
            .await
    }

    pub fn set_task_owner_blocking(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        new_owner: TaskOwner,
        now: DateTime<Utc>,
    ) -> Result<JournalTaskRecord, JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let task_str = task_id.as_str().to_owned();
        self.db.interact_blocking(move |conn| {
            set_task_owner_conn(conn, &tracker_str, &task_str, new_owner, now)
        })
    }

    /// Records a durable pending human approval or input request bound to the exact task and
    /// journal revision, closing the active generation and transitioning to `AwaitingHuman` (Phase 3B).
    #[allow(clippy::too_many_arguments)]
    pub async fn record_interaction_request(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        generation: u64,
        kind: InteractionRequestKind,
        action: Option<ConsequentialAction>,
        summary: String,
        detail: Option<String>,
        plan: Option<String>,
        task_revision: u64,
        teardown_receipt: Option<TeardownReceipt>,
        now: DateTime<Utc>,
    ) -> Result<(JournalTaskRecord, InteractionRequest), JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let task_str = task_id.as_str().to_owned();
        self.db
            .interact(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let rec = load_task_record(&tx, &tracker_str, &task_str)?.ok_or_else(|| {
                    JournalError::InvalidTransition {
                        task_id: task_str.clone(),
                        from: "missing".to_owned(),
                        reason: "task record not found".to_owned(),
                    }
                })?;
                if rec.current_generation != generation {
                    return Err(JournalError::StaleGeneration {
                        task_id: task_str,
                        generation,
                        current: rec.current_generation,
                    });
                }
                let now_str = now.to_rfc3339();
                mark_task_pending_requests_obsolete_tx(&tx, &tracker_str, &task_str, &now_str)?;

                // Close active generation cleanly.
                let td_confirmed = teardown_receipt
                    .as_ref()
                    .map(|r| r.confirmed_at.to_rfc3339());
                let td_exit = teardown_receipt.as_ref().and_then(|r| r.exit_status);
                let td_sig = teardown_receipt.as_ref().and_then(|r| r.signal);
                let td_disappeared = teardown_receipt
                    .as_ref()
                    .map(|r| i64::from(r.group_disappeared));
                let td_path = teardown_receipt
                    .as_ref()
                    .map(|r| r.receipt_path.to_string_lossy().into_owned());
                let td_sha = teardown_receipt
                    .as_ref()
                    .and_then(|r| r.receipt_sha256.clone());
                tx.execute(
                    "UPDATE journal_generations
                     SET active = 0,
                         state = 'AwaitingHuman',
                         ended_at = ?4,
                         outcome = ?5,
                         teardown_confirmed_at = COALESCE(?6, teardown_confirmed_at),
                         teardown_exit_status = COALESCE(?7, teardown_exit_status),
                         teardown_signal = COALESCE(?8, teardown_signal),
                         teardown_group_disappeared = COALESCE(?9, teardown_group_disappeared),
                         teardown_receipt_path = COALESCE(?10, teardown_receipt_path),
                         teardown_receipt_sha256 = COALESCE(?11, teardown_receipt_sha256)
                     WHERE tracker_id = ?1 AND task_id = ?2 AND generation = ?3",
                    params![
                        tracker_str,
                        task_str,
                        generation as i64,
                        now_str,
                        format!("awaiting_human:{kind}"),
                        td_confirmed,
                        td_exit,
                        td_sig,
                        td_disappeared,
                        td_path,
                        td_sha,
                    ],
                )?;

                let new_journal_rev = rec.journal_revision.saturating_add(1);
                let request_id = format!("req-{task_str}-g{generation}-r{new_journal_rev}");
                let request = InteractionRequest {
                    request_id: request_id.clone(),
                    task_id: TaskId::new(task_str.clone()).expect("non-empty task_id"),
                    kind,
                    action,
                    summary: summary.clone(),
                    detail: detail.clone(),
                    plan: plan.clone(),
                    bound_task_revision: task_revision,
                    bound_journal_revision: new_journal_rev,
                    status: InteractionRequestStatus::Pending,
                    response_text: None,
                    created_at: now,
                    resolved_at: None,
                };
                let req_json = serde_json::to_string(&request).map_err(|e| {
                    JournalError::CorruptState {
                        detail: e.to_string(),
                    }
                })?;

                tx.execute(
                    "INSERT INTO journal_interaction_requests (
                        request_id, tracker_id, task_id, kind, action, summary, detail, plan,
                        bound_task_revision, bound_journal_revision, status, response_text,
                        created_at, resolved_at
                     ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, 'pending', NULL, ?11, NULL)",
                    params![
                        request_id,
                        tracker_str,
                        task_str,
                        kind.as_str(),
                        action.map(|a| a.as_str().to_owned()),
                        summary,
                        detail,
                        plan,
                        task_revision as i64,
                        new_journal_rev as i64,
                        now_str,
                    ],
                )?;

                tx.execute(
                    "UPDATE journal_tasks
                     SET state = 'AwaitingHuman',
                         journal_revision = ?3,
                         claimed_generation = NULL,
                         retry_due_at = NULL,
                         pending_request_json = ?4,
                         approval_grant_json = NULL,
                         last_activity_at = ?5,
                         updated_at = ?5
                     WHERE tracker_id = ?1 AND task_id = ?2",
                    params![tracker_str, task_str, new_journal_rev as i64, req_json, now_str],
                )?;

                insert_event_tx(
                    &tx,
                    &tracker_str,
                    &task_str,
                    Some(generation),
                    rec.session_id.as_deref(),
                    rec.turn_id.as_deref(),
                    "info",
                    "awaiting_human",
                    &format!("paused for human {kind} ({request_id} @ rev {new_journal_rev}): {}", request.summary),
                    now,
                )?;

                let updated = load_task_record(&tx, &tracker_str, &task_str)?
                    .expect("updated task must exist");
                tx.commit()?;
                Ok((updated, request))
            })
            .await
    }

    /// Resolves a pending human approval, rejection, or input response bound to the exact
    /// `(request_id, expected_revision)` pair (Phase 3B).
    ///
    /// Replaying an already-resolved, obsolete, or revision-mismatched request is rejected
    /// and never authorizes an edit.
    #[allow(clippy::too_many_arguments)]
    pub async fn resolve_interaction_request(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        request_id: &str,
        expected_revision: u64,
        decision: InteractionDecision,
        note: Option<String>,
        now: DateTime<Utc>,
    ) -> Result<(JournalTaskRecord, InteractionRequest), JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let task_str = task_id.as_str().to_owned();
        let request_id = request_id.to_owned();
        self.db
            .interact(move |conn| {
                resolve_interaction_request_conn(
                    conn,
                    &tracker_str,
                    &task_str,
                    &request_id,
                    expected_revision,
                    decision,
                    note,
                    now,
                )
            })
            .await
    }

    #[allow(clippy::too_many_arguments)]
    pub fn resolve_interaction_request_blocking(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        request_id: &str,
        expected_revision: u64,
        decision: InteractionDecision,
        note: Option<String>,
        now: DateTime<Utc>,
    ) -> Result<(JournalTaskRecord, InteractionRequest), JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let task_str = task_id.as_str().to_owned();
        let request_id = request_id.to_owned();
        self.db.interact_blocking(move |conn| {
            resolve_interaction_request_conn(
                conn,
                &tracker_str,
                &task_str,
                &request_id,
                expected_revision,
                decision,
                note,
                now,
            )
        })
    }

    /// Persists the codebase-grounded Learn explanation & progressive hints and hands the
    /// worktree turn to the human (`AwaitingHuman`, `owner = Human`) across restarts (Phase 3D).
    #[allow(clippy::too_many_arguments)]
    pub async fn record_learn_explanation(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        generation: u64,
        explanation: String,
        grounded_files: Vec<String>,
        hints: Vec<String>,
        teardown_receipt: Option<TeardownReceipt>,
        now: DateTime<Utc>,
    ) -> Result<JournalTaskRecord, JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let task_str = task_id.as_str().to_owned();
        self.db
            .interact(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let rec = load_task_record(&tx, &tracker_str, &task_str)?.ok_or_else(|| {
                    JournalError::InvalidTransition {
                        task_id: task_str.clone(),
                        from: "missing".to_owned(),
                        reason: "task record not found".to_owned(),
                    }
                })?;
                if rec.current_generation != generation {
                    return Err(JournalError::StaleGeneration {
                        task_id: task_str,
                        generation,
                        current: rec.current_generation,
                    });
                }
                let now_str = now.to_rfc3339();
                let td_confirmed = teardown_receipt
                    .as_ref()
                    .map(|r| r.confirmed_at.to_rfc3339());
                let td_exit = teardown_receipt.as_ref().and_then(|r| r.exit_status);
                let td_sig = teardown_receipt.as_ref().and_then(|r| r.signal);
                let td_disappeared = teardown_receipt
                    .as_ref()
                    .map(|r| i64::from(r.group_disappeared));
                let td_path = teardown_receipt
                    .as_ref()
                    .map(|r| r.receipt_path.to_string_lossy().into_owned());
                let td_sha = teardown_receipt
                    .as_ref()
                    .and_then(|r| r.receipt_sha256.clone());
                tx.execute(
                    "UPDATE journal_generations
                     SET active = 0,
                         state = 'AwaitingHuman',
                         ended_at = ?4,
                         outcome = 'learn_explanation_ready',
                         teardown_confirmed_at = COALESCE(?5, teardown_confirmed_at),
                         teardown_exit_status = COALESCE(?6, teardown_exit_status),
                         teardown_signal = COALESCE(?7, teardown_signal),
                         teardown_group_disappeared = COALESCE(?8, teardown_group_disappeared),
                         teardown_receipt_path = COALESCE(?9, teardown_receipt_path),
                         teardown_receipt_sha256 = COALESCE(?10, teardown_receipt_sha256)
                     WHERE tracker_id = ?1 AND task_id = ?2 AND generation = ?3",
                    params![
                        tracker_str,
                        task_str,
                        generation as i64,
                        now_str,
                        td_confirmed,
                        td_exit,
                        td_sig,
                        td_disappeared,
                        td_path,
                        td_sha,
                    ],
                )?;

                let learn_state = LearnState {
                    stage: LearnStage::AwaitingHumanAttempt,
                    explanation: Some(explanation),
                    grounded_files,
                    hints,
                    hints_revealed: 0,
                    human_notes: None,
                    human_attempt_digest: None,
                    review_feedback: None,
                    learning_summary: None,
                    human_attempt_preserved: None,
                };
                let learn_json = serde_json::to_string(&learn_state).map_err(|e| {
                    JournalError::CorruptState {
                        detail: e.to_string(),
                    }
                })?;

                tx.execute(
                    "UPDATE journal_tasks
                     SET state = 'AwaitingHuman',
                         owner = 'human',
                         claimed_generation = NULL,
                         retry_due_at = NULL,
                         learn_state_json = ?3,
                         journal_revision = journal_revision + 1,
                         last_activity_at = ?4,
                         updated_at = ?4
                     WHERE tracker_id = ?1 AND task_id = ?2",
                    params![tracker_str, task_str, learn_json, now_str],
                )?;
                insert_event_tx(
                    &tx,
                    &tracker_str,
                    &task_str,
                    Some(generation),
                    rec.session_id.as_deref(),
                    rec.turn_id.as_deref(),
                    "info",
                    "learn_explanation_ready",
                    "Learn explanation ready; awaiting human implementation attempt",
                    now,
                )?;
                let updated = load_task_record(&tx, &tracker_str, &task_str)?
                    .expect("updated task must exist");
                tx.commit()?;
                Ok(updated)
            })
            .await
    }

    /// Reveals the next progressive hint before a solution during `Learn` mode (Phase 3D).
    pub async fn reveal_learn_hint(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        now: DateTime<Utc>,
    ) -> Result<(JournalTaskRecord, Option<String>), JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let task_str = task_id.as_str().to_owned();
        self.db
            .interact(move |conn| reveal_learn_hint_conn(conn, &tracker_str, &task_str, now))
            .await
    }

    pub fn reveal_learn_hint_blocking(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        now: DateTime<Utc>,
    ) -> Result<(JournalTaskRecord, Option<String>), JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let task_str = task_id.as_str().to_owned();
        self.db.interact_blocking(move |conn| {
            reveal_learn_hint_conn(conn, &tracker_str, &task_str, now)
        })
    }

    /// Submits the human's implementation attempt in `Learn` mode for read-only review and
    /// learning summary while recording the human attempt's content digest (Phase 3D).
    pub async fn submit_learn_attempt(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        human_attempt_digest: Option<String>,
        notes: Option<String>,
        now: DateTime<Utc>,
    ) -> Result<JournalTaskRecord, JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let task_str = task_id.as_str().to_owned();
        self.db
            .interact(move |conn| {
                submit_learn_attempt_conn(
                    conn,
                    &tracker_str,
                    &task_str,
                    human_attempt_digest,
                    notes,
                    now,
                )
            })
            .await
    }

    pub fn submit_learn_attempt_blocking(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        human_attempt_digest: Option<String>,
        notes: Option<String>,
        now: DateTime<Utc>,
    ) -> Result<JournalTaskRecord, JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let task_str = task_id.as_str().to_owned();
        self.db.interact_blocking(move |conn| {
            submit_learn_attempt_conn(
                conn,
                &tracker_str,
                &task_str,
                human_attempt_digest,
                notes,
                now,
            )
        })
    }

    /// Persists the read-only Learn review feedback and short learning summary, confirming
    /// whether the human's attempt was left intact, and transitions to `HumanReview` (Phase 3D).
    #[allow(clippy::too_many_arguments)]
    pub async fn record_learn_review(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        generation: u64,
        review_feedback: String,
        learning_summary: String,
        human_attempt_preserved: bool,
        worktree_content_digest: String,
        evidence_path: Option<PathBuf>,
        teardown_receipt: Option<TeardownReceipt>,
        now: DateTime<Utc>,
    ) -> Result<JournalTaskRecord, JournalError> {
        let tracker_str = tracker_id.as_str().to_owned();
        let task_str = task_id.as_str().to_owned();
        self.db
            .interact(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let rec = load_task_record(&tx, &tracker_str, &task_str)?.ok_or_else(|| {
                    JournalError::InvalidTransition {
                        task_id: task_str.clone(),
                        from: "missing".to_owned(),
                        reason: "task record not found".to_owned(),
                    }
                })?;
                if rec.current_generation != generation {
                    return Err(JournalError::StaleGeneration {
                        task_id: task_str,
                        generation,
                        current: rec.current_generation,
                    });
                }
                let now_str = now.to_rfc3339();
                let td_confirmed = teardown_receipt
                    .as_ref()
                    .map(|r| r.confirmed_at.to_rfc3339());
                let td_exit = teardown_receipt.as_ref().and_then(|r| r.exit_status);
                let td_sig = teardown_receipt.as_ref().and_then(|r| r.signal);
                let td_disappeared = teardown_receipt
                    .as_ref()
                    .map(|r| i64::from(r.group_disappeared));
                let td_path = teardown_receipt
                    .as_ref()
                    .map(|r| r.receipt_path.to_string_lossy().into_owned());
                let td_sha = teardown_receipt
                    .as_ref()
                    .and_then(|r| r.receipt_sha256.clone());
                tx.execute(
                    "UPDATE journal_generations
                     SET active = 0,
                         state = 'HumanReview',
                         ended_at = ?4,
                         outcome = 'learn_review_ready',
                         teardown_confirmed_at = COALESCE(?5, teardown_confirmed_at),
                         teardown_exit_status = COALESCE(?6, teardown_exit_status),
                         teardown_signal = COALESCE(?7, teardown_signal),
                         teardown_group_disappeared = COALESCE(?8, teardown_group_disappeared),
                         teardown_receipt_path = COALESCE(?9, teardown_receipt_path),
                         teardown_receipt_sha256 = COALESCE(?10, teardown_receipt_sha256)
                     WHERE tracker_id = ?1 AND task_id = ?2 AND generation = ?3",
                    params![
                        tracker_str,
                        task_str,
                        generation as i64,
                        now_str,
                        td_confirmed,
                        td_exit,
                        td_sig,
                        td_disappeared,
                        td_path,
                        td_sha,
                    ],
                )?;

                let mut learn_state = rec.learn_state.unwrap_or_default();
                learn_state.stage = LearnStage::Completed;
                learn_state.review_feedback = Some(review_feedback);
                learn_state.learning_summary = Some(learning_summary);
                learn_state.human_attempt_preserved = Some(human_attempt_preserved);
                let learn_json = serde_json::to_string(&learn_state).map_err(|e| {
                    JournalError::CorruptState {
                        detail: e.to_string(),
                    }
                })?;

                tx.execute(
                    "UPDATE journal_tasks
                     SET state = 'HumanReview',
                         claimed_generation = NULL,
                         retry_due_at = NULL,
                         learn_state_json = ?3,
                         verified_content_digest = ?4,
                         evidence_path = COALESCE(?5, evidence_path),
                         journal_revision = journal_revision + 1,
                         last_activity_at = ?6,
                         updated_at = ?6
                     WHERE tracker_id = ?1 AND task_id = ?2",
                    params![
                        tracker_str,
                        task_str,
                        learn_json,
                        worktree_content_digest,
                        evidence_path.map(|p| p.to_string_lossy().into_owned()),
                        now_str,
                    ],
                )?;
                insert_event_tx(
                    &tx,
                    &tracker_str,
                    &task_str,
                    Some(generation),
                    rec.session_id.as_deref(),
                    rec.turn_id.as_deref(),
                    "info",
                    "learn_review_ready",
                    &format!(
                        "Learn review complete (human_attempt_preserved={human_attempt_preserved})"
                    ),
                    now,
                )?;
                let updated = load_task_record(&tx, &tracker_str, &task_str)?
                    .expect("updated task must exist");
                tx.commit()?;
                Ok(updated)
            })
            .await
    }
}

fn mark_done_atomic_conn(
    conn: &mut rusqlite::Connection,
    tracker_str: &str,
    task_id: &TaskId,
    expected_revision: Option<u64>,
    tx_hook: Option<&dyn LocalTrackerTxHook>,
    now: DateTime<Utc>,
) -> Result<(JournalTaskRecord, u64), JournalError> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let result = mark_done_tx(
        &tx,
        tracker_str,
        task_id,
        expected_revision,
        tx_hook,
        now,
        "operator marked verified HumanReview task Done",
    )?;
    tx.commit()?;
    Ok(result)
}

fn mark_done_tx(
    tx: &rusqlite::Transaction<'_>,
    tracker_str: &str,
    task_id: &TaskId,
    expected_revision: Option<u64>,
    tx_hook: Option<&dyn LocalTrackerTxHook>,
    now: DateTime<Utc>,
    audit_message: &str,
) -> Result<(JournalTaskRecord, u64), JournalError> {
    let task_str = task_id.as_str();
    let rec = load_task_record(tx, tracker_str, task_str)?.ok_or_else(|| {
        JournalError::InvalidTransition {
            task_id: task_str.to_owned(),
            from: "Queued".to_owned(),
            reason:
                "task must be in HumanReview with a passing verification record before marking Done"
                    .to_owned(),
        }
    })?;
    if rec.state != JournalState::HumanReview {
        return Err(JournalError::InvalidTransition {
            task_id: task_str.to_owned(),
            from: rec.state.to_string(),
            reason: "only tasks in HumanReview may be marked Done".to_owned(),
        });
    }
    if rec.verified_content_digest.is_none() {
        return Err(JournalError::InvalidTransition {
            task_id: task_str.to_owned(),
            from: "HumanReview".to_owned(),
            reason: "refusing completion: no current passing verification record".to_owned(),
        });
    }

    let new_rev = if let Some(hook) = tx_hook {
        hook.mark_done_in_tx(tx, task_id, expected_revision, now)?
    } else {
        if let Some(exp) = expected_revision
            && rec.journal_revision != exp
        {
            return Err(JournalError::StaleRevision {
                task_id: task_str.to_owned(),
                expected: exp,
                actual: rec.journal_revision,
            });
        }
        rec.journal_revision.saturating_add(1)
    };

    let now_str = now.to_rfc3339();
    tx.execute(
        "UPDATE journal_tasks
         SET state = 'Done',
             journal_revision = journal_revision + 1,
             claimed_generation = NULL,
             retry_due_at = NULL,
             last_activity_at = ?3,
             updated_at = ?3
         WHERE tracker_id = ?1 AND task_id = ?2",
        params![tracker_str, task_str, now_str],
    )?;
    delete_fallback_transfer_tx(tx, tracker_str, task_str)?;
    insert_event_tx(
        tx,
        tracker_str,
        task_str,
        None,
        None,
        None,
        "info",
        "done",
        audit_message,
        now,
    )?;

    let updated =
        load_task_record(tx, tracker_str, task_str)?.ok_or_else(|| JournalError::CorruptState {
            detail: "task missing after mark_done".to_owned(),
        })?;
    Ok((updated, new_rev))
}

fn set_meta_mode_conn(
    conn: &mut rusqlite::Connection,
    is_global: bool,
    mode: Option<ExecutionMode>,
    now: DateTime<Utc>,
) -> Result<ServiceMetaRecord, JournalError> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let mut meta = load_service_meta_tx(&tx)?;
    if is_global {
        meta.global_mode = mode;
    } else {
        meta.project_mode = mode;
    }
    meta.updated_at = Some(now);
    tx.execute(
        "INSERT INTO journal_service_meta (
            id, workflow_digest, last_poll_at, last_candidate_error, last_refresh_error,
            last_reload_at, last_reload_error, pending_reload_authorization,
            global_mode, project_mode, updated_at
        ) VALUES (1, ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
        ON CONFLICT(id) DO UPDATE SET
            global_mode = excluded.global_mode,
            project_mode = excluded.project_mode,
            updated_at = excluded.updated_at",
        params![
            meta.workflow_digest,
            meta.last_poll_at.map(|ts| ts.to_rfc3339()),
            meta.last_candidate_error,
            meta.last_refresh_error,
            meta.last_reload_at.map(|ts| ts.to_rfc3339()),
            meta.last_reload_error,
            meta.pending_reload_authorization,
            meta.global_mode.map(|m| m.as_str().to_owned()),
            meta.project_mode.map(|m| m.as_str().to_owned()),
            meta.updated_at.map(|ts| ts.to_rfc3339()),
        ],
    )?;
    tx.commit()?;
    Ok(meta)
}

fn mark_task_pending_requests_obsolete_tx(
    tx: &rusqlite::Transaction<'_>,
    tracker_id: &str,
    task_id: &str,
    now_str: &str,
) -> Result<(), JournalError> {
    tx.execute(
        "UPDATE journal_interaction_requests
         SET status = 'obsolete',
             resolved_at = COALESCE(resolved_at, ?3)
         WHERE tracker_id = ?1 AND task_id = ?2 AND status = 'pending'",
        params![tracker_id, task_id, now_str],
    )?;
    Ok(())
}

/// Enforces Phase 3C invariant: overlapping owners cannot both write to the same workspace key.
fn check_workspace_edit_conflict_tx(
    tx: &rusqlite::Transaction<'_>,
    tracker_id: &str,
    task_id: &str,
    workspace_key: Option<&str>,
) -> Result<(), JournalError> {
    let Some(key) = workspace_key.filter(|k| !k.trim().is_empty()) else {
        return Ok(());
    };
    let conflict: Option<(String, String, String)> = tx
        .query_row(
            "SELECT task_id, owner, state
             FROM journal_tasks
             WHERE tracker_id = ?1
               AND task_id != ?2
               AND edit_workspace_key = ?3
               AND state NOT IN ('Done', 'Canceled')
             LIMIT 1",
            params![tracker_id, task_id, key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;
    if let Some((other_id, other_owner, other_state)) = conflict {
        return Err(JournalError::OwnershipConflict {
            task_id: task_id.to_owned(),
            reason: format!(
                "workspace key `{key}` is already claimed for editing by task `{other_id}` (owner={other_owner}, state={other_state}); overlapping owners cannot both write"
            ),
        });
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn initialize_task_interaction_conn(
    conn: &mut rusqlite::Connection,
    tracker_str: &str,
    task_str: &str,
    mode_override: Option<ExecutionMode>,
    effective_mode: ExecutionMode,
    owner: TaskOwner,
    parent_task_id: Option<&str>,
    edit_workspace_key: Option<&str>,
    now: DateTime<Utc>,
    tx_hook: Option<&dyn LocalTrackerTxHook>,
) -> Result<JournalTaskRecord, JournalError> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    if let Some(hook) = tx_hook {
        let task_id_owned =
            TaskId::new(task_str.to_owned()).ok_or_else(|| JournalError::InvalidTransition {
                task_id: task_str.to_owned(),
                from: "none".to_owned(),
                reason: "task id must not be empty".to_owned(),
            })?;
        // Re-check and release `setup_pending` inside this IMMEDIATE transaction before
        // mutating `journal_tasks`. If a concurrent keyed replay already completed setup and
        // released the hold (or the task is no longer Open), leave the existing journal record
        // untouched so post-setup changes (such as human handoffs) are never overwritten.
        // If any later check fails, rolling back `tx` preserves `setup_pending = true`.
        let released = hook.release_setup_hold_in_tx(&tx, &task_id_owned, now)?;
        if !released {
            if let Some(existing) = load_task_record(&tx, tracker_str, task_str)? {
                tx.commit()?;
                return Ok(existing);
            }
            return Err(JournalError::InvalidTransition {
                task_id: task_str.to_owned(),
                from: "none".to_owned(),
                reason: "setup hold was already released without an existing journal record"
                    .to_owned(),
            });
        }
    }
    check_workspace_edit_conflict_tx(&tx, tracker_str, task_str, edit_workspace_key)?;
    let now_str = now.to_rfc3339();
    let initial_state = if owner == TaskOwner::Human {
        JournalState::AwaitingHuman
    } else {
        JournalState::Queued
    };
    let existing = load_task_record(&tx, tracker_str, task_str)?;
    if existing.is_none() {
        tx.execute(
            "INSERT INTO journal_tasks (
                tracker_id, task_id, state, journal_revision, current_generation,
                updated_at, last_activity_at, effective_mode, task_mode_override,
                owner, parent_task_id, edit_workspace_key
             ) VALUES (?1, ?2, ?3, 1, 0, ?4, ?4, ?5, ?6, ?7, ?8, ?9)",
            params![
                tracker_str,
                task_str,
                initial_state.as_str(),
                now_str,
                effective_mode.as_str(),
                mode_override.map(|m| m.as_str().to_owned()),
                owner.as_str(),
                parent_task_id,
                edit_workspace_key,
            ],
        )?;
    } else {
        tx.execute(
            "UPDATE journal_tasks
             SET effective_mode = ?3,
                 task_mode_override = COALESCE(?4, task_mode_override),
                 owner = ?5,
                 parent_task_id = COALESCE(?6, parent_task_id),
                 edit_workspace_key = COALESCE(?7, edit_workspace_key),
                 state = CASE WHEN state = 'Queued' AND ?5 = 'human' THEN 'AwaitingHuman' ELSE state END,
                 journal_revision = journal_revision + 1,
                 updated_at = ?8
             WHERE tracker_id = ?1 AND task_id = ?2",
            params![
                tracker_str,
                task_str,
                effective_mode.as_str(),
                mode_override.map(|m| m.as_str().to_owned()),
                owner.as_str(),
                parent_task_id,
                edit_workspace_key,
                now_str,
            ],
        )?;
    }
    insert_event_tx(
        &tx,
        tracker_str,
        task_str,
        None,
        None,
        None,
        "info",
        "interaction_initialized",
        &format!("mode={effective_mode} owner={owner}"),
        now,
    )?;
    let rec = load_task_record(&tx, tracker_str, task_str)?.expect("initialized task must exist");
    tx.commit()?;
    Ok(rec)
}

fn set_task_mode_conn(
    conn: &mut rusqlite::Connection,
    tracker_str: &str,
    task_str: &str,
    new_mode: ExecutionMode,
    now: DateTime<Utc>,
) -> Result<ModeChangeReceipt, JournalError> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let now_str = now.to_rfc3339();
    let existing = load_task_record(&tx, tracker_str, task_str)?;
    let task_id = TaskId::new(task_str.to_owned()).expect("non-empty task_id");
    match existing {
        None => {
            tx.execute(
                "INSERT INTO journal_tasks (
                    tracker_id, task_id, state, journal_revision, current_generation,
                    updated_at, last_activity_at, effective_mode, task_mode_override, owner
                 ) VALUES (?1, ?2, 'Queued', 1, 0, ?3, ?3, ?4, ?4, 'agent')",
                params![tracker_str, task_str, now_str, new_mode.as_str()],
            )?;
            insert_event_tx(
                &tx,
                tracker_str,
                task_str,
                None,
                None,
                None,
                "info",
                "mode_changed",
                &format!("set task mode to `{new_mode}` (immediate)"),
                now,
            )?;
            tx.commit()?;
            Ok(ModeChangeReceipt {
                task_id,
                effective_mode: new_mode,
                pending_mode: None,
                takes_effect: ModeChangeTiming::Immediate,
                journal_revision: 1,
            })
        }
        Some(rec) => {
            if rec.state.is_terminal() {
                return Err(JournalError::InvalidTransition {
                    task_id: task_str.to_owned(),
                    from: rec.state.to_string(),
                    reason: "cannot change execution mode of a terminal task".to_owned(),
                });
            }
            if rec.state.is_live() {
                tx.execute(
                    "UPDATE journal_tasks
                     SET pending_mode = ?3,
                         task_mode_override = ?3,
                         updated_at = ?4
                     WHERE tracker_id = ?1 AND task_id = ?2",
                    params![tracker_str, task_str, new_mode.as_str(), now_str],
                )?;
                insert_event_tx(
                    &tx,
                    tracker_str,
                    task_str,
                    Some(rec.current_generation),
                    rec.session_id.as_deref(),
                    rec.turn_id.as_deref(),
                    "info",
                    "mode_change_pending",
                    &format!(
                        "queued mode change `{}` -> `{new_mode}` for next safe checkpoint",
                        rec.effective_mode
                    ),
                    now,
                )?;
                tx.commit()?;
                Ok(ModeChangeReceipt {
                    task_id,
                    effective_mode: rec.effective_mode,
                    pending_mode: Some(new_mode),
                    takes_effect: ModeChangeTiming::NextSafeCheckpoint,
                    journal_revision: rec.journal_revision,
                })
            } else {
                let more_restrictive = new_mode.is_more_restrictive_than(rec.effective_mode);
                if more_restrictive {
                    mark_task_pending_requests_obsolete_tx(&tx, tracker_str, task_str, &now_str)?;
                }
                let grant_json = if more_restrictive {
                    None
                } else {
                    rec.approval_grant
                        .as_ref()
                        .map(serde_json::to_string)
                        .transpose()
                        .map_err(|e| JournalError::CorruptState {
                            detail: e.to_string(),
                        })?
                };
                let pending_req_json = if more_restrictive {
                    None
                } else {
                    rec.pending_request
                        .as_ref()
                        .map(serde_json::to_string)
                        .transpose()
                        .map_err(|e| JournalError::CorruptState {
                            detail: e.to_string(),
                        })?
                };
                let new_rev = rec.journal_revision.saturating_add(1);
                tx.execute(
                    "UPDATE journal_tasks
                     SET effective_mode = ?3,
                         task_mode_override = ?3,
                         pending_mode = NULL,
                         approval_grant_json = ?4,
                         pending_request_json = ?5,
                         journal_revision = ?6,
                         updated_at = ?7
                     WHERE tracker_id = ?1 AND task_id = ?2",
                    params![
                        tracker_str,
                        task_str,
                        new_mode.as_str(),
                        grant_json,
                        pending_req_json,
                        new_rev as i64,
                        now_str,
                    ],
                )?;
                insert_event_tx(
                    &tx,
                    tracker_str,
                    task_str,
                    None,
                    None,
                    None,
                    "info",
                    "mode_changed",
                    &format!(
                        "changed mode `{}` -> `{new_mode}` (immediate)",
                        rec.effective_mode
                    ),
                    now,
                )?;
                tx.commit()?;
                Ok(ModeChangeReceipt {
                    task_id,
                    effective_mode: new_mode,
                    pending_mode: None,
                    takes_effect: ModeChangeTiming::Immediate,
                    journal_revision: new_rev,
                })
            }
        }
    }
}

fn set_task_owner_conn(
    conn: &mut rusqlite::Connection,
    tracker_str: &str,
    task_str: &str,
    new_owner: TaskOwner,
    now: DateTime<Utc>,
) -> Result<JournalTaskRecord, JournalError> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let now_str = now.to_rfc3339();
    let existing = load_task_record(&tx, tracker_str, task_str)?;
    match existing {
        None => {
            let state = if new_owner == TaskOwner::Human {
                JournalState::AwaitingHuman
            } else {
                JournalState::Queued
            };
            tx.execute(
                "INSERT INTO journal_tasks (
                    tracker_id, task_id, state, journal_revision, current_generation,
                    updated_at, last_activity_at, effective_mode, owner
                 ) VALUES (?1, ?2, ?3, 1, 0, ?4, ?4, 'auto', ?5)",
                params![
                    tracker_str,
                    task_str,
                    state.as_str(),
                    now_str,
                    new_owner.as_str()
                ],
            )?;
            let rec = load_task_record(&tx, tracker_str, task_str)?.expect("inserted task");
            tx.commit()?;
            Ok(rec)
        }
        Some(rec) => {
            if rec.state.is_terminal() {
                return Err(JournalError::InvalidTransition {
                    task_id: task_str.to_owned(),
                    from: rec.state.to_string(),
                    reason: "cannot change owner of a terminal task".to_owned(),
                });
            }
            if rec.state.is_live() && new_owner != rec.owner {
                return Err(JournalError::OwnershipConflict {
                    task_id: task_str.to_owned(),
                    reason: format!(
                        "cannot transfer edit ownership from `{}` to `{new_owner}` while worker is active in state `{}`",
                        rec.owner, rec.state
                    ),
                });
            }
            check_workspace_edit_conflict_tx(
                &tx,
                tracker_str,
                task_str,
                rec.edit_workspace_key.as_deref(),
            )?;

            let next_state = match (rec.state, new_owner) {
                (JournalState::Queued | JournalState::RetryWait, TaskOwner::Human) => {
                    JournalState::AwaitingHuman
                }
                (JournalState::AwaitingHuman, TaskOwner::Agent)
                    if rec.pending_request.is_none()
                        && rec
                            .learn_state
                            .as_ref()
                            .is_none_or(|ls| ls.stage != LearnStage::AwaitingHumanAttempt) =>
                {
                    JournalState::Queued
                }
                (other, _) => other,
            };

            tx.execute(
                "UPDATE journal_tasks
                 SET owner = ?3,
                     state = ?4,
                     journal_revision = journal_revision + 1,
                     last_activity_at = ?5,
                     updated_at = ?5
                 WHERE tracker_id = ?1 AND task_id = ?2",
                params![
                    tracker_str,
                    task_str,
                    new_owner.as_str(),
                    next_state.as_str(),
                    now_str
                ],
            )?;
            insert_event_tx(
                &tx,
                tracker_str,
                task_str,
                None,
                None,
                None,
                "info",
                "owner_changed",
                &format!(
                    "transferred edit ownership `{}` -> `{new_owner}`",
                    rec.owner
                ),
                now,
            )?;
            let updated = load_task_record(&tx, tracker_str, task_str)?.expect("updated task");
            tx.commit()?;
            Ok(updated)
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn resolve_interaction_request_conn(
    conn: &mut rusqlite::Connection,
    tracker_str: &str,
    task_str: &str,
    request_id: &str,
    expected_revision: u64,
    decision: InteractionDecision,
    note: Option<String>,
    now: DateTime<Utc>,
) -> Result<(JournalTaskRecord, InteractionRequest), JournalError> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let rec = load_task_record(&tx, tracker_str, task_str)?.ok_or_else(|| {
        JournalError::ObsoleteRequest {
            task_id: task_str.to_owned(),
            request_id: request_id.to_owned(),
            reason: "task has no journal record".to_owned(),
        }
    })?;

    #[allow(clippy::type_complexity)]
    let row: Option<(String, Option<String>, String, Option<String>, Option<String>, i64, i64, String, Option<String>, String, Option<String>)> = tx
        .query_row(
            "SELECT kind, action, summary, detail, plan, bound_task_revision, bound_journal_revision,
                    status, response_text, created_at, resolved_at
             FROM journal_interaction_requests
             WHERE request_id = ?1 AND tracker_id = ?2 AND task_id = ?3",
            params![request_id, tracker_str, task_str],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                    r.get(6)?,
                    r.get(7)?,
                    r.get(8)?,
                    r.get(9)?,
                    r.get(10)?,
                ))
            },
        )
        .optional()?;

    let Some((
        kind_s,
        action_s,
        summary,
        detail,
        plan,
        bound_task_rev,
        bound_journal_rev,
        status_s,
        _resp_text,
        created_s,
        _resolved_s,
    )) = row
    else {
        return Err(JournalError::ObsoleteRequest {
            task_id: task_str.to_owned(),
            request_id: request_id.to_owned(),
            reason: "interaction request does not exist for this task".to_owned(),
        });
    };

    let status = InteractionRequestStatus::from_str(&status_s)
        .map_err(|e| JournalError::CorruptState { detail: e })?;
    if status != InteractionRequestStatus::Pending {
        return Err(JournalError::ObsoleteRequest {
            task_id: task_str.to_owned(),
            request_id: request_id.to_owned(),
            reason: format!("request is already `{status}`; replay cannot authorize an edit"),
        });
    }

    if rec.pending_request.as_ref().map(|r| r.request_id.as_str()) != Some(request_id) {
        return Err(JournalError::ObsoleteRequest {
            task_id: task_str.to_owned(),
            request_id: request_id.to_owned(),
            reason: "request is no longer the active pending request on this task".to_owned(),
        });
    }

    let bound_journal_rev = bound_journal_rev as u64;
    if expected_revision != bound_journal_rev || rec.journal_revision != bound_journal_rev {
        return Err(JournalError::StaleRevision {
            task_id: task_str.to_owned(),
            expected: expected_revision,
            actual: rec.journal_revision,
        });
    }

    let kind = InteractionRequestKind::from_str(&kind_s)
        .map_err(|e| JournalError::CorruptState { detail: e })?;
    let action = action_s
        .as_deref()
        .map(ConsequentialAction::from_str)
        .transpose()
        .map_err(|e| JournalError::CorruptState { detail: e })?;

    match (kind, decision) {
        (
            InteractionRequestKind::Approval,
            InteractionDecision::Approve | InteractionDecision::Reject,
        ) => {}
        (InteractionRequestKind::Input, InteractionDecision::Answer) => {}
        _ => {
            return Err(JournalError::InvalidTransition {
                task_id: task_str.to_owned(),
                from: format!("AwaitingHuman({kind})"),
                reason: format!(
                    "decision `{decision:?}` does not match pending request kind `{kind}`"
                ),
            });
        }
    }

    let new_status = match decision {
        InteractionDecision::Approve => InteractionRequestStatus::Approved,
        InteractionDecision::Reject => InteractionRequestStatus::Rejected,
        InteractionDecision::Answer => InteractionRequestStatus::Answered,
    };
    let now_str = now.to_rfc3339();
    tx.execute(
        "UPDATE journal_interaction_requests
         SET status = ?2,
             response_text = ?3,
             resolved_at = ?4
         WHERE request_id = ?1",
        params![request_id, new_status.as_str(), note, now_str],
    )?;

    let new_rev = rec.journal_revision.saturating_add(1);
    match decision {
        InteractionDecision::Approve => {
            let grant = ApprovalGrant {
                request_id: request_id.to_owned(),
                action: action.unwrap_or(ConsequentialAction::Edit),
                approved_at_revision: new_rev,
                native_approval: plan
                    .as_deref()
                    .filter(|_| action == Some(ConsequentialAction::Command))
                    .and_then(|plan| plan.strip_prefix("Native approval fingerprint: "))
                    .filter(|hash| {
                        hash.len() == 64 && hash.bytes().all(|byte| byte.is_ascii_hexdigit())
                    })
                    .map(str::to_owned),
                approved_operation: rec
                    .pending_request
                    .as_ref()
                    .filter(|_| action == Some(ConsequentialAction::Command))
                    .and_then(|request| request.detail.clone()),
                note: note.clone(),
                granted_at: now,
            };
            let grant_json =
                serde_json::to_string(&grant).map_err(|e| JournalError::CorruptState {
                    detail: e.to_string(),
                })?;
            tx.execute(
                "UPDATE journal_tasks
                 SET state = 'Queued',
                     journal_revision = ?3,
                     pending_request_json = NULL,
                     approval_grant_json = ?4,
                     block_reason = NULL,
                     last_activity_at = ?5,
                     updated_at = ?5
                 WHERE tracker_id = ?1 AND task_id = ?2",
                params![tracker_str, task_str, new_rev as i64, grant_json, now_str],
            )?;
            insert_event_tx(
                &tx,
                tracker_str,
                task_str,
                None,
                None,
                None,
                "info",
                "approval_granted",
                &format!(
                    "approved request `{request_id}` bound to rev {bound_journal_rev} -> rev {new_rev}"
                ),
                now,
            )?;
        }
        InteractionDecision::Reject => {
            let reason = format!(
                "approval rejected for `{request_id}`: {}",
                note.as_deref()
                    .unwrap_or("operator rejected proposed action")
            );
            tx.execute(
                "UPDATE journal_tasks
                 SET state = 'Blocked',
                     journal_revision = ?3,
                     pending_request_json = NULL,
                     approval_grant_json = NULL,
                     block_reason = ?4,
                     last_activity_at = ?5,
                     updated_at = ?5
                 WHERE tracker_id = ?1 AND task_id = ?2",
                params![tracker_str, task_str, new_rev as i64, reason, now_str],
            )?;
            insert_event_tx(
                &tx,
                tracker_str,
                task_str,
                None,
                None,
                None,
                "warn",
                "approval_rejected",
                &reason,
                now,
            )?;
        }
        InteractionDecision::Answer => {
            let answer_text = note.clone().unwrap_or_default();
            let feedback = match rec.controller_feedback {
                Some(existing) if !existing.trim().is_empty() => {
                    format!("{existing}\n\nHuman answer to {request_id}:\n{answer_text}")
                }
                _ => format!("Human answer to {request_id}:\n{answer_text}"),
            };
            tx.execute(
                "UPDATE journal_tasks
                 SET state = 'Queued',
                     journal_revision = ?3,
                     pending_request_json = NULL,
                     controller_feedback = ?4,
                     block_reason = NULL,
                     last_activity_at = ?5,
                     updated_at = ?5
                 WHERE tracker_id = ?1 AND task_id = ?2",
                params![tracker_str, task_str, new_rev as i64, feedback, now_str],
            )?;
            insert_event_tx(
                &tx,
                tracker_str,
                task_str,
                None,
                None,
                None,
                "info",
                "input_answered",
                &format!("human answered input request `{request_id}`"),
                now,
            )?;
        }
    }

    let resolved_request = InteractionRequest {
        request_id: request_id.to_owned(),
        task_id: TaskId::new(task_str.to_owned()).expect("non-empty task_id"),
        kind,
        action,
        summary,
        detail,
        plan,
        bound_task_revision: bound_task_rev as u64,
        bound_journal_revision: bound_journal_rev,
        status: new_status,
        response_text: note,
        created_at: parse_rfc3339(&created_s),
        resolved_at: Some(now),
    };
    let updated = load_task_record(&tx, tracker_str, task_str)?.expect("updated task must exist");
    tx.commit()?;
    Ok((updated, resolved_request))
}

fn reveal_learn_hint_conn(
    conn: &mut rusqlite::Connection,
    tracker_str: &str,
    task_str: &str,
    now: DateTime<Utc>,
) -> Result<(JournalTaskRecord, Option<String>), JournalError> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let rec = load_task_record(&tx, tracker_str, task_str)?.ok_or_else(|| {
        JournalError::InvalidTransition {
            task_id: task_str.to_owned(),
            from: "missing".to_owned(),
            reason: "task has no Learn state".to_owned(),
        }
    })?;
    if rec.effective_mode != ExecutionMode::Learn {
        return Err(JournalError::InvalidTransition {
            task_id: task_str.to_owned(),
            from: rec.effective_mode.to_string(),
            reason: "hints are only available in `learn` mode".to_owned(),
        });
    }
    let mut learn = rec
        .learn_state
        .ok_or_else(|| JournalError::InvalidTransition {
            task_id: task_str.to_owned(),
            from: rec.state.to_string(),
            reason: "Learn explanation has not been generated yet".to_owned(),
        })?;
    if learn.stage != LearnStage::AwaitingHumanAttempt {
        return Err(JournalError::InvalidTransition {
            task_id: task_str.to_owned(),
            from: learn.stage.to_string(),
            reason: "hints can only be requested during the human implementation attempt"
                .to_owned(),
        });
    }
    let revealed = learn.reveal_next_hint().map(str::to_owned);
    let learn_json = serde_json::to_string(&learn).map_err(|e| JournalError::CorruptState {
        detail: e.to_string(),
    })?;
    let now_str = now.to_rfc3339();
    tx.execute(
        "UPDATE journal_tasks
         SET learn_state_json = ?3,
             journal_revision = journal_revision + 1,
             last_activity_at = ?4,
             updated_at = ?4
         WHERE tracker_id = ?1 AND task_id = ?2",
        params![tracker_str, task_str, learn_json, now_str],
    )?;
    insert_event_tx(
        &tx,
        tracker_str,
        task_str,
        None,
        None,
        None,
        "info",
        "learn_hint_revealed",
        &format!(
            "revealed Learn hint {}/{}",
            learn.hints_revealed,
            learn.hints.len()
        ),
        now,
    )?;
    let updated = load_task_record(&tx, tracker_str, task_str)?.expect("updated task");
    tx.commit()?;
    Ok((updated, revealed))
}

fn submit_learn_attempt_conn(
    conn: &mut rusqlite::Connection,
    tracker_str: &str,
    task_str: &str,
    human_attempt_digest: Option<String>,
    notes: Option<String>,
    now: DateTime<Utc>,
) -> Result<JournalTaskRecord, JournalError> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let rec = load_task_record(&tx, tracker_str, task_str)?.ok_or_else(|| {
        JournalError::InvalidTransition {
            task_id: task_str.to_owned(),
            from: "missing".to_owned(),
            reason: "task has no Learn state".to_owned(),
        }
    })?;
    if rec.effective_mode != ExecutionMode::Learn {
        return Err(JournalError::InvalidTransition {
            task_id: task_str.to_owned(),
            from: rec.effective_mode.to_string(),
            reason: "learn submit is only valid in `learn` mode".to_owned(),
        });
    }
    let mut learn = rec
        .learn_state
        .ok_or_else(|| JournalError::InvalidTransition {
            task_id: task_str.to_owned(),
            from: rec.state.to_string(),
            reason: "Learn explanation has not been generated yet".to_owned(),
        })?;
    if learn.stage != LearnStage::AwaitingHumanAttempt {
        return Err(JournalError::InvalidTransition {
            task_id: task_str.to_owned(),
            from: learn.stage.to_string(),
            reason: "task is not currently awaiting a human Learn attempt".to_owned(),
        });
    }
    learn.stage = LearnStage::Reviewing;
    learn.human_attempt_digest = human_attempt_digest;
    learn.human_notes = notes;
    let learn_json = serde_json::to_string(&learn).map_err(|e| JournalError::CorruptState {
        detail: e.to_string(),
    })?;
    let now_str = now.to_rfc3339();
    tx.execute(
        "UPDATE journal_tasks
         SET state = 'Queued',
             learn_state_json = ?3,
             journal_revision = journal_revision + 1,
             last_activity_at = ?4,
             updated_at = ?4
         WHERE tracker_id = ?1 AND task_id = ?2",
        params![tracker_str, task_str, learn_json, now_str],
    )?;
    insert_event_tx(
        &tx,
        tracker_str,
        task_str,
        None,
        None,
        None,
        "info",
        "learn_attempt_submitted",
        "human submitted Learn implementation attempt for read-only review",
        now,
    )?;
    let updated = load_task_record(&tx, tracker_str, task_str)?.expect("updated task");
    tx.commit()?;
    Ok(updated)
}

fn check_and_bump_revision(
    tx: &rusqlite::Transaction<'_>,
    rec: &JournalTaskRecord,
    task_id: &TaskId,
    expected_revision: Option<u64>,
    tx_hook: Option<&dyn LocalTrackerTxHook>,
    now: DateTime<Utc>,
) -> Result<u64, JournalError> {
    if let Some(hook) = tx_hook {
        Ok(hook.check_and_bump_revision_in_tx(tx, task_id, expected_revision, now)?)
    } else {
        if let Some(exp) = expected_revision
            && rec.journal_revision != exp
        {
            return Err(JournalError::StaleRevision {
                task_id: task_id.as_str().to_owned(),
                expected: exp,
                actual: rec.journal_revision,
            });
        }
        Ok(rec.journal_revision.saturating_add(1))
    }
}

fn require_current_generation(
    conn: &rusqlite::Connection,
    tracker_id: &str,
    task_id: &str,
    generation: u64,
) -> Result<JournalTaskRecord, JournalError> {
    let rec = load_task_record(conn, tracker_id, task_id)?.ok_or_else(|| {
        JournalError::StaleGeneration {
            task_id: task_id.to_owned(),
            generation,
            current: 0,
        }
    })?;
    if rec.current_generation != generation {
        return Err(JournalError::StaleGeneration {
            task_id: task_id.to_owned(),
            generation,
            current: rec.current_generation,
        });
    }
    Ok(rec)
}

fn mark_budget_exhausted_tx(
    tx: &rusqlite::Transaction<'_>,
    tracker_id: &str,
    task_id: &str,
    reason: &str,
    now_str: &str,
) -> Result<(), JournalError> {
    tx.execute(
        "UPDATE journal_tasks
         SET state = 'BudgetExhausted',
             claimed_generation = NULL,
             retry_due_at = NULL,
             block_reason = ?3,
             updated_at = ?4
         WHERE tracker_id = ?1 AND task_id = ?2",
        params![tracker_id, task_id, reason, now_str],
    )?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn close_generation_tx(
    tx: &rusqlite::Transaction<'_>,
    tracker_id: &str,
    task_id: &str,
    generation: u64,
    final_state: JournalState,
    outcome: &str,
    receipt: Option<&TeardownReceipt>,
    now_str: &str,
) -> Result<(), JournalError> {
    tx.execute(
        "UPDATE journal_generations
         SET active = 0,
             state = ?4,
             ended_at = COALESCE(ended_at, ?5),
             outcome = ?6
         WHERE tracker_id = ?1 AND task_id = ?2 AND generation = ?3",
        params![
            tracker_id,
            task_id,
            generation as i64,
            final_state.as_str(),
            now_str,
            outcome,
        ],
    )?;
    if let Some(receipt) = receipt {
        apply_teardown_receipt_tx(tx, tracker_id, receipt)?;
    }
    Ok(())
}

fn apply_teardown_receipt_tx(
    tx: &rusqlite::Transaction<'_>,
    tracker_id: &str,
    receipt: &TeardownReceipt,
) -> Result<(), JournalError> {
    tx.execute(
        "UPDATE journal_generations
         SET teardown_confirmed_at = ?4,
             teardown_exit_status = ?5,
             teardown_signal = ?6,
             teardown_group_disappeared = ?7,
             teardown_receipt_path = ?8,
             teardown_receipt_sha256 = ?9
         WHERE tracker_id = ?1 AND task_id = ?2 AND generation = ?3",
        params![
            tracker_id,
            receipt.task_id.as_str(),
            receipt.generation as i64,
            receipt.confirmed_at.to_rfc3339(),
            receipt.exit_status,
            receipt.signal,
            i64::from(receipt.group_disappeared),
            receipt.receipt_path.to_string_lossy().into_owned(),
            receipt.receipt_sha256,
        ],
    )?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn insert_event_tx(
    tx: &rusqlite::Transaction<'_>,
    tracker_id: &str,
    task_id: &str,
    generation: Option<u64>,
    session_id: Option<&str>,
    turn_id: Option<&str>,
    level: &str,
    event_kind: &str,
    message: &str,
    now: DateTime<Utc>,
) -> Result<(), JournalError> {
    tx.execute(
        "INSERT INTO journal_events (
            tracker_id, task_id, generation, session_id, turn_id, level, event_kind, message, created_at
        ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
        params![
            tracker_id,
            task_id,
            generation.map(|g| g as i64),
            session_id,
            turn_id,
            level,
            event_kind,
            message,
            now.to_rfc3339(),
        ],
    )?;
    // Enforce bounded log retention per task.
    tx.execute(
        "DELETE FROM journal_events
         WHERE tracker_id = ?1 AND task_id = ?2 AND id NOT IN (
             SELECT id FROM journal_events
             WHERE tracker_id = ?1 AND task_id = ?2
             ORDER BY id DESC
             LIMIT ?3
         )",
        params![tracker_id, task_id, MAX_EVENTS_PER_TASK],
    )?;
    Ok(())
}

fn store_route_status(
    conn: &rusqlite::Connection,
    tracker_id: &str,
    status: &TaskRouteStatus,
) -> Result<(), JournalError> {
    let json = serde_json::to_string(status).map_err(|error| JournalError::CorruptState {
        detail: format!("failed to serialize route status: {error}"),
    })?;
    conn.execute(
        "INSERT INTO journal_route_statuses (tracker_id, task_id, status_json)
         VALUES (?1, ?2, ?3)
         ON CONFLICT(tracker_id, task_id) DO UPDATE SET status_json = excluded.status_json",
        params![tracker_id, status.task_id.as_str(), json],
    )?;
    Ok(())
}

fn store_quota_cooldown(
    conn: &rusqlite::Connection,
    cooldown: &QuotaCooldown,
) -> Result<(), JournalError> {
    // A later observation cannot shorten an active group's known cooldown.
    conn.execute(
        "INSERT INTO journal_quota_cooldowns (quota_group, source_provider, reason, reset_at_unix, updated_at_unix)
         VALUES (?1, ?2, ?3, ?4, ?5)
         ON CONFLICT(quota_group) DO UPDATE SET source_provider = excluded.source_provider,
             reason = excluded.reason, reset_at_unix = excluded.reset_at_unix, updated_at_unix = excluded.updated_at_unix
         WHERE excluded.updated_at_unix >= journal_quota_cooldowns.updated_at_unix
             AND (excluded.reset_at_unix IS NULL OR excluded.reset_at_unix >= journal_quota_cooldowns.reset_at_unix)",
        params![
            cooldown.quota_group.as_str(),
            cooldown.source_provider.as_str(),
            cooldown.reason,
            cooldown.reset_at.map(|ts| ts.timestamp()),
            cooldown.updated_at.timestamp(),
        ],
    )?;
    Ok(())
}

const SELECT_FALLBACK_DECISIONS: &str = "SELECT task_id, generation, trigger_class, trigger_reason,
    primary_provider, chosen_route_json, excluded_candidates_json, exhausted, stop_reason, created_at_unix
    FROM journal_fallback_decisions WHERE task_id = ?1";

fn same_fallback_decision_shape(a: &FallbackDecision, b: &FallbackDecision) -> bool {
    a.task_id == b.task_id
        && a.generation == b.generation
        && a.trigger_class == b.trigger_class
        && a.primary_provider == b.primary_provider
        && a.chosen_route.as_ref().map(|r| &r.provider)
            == b.chosen_route.as_ref().map(|r| &r.provider)
        && a.exhausted == b.exhausted
        && a.excluded_candidates.len() == b.excluded_candidates.len()
        && a.excluded_candidates
            .iter()
            .zip(&b.excluded_candidates)
            .all(|(lhs, rhs)| lhs.provider == rhs.provider && lhs.kind == rhs.kind)
}

fn store_fallback_decision(
    conn: &rusqlite::Connection,
    decision: &FallbackDecision,
) -> Result<(), JournalError> {
    let encode_error = |error| JournalError::CorruptState {
        detail: format!("failed to serialize fallback decision: {error}"),
    };
    let chosen_route = decision
        .chosen_route
        .as_ref()
        .map(serde_json::to_string)
        .transpose()
        .map_err(encode_error)?;
    let excluded = serde_json::to_string(&decision.excluded_candidates).map_err(encode_error)?;
    conn.execute(
        "INSERT INTO journal_fallback_decisions (task_id, generation, trigger_class, trigger_reason,
             primary_provider, chosen_provider, chosen_route_json, excluded_candidates_json, exhausted,
             stop_reason, created_at_unix) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
        params![
            decision.task_id.as_str(), decision.generation, decision.trigger_class.to_string(), decision.trigger_reason,
            decision.primary_provider.as_str(), decision.chosen_route.as_ref().map(|route| route.provider.as_str()),
            chosen_route, excluded, decision.exhausted, decision.stop_reason, decision.created_at.timestamp(),
        ],
    )?;
    conn.execute(
        "DELETE FROM journal_fallback_decisions
         WHERE task_id = ?1 AND id NOT IN (
             SELECT id FROM journal_fallback_decisions
             WHERE task_id = ?1
             ORDER BY id DESC
             LIMIT ?2
         )",
        params![decision.task_id.as_str(), MAX_FALLBACK_DECISIONS_PER_TASK],
    )?;
    Ok(())
}

fn generation_teardown_confirmed(
    conn: &rusqlite::Connection,
    tracker_id: &str,
    task_id: &str,
    generation: u64,
) -> Result<bool, JournalError> {
    let confirmed = conn
        .query_row(
            "SELECT teardown_confirmed_at IS NOT NULL
                    AND COALESCE(teardown_group_disappeared, 0) = 1
             FROM journal_generations
             WHERE tracker_id = ?1 AND task_id = ?2 AND generation = ?3",
            params![tracker_id, task_id, generation as i64],
            |row| row.get::<_, i64>(0),
        )
        .optional()?
        .is_some_and(|v| v != 0);
    Ok(confirmed)
}

fn load_first_generation_route(
    conn: &rusqlite::Connection,
    tracker_id: &str,
    task_id: &str,
) -> Result<Option<ResolvedRoute>, JournalError> {
    if !journal_has_routing_columns(conn) {
        return Ok(None);
    }
    Ok(conn
        .query_row(
            "SELECT pinned_route_json
             FROM journal_generations
             WHERE tracker_id = ?1 AND task_id = ?2 AND pinned_route_json IS NOT NULL
             ORDER BY generation ASC
             LIMIT 1",
            params![tracker_id, task_id],
            |row| read_pinned_route(row, 0),
        )
        .optional()?
        .flatten())
}

fn clear_pending_fallback_transfer_tx(
    tx: &rusqlite::Transaction<'_>,
    tracker_id: &str,
    task_id: &str,
    now_str: &str,
) -> Result<(), JournalError> {
    if !journal_has_fallback_transfer_table(tx) {
        return Ok(());
    }
    tx.execute(
        "UPDATE journal_fallback_transfers
         SET pending_transfer_json = NULL,
             updated_at = ?3
         WHERE tracker_id = ?1 AND task_id = ?2",
        params![tracker_id, task_id, now_str],
    )?;
    Ok(())
}

fn delete_fallback_transfer_tx(
    tx: &rusqlite::Transaction<'_>,
    tracker_id: &str,
    task_id: &str,
) -> Result<(), JournalError> {
    if !journal_has_fallback_transfer_table(tx) {
        return Ok(());
    }
    tx.execute(
        "DELETE FROM journal_fallback_transfers
         WHERE tracker_id = ?1 AND task_id = ?2",
        params![tracker_id, task_id],
    )?;
    Ok(())
}

fn latest_fallback_decision(
    conn: &rusqlite::Connection,
    task_id: &TaskId,
) -> Result<Option<FallbackDecision>, JournalError> {
    Ok(conn
        .query_row(
            &format!("{SELECT_FALLBACK_DECISIONS} ORDER BY id DESC LIMIT 1"),
            [task_id.as_str()],
            parse_fallback_decision,
        )
        .optional()?)
}

fn parse_fallback_decision(row: &rusqlite::Row<'_>) -> rusqlite::Result<FallbackDecision> {
    use rusqlite::types::Type;
    let task_id = TaskId::new(row.get::<_, String>(0)?)
        .ok_or_else(|| invalid_column(0, Type::Text, "empty fallback task ID"))?;
    let chosen_route = row
        .get::<_, Option<String>>(5)?
        .map(|json| {
            serde_json::from_str(&json).map_err(|error| invalid_column(5, Type::Text, error))
        })
        .transpose()?;
    let excluded_candidates = serde_json::from_str(&row.get::<_, String>(6)?)
        .map_err(|error| invalid_column(6, Type::Text, error))?;
    Ok(FallbackDecision {
        task_id,
        generation: row.get(1)?,
        trigger_class: parse_failure_class(row.get(2)?)
            .map_err(|error| invalid_column(2, Type::Text, error))?,
        trigger_reason: row.get(3)?,
        primary_provider: parse_typed_text(row, 4)?,
        chosen_route,
        excluded_candidates,
        exhausted: row.get(7)?,
        stop_reason: row.get(8)?,
        created_at: parse_unix(row.get(9)?, 9)?,
    })
}

fn parse_failure_class(value: String) -> serde_json::Result<FailureClass> {
    serde_json::from_value(serde_json::Value::String(value))
}

fn parse_typed_text<T: FromStr<Err = String>>(
    row: &rusqlite::Row<'_>,
    column: usize,
) -> rusqlite::Result<T> {
    row.get::<_, String>(column)?
        .parse()
        .map_err(|error| invalid_column(column, rusqlite::types::Type::Text, error))
}

fn parse_unix(value: i64, column: usize) -> rusqlite::Result<DateTime<Utc>> {
    DateTime::from_timestamp(value, 0).ok_or_else(|| {
        invalid_column(
            column,
            rusqlite::types::Type::Integer,
            "timestamp out of range",
        )
    })
}

fn invalid_column(
    column: usize,
    data_type: rusqlite::types::Type,
    error: impl Into<Box<dyn std::error::Error + Send + Sync>>,
) -> rusqlite::Error {
    rusqlite::Error::FromSqlConversionFailure(column, data_type, error.into())
}

fn parse_route_status(json: String) -> rusqlite::Result<TaskRouteStatus> {
    serde_json::from_str(&json).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(error))
    })
}

fn load_route_status(
    conn: &rusqlite::Connection,
    tracker_id: &TrackerId,
    task_id: &TaskId,
) -> Result<Option<TaskRouteStatus>, JournalError> {
    if !journal_has_routing_columns(conn) {
        return Ok(None);
    }
    Ok(conn
        .query_row(
            "SELECT status_json FROM journal_route_statuses WHERE tracker_id = ?1 AND task_id = ?2",
            params![tracker_id.as_str(), task_id.as_str()],
            |row| parse_route_status(row.get(0)?),
        )
        .optional()?)
}

fn journal_schema_version(conn: &rusqlite::Connection) -> Option<i64> {
    conn.query_row(
        "SELECT version FROM schema_versions WHERE component = ?1",
        params![JOURNAL_SCHEMA_COMPONENT],
        |row| row.get::<_, i64>(0),
    )
    .optional()
    .ok()
    .flatten()
}

fn journal_has_routing_columns(conn: &rusqlite::Connection) -> bool {
    journal_schema_version(conn).is_some_and(|v| v >= 4)
}

fn journal_has_fallback_tables(conn: &rusqlite::Connection) -> bool {
    journal_schema_version(conn).is_some_and(|v| v >= 5)
}

fn journal_has_fallback_transfer_table(conn: &rusqlite::Connection) -> bool {
    journal_schema_version(conn).is_some_and(|v| v >= 6)
}

fn journal_has_v7_accounting(conn: &rusqlite::Connection) -> bool {
    journal_schema_version(conn).is_some_and(|v| v >= 7)
}

fn journal_has_v8_stage_accounting(conn: &rusqlite::Connection) -> bool {
    journal_schema_version(conn).is_some_and(|v| v >= 8)
}

fn resolve_generation_stage(
    tx: &rusqlite::Transaction<'_>,
    tracker_id: &str,
    task_id: &str,
    rec: &JournalTaskRecord,
) -> Result<UsageStage, JournalError> {
    if rec.current_generation > 0 {
        let raw: Option<Option<String>> = tx
            .query_row(
                "SELECT stage FROM journal_generations
                 WHERE tracker_id = ?1 AND task_id = ?2 AND generation = ?3",
                params![tracker_id, task_id, rec.current_generation as i64],
                |row| row.get(0),
            )
            .optional()?;
        if let Some(Some(stage_s)) = raw {
            return UsageStage::from_str(&stage_s);
        }
    }
    if rec.retry_reason.as_deref() == Some(CHANGES_REQUESTED_RETRY_REASON) {
        Ok(UsageStage::Rework)
    } else if rec.cumulative_attempts <= 1 {
        Ok(UsageStage::Initial)
    } else {
        Ok(UsageStage::Retry)
    }
}

fn load_task_record(
    conn: &rusqlite::Connection,
    tracker_id: &str,
    task_id: &str,
) -> Result<Option<JournalTaskRecord>, JournalError> {
    let has_v6 = journal_has_fallback_transfer_table(conn);
    let sql = if has_v6 {
        "SELECT tracker_id, task_id, state, journal_revision, current_generation,
                claimed_generation, tracker_revision_at_claim, base_commit, worktree_path,
                worktree_identity, workflow_digest, cumulative_attempts, task_turns_used,
                extra_turns_allowance, active_execution_ms, extra_seconds_allowance,
                extra_tokens_allowance, failure_count, operator_retry_budget, retry_due_at,
                retry_reason, retry_is_recheck, block_reason, fenced, controller_feedback,
                verified_content_digest, evidence_path, session_id, thread_id, turn_id,
                known_input_tokens, known_output_tokens, known_total_tokens,
                has_unknown_usage, usage_reset_anomaly, last_activity_at, updated_at,
                active_hook, active_hook_generation, interrupted_hook, cleanup_state, cleanup_reason,
                effective_mode, task_mode_override, pending_mode, owner, parent_task_id,
                edit_workspace_key, pending_request_json, approval_grant_json, learn_state_json,
                pinned_route_json,
                (SELECT status_json FROM journal_route_statuses
                 WHERE tracker_id = journal_tasks.tracker_id AND task_id = journal_tasks.task_id),
                (SELECT pending_transfer_json FROM journal_fallback_transfers
                 WHERE tracker_id = journal_tasks.tracker_id AND task_id = journal_tasks.task_id)
         FROM journal_tasks
         WHERE tracker_id = ?1 AND task_id = ?2"
    } else if journal_has_routing_columns(conn) {
        "SELECT tracker_id, task_id, state, journal_revision, current_generation,
                claimed_generation, tracker_revision_at_claim, base_commit, worktree_path,
                worktree_identity, workflow_digest, cumulative_attempts, task_turns_used,
                extra_turns_allowance, active_execution_ms, extra_seconds_allowance,
                extra_tokens_allowance, failure_count, operator_retry_budget, retry_due_at,
                retry_reason, retry_is_recheck, block_reason, fenced, controller_feedback,
                verified_content_digest, evidence_path, session_id, thread_id, turn_id,
                known_input_tokens, known_output_tokens, known_total_tokens,
                has_unknown_usage, usage_reset_anomaly, last_activity_at, updated_at,
                active_hook, active_hook_generation, interrupted_hook, cleanup_state, cleanup_reason,
                effective_mode, task_mode_override, pending_mode, owner, parent_task_id,
                edit_workspace_key, pending_request_json, approval_grant_json, learn_state_json,
                pinned_route_json,
                (SELECT status_json FROM journal_route_statuses
                 WHERE tracker_id = journal_tasks.tracker_id AND task_id = journal_tasks.task_id),
                NULL
         FROM journal_tasks
         WHERE tracker_id = ?1 AND task_id = ?2"
    } else {
        "SELECT tracker_id, task_id, state, journal_revision, current_generation,
                claimed_generation, tracker_revision_at_claim, base_commit, worktree_path,
                worktree_identity, workflow_digest, cumulative_attempts, task_turns_used,
                extra_turns_allowance, active_execution_ms, extra_seconds_allowance,
                extra_tokens_allowance, failure_count, operator_retry_budget, retry_due_at,
                retry_reason, retry_is_recheck, block_reason, fenced, controller_feedback,
                verified_content_digest, evidence_path, session_id, thread_id, turn_id,
                known_input_tokens, known_output_tokens, known_total_tokens,
                has_unknown_usage, usage_reset_anomaly, last_activity_at, updated_at,
                active_hook, active_hook_generation, interrupted_hook, cleanup_state, cleanup_reason,
                effective_mode, task_mode_override, pending_mode, owner, parent_task_id,
                edit_workspace_key, pending_request_json, approval_grant_json, learn_state_json,
                NULL, NULL, NULL
         FROM journal_tasks
         WHERE tracker_id = ?1 AND task_id = ?2"
    };
    let row = conn
        .query_row(sql, params![tracker_id, task_id], parse_task_row)
        .optional()?;
    match row {
        Some(res) => Ok(Some(res?)),
        None => Ok(None),
    }
}

fn load_all_task_records(
    conn: &rusqlite::Connection,
    tracker_id: &str,
) -> Result<Vec<JournalTaskRecord>, JournalError> {
    let has_v6 = journal_has_fallback_transfer_table(conn);
    let sql = if has_v6 {
        "SELECT tracker_id, task_id, state, journal_revision, current_generation,
                claimed_generation, tracker_revision_at_claim, base_commit, worktree_path,
                worktree_identity, workflow_digest, cumulative_attempts, task_turns_used,
                extra_turns_allowance, active_execution_ms, extra_seconds_allowance,
                extra_tokens_allowance, failure_count, operator_retry_budget, retry_due_at,
                retry_reason, retry_is_recheck, block_reason, fenced, controller_feedback,
                verified_content_digest, evidence_path, session_id, thread_id, turn_id,
                known_input_tokens, known_output_tokens, known_total_tokens,
                has_unknown_usage, usage_reset_anomaly, last_activity_at, updated_at,
                active_hook, active_hook_generation, interrupted_hook, cleanup_state, cleanup_reason,
                effective_mode, task_mode_override, pending_mode, owner, parent_task_id,
                edit_workspace_key, pending_request_json, approval_grant_json, learn_state_json,
                pinned_route_json,
                (SELECT status_json FROM journal_route_statuses
                 WHERE tracker_id = journal_tasks.tracker_id AND task_id = journal_tasks.task_id),
                (SELECT pending_transfer_json FROM journal_fallback_transfers
                 WHERE tracker_id = journal_tasks.tracker_id AND task_id = journal_tasks.task_id)
         FROM journal_tasks
         WHERE tracker_id = ?1
         ORDER BY task_id ASC"
    } else if journal_has_routing_columns(conn) {
        "SELECT tracker_id, task_id, state, journal_revision, current_generation,
                claimed_generation, tracker_revision_at_claim, base_commit, worktree_path,
                worktree_identity, workflow_digest, cumulative_attempts, task_turns_used,
                extra_turns_allowance, active_execution_ms, extra_seconds_allowance,
                extra_tokens_allowance, failure_count, operator_retry_budget, retry_due_at,
                retry_reason, retry_is_recheck, block_reason, fenced, controller_feedback,
                verified_content_digest, evidence_path, session_id, thread_id, turn_id,
                known_input_tokens, known_output_tokens, known_total_tokens,
                has_unknown_usage, usage_reset_anomaly, last_activity_at, updated_at,
                active_hook, active_hook_generation, interrupted_hook, cleanup_state, cleanup_reason,
                effective_mode, task_mode_override, pending_mode, owner, parent_task_id,
                edit_workspace_key, pending_request_json, approval_grant_json, learn_state_json,
                pinned_route_json,
                (SELECT status_json FROM journal_route_statuses
                 WHERE tracker_id = journal_tasks.tracker_id AND task_id = journal_tasks.task_id),
                NULL
         FROM journal_tasks
         WHERE tracker_id = ?1
         ORDER BY task_id ASC"
    } else {
        "SELECT tracker_id, task_id, state, journal_revision, current_generation,
                claimed_generation, tracker_revision_at_claim, base_commit, worktree_path,
                worktree_identity, workflow_digest, cumulative_attempts, task_turns_used,
                extra_turns_allowance, active_execution_ms, extra_seconds_allowance,
                extra_tokens_allowance, failure_count, operator_retry_budget, retry_due_at,
                retry_reason, retry_is_recheck, block_reason, fenced, controller_feedback,
                verified_content_digest, evidence_path, session_id, thread_id, turn_id,
                known_input_tokens, known_output_tokens, known_total_tokens,
                has_unknown_usage, usage_reset_anomaly, last_activity_at, updated_at,
                active_hook, active_hook_generation, interrupted_hook, cleanup_state, cleanup_reason,
                effective_mode, task_mode_override, pending_mode, owner, parent_task_id,
                edit_workspace_key, pending_request_json, approval_grant_json, learn_state_json,
                NULL, NULL, NULL
         FROM journal_tasks
         WHERE tracker_id = ?1
         ORDER BY task_id ASC"
    };
    let mut stmt = conn.prepare(sql)?;
    let rows = stmt.query_map(params![tracker_id], parse_task_row)?;
    let mut out = Vec::new();
    for row in rows {
        out.push(row??);
    }
    Ok(out)
}

fn load_task_events(
    conn: &rusqlite::Connection,
    tracker_id: &str,
    task_id: &str,
    limit: usize,
) -> Result<Vec<JournalEventRecord>, JournalError> {
    let limit = (limit.max(1) as i64).min(MAX_EVENTS_PER_TASK);
    let mut stmt = conn.prepare(
        "SELECT id, tracker_id, task_id, generation, session_id, turn_id,
                level, event_kind, message, created_at
         FROM (
             SELECT id, tracker_id, task_id, generation, session_id, turn_id,
                    level, event_kind, message, created_at
             FROM journal_events
             WHERE tracker_id = ?1 AND task_id = ?2
             ORDER BY id DESC
             LIMIT ?3
         ) sub
         ORDER BY id ASC",
    )?;
    let rows = stmt.query_map(params![tracker_id, task_id, limit], |row| {
        let tracker_s: String = row.get(1)?;
        let task_s: String = row.get(2)?;
        let created_s: String = row.get(9)?;
        Ok(JournalEventRecord {
            id: row.get(0)?,
            tracker_id: TrackerId::new(tracker_s).expect("non-empty tracker_id"),
            task_id: TaskId::new(task_s).expect("non-empty task_id"),
            generation: row.get::<_, Option<i64>>(3)?.map(|v| v as u64),
            session_id: row.get(4)?,
            turn_id: row.get(5)?,
            level: row.get(6)?,
            event_kind: row.get(7)?,
            message: row.get(8)?,
            created_at: parse_rfc3339(&created_s),
        })
    })?;
    let mut out = Vec::new();
    for row in rows {
        out.push(row?);
    }
    Ok(out)
}

fn store_provider_limits(
    conn: &rusqlite::Connection,
    provider: &str,
    mut limits: ProviderLimitSnapshot,
) -> Result<(), JournalError> {
    limits.advisory = true;
    let limits_json =
        serde_json::to_string(&limits).map_err(|error| JournalError::CorruptState {
            detail: format!("failed to serialize provider limits snapshot: {error}"),
        })?;
    conn.execute(
        "INSERT INTO journal_provider_state (provider, status, reason, rate_limit_reset_at, updated_at, limits_json)
         VALUES (?1, 'ok', NULL, NULL, ?2, ?3)
         ON CONFLICT(provider) DO UPDATE SET
             limits_json = excluded.limits_json",
        params![provider, limits.observed_at.to_rfc3339(), limits_json],
    )?;
    Ok(())
}

fn load_active_quota_cooldowns(
    conn: &rusqlite::Connection,
    now: DateTime<Utc>,
) -> Result<Vec<QuotaCooldown>, JournalError> {
    if !journal_has_fallback_tables(conn) {
        return Ok(Vec::new());
    }
    let mut stmt = conn.prepare(
        "SELECT quota_group, source_provider, reason, reset_at_unix, updated_at_unix
         FROM journal_quota_cooldowns
         WHERE reset_at_unix IS NULL OR reset_at_unix > ?1 ORDER BY quota_group",
    )?;
    let rows = stmt.query_map([now.timestamp()], |row| {
        Ok(QuotaCooldown {
            quota_group: parse_typed_text(row, 0)?,
            source_provider: parse_typed_text(row, 1)?,
            reason: row.get(2)?,
            reset_at: row
                .get::<_, Option<i64>>(3)?
                .map(|value| parse_unix(value, 3))
                .transpose()?,
            updated_at: parse_unix(row.get(4)?, 4)?,
        })
    })?;
    Ok(rows.collect::<Result<_, _>>()?)
}

fn load_fallback_decisions_for_task(
    conn: &rusqlite::Connection,
    task_id: &TaskId,
) -> Result<Vec<FallbackDecision>, JournalError> {
    if !journal_has_fallback_tables(conn) {
        return Ok(Vec::new());
    }
    let mut stmt = conn.prepare(&format!("{SELECT_FALLBACK_DECISIONS} ORDER BY id"))?;
    let rows = stmt.query_map([task_id.as_str()], parse_fallback_decision)?;
    Ok(rows.collect::<Result<_, _>>()?)
}

fn load_task_provider_usage(
    conn: &rusqlite::Connection,
    tracker_id: &TrackerId,
    task_id: Option<&TaskId>,
) -> Result<BTreeMap<TaskId, Vec<TaskProviderUsage>>, JournalError> {
    if !journal_has_v7_accounting(conn) {
        return Ok(BTreeMap::new());
    }
    let mut grouped: BTreeMap<(TaskId, ProviderId), (Option<QuotaGroupId>, UsageCoverage)> =
        BTreeMap::new();
    let mut process_row = |row: &rusqlite::Row<'_>| -> rusqlite::Result<()> {
        let task_id_raw: String = row.get(0)?;
        let task_id = TaskId::new(task_id_raw).ok_or_else(|| {
            rusqlite::Error::FromSqlConversionFailure(
                0,
                rusqlite::types::Type::Text,
                Box::new(std::io::Error::other(
                    "invalid task_id in journal_thread_usage",
                )),
            )
        })?;
        let provider: ProviderId = parse_typed_text(row, 1)?;
        let quota_group: Option<QuotaGroupId> = row
            .get::<_, Option<String>>(2)?
            .map(|raw| {
                raw.parse::<QuotaGroupId>().map_err(|err| {
                    rusqlite::Error::FromSqlConversionFailure(
                        2,
                        rusqlite::types::Type::Text,
                        Box::new(std::io::Error::other(err)),
                    )
                })
            })
            .transpose()?;
        let thread_cov = UsageCoverage {
            known_input_tokens: row.get::<_, i64>(3)? as u64,
            known_output_tokens: row.get::<_, i64>(4)? as u64,
            known_total_tokens: row.get::<_, i64>(5)? as u64,
            has_unknown_usage: row.get::<_, i64>(6)? != 0,
            reset_anomaly_detected: row.get::<_, i64>(7)? != 0,
        };
        let entry = grouped
            .entry((task_id, provider))
            .or_insert_with(|| (quota_group.clone(), UsageCoverage::default()));
        if entry.0.is_none() {
            entry.0 = quota_group;
        }
        entry.1.merge(thread_cov);
        Ok(())
    };
    if let Some(task_id) = task_id {
        let mut stmt = conn.prepare(
            "SELECT task_id, provider, quota_group,
                    high_water_input_tokens, high_water_output_tokens, high_water_total_tokens,
                    has_unknown_usage, reset_anomaly_detected
             FROM journal_thread_usage
             WHERE tracker_id = ?1 AND task_id = ?2 AND provider IS NOT NULL
             ORDER BY provider ASC, thread_id ASC",
        )?;
        let mut rows = stmt.query(params![tracker_id.as_str(), task_id.as_str()])?;
        while let Some(row) = rows.next()? {
            process_row(row)?;
        }
    } else {
        let mut stmt = conn.prepare(
            "SELECT task_id, provider, quota_group,
                    high_water_input_tokens, high_water_output_tokens, high_water_total_tokens,
                    has_unknown_usage, reset_anomaly_detected
             FROM journal_thread_usage
             WHERE tracker_id = ?1 AND provider IS NOT NULL
             ORDER BY task_id ASC, provider ASC, thread_id ASC",
        )?;
        let mut rows = stmt.query(params![tracker_id.as_str()])?;
        while let Some(row) = rows.next()? {
            process_row(row)?;
        }
    }

    let mut by_task: BTreeMap<TaskId, Vec<TaskProviderUsage>> = BTreeMap::new();
    for ((task_id, provider), (quota_group, usage)) in grouped {
        by_task.entry(task_id).or_default().push(TaskProviderUsage {
            provider,
            quota_group,
            usage,
        });
    }
    Ok(by_task)
}

#[allow(clippy::type_complexity)]
fn load_task_stage_usage(
    conn: &rusqlite::Connection,
    tracker_id: &TrackerId,
    task_id: Option<&TaskId>,
) -> Result<BTreeMap<TaskId, Vec<TaskStageUsage>>, JournalError> {
    if !journal_has_v8_stage_accounting(conn) {
        return Ok(BTreeMap::new());
    }
    let mut grouped: BTreeMap<
        (TaskId, UsageStage),
        (
            UsageCoverage,
            BTreeMap<ProviderId, (Option<QuotaGroupId>, UsageCoverage)>,
        ),
    > = BTreeMap::new();
    let mut process_row = |row: &rusqlite::Row<'_>| -> rusqlite::Result<()> {
        let task_id_raw: String = row.get(0)?;
        let task_id = TaskId::new(task_id_raw).ok_or_else(|| {
            invalid_column(
                0,
                rusqlite::types::Type::Text,
                "invalid task_id in journal_thread_usage",
            )
        })?;
        let stage_raw: String = row.get(1)?;
        let stage = UsageStage::from_str(&stage_raw)
            .map_err(|err| invalid_column(1, rusqlite::types::Type::Text, err))?;
        let provider: Option<ProviderId> = row
            .get::<_, Option<String>>(2)?
            .map(|raw| {
                raw.parse::<ProviderId>()
                    .map_err(|err| invalid_column(2, rusqlite::types::Type::Text, err))
            })
            .transpose()?;
        let quota_group: Option<QuotaGroupId> = row
            .get::<_, Option<String>>(3)?
            .map(|raw| {
                raw.parse::<QuotaGroupId>()
                    .map_err(|err| invalid_column(3, rusqlite::types::Type::Text, err))
            })
            .transpose()?;
        let thread_cov = UsageCoverage {
            known_input_tokens: row.get::<_, i64>(4)? as u64,
            known_output_tokens: row.get::<_, i64>(5)? as u64,
            known_total_tokens: row.get::<_, i64>(6)? as u64,
            has_unknown_usage: row.get::<_, i64>(7)? != 0,
            reset_anomaly_detected: row.get::<_, i64>(8)? != 0,
        };
        let entry = grouped
            .entry((task_id, stage))
            .or_insert_with(|| (UsageCoverage::default(), BTreeMap::new()));
        entry.0.merge(thread_cov);
        if let Some(provider) = provider {
            let prov_entry = entry
                .1
                .entry(provider)
                .or_insert_with(|| (quota_group.clone(), UsageCoverage::default()));
            if prov_entry.0.is_none() {
                prov_entry.0 = quota_group;
            }
            prov_entry.1.merge(thread_cov);
        }
        Ok(())
    };

    if let Some(task_id) = task_id {
        let mut stmt = conn.prepare(
            "SELECT task_id, stage, provider, quota_group,
                    high_water_input_tokens, high_water_output_tokens, high_water_total_tokens,
                    has_unknown_usage, reset_anomaly_detected
             FROM journal_thread_usage
             WHERE tracker_id = ?1 AND task_id = ?2 AND stage IS NOT NULL
             ORDER BY stage ASC, provider ASC, thread_id ASC",
        )?;
        let mut rows = stmt.query(params![tracker_id.as_str(), task_id.as_str()])?;
        while let Some(row) = rows.next()? {
            process_row(row)?;
        }
    } else {
        let mut stmt = conn.prepare(
            "SELECT task_id, stage, provider, quota_group,
                    high_water_input_tokens, high_water_output_tokens, high_water_total_tokens,
                    has_unknown_usage, reset_anomaly_detected
             FROM journal_thread_usage
             WHERE tracker_id = ?1 AND stage IS NOT NULL
             ORDER BY task_id ASC, stage ASC, provider ASC, thread_id ASC",
        )?;
        let mut rows = stmt.query(params![tracker_id.as_str()])?;
        while let Some(row) = rows.next()? {
            process_row(row)?;
        }
    }

    let mut by_task: BTreeMap<TaskId, Vec<TaskStageUsage>> = BTreeMap::new();
    for ((task_id, stage), (usage, providers)) in grouped {
        let by_provider = providers
            .into_iter()
            .map(|(provider, (quota_group, usage))| TaskProviderUsage {
                provider,
                quota_group,
                usage,
            })
            .collect();
        by_task.entry(task_id).or_default().push(TaskStageUsage {
            stage,
            usage,
            by_provider,
        });
    }
    Ok(by_task)
}

#[allow(clippy::type_complexity)]
fn load_chain_usage_summary(
    conn: &rusqlite::Connection,
    tracker_id: &TrackerId,
    task_ids: &[TaskId],
) -> Result<ChainUsageSummary, JournalError> {
    if task_ids.is_empty() {
        return Ok(ChainUsageSummary::default());
    }
    let mut total = UsageCoverage::default();
    let mut stage_acc: BTreeMap<
        UsageStage,
        (
            UsageCoverage,
            BTreeMap<ProviderId, (Option<QuotaGroupId>, UsageCoverage)>,
        ),
    > = BTreeMap::new();
    let mut provider_acc: BTreeMap<ProviderId, (Option<QuotaGroupId>, UsageCoverage)> =
        BTreeMap::new();

    for task_id in task_ids {
        if let Some(rec) = load_task_record(conn, tracker_id.as_str(), task_id.as_str())? {
            total.merge(rec.usage);
        }
        if let Some(entries) =
            load_task_provider_usage(conn, tracker_id, Some(task_id))?.remove(task_id)
        {
            for entry in entries {
                let prov = provider_acc
                    .entry(entry.provider)
                    .or_insert_with(|| (entry.quota_group.clone(), UsageCoverage::default()));
                if prov.0.is_none() {
                    prov.0 = entry.quota_group;
                }
                prov.1.merge(entry.usage);
            }
        }
        if let Some(entries) =
            load_task_stage_usage(conn, tracker_id, Some(task_id))?.remove(task_id)
        {
            for entry in entries {
                let st = stage_acc
                    .entry(entry.stage)
                    .or_insert_with(|| (UsageCoverage::default(), BTreeMap::new()));
                st.0.merge(entry.usage);
                for prov_entry in entry.by_provider {
                    let prov = st.1.entry(prov_entry.provider).or_insert_with(|| {
                        (prov_entry.quota_group.clone(), UsageCoverage::default())
                    });
                    if prov.0.is_none() {
                        prov.0 = prov_entry.quota_group;
                    }
                    prov.1.merge(prov_entry.usage);
                }
            }
        }
    }

    let stages = stage_acc
        .into_iter()
        .map(|(stage, (usage, providers))| TaskStageUsage {
            stage,
            usage,
            by_provider: providers
                .into_iter()
                .map(|(provider, (quota_group, usage))| TaskProviderUsage {
                    provider,
                    quota_group,
                    usage,
                })
                .collect(),
        })
        .collect();
    let providers = provider_acc
        .into_iter()
        .map(|(provider, (quota_group, usage))| TaskProviderUsage {
            provider,
            quota_group,
            usage,
        })
        .collect();

    Ok(ChainUsageSummary {
        task_count: task_ids.len(),
        usage: total,
        stages,
        providers,
    })
}

fn load_usage_report(
    conn: &rusqlite::Connection,
    tracker_id: &TrackerId,
    now: DateTime<Utc>,
) -> Result<UsageReport, JournalError> {
    let tasks = load_task_provider_usage(conn, tracker_id, None)?;
    let task_stages = load_task_stage_usage(conn, tracker_id, None)?;
    let mut provider_acc: BTreeMap<
        ProviderId,
        (Option<QuotaGroupId>, UsageCoverage, BTreeSet<TaskId>),
    > = BTreeMap::new();
    let mut group_acc: BTreeMap<
        QuotaGroupId,
        (BTreeSet<ProviderId>, UsageCoverage, Option<QuotaCooldown>),
    > = BTreeMap::new();
    let mut stage_acc: BTreeMap<UsageStage, (UsageCoverage, BTreeSet<TaskId>)> = BTreeMap::new();

    for (task_id, entries) in &tasks {
        for entry in entries {
            let prov = provider_acc
                .entry(entry.provider.clone())
                .or_insert_with(|| {
                    (
                        entry.quota_group.clone(),
                        UsageCoverage::default(),
                        BTreeSet::new(),
                    )
                });
            if prov.0.is_none() {
                prov.0.clone_from(&entry.quota_group);
            }
            prov.1.merge(entry.usage);
            prov.2.insert(task_id.clone());

            if let Some(group) = &entry.quota_group {
                let grp = group_acc
                    .entry(group.clone())
                    .or_insert_with(|| (BTreeSet::new(), UsageCoverage::default(), None));
                grp.0.insert(entry.provider.clone());
                grp.1.merge(entry.usage);
            }
        }
    }

    for (task_id, entries) in &task_stages {
        for entry in entries {
            let st = stage_acc
                .entry(entry.stage)
                .or_insert_with(|| (UsageCoverage::default(), BTreeSet::new()));
            st.0.merge(entry.usage);
            st.1.insert(task_id.clone());
        }
    }

    for cooldown in load_active_quota_cooldowns(conn, now)? {
        let grp = group_acc
            .entry(cooldown.quota_group.clone())
            .or_insert_with(|| (BTreeSet::new(), UsageCoverage::default(), None));
        grp.0.insert(cooldown.source_provider.clone());
        grp.2 = Some(cooldown);
    }

    let providers = provider_acc
        .into_iter()
        .map(
            |(provider, (quota_group, usage, task_ids))| ProviderUsageSummary {
                provider,
                quota_group,
                usage,
                task_count: task_ids.len(),
            },
        )
        .collect();
    let quota_groups = group_acc
        .into_iter()
        .map(
            |(quota_group, (providers, usage, active_cooldown))| QuotaGroupUsageSummary {
                quota_group,
                providers: providers.into_iter().collect(),
                usage,
                active_cooldown,
            },
        )
        .collect();
    let stages = stage_acc
        .into_iter()
        .map(|(stage, (usage, task_ids))| StageUsageSummary {
            stage,
            usage,
            task_count: task_ids.len(),
        })
        .collect();

    Ok(UsageReport {
        tasks,
        providers,
        quota_groups,
        stages,
    })
}

fn load_fallback_summaries(
    conn: &rusqlite::Connection,
    tracker_id: &TrackerId,
    task_id: Option<&TaskId>,
) -> Result<Vec<TaskFallbackSummary>, JournalError> {
    if !journal_has_fallback_tables(conn) {
        return Ok(Vec::new());
    }
    let has_transfers = journal_has_fallback_transfer_table(conn);
    let decisions: Vec<FallbackDecision> = if let Some(task_id) = task_id {
        latest_fallback_decision(conn, task_id)?
            .into_iter()
            .collect()
    } else {
        let mut stmt = conn.prepare(
            "SELECT d.task_id, d.generation, d.trigger_class, d.trigger_reason,
                    d.primary_provider, d.chosen_route_json, d.excluded_candidates_json,
                    d.exhausted, d.stop_reason, d.created_at_unix
             FROM journal_fallback_decisions d
             INNER JOIN (
                 SELECT task_id, MAX(id) AS max_id
                 FROM journal_fallback_decisions
                 GROUP BY task_id
             ) latest ON d.id = latest.max_id
             ORDER BY d.task_id ASC",
        )?;
        let rows = stmt.query_map([], parse_fallback_decision)?;
        rows.collect::<Result<_, _>>()?
    };

    let mut out = Vec::with_capacity(decisions.len());
    for decision in decisions {
        let failed_providers = if has_transfers {
            let raw: Option<String> = conn
                .query_row(
                    "SELECT failed_providers_json
                     FROM journal_fallback_transfers
                     WHERE tracker_id = ?1 AND task_id = ?2",
                    params![tracker_id.as_str(), decision.task_id.as_str()],
                    |row| row.get(0),
                )
                .optional()?;
            match raw {
                Some(json) => {
                    serde_json::from_str::<Vec<ExcludedCandidate>>(&json).map_err(|error| {
                        JournalError::CorruptState {
                            detail: format!(
                                "failed to deserialize failed fallback providers: {error}"
                            ),
                        }
                    })?
                }
                None => Vec::new(),
            }
        } else {
            Vec::new()
        };
        out.push(TaskFallbackSummary {
            decision,
            failed_providers,
        });
    }
    Ok(out)
}

fn load_all_provider_statuses(
    conn: &mut rusqlite::Connection,
) -> Result<Vec<ProviderStatus>, JournalError> {
    Ok(load_routing_provider_statuses(conn)?
        .into_iter()
        .map(|record| record.status)
        .collect())
}

fn load_routing_provider_statuses(
    conn: &mut rusqlite::Connection,
) -> Result<Vec<RoutingProviderStatus>, JournalError> {
    let sql = if journal_has_v7_accounting(conn) {
        "SELECT provider, status, reason, rate_limit_reset_at, updated_at, limits_json
         FROM journal_provider_state
         ORDER BY provider ASC"
    } else {
        "SELECT provider, status, reason, rate_limit_reset_at, updated_at, NULL
         FROM journal_provider_state
         ORDER BY provider ASC"
    };
    let mut stmt = conn.prepare(sql)?;
    let rows = stmt.query_map([], parse_provider_status)?;
    Ok(rows.collect::<Result<_, _>>()?)
}

fn load_provider_status(
    conn: &rusqlite::Connection,
    provider: &str,
) -> Result<Option<ProviderStatus>, JournalError> {
    let sql = if journal_has_v7_accounting(conn) {
        "SELECT provider, status, reason, rate_limit_reset_at, updated_at, limits_json
         FROM journal_provider_state WHERE provider = ?1"
    } else {
        "SELECT provider, status, reason, rate_limit_reset_at, updated_at, NULL
         FROM journal_provider_state WHERE provider = ?1"
    };
    Ok(conn
        .query_row(
            sql,
            [provider],
            |row| Ok(parse_provider_status(row)?.status),
        )
        .optional()?)
}

fn parse_provider_status(row: &rusqlite::Row<'_>) -> rusqlite::Result<RoutingProviderStatus> {
    let status: String = row.get(1)?;
    let reset: Option<String> = row.get(3)?;
    let updated: String = row.get(4)?;
    let limits_json: Option<String> = row.get(5)?;
    let mut limits = limits_json.as_deref().and_then(|raw| {
        serde_json::from_str::<ProviderLimitSnapshot>(raw)
            .map_err(|err| {
                tracing::warn!(%err, "ignoring malformed advisory limits_json in journal_provider_state");
            })
            .ok()
    });
    if let Some(snapshot) = limits.as_mut() {
        snapshot.advisory = true;
    }
    Ok(RoutingProviderStatus {
        status: ProviderStatus {
            provider: row.get(0)?,
            health: match status.as_str() {
                "ok" => ProviderHealth::Ok,
                "rate_limited" => ProviderHealth::RateLimited,
                _ => ProviderHealth::Suspended,
            },
            reason: row.get(2)?,
            rate_limit_reset_at: reset.as_deref().map(parse_rfc3339),
            updated_at: parse_rfc3339(&updated),
            limits,
        },
        precheck_failure: status
            .strip_prefix("suspended:")
            .and_then(|class| parse_failure_class(class.to_owned()).ok()),
    })
}

fn load_service_meta(conn: &mut rusqlite::Connection) -> Result<ServiceMetaRecord, JournalError> {
    load_service_meta_tx(conn)
}

fn load_service_meta_tx(conn: &rusqlite::Connection) -> Result<ServiceMetaRecord, JournalError> {
    let row = conn
        .query_row(
            "SELECT workflow_digest, last_poll_at, last_candidate_error, last_refresh_error,
                    last_reload_at, last_reload_error, pending_reload_authorization,
                    global_mode, project_mode, updated_at
             FROM journal_service_meta
             WHERE id = 1",
            [],
            |row| {
                let last_poll: Option<String> = row.get(1)?;
                let last_reload: Option<String> = row.get(4)?;
                let global_mode_s: Option<String> = row.get(7)?;
                let project_mode_s: Option<String> = row.get(8)?;
                let updated: Option<String> = row.get(9)?;
                Ok(ServiceMetaRecord {
                    workflow_digest: row.get(0)?,
                    last_poll_at: last_poll.as_deref().map(parse_rfc3339),
                    last_candidate_error: row.get(2)?,
                    last_refresh_error: row.get(3)?,
                    last_reload_at: last_reload.as_deref().map(parse_rfc3339),
                    last_reload_error: row.get(5)?,
                    pending_reload_authorization: row.get(6)?,
                    global_mode: global_mode_s
                        .as_deref()
                        .and_then(|s| ExecutionMode::from_str(s).ok()),
                    project_mode: project_mode_s
                        .as_deref()
                        .and_then(|s| ExecutionMode::from_str(s).ok()),
                    updated_at: updated.as_deref().map(parse_rfc3339),
                })
            },
        )
        .optional()?;
    Ok(row.unwrap_or_default())
}

fn parse_task_row(
    row: &rusqlite::Row<'_>,
) -> rusqlite::Result<Result<JournalTaskRecord, JournalError>> {
    let tracker_s: String = row.get(0)?;
    let task_s: String = row.get(1)?;
    let state_s: String = row.get(2)?;
    let workflow_digest_s: Option<String> = row.get(10)?;
    let retry_due_s: Option<String> = row.get(19)?;
    let worktree_path_s: Option<String> = row.get(8)?;
    let evidence_path_s: Option<String> = row.get(26)?;
    let last_activity_s: Option<String> = row.get(35)?;
    let updated_s: String = row.get(36)?;

    let state = match JournalState::from_str(&state_s) {
        Ok(s) => s,
        Err(err) => return Ok(Err(err)),
    };

    let Some(tracker_id) = TrackerId::new(tracker_s) else {
        return Ok(Err(JournalError::CorruptState {
            detail: "empty tracker_id in journal_tasks".to_owned(),
        }));
    };
    let Some(task_id) = TaskId::new(task_s) else {
        return Ok(Err(JournalError::CorruptState {
            detail: "empty task_id in journal_tasks".to_owned(),
        }));
    };

    let workflow_digest = workflow_digest_s.map(|hex| {
        serde_json::from_value(serde_json::Value::String(hex))
            .expect("WorkflowDigest deserializes from hex string")
    });

    Ok(Ok(JournalTaskRecord {
        tracker_id,
        task_id,
        state,
        journal_revision: row.get::<_, i64>(3)? as u64,
        current_generation: row.get::<_, i64>(4)? as u64,
        claimed_generation: row.get::<_, Option<i64>>(5)?.map(|v| v as u64),
        tracker_revision_at_claim: row.get::<_, Option<i64>>(6)?.map(|v| v as u64),
        base_commit: row.get(7)?,
        worktree_path: worktree_path_s.map(PathBuf::from),
        worktree_identity: row.get(9)?,
        workflow_digest,
        cumulative_attempts: row.get::<_, i64>(11)? as u32,
        task_turns_used: row.get::<_, i64>(12)? as u32,
        extra_turns_allowance: row.get::<_, i64>(13)? as u32,
        active_execution_ms: row.get::<_, i64>(14)? as u64,
        extra_seconds_allowance: row.get::<_, i64>(15)? as u64,
        extra_tokens_allowance: row.get::<_, i64>(16)? as u64,
        failure_count: row.get::<_, i64>(17)? as u32,
        operator_retry_budget: row.get::<_, i64>(18)? as u32,
        retry_due_at: retry_due_s.as_deref().map(parse_rfc3339),
        retry_reason: row.get(20)?,
        retry_is_recheck: row.get::<_, i64>(21)? != 0,
        block_reason: row.get(22)?,
        fenced: row.get::<_, i64>(23)? != 0,
        controller_feedback: row.get(24)?,
        verified_content_digest: row.get(25)?,
        evidence_path: evidence_path_s.map(PathBuf::from),
        session_id: row.get(27)?,
        thread_id: row.get(28)?,
        turn_id: row.get(29)?,
        usage: UsageCoverage {
            known_input_tokens: row.get::<_, i64>(30)? as u64,
            known_output_tokens: row.get::<_, i64>(31)? as u64,
            known_total_tokens: row.get::<_, i64>(32)? as u64,
            has_unknown_usage: row.get::<_, i64>(33)? != 0,
            reset_anomaly_detected: row.get::<_, i64>(34)? != 0,
        },
        last_activity_at: last_activity_s.as_deref().map(parse_rfc3339),
        updated_at: parse_rfc3339(&updated_s),
        active_hook: row.get(37)?,
        active_hook_generation: row.get::<_, Option<i64>>(38)?.map(|v| v as u64),
        interrupted_hook: row.get(39)?,
        cleanup_state: row.get(40)?,
        cleanup_reason: row.get(41)?,
        effective_mode: row
            .get::<_, Option<String>>(42)?
            .as_deref()
            .and_then(|s| ExecutionMode::from_str(s).ok())
            .unwrap_or_default(),
        task_mode_override: row
            .get::<_, Option<String>>(43)?
            .as_deref()
            .and_then(|s| ExecutionMode::from_str(s).ok()),
        pending_mode: row
            .get::<_, Option<String>>(44)?
            .as_deref()
            .and_then(|s| ExecutionMode::from_str(s).ok()),
        owner: row
            .get::<_, Option<String>>(45)?
            .as_deref()
            .and_then(|s| TaskOwner::from_str(s).ok())
            .unwrap_or_default(),
        parent_task_id: row.get::<_, Option<String>>(46)?.and_then(TaskId::new),
        edit_workspace_key: row.get(47)?,
        pending_request: row
            .get::<_, Option<String>>(48)?
            .as_deref()
            .and_then(|s| serde_json::from_str(s).ok()),
        approval_grant: row
            .get::<_, Option<String>>(49)?
            .as_deref()
            .and_then(|s| serde_json::from_str(s).ok()),
        learn_state: row
            .get::<_, Option<String>>(50)?
            .as_deref()
            .and_then(|s| serde_json::from_str(s).ok()),
        pinned_route: read_pinned_route(row, 51)?,
        route_status: row
            .get::<_, Option<String>>(52)?
            .as_deref()
            .and_then(|s| serde_json::from_str(s).ok()),
        pending_fallback_transfer: row
            .get::<_, Option<String>>(53)?
            .map(|json| {
                serde_json::from_str(&json)
                    .map_err(|error| invalid_column(53, rusqlite::types::Type::Text, error))
            })
            .transpose()?,
    }))
}

fn parse_generation_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<GenerationRecord> {
    let tracker_s: String = row.get(0)?;
    let task_s: String = row.get(1)?;
    let state_s: String = row.get(4)?;
    let digest_s: String = row.get(6)?;
    let wt_path_s: Option<String> = row.get(8)?;
    let started_s: String = row.get(13)?;
    let ended_s: Option<String> = row.get(14)?;
    let td_confirmed_s: Option<String> = row.get(16)?;
    let td_path_s: Option<String> = row.get(20)?;

    let workflow_digest: WorkflowDigest =
        serde_json::from_value(serde_json::Value::String(digest_s))
            .expect("WorkflowDigest deserializes from string");

    Ok(GenerationRecord {
        tracker_id: TrackerId::new(tracker_s).expect("non-empty tracker_id"),
        task_id: TaskId::new(task_s).expect("non-empty task_id"),
        generation: row.get::<_, i64>(2)? as u64,
        active: row.get::<_, i64>(3)? != 0,
        state: JournalState::from_str(&state_s).unwrap_or(JournalState::Recovering),
        attempt_number: row.get::<_, i64>(5)? as u32,
        workflow_digest,
        base_commit: row.get(7)?,
        worktree_path: wt_path_s.map(PathBuf::from),
        worktree_identity: row.get(9)?,
        session_id: row.get(10)?,
        thread_id: row.get(11)?,
        turn_id: row.get(12)?,
        started_at: parse_rfc3339(&started_s),
        ended_at: ended_s.as_deref().map(parse_rfc3339),
        outcome: row.get(15)?,
        teardown_confirmed_at: td_confirmed_s.as_deref().map(parse_rfc3339),
        teardown_exit_status: row.get(17)?,
        teardown_signal: row.get(18)?,
        teardown_group_disappeared: row.get::<_, Option<i64>>(19)?.map(|v| v != 0),
        teardown_receipt_path: td_path_s.map(PathBuf::from),
        teardown_receipt_sha256: row.get(21)?,
        pinned_route: read_pinned_route(row, 22)?,
        stage: row
            .get::<_, Option<String>>(23)?
            .map(|raw| {
                UsageStage::from_str(&raw)
                    .map_err(|err| invalid_column(23, rusqlite::types::Type::Text, err))
            })
            .transpose()?,
    })
}

fn read_pinned_route(
    row: &rusqlite::Row<'_>,
    index: usize,
) -> rusqlite::Result<Option<ResolvedRoute>> {
    row.get::<_, Option<String>>(index)?
        .map(|json| {
            serde_json::from_str(&json).map_err(|error| {
                rusqlite::Error::FromSqlConversionFailure(
                    index,
                    rusqlite::types::Type::Text,
                    Box::new(error),
                )
            })
        })
        .transpose()
}

fn parse_rfc3339(raw: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(raw)
        .map(|dt| dt.with_timezone(&Utc))
        .unwrap_or_else(|_| Utc::now())
}

fn is_unique_constraint(err: &rusqlite::Error) -> bool {
    matches!(
        err,
        rusqlite::Error::SqliteFailure(inner, _)
            if inner.code == rusqlite::ErrorCode::ConstraintViolation
    )
}

const JOURNAL_SCHEMA_V1: &str = r#"
CREATE TABLE IF NOT EXISTS journal_tasks (
    tracker_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    state TEXT NOT NULL,
    journal_revision INTEGER NOT NULL DEFAULT 1,
    current_generation INTEGER NOT NULL DEFAULT 0,
    claimed_generation INTEGER,
    tracker_revision_at_claim INTEGER,
    base_commit TEXT,
    worktree_path TEXT,
    worktree_identity TEXT,
    workflow_digest TEXT,
    cumulative_attempts INTEGER NOT NULL DEFAULT 0,
    task_turns_used INTEGER NOT NULL DEFAULT 0,
    extra_turns_allowance INTEGER NOT NULL DEFAULT 0,
    active_execution_ms INTEGER NOT NULL DEFAULT 0,
    extra_seconds_allowance INTEGER NOT NULL DEFAULT 0,
    extra_tokens_allowance INTEGER NOT NULL DEFAULT 0,
    failure_count INTEGER NOT NULL DEFAULT 0,
    operator_retry_budget INTEGER NOT NULL DEFAULT 0,
    retry_due_at TEXT,
    retry_reason TEXT,
    retry_is_recheck INTEGER NOT NULL DEFAULT 0,
    block_reason TEXT,
    fenced INTEGER NOT NULL DEFAULT 0,
    controller_feedback TEXT,
    verified_content_digest TEXT,
    evidence_path TEXT,
    session_id TEXT,
    thread_id TEXT,
    turn_id TEXT,
    known_input_tokens INTEGER NOT NULL DEFAULT 0,
    known_output_tokens INTEGER NOT NULL DEFAULT 0,
    known_total_tokens INTEGER NOT NULL DEFAULT 0,
    has_unknown_usage INTEGER NOT NULL DEFAULT 0,
    usage_reset_anomaly INTEGER NOT NULL DEFAULT 0,
    last_activity_at TEXT,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (tracker_id, task_id)
);

CREATE TABLE IF NOT EXISTS journal_generations (
    tracker_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    generation INTEGER NOT NULL,
    active INTEGER NOT NULL DEFAULT 1,
    state TEXT NOT NULL,
    attempt_number INTEGER NOT NULL,
    workflow_digest TEXT NOT NULL,
    base_commit TEXT,
    worktree_path TEXT,
    worktree_identity TEXT,
    session_id TEXT,
    thread_id TEXT,
    turn_id TEXT,
    started_at TEXT NOT NULL,
    ended_at TEXT,
    outcome TEXT,
    teardown_confirmed_at TEXT,
    teardown_exit_status INTEGER,
    teardown_signal INTEGER,
    teardown_group_disappeared INTEGER,
    teardown_receipt_path TEXT,
    teardown_receipt_sha256 TEXT,
    PRIMARY KEY (tracker_id, task_id, generation),
    FOREIGN KEY (tracker_id, task_id) REFERENCES journal_tasks(tracker_id, task_id) ON DELETE CASCADE
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_journal_generations_one_active
    ON journal_generations(tracker_id, task_id)
    WHERE active = 1;

CREATE TABLE IF NOT EXISTS journal_thread_usage (
    tracker_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    thread_id TEXT NOT NULL,
    high_water_input_tokens INTEGER NOT NULL DEFAULT 0,
    high_water_output_tokens INTEGER NOT NULL DEFAULT 0,
    high_water_total_tokens INTEGER NOT NULL DEFAULT 0,
    last_reported_total_tokens INTEGER,
    reset_anomaly_detected INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (tracker_id, task_id, thread_id),
    FOREIGN KEY (tracker_id, task_id) REFERENCES journal_tasks(tracker_id, task_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS journal_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    tracker_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    generation INTEGER,
    session_id TEXT,
    turn_id TEXT,
    level TEXT NOT NULL,
    event_kind TEXT NOT NULL,
    message TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_journal_events_task
    ON journal_events(tracker_id, task_id, id DESC);

CREATE TABLE IF NOT EXISTS journal_provider_state (
    provider TEXT PRIMARY KEY,
    status TEXT NOT NULL,
    reason TEXT,
    rate_limit_reset_at TEXT,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS journal_service_meta (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    workflow_digest TEXT,
    last_poll_at TEXT,
    last_candidate_error TEXT,
    last_refresh_error TEXT,
    updated_at TEXT
);
"#;

const JOURNAL_SCHEMA_V2: &str = r#"
ALTER TABLE journal_tasks ADD COLUMN active_hook TEXT;
ALTER TABLE journal_tasks ADD COLUMN active_hook_generation INTEGER;
ALTER TABLE journal_tasks ADD COLUMN interrupted_hook TEXT;
ALTER TABLE journal_tasks ADD COLUMN cleanup_state TEXT;
ALTER TABLE journal_tasks ADD COLUMN cleanup_reason TEXT;

ALTER TABLE journal_service_meta ADD COLUMN last_reload_at TEXT;
ALTER TABLE journal_service_meta ADD COLUMN last_reload_error TEXT;
ALTER TABLE journal_service_meta ADD COLUMN pending_reload_authorization TEXT;
"#;

const JOURNAL_SCHEMA_V3: &str = r#"
ALTER TABLE journal_tasks ADD COLUMN effective_mode TEXT NOT NULL DEFAULT 'auto';
ALTER TABLE journal_tasks ADD COLUMN task_mode_override TEXT;
ALTER TABLE journal_tasks ADD COLUMN pending_mode TEXT;
ALTER TABLE journal_tasks ADD COLUMN owner TEXT NOT NULL DEFAULT 'agent';
ALTER TABLE journal_tasks ADD COLUMN parent_task_id TEXT;
ALTER TABLE journal_tasks ADD COLUMN edit_workspace_key TEXT;
ALTER TABLE journal_tasks ADD COLUMN pending_request_json TEXT;
ALTER TABLE journal_tasks ADD COLUMN approval_grant_json TEXT;
ALTER TABLE journal_tasks ADD COLUMN learn_state_json TEXT;

ALTER TABLE journal_service_meta ADD COLUMN global_mode TEXT;
ALTER TABLE journal_service_meta ADD COLUMN project_mode TEXT;

CREATE TABLE IF NOT EXISTS journal_interaction_requests (
    request_id TEXT PRIMARY KEY,
    tracker_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    action TEXT,
    summary TEXT NOT NULL,
    detail TEXT,
    plan TEXT,
    bound_task_revision INTEGER NOT NULL,
    bound_journal_revision INTEGER NOT NULL,
    status TEXT NOT NULL,
    response_text TEXT,
    created_at TEXT NOT NULL,
    resolved_at TEXT
);

CREATE INDEX IF NOT EXISTS idx_journal_interaction_requests_task
    ON journal_interaction_requests(tracker_id, task_id, created_at DESC);
"#;

const JOURNAL_SCHEMA_V4: &str = r#"
ALTER TABLE journal_tasks ADD COLUMN pinned_route_json TEXT;
ALTER TABLE journal_generations ADD COLUMN pinned_route_json TEXT;

CREATE TABLE journal_route_statuses (
    tracker_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    status_json TEXT NOT NULL,
    PRIMARY KEY (tracker_id, task_id)
);
"#;

const JOURNAL_SCHEMA_V5: &str = r#"
CREATE TABLE IF NOT EXISTS journal_quota_cooldowns (
    quota_group TEXT PRIMARY KEY,
    source_provider TEXT NOT NULL,
    reason TEXT NOT NULL,
    reset_at_unix INTEGER,
    updated_at_unix INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS journal_fallback_decisions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id TEXT NOT NULL,
    generation INTEGER,
    trigger_class TEXT NOT NULL,
    trigger_reason TEXT NOT NULL,
    primary_provider TEXT NOT NULL,
    chosen_provider TEXT,
    chosen_route_json TEXT,
    excluded_candidates_json TEXT NOT NULL,
    exhausted INTEGER NOT NULL,
    stop_reason TEXT,
    created_at_unix INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_journal_fallback_decisions_task
    ON journal_fallback_decisions(task_id, id);
"#;

const JOURNAL_SCHEMA_V6: &str = r#"
CREATE TABLE IF NOT EXISTS journal_fallback_transfers (
    tracker_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    pending_transfer_json TEXT,
    failed_providers_json TEXT NOT NULL DEFAULT '[]',
    updated_at TEXT NOT NULL,
    PRIMARY KEY (tracker_id, task_id),
    FOREIGN KEY (tracker_id, task_id) REFERENCES journal_tasks(tracker_id, task_id) ON DELETE CASCADE
);
"#;

fn add_column_if_missing(
    tx: &rusqlite::Transaction<'_>,
    table: &str,
    column: &str,
    definition: &str,
) -> Result<bool, rusqlite::Error> {
    let mut stmt = tx.prepare(&format!("PRAGMA table_info({table})"))?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        let name: String = row.get(1)?;
        if name == column {
            return Ok(false);
        }
    }
    drop(rows);
    drop(stmt);
    tx.execute(
        &format!("ALTER TABLE {table} ADD COLUMN {column} {definition}"),
        [],
    )?;
    Ok(true)
}

fn migrate_journal_v7(tx: &rusqlite::Transaction<'_>) -> Result<(), rusqlite::Error> {
    add_column_if_missing(tx, "journal_thread_usage", "provider", "TEXT")?;
    add_column_if_missing(tx, "journal_thread_usage", "quota_group", "TEXT")?;
    let added_unknown = add_column_if_missing(
        tx,
        "journal_thread_usage",
        "has_unknown_usage",
        "INTEGER NOT NULL DEFAULT 0",
    )?;
    if added_unknown {
        tx.execute(
            "UPDATE journal_thread_usage SET has_unknown_usage = 1 WHERE last_reported_total_tokens IS NULL",
            [],
        )?;
    }
    add_column_if_missing(tx, "journal_provider_state", "limits_json", "TEXT")?;
    Ok(())
}

fn migrate_journal_v8(tx: &rusqlite::Transaction<'_>) -> Result<(), rusqlite::Error> {
    add_column_if_missing(tx, "journal_generations", "stage", "TEXT")?;
    add_column_if_missing(tx, "journal_thread_usage", "stage", "TEXT")?;
    Ok(())
}
