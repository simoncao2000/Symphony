use std::collections::{HashMap, HashSet};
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
use crate::tracker::{LocalTrackerTxHook, TrackerError};

const JOURNAL_SCHEMA_COMPONENT: &str = "journal";
const JOURNAL_SCHEMA_VERSION: i64 = 2;
const MAX_EVENTS_PER_TASK: i64 = 500;

/// Full durable lifecycle states owned by the Symphony runtime journal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum JournalState {
    Queued,
    Preparing,
    Running,
    Verifying,
    RetryWait,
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
            Self::HumanReview | Self::Blocked | Self::BudgetExhausted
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProviderStatus {
    pub provider: String,
    pub health: ProviderHealth,
    pub reason: Option<String>,
    pub rate_limit_reset_at: Option<DateTime<Utc>>,
    pub updated_at: DateTime<Utc>,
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
    pub now: DateTime<Utc>,
}

/// Proof of an atomically committed journal claim.
#[derive(Debug, Clone)]
pub struct ClaimReceipt {
    pub generation: u64,
    pub attempt: Attempt,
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
                let mut stmt = conn.prepare(
                    "SELECT tracker_id, task_id, generation, active, state, attempt_number,
                            workflow_digest, base_commit, worktree_path, worktree_identity,
                            session_id, thread_id, turn_id, started_at, ended_at, outcome,
                            teardown_confirmed_at, teardown_exit_status, teardown_signal,
                            teardown_group_disappeared, teardown_receipt_path, teardown_receipt_sha256
                     FROM journal_generations
                     WHERE tracker_id = ?1 AND task_id = ?2
                     ORDER BY generation ASC",
                )?;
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

                tx.execute(
                    "INSERT INTO journal_tasks (
                        tracker_id, task_id, state, journal_revision, current_generation,
                        claimed_generation, tracker_revision_at_claim, workflow_digest,
                        cumulative_attempts, last_activity_at, updated_at
                    ) VALUES (?1, ?2, 'Preparing', 1, ?3, ?3, ?4, ?5, ?6, ?7, ?7)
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
                        updated_at = ?7",
                    params![
                        tracker_str,
                        task_str,
                        next_gen as i64,
                        req.expected_tracker_revision as i64,
                        req.workflow_digest.as_str(),
                        new_cumulative_attempts as i64,
                        now_str,
                    ],
                )?;

                // Unique partial index `idx_journal_generations_one_active` enforces
                // at most one active generation per `(tracker_id, task_id)` at the DB level.
                let insert_res = tx.execute(
                    "INSERT INTO journal_generations (
                        tracker_id, task_id, generation, active, state, attempt_number,
                        workflow_digest, started_at
                    ) VALUES (?1, ?2, ?3, 1, 'Preparing', ?4, ?5, ?6)",
                    params![
                        tracker_str,
                        task_str,
                        next_gen as i64,
                        attempt_number as i64,
                        req.workflow_digest.as_str(),
                        now_str,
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

                let record = load_task_record(&tx, tracker_str, task_str)?.ok_or_else(|| {
                    JournalError::CorruptState {
                        detail: "claimed task missing after insert".to_owned(),
                    }
                })?;
                tx.commit()?;
                Ok(ClaimReceipt {
                    generation: next_gen,
                    attempt,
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

                let mut has_unknown = rec.usage.has_unknown_usage;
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
                    has_unknown = true;
                    (0, 0, 0, hw_in, hw_out, hw_total, prev_reported)
                } else {
                    if snapshot.total_tokens.is_none()
                        && (snapshot.input_tokens.is_none() || snapshot.output_tokens.is_none())
                    {
                        has_unknown = true;
                    }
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

                tx.execute(
                    "INSERT INTO journal_thread_usage (
                        tracker_id, task_id, thread_id,
                        high_water_input_tokens, high_water_output_tokens, high_water_total_tokens,
                        last_reported_total_tokens, reset_anomaly_detected, updated_at
                    ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
                    ON CONFLICT(tracker_id, task_id, thread_id) DO UPDATE SET
                        high_water_input_tokens = excluded.high_water_input_tokens,
                        high_water_output_tokens = excluded.high_water_output_tokens,
                        high_water_total_tokens = excluded.high_water_total_tokens,
                        last_reported_total_tokens = excluded.last_reported_total_tokens,
                        reset_anomaly_detected = excluded.reset_anomaly_detected,
                        updated_at = excluded.updated_at",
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

    /// Transitions a verified generation into `HumanReview` with its verified content digest.
    #[allow(clippy::too_many_arguments)]
    pub async fn enter_human_review(
        &self,
        tracker_id: &TrackerId,
        task_id: &TaskId,
        generation: u64,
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
                let rec = require_current_generation(&tx, &tracker_str, &task_str, generation)?;
                let now_str = now.to_rfc3339();
                let new_elapsed = rec.active_execution_ms.saturating_add(elapsed_ms);

                close_generation_tx(
                    &tx,
                    &tracker_str,
                    &task_str,
                    generation,
                    JournalState::HumanReview,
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
                        detail: "task missing after enter_human_review".to_owned(),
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

    /// Handles operator `task retry` across `Blocked`, `BudgetExhausted`, and `HumanReview`.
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

                match rec.state {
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
                                 verified_content_digest = NULL,
                                 controller_feedback = ?3,
                                 block_reason = NULL,
                                 retry_due_at = NULL,
                                 retry_reason = 'operator requested changes',
                                 last_activity_at = ?4,
                                 updated_at = ?4
                             WHERE tracker_id = ?1 AND task_id = ?2",
                            params![tracker_str, task_str, changes, now_str],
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
                        reason: "operator retry is only permitted from Blocked, BudgetExhausted, or HumanReview"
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

    /// Returns the earliest `retry_due_at` among all `RetryWait` tasks (not fenced).
    pub async fn earliest_retry_due(
        &self,
        tracker_id: &TrackerId,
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
        let provider = provider.to_owned();
        self.db
            .interact(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                tx.execute(
                    "INSERT INTO journal_provider_state (provider, status, reason, rate_limit_reset_at, updated_at)
                     VALUES (?1, ?2, ?3, ?4, ?5)
                     ON CONFLICT(provider) DO UPDATE SET
                         status = excluded.status,
                         reason = excluded.reason,
                         rate_limit_reset_at = excluded.rate_limit_reset_at,
                         updated_at = excluded.updated_at",
                    params![
                        provider,
                        health.as_str(),
                        reason,
                        rate_limit_reset_at.map(|ts| ts.to_rfc3339()),
                        now.to_rfc3339(),
                    ],
                )?;
                tx.commit()?;
                Ok(())
            })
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
                    params![tracker_str, task_str, cleanup_state, cleanup_reason, now_str],
                )?;
                if let Some(kind) = event_kind {
                    let msg = cleanup_reason
                        .as_deref()
                        .unwrap_or(&cleanup_state);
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
                tx.execute(
                    "INSERT INTO journal_service_meta (
                        id, workflow_digest, last_poll_at, last_candidate_error, last_refresh_error,
                        last_reload_at, last_reload_error, pending_reload_authorization, updated_at
                    ) VALUES (1, ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                    ON CONFLICT(id) DO UPDATE SET
                        workflow_digest = excluded.workflow_digest,
                        last_poll_at = excluded.last_poll_at,
                        last_candidate_error = excluded.last_candidate_error,
                        last_refresh_error = excluded.last_refresh_error,
                        last_reload_at = excluded.last_reload_at,
                        last_reload_error = excluded.last_reload_error,
                        pending_reload_authorization = excluded.pending_reload_authorization,
                        updated_at = excluded.updated_at",
                    params![
                        meta.workflow_digest,
                        meta.last_poll_at.map(|ts| ts.to_rfc3339()),
                        meta.last_candidate_error,
                        meta.last_refresh_error,
                        meta.last_reload_at.map(|ts| ts.to_rfc3339()),
                        meta.last_reload_error,
                        meta.pending_reload_authorization,
                        meta.updated_at.map(|ts| ts.to_rfc3339()),
                    ],
                )?;
                tx.commit()?;
                Ok(())
            })
            .await
    }

    /// Reads the last committed service metadata snapshot.
    pub fn get_service_meta_blocking(&self) -> Result<ServiceMetaRecord, JournalError> {
        self.db.interact_blocking(load_service_meta)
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
    let task_str = task_id.as_str();
    let rec = load_task_record(&tx, tracker_str, task_str)?.ok_or_else(|| {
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
        hook.mark_done_in_tx(&tx, task_id, expected_revision, now)?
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
    insert_event_tx(
        &tx,
        tracker_str,
        task_str,
        None,
        None,
        None,
        "info",
        "done",
        "operator marked verified HumanReview task Done",
        now,
    )?;

    let updated = load_task_record(&tx, tracker_str, task_str)?.ok_or_else(|| {
        JournalError::CorruptState {
            detail: "task missing after mark_done".to_owned(),
        }
    })?;
    tx.commit()?;
    Ok((updated, new_rev))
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

fn load_task_record(
    conn: &rusqlite::Connection,
    tracker_id: &str,
    task_id: &str,
) -> Result<Option<JournalTaskRecord>, JournalError> {
    let row = conn
        .query_row(
            "SELECT tracker_id, task_id, state, journal_revision, current_generation,
                    claimed_generation, tracker_revision_at_claim, base_commit, worktree_path,
                    worktree_identity, workflow_digest, cumulative_attempts, task_turns_used,
                    extra_turns_allowance, active_execution_ms, extra_seconds_allowance,
                    extra_tokens_allowance, failure_count, operator_retry_budget, retry_due_at,
                    retry_reason, retry_is_recheck, block_reason, fenced, controller_feedback,
                    verified_content_digest, evidence_path, session_id, thread_id, turn_id,
                    known_input_tokens, known_output_tokens, known_total_tokens,
                    has_unknown_usage, usage_reset_anomaly, last_activity_at, updated_at,
                    active_hook, active_hook_generation, interrupted_hook, cleanup_state, cleanup_reason
             FROM journal_tasks
             WHERE tracker_id = ?1 AND task_id = ?2",
            params![tracker_id, task_id],
            parse_task_row,
        )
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
    let mut stmt = conn.prepare(
        "SELECT tracker_id, task_id, state, journal_revision, current_generation,
                claimed_generation, tracker_revision_at_claim, base_commit, worktree_path,
                worktree_identity, workflow_digest, cumulative_attempts, task_turns_used,
                extra_turns_allowance, active_execution_ms, extra_seconds_allowance,
                extra_tokens_allowance, failure_count, operator_retry_budget, retry_due_at,
                retry_reason, retry_is_recheck, block_reason, fenced, controller_feedback,
                verified_content_digest, evidence_path, session_id, thread_id, turn_id,
                known_input_tokens, known_output_tokens, known_total_tokens,
                has_unknown_usage, usage_reset_anomaly, last_activity_at, updated_at,
                active_hook, active_hook_generation, interrupted_hook, cleanup_state, cleanup_reason
         FROM journal_tasks
         WHERE tracker_id = ?1
         ORDER BY task_id ASC",
    )?;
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

fn load_provider_status(
    conn: &rusqlite::Connection,
    provider: &str,
) -> Result<Option<ProviderStatus>, JournalError> {
    let row = conn
        .query_row(
            "SELECT provider, status, reason, rate_limit_reset_at, updated_at
             FROM journal_provider_state
             WHERE provider = ?1",
            params![provider],
            |row| {
                let status_str: String = row.get(1)?;
                let reset_str: Option<String> = row.get(3)?;
                let updated_str: String = row.get(4)?;
                let health = match status_str.as_str() {
                    "ok" => ProviderHealth::Ok,
                    "rate_limited" => ProviderHealth::RateLimited,
                    "suspended" => ProviderHealth::Suspended,
                    _ => ProviderHealth::Suspended,
                };
                Ok(ProviderStatus {
                    provider: row.get(0)?,
                    health,
                    reason: row.get(2)?,
                    rate_limit_reset_at: reset_str.as_deref().map(parse_rfc3339),
                    updated_at: parse_rfc3339(&updated_str),
                })
            },
        )
        .optional()?;
    Ok(row)
}

fn load_service_meta(conn: &mut rusqlite::Connection) -> Result<ServiceMetaRecord, JournalError> {
    let row = conn
        .query_row(
            "SELECT workflow_digest, last_poll_at, last_candidate_error, last_refresh_error,
                    last_reload_at, last_reload_error, pending_reload_authorization, updated_at
             FROM journal_service_meta
             WHERE id = 1",
            [],
            |row| {
                let last_poll: Option<String> = row.get(1)?;
                let last_reload: Option<String> = row.get(4)?;
                let updated: Option<String> = row.get(7)?;
                Ok(ServiceMetaRecord {
                    workflow_digest: row.get(0)?,
                    last_poll_at: last_poll.as_deref().map(parse_rfc3339),
                    last_candidate_error: row.get(2)?,
                    last_refresh_error: row.get(3)?,
                    last_reload_at: last_reload.as_deref().map(parse_rfc3339),
                    last_reload_error: row.get(5)?,
                    pending_reload_authorization: row.get(6)?,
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
    })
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
