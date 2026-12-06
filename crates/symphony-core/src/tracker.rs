use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::str::FromStr;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::domain::{Issue, IssueBlocker, TaskId, TrackerId};
use crate::policy::{ProviderId, TaskCategory};

/// Owned boxed future for async trait boundaries without external proc-macro crates.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Normalized tracker lifecycle state.
///
/// Execution holds such as `HumanReview`, `Blocked`, and `BudgetExhausted` belong
/// exclusively to the runtime journal, not the tracker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum TrackerState {
    Open,
    Done,
    Canceled,
}

impl TrackerState {
    pub const fn is_active(self) -> bool {
        matches!(self, Self::Open)
    }

    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Done | Self::Canceled)
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Open => "Open",
            Self::Done => "Done",
            Self::Canceled => "Canceled",
        }
    }
}

impl fmt::Display for TrackerState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for TrackerState {
    type Err = TrackerError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "open" => Ok(Self::Open),
            "done" => Ok(Self::Done),
            "canceled" | "cancelled" => Ok(Self::Canceled),
            other => Err(TrackerError::InvalidInput {
                reason: format!(
                    "unknown tracker state `{other}`; expected Open, Done, or Canceled"
                ),
            }),
        }
    }
}

/// Dependency or blocker reference carried on a normalized tracker `Task`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DependencyRef {
    pub id: TaskId,
    pub identifier: String,
    pub state: TrackerState,
    pub title: Option<String>,
}

/// Adapter-computed dispatchability result.
///
/// The scheduler treats this as authoritative and MUST NOT re-interpret
/// `Task::dependencies` to override it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum Dispatchability {
    Eligible,
    Ineligible { reason: String },
}

impl Dispatchability {
    pub const fn is_eligible(&self) -> bool {
        matches!(self, Self::Eligible)
    }

    pub fn reason(&self) -> Option<&str> {
        match self {
            Self::Eligible => None,
            Self::Ineligible { reason } => Some(reason.as_str()),
        }
    }
}

/// One-based position within an ordered plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChainPosition {
    pub index: usize,
    pub count: usize,
    /// Set only by the DAG planner for a step with no same-plan dependency. A non-root step
    /// after the first must start from its accepted dependencies or block.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub root: bool,
}

impl ChainPosition {
    pub fn has_successor(self) -> bool {
        self.index < self.count
    }
}

/// Normalized task record crossing the tracker boundary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Task {
    pub tracker_id: TrackerId,
    pub id: TaskId,
    pub identifier: String,
    pub title: String,
    pub description: Option<String>,
    pub state: TrackerState,
    pub revision: u64,
    pub created_at: Option<DateTime<Utc>>,
    pub updated_at: Option<DateTime<Utc>>,
    /// Priority 1 (highest) through 4 (lowest), or `None` when unranked.
    pub priority: Option<u8>,
    pub labels: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<ProviderId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub category: Option<TaskCategory>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chain: Option<ChainPosition>,
    pub dependencies: Vec<DependencyRef>,
    pub dispatchability: Dispatchability,
}

impl Task {
    /// Converts this tracker task into the Milestone A prompt-rendering `Issue`.
    pub fn to_issue(&self) -> Issue {
        Issue {
            id: self.id.as_str().to_owned(),
            identifier: self.identifier.clone(),
            title: self.title.clone(),
            description: self.description.clone(),
            state: self.state.as_str().to_owned(),
            priority: self.priority,
            labels: self.labels.clone(),
            blockers: self
                .dependencies
                .iter()
                .map(|dep| IssueBlocker {
                    id: dep.id.as_str().to_owned(),
                    identifier: dep.identifier.clone(),
                    state: dep.state.as_str().to_owned(),
                    title: dep.title.clone(),
                })
                .collect(),
            created_at: self.created_at.map(|ts| ts.to_rfc3339()),
            updated_at: self.updated_at.map(|ts| ts.to_rfc3339()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum TrackerError {
    #[error("task `{task_id}` not found")]
    NotFound { task_id: String },

    #[error("idempotency key `{key}` already exists with conflicting task contents")]
    IdempotencyConflict { key: String },

    #[error("invalid priority `{priority}`: expected an integer from 1 to 4")]
    InvalidPriority { priority: u8 },

    #[error("missing dependency `{dependency_id}`")]
    MissingDependency { dependency_id: String },

    #[error("dependency cycle detected: {detail}")]
    DependencyCycle { detail: String },

    #[error("invalid state transition for task `{task_id}` from `{from}` to `{to}`: {reason}")]
    InvalidTransition {
        task_id: String,
        from: String,
        to: String,
        reason: String,
    },

    #[error("stale revision for task `{task_id}`: expected {expected}, actual {actual}")]
    StaleRevision {
        task_id: String,
        expected: u64,
        actual: u64,
    },

    #[error("invalid task input: {reason}")]
    InvalidInput { reason: String },

    #[error("tracker is ineligible for dispatch: {reason}")]
    NotDispatchable { reason: String },

    #[error("tracker unavailable: {reason}")]
    Unavailable { reason: String },

    #[error("tracker database error: {0}")]
    Db(String),
}

/// Optional transaction hook for local trackers sharing the project SQLite database.
///
/// Allows the runtime journal to revalidate local tracker revision, active state,
/// and dispatchability—or atomically commit terminal state transitions—in the exact
/// same serialized SQLite transaction as journal state updates, without coupling
/// `symphony-core` to any concrete tracker implementation.
pub trait LocalTrackerTxHook: Send + Sync {
    /// Revalidates that `task_id` is still `Open`, has `revision == expected_revision`,
    /// satisfies required labels (if provided), and is dispatchable inside the active
    /// SQLite write transaction.
    fn verify_claim_preconditions_in_tx(
        &self,
        tx: &rusqlite::Transaction<'_>,
        task_id: &TaskId,
        expected_revision: u64,
        required_labels: &[String],
    ) -> Result<(), TrackerError>;

    /// Verifies an optional `expected_revision` and bumps the local task revision
    /// inside an active SQLite transaction (used by budget extensions / operator retries).
    fn check_and_bump_revision_in_tx(
        &self,
        tx: &rusqlite::Transaction<'_>,
        task_id: &TaskId,
        expected_revision: Option<u64>,
        now: DateTime<Utc>,
    ) -> Result<u64, TrackerError>;

    /// Atomically marks the local tracker task `Canceled` inside an active SQLite transaction.
    /// Idempotent when already `Canceled`; fails on `Done`.
    fn mark_canceled_in_tx(
        &self,
        tx: &rusqlite::Transaction<'_>,
        task_id: &TaskId,
        now: DateTime<Utc>,
    ) -> Result<u64, TrackerError>;

    /// Atomically marks the local tracker task `Done` inside an active SQLite transaction.
    /// Verifies `expected_revision` if provided and rejects non-`Open` states.
    fn mark_done_in_tx(
        &self,
        tx: &rusqlite::Transaction<'_>,
        task_id: &TaskId,
        expected_revision: Option<u64>,
        now: DateTime<Utc>,
    ) -> Result<u64, TrackerError>;

    /// Atomically clears a pending interaction-setup hold on the local tracker task inside
    /// the same SQLite transaction as `initialize_task_interaction`.
    ///
    /// Returns `Ok(true)` when the task was `Open` with `setup_pending` active and the hold
    /// was cleared in `tx`, or `Ok(false)` when the hold was already released (or the task is
    /// no longer `Open`).
    fn release_setup_hold_in_tx(
        &self,
        _tx: &rusqlite::Transaction<'_>,
        _task_id: &TaskId,
        _now: DateTime<Utc>,
    ) -> Result<bool, TrackerError> {
        Ok(true)
    }
}

/// Core read contract implemented by all Symphony tracker adapters.
pub trait Tracker: Send + Sync {
    fn tracker_id(&self) -> &TrackerId;

    /// Discover active candidates or terminal issues matching `states`.
    /// Must return complete results, including an empty vector when none match.
    fn by_states<'a>(
        &'a self,
        states: &'a [TrackerState],
    ) -> BoxFuture<'a, Result<Vec<Task>, TrackerError>>;

    /// Refresh a bounded batch of tasks by immutable `TaskId`.
    /// Omission on success means the task is missing; an error makes no statement about membership.
    fn by_ids<'a>(&'a self, ids: &'a [TaskId]) -> BoxFuture<'a, Result<Vec<Task>, TrackerError>>;

    /// Done worktrees still needed by an unfinished plan.
    fn retained_plan_worktrees(
        &self,
    ) -> BoxFuture<'_, Result<std::collections::HashSet<TaskId>, TrackerError>> {
        Box::pin(async { Ok(Default::default()) })
    }

    /// Resolves a plan step's direct dependencies that belong to the same plan (same
    /// `plan_split` base key, count, and digest, earlier index), ordered by plan index.
    /// Dependencies outside the plan gate eligibility only and never supply a base commit.
    fn plan_dependencies<'a>(
        &'a self,
        _task_id: &'a TaskId,
    ) -> BoxFuture<'a, Result<Vec<TaskId>, TrackerError>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    /// Optional local SQLite transaction hook when the tracker shares `ProjectDb`.
    fn local_tx_hook(&self) -> Option<Arc<dyn LocalTrackerTxHook>> {
        None
    }
}
