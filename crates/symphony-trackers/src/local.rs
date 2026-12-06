use std::collections::{BTreeSet, HashSet, VecDeque};
use std::str::FromStr;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use symphony_core::{
    BoxFuture, DbError, DependencyRef, Dispatchability, ExecutionMode, LocalTrackerTxHook,
    ProjectDb, ProviderId, Task, TaskCategory, TaskId, TaskOwner, Tracker, TrackerError, TrackerId,
    TrackerState,
};
use uuid::Uuid;

pub const LOCAL_TRACKER_ID: &str = "local";
/// Adapter-owned ineligibility reason for tasks awaiting review before dispatch.
pub const DRAFT_INELIGIBLE_REASON: &str = "draft: awaiting review";
/// Adapter-owned ineligibility reason for tasks awaiting interaction setup completion.
pub const SETUP_PENDING_INELIGIBLE_REASON: &str =
    "setup pending: awaiting interaction initialization";
const LOCAL_TRACKER_SCHEMA_COMPONENT: &str = "local_tracker";
const LOCAL_TRACKER_SCHEMA_VERSION: i64 = 3;

/// Interaction setup options captured at task creation for idempotent keyed replays
/// and setup-hold recovery.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskInteractionOptions {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<ExecutionMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<TaskOwner>,
    /// Canonical resolved parent task ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_task_id: Option<TaskId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_key: Option<String>,
}

impl TaskInteractionOptions {
    pub fn is_empty(&self) -> bool {
        self.mode.is_none()
            && self.owner.is_none()
            && self.parent_task_id.is_none()
            && self.workspace_key.is_none()
    }
}

/// Ownership metadata persisted in `local_tasks.control_json` for subtasks created by
/// keyed `symphony run --plan` splitting (`--id <base>` -> `<base>-1`, `<base>-2`, ...).
///
/// Prevents derived keys from adopting unrelated standalone tasks on replay and enables
/// pre-flight detection of edited-plan replays before any subtask is created or replayed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanSplitOwnership {
    pub base_key: String,
    pub index: usize,
    pub count: usize,
    pub plan_digest: String,
    /// Persisted at split creation; `true` only for DAG-planner steps without same-plan
    /// dependencies. Linear `--plan` splits leave it `false`, so a later step whose
    /// predecessor link is missing fails closed instead of using the workflow base.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub root: bool,
}

/// What a keyed `run "<idea>" --id <key>` already created: the single task `<key>`, or the
/// plan-split tasks owned by base `<key>` in plan order. A replay uses it to skip re-planning.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum KeyedRunLookup {
    Missing,
    Single,
    Plan { tasks: Vec<Task> },
}

/// Conflict discovered during keyed `run --plan` pre-flight validation before any subtask
/// is created or replayed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanSplitConflict {
    pub key: String,
    pub task_id: TaskId,
    pub identifier: String,
    pub message: String,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum DraftState {
    #[default]
    None,
    Draft,
    Started,
}

impl DraftState {
    fn is_none(&self) -> bool {
        matches!(self, Self::None)
    }

    fn originated_as_draft(self) -> bool {
        matches!(self, Self::Draft | Self::Started)
    }
}

/// Tracker-owned control state persisted in `local_tasks.control_json` rather than
/// `labels_json`, keeping user labels opaque and preserving creation-time options for replays.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
struct LocalTaskControl {
    #[serde(default, skip_serializing_if = "DraftState::is_none")]
    draft_state: DraftState,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    setup_pending: bool,
    #[serde(default, skip_serializing_if = "TaskInteractionOptions::is_empty")]
    interaction: TaskInteractionOptions,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    plan_split: Option<PlanSplitOwnership>,
}

fn parse_control_json(raw: Option<&str>) -> Result<LocalTaskControl, TrackerError> {
    match raw {
        Some(text) if !text.trim().is_empty() => {
            serde_json::from_str(text).map_err(|e| TrackerError::Db(e.to_string()))
        }
        _ => Ok(LocalTaskControl::default()),
    }
}

/// Serializes explicit `control_json` (including `"{}"` when empty) so V3 rows are always
/// distinguishable from pre-V3 rows where `control_json` is `NULL`.
fn encode_control_json(control: &LocalTaskControl) -> Result<String, TrackerError> {
    serde_json::to_string(control).map_err(|e| TrackerError::Db(e.to_string()))
}

/// Input payload for creating a task in `LocalTracker`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateTaskInput {
    /// Optional caller-supplied idempotency key (`symphony task add --id KEY`).
    pub idempotency_key: Option<String>,
    pub title: String,
    pub description: Option<String>,
    /// Priority 1 (highest) through 4 (lowest), or `None` when unranked.
    pub priority: Option<u8>,
    pub labels: Vec<String>,
    /// Optional explicit provider selection (`--provider`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<ProviderId>,
    /// Optional task category for category-based routing (`--category`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub category: Option<TaskCategory>,
    /// Dependency task references (immutable ID, display identifier, or idempotency key).
    pub dependencies: Vec<String>,
    /// Optional creation timestamp (defaults to `Utc::now()`).
    pub created_at: Option<DateTime<Utc>>,
}

/// Outcome of `LocalTracker::add_task`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateTaskOutcome {
    pub task: Task,
    /// `true` when an identical replay of an existing `idempotency_key` returned the original task.
    pub replayed: bool,
    /// `true` when the stored task currently holds a setup-pending hold awaiting interaction setup.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub setup_pending: bool,
    /// Persisted creation-time interaction options for completing setup with the original settings.
    #[serde(default, skip_serializing_if = "TaskInteractionOptions::is_empty")]
    pub interaction: TaskInteractionOptions,
}

/// Partial update payload for editing an `Open`, unclaimed local task (`symphony task edit`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EditTaskInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Priority 1 (highest) through 4 (lowest).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub priority: Option<u8>,
    /// Replaces user-supplied labels while preserving internal tracker labels (e.g. draft state).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub labels: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<ProviderId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub category: Option<TaskCategory>,
    /// Optional optimistic concurrency revision check.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_revision: Option<u64>,
}

/// SQLite-backed Phase 1 local tracker adapter sharing `ProjectDb` with the runtime journal
/// via separate local tracker tables.
#[derive(Debug, Clone)]
pub struct LocalTracker {
    db: ProjectDb,
    tracker_id: TrackerId,
}

impl LocalTracker {
    pub fn default_tracker_id() -> TrackerId {
        TrackerId::new(LOCAL_TRACKER_ID).expect("local tracker id is non-empty")
    }

    /// Opens or migrates the local tracker tables inside `db`.
    pub fn new(db: ProjectDb) -> Result<Self, TrackerError> {
        db.ensure_component_schema(
            LOCAL_TRACKER_SCHEMA_COMPONENT,
            LOCAL_TRACKER_SCHEMA_VERSION,
            |tx, current| {
                if current < 1 {
                    tx.execute_batch(LOCAL_TRACKER_SCHEMA_V1)?;
                }
                if current < 2 {
                    add_column_if_missing(tx, "local_tasks", "provider", "TEXT")?;
                    add_column_if_missing(tx, "local_tasks", "category", "TEXT")?;
                }
                if current < 3 {
                    add_column_if_missing(tx, "local_tasks", "control_json", "TEXT")?;
                }
                Ok(())
            },
        )
        .map_err(map_db_err)?;
        Ok(Self {
            db,
            tracker_id: Self::default_tracker_id(),
        })
    }

    /// Wraps a read-only database handle without running migrations (for offline reads).
    pub fn from_read_only(db: ProjectDb) -> Self {
        Self {
            db,
            tracker_id: Self::default_tracker_id(),
        }
    }

    pub fn db(&self) -> &ProjectDb {
        &self.db
    }

    /// Creates a new task or replays an identical keyed add (`--id KEY`).
    pub async fn add_task(
        &self,
        input: CreateTaskInput,
    ) -> Result<CreateTaskOutcome, TrackerError> {
        self.add_task_with_draft(input, false).await
    }

    /// Creates a new task (optionally held as a draft awaiting review) or replays an identical keyed add.
    pub async fn add_task_with_draft(
        &self,
        input: CreateTaskInput,
        draft: bool,
    ) -> Result<CreateTaskOutcome, TrackerError> {
        self.add_task_with_holds(input, draft, false).await
    }

    /// Creates a new task with optional draft and setup-pending holds, or replays an identical keyed add.
    ///
    /// When `hold_for_setup` is `true`, a newly created task records a setup-pending hold in
    /// `local_tasks.control_json` so neither polling nor in-transaction claim preconditions will
    /// dispatch it until setup commits and releases the hold.
    pub async fn add_task_with_holds(
        &self,
        input: CreateTaskInput,
        draft: bool,
        hold_for_setup: bool,
    ) -> Result<CreateTaskOutcome, TrackerError> {
        self.add_task_with_options(
            input,
            draft,
            hold_for_setup,
            TaskInteractionOptions::default(),
        )
        .await
    }

    /// Creates a new task with optional draft/setup holds and persisted creation-time interaction
    /// options, or replays an identical keyed add (returning `IdempotencyConflict` if any field
    /// or interaction option differs).
    pub async fn add_task_with_options(
        &self,
        input: CreateTaskInput,
        draft: bool,
        hold_for_setup: bool,
        interaction: TaskInteractionOptions,
    ) -> Result<CreateTaskOutcome, TrackerError> {
        self.add_task_with_split_options(input, draft, hold_for_setup, interaction, None)
            .await
    }

    /// Creates a new task with optional draft/setup holds, interaction options, and keyed
    /// plan-split ownership metadata, or replays an identical keyed add (returning
    /// `IdempotencyConflict` if any field, interaction option, or split ownership differs).
    pub async fn add_task_with_split_options(
        &self,
        input: CreateTaskInput,
        draft: bool,
        hold_for_setup: bool,
        interaction: TaskInteractionOptions,
        plan_split: Option<PlanSplitOwnership>,
    ) -> Result<CreateTaskOutcome, TrackerError> {
        let tracker_id = self.tracker_id.clone();
        self.db
            .interact(move |conn| {
                add_task_conn(
                    conn,
                    &tracker_id,
                    input,
                    draft,
                    hold_for_setup,
                    interaction,
                    plan_split,
                )
            })
            .await
            .map_err(flatten_err)
    }

    /// Synchronous variant of `add_task` for offline CLI mutations.
    pub fn add_task_blocking(
        &self,
        input: CreateTaskInput,
    ) -> Result<CreateTaskOutcome, TrackerError> {
        self.add_task_with_draft_blocking(input, false)
    }

    /// Synchronous variant of `add_task_with_draft` for offline CLI mutations.
    pub fn add_task_with_draft_blocking(
        &self,
        input: CreateTaskInput,
        draft: bool,
    ) -> Result<CreateTaskOutcome, TrackerError> {
        self.add_task_with_holds_blocking(input, draft, false)
    }

    /// Synchronous variant of `add_task_with_holds` for offline CLI mutations.
    pub fn add_task_with_holds_blocking(
        &self,
        input: CreateTaskInput,
        draft: bool,
        hold_for_setup: bool,
    ) -> Result<CreateTaskOutcome, TrackerError> {
        self.add_task_with_options_blocking(
            input,
            draft,
            hold_for_setup,
            TaskInteractionOptions::default(),
        )
    }

    /// Synchronous variant of `add_task_with_options` for offline CLI mutations.
    pub fn add_task_with_options_blocking(
        &self,
        input: CreateTaskInput,
        draft: bool,
        hold_for_setup: bool,
        interaction: TaskInteractionOptions,
    ) -> Result<CreateTaskOutcome, TrackerError> {
        self.add_task_with_split_options_blocking(input, draft, hold_for_setup, interaction, None)
    }

    /// Synchronous variant of `add_task_with_split_options` for offline CLI mutations.
    pub fn add_task_with_split_options_blocking(
        &self,
        input: CreateTaskInput,
        draft: bool,
        hold_for_setup: bool,
        interaction: TaskInteractionOptions,
        plan_split: Option<PlanSplitOwnership>,
    ) -> Result<CreateTaskOutcome, TrackerError> {
        let tracker_id = self.tracker_id.clone();
        self.db
            .interact_blocking(move |conn| {
                add_task_conn(
                    conn,
                    &tracker_id,
                    input,
                    draft,
                    hold_for_setup,
                    interaction,
                    plan_split,
                )
            })
            .map_err(flatten_err)
    }

    /// Creates all `run --plan` subtasks atomically: either every subtask (with its chain
    /// dependencies and split ownership) commits, or none does. Dependencies may reference
    /// earlier items in the batch by idempotency key.
    pub async fn add_plan_split_tasks(
        &self,
        items: Vec<(CreateTaskInput, PlanSplitOwnership)>,
        draft: bool,
        hold_for_setup: bool,
        interaction: TaskInteractionOptions,
    ) -> Result<Vec<CreateTaskOutcome>, TrackerError> {
        let tracker_id = self.tracker_id.clone();
        self.db
            .interact(move |conn| {
                add_plan_split_tasks_conn(
                    conn,
                    &tracker_id,
                    items,
                    draft,
                    hold_for_setup,
                    interaction,
                )
            })
            .await
            .map_err(flatten_err)
    }

    /// Synchronous variant of `add_plan_split_tasks` for offline CLI mutations.
    pub fn add_plan_split_tasks_blocking(
        &self,
        items: Vec<(CreateTaskInput, PlanSplitOwnership)>,
        draft: bool,
        hold_for_setup: bool,
        interaction: TaskInteractionOptions,
    ) -> Result<Vec<CreateTaskOutcome>, TrackerError> {
        let tracker_id = self.tracker_id.clone();
        self.db
            .interact_blocking(move |conn| {
                add_plan_split_tasks_conn(
                    conn,
                    &tracker_id,
                    items,
                    draft,
                    hold_for_setup,
                    interaction,
                )
            })
            .map_err(flatten_err)
    }

    /// Pre-flight check for a keyed `run --plan` split: verifies that any existing derived-key
    /// tasks (`<base>-<i>`) or subtasks owned by `<base>` match the current `count` and
    /// `plan_digest`, returning the first conflict without mutating any state.
    pub async fn find_plan_split_conflict(
        &self,
        base_key: &str,
        count: usize,
        plan_digest: &str,
    ) -> Result<Option<PlanSplitConflict>, TrackerError> {
        let base_key = base_key.to_owned();
        let plan_digest = plan_digest.to_owned();
        self.db
            .interact(move |conn| {
                find_plan_split_conflict_conn(conn, &base_key, count, &plan_digest)
            })
            .await
            .map_err(flatten_err)
    }

    /// Synchronous variant of `find_plan_split_conflict` for offline CLI validation.
    pub fn find_plan_split_conflict_blocking(
        &self,
        base_key: &str,
        count: usize,
        plan_digest: &str,
    ) -> Result<Option<PlanSplitConflict>, TrackerError> {
        let base_key = base_key.to_owned();
        let plan_digest = plan_digest.to_owned();
        self.db
            .interact_blocking(move |conn| {
                find_plan_split_conflict_conn(conn, &base_key, count, &plan_digest)
            })
            .map_err(flatten_err)
    }

    /// Looks up what a keyed `run "<idea>" --id <key>` already created (see `KeyedRunLookup`).
    pub async fn keyed_run_lookup(&self, key: &str) -> Result<KeyedRunLookup, TrackerError> {
        let key = key.to_owned();
        let tracker_id = self.tracker_id.clone();
        self.db
            .interact(move |conn| keyed_run_lookup_conn(conn, &tracker_id, &key))
            .await
            .map_err(flatten_err)
    }

    /// Synchronous variant of `keyed_run_lookup` for offline CLI runs.
    pub fn keyed_run_lookup_blocking(&self, key: &str) -> Result<KeyedRunLookup, TrackerError> {
        let key = key.to_owned();
        let tracker_id = self.tracker_id.clone();
        self.db
            .interact_blocking(move |conn| keyed_run_lookup_conn(conn, &tracker_id, &key))
            .map_err(flatten_err)
    }

    /// Returns all task IDs belonging to the same 6G plan chain as `task_id`, ordered by chain
    /// index. Returns an empty vector if `task_id` is not part of a plan chain.
    pub async fn plan_chain_task_ids(&self, task_id: &TaskId) -> Result<Vec<TaskId>, TrackerError> {
        let task_id = task_id.as_str().to_owned();
        self.db
            .interact(move |conn| plan_chain_task_ids_conn(conn, &task_id))
            .await
            .map_err(flatten_err)
    }

    /// Synchronous variant of `plan_chain_task_ids` for offline CLI reads.
    pub fn plan_chain_task_ids_blocking(
        &self,
        task_id: &TaskId,
    ) -> Result<Vec<TaskId>, TrackerError> {
        let task_id = task_id.as_str().to_owned();
        self.db
            .interact_blocking(move |conn| plan_chain_task_ids_conn(conn, &task_id))
            .map_err(flatten_err)
    }

    /// Atomically removes the setup-pending hold from a task once interaction setup completes,
    /// preserving any user labels, persisted interaction options, and independent draft hold.
    /// Idempotent if the setup hold was already released.
    pub async fn release_setup_hold(&self, task_id: &TaskId) -> Result<Task, TrackerError> {
        let tracker_id = self.tracker_id.clone();
        let task_id = task_id.clone();
        self.db
            .interact(move |conn| release_setup_hold_conn(conn, &tracker_id, &task_id))
            .await
            .map_err(flatten_err)
    }

    /// Synchronous variant of `release_setup_hold` for offline CLI mutations.
    pub fn release_setup_hold_blocking(&self, task_id: &TaskId) -> Result<Task, TrackerError> {
        let tracker_id = self.tracker_id.clone();
        let task_id = task_id.clone();
        self.db
            .interact_blocking(move |conn| release_setup_hold_conn(conn, &tracker_id, &task_id))
            .map_err(flatten_err)
    }

    /// Releases a draft task for dispatch. Idempotent if the draft was already started;
    /// refuses non-draft and terminal tasks.
    pub async fn start_draft_task(
        &self,
        task_ref: &str,
        expected_revision: Option<u64>,
    ) -> Result<Task, TrackerError> {
        let tracker_id = self.tracker_id.clone();
        let task_ref = task_ref.to_owned();
        self.db
            .interact(move |conn| {
                start_draft_task_conn(conn, &tracker_id, &task_ref, expected_revision)
            })
            .await
            .map_err(flatten_err)
    }

    /// Synchronous variant of `start_draft_task` for offline CLI mutations.
    pub fn start_draft_task_blocking(
        &self,
        task_ref: &str,
        expected_revision: Option<u64>,
    ) -> Result<Task, TrackerError> {
        let tracker_id = self.tracker_id.clone();
        let task_ref = task_ref.to_owned();
        self.db
            .interact_blocking(move |conn| {
                start_draft_task_conn(conn, &tracker_id, &task_ref, expected_revision)
            })
            .map_err(flatten_err)
    }

    /// Edits fields of an `Open` task that is not currently claimed or running, honoring
    /// optional `expected_revision` optimistic concurrency checks.
    pub async fn edit_task(
        &self,
        task_ref: &str,
        input: EditTaskInput,
    ) -> Result<Task, TrackerError> {
        let tracker_id = self.tracker_id.clone();
        let task_ref = task_ref.to_owned();
        self.db
            .interact(move |conn| edit_task_conn(conn, &tracker_id, &task_ref, input))
            .await
            .map_err(flatten_err)
    }

    /// Synchronous variant of `edit_task` for offline CLI mutations.
    pub fn edit_task_blocking(
        &self,
        task_ref: &str,
        input: EditTaskInput,
    ) -> Result<Task, TrackerError> {
        let tracker_id = self.tracker_id.clone();
        let task_ref = task_ref.to_owned();
        self.db
            .interact_blocking(move |conn| edit_task_conn(conn, &tracker_id, &task_ref, input))
            .map_err(flatten_err)
    }

    /// Adds a dependency edge `task_ref -> depends_on_ref`, rejecting cycles and missing targets.
    pub async fn add_dependency(
        &self,
        task_ref: &str,
        depends_on_ref: &str,
        expected_revision: Option<u64>,
    ) -> Result<Task, TrackerError> {
        let tracker_id = self.tracker_id.clone();
        let task_ref = task_ref.to_owned();
        let depends_on_ref = depends_on_ref.to_owned();
        self.db
            .interact(move |conn| {
                add_dependency_conn(
                    conn,
                    &tracker_id,
                    &task_ref,
                    &depends_on_ref,
                    expected_revision,
                )
            })
            .await
            .map_err(flatten_err)
    }

    /// Synchronous variant of `add_dependency`.
    pub fn add_dependency_blocking(
        &self,
        task_ref: &str,
        depends_on_ref: &str,
        expected_revision: Option<u64>,
    ) -> Result<Task, TrackerError> {
        let tracker_id = self.tracker_id.clone();
        let task_ref = task_ref.to_owned();
        let depends_on_ref = depends_on_ref.to_owned();
        self.db
            .interact_blocking(move |conn| {
                add_dependency_conn(
                    conn,
                    &tracker_id,
                    &task_ref,
                    &depends_on_ref,
                    expected_revision,
                )
            })
            .map_err(flatten_err)
    }

    /// Reprioritizes an `Open` task (`priority` in `1..=4` or `None`).
    pub async fn set_priority(
        &self,
        task_ref: &str,
        priority: Option<u8>,
        expected_revision: Option<u64>,
    ) -> Result<Task, TrackerError> {
        let tracker_id = self.tracker_id.clone();
        let task_ref = task_ref.to_owned();
        self.db
            .interact(move |conn| {
                set_priority_conn(conn, &tracker_id, &task_ref, priority, expected_revision)
            })
            .await
            .map_err(flatten_err)
    }

    /// Synchronous variant of `set_priority` for offline CLI mutations.
    pub fn set_priority_blocking(
        &self,
        task_ref: &str,
        priority: Option<u8>,
        expected_revision: Option<u64>,
    ) -> Result<Task, TrackerError> {
        let tracker_id = self.tracker_id.clone();
        let task_ref = task_ref.to_owned();
        self.db
            .interact_blocking(move |conn| {
                set_priority_conn(conn, &tracker_id, &task_ref, priority, expected_revision)
            })
            .map_err(flatten_err)
    }

    /// Transitions an `Open` task directly to `Done` at the tracker layer.
    pub async fn mark_done(
        &self,
        task_ref: &str,
        expected_revision: Option<u64>,
    ) -> Result<Task, TrackerError> {
        let tracker_id = self.tracker_id.clone();
        let task_ref = task_ref.to_owned();
        self.db
            .interact(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let task_id = resolve_task_id_tx(&tx, &task_ref)?;
                mark_done_tx(&tx, &task_id, expected_revision, Utc::now())?;
                let task =
                    load_task_by_id(&tx, &tracker_id, task_id.as_str())?.ok_or_else(|| {
                        TrackerError::NotFound {
                            task_id: task_id.as_str().to_owned(),
                        }
                    })?;
                tx.commit()?;
                Ok(task)
            })
            .await
            .map_err(flatten_err)
    }

    /// Transitions an `Open` task directly to `Canceled` at the tracker layer (idempotent on `Canceled`).
    pub async fn mark_canceled(&self, task_ref: &str) -> Result<Task, TrackerError> {
        let tracker_id = self.tracker_id.clone();
        let task_ref = task_ref.to_owned();
        self.db
            .interact(move |conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let task_id = resolve_task_id_tx(&tx, &task_ref)?;
                mark_canceled_tx(&tx, &task_id, Utc::now())?;
                let task =
                    load_task_by_id(&tx, &tracker_id, task_id.as_str())?.ok_or_else(|| {
                        TrackerError::NotFound {
                            task_id: task_id.as_str().to_owned(),
                        }
                    })?;
                tx.commit()?;
                Ok(task)
            })
            .await
            .map_err(flatten_err)
    }

    /// Resolves an immutable task ID from an ID, display identifier (`SYM-1`), or idempotency key.
    pub async fn resolve_task_id(&self, reference: &str) -> Result<TaskId, TrackerError> {
        let reference = reference.to_owned();
        self.db
            .interact(move |conn| resolve_task_id_conn(conn, &reference))
            .await
            .map_err(flatten_err)
    }

    /// Synchronous variant of `resolve_task_id`.
    pub fn resolve_task_id_blocking(&self, reference: &str) -> Result<TaskId, TrackerError> {
        let reference = reference.to_owned();
        self.db
            .interact_blocking(move |conn| resolve_task_id_conn(conn, &reference))
            .map_err(flatten_err)
    }

    /// Fetches one task by ID, display identifier, or idempotency key.
    pub async fn get_task(&self, reference: &str) -> Result<Task, TrackerError> {
        let tracker_id = self.tracker_id.clone();
        let reference = reference.to_owned();
        self.db
            .interact(move |conn| -> Result<Task, InternalError> {
                let task_id = resolve_task_id_conn(conn, &reference)?;
                load_task_by_id(conn, &tracker_id, task_id.as_str())?
                    .ok_or_else(|| TrackerError::NotFound { task_id: reference }.into())
            })
            .await
            .map_err(flatten_err)
    }

    /// Synchronous variant of `get_task` for offline CLI reads.
    pub fn get_task_blocking(&self, reference: &str) -> Result<Task, TrackerError> {
        let tracker_id = self.tracker_id.clone();
        let reference = reference.to_owned();
        self.db
            .interact_blocking(move |conn| -> Result<Task, InternalError> {
                let task_id = resolve_task_id_conn(conn, &reference)?;
                load_task_by_id(conn, &tracker_id, task_id.as_str())?
                    .ok_or_else(|| TrackerError::NotFound { task_id: reference }.into())
            })
            .map_err(flatten_err)
    }

    /// Synchronous state listing for offline CLI `task list`.
    pub fn by_states_blocking(&self, states: &[TrackerState]) -> Result<Vec<Task>, TrackerError> {
        let tracker_id = self.tracker_id.clone();
        let states = states.to_vec();
        self.db
            .interact_blocking(move |conn| list_by_states_conn(conn, &tracker_id, &states))
            .map_err(flatten_err)
    }

    /// Lists all tasks regardless of state (blocking, for offline `task list`).
    pub fn list_all_blocking(&self) -> Result<Vec<Task>, TrackerError> {
        self.by_states_blocking(&[
            TrackerState::Open,
            TrackerState::Done,
            TrackerState::Canceled,
        ])
    }

    /// Lists all tasks regardless of state (async).
    pub async fn list_all(&self) -> Result<Vec<Task>, TrackerError> {
        self.by_states(&[
            TrackerState::Open,
            TrackerState::Done,
            TrackerState::Canceled,
        ])
        .await
    }
}

impl Tracker for LocalTracker {
    fn tracker_id(&self) -> &TrackerId {
        &self.tracker_id
    }

    fn by_states<'a>(
        &'a self,
        states: &'a [TrackerState],
    ) -> BoxFuture<'a, Result<Vec<Task>, TrackerError>> {
        let tracker_id = self.tracker_id.clone();
        let states = states.to_vec();
        let db = self.db.clone();
        Box::pin(async move {
            db.interact(move |conn| list_by_states_conn(conn, &tracker_id, &states))
                .await
                .map_err(flatten_err)
        })
    }

    fn by_ids<'a>(&'a self, ids: &'a [TaskId]) -> BoxFuture<'a, Result<Vec<Task>, TrackerError>> {
        let tracker_id = self.tracker_id.clone();
        let ids: Vec<String> = ids.iter().map(|id| id.as_str().to_owned()).collect();
        let db = self.db.clone();
        Box::pin(async move {
            db.interact(move |conn| list_by_ids_conn(conn, &tracker_id, &ids))
                .await
                .map_err(flatten_err)
        })
    }

    fn retained_plan_worktrees(&self) -> BoxFuture<'_, Result<HashSet<TaskId>, TrackerError>> {
        Box::pin(async {
            self.db.interact(|conn| {
                // An incomplete submission may not have a final row yet. Retain its
                // predecessors too, so a keyed replay can finish submitting the plan.
                let mut query = conn.prepare(
                    "WITH members AS (
                         SELECT id, state, json_extract(control_json, '$.plan_split.base_key') AS plan,
                                json_extract(control_json, '$.plan_split.index') AS idx,
                                json_extract(control_json, '$.plan_split.count') AS total
                         FROM local_tasks WHERE json_extract(control_json, '$.plan_split') IS NOT NULL
                     )
                     SELECT id FROM members WHERE state = 'Done' AND idx < total
                     AND plan NOT IN (SELECT plan FROM members WHERE state = 'Canceled'
                                      OR (idx = total AND state = 'Done'))"
                )?;
                let ids = query.query_map([], |r| r.get::<_, String>(0))?;
                let mut retained = HashSet::new();
                for id in ids {
                    retained.insert(TaskId::new(id?).ok_or_else(|| TrackerError::Db("empty plan task id".to_owned()))?);
                }
                Ok(retained)
            }).await.map_err(flatten_err)
        })
    }

    fn plan_dependencies<'a>(
        &'a self,
        task_id: &'a TaskId,
    ) -> BoxFuture<'a, Result<Vec<TaskId>, TrackerError>> {
        let task_id_str = task_id.as_str().to_owned();
        let db = self.db.clone();
        Box::pin(async move {
            db.interact(move |conn| -> Result<Vec<TaskId>, InternalError> {
                let raw_control: Option<Option<String>> = conn
                    .query_row(
                        "SELECT control_json FROM local_tasks WHERE id = ?1",
                        params![task_id_str],
                        |row| row.get(0),
                    )
                    .optional()?;
                let Some(control_opt) = raw_control else {
                    return Ok(Vec::new());
                };
                let control =
                    parse_control_json(control_opt.as_deref()).map_err(InternalError::Tracker)?;
                let Some(owner) = control.plan_split else {
                    return Ok(Vec::new());
                };
                let mut stmt = conn.prepare(
                    "SELECT t.id, t.control_json
                     FROM local_task_dependencies d
                     JOIN local_tasks t ON t.id = d.depends_on_id
                     WHERE d.task_id = ?1",
                )?;
                let rows = stmt.query_map(params![task_id_str], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?))
                })?;
                let mut members = Vec::new();
                for row in rows {
                    let (candidate_id, candidate_control_raw) = row?;
                    let candidate_control = parse_control_json(candidate_control_raw.as_deref())
                        .map_err(InternalError::Tracker)?;
                    // Ownership must match exactly: a task from another plan, or an edited
                    // replay of this one, never supplies a base commit.
                    let Some(index) = candidate_control.plan_split.as_ref().and_then(|p| {
                        (p.base_key == owner.base_key
                            && p.count == owner.count
                            && p.plan_digest == owner.plan_digest
                            && p.index < owner.index)
                            .then_some(p.index)
                    }) else {
                        continue;
                    };
                    let id = TaskId::new(candidate_id).ok_or_else(|| {
                        InternalError::Tracker(TrackerError::Db(
                            "empty plan dependency task id".to_owned(),
                        ))
                    })?;
                    members.push((index, id));
                }
                members.sort_by_key(|(index, _)| *index);
                Ok(members.into_iter().map(|(_, id)| id).collect())
            })
            .await
            .map_err(flatten_err)
        })
    }

    fn local_tx_hook(&self) -> Option<Arc<dyn LocalTrackerTxHook>> {
        Some(Arc::new(LocalTrackerHook {
            tracker_id: self.tracker_id.clone(),
        }))
    }
}

/// Shared SQLite transaction hook allowing `Journal` to revalidate local tracker
/// revisions/dispatchability and finalize terminal states atomically in one transaction.
#[derive(Debug, Clone)]
pub struct LocalTrackerHook {
    tracker_id: TrackerId,
}

impl LocalTrackerHook {
    pub fn new(tracker_id: TrackerId) -> Self {
        Self { tracker_id }
    }
}

impl LocalTrackerTxHook for LocalTrackerHook {
    fn verify_claim_preconditions_in_tx(
        &self,
        tx: &Transaction<'_>,
        task_id: &TaskId,
        expected_revision: u64,
        required_labels: &[String],
    ) -> Result<(), TrackerError> {
        let Some(task) =
            load_task_by_id(tx, &self.tracker_id, task_id.as_str()).map_err(flatten_err)?
        else {
            return Err(TrackerError::NotFound {
                task_id: task_id.as_str().to_owned(),
            });
        };
        if task.state != TrackerState::Open {
            return Err(TrackerError::InvalidTransition {
                task_id: task_id.as_str().to_owned(),
                from: task.state.to_string(),
                to: "Preparing".to_owned(),
                reason: "task is no longer Open in local tracker".to_owned(),
            });
        }
        if task.revision != expected_revision {
            return Err(TrackerError::StaleRevision {
                task_id: task_id.as_str().to_owned(),
                expected: expected_revision,
                actual: task.revision,
            });
        }
        if !required_labels
            .iter()
            .all(|req| task.labels.iter().any(|lbl| lbl == req))
        {
            return Err(TrackerError::NotDispatchable {
                reason: format!("missing required labels: {required_labels:?}"),
            });
        }
        if let Dispatchability::Ineligible { reason } = task.dispatchability {
            return Err(TrackerError::NotDispatchable { reason });
        }
        Ok(())
    }

    fn check_and_bump_revision_in_tx(
        &self,
        tx: &Transaction<'_>,
        task_id: &TaskId,
        expected_revision: Option<u64>,
        now: DateTime<Utc>,
    ) -> Result<u64, TrackerError> {
        let current_rev: Option<i64> = tx
            .query_row(
                "SELECT revision FROM local_tasks WHERE id = ?1",
                params![task_id.as_str()],
                |row| row.get(0),
            )
            .optional()
            .map_err(|e| TrackerError::Db(e.to_string()))?;
        let Some(current_rev) = current_rev.map(|r| r as u64) else {
            return Err(TrackerError::NotFound {
                task_id: task_id.as_str().to_owned(),
            });
        };
        if let Some(exp) = expected_revision
            && current_rev != exp
        {
            return Err(TrackerError::StaleRevision {
                task_id: task_id.as_str().to_owned(),
                expected: exp,
                actual: current_rev,
            });
        }
        let next_rev = current_rev.saturating_add(1);
        tx.execute(
            "UPDATE local_tasks SET revision = ?2, updated_at = ?3 WHERE id = ?1",
            params![task_id.as_str(), next_rev as i64, now.to_rfc3339()],
        )
        .map_err(|e| TrackerError::Db(e.to_string()))?;
        Ok(next_rev)
    }

    fn mark_canceled_in_tx(
        &self,
        tx: &Transaction<'_>,
        task_id: &TaskId,
        now: DateTime<Utc>,
    ) -> Result<u64, TrackerError> {
        mark_canceled_tx(tx, task_id, now).map_err(flatten_err)
    }

    fn mark_done_in_tx(
        &self,
        tx: &Transaction<'_>,
        task_id: &TaskId,
        expected_revision: Option<u64>,
        now: DateTime<Utc>,
    ) -> Result<u64, TrackerError> {
        mark_done_tx(tx, task_id, expected_revision, now).map_err(flatten_err)
    }

    fn release_setup_hold_in_tx(
        &self,
        tx: &Transaction<'_>,
        task_id: &TaskId,
        now: DateTime<Utc>,
    ) -> Result<bool, TrackerError> {
        release_setup_hold_tx(tx, task_id, now).map_err(flatten_err)
    }
}

/// Computes adapter-authoritative dispatchability for a local task.
///
/// Dependencies are satisfied ONLY when every predecessor is `Done`.
/// Both `Open` and `Canceled` predecessors leave the dependent ineligible
/// with a clear displayable reason.
pub fn compute_local_dispatchability(
    state: TrackerState,
    dependencies: &[DependencyRef],
) -> Dispatchability {
    compute_local_dispatchability_with_holds(state, dependencies, false, false)
}

fn compute_local_dispatchability_with_holds(
    state: TrackerState,
    dependencies: &[DependencyRef],
    is_draft: bool,
    is_setup_pending: bool,
) -> Dispatchability {
    match state {
        TrackerState::Done => Dispatchability::Ineligible {
            reason: "task is already Done".to_owned(),
        },
        TrackerState::Canceled => Dispatchability::Ineligible {
            reason: "task is Canceled".to_owned(),
        },
        TrackerState::Open => {
            if is_setup_pending {
                return Dispatchability::Ineligible {
                    reason: SETUP_PENDING_INELIGIBLE_REASON.to_owned(),
                };
            }
            if is_draft {
                return Dispatchability::Ineligible {
                    reason: DRAFT_INELIGIBLE_REASON.to_owned(),
                };
            }
            let canceled: Vec<String> = dependencies
                .iter()
                .filter(|d| d.state == TrackerState::Canceled)
                .map(|d| format!("{} ({})", d.identifier, d.id))
                .collect();
            if !canceled.is_empty() {
                return Dispatchability::Ineligible {
                    reason: format!("predecessor canceled: {}", canceled.join(", ")),
                };
            }
            let incomplete: Vec<String> = dependencies
                .iter()
                .filter(|d| d.state != TrackerState::Done)
                .map(|d| format!("{} ({}: {})", d.identifier, d.id, d.state))
                .collect();
            if !incomplete.is_empty() {
                return Dispatchability::Ineligible {
                    reason: format!(
                        "waiting on incomplete dependencies: {}",
                        incomplete.join(", ")
                    ),
                };
            }
            Dispatchability::Eligible
        }
    }
}

#[derive(Debug)]
enum InternalError {
    Tracker(TrackerError),
    Db(DbError),
    Sqlite(rusqlite::Error),
}

impl From<DbError> for InternalError {
    fn from(value: DbError) -> Self {
        Self::Db(value)
    }
}

impl From<rusqlite::Error> for InternalError {
    fn from(value: rusqlite::Error) -> Self {
        Self::Sqlite(value)
    }
}

impl From<TrackerError> for InternalError {
    fn from(value: TrackerError) -> Self {
        Self::Tracker(value)
    }
}

fn flatten_err(err: InternalError) -> TrackerError {
    match err {
        InternalError::Tracker(e) => e,
        InternalError::Db(e) => map_db_err(e),
        InternalError::Sqlite(e) => TrackerError::Db(e.to_string()),
    }
}

fn map_db_err(err: DbError) -> TrackerError {
    TrackerError::Db(err.to_string())
}

fn validate_priority(priority: Option<u8>) -> Result<(), TrackerError> {
    if let Some(p) = priority
        && !(1..=4).contains(&p)
    {
        return Err(TrackerError::InvalidPriority { priority: p });
    }
    Ok(())
}

fn normalize_user_labels(labels: Vec<String>) -> Result<Vec<String>, TrackerError> {
    let mut set = BTreeSet::new();
    for raw in labels {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(TrackerError::InvalidInput {
                reason: "labels must not be empty".to_owned(),
            });
        }
        set.insert(trimmed.to_owned());
    }
    Ok(set.into_iter().collect())
}

fn validate_idempotency_key(key: &str) -> Result<String, TrackerError> {
    let trimmed = key.trim();
    if trimmed.is_empty()
        || trimmed
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || c == '/' || c == '\\')
    {
        return Err(TrackerError::InvalidInput {
            reason: format!(
                "invalid idempotency key `{key}`: must be non-empty without whitespace, control characters, or path separators"
            ),
        });
    }
    Ok(trimmed.to_owned())
}

fn validate_plan_split_ownership(
    owner: PlanSplitOwnership,
    idempotency_key: Option<&str>,
) -> Result<PlanSplitOwnership, TrackerError> {
    let base_key = validate_idempotency_key(&owner.base_key)?;
    if owner.count < 2 {
        return Err(TrackerError::InvalidInput {
            reason: format!("plan split count must be at least 2, got {}", owner.count),
        });
    }
    if owner.index == 0 || owner.index > owner.count {
        return Err(TrackerError::InvalidInput {
            reason: format!(
                "plan split index {} out of range 1..={}",
                owner.index, owner.count
            ),
        });
    }
    let plan_digest = owner.plan_digest.trim().to_owned();
    if plan_digest.is_empty() {
        return Err(TrackerError::InvalidInput {
            reason: "plan split digest must not be empty".to_owned(),
        });
    }
    let expected_key = format!("{base_key}-{}", owner.index);
    if idempotency_key != Some(expected_key.as_str()) {
        return Err(TrackerError::InvalidInput {
            reason: format!(
                "plan split ownership for `{base_key}` index {} requires idempotency key `{expected_key}`",
                owner.index
            ),
        });
    }
    Ok(PlanSplitOwnership {
        base_key,
        index: owner.index,
        count: owner.count,
        plan_digest,
        root: owner.root,
    })
}

fn parse_derived_split_index(base_key: &str, key: &str) -> Option<usize> {
    let suffix = key.strip_prefix(base_key)?.strip_prefix('-')?;
    let idx: usize = suffix.parse().ok()?;
    if idx >= 1 && format!("{base_key}-{idx}") == key {
        Some(idx)
    } else {
        None
    }
}

fn keyed_run_lookup_conn(
    conn: &Connection,
    tracker_id: &TrackerId,
    key: &str,
) -> Result<KeyedRunLookup, InternalError> {
    let key = validate_idempotency_key(key)?;
    let exact: Option<String> = conn
        .query_row(
            "SELECT id FROM local_tasks WHERE idempotency_key = ?1",
            params![key],
            |row| row.get(0),
        )
        .optional()?;
    if exact.is_some() {
        return Ok(KeyedRunLookup::Single);
    }
    let mut stmt = conn.prepare(
        "SELECT id, control_json
         FROM local_tasks
         WHERE json_extract(control_json, '$.plan_split.base_key') = ?1",
    )?;
    let rows = stmt.query_map(params![key], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?))
    })?;
    let mut members = Vec::new();
    for row in rows {
        let (id, control_raw) = row?;
        let control = parse_control_json(control_raw.as_deref()).map_err(InternalError::Tracker)?;
        if let Some(owner) = control.plan_split.filter(|p| p.base_key == key) {
            members.push((owner.index, id));
        }
    }
    if members.is_empty() {
        return Ok(KeyedRunLookup::Missing);
    }
    members.sort();
    let mut tasks = Vec::with_capacity(members.len());
    for (_, id) in members {
        let task = load_task_by_id(conn, tracker_id, &id)?
            .ok_or_else(|| TrackerError::Db(format!("plan task `{id}` vanished during lookup")))?;
        tasks.push(task);
    }
    Ok(KeyedRunLookup::Plan { tasks })
}

fn plan_chain_task_ids_conn(
    conn: &rusqlite::Connection,
    task_id: &str,
) -> Result<Vec<TaskId>, InternalError> {
    let raw_control: Option<Option<String>> = conn
        .query_row(
            "SELECT control_json FROM local_tasks WHERE id = ?1",
            params![task_id],
            |row| row.get(0),
        )
        .optional()?;
    let Some(control_opt) = raw_control else {
        return Ok(Vec::new());
    };
    let control = parse_control_json(control_opt.as_deref()).map_err(InternalError::Tracker)?;
    let Some(owner) = control.plan_split else {
        return Ok(Vec::new());
    };
    let mut stmt = conn.prepare(
        "SELECT id, control_json
         FROM local_tasks
         WHERE json_extract(control_json, '$.plan_split.base_key') = ?1",
    )?;
    let rows = stmt.query_map(params![owner.base_key], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?))
    })?;
    let mut members: Vec<(usize, TaskId)> = Vec::new();
    for row in rows {
        let (candidate_id, candidate_control_raw) = row?;
        let candidate_control =
            parse_control_json(candidate_control_raw.as_deref()).map_err(InternalError::Tracker)?;
        if let Some(p) = candidate_control.plan_split
            && p.base_key == owner.base_key
            && p.count == owner.count
            && p.plan_digest == owner.plan_digest
        {
            let id = TaskId::new(candidate_id).ok_or_else(|| {
                InternalError::Tracker(TrackerError::Db("empty plan task id".to_owned()))
            })?;
            members.push((p.index, id));
        }
    }
    members.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    Ok(members.into_iter().map(|(_, id)| id).collect())
}

fn find_plan_split_conflict_conn(
    conn: &Connection,
    base_key: &str,
    count: usize,
    plan_digest: &str,
) -> Result<Option<PlanSplitConflict>, InternalError> {
    let base_key = validate_idempotency_key(base_key)?;
    if count < 2 {
        return Err(TrackerError::InvalidInput {
            reason: format!("plan split count must be at least 2, got {count}"),
        }
        .into());
    }
    let plan_digest = plan_digest.trim();
    if plan_digest.is_empty() {
        return Err(TrackerError::InvalidInput {
            reason: "plan split digest must not be empty".to_owned(),
        }
        .into());
    }

    let prefix = format!("{base_key}-");
    let mut stmt = conn.prepare(
        "SELECT id, identifier, idempotency_key, control_json
         FROM local_tasks
         WHERE idempotency_key IS NOT NULL
           AND substr(idempotency_key, 1, length(?1)) = ?1",
    )?;
    let rows = stmt.query_map(params![prefix], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, Option<String>>(3)?,
        ))
    })?;

    let mut candidates = Vec::new();
    for row in rows {
        candidates.push(row?);
    }
    // Sort by numeric derived index first so `<base>-1` is checked before `<base>-2` / `<base>-10`.
    candidates.sort_by(|a, b| {
        let ia = parse_derived_split_index(&base_key, &a.2).unwrap_or(usize::MAX);
        let ib = parse_derived_split_index(&base_key, &b.2).unwrap_or(usize::MAX);
        ia.cmp(&ib).then_with(|| a.2.cmp(&b.2))
    });

    for (id_str, identifier, key, control_json) in candidates {
        let control = parse_control_json(control_json.as_deref())?;
        let derived_idx = parse_derived_split_index(&base_key, &key);
        let task_id = TaskId::new(id_str)
            .ok_or_else(|| TrackerError::Db("invalid task id in local_tasks".to_owned()))?;

        if let Some(owner) = control.plan_split {
            if owner.base_key == base_key {
                if owner.count != count {
                    return Ok(Some(PlanSplitConflict {
                        message: format!(
                            "idempotency conflict for split plan `{base_key}`: existing subtask `{key}` ({identifier}) belongs to a {}-section plan, but current plan has {count} sections; refusing to replay edited plan",
                            owner.count
                        ),
                        key,
                        task_id,
                        identifier,
                    }));
                }
                if owner.plan_digest != plan_digest {
                    return Ok(Some(PlanSplitConflict {
                        message: format!(
                            "idempotency conflict for split plan `{base_key}`: existing subtask `{key}` ({identifier}) belongs to a different {count}-section plan (plan digest mismatch); refusing to replay edited plan"
                        ),
                        key,
                        task_id,
                        identifier,
                    }));
                }
                if derived_idx != Some(owner.index) || owner.index == 0 || owner.index > count {
                    return Ok(Some(PlanSplitConflict {
                        message: format!(
                            "idempotency conflict for split plan `{base_key}`: existing subtask `{key}` ({identifier}) has mismatched split index {}",
                            owner.index
                        ),
                        key,
                        task_id,
                        identifier,
                    }));
                }
                continue;
            }
            if derived_idx.is_some_and(|idx| (1..=count).contains(&idx)) {
                return Ok(Some(PlanSplitConflict {
                    message: format!(
                        "idempotency key `{key}` ({identifier}) already exists under a different split plan `{}`",
                        owner.base_key
                    ),
                    key,
                    task_id,
                    identifier,
                }));
            }
        } else if derived_idx.is_some_and(|idx| (1..=count).contains(&idx)) {
            return Ok(Some(PlanSplitConflict {
                message: format!(
                    "idempotency key `{key}` ({identifier}) already exists without split ownership for `{base_key}`"
                ),
                key,
                task_id,
                identifier,
            }));
        }
    }

    Ok(None)
}

fn add_task_conn(
    conn: &mut Connection,
    tracker_id: &TrackerId,
    input: CreateTaskInput,
    draft: bool,
    hold_for_setup: bool,
    interaction: TaskInteractionOptions,
    plan_split: Option<PlanSplitOwnership>,
) -> Result<CreateTaskOutcome, InternalError> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let outcome = add_task_tx(
        &tx,
        tracker_id,
        input,
        draft,
        hold_for_setup,
        interaction,
        plan_split,
    )?;
    tx.commit()?;
    Ok(outcome)
}

/// Creates every plan-split subtask in ONE transaction: all commit together or none do.
fn add_plan_split_tasks_conn(
    conn: &mut Connection,
    tracker_id: &TrackerId,
    items: Vec<(CreateTaskInput, PlanSplitOwnership)>,
    draft: bool,
    hold_for_setup: bool,
    interaction: TaskInteractionOptions,
) -> Result<Vec<CreateTaskOutcome>, InternalError> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let mut outcomes = Vec::with_capacity(items.len());
    for (input, plan_split) in items {
        outcomes.push(add_task_tx(
            &tx,
            tracker_id,
            input,
            draft,
            hold_for_setup,
            interaction.clone(),
            Some(plan_split),
        )?);
    }
    tx.commit()?;
    Ok(outcomes)
}

fn add_task_tx(
    tx: &Transaction<'_>,
    tracker_id: &TrackerId,
    input: CreateTaskInput,
    draft: bool,
    hold_for_setup: bool,
    interaction: TaskInteractionOptions,
    plan_split: Option<PlanSplitOwnership>,
) -> Result<CreateTaskOutcome, InternalError> {
    let title = input.title.trim().to_owned();
    if title.is_empty() {
        return Err(TrackerError::InvalidInput {
            reason: "task title must not be empty".to_owned(),
        }
        .into());
    }
    validate_priority(input.priority)?;
    let user_labels = normalize_user_labels(input.labels)?;
    let requested_labels_set: BTreeSet<String> = user_labels.iter().cloned().collect();
    // Preserve verbatim text (newlines, indentation, trailing newline) for non-blank descriptions.
    let description = input.description.filter(|d| !d.trim().is_empty());
    let idempotency_key = match input.idempotency_key {
        Some(raw) => Some(validate_idempotency_key(&raw)?),
        None => None,
    };
    let plan_split = match plan_split {
        Some(owner) => Some(validate_plan_split_ownership(
            owner,
            idempotency_key.as_deref(),
        )?),
        None => None,
    };

    // Resolve all dependencies first so replay comparison uses canonical task IDs.
    let mut resolved_deps = BTreeSet::new();
    for dep_ref in &input.dependencies {
        let dep_id =
            resolve_task_id_tx(tx, dep_ref).map_err(|_| TrackerError::MissingDependency {
                dependency_id: dep_ref.clone(),
            })?;
        resolved_deps.insert(dep_id.as_str().to_owned());
    }

    // Handle caller-supplied idempotency key (`add --id KEY` / `run --id KEY`).
    if let Some(ref key) = idempotency_key
        && let Some((existing_id, existing_control_json)) = tx
            .query_row(
                "SELECT id, control_json FROM local_tasks WHERE idempotency_key = ?1",
                params![key],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?)),
            )
            .optional()?
    {
        let existing_task = load_task_by_id(tx, tracker_id, &existing_id)?.ok_or_else(|| {
            TrackerError::Db("idempotency key pointed to missing task".to_owned())
        })?;
        let existing_dep_ids: BTreeSet<String> = existing_task
            .dependencies
            .iter()
            .map(|d| d.id.as_str().to_owned())
            .collect();
        let existing_labels_set: BTreeSet<String> = existing_task.labels.iter().cloned().collect();
        // `control_json` is NULL only on pre-V3 rows whose original interaction options were not
        // persisted; skip the interaction-option comparison for those legacy rows while keeping
        // full mismatch checks on all V3 rows (which always store explicit `control_json`).
        let has_recorded_control = existing_control_json
            .as_deref()
            .is_some_and(|text| !text.trim().is_empty());
        let existing_control = parse_control_json(existing_control_json.as_deref())?;

        if existing_task.title == title
            && existing_task.description == description
            && existing_task.priority == input.priority
            && existing_labels_set == requested_labels_set
            && existing_control.draft_state.originated_as_draft() == draft
            && existing_task.provider == input.provider
            && existing_task.category == input.category
            && existing_dep_ids == resolved_deps
            && (!has_recorded_control || existing_control.interaction == interaction)
            && existing_control.plan_split == plan_split
        {
            return Ok(CreateTaskOutcome {
                task: existing_task,
                replayed: true,
                setup_pending: existing_control.setup_pending,
                interaction: existing_control.interaction,
            });
        }
        return Err(TrackerError::IdempotencyConflict { key: key.clone() }.into());
    }

    // Allocate monotonic display identifier `SYM-N`.
    let next_num: i64 = tx
        .query_row(
            "SELECT next_number FROM local_task_seq WHERE id = 1",
            [],
            |row| row.get(0),
        )
        .optional()?
        .unwrap_or(1);
    tx.execute(
        "INSERT INTO local_task_seq (id, next_number) VALUES (1, ?1)
         ON CONFLICT(id) DO UPDATE SET next_number = excluded.next_number",
        params![next_num + 1],
    )?;

    let task_id_str = format!("task-{}", Uuid::new_v4());
    let identifier = format!("SYM-{next_num}");
    let created_at = input.created_at.unwrap_or_else(Utc::now);
    let created_str = created_at.to_rfc3339();
    let labels_json =
        serde_json::to_string(&user_labels).map_err(|e| TrackerError::Db(e.to_string()))?;
    let control = LocalTaskControl {
        draft_state: if draft {
            DraftState::Draft
        } else {
            DraftState::None
        },
        setup_pending: hold_for_setup,
        interaction,
        plan_split,
    };
    let control_json = encode_control_json(&control)?;

    tx.execute(
        "INSERT INTO local_tasks (
            id, identifier, idempotency_key, title, description, state, revision,
            priority, labels_json, provider, category, control_json, created_at, updated_at
        ) VALUES (?1, ?2, ?3, ?4, ?5, 'Open', 1, ?6, ?7, ?8, ?9, ?10, ?11, ?11)",
        params![
            task_id_str,
            identifier,
            idempotency_key,
            title,
            description,
            input.priority.map(i64::from),
            labels_json,
            input.provider.as_ref().map(ProviderId::as_str),
            input.category.as_ref().map(TaskCategory::as_str),
            control_json,
            created_str,
        ],
    )?;

    for dep_id in &resolved_deps {
        tx.execute(
            "INSERT INTO local_task_dependencies (task_id, depends_on_id) VALUES (?1, ?2)",
            params![task_id_str, dep_id],
        )?;
    }

    let task = load_task_by_id(tx, tracker_id, &task_id_str)?
        .ok_or_else(|| TrackerError::Db("newly created task missing after insert".to_owned()))?;
    Ok(CreateTaskOutcome {
        task,
        replayed: false,
        setup_pending: control.setup_pending,
        interaction: control.interaction,
    })
}

/// Atomically clears `control.setup_pending` in `local_tasks.control_json` inside an active
/// SQLite transaction. Preserves `draft_state`, persisted `interaction` options, and all labels.
///
/// Returns `Ok(true)` when the task was `Open` with `setup_pending` set and was updated in `tx`,
/// or `Ok(false)` when no pending hold remained (or the task is no longer `Open`).
fn release_setup_hold_tx(
    tx: &Transaction<'_>,
    task_id: &TaskId,
    now: DateTime<Utc>,
) -> Result<bool, InternalError> {
    let row: Option<(String, Option<String>)> = tx
        .query_row(
            "SELECT state, control_json FROM local_tasks WHERE id = ?1",
            params![task_id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let Some((state_s, control_json)) = row else {
        return Err(TrackerError::NotFound {
            task_id: task_id.as_str().to_owned(),
        }
        .into());
    };
    let state = TrackerState::from_str(&state_s)?;
    let mut control = parse_control_json(control_json.as_deref())?;
    if state != TrackerState::Open || !control.setup_pending {
        return Ok(false);
    }
    control.setup_pending = false;
    let updated_control_json = encode_control_json(&control)?;
    tx.execute(
        "UPDATE local_tasks
         SET control_json = ?2, revision = revision + 1, updated_at = ?3
         WHERE id = ?1",
        params![task_id.as_str(), updated_control_json, now.to_rfc3339()],
    )?;
    Ok(true)
}

/// Standalone transaction wrapper around `release_setup_hold_tx`.
fn release_setup_hold_conn(
    conn: &mut Connection,
    tracker_id: &TrackerId,
    task_id: &TaskId,
) -> Result<Task, InternalError> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    release_setup_hold_tx(&tx, task_id, Utc::now())?;
    let task = load_task_by_id(&tx, tracker_id, task_id.as_str())?.ok_or_else(|| {
        TrackerError::NotFound {
            task_id: task_id.as_str().to_owned(),
        }
    })?;
    tx.commit()?;
    Ok(task)
}

fn add_dependency_conn(
    conn: &mut Connection,
    tracker_id: &TrackerId,
    task_ref: &str,
    depends_on_ref: &str,
    expected_revision: Option<u64>,
) -> Result<Task, InternalError> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let task_id = resolve_task_id_tx(&tx, task_ref)?;
    let dep_id =
        resolve_task_id_tx(&tx, depends_on_ref).map_err(|_| TrackerError::MissingDependency {
            dependency_id: depends_on_ref.to_owned(),
        })?;

    if task_id == dep_id {
        return Err(TrackerError::DependencyCycle {
            detail: format!("task `{task_id}` cannot depend on itself"),
        }
        .into());
    }

    let (state_s, rev): (String, i64) = tx.query_row(
        "SELECT state, revision FROM local_tasks WHERE id = ?1",
        params![task_id.as_str()],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    let state = TrackerState::from_str(&state_s)?;
    if state != TrackerState::Open {
        return Err(TrackerError::InvalidTransition {
            task_id: task_id.as_str().to_owned(),
            from: state.to_string(),
            to: "Open".to_owned(),
            reason: "cannot modify dependencies of a terminal task".to_owned(),
        }
        .into());
    }
    if let Some(exp) = expected_revision
        && rev as u64 != exp
    {
        return Err(TrackerError::StaleRevision {
            task_id: task_id.as_str().to_owned(),
            expected: exp,
            actual: rev as u64,
        }
        .into());
    }

    // Check cycle: if `task_id` is reachable from `dep_id` via existing dependency edges,
    // adding `task_id -> dep_id` forms a cycle!
    if is_reachable_dependency(&tx, dep_id.as_str(), task_id.as_str())? {
        return Err(TrackerError::DependencyCycle {
            detail: format!("adding dependency `{task_id}` -> `{dep_id}` would create a cycle"),
        }
        .into());
    }

    let inserted = tx.execute(
        "INSERT OR IGNORE INTO local_task_dependencies (task_id, depends_on_id) VALUES (?1, ?2)",
        params![task_id.as_str(), dep_id.as_str()],
    )?;
    if inserted > 0 {
        tx.execute(
            "UPDATE local_tasks SET revision = revision + 1, updated_at = ?2 WHERE id = ?1",
            params![task_id.as_str(), Utc::now().to_rfc3339()],
        )?;
    }

    let task = load_task_by_id(&tx, tracker_id, task_id.as_str())?.ok_or_else(|| {
        TrackerError::NotFound {
            task_id: task_id.as_str().to_owned(),
        }
    })?;
    tx.commit()?;
    Ok(task)
}

fn is_reachable_dependency(
    tx: &Transaction<'_>,
    start: &str,
    target: &str,
) -> Result<bool, rusqlite::Error> {
    let mut visited = HashSet::new();
    let mut queue = VecDeque::new();
    visited.insert(start.to_owned());
    queue.push_back(start.to_owned());

    let mut stmt =
        tx.prepare("SELECT depends_on_id FROM local_task_dependencies WHERE task_id = ?1")?;

    while let Some(current) = queue.pop_front() {
        let rows = stmt.query_map(params![current], |row| row.get::<_, String>(0))?;
        for row in rows {
            let next = row?;
            if next == target {
                return Ok(true);
            }
            if visited.insert(next.clone()) {
                queue.push_back(next);
            }
        }
    }
    Ok(false)
}

fn set_priority_conn(
    conn: &mut Connection,
    tracker_id: &TrackerId,
    task_ref: &str,
    priority: Option<u8>,
    expected_revision: Option<u64>,
) -> Result<Task, InternalError> {
    validate_priority(priority)?;
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let task_id = resolve_task_id_tx(&tx, task_ref)?;

    let (state_s, rev): (String, i64) = tx.query_row(
        "SELECT state, revision FROM local_tasks WHERE id = ?1",
        params![task_id.as_str()],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    let state = TrackerState::from_str(&state_s)?;
    if state != TrackerState::Open {
        return Err(TrackerError::InvalidTransition {
            task_id: task_id.as_str().to_owned(),
            from: state.to_string(),
            to: state.to_string(),
            reason: "cannot reprioritize a terminal task".to_owned(),
        }
        .into());
    }
    if let Some(exp) = expected_revision
        && rev as u64 != exp
    {
        return Err(TrackerError::StaleRevision {
            task_id: task_id.as_str().to_owned(),
            expected: exp,
            actual: rev as u64,
        }
        .into());
    }

    tx.execute(
        "UPDATE local_tasks
         SET priority = ?2, revision = revision + 1, updated_at = ?3
         WHERE id = ?1",
        params![
            task_id.as_str(),
            priority.map(i64::from),
            Utc::now().to_rfc3339()
        ],
    )?;

    let task = load_task_by_id(&tx, tracker_id, task_id.as_str())?.ok_or_else(|| {
        TrackerError::NotFound {
            task_id: task_id.as_str().to_owned(),
        }
    })?;
    tx.commit()?;
    Ok(task)
}

/// Releases an `Open` draft task so the scheduler may dispatch it.
///
/// State invariant:
/// - Draft tasks record `DraftState::Draft` in `local_tasks.control_json`.
/// - Starting a draft atomically transitions `Draft` -> `Started` (preserving persisted
///   interaction options) and bumps `revision`.
/// - Repeating `start` on an already-started `Open` draft is an idempotent no-op.
/// - Tasks awaiting interaction setup, non-draft `Open` tasks, and terminal tasks are refused.
fn start_draft_task_conn(
    conn: &mut Connection,
    tracker_id: &TrackerId,
    task_ref: &str,
    expected_revision: Option<u64>,
) -> Result<Task, InternalError> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let task_id = resolve_task_id_tx(&tx, task_ref)?;

    let (state_s, rev, control_json): (String, i64, Option<String>) = tx.query_row(
        "SELECT state, revision, control_json FROM local_tasks WHERE id = ?1",
        params![task_id.as_str()],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    let state = TrackerState::from_str(&state_s)?;
    if state != TrackerState::Open {
        return Err(TrackerError::InvalidTransition {
            task_id: task_id.as_str().to_owned(),
            from: state.to_string(),
            to: "Open".to_owned(),
            reason: "cannot start a terminal task".to_owned(),
        }
        .into());
    }
    if let Some(exp) = expected_revision
        && rev as u64 != exp
    {
        return Err(TrackerError::StaleRevision {
            task_id: task_id.as_str().to_owned(),
            expected: exp,
            actual: rev as u64,
        }
        .into());
    }

    let mut control = parse_control_json(control_json.as_deref())?;
    if control.setup_pending {
        return Err(TrackerError::InvalidTransition {
            task_id: task_id.as_str().to_owned(),
            from: "Open".to_owned(),
            to: "Open".to_owned(),
            reason: "cannot start task while interaction setup is pending".to_owned(),
        }
        .into());
    }

    match control.draft_state {
        DraftState::Started => {
            let task = load_task_by_id(&tx, tracker_id, task_id.as_str())?.ok_or_else(|| {
                TrackerError::NotFound {
                    task_id: task_id.as_str().to_owned(),
                }
            })?;
            tx.commit()?;
            return Ok(task);
        }
        DraftState::None => {
            return Err(TrackerError::InvalidTransition {
                task_id: task_id.as_str().to_owned(),
                from: "Open".to_owned(),
                to: "Open".to_owned(),
                reason: "task is not a draft".to_owned(),
            }
            .into());
        }
        DraftState::Draft => {
            control.draft_state = DraftState::Started;
        }
    }

    let updated_control_json = encode_control_json(&control)?;

    tx.execute(
        "UPDATE local_tasks
         SET control_json = ?2, revision = revision + 1, updated_at = ?3
         WHERE id = ?1",
        params![
            task_id.as_str(),
            updated_control_json,
            Utc::now().to_rfc3339()
        ],
    )?;

    let task = load_task_by_id(&tx, tracker_id, task_id.as_str())?.ok_or_else(|| {
        TrackerError::NotFound {
            task_id: task_id.as_str().to_owned(),
        }
    })?;
    tx.commit()?;
    Ok(task)
}

struct JournalEditGuard {
    state: String,
    claimed_generation: Option<i64>,
    verified_content_digest: Option<String>,
    pinned_route_json: Option<String>,
}

/// Checks journal claim/running/review/route-pin state inside the active SQLite write transaction
/// when the shared `journal_tasks` table is present, preventing TOCTOU races with scheduler claims,
/// blocking silent task edits once a task enters `HumanReview` or holds a verification record,
/// and blocking routing-field edits while a route pin is active.
fn query_journal_edit_guard(
    tx: &Transaction<'_>,
    tracker_id: &TrackerId,
    task_id: &TaskId,
) -> Result<Option<JournalEditGuard>, rusqlite::Error> {
    let mut stmt = tx.prepare("PRAGMA table_info(journal_tasks)")?;
    let mut rows = stmt.query([])?;
    let mut has_journal_table = false;
    let mut has_pinned_route = false;
    while let Some(row) = rows.next()? {
        has_journal_table = true;
        let name: String = row.get(1)?;
        if name == "pinned_route_json" {
            has_pinned_route = true;
        }
    }
    drop(rows);
    drop(stmt);
    if !has_journal_table {
        return Ok(None);
    }
    if has_pinned_route {
        tx.query_row(
            "SELECT state, claimed_generation, verified_content_digest, pinned_route_json
             FROM journal_tasks
             WHERE tracker_id = ?1 AND task_id = ?2",
            params![tracker_id.as_str(), task_id.as_str()],
            |row| {
                Ok(JournalEditGuard {
                    state: row.get(0)?,
                    claimed_generation: row.get(1)?,
                    verified_content_digest: row.get(2)?,
                    pinned_route_json: row.get(3)?,
                })
            },
        )
        .optional()
    } else {
        tx.query_row(
            "SELECT state, claimed_generation, verified_content_digest
             FROM journal_tasks
             WHERE tracker_id = ?1 AND task_id = ?2",
            params![tracker_id.as_str(), task_id.as_str()],
            |row| {
                Ok(JournalEditGuard {
                    state: row.get(0)?,
                    claimed_generation: row.get(1)?,
                    verified_content_digest: row.get(2)?,
                    pinned_route_json: None,
                })
            },
        )
        .optional()
    }
}

/// Edits an `Open` task that is not currently claimed or running, leaving tracker control
/// state (`control_json`) intact and refusing routing-field changes while a route pin is active.
fn edit_task_conn(
    conn: &mut Connection,
    tracker_id: &TrackerId,
    task_ref: &str,
    input: EditTaskInput,
) -> Result<Task, InternalError> {
    if input.title.is_none()
        && input.description.is_none()
        && input.priority.is_none()
        && input.labels.is_none()
        && input.provider.is_none()
        && input.category.is_none()
    {
        return Err(TrackerError::InvalidInput {
            reason: "at least one field must be specified to edit a task".to_owned(),
        }
        .into());
    }
    let validated_title = match input.title {
        Some(raw) => {
            let trimmed = raw.trim().to_owned();
            if trimmed.is_empty() {
                return Err(TrackerError::InvalidInput {
                    reason: "task title must not be empty".to_owned(),
                }
                .into());
            }
            Some(trimmed)
        }
        None => None,
    };
    validate_priority(input.priority)?;
    let validated_user_labels = match input.labels {
        Some(raw_labels) => Some(normalize_user_labels(raw_labels)?),
        None => None,
    };

    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let task_id = resolve_task_id_tx(&tx, task_ref)?;

    struct ExistingTaskRow {
        identifier: String,
        state_s: String,
        rev: i64,
        title: String,
        description: Option<String>,
        priority: Option<i64>,
        labels_json: String,
        provider: Option<String>,
        category: Option<String>,
    }

    let cur = tx.query_row(
        "SELECT identifier, state, revision, title, description, priority, labels_json, provider, category
         FROM local_tasks
         WHERE id = ?1",
        params![task_id.as_str()],
        |row| {
            Ok(ExistingTaskRow {
                identifier: row.get(0)?,
                state_s: row.get(1)?,
                rev: row.get(2)?,
                title: row.get(3)?,
                description: row.get(4)?,
                priority: row.get(5)?,
                labels_json: row.get(6)?,
                provider: row.get(7)?,
                category: row.get(8)?,
            })
        },
    )?;

    let state = TrackerState::from_str(&cur.state_s)?;
    if state != TrackerState::Open {
        return Err(TrackerError::InvalidTransition {
            task_id: task_id.as_str().to_owned(),
            from: state.to_string(),
            to: state.to_string(),
            reason: "cannot edit a terminal task".to_owned(),
        }
        .into());
    }

    if let Some(guard) = query_journal_edit_guard(&tx, tracker_id, &task_id)? {
        // Note: `RetryWait` retains `claimed_generation` as its retry reservation token
        // after the previous generation closed; it is not an actively running claim.
        let claimed_or_running = matches!(
            guard.state.as_str(),
            "Preparing"
                | "Running"
                | "Verifying"
                | "Canceling"
                | "Recovering"
                | "Done"
                | "Canceled"
        ) || (guard.state != "RetryWait"
            && guard.claimed_generation.is_some());
        if claimed_or_running {
            return Err(TrackerError::InvalidTransition {
                task_id: task_id.as_str().to_owned(),
                from: guard.state.clone(),
                to: "Open".to_owned(),
                reason: format!(
                    "cannot edit task while it is currently claimed or running (journal state: {})",
                    guard.state
                ),
            }
            .into());
        }
        if guard.state == "HumanReview" || guard.verified_content_digest.is_some() {
            return Err(TrackerError::InvalidTransition {
                task_id: task_id.as_str().to_owned(),
                from: guard.state.clone(),
                to: "Open".to_owned(),
                reason: format!(
                    "cannot edit task while in `{}` or holding a verification record; use `symphony task retry {} --changes <TEXT>` to request changes",
                    guard.state, cur.identifier
                ),
            }
            .into());
        }
        let edits_routing = input.provider.is_some() || input.category.is_some();
        if edits_routing
            && guard
                .pinned_route_json
                .as_deref()
                .is_some_and(|raw| !raw.trim().is_empty())
        {
            return Err(TrackerError::InvalidTransition {
                task_id: task_id.as_str().to_owned(),
                from: guard.state.clone(),
                to: "Open".to_owned(),
                reason: format!(
                    "cannot edit routing fields (`--provider`/`--category`) while task has a pinned route (journal state: {}); clear the route pin first with `symphony task retry {}` (or `symphony task resume {}`)",
                    guard.state, cur.identifier, cur.identifier
                ),
            }
            .into());
        }
    }

    if let Some(exp) = input.expected_revision
        && cur.rev as u64 != exp
    {
        return Err(TrackerError::StaleRevision {
            task_id: task_id.as_str().to_owned(),
            expected: exp,
            actual: cur.rev as u64,
        }
        .into());
    }

    let next_title = validated_title.unwrap_or(cur.title);
    let next_description = match input.description {
        Some(raw) => Some(raw).filter(|d| !d.trim().is_empty()),
        None => cur.description,
    };
    let next_priority = match input.priority {
        Some(p) => Some(i64::from(p)),
        None => cur.priority,
    };
    let next_labels_json = match validated_user_labels {
        Some(user_labels) => {
            serde_json::to_string(&user_labels).map_err(|e| TrackerError::Db(e.to_string()))?
        }
        None => cur.labels_json,
    };
    let next_provider = match input.provider {
        Some(p) => Some(p.as_str().to_owned()),
        None => cur.provider,
    };
    let next_category = match input.category {
        Some(c) => Some(c.as_str().to_owned()),
        None => cur.category,
    };

    tx.execute(
        "UPDATE local_tasks
         SET title = ?2,
             description = ?3,
             priority = ?4,
             labels_json = ?5,
             provider = ?6,
             category = ?7,
             revision = revision + 1,
             updated_at = ?8
         WHERE id = ?1",
        params![
            task_id.as_str(),
            next_title,
            next_description,
            next_priority,
            next_labels_json,
            next_provider,
            next_category,
            Utc::now().to_rfc3339(),
        ],
    )?;

    let task = load_task_by_id(&tx, tracker_id, task_id.as_str())?.ok_or_else(|| {
        TrackerError::NotFound {
            task_id: task_id.as_str().to_owned(),
        }
    })?;
    tx.commit()?;
    Ok(task)
}

fn mark_done_tx(
    tx: &Transaction<'_>,
    task_id: &TaskId,
    expected_revision: Option<u64>,
    now: DateTime<Utc>,
) -> Result<u64, InternalError> {
    let row: Option<(String, i64)> = tx
        .query_row(
            "SELECT state, revision FROM local_tasks WHERE id = ?1",
            params![task_id.as_str()],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let Some((state_s, rev)) = row else {
        return Err(TrackerError::NotFound {
            task_id: task_id.as_str().to_owned(),
        }
        .into());
    };
    let state = TrackerState::from_str(&state_s)?;
    if state != TrackerState::Open {
        return Err(TrackerError::InvalidTransition {
            task_id: task_id.as_str().to_owned(),
            from: state.to_string(),
            to: "Done".to_owned(),
            reason: "only Open tasks can transition to Done".to_owned(),
        }
        .into());
    }
    if let Some(exp) = expected_revision
        && rev as u64 != exp
    {
        return Err(TrackerError::StaleRevision {
            task_id: task_id.as_str().to_owned(),
            expected: exp,
            actual: rev as u64,
        }
        .into());
    }
    let next_rev = (rev as u64).saturating_add(1);
    tx.execute(
        "UPDATE local_tasks SET state = 'Done', revision = ?2, updated_at = ?3 WHERE id = ?1",
        params![task_id.as_str(), next_rev as i64, now.to_rfc3339()],
    )?;
    Ok(next_rev)
}

fn mark_canceled_tx(
    tx: &Transaction<'_>,
    task_id: &TaskId,
    now: DateTime<Utc>,
) -> Result<u64, InternalError> {
    let row: Option<(String, i64)> = tx
        .query_row(
            "SELECT state, revision FROM local_tasks WHERE id = ?1",
            params![task_id.as_str()],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let Some((state_s, rev)) = row else {
        return Err(TrackerError::NotFound {
            task_id: task_id.as_str().to_owned(),
        }
        .into());
    };
    let state = TrackerState::from_str(&state_s)?;
    match state {
        TrackerState::Canceled => Ok(rev as u64),
        TrackerState::Done => Err(TrackerError::InvalidTransition {
            task_id: task_id.as_str().to_owned(),
            from: "Done".to_owned(),
            to: "Canceled".to_owned(),
            reason: "cannot cancel a task that is already Done".to_owned(),
        }
        .into()),
        TrackerState::Open => {
            let next_rev = (rev as u64).saturating_add(1);
            tx.execute(
                "UPDATE local_tasks SET state = 'Canceled', revision = ?2, updated_at = ?3 WHERE id = ?1",
                params![task_id.as_str(), next_rev as i64, now.to_rfc3339()],
            )?;
            Ok(next_rev)
        }
    }
}

fn resolve_task_id_conn(conn: &Connection, reference: &str) -> Result<TaskId, InternalError> {
    let trimmed = reference.trim();
    if trimmed.is_empty() {
        return Err(TrackerError::NotFound {
            task_id: reference.to_owned(),
        }
        .into());
    }
    let found: Option<String> = conn
        .query_row(
            "SELECT id FROM local_tasks
             WHERE id = ?1 OR identifier = ?1 OR idempotency_key = ?1
             LIMIT 1",
            params![trimmed],
            |row| row.get(0),
        )
        .optional()?;
    match found.and_then(TaskId::new) {
        Some(id) => Ok(id),
        None => Err(TrackerError::NotFound {
            task_id: reference.to_owned(),
        }
        .into()),
    }
}

fn resolve_task_id_tx(tx: &Transaction<'_>, reference: &str) -> Result<TaskId, InternalError> {
    resolve_task_id_conn(tx, reference)
}

fn list_by_states_conn(
    conn: &Connection,
    tracker_id: &TrackerId,
    states: &[TrackerState],
) -> Result<Vec<Task>, InternalError> {
    if states.is_empty() {
        return Ok(Vec::new());
    }
    let placeholders: Vec<String> = (1..=states.len()).map(|i| format!("?{i}")).collect();
    let sql = format!(
        "SELECT id FROM local_tasks WHERE state IN ({}) ORDER BY created_at ASC, identifier ASC",
        placeholders.join(", ")
    );
    let mut stmt = conn.prepare(&sql)?;
    let state_strs: Vec<&str> = states.iter().map(|s| s.as_str()).collect();
    let id_rows = stmt.query_map(rusqlite::params_from_iter(state_strs), |row| {
        row.get::<_, String>(0)
    })?;
    let mut ids = Vec::new();
    for row in id_rows {
        ids.push(row?);
    }
    let mut tasks = Vec::with_capacity(ids.len());
    for id in ids {
        if let Some(task) = load_task_by_id(conn, tracker_id, &id)? {
            tasks.push(task);
        }
    }
    Ok(tasks)
}

fn list_by_ids_conn(
    conn: &Connection,
    tracker_id: &TrackerId,
    ids: &[String],
) -> Result<Vec<Task>, InternalError> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut tasks = Vec::with_capacity(ids.len());
    let mut seen = HashSet::new();
    for id in ids {
        if !seen.insert(id.as_str()) {
            continue;
        }
        if let Some(task) = load_task_by_id(conn, tracker_id, id)? {
            tasks.push(task);
        }
    }
    Ok(tasks)
}

fn local_tasks_columns(conn: &Connection) -> (bool, bool) {
    let Ok(mut stmt) = conn.prepare("PRAGMA table_info(local_tasks)") else {
        return (false, false);
    };
    let mut has_provider = false;
    let mut has_category = false;
    let mut has_control = false;
    if let Ok(mut rows) = stmt.query([]) {
        while let Ok(Some(row)) = rows.next() {
            if let Ok(name) = row.get::<_, String>(1) {
                match name.as_str() {
                    "provider" => has_provider = true,
                    "category" => has_category = true,
                    "control_json" => has_control = true,
                    _ => {}
                }
            }
        }
    }
    (has_provider && has_category, has_control)
}

fn load_task_by_id(
    conn: &Connection,
    tracker_id: &TrackerId,
    task_id: &str,
) -> Result<Option<Task>, InternalError> {
    let (has_routing, has_control) = local_tasks_columns(conn);
    let sql = match (has_routing, has_control) {
        (true, true) => {
            "SELECT id, identifier, title, description, state, revision, priority,
                    labels_json, created_at, updated_at, provider, category, control_json
             FROM local_tasks
             WHERE id = ?1"
        }
        (true, false) => {
            "SELECT id, identifier, title, description, state, revision, priority,
                    labels_json, created_at, updated_at, provider, category, NULL
             FROM local_tasks
             WHERE id = ?1"
        }
        (false, true) => {
            "SELECT id, identifier, title, description, state, revision, priority,
                    labels_json, created_at, updated_at, NULL, NULL, control_json
             FROM local_tasks
             WHERE id = ?1"
        }
        (false, false) => {
            "SELECT id, identifier, title, description, state, revision, priority,
                    labels_json, created_at, updated_at, NULL, NULL, NULL
             FROM local_tasks
             WHERE id = ?1"
        }
    };
    let row = conn
        .query_row(sql, params![task_id], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, Option<String>>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, i64>(5)?,
                r.get::<_, Option<i64>>(6)?,
                r.get::<_, String>(7)?,
                r.get::<_, String>(8)?,
                r.get::<_, String>(9)?,
                r.get::<_, Option<String>>(10)?,
                r.get::<_, Option<String>>(11)?,
                r.get::<_, Option<String>>(12)?,
            ))
        })
        .optional()?;

    let Some((
        id_s,
        identifier,
        title,
        description,
        state_s,
        revision,
        priority,
        labels_json,
        created_s,
        updated_s,
        provider_s,
        category_s,
        control_json,
    )) = row
    else {
        return Ok(None);
    };

    let state = TrackerState::from_str(&state_s)?;
    let labels: Vec<String> =
        serde_json::from_str(&labels_json).map_err(|e| TrackerError::Db(e.to_string()))?;
    let control = parse_control_json(control_json.as_deref())?;
    let is_setup_pending = control.setup_pending;
    let is_draft = control.draft_state == DraftState::Draft;
    let provider = provider_s
        .map(ProviderId::try_from)
        .transpose()
        .map_err(TrackerError::Db)?;
    let category = category_s
        .map(TaskCategory::try_from)
        .transpose()
        .map_err(TrackerError::Db)?;

    let mut dep_stmt = conn.prepare(
        "SELECT t.id, t.identifier, t.state, t.title
         FROM local_task_dependencies d
         JOIN local_tasks t ON t.id = d.depends_on_id
         WHERE d.task_id = ?1
         ORDER BY t.identifier ASC",
    )?;
    let dep_rows = dep_stmt.query_map(params![id_s], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, String>(2)?,
            r.get::<_, String>(3)?,
        ))
    })?;
    let mut dependencies = Vec::new();
    for dep_row in dep_rows {
        let (dep_id_s, dep_ident, dep_state_s, dep_title) = dep_row?;
        dependencies.push(DependencyRef {
            id: TaskId::new(dep_id_s).expect("non-empty dependency task id"),
            identifier: dep_ident,
            state: TrackerState::from_str(&dep_state_s)?,
            title: Some(dep_title),
        });
    }

    let dispatchability =
        compute_local_dispatchability_with_holds(state, &dependencies, is_draft, is_setup_pending);
    let created_at = DateTime::parse_from_rfc3339(&created_s)
        .ok()
        .map(|dt| dt.with_timezone(&Utc));
    let updated_at = DateTime::parse_from_rfc3339(&updated_s)
        .ok()
        .map(|dt| dt.with_timezone(&Utc));

    Ok(Some(Task {
        tracker_id: tracker_id.clone(),
        id: TaskId::new(id_s).expect("non-empty local task id"),
        identifier,
        title,
        description,
        state,
        revision: revision as u64,
        created_at,
        updated_at,
        priority: priority.map(|p| p as u8),
        labels,
        provider,
        category,
        chain: control.plan_split.map(|p| symphony_core::ChainPosition {
            index: p.index,
            count: p.count,
            root: p.root,
        }),
        dependencies,
        dispatchability,
    }))
}

const LOCAL_TRACKER_SCHEMA_V1: &str = r#"
CREATE TABLE IF NOT EXISTS local_tasks (
    id TEXT PRIMARY KEY,
    identifier TEXT NOT NULL UNIQUE,
    idempotency_key TEXT UNIQUE,
    title TEXT NOT NULL,
    description TEXT,
    state TEXT NOT NULL,
    revision INTEGER NOT NULL DEFAULT 1,
    priority INTEGER,
    labels_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS local_task_seq (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    next_number INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS local_task_dependencies (
    task_id TEXT NOT NULL,
    depends_on_id TEXT NOT NULL,
    PRIMARY KEY (task_id, depends_on_id),
    FOREIGN KEY (task_id) REFERENCES local_tasks(id) ON DELETE CASCADE,
    FOREIGN KEY (depends_on_id) REFERENCES local_tasks(id) ON DELETE RESTRICT
);

CREATE INDEX IF NOT EXISTS idx_local_tasks_state ON local_tasks(state);
CREATE INDEX IF NOT EXISTS idx_local_tasks_deps_dep ON local_task_dependencies(depends_on_id);
"#;

fn add_column_if_missing(
    tx: &Transaction<'_>,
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
