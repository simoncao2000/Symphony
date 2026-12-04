use std::collections::{BTreeSet, HashSet, VecDeque};
use std::str::FromStr;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use symphony_core::{
    BoxFuture, DbError, DependencyRef, Dispatchability, LocalTrackerTxHook, ProjectDb, ProviderId,
    Task, TaskCategory, TaskId, Tracker, TrackerError, TrackerId, TrackerState,
};
use uuid::Uuid;

pub const LOCAL_TRACKER_ID: &str = "local";
const LOCAL_TRACKER_SCHEMA_COMPONENT: &str = "local_tracker";
const LOCAL_TRACKER_SCHEMA_VERSION: i64 = 2;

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
                    tx.execute_batch(LOCAL_TRACKER_SCHEMA_V2)?;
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
        let tracker_id = self.tracker_id.clone();
        self.db
            .interact(move |conn| add_task_conn(conn, &tracker_id, input))
            .await
            .map_err(flatten_err)
    }

    /// Synchronous variant of `add_task` for offline CLI mutations.
    pub fn add_task_blocking(
        &self,
        input: CreateTaskInput,
    ) -> Result<CreateTaskOutcome, TrackerError> {
        let tracker_id = self.tracker_id.clone();
        self.db
            .interact_blocking(move |conn| add_task_conn(conn, &tracker_id, input))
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
    match state {
        TrackerState::Done => Dispatchability::Ineligible {
            reason: "task is already Done".to_owned(),
        },
        TrackerState::Canceled => Dispatchability::Ineligible {
            reason: "task is Canceled".to_owned(),
        },
        TrackerState::Open => {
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

fn normalize_labels(labels: Vec<String>) -> Result<Vec<String>, TrackerError> {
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

fn add_task_conn(
    conn: &mut Connection,
    tracker_id: &TrackerId,
    input: CreateTaskInput,
) -> Result<CreateTaskOutcome, InternalError> {
    let title = input.title.trim().to_owned();
    if title.is_empty() {
        return Err(TrackerError::InvalidInput {
            reason: "task title must not be empty".to_owned(),
        }
        .into());
    }
    validate_priority(input.priority)?;
    let labels = normalize_labels(input.labels)?;
    let description = input
        .description
        .map(|d| d.trim().to_owned())
        .filter(|d| !d.is_empty());
    let idempotency_key = match input.idempotency_key {
        Some(raw) => Some(validate_idempotency_key(&raw)?),
        None => None,
    };

    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;

    // Resolve all dependencies first so replay comparison uses canonical task IDs.
    let mut resolved_deps = BTreeSet::new();
    for dep_ref in &input.dependencies {
        let dep_id =
            resolve_task_id_tx(&tx, dep_ref).map_err(|_| TrackerError::MissingDependency {
                dependency_id: dep_ref.clone(),
            })?;
        resolved_deps.insert(dep_id.as_str().to_owned());
    }

    // Handle caller-supplied idempotency key (`add --id KEY`).
    if let Some(ref key) = idempotency_key
        && let Some(existing_id) = tx
            .query_row(
                "SELECT id FROM local_tasks WHERE idempotency_key = ?1",
                params![key],
                |row| row.get::<_, String>(0),
            )
            .optional()?
    {
        let existing_task = load_task_by_id(&tx, tracker_id, &existing_id)?.ok_or_else(|| {
            TrackerError::Db("idempotency key pointed to missing task".to_owned())
        })?;
        let existing_dep_ids: BTreeSet<String> = existing_task
            .dependencies
            .iter()
            .map(|d| d.id.as_str().to_owned())
            .collect();
        let mut existing_labels = existing_task.labels.clone();
        existing_labels.sort();

        if existing_task.title == title
            && existing_task.description == description
            && existing_task.priority == input.priority
            && existing_labels == labels
            && existing_task.provider == input.provider
            && existing_task.category == input.category
            && existing_dep_ids == resolved_deps
        {
            tx.commit()?;
            return Ok(CreateTaskOutcome {
                task: existing_task,
                replayed: true,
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
        serde_json::to_string(&labels).map_err(|e| TrackerError::Db(e.to_string()))?;

    tx.execute(
        "INSERT INTO local_tasks (
            id, identifier, idempotency_key, title, description, state, revision,
            priority, labels_json, provider, category, created_at, updated_at
        ) VALUES (?1, ?2, ?3, ?4, ?5, 'Open', 1, ?6, ?7, ?8, ?9, ?10, ?10)",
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
            created_str,
        ],
    )?;

    for dep_id in &resolved_deps {
        tx.execute(
            "INSERT INTO local_task_dependencies (task_id, depends_on_id) VALUES (?1, ?2)",
            params![task_id_str, dep_id],
        )?;
    }

    let task = load_task_by_id(&tx, tracker_id, &task_id_str)?
        .ok_or_else(|| TrackerError::Db("newly created task missing after insert".to_owned()))?;
    tx.commit()?;
    Ok(CreateTaskOutcome {
        task,
        replayed: false,
    })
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

fn local_tasks_has_routing_columns(conn: &Connection) -> bool {
    conn.query_row(
        "SELECT version FROM schema_versions WHERE component = ?1",
        params![LOCAL_TRACKER_SCHEMA_COMPONENT],
        |row| row.get::<_, i64>(0),
    )
    .optional()
    .ok()
    .flatten()
    .is_some_and(|v| v >= 2)
}

fn load_task_by_id(
    conn: &Connection,
    tracker_id: &TrackerId,
    task_id: &str,
) -> Result<Option<Task>, InternalError> {
    let has_routing = local_tasks_has_routing_columns(conn);
    let row = if has_routing {
        conn.query_row(
            "SELECT id, identifier, title, description, state, revision, priority,
                    labels_json, created_at, updated_at, provider, category
             FROM local_tasks
             WHERE id = ?1",
            params![task_id],
            |r| {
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
                ))
            },
        )
        .optional()?
    } else {
        conn.query_row(
            "SELECT id, identifier, title, description, state, revision, priority,
                    labels_json, created_at, updated_at
             FROM local_tasks
             WHERE id = ?1",
            params![task_id],
            |r| {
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
                    None,
                    None,
                ))
            },
        )
        .optional()?
    };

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
    )) = row
    else {
        return Ok(None);
    };

    let state = TrackerState::from_str(&state_s)?;
    let labels: Vec<String> =
        serde_json::from_str(&labels_json).map_err(|e| TrackerError::Db(e.to_string()))?;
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

    let dispatchability = compute_local_dispatchability(state, &dependencies);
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

const LOCAL_TRACKER_SCHEMA_V2: &str = r#"
ALTER TABLE local_tasks ADD COLUMN provider TEXT;
ALTER TABLE local_tasks ADD COLUMN category TEXT;
"#;
