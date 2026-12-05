use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot};
use tokio::task::{Id, JoinError, JoinSet};
use tokio::time::{Instant, sleep_until};
use tracing::{debug, error, info, warn};

use crate::agent::{
    AgentError, FallbackHandoff, FinalResultStatus, MAX_HANDOFF_REASON_BYTES, ProgressEvent,
    TurnOutcome, WorkerCommand, WorkerEvent, WorkerEventEnvelope, WorkerLaunch, WorkerSpawner,
};
use crate::cleanup::{CleanupContext, CleanupReport, reconcile_terminal_worktrees};
use crate::clock::{Clock, SystemClock};
use crate::domain::{TaskId, TrackerId, WorkflowDigest};
use crate::interaction::{
    ExecutionMode, InteractionDecision, InteractionRequest, InteractionRequestKind, LearnStage,
    ModeChangeReceipt, ModeChangeTiming, SessionMessageOutcome, TaskOwner, resolve_effective_mode,
};
use crate::journal::{
    CancelOutcome, Journal, JournalError, JournalState, JournalTaskRecord, OperatorRetryRequest,
    ProviderHealth, ProviderStatus, QuotaCooldown, ReconciliationReport, RoutingProviderStatus,
    ServiceMetaRecord, UsageStage, compute_failure_backoff_seconds,
};
use crate::policy::{
    AuthorizedExecution, FailureClass, ProviderId, ProviderLimitSnapshot, QuotaGroupId,
    TaskCategory,
};
use crate::redaction::redact_and_bound;
use crate::reload::{
    FailClosedReloadAuthorizer, PermissionChange, ReloadAuthorizer, ReloadOutcome,
    check_permission_expansion, reload_providers_to_check,
};
use crate::routing::{
    ExcludedCandidate, FallbackDecision, PendingFallbackTransfer, ResolvedRoute, RouteAvailability,
    RouteCheckOutcome, RouteIneligibleKind, RouteMatchRule, RoutePrecheck, RouteRejection,
    TaskRouteStatus, ordered_fallback_routes, resolve_task_route,
    route_ineligible_kind_for_failure,
};
use crate::supervisor::{RecoveryPaths, reconcile_startup_from_disk};
use crate::tracker::{Task, Tracker, TrackerState};
use crate::workflow::{ProviderConfig, Workflow, WorkflowConfig};

const UNKNOWN_RATE_LIMIT_RECHECK_SECS: i64 = 60;
const WORKER_CMD_CHANNEL_CAPACITY: usize = 16;
const WORKER_EVENT_CHANNEL_CAPACITY: usize = 256;
const PROGRESS_CHANNEL_CAPACITY: usize = 64;
const CONTROL_CHANNEL_CAPACITY: usize = 128;
const SHUTDOWN_TEARDOWN_GRACE_SECS: u64 = 5;

/// Deterministic candidate ranking:
/// 1. Priority 1..=4 ascending, then unranked (`None`) or out-of-range last.
/// 2. Oldest `created_at` first; missing `created_at` (`None`) last.
/// 3. `identifier` ascending.
/// 4. Immutable `id` ascending as final deterministic tie-breaker.
pub fn compare_candidate_rank(a: &Task, b: &Task) -> Ordering {
    priority_sort_key(a.priority)
        .cmp(&priority_sort_key(b.priority))
        .then_with(|| match (a.created_at, b.created_at) {
            (Some(ta), Some(tb)) => ta.cmp(&tb),
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (None, None) => Ordering::Equal,
        })
        .then_with(|| a.identifier.cmp(&b.identifier))
        .then_with(|| a.id.cmp(&b.id))
}

fn priority_sort_key(priority: Option<u8>) -> u8 {
    priority.filter(|p| (1..=4).contains(p)).unwrap_or(u8::MAX)
}

fn pinned_route_retry_hint(record: Option<&JournalTaskRecord>) -> &'static str {
    if record.is_some_and(|record| record.pinned_route.is_some()) {
        ". Run `symphony task retry <ID>` to resolve the route again"
    } else {
        ""
    }
}

/// Checks whether `task` contains every label required by `tracker.required_labels`.
pub fn has_required_labels(task: &Task, required_labels: &[String]) -> bool {
    required_labels
        .iter()
        .all(|required| task.labels.iter().any(|label| label == required))
}

/// Pure journal admission predicate.
///
/// Returns `Some(expected_retry_generation)` when admissible:
/// - `Some(None)` for unclaimed `Queued` (or absent journal row),
/// - `Some(Some(gen))` for the exact due `RetryWait` generation reclaiming its reservation.
///
/// Excludes `HumanReview`, `Blocked`, `BudgetExhausted`, `Canceled`, `Done`, `Canceling`,
/// `Recovering`, live states, fenced tasks, and already-claimed tasks.
pub fn admissible_journal_reservation(
    record: Option<&JournalTaskRecord>,
    now: DateTime<Utc>,
) -> Option<Option<u64>> {
    match record {
        None => Some(None),
        Some(rec) => {
            if rec.fenced {
                return None;
            }
            // Human-owned tasks are never dispatched for agent edits, except during the
            // read-only Learn review stage after the human submits their attempt (Phase 3D).
            if rec.owner == TaskOwner::Human
                && !(rec.effective_mode == ExecutionMode::Learn
                    && rec
                        .learn_state
                        .as_ref()
                        .is_some_and(|l| l.stage == LearnStage::Reviewing))
            {
                return None;
            }
            match rec.state {
                JournalState::Queued if rec.claimed_generation.is_none() => Some(None),
                JournalState::RetryWait => {
                    let claimed_gen = rec.claimed_generation?;
                    let due_at = rec.retry_due_at?;
                    if now >= due_at {
                        Some(Some(claimed_gen))
                    } else {
                        None
                    }
                }
                _ => None,
            }
        }
    }
}

/// Summary of one currently active worker held by the scheduler.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActiveWorkerSummary {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chain: Option<crate::ChainPosition>,
    pub task_id: TaskId,
    pub identifier: String,
    pub tracker_state: TrackerState,
    pub generation: u64,
    #[serde(default = "ProviderId::codex")]
    pub provider: ProviderId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub matched_rule: Option<RouteMatchRule>,
    pub stopping: bool,
    pub stop_reason: Option<String>,
}

/// Live scheduler status snapshot returned by `SchedulerHandle::status()`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SchedulerStatus {
    pub running: bool,
    pub shutting_down: bool,
    pub workflow_digest: String,
    pub poll_count: u64,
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
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub provider_statuses: Vec<ProviderStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_provider: Option<ProviderId>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub route_diagnostics: Vec<TaskRouteStatus>,
    pub active_workers: Vec<ActiveWorkerSummary>,
    pub max_concurrent_agents: u32,
    pub max_concurrent_agents_by_state: BTreeMap<String, u32>,
    pub reconciliation: ReconciliationReport,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_cleanup: Option<CleanupReport>,
    pub recent_stop_reasons: BTreeMap<String, String>,
}

/// Result returned when the scheduler completes graceful shutdown.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShutdownReport {
    pub interrupted_workers: usize,
    pub cleanly_stopped_workers: usize,
    pub unconfirmed_workers: Vec<TaskId>,
}

/// Control messages delivered to the scheduler actor from CLI / tests.
#[allow(clippy::large_enum_variant)]
pub enum SchedulerControl {
    TriggerTick {
        reply: oneshot::Sender<()>,
    },
    GetStatus {
        reply: oneshot::Sender<SchedulerStatus>,
    },
    CancelTask {
        task_id: TaskId,
        reason: String,
        reply: oneshot::Sender<Result<CancelOutcome, JournalError>>,
    },
    RetryTask {
        task_id: TaskId,
        request: OperatorRetryRequest,
        reply: oneshot::Sender<Result<(JournalTaskRecord, u64), JournalError>>,
    },
    VerifyTask {
        task_id: TaskId,
        reply: oneshot::Sender<Result<JournalTaskRecord, JournalError>>,
    },
    MarkDone {
        task_id: TaskId,
        expected_revision: Option<u64>,
        reply: oneshot::Sender<Result<(JournalTaskRecord, u64), JournalError>>,
    },
    ReloadWorkflow {
        candidate: Result<Workflow, String>,
        reply: oneshot::Sender<ReloadOutcome>,
    },
    ReconcileCleanup {
        reply: oneshot::Sender<CleanupReport>,
    },
    SetGlobalMode {
        mode: Option<ExecutionMode>,
        reply: oneshot::Sender<Result<ServiceMetaRecord, JournalError>>,
    },
    SetProjectMode {
        mode: Option<ExecutionMode>,
        reply: oneshot::Sender<Result<ServiceMetaRecord, JournalError>>,
    },
    SetTaskMode {
        task_id: TaskId,
        mode: ExecutionMode,
        reply: oneshot::Sender<Result<ModeChangeReceipt, JournalError>>,
    },
    SetTaskOwner {
        task_id: TaskId,
        owner: TaskOwner,
        reply: oneshot::Sender<Result<JournalTaskRecord, JournalError>>,
    },
    ResolveInteractionRequest {
        task_id: TaskId,
        request_id: String,
        expected_revision: u64,
        decision: InteractionDecision,
        note: Option<String>,
        reply: oneshot::Sender<Result<(JournalTaskRecord, InteractionRequest), JournalError>>,
    },
    SendSessionMessage {
        task_id: TaskId,
        text: String,
        reply: oneshot::Sender<Result<SessionMessageOutcome, JournalError>>,
    },
    LearnHint {
        task_id: TaskId,
        reply: oneshot::Sender<Result<(JournalTaskRecord, Option<String>), JournalError>>,
    },
    LearnSubmit {
        task_id: TaskId,
        human_attempt_digest: Option<String>,
        notes: Option<String>,
        reply: oneshot::Sender<Result<JournalTaskRecord, JournalError>>,
    },
    Shutdown {
        reason: String,
        reply: oneshot::Sender<ShutdownReport>,
    },
}

/// Cloneable async handle to interact with a running `Scheduler` actor.
#[derive(Clone)]
pub struct SchedulerHandle {
    tx: mpsc::Sender<SchedulerControl>,
}

impl SchedulerHandle {
    /// Forces an immediate poll/reconciliation tick and waits until it finishes.
    pub async fn trigger_tick(&self) -> Result<(), String> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(SchedulerControl::TriggerTick { reply })
            .await
            .map_err(|_| "scheduler stopped".to_owned())?;
        rx.await.map_err(|_| "scheduler dropped reply".to_owned())
    }

    pub async fn status(&self) -> Result<SchedulerStatus, String> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(SchedulerControl::GetStatus { reply })
            .await
            .map_err(|_| "scheduler stopped".to_owned())?;
        rx.await.map_err(|_| "scheduler dropped reply".to_owned())
    }

    pub async fn cancel_task(
        &self,
        task_id: TaskId,
        reason: String,
    ) -> Result<CancelOutcome, JournalError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(SchedulerControl::CancelTask {
                task_id,
                reason,
                reply,
            })
            .await
            .map_err(|_| JournalError::CorruptState {
                detail: "scheduler stopped".to_owned(),
            })?;
        rx.await.map_err(|_| JournalError::CorruptState {
            detail: "scheduler dropped reply".to_owned(),
        })?
    }

    pub async fn retry_task(
        &self,
        task_id: TaskId,
        request: OperatorRetryRequest,
    ) -> Result<(JournalTaskRecord, u64), JournalError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(SchedulerControl::RetryTask {
                task_id,
                request,
                reply,
            })
            .await
            .map_err(|_| JournalError::CorruptState {
                detail: "scheduler stopped".to_owned(),
            })?;
        rx.await.map_err(|_| JournalError::CorruptState {
            detail: "scheduler dropped reply".to_owned(),
        })?
    }

    pub async fn verify_task(&self, task_id: TaskId) -> Result<JournalTaskRecord, JournalError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(SchedulerControl::VerifyTask { task_id, reply })
            .await
            .map_err(|_| JournalError::CorruptState {
                detail: "scheduler stopped".to_owned(),
            })?;
        rx.await.map_err(|_| JournalError::CorruptState {
            detail: "scheduler dropped reply".to_owned(),
        })?
    }

    pub async fn mark_done(
        &self,
        task_id: TaskId,
        expected_revision: Option<u64>,
    ) -> Result<(JournalTaskRecord, u64), JournalError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(SchedulerControl::MarkDone {
                task_id,
                expected_revision,
                reply,
            })
            .await
            .map_err(|_| JournalError::CorruptState {
                detail: "scheduler stopped".to_owned(),
            })?;
        rx.await.map_err(|_| JournalError::CorruptState {
            detail: "scheduler dropped reply".to_owned(),
        })?
    }

    pub async fn reload_workflow(
        &self,
        candidate: Result<Workflow, String>,
    ) -> Result<ReloadOutcome, String> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(SchedulerControl::ReloadWorkflow { candidate, reply })
            .await
            .map_err(|_| "scheduler stopped".to_owned())?;
        rx.await.map_err(|_| "scheduler dropped reply".to_owned())
    }

    pub async fn set_global_mode(
        &self,
        mode: Option<ExecutionMode>,
    ) -> Result<ServiceMetaRecord, JournalError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(SchedulerControl::SetGlobalMode { mode, reply })
            .await
            .map_err(|_| JournalError::CorruptState {
                detail: "scheduler stopped".to_owned(),
            })?;
        rx.await.map_err(|_| JournalError::CorruptState {
            detail: "scheduler dropped reply".to_owned(),
        })?
    }

    pub async fn set_project_mode(
        &self,
        mode: Option<ExecutionMode>,
    ) -> Result<ServiceMetaRecord, JournalError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(SchedulerControl::SetProjectMode { mode, reply })
            .await
            .map_err(|_| JournalError::CorruptState {
                detail: "scheduler stopped".to_owned(),
            })?;
        rx.await.map_err(|_| JournalError::CorruptState {
            detail: "scheduler dropped reply".to_owned(),
        })?
    }

    pub async fn set_task_mode(
        &self,
        task_id: TaskId,
        mode: ExecutionMode,
    ) -> Result<ModeChangeReceipt, JournalError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(SchedulerControl::SetTaskMode {
                task_id,
                mode,
                reply,
            })
            .await
            .map_err(|_| JournalError::CorruptState {
                detail: "scheduler stopped".to_owned(),
            })?;
        rx.await.map_err(|_| JournalError::CorruptState {
            detail: "scheduler dropped reply".to_owned(),
        })?
    }

    pub async fn set_task_owner(
        &self,
        task_id: TaskId,
        owner: TaskOwner,
    ) -> Result<JournalTaskRecord, JournalError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(SchedulerControl::SetTaskOwner {
                task_id,
                owner,
                reply,
            })
            .await
            .map_err(|_| JournalError::CorruptState {
                detail: "scheduler stopped".to_owned(),
            })?;
        rx.await.map_err(|_| JournalError::CorruptState {
            detail: "scheduler dropped reply".to_owned(),
        })?
    }

    pub async fn resolve_interaction_request(
        &self,
        task_id: TaskId,
        request_id: String,
        expected_revision: u64,
        decision: InteractionDecision,
        note: Option<String>,
    ) -> Result<(JournalTaskRecord, InteractionRequest), JournalError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(SchedulerControl::ResolveInteractionRequest {
                task_id,
                request_id,
                expected_revision,
                decision,
                note,
                reply,
            })
            .await
            .map_err(|_| JournalError::CorruptState {
                detail: "scheduler stopped".to_owned(),
            })?;
        rx.await.map_err(|_| JournalError::CorruptState {
            detail: "scheduler dropped reply".to_owned(),
        })?
    }

    pub async fn send_session_message(
        &self,
        task_id: TaskId,
        text: String,
    ) -> Result<SessionMessageOutcome, JournalError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(SchedulerControl::SendSessionMessage {
                task_id,
                text,
                reply,
            })
            .await
            .map_err(|_| JournalError::CorruptState {
                detail: "scheduler stopped".to_owned(),
            })?;
        rx.await.map_err(|_| JournalError::CorruptState {
            detail: "scheduler dropped reply".to_owned(),
        })?
    }

    pub async fn learn_hint(
        &self,
        task_id: TaskId,
    ) -> Result<(JournalTaskRecord, Option<String>), JournalError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(SchedulerControl::LearnHint { task_id, reply })
            .await
            .map_err(|_| JournalError::CorruptState {
                detail: "scheduler stopped".to_owned(),
            })?;
        rx.await.map_err(|_| JournalError::CorruptState {
            detail: "scheduler dropped reply".to_owned(),
        })?
    }

    pub async fn learn_submit(
        &self,
        task_id: TaskId,
        human_attempt_digest: Option<String>,
        notes: Option<String>,
    ) -> Result<JournalTaskRecord, JournalError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(SchedulerControl::LearnSubmit {
                task_id,
                human_attempt_digest,
                notes,
                reply,
            })
            .await
            .map_err(|_| JournalError::CorruptState {
                detail: "scheduler stopped".to_owned(),
            })?;
        rx.await.map_err(|_| JournalError::CorruptState {
            detail: "scheduler dropped reply".to_owned(),
        })?
    }

    pub async fn reconcile_cleanup(&self) -> Result<CleanupReport, String> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(SchedulerControl::ReconcileCleanup { reply })
            .await
            .map_err(|_| "scheduler stopped".to_owned())?;
        rx.await.map_err(|_| "scheduler dropped reply".to_owned())
    }

    pub async fn shutdown(&self, reason: String) -> Result<ShutdownReport, String> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(SchedulerControl::Shutdown { reason, reply })
            .await
            .map_err(|_| "scheduler stopped".to_owned())?;
        rx.await.map_err(|_| "scheduler dropped reply".to_owned())
    }
}

#[derive(Debug, Clone)]
enum StopIntent {
    OperatorCancel { reason: String },
    MissingOnRefresh,
    ExternalTerminal { state: TrackerState },
    NewlyUnroutable { reason: String },
    StallTimeout,
    TaskBudgetTimeout,
    Shutdown { reason: String },
}

impl StopIntent {
    fn describe(&self) -> String {
        match self {
            Self::OperatorCancel { reason } => format!("canceled by operator: {reason}"),
            Self::MissingOnRefresh => "task missing from tracker during active refresh".to_owned(),
            Self::ExternalTerminal { state } => {
                format!("task became terminal ({state}) in tracker")
            }
            Self::NewlyUnroutable { reason } => format!("task became unroutable: {reason}"),
            Self::StallTimeout => "inactivity timeout exceeded".to_owned(),
            Self::TaskBudgetTimeout => "task execution time allowance exhausted".to_owned(),
            Self::Shutdown { reason } => format!("service shutdown: {reason}"),
        }
    }
}

struct ActiveWorker {
    chain: Option<crate::ChainPosition>,
    task_id: TaskId,
    identifier: String,
    tracker_state: TrackerState,
    category: Option<TaskCategory>,
    generation: u64,
    stage: UsageStage,
    route: ResolvedRoute,
    quota_group: Option<QuotaGroupId>,
    mode: ExecutionMode,
    started_at: Instant,
    last_activity: Instant,
    inactivity_timeout: Duration,
    remaining_task_timeout: Duration,
    in_verifying: bool,
    cmd_tx: mpsc::Sender<WorkerCommand>,
    stop_intent: Option<StopIntent>,
}

struct RouteProbe {
    id: Id,
    mode: ExecutionMode,
    revision: Option<WorkflowDigest>,
}

struct DiscoveryCooldown {
    retry_at: Option<Instant>,
    reason: String,
}

struct CheckedRoute {
    outcome: RouteCheckOutcome,
    expires_at: Option<Instant>,
}

enum DispatchRouteCheck {
    Pending,
    Eligible(Option<AuthorizedExecution>),
    Ineligible(RouteRejection),
}

struct PendingFallback {
    task_revision: u64,
    primary: ResolvedRoute,
    mode: ExecutionMode,
    trigger: FailureClass,
    trigger_reason: String,
    excluded: Vec<ExcludedCandidate>,
    transfer: Option<PendingFallbackTransfer>,
}

#[derive(Default)]
struct ProviderDiscovery {
    in_flight: Option<RouteProbe>,
    checked: HashMap<ExecutionMode, CheckedRoute>,
    consecutive_failures: u32,
    cooldown: Option<DiscoveryCooldown>,
}

struct PendingReload {
    candidate: Workflow,
    reasons: Vec<String>,
    reply: oneshot::Sender<ReloadOutcome>,
}

/// Pure deterministic scheduler actor owning all lifecycle mutations and dispatch decisions.
pub struct Scheduler<T: Tracker, W: WorkerSpawner, C: Clock = SystemClock> {
    config: Arc<WorkflowConfig>,
    workflow_digest: WorkflowDigest,
    active_workflow: Option<Arc<Workflow>>,
    reload_authorizer: Arc<dyn ReloadAuthorizer>,
    route_precheck: Arc<dyn RoutePrecheck>,
    discovery_jobs: JoinSet<RouteCheckOutcome>,
    discovery: HashMap<ProviderId, ProviderDiscovery>,
    reload_jobs: JoinSet<Result<(), String>>,
    pending_reload: Option<PendingReload>,
    cleanup_context: Option<CleanupContext>,
    tracker: Arc<T>,
    journal: Journal,
    spawner: Arc<W>,
    clock: Arc<C>,
    control_rx: mpsc::Receiver<SchedulerControl>,
    event_tx: mpsc::Sender<WorkerEventEnvelope>,
    event_rx: mpsc::Receiver<WorkerEventEnvelope>,
    progress_tx: mpsc::Sender<ProgressEvent>,
    progress_rx: mpsc::Receiver<ProgressEvent>,
    active_workers: HashMap<TaskId, ActiveWorker>,
    route_diagnostics: HashMap<TaskId, TaskRouteStatus>,
    pending_fallbacks: HashMap<TaskId, PendingFallback>,
    shutting_down: bool,
    poll_count: u64,
    last_poll_at: Option<DateTime<Utc>>,
    last_candidate_error: Option<String>,
    last_refresh_error: Option<String>,
    last_reload_at: Option<DateTime<Utc>>,
    last_reload_error: Option<String>,
    pending_reload_authorization: Option<String>,
    reconciliation: ReconciliationReport,
    last_cleanup: Option<CleanupReport>,
    recent_stop_reasons: BTreeMap<String, String>,
    recovery_paths: Option<RecoveryPaths>,
    pending_session_messages:
        HashMap<String, oneshot::Sender<Result<SessionMessageOutcome, JournalError>>>,
    next_message_seq: u64,
}

impl<T: Tracker + 'static, W: WorkerSpawner + 'static> Scheduler<T, W, SystemClock> {
    pub fn new(
        config: WorkflowConfig,
        workflow_digest: WorkflowDigest,
        tracker: Arc<T>,
        journal: Journal,
        spawner: Arc<W>,
        route_precheck: Arc<dyn RoutePrecheck>,
    ) -> (Self, SchedulerHandle) {
        Self::with_clock(
            config,
            workflow_digest,
            tracker,
            journal,
            spawner,
            route_precheck,
            Arc::new(SystemClock),
        )
    }
}

impl<T: Tracker + 'static, W: WorkerSpawner + 'static, C: Clock + 'static> Scheduler<T, W, C> {
    pub fn with_clock(
        config: WorkflowConfig,
        workflow_digest: WorkflowDigest,
        tracker: Arc<T>,
        journal: Journal,
        spawner: Arc<W>,
        route_precheck: Arc<dyn RoutePrecheck>,
        clock: Arc<C>,
    ) -> (Self, SchedulerHandle) {
        let (control_tx, control_rx) = mpsc::channel(CONTROL_CHANNEL_CAPACITY);
        let (event_tx, event_rx) = mpsc::channel(WORKER_EVENT_CHANNEL_CAPACITY);
        let (progress_tx, progress_rx) = mpsc::channel(PROGRESS_CHANNEL_CAPACITY);

        let scheduler = Self {
            config: Arc::new(config),
            workflow_digest,
            active_workflow: None,
            reload_authorizer: Arc::new(FailClosedReloadAuthorizer),
            route_precheck,
            discovery_jobs: JoinSet::new(),
            discovery: HashMap::new(),
            reload_jobs: JoinSet::new(),
            pending_reload: None,
            cleanup_context: None,
            tracker,
            journal,
            spawner,
            clock,
            control_rx,
            event_tx,
            event_rx,
            progress_tx,
            progress_rx,
            active_workers: HashMap::new(),
            route_diagnostics: HashMap::new(),
            pending_fallbacks: HashMap::new(),
            shutting_down: false,
            poll_count: 0,
            last_poll_at: None,
            last_candidate_error: None,
            last_refresh_error: None,
            last_reload_at: None,
            last_reload_error: None,
            pending_reload_authorization: None,
            reconciliation: ReconciliationReport::default(),
            last_cleanup: None,
            recent_stop_reasons: BTreeMap::new(),
            recovery_paths: None,
            pending_session_messages: HashMap::new(),
            next_message_seq: 0,
        };

        (scheduler, SchedulerHandle { tx: control_tx })
    }

    /// Configures controller-owned lock and receipt directories so startup (and
    /// recovering ticks) perform disk execution-lock probing and durable teardown
    /// receipt verification before reconciling interrupted generations.
    pub fn with_recovery_paths(mut self, paths: RecoveryPaths) -> Self {
        self.recovery_paths = Some(paths);
        self
    }

    /// Pins the initial authorized `Workflow` snapshot so dispatched `WorkerLaunch`es
    /// carry their exact snapshot across future reloads.
    pub fn with_workflow(mut self, workflow: Arc<Workflow>) -> Self {
        self.config = Arc::new(workflow.config.clone());
        self.workflow_digest = workflow.digest.clone();
        self.active_workflow = Some(workflow);
        self
    }

    /// Configures the authorizer consulted whenever a workflow reload expands permissions.
    pub fn with_reload_authorizer(mut self, authorizer: Arc<dyn ReloadAuthorizer>) -> Self {
        self.reload_authorizer = authorizer;
        self
    }

    /// Enables terminal worktree cleanup reconciliation at startup and on state change.
    pub fn with_cleanup_context(mut self, ctx: CleanupContext) -> Self {
        self.cleanup_context = Some(ctx);
        self
    }

    fn tracker_id(&self) -> &TrackerId {
        self.tracker.tracker_id()
    }

    /// Runs the scheduler actor until `Shutdown` is requested or all control handles drop.
    pub async fn run(mut self) -> Result<ShutdownReport, JournalError> {
        let now = self.clock.now_utc();
        self.reconciliation = if let Some(paths) = &self.recovery_paths {
            reconcile_startup_from_disk(
                &self.journal,
                self.tracker_id(),
                self.tracker.local_tx_hook(),
                paths,
                now,
            )
            .await?
        } else {
            self.journal
                .reconcile_on_startup(self.tracker_id(), self.tracker.local_tx_hook(), now)
                .await?
        };

        // Reconcile terminal worktrees at startup after crash/lock recovery.
        self.run_cleanup_reconciliation().await;

        // Immediate first poll on startup (SPEC §Scheduling and persistence).
        self.run_tick().await;

        let mut next_poll_at =
            self.clock.now_instant() + Duration::from_secs(self.config.polling.interval_seconds);

        loop {
            let next_wakeup_at = self.compute_next_wakeup().await;

            let poll_sleep = sleep_until(next_poll_at);
            tokio::pin!(poll_sleep);

            tokio::select! {
                maybe_cmd = self.control_rx.recv() => {
                    match maybe_cmd {
                        Some(SchedulerControl::Shutdown { reason, reply }) => {
                            let report = self.handle_shutdown(reason).await;
                            let _ = reply.send(report.clone());
                            return Ok(report);
                        }
                        Some(cmd) => {
                            self.handle_control(cmd).await;
                        }
                        None => {
                            let report = self.handle_shutdown("control channel closed".to_owned()).await;
                            return Ok(report);
                        }
                    }
                }

                maybe_event = self.event_rx.recv() => {
                    if let Some(envelope) = maybe_event {
                        let freed_slot = self.handle_worker_event(envelope).await;
                        if freed_slot && !self.shutting_down {
                            self.run_tick().await;
                        }
                    }
                }

                maybe_progress = self.progress_rx.recv() => {
                    if let Some(progress) = maybe_progress {
                        self.handle_progress(progress);
                    }
                }

                Some(result) = self.discovery_jobs.join_next_with_id() => {
                    if self.finish_discovery(result).await {
                        self.run_tick().await;
                    }
                }

                Some(result) = self.reload_jobs.join_next() => {
                    let authorization = result
                        .unwrap_or_else(|error| Err(format!("reload authorization failed: {error}")));
                    let pending = self.pending_reload.take().expect("pending reload authorization");
                    self.finish_reload(pending, authorization).await;
                }

                () = async {
                    match next_wakeup_at {
                        Some(deadline) => sleep_until(deadline).await,
                        None => std::future::pending::<()>().await,
                    }
                } => {
                    if !self.shutting_down {
                        self.run_tick().await;
                    }
                }

                () = &mut poll_sleep => {
                    let poll_interval = Duration::from_secs(self.config.polling.interval_seconds);
                    next_poll_at = self.clock.now_instant() + poll_interval;
                    if !self.shutting_down {
                        self.run_tick().await;
                    }
                }
            }
        }
    }

    async fn compute_next_wakeup(&self) -> Option<Instant> {
        let now_utc = self.clock.now_utc();
        let now_inst = self.clock.now_instant();
        let mut earliest: Option<Instant> = None;

        // An already scanned retry may be waiting on capacity or discovery. Only a
        // newly due reservation needs to wake the loop before its next poll.
        if let Ok(Some(retry_due)) = self
            .journal
            .earliest_retry_due(self.tracker_id(), self.last_poll_at.unwrap_or(now_utc))
            .await
        {
            let inst = utc_to_instant(retry_due, now_utc, now_inst);
            earliest = Some(earliest.map_or(inst, |cur| cur.min(inst)));
        }

        // 2. Earliest active rate-limit reset time across all providers and quota groups.
        if let Ok(statuses) = self.journal.list_provider_statuses().await {
            for ps in statuses {
                if ps.health == ProviderHealth::RateLimited
                    && let Some(reset_at) = ps.rate_limit_reset_at
                {
                    let inst = utc_to_instant(reset_at, now_utc, now_inst);
                    earliest = Some(earliest.map_or(inst, |cur| cur.min(inst)));
                }
            }
        }
        if let Ok(cooldowns) = self.journal.list_active_quota_cooldowns(now_utc).await {
            for cooldown in cooldowns {
                if let Some(reset_at) = cooldown.reset_at {
                    let inst = utc_to_instant(reset_at, now_utc, now_inst);
                    earliest = Some(earliest.map_or(inst, |cur| cur.min(inst)));
                }
            }
        }

        // 3. Earliest active worker deadline (inactivity or task-wide timeout).
        for worker in self.active_workers.values() {
            if worker.stop_intent.is_some() {
                continue;
            }
            let task_deadline = worker.started_at + worker.remaining_task_timeout;
            earliest = Some(earliest.map_or(task_deadline, |cur| cur.min(task_deadline)));
            if !worker.in_verifying {
                let stall_deadline = worker.last_activity + worker.inactivity_timeout;
                earliest = Some(earliest.map_or(stall_deadline, |cur| cur.min(stall_deadline)));
            }
        }

        for state in self.discovery.values() {
            let transient_retry = state
                .cooldown
                .as_ref()
                .and_then(|cooldown| cooldown.retry_at);
            for retry_at in state
                .checked
                .values()
                .filter_map(|check| check.expires_at)
                .chain(transient_retry)
                .filter(|&retry_at| retry_at > now_inst)
            {
                earliest = Some(earliest.map_or(retry_at, |cur| cur.min(retry_at)));
            }
        }

        earliest
    }

    /// Executes one deterministic scheduler tick in the required SPEC order:
    /// 1. Process cancellations & deadlines
    /// 2. Refresh active IDs (`Tracker::by_ids`)
    /// 3. Fetch candidates (`Tracker::by_states(&[TrackerState::Open])`) and dispatch
    async fn run_tick(&mut self) {
        if self.shutting_down {
            return;
        }
        let now_utc = self.clock.now_utc();
        let now_inst = self.clock.now_instant();
        self.poll_count = self.poll_count.saturating_add(1);
        self.last_poll_at = Some(now_utc);

        // Step 0: If any generations are still held in Recovering waiting for a prior
        // supervisor's execution lock to release, re-check lock & disk receipts.
        if let Some(paths) = &self.recovery_paths
            && !self.reconciliation.locked_recovering.is_empty()
            && let Ok(updated) = reconcile_startup_from_disk(
                &self.journal,
                self.tracker_id(),
                self.tracker.local_tx_hook(),
                paths,
                now_utc,
            )
            .await
        {
            self.reconciliation.locked_recovering = updated.locked_recovering;
            self.reconciliation
                .finalized_canceled
                .extend(updated.finalized_canceled);
            self.reconciliation
                .recovered_to_retry
                .extend(updated.recovered_to_retry);
            self.reconciliation
                .fenced_blocked
                .extend(updated.fenced_blocked);
        }

        // Step 1: Process deadlines on active workers.
        self.process_deadlines(now_inst).await;

        // Step 2: Refresh active IDs (`by_ids`).
        self.refresh_active_workers().await;

        // Step 3: Fetch candidates (`by_states([Open])`) and admit eligible tasks.
        self.fetch_and_dispatch_candidates().await;
        // Successful evidence is usable only in this fresh admission pass.
        // Rate-limit resets are tracked in the journal once a candidate consumes them.
        for state in self.discovery.values_mut() {
            state.checked.retain(|_, check| {
                matches!(
                    check.outcome,
                    RouteCheckOutcome::Ineligible { kind, .. }
                        if kind != RouteIneligibleKind::RateLimited
                ) && check.expires_at.is_none_or(|expiry| now_inst < expiry)
            });
        }

        // Step 4: Reconcile any newly terminal worktrees.
        self.run_cleanup_reconciliation().await;

        // Persist service metadata snapshot for offline status reads.
        self.persist_service_meta().await;
    }

    async fn persist_service_meta(&self) {
        let _ = self
            .journal
            .update_service_meta(ServiceMetaRecord {
                workflow_digest: Some(self.workflow_digest.as_str().to_owned()),
                last_poll_at: self.last_poll_at,
                last_candidate_error: self.last_candidate_error.clone(),
                last_refresh_error: self.last_refresh_error.clone(),
                last_reload_at: self.last_reload_at,
                last_reload_error: self.last_reload_error.clone(),
                pending_reload_authorization: self.pending_reload_authorization.clone(),
                global_mode: None,
                project_mode: None,
                updated_at: Some(self.clock.now_utc()),
            })
            .await;
    }

    async fn run_cleanup_reconciliation(&mut self) -> CleanupReport {
        let Some(ctx) = self.cleanup_context.clone() else {
            return CleanupReport::default();
        };
        let active_ids: HashSet<TaskId> = self.active_workers.keys().cloned().collect();
        let retained = match self.tracker.retained_plan_worktrees().await {
            Ok(ids) => ids,
            Err(err) => {
                warn!(error = %err, "cleanup deferred: could not establish plan ownership");
                return CleanupReport::default();
            }
        };
        let report = reconcile_terminal_worktrees(
            &self.journal,
            self.tracker_id(),
            &active_ids,
            &retained,
            &ctx,
            None,
            self.clock.now_utc(),
        )
        .await;
        self.last_cleanup = Some(report.clone());
        report
    }

    async fn start_reload(
        &mut self,
        candidate: Result<Workflow, String>,
        reply: oneshot::Sender<ReloadOutcome>,
    ) {
        let candidate = match candidate {
            Ok(workflow) => workflow,
            Err(error) => {
                warn!(error = %error, "workflow reload rejected (invalid candidate); keeping last valid configuration");
                self.last_reload_error = Some(error.clone());
                self.persist_service_meta().await;
                let _ = reply.send(ReloadOutcome::RejectedInvalid {
                    active_digest: self.workflow_digest.clone(),
                    error,
                });
                return;
            }
        };

        if self.pending_reload.is_some() {
            let _ = reply.send(ReloadOutcome::RejectedUnauthorized {
                active_digest: self.workflow_digest.clone(),
                reasons: Vec::new(),
                error: "another workflow reload is awaiting authorization".to_owned(),
            });
            return;
        }

        if candidate.digest == self.workflow_digest {
            self.last_reload_error = None;
            self.pending_reload_authorization = None;
            self.persist_service_meta().await;
            let _ = reply.send(ReloadOutcome::Unchanged);
            return;
        }

        match check_permission_expansion(&self.config, &candidate.config) {
            PermissionChange::UnchangedOrNarrowed => {
                let outcome = self.publish_reload(candidate, false).await;
                self.run_tick().await;
                let _ = reply.send(outcome);
            }
            PermissionChange::Expanded { reasons } => {
                self.pending_reload_authorization = Some(reasons.join("; "));
                self.last_reload_error = None;
                self.persist_service_meta().await;

                let authorizer = self.reload_authorizer.clone();
                let active = self.config.clone();
                let config = candidate.config.clone();
                let expansion_reasons = reasons.clone();
                self.pending_reload = Some(PendingReload {
                    candidate,
                    reasons,
                    reply,
                });
                self.reload_jobs.spawn(async move {
                    authorizer
                        .authorize_reload(&active, &config, &expansion_reasons)
                        .await
                });
            }
        }
    }

    async fn finish_reload(&mut self, pending: PendingReload, authorization: Result<(), String>) {
        let PendingReload {
            candidate,
            reasons,
            reply,
        } = pending;
        let outcome = match authorization {
            Ok(()) => {
                let outcome = self.publish_reload(candidate, true).await;
                self.run_tick().await;
                outcome
            }
            Err(error) => {
                warn!(
                    reasons = ?reasons,
                    error = %error,
                    "workflow reload expands permissions and failed authorization; keeping last valid configuration"
                );
                self.last_reload_error = Some(error.clone());
                self.persist_service_meta().await;
                ReloadOutcome::RejectedUnauthorized {
                    active_digest: self.workflow_digest.clone(),
                    reasons,
                    error,
                }
            }
        };
        let _ = reply.send(outcome);
    }

    async fn publish_reload(&mut self, candidate: Workflow, reauthorized: bool) -> ReloadOutcome {
        let now_utc = self.clock.now_utc();
        let rechecked = if reauthorized {
            reload_providers_to_check(&self.config, &candidate.config)
        } else {
            Default::default()
        };
        let old_digest = self.workflow_digest.clone();
        let new_digest = candidate.digest.clone();
        self.discovery_jobs.abort_all();
        self.discovery.retain(|_, state| {
            // Keep ownership until the old check joins, even if the same digest returns.
            let in_flight = state.in_flight.take().map(|mut probe| {
                probe.revision = None;
                probe
            });
            *state = ProviderDiscovery {
                in_flight,
                ..ProviderDiscovery::default()
            };
            state.in_flight.is_some()
        });
        self.config = Arc::new(candidate.config.clone());
        self.workflow_digest = new_digest.clone();
        if let Some(ctx) = self.cleanup_context.as_mut() {
            ctx.workspace_root = candidate.config.workspace.root.clone();
            ctx.workflow_digest = new_digest.clone();
            ctx.hooks = candidate.config.hooks.clone();
        }
        let revoked_routes: Vec<_> = self
            .active_workers
            .iter()
            .filter(|(_, worker)| {
                !worker.in_verifying
                    && !self
                        .config
                        .provider(&worker.route.provider)
                        .is_some_and(|config| {
                            config.authorized
                                && worker.route.matches_config(config)
                                && config.allows_mode(worker.mode)
                        })
            })
            .map(|(task_id, worker)| (task_id.clone(), worker.route.provider.clone()))
            .collect();
        for (task_id, provider) in revoked_routes {
            self.signal_worker_stop(
                &task_id,
                StopIntent::NewlyUnroutable {
                    reason: format!(
                        "workflow reload no longer authorizes the pinned route for `{provider}`"
                    ),
                },
            )
            .await;
        }

        self.route_diagnostics.clear();
        self.pending_fallbacks.clear();
        if !rechecked.is_empty()
            && let Ok(statuses) = self.journal.list_provider_statuses().await
        {
            for ps in statuses {
                if ps.health == ProviderHealth::Suspended
                    && rechecked
                        .iter()
                        .any(|provider| provider.as_str() == ps.provider)
                {
                    let _ = self
                        .journal
                        .set_provider_status(&ps.provider, ProviderHealth::Ok, None, None, now_utc)
                        .await;
                }
            }
        }
        self.active_workflow = Some(Arc::new(candidate));
        self.last_reload_at = Some(now_utc);
        self.last_reload_error = None;
        self.pending_reload_authorization = None;
        self.persist_service_meta().await;

        info!(
            old_digest = %old_digest,
            new_digest = %new_digest,
            reauthorized,
            "published reloaded workflow snapshot"
        );
        ReloadOutcome::Published {
            old_digest,
            new_digest,
            reauthorized,
        }
    }

    async fn process_deadlines(&mut self, now_inst: Instant) {
        let mut to_stop: Vec<(TaskId, StopIntent)> = Vec::new();
        for (task_id, worker) in &self.active_workers {
            if worker.stop_intent.is_some() {
                continue;
            }
            let elapsed = now_inst.saturating_duration_since(worker.started_at);
            if elapsed >= worker.remaining_task_timeout {
                to_stop.push((task_id.clone(), StopIntent::TaskBudgetTimeout));
                continue;
            }
            if !worker.in_verifying {
                let idle = now_inst.saturating_duration_since(worker.last_activity);
                if idle >= worker.inactivity_timeout {
                    to_stop.push((task_id.clone(), StopIntent::StallTimeout));
                }
            }
        }
        for (task_id, intent) in to_stop {
            self.signal_worker_stop(&task_id, intent).await;
        }
    }

    async fn refresh_active_workers(&mut self) {
        let active_ids: Vec<TaskId> = self.active_workers.keys().cloned().collect();
        if active_ids.is_empty() {
            return;
        }

        match self.tracker.by_ids(&active_ids).await {
            Err(err) => {
                // SPEC: Refresh failure keeps existing workers under their deadlines.
                warn!(error = %err, active_count = active_ids.len(), "active ID refresh failed; keeping workers under deadlines");
                self.last_refresh_error = Some(err.to_string());
            }
            Ok(refreshed) => {
                self.last_refresh_error = None;
                let by_id: HashMap<TaskId, Task> =
                    refreshed.into_iter().map(|t| (t.id.clone(), t)).collect();

                let mut stops: Vec<(TaskId, StopIntent)> = Vec::new();
                for task_id in active_ids {
                    let already_stopping = self
                        .active_workers
                        .get(&task_id)
                        .is_some_and(|w| w.stop_intent.is_some());
                    if already_stopping {
                        continue;
                    }

                    match by_id.get(&task_id) {
                        None => {
                            // Omission on successful refresh means missing.
                            stops.push((task_id, StopIntent::MissingOnRefresh));
                        }
                        Some(task) => {
                            if task.state.is_terminal() || !task.state.is_active() {
                                stops.push((
                                    task_id,
                                    StopIntent::ExternalTerminal { state: task.state },
                                ));
                            } else if !task.dispatchability.is_eligible() {
                                let reason = task
                                    .dispatchability
                                    .reason()
                                    .unwrap_or("ineligible in tracker")
                                    .to_owned();
                                stops.push((task_id, StopIntent::NewlyUnroutable { reason }));
                            } else if !has_required_labels(
                                task,
                                &self.config.tracker.required_labels,
                            ) {
                                stops.push((
                                    task_id,
                                    StopIntent::NewlyUnroutable {
                                        reason: format!(
                                            "missing required labels: {:?}",
                                            self.config.tracker.required_labels
                                        ),
                                    },
                                ));
                            } else if let Some(worker) = self.active_workers.get_mut(&task_id) {
                                worker.tracker_state = task.state;
                            }
                        }
                    }
                }

                for (task_id, intent) in stops {
                    self.signal_worker_stop(&task_id, intent).await;
                }
            }
        }
    }

    async fn record_ineligible_route(&mut self, status: TaskRouteStatus) {
        let unchanged = self
            .route_diagnostics
            .get(&status.task_id)
            .is_some_and(|prev| {
                prev.provider == status.provider
                    && prev.matched_rule == status.matched_rule
                    && prev.eligible == status.eligible
                    && prev.ineligible_kind == status.ineligible_kind
                    && prev.reason == status.reason
            });
        if !unchanged {
            let _ = self
                .journal
                .record_route_status(self.tracker_id(), status.clone())
                .await;
            self.route_diagnostics
                .insert(status.task_id.clone(), status);
        }
    }

    async fn select_dispatch_route(
        &mut self,
        task: &Task,
        primary: ResolvedRoute,
        journal_record: Option<&JournalTaskRecord>,
        mode: ExecutionMode,
        availability: &mut RouteAvailability,
    ) -> Option<(
        ResolvedRoute,
        Option<AuthorizedExecution>,
        Option<FallbackDecision>,
        Option<FallbackHandoff>,
    )> {
        let pinned = journal_record.is_some_and(|record| record.pinned_route.is_some());
        let durable_transfer =
            journal_record.and_then(|record| record.pending_fallback_transfer.as_ref());
        let config = self.config.clone();
        let pending = self.pending_fallbacks.remove(&task.id).filter(|pending| {
            let transfer_matches = match (pending.transfer.as_ref(), durable_transfer) {
                (Some(a), Some(b)) => a.failed_generation == b.failed_generation,
                (None, None) => !pinned,
                _ => false,
            };
            transfer_matches
                && pending.task_revision == task.revision
                && pending.mode == mode
                && (durable_transfer.is_some() || pending.primary == primary)
        });
        let mut evaluation = if let Some(pending) = pending {
            pending
        } else if let Some(transfer) = durable_transfer {
            let policy = config.routing.fallback_for(task.category.as_ref());
            if !policy.permits(transfer.trigger_class) {
                self.record_ineligible_route(TaskRouteStatus::ineligible(
                    task.id.clone(),
                    task.identifier.clone(),
                    Some(&transfer.failed_route),
                    RouteIneligibleKind::Unauthorized,
                    format!(
                        "workflow configuration no longer permits fallback for `{}` after `{}`{}",
                        transfer.failed_route.provider,
                        transfer.trigger_class,
                        pinned_route_retry_hint(journal_record),
                    ),
                    self.clock.now_utc(),
                ))
                .await;
                return None;
            }
            PendingFallback {
                task_revision: task.revision,
                primary: transfer.primary_route.clone(),
                mode,
                trigger: transfer.trigger_class,
                trigger_reason: transfer.trigger_reason.clone(),
                excluded: Vec::new(),
                transfer: Some(transfer.clone()),
            }
        } else {
            let failure = match self
                .check_dispatch_route(
                    task,
                    &primary,
                    mode,
                    pinned_route_retry_hint(journal_record),
                    availability,
                )
                .await
            {
                DispatchRouteCheck::Pending => return None,
                DispatchRouteCheck::Eligible(execution) => {
                    return Some((primary, execution, None, None));
                }
                DispatchRouteCheck::Ineligible(failure) => failure,
            };
            let policy = config.routing.fallback_for(task.category.as_ref());
            // A task-level pin survives automatic retries and restart, even when no worker is active.
            let Some(trigger) = failure
                .trigger
                .filter(|&trigger| !pinned && policy.permits(trigger))
            else {
                self.record_ineligible_route(TaskRouteStatus::ineligible(
                    task.id.clone(),
                    task.identifier.clone(),
                    Some(&primary),
                    failure.candidate.kind,
                    failure.candidate.reason,
                    self.clock.now_utc(),
                ))
                .await;
                return None;
            };
            let trigger_reason = if failure.candidate.kind == RouteIneligibleKind::RateLimited {
                availability
                    .providers
                    .get(primary.provider.as_str())
                    .and_then(|record| record.status.reason.clone())
                    .unwrap_or(failure.candidate.reason)
            } else {
                failure.candidate.reason
            };
            PendingFallback {
                task_revision: task.revision,
                primary: primary.clone(),
                mode,
                trigger,
                trigger_reason,
                excluded: Vec::new(),
                transfer: None,
            }
        };

        let evaluation_primary = evaluation.primary.clone();
        let routes =
            ordered_fallback_routes(&config, task, &evaluation_primary, evaluation.trigger)?;
        let mut chosen = None;
        for candidate in routes.skip(evaluation.excluded.len()) {
            let route = match candidate {
                Ok(route) => route,
                Err(primary_excluded) => {
                    evaluation.excluded.push(primary_excluded);
                    continue;
                }
            };
            if let Some(prior_failure) = evaluation.transfer.as_ref().and_then(|transfer| {
                transfer
                    .failed_providers
                    .iter()
                    .find(|failed| failed.provider == route.provider)
            }) {
                evaluation.excluded.push(prior_failure.clone());
                continue;
            }
            match self
                .check_dispatch_route(task, &route, mode, "", availability)
                .await
            {
                // Keep observed exclusions while discovery spans ticks. Rechecking them could
                // discard a later provider's fresh result when an earlier probe's cache expires.
                DispatchRouteCheck::Pending => {
                    self.pending_fallbacks.insert(task.id.clone(), evaluation);
                    return None;
                }
                DispatchRouteCheck::Ineligible(failure) => {
                    evaluation.excluded.push(failure.candidate)
                }
                DispatchRouteCheck::Eligible(execution) => {
                    chosen = Some((route, execution));
                    break;
                }
            }
        }

        let now = self.clock.now_utc();
        let failed_provider_route = evaluation
            .transfer
            .as_ref()
            .map_or(&evaluation.primary, |transfer| &transfer.failed_route);
        let decision = FallbackDecision::new(
            task.id.clone(),
            failed_provider_route.provider.clone(),
            evaluation.trigger,
            evaluation.trigger_reason.clone(),
            chosen.as_ref().map(|(route, _)| route.clone()),
            evaluation.excluded,
            now,
        );
        if let Some((route, execution)) = chosen {
            let handoff = evaluation.transfer.as_ref().map(|transfer| {
                FallbackHandoff::new(
                    transfer.failed_route.provider.clone(),
                    transfer.trigger_class,
                    &transfer.trigger_reason,
                    transfer.prior_attempts,
                    transfer.failed_generation,
                )
            });
            return Some((route, execution, Some(decision), handoff));
        }
        let status = TaskRouteStatus::ineligible(
            task.id.clone(),
            task.identifier.clone(),
            Some(failed_provider_route),
            RouteIneligibleKind::FallbackExhausted,
            decision
                .stop_reason
                .clone()
                .expect("exhausted fallback has a stop reason"),
            now,
        );
        if let Err(error) = self
            .journal
            .record_fallback_exhaustion(self.tracker_id(), status.clone(), decision)
            .await
        {
            warn!(task_id = %task.id, %error, "failed to persist exhausted fallback");
        }
        self.route_diagnostics.insert(task.id.clone(), status);
        None
    }

    async fn check_dispatch_route(
        &mut self,
        task: &Task,
        route: &ResolvedRoute,
        mode: ExecutionMode,
        retry_hint: &str,
        availability: &mut RouteAvailability,
    ) -> DispatchRouteCheck {
        let provider = match availability.check(&self.config, route, mode, retry_hint) {
            Ok(config) => config,
            Err(failure) => return DispatchRouteCheck::Ineligible(failure),
        };
        if let Some(reason) = self.route_capacity_reason(task, route, provider) {
            return DispatchRouteCheck::Ineligible(RouteRejection::new(
                route,
                RouteIneligibleKind::AtCapacity,
                reason,
            ));
        }
        let quota_group = provider.quota_group.clone();
        let Some(outcome) = self.route_check(&route.provider, provider.clone(), mode) else {
            return DispatchRouteCheck::Pending;
        };
        match outcome {
            RouteCheckOutcome::Eligible { execution, .. } => {
                DispatchRouteCheck::Eligible(execution)
            }
            RouteCheckOutcome::Transient { reason } => {
                let mut failure =
                    RouteRejection::new(route, RouteIneligibleKind::Unavailable, reason);
                failure.trigger = Some(FailureClass::Transient);
                DispatchRouteCheck::Ineligible(failure)
            }
            RouteCheckOutcome::Ineligible {
                kind,
                reason,
                rate_limit_reset_at,
                suspend_provider,
                limits,
            } => {
                let mut failure = RouteRejection::new(route, kind, reason);
                let now = self.clock.now_utc();
                let result = if kind == RouteIneligibleKind::RateLimited {
                    failure.candidate.quota_group = quota_group.clone();
                    self.record_rate_limit(
                        &route.provider,
                        quota_group,
                        &failure.candidate.reason,
                        rate_limit_reset_at,
                        limits,
                        now,
                    )
                    .await
                } else if suspend_provider {
                    let status = ProviderStatus {
                        provider: route.provider.as_str().to_owned(),
                        health: ProviderHealth::Suspended,
                        reason: Some(failure.candidate.reason.clone()),
                        rate_limit_reset_at: None,
                        updated_at: now,
                        limits,
                    };
                    self.journal
                        .store_provider_status(status.clone(), failure.trigger, None)
                        .await
                        .map(|()| (status, None))
                } else {
                    return DispatchRouteCheck::Ineligible(failure);
                };
                match result {
                    Ok((status, cooldown)) => {
                        availability.providers.insert(
                            status.provider.clone(),
                            RoutingProviderStatus {
                                status,
                                precheck_failure: failure.trigger,
                            },
                        );
                        if let Some(cooldown) = cooldown
                            && cooldown.reset_at.is_none_or(|reset| reset > now)
                        {
                            availability
                                .quota_groups
                                .insert(cooldown.quota_group.clone(), cooldown);
                        }
                    }
                    Err(error) => {
                        warn!(provider = %route.provider, %error, "failed to persist pre-dispatch provider status");
                        return DispatchRouteCheck::Pending;
                    }
                }
                DispatchRouteCheck::Ineligible(failure)
            }
        }
    }

    fn route_capacity_reason(
        &self,
        task: &Task,
        route: &ResolvedRoute,
        config: &ProviderConfig,
    ) -> Option<String> {
        if self.active_workers.len() >= self.config.agent.max_concurrent_agents as usize {
            return Some(format!(
                "global concurrency capacity reached ({}/{})",
                self.active_workers.len(),
                self.config.agent.max_concurrent_agents,
            ));
        }
        if let Some(limit) = config.max_concurrent_agents {
            let active = self
                .active_workers
                .values()
                .filter(|worker| worker.route.provider == route.provider)
                .count();
            if active >= limit as usize {
                return Some(format!(
                    "provider `{}` is at capacity ({active}/{limit})",
                    route.provider
                ));
            }
        }
        if let Some(&limit) = self
            .config
            .agent
            .max_concurrent_agents_by_state
            .get(task.state.as_str())
        {
            let active = self
                .active_workers
                .values()
                .filter(|worker| worker.tracker_state == task.state)
                .count();
            if active >= limit as usize {
                return Some(format!(
                    "state `{}` concurrency capacity reached ({active}/{limit})",
                    task.state
                ));
            }
        }
        None
    }

    async fn record_rate_limit(
        &self,
        provider: &ProviderId,
        quota_group: Option<QuotaGroupId>,
        reason: &str,
        reset_at: Option<DateTime<Utc>>,
        limits: Option<ProviderLimitSnapshot>,
        now: DateTime<Utc>,
    ) -> Result<(ProviderStatus, Option<QuotaCooldown>), JournalError> {
        let reset_at = reset_at
            .unwrap_or_else(|| now + ChronoDuration::seconds(UNKNOWN_RATE_LIMIT_RECHECK_SECS));
        let status = ProviderStatus {
            provider: provider.as_str().to_owned(),
            health: ProviderHealth::RateLimited,
            reason: Some(reason.to_owned()),
            rate_limit_reset_at: Some(reset_at),
            updated_at: now,
            limits,
        };
        let cooldown = quota_group.map(|quota_group| QuotaCooldown {
            quota_group,
            source_provider: provider.clone(),
            reason: reason.to_owned(),
            reset_at: Some(reset_at),
            updated_at: now,
        });
        self.journal
            .store_provider_status(status.clone(), None, cooldown.clone())
            .await?;
        Ok((status, cooldown))
    }

    fn route_check(
        &mut self,
        provider: &ProviderId,
        config: ProviderConfig,
        mode: ExecutionMode,
    ) -> Option<RouteCheckOutcome> {
        let state = self.discovery.entry(provider.clone()).or_default();
        let now = self.clock.now_instant();
        if let Some(check) = state.checked.get(&mode)
            && check.expires_at.is_none_or(|expiry| now < expiry)
        {
            return Some(check.outcome.clone());
        }
        if let Some(cooldown) = &state.cooldown
            && cooldown.retry_at.is_none_or(|retry_at| now < retry_at)
        {
            return Some(RouteCheckOutcome::Transient {
                reason: cooldown.reason.clone(),
            });
        }
        if state.in_flight.is_none() {
            let checker = self.route_precheck.clone();
            let workflow = self.config.clone();
            let provider = provider.clone();
            let job = self.discovery_jobs.spawn(async move {
                checker
                    .check_route(&workflow, &provider, &config, mode)
                    .await
            });
            state.in_flight = Some(RouteProbe {
                id: job.id(),
                mode,
                revision: Some(self.workflow_digest.clone()),
            });
        }
        None
    }

    async fn finish_discovery(
        &mut self,
        result: Result<(Id, RouteCheckOutcome), JoinError>,
    ) -> bool {
        let id = result.as_ref().map_or_else(JoinError::id, |(id, _)| *id);
        let Some((provider, state)) = self
            .discovery
            .iter_mut()
            .find(|(_, state)| state.in_flight.as_ref().is_some_and(|probe| probe.id == id))
        else {
            return false;
        };
        let provider = provider.clone();
        let probe = state.in_flight.take().expect("matching discovery probe");
        if probe.revision.as_ref() != Some(&self.workflow_digest) {
            // The old slot is torn down. A tick may now start discovery for the new revision.
            return true;
        }
        let outcome = match result {
            Ok((_, outcome)) => outcome,
            Err(error) => {
                warn!(%error, "provider discovery task failed");
                RouteCheckOutcome::Ineligible {
                    kind: RouteIneligibleKind::Unavailable,
                    reason: "provider discovery task failed".to_owned(),
                    rate_limit_reset_at: None,
                    suspend_provider: true,
                    limits: None,
                }
            }
        };
        let observed_limits = match &outcome {
            RouteCheckOutcome::Eligible { limits, .. }
            | RouteCheckOutcome::Ineligible { limits, .. } => limits.clone(),
            RouteCheckOutcome::Transient { .. } => None,
        };
        if let RouteCheckOutcome::Transient { reason } = outcome {
            state.consecutive_failures = state.consecutive_failures.saturating_add(1);
            let seconds = compute_failure_backoff_seconds(
                state.consecutive_failures,
                self.config.agent.retry_base_backoff_seconds,
                self.config.agent.retry_max_backoff_seconds,
            );
            state.cooldown = Some(DiscoveryCooldown {
                retry_at: self
                    .clock
                    .now_instant()
                    .checked_add(Duration::from_secs(seconds)),
                reason,
            });
        } else {
            state.consecutive_failures = 0;
            state.cooldown = None;
            let expires_at = match outcome {
                RouteCheckOutcome::Ineligible { kind, .. }
                    if kind != RouteIneligibleKind::RateLimited =>
                {
                    self.clock.now_instant().checked_add(Duration::from_secs(
                        self.config.agent.retry_base_backoff_seconds,
                    ))
                }
                _ => None,
            };
            state.checked.insert(
                probe.mode,
                CheckedRoute {
                    outcome,
                    expires_at,
                },
            );
        }
        if let Some(limits) = observed_limits
            && let Err(error) = self.journal.record_provider_limits(&provider, limits).await
        {
            warn!(%provider, %error, "failed to persist advisory provider limits from discovery");
        }
        true
    }

    async fn fetch_and_dispatch_candidates(&mut self) {
        let now = self.clock.now_utc();

        // Load per-provider health/cooldown statuses and expire elapsed cooldowns independently.
        let mut availability = RouteAvailability::default();
        if let Ok(statuses) = self.journal.list_routing_provider_statuses().await {
            for mut record in statuses {
                let ps = &mut record.status;
                if ps.health == ProviderHealth::RateLimited
                    && let Some(reset_at) = ps.rate_limit_reset_at
                    && now >= reset_at
                {
                    let _ = self
                        .journal
                        .set_provider_status(&ps.provider, ProviderHealth::Ok, None, None, now)
                        .await;
                    ps.health = ProviderHealth::Ok;
                    ps.reason = None;
                    ps.rate_limit_reset_at = None;
                    ps.updated_at = now;
                }
                availability.providers.insert(ps.provider.clone(), record);
            }
        }

        if self
            .config
            .providers
            .values()
            .any(|provider| provider.quota_group.is_some())
        {
            match self.journal.list_active_quota_cooldowns(now).await {
                Ok(cooldowns) => {
                    availability.quota_groups = cooldowns
                        .into_iter()
                        .map(|cooldown| (cooldown.quota_group.clone(), cooldown))
                        .collect();
                }
                Err(error) => {
                    warn!(%error, "failed to read shared quota cooldowns");
                    return;
                }
            }
        }

        let candidates = match self.tracker.by_states(&[TrackerState::Open]).await {
            Ok(tasks) => {
                self.last_candidate_error = None;
                tasks
            }
            Err(err) => {
                warn!(error = %err, "candidate fetch failed; active workers unaffected");
                self.last_candidate_error = Some(err.to_string());
                return;
            }
        };

        let journal_rows = match self.journal.list_tasks(self.tracker_id()).await {
            Ok(rows) => rows,
            Err(err) => {
                warn!(error = %err, "failed to load journal records for admission");
                return;
            }
        };
        let journal_map: HashMap<TaskId, JournalTaskRecord> = journal_rows
            .into_iter()
            .map(|r| (r.task_id.clone(), r))
            .collect();

        // Filter candidates strictly by:
        // - tracker state Open
        // - adapter-computed dispatchability (NEVER duplicating blocker logic!)
        // - tracker.required_labels
        // - journal admission (unclaimed Queued or exact due RetryWait reservation)
        // - not already tracked in active_workers
        let mut eligible: Vec<(Task, Option<u64>)> = Vec::new();
        for task in candidates {
            if task.tracker_id != *self.tracker_id() {
                continue;
            }
            if !task.state.is_active() {
                continue;
            }
            if !task.dispatchability.is_eligible() {
                continue;
            }
            if !has_required_labels(&task, &self.config.tracker.required_labels) {
                continue;
            }
            if self.active_workers.contains_key(&task.id) {
                continue;
            }
            let journal_rec = journal_map.get(&task.id);
            let Some(expected_retry_gen) = admissible_journal_reservation(journal_rec, now) else {
                continue;
            };
            eligible.push((task, expected_retry_gen));
        }

        let candidate_ids: HashSet<TaskId> = eligible.iter().map(|(t, _)| t.id.clone()).collect();
        self.route_diagnostics
            .retain(|task_id, _| candidate_ids.contains(task_id));
        self.pending_fallbacks
            .retain(|task_id, _| candidate_ids.contains(task_id));

        // Deterministic ranking (priority 1..4 -> None, oldest created_at -> missing last, identifier asc).
        eligible.sort_by(|(a, _), (b, _)| compare_candidate_rank(a, b));

        let meta = self.journal.get_service_meta().await.unwrap_or_default();

        for (task, expected_retry_gen) in eligible {
            let journal_rec = journal_map.get(&task.id);

            // 1. Resolve route deterministically or keep the attempt's pinned route across
            //    retries, continuations, and restarts.
            let route = if let Some(pinned) = journal_rec.and_then(|r| r.pinned_route.as_ref()) {
                pinned.clone()
            } else {
                match resolve_task_route(&task, &self.config) {
                    Ok(route) => route,
                    Err(reason) => {
                        self.record_ineligible_route(TaskRouteStatus::ineligible(
                            task.id.clone(),
                            task.identifier.clone(),
                            None,
                            RouteIneligibleKind::NoRoute,
                            reason,
                            now,
                        ))
                        .await;
                        continue;
                    }
                }
            };

            let resolved_mode = resolve_effective_mode(
                journal_rec.and_then(|r| r.task_mode_override),
                meta.project_mode.or(self.config.interaction.mode),
                meta.global_mode,
            );
            let effective_mode = if let Some(rec) = journal_rec
                && rec.task_mode_override.is_some()
            {
                rec.effective_mode
            } else {
                resolved_mode.mode
            };
            let Some((route, prechecked_execution, fallback, fallback_handoff)) = self
                .select_dispatch_route(&task, route, journal_rec, effective_mode, &mut availability)
                .await
            else {
                continue;
            };

            // Commit the fallback decision with the claim so its generation identifies a real attempt.
            let claim_req = crate::journal::ClaimRequest {
                tracker_id: self.tracker_id().clone(),
                task_id: task.id.clone(),
                expected_tracker_revision: task.revision,
                expected_retry_generation: expected_retry_gen,
                required_labels: self.config.tracker.required_labels.clone(),
                workflow_digest: self.workflow_digest.clone(),
                max_task_turns: self.config.agent.max_task_turns,
                task_timeout_seconds: self.config.agent.task_timeout_seconds,
                resolved_route: Some(route.clone()),
                now: self.clock.now_utc(),
            };

            let receipt = match self
                .journal
                .claim_routed_task_atomic(claim_req, self.tracker.local_tx_hook(), fallback)
                .await
            {
                Ok(receipt) => receipt,
                Err(err) => {
                    debug!(task_id = %task.id, error = %err, "claim rejected during atomic revalidation");
                    continue;
                }
            };
            self.route_diagnostics.remove(&task.id);

            let total_allowed_turns = self
                .config
                .agent
                .max_task_turns
                .saturating_add(receipt.record.extra_turns_allowance);
            let remaining_task_turns =
                total_allowed_turns.saturating_sub(receipt.record.task_turns_used);
            let total_allowed_ms = self
                .config
                .agent
                .task_timeout_seconds
                .saturating_add(receipt.record.extra_seconds_allowance)
                .saturating_mul(1000);
            let remaining_ms = total_allowed_ms.saturating_sub(receipt.record.active_execution_ms);
            let remaining_task_timeout = Duration::from_millis(remaining_ms.max(1));
            let inactivity_timeout =
                Duration::from_secs(self.config.agent.inactivity_timeout_seconds);

            let (cmd_tx, cmd_rx) = mpsc::channel(WORKER_CMD_CHANNEL_CAPACITY);
            let now_inst = self.clock.now_instant();
            self.active_workers.insert(
                task.id.clone(),
                ActiveWorker {
                    chain: task.chain,
                    task_id: task.id.clone(),
                    identifier: task.identifier.clone(),
                    tracker_state: task.state,
                    category: task.category.clone(),
                    generation: receipt.generation,
                    stage: receipt.stage,
                    route: route.clone(),
                    quota_group: self
                        .config
                        .provider(&route.provider)
                        .and_then(|config| config.quota_group.clone()),
                    mode: effective_mode,
                    started_at: now_inst,
                    last_activity: now_inst,
                    inactivity_timeout,
                    remaining_task_timeout,
                    in_verifying: false,
                    cmd_tx,
                    stop_intent: None,
                },
            );

            let controller_feedback = match (
                fallback_handoff
                    .as_ref()
                    .map(FallbackHandoff::format_feedback),
                receipt.record.controller_feedback.as_deref(),
            ) {
                (Some(handoff_text), Some(existing)) => Some(redact_and_bound(
                    &format!("{handoff_text}\n\n{}", redact_and_bound(existing, 2048)),
                    4096,
                )),
                (Some(handoff_text), None) => Some(handoff_text),
                (None, Some(existing)) => Some(existing.to_owned()),
                (None, None) => None,
            };

            let launch = WorkerLaunch {
                tracker_id: self.tracker_id().clone(),
                task_id: task.id.clone(),
                task: task.clone(),
                generation: receipt.generation,
                attempt: receipt.attempt,
                workflow_digest: self.workflow_digest.clone(),
                workflow: self.active_workflow.clone(),
                base_commit: receipt.record.base_commit.clone(),
                worktree_path: receipt.record.worktree_path.clone(),
                worktree_identity: receipt.record.worktree_identity.clone(),
                controller_feedback,
                remaining_task_turns,
                session_max_turns: self.config.agent.max_turns,
                inactivity_timeout,
                remaining_task_timeout,
                effective_mode,
                owner: receipt.record.owner,
                journal_revision: receipt.record.journal_revision,
                approval_grant: receipt.record.approval_grant.clone(),
                learn_state: receipt.record.learn_state.clone(),
                resolved_route: route.clone(),
                prechecked_execution,
                fallback_handoff,
            };

            info!(
                task_id = %launch.task_id,
                identifier = %launch.task.identifier,
                generation = launch.generation,
                attempt = %launch.attempt,
                provider = %launch.resolved_route.provider,
                matched_rule = %launch.resolved_route.matched_rule,
                "dispatching claimed generation"
            );

            if let Err(err) = self
                .spawner
                .spawn(
                    launch,
                    cmd_rx,
                    self.event_tx.clone(),
                    self.progress_tx.clone(),
                )
                .await
            {
                let _ = self
                    .event_tx
                    .send(WorkerEventEnvelope {
                        tracker_id: self.tracker_id().clone(),
                        task_id: task.id.clone(),
                        generation: receipt.generation,
                        event: WorkerEvent::Failed {
                            error: err,
                            teardown_receipt: None,
                        },
                    })
                    .await;
            }
        }
    }

    async fn signal_worker_stop(&mut self, task_id: &TaskId, intent: StopIntent) {
        let reason = intent.describe();
        let Some(worker) = self.active_workers.get_mut(task_id) else {
            return;
        };
        // Cancellation takes precedence over any other non-cancel stop intent.
        let is_cancel = matches!(intent, StopIntent::OperatorCancel { .. });
        if worker.stop_intent.is_some() && !is_cancel {
            return;
        }
        worker.stop_intent = Some(intent.clone());
        self.recent_stop_reasons
            .insert(task_id.as_str().to_owned(), reason.clone());

        let cmd = match intent {
            StopIntent::Shutdown { reason } => WorkerCommand::Shutdown { reason },
            _ => WorkerCommand::Cancel { reason },
        };
        let _ = worker.cmd_tx.send(cmd).await;
    }

    fn handle_progress(&mut self, progress: ProgressEvent) {
        if let Some(worker) = self.active_workers.get_mut(&progress.task_id)
            && worker.generation == progress.generation
        {
            worker.last_activity = self.clock.now_instant();
        }
    }

    /// Processes a lossless worker event envelope. Returns `true` if a worker slot was freed.
    async fn handle_worker_event(&mut self, envelope: WorkerEventEnvelope) -> bool {
        let now_utc = self.clock.now_utc();
        let now_inst = self.clock.now_instant();

        // Reject stale generation events immediately (SPEC §Scheduling and persistence).
        let Some(worker_gen) = self
            .active_workers
            .get(&envelope.task_id)
            .map(|w| w.generation)
        else {
            debug!(
                task_id = %envelope.task_id,
                generation = envelope.generation,
                "ignoring worker event for inactive/unknown task"
            );
            return false;
        };
        if worker_gen != envelope.generation {
            debug!(
                task_id = %envelope.task_id,
                event_gen = envelope.generation,
                active_gen = worker_gen,
                "ignoring stale generation worker event"
            );
            return false;
        }

        if let Some(worker) = self.active_workers.get_mut(&envelope.task_id) {
            worker.last_activity = now_inst;
        }

        let stop_intent = self
            .active_workers
            .get(&envelope.task_id)
            .and_then(|w| w.stop_intent.clone());

        // Cancellation takes precedence over queued success!
        if let Some(StopIntent::OperatorCancel { reason }) = stop_intent.clone()
            && !matches!(
                envelope.event,
                WorkerEvent::TeardownComplete { .. }
                    | WorkerEvent::UsageUpdated { .. }
                    | WorkerEvent::Blocked { fenced: true, .. }
            )
        {
            let worker_closed = self
                .active_workers
                .get(&envelope.task_id)
                .is_some_and(|w| w.cmd_tx.is_closed());
            let terminal_race_receipt = match &envelope.event {
                WorkerEvent::Failed {
                    teardown_receipt, ..
                }
                | WorkerEvent::BudgetExhausted {
                    teardown_receipt, ..
                } => Some(teardown_receipt.clone()),
                WorkerEvent::VerificationPassed { .. }
                | WorkerEvent::VerificationFailed { .. }
                | WorkerEvent::SessionRecheckRequested { .. }
                | WorkerEvent::Blocked { .. } => Some(None),
                WorkerEvent::TurnCompleted { .. } if worker_closed => Some(None),
                _ => None,
            };
            if let Some(receipt) = terminal_race_receipt {
                let elapsed_ms = self.remove_worker_elapsed_ms(&envelope.task_id, now_inst);
                let _ = self
                    .journal
                    .finalize_cancel_atomic(
                        &envelope.tracker_id,
                        &envelope.task_id,
                        envelope.generation,
                        reason,
                        elapsed_ms,
                        receipt,
                        self.tracker.local_tx_hook(),
                        now_utc,
                    )
                    .await;
                return true;
            }
            debug!(
                task_id = %envelope.task_id,
                generation = envelope.generation,
                "ignoring non-teardown event while OperatorCancel is in flight"
            );
            return false;
        }

        match envelope.event {
            WorkerEvent::Prepared {
                base_commit,
                worktree_path,
                worktree_identity,
            } => {
                let _ = self
                    .journal
                    .mark_prepared(
                        &envelope.tracker_id,
                        &envelope.task_id,
                        envelope.generation,
                        base_commit,
                        worktree_path,
                        worktree_identity,
                        now_utc,
                    )
                    .await;
                false
            }
            WorkerEvent::SessionOpened {
                session_id,
                thread_id,
            } => {
                let _ = self
                    .journal
                    .record_session_opened(
                        &envelope.tracker_id,
                        &envelope.task_id,
                        envelope.generation,
                        session_id,
                        thread_id,
                        now_utc,
                    )
                    .await;
                false
            }
            WorkerEvent::TurnStarted { turn_id, thread_id } => {
                let res = self
                    .journal
                    .reserve_turn(
                        &envelope.tracker_id,
                        &envelope.task_id,
                        envelope.generation,
                        turn_id,
                        thread_id,
                        self.config.agent.max_task_turns,
                        now_utc,
                    )
                    .await;
                if let Err(JournalError::BudgetExhausted { .. }) = res {
                    self.signal_worker_stop(&envelope.task_id, StopIntent::TaskBudgetTimeout)
                        .await;
                }
                false
            }
            WorkerEvent::UsageUpdated {
                thread_id,
                snapshot,
            } => {
                let active_meta = self.active_workers.get(&envelope.task_id).map(|worker| {
                    (
                        worker.route.provider.clone(),
                        worker.quota_group.clone(),
                        worker.stage,
                    )
                });
                let _ = self
                    .journal
                    .record_routed_thread_usage_with_stage(
                        &envelope.tracker_id,
                        &envelope.task_id,
                        &thread_id,
                        snapshot,
                        active_meta
                            .as_ref()
                            .map(|(provider, group, _)| (provider, group.as_ref())),
                        active_meta.as_ref().map(|(_, _, stage)| *stage),
                        now_utc,
                    )
                    .await;
                false
            }
            WorkerEvent::TurnCompleted { turn_id, outcome } => match outcome {
                TurnOutcome::Completed { final_result } => {
                    let _ = self
                        .journal
                        .append_event(
                            &envelope.tracker_id,
                            &envelope.task_id,
                            Some(envelope.generation),
                            None,
                            Some(turn_id),
                            "info",
                            "turn_completed",
                            format!(
                                "turn completed ({:?}): {}",
                                final_result.status, final_result.summary
                            ),
                            now_utc,
                        )
                        .await;
                    if final_result.status == FinalResultStatus::Blocked {
                        let elapsed_ms = self.remove_worker_elapsed_ms(&envelope.task_id, now_inst);
                        let _ = self
                            .journal
                            .enter_blocked(
                                &envelope.tracker_id,
                                &envelope.task_id,
                                Some(envelope.generation),
                                final_result.summary,
                                false,
                                elapsed_ms,
                                None,
                                now_utc,
                            )
                            .await;
                        return true;
                    }
                    false
                }
                TurnOutcome::Interrupted { reason } => {
                    let _ = self
                        .journal
                        .append_event(
                            &envelope.tracker_id,
                            &envelope.task_id,
                            Some(envelope.generation),
                            None,
                            Some(turn_id),
                            "info",
                            "turn_interrupted",
                            reason,
                            now_utc,
                        )
                        .await;
                    false
                }
                TurnOutcome::Failed { error } => {
                    self.handle_worker_failure(
                        envelope.tracker_id,
                        envelope.task_id,
                        envelope.generation,
                        error,
                        None,
                        now_utc,
                        now_inst,
                    )
                    .await;
                    true
                }
            },
            WorkerEvent::SessionRecheckRequested { summary } => {
                let elapsed_ms = self.remove_worker_elapsed_ms(&envelope.task_id, now_inst);
                let _ = self
                    .journal
                    .schedule_continuation_recheck(
                        &envelope.tracker_id,
                        &envelope.task_id,
                        envelope.generation,
                        summary,
                        elapsed_ms,
                        now_utc,
                    )
                    .await;
                true
            }
            WorkerEvent::ReadyForVerification {
                summary: _,
                teardown_receipt,
            } => {
                if let Some(worker) = self.active_workers.get_mut(&envelope.task_id) {
                    worker.in_verifying = true;
                }
                let _ = self
                    .journal
                    .enter_verifying(
                        &envelope.tracker_id,
                        &envelope.task_id,
                        envelope.generation,
                        teardown_receipt,
                        now_utc,
                    )
                    .await;
                false
            }
            WorkerEvent::VerificationPassed {
                worktree_content_digest,
                evidence_path,
                summary,
            } => {
                let auto_accept = self
                    .active_workers
                    .get(&envelope.task_id)
                    .filter(|w| {
                        w.chain.is_some_and(|p| p.has_successor()) && evidence_path.is_some()
                    })
                    .and_then(|_| self.tracker.local_tx_hook());
                let elapsed_ms = self.remove_worker_elapsed_ms(&envelope.task_id, now_inst);
                if let Some(hook) = auto_accept {
                    if let Err(err) = self
                        .journal
                        .finish_verification(
                            &envelope.tracker_id,
                            &envelope.task_id,
                            envelope.generation,
                            worktree_content_digest.clone(),
                            evidence_path.clone(),
                            Some(hook),
                            summary.clone(),
                            elapsed_ms,
                            now_utc,
                        )
                        .await
                    {
                        warn!(
                            task_id = %envelope.task_id,
                            generation = envelope.generation,
                            error = %err,
                            "auto-accept failed during finish_verification; falling back to HumanReview"
                        );
                        if let Err(fallback_err) = self
                            .journal
                            .finish_verification(
                                &envelope.tracker_id,
                                &envelope.task_id,
                                envelope.generation,
                                worktree_content_digest,
                                evidence_path,
                                None,
                                summary,
                                elapsed_ms,
                                now_utc,
                            )
                            .await
                        {
                            error!(
                                task_id = %envelope.task_id,
                                generation = envelope.generation,
                                error = %fallback_err,
                                "failed to finalize verification into HumanReview after auto-accept failure"
                            );
                        }
                    }
                } else {
                    let _ = self
                        .journal
                        .finish_verification(
                            &envelope.tracker_id,
                            &envelope.task_id,
                            envelope.generation,
                            worktree_content_digest,
                            evidence_path,
                            None,
                            summary,
                            elapsed_ms,
                            now_utc,
                        )
                        .await;
                }
                true
            }
            WorkerEvent::VerificationFailed {
                command,
                exit_status,
                feedback,
            } => {
                let elapsed_ms = self.remove_worker_elapsed_ms(&envelope.task_id, now_inst);
                let reason =
                    format!("verification failed ({command:?}, exit {exit_status:?}): {feedback}");
                let _ = self
                    .journal
                    .record_verification_failure(
                        &envelope.tracker_id,
                        &envelope.task_id,
                        envelope.generation,
                        reason,
                        feedback,
                        self.config.agent.max_failure_retries,
                        self.config.agent.retry_base_backoff_seconds,
                        self.config.agent.retry_max_backoff_seconds,
                        self.config.agent.max_task_turns,
                        self.config.agent.task_timeout_seconds,
                        elapsed_ms,
                        None,
                        now_utc,
                    )
                    .await;
                true
            }
            WorkerEvent::Blocked { reason, fenced } => {
                let elapsed_ms = self.remove_worker_elapsed_ms(&envelope.task_id, now_inst);
                let _ = self
                    .journal
                    .enter_blocked(
                        &envelope.tracker_id,
                        &envelope.task_id,
                        Some(envelope.generation),
                        reason,
                        fenced,
                        elapsed_ms,
                        None,
                        now_utc,
                    )
                    .await;
                true
            }
            WorkerEvent::BudgetExhausted {
                reason,
                teardown_receipt,
            } => {
                let elapsed_ms = self.remove_worker_elapsed_ms(&envelope.task_id, now_inst);
                let _ = self
                    .journal
                    .enter_budget_exhausted(
                        &envelope.tracker_id,
                        &envelope.task_id,
                        Some(envelope.generation),
                        reason,
                        elapsed_ms,
                        teardown_receipt,
                        now_utc,
                    )
                    .await;
                true
            }
            WorkerEvent::RateLimitUpdated {
                reset_at,
                detail,
                active,
                limits,
            } => {
                // handle_worker_event rejects events for inactive tasks before dispatch.
                let Some(worker) = self.active_workers.get(&envelope.task_id) else {
                    warn!(task_id = %envelope.task_id, "rate-limit event for inactive worker ignored");
                    return true;
                };
                if active {
                    if let Err(error) = self
                        .record_rate_limit(
                            &worker.route.provider,
                            worker.quota_group.clone(),
                            &detail,
                            reset_at,
                            limits,
                            now_utc,
                        )
                        .await
                    {
                        warn!(provider = %worker.route.provider, %error, "failed to persist worker rate limit");
                    }
                } else if let Some(limits) = limits
                    && let Err(error) = self
                        .journal
                        .record_provider_limits(&worker.route.provider, limits)
                        .await
                {
                    warn!(provider = %worker.route.provider, %error, "failed to persist advisory provider limits");
                }
                false
            }
            WorkerEvent::Failed {
                error,
                teardown_receipt,
            } => {
                self.handle_worker_failure(
                    envelope.tracker_id,
                    envelope.task_id,
                    envelope.generation,
                    error,
                    teardown_receipt,
                    now_utc,
                    now_inst,
                )
                .await;
                true
            }
            WorkerEvent::ModeCheckpointApplied { new_mode, .. } => {
                let _ = self
                    .journal
                    .apply_pending_mode_checkpoint(
                        &envelope.tracker_id,
                        &envelope.task_id,
                        envelope.generation,
                        new_mode,
                        now_utc,
                    )
                    .await;
                false
            }
            WorkerEvent::ApprovalRequired {
                action,
                summary,
                detail,
                plan,
                teardown_receipt,
            } => {
                let _ = self.remove_worker_elapsed_ms(&envelope.task_id, now_inst);
                let task_rev = self
                    .journal
                    .get_task(&envelope.tracker_id, &envelope.task_id)
                    .await
                    .ok()
                    .flatten()
                    .and_then(|r| r.tracker_revision_at_claim)
                    .unwrap_or(1);
                let _ = self
                    .journal
                    .record_interaction_request(
                        &envelope.tracker_id,
                        &envelope.task_id,
                        envelope.generation,
                        InteractionRequestKind::Approval,
                        Some(action),
                        summary,
                        detail,
                        plan,
                        task_rev,
                        teardown_receipt,
                        now_utc,
                    )
                    .await;
                true
            }
            WorkerEvent::InputRequired {
                summary,
                detail,
                teardown_receipt,
            } => {
                let _ = self.remove_worker_elapsed_ms(&envelope.task_id, now_inst);
                let task_rev = self
                    .journal
                    .get_task(&envelope.tracker_id, &envelope.task_id)
                    .await
                    .ok()
                    .flatten()
                    .and_then(|r| r.tracker_revision_at_claim)
                    .unwrap_or(1);
                let _ = self
                    .journal
                    .record_interaction_request(
                        &envelope.tracker_id,
                        &envelope.task_id,
                        envelope.generation,
                        InteractionRequestKind::Input,
                        None,
                        summary,
                        detail,
                        None,
                        task_rev,
                        teardown_receipt,
                        now_utc,
                    )
                    .await;
                true
            }
            WorkerEvent::LearnExplanationReady {
                explanation,
                grounded_files,
                hints,
                teardown_receipt,
            } => {
                let _ = self.remove_worker_elapsed_ms(&envelope.task_id, now_inst);
                let _ = self
                    .journal
                    .record_learn_explanation(
                        &envelope.tracker_id,
                        &envelope.task_id,
                        envelope.generation,
                        explanation,
                        grounded_files,
                        hints,
                        teardown_receipt,
                        now_utc,
                    )
                    .await;
                true
            }
            WorkerEvent::LearnReviewReady {
                review_feedback,
                learning_summary,
                human_attempt_preserved,
                worktree_content_digest,
                evidence_path,
                teardown_receipt,
            } => {
                let _ = self.remove_worker_elapsed_ms(&envelope.task_id, now_inst);
                let _ = self
                    .journal
                    .record_learn_review(
                        &envelope.tracker_id,
                        &envelope.task_id,
                        envelope.generation,
                        review_feedback,
                        learning_summary,
                        human_attempt_preserved,
                        worktree_content_digest,
                        evidence_path,
                        teardown_receipt,
                        now_utc,
                    )
                    .await;
                true
            }
            WorkerEvent::SessionMessageResult {
                message_id,
                delivered,
                detail,
            } => {
                if let Some(reply) = self.pending_session_messages.remove(&message_id) {
                    if delivered {
                        let _ = reply.send(Ok(SessionMessageOutcome {
                            task_id: envelope.task_id.clone(),
                            delivered: true,
                            detail,
                        }));
                    } else {
                        let _ =
                            reply.send(Err(JournalError::UnsupportedOperation { reason: detail }));
                    }
                }
                false
            }
            WorkerEvent::TeardownComplete {
                receipt,
                was_canceled,
                was_shutdown,
            } => {
                let elapsed_ms = self.remove_worker_elapsed_ms(&envelope.task_id, now_inst);
                match stop_intent {
                    Some(StopIntent::OperatorCancel { reason }) => {
                        let _ = self
                            .journal
                            .finalize_cancel_atomic(
                                &envelope.tracker_id,
                                &envelope.task_id,
                                envelope.generation,
                                reason,
                                elapsed_ms,
                                receipt,
                                self.tracker.local_tx_hook(),
                                now_utc,
                            )
                            .await;
                    }
                    Some(StopIntent::MissingOnRefresh) => {
                        let _ = self
                            .journal
                            .enter_blocked(
                                &envelope.tracker_id,
                                &envelope.task_id,
                                Some(envelope.generation),
                                "task missing from tracker during active refresh (workspace retained)"
                                    .to_owned(),
                                false,
                                elapsed_ms,
                                receipt,
                                now_utc,
                            )
                            .await;
                    }
                    Some(StopIntent::ExternalTerminal {
                        state: TrackerState::Done,
                    }) => {
                        let _ = self
                            .journal
                            .finalize_external_done(
                                &envelope.tracker_id,
                                &envelope.task_id,
                                envelope.generation,
                                elapsed_ms,
                                receipt,
                                now_utc,
                            )
                            .await;
                    }
                    Some(StopIntent::ExternalTerminal {
                        state: TrackerState::Canceled,
                    }) => {
                        let _ = self
                            .journal
                            .finalize_cancel_atomic(
                                &envelope.tracker_id,
                                &envelope.task_id,
                                envelope.generation,
                                "task became Canceled in tracker (workspace retained)".to_owned(),
                                elapsed_ms,
                                receipt,
                                None,
                                now_utc,
                            )
                            .await;
                    }
                    Some(StopIntent::ExternalTerminal {
                        state: TrackerState::Open,
                    }) => {
                        let _ = self
                            .journal
                            .release_to_queued(
                                &envelope.tracker_id,
                                &envelope.task_id,
                                envelope.generation,
                                "stopped on refresh".to_owned(),
                                elapsed_ms,
                                receipt,
                                now_utc,
                            )
                            .await;
                    }
                    Some(StopIntent::NewlyUnroutable { reason }) => {
                        let _ = self
                            .journal
                            .release_to_queued(
                                &envelope.tracker_id,
                                &envelope.task_id,
                                envelope.generation,
                                format!(
                                    "stopped: task became unroutable ({reason}); workspace retained"
                                ),
                                elapsed_ms,
                                receipt,
                                now_utc,
                            )
                            .await;
                    }
                    Some(StopIntent::StallTimeout) => {
                        let _ = self
                            .journal
                            .record_failure_and_schedule_retry(
                                &envelope.tracker_id,
                                &envelope.task_id,
                                envelope.generation,
                                "inactivity timeout exceeded (stall)".to_owned(),
                                self.config.agent.max_failure_retries,
                                self.config.agent.retry_base_backoff_seconds,
                                self.config.agent.retry_max_backoff_seconds,
                                elapsed_ms,
                                receipt,
                                now_utc,
                            )
                            .await;
                    }
                    Some(StopIntent::TaskBudgetTimeout) => {
                        let _ = self
                            .journal
                            .enter_budget_exhausted(
                                &envelope.tracker_id,
                                &envelope.task_id,
                                Some(envelope.generation),
                                "task execution time or turn allowance exhausted".to_owned(),
                                elapsed_ms,
                                receipt,
                                now_utc,
                            )
                            .await;
                    }
                    Some(StopIntent::Shutdown { reason }) => {
                        let _ = self
                            .journal
                            .release_to_queued(
                                &envelope.tracker_id,
                                &envelope.task_id,
                                envelope.generation,
                                format!("checkpointed on graceful shutdown: {reason}"),
                                elapsed_ms,
                                receipt,
                                now_utc,
                            )
                            .await;
                    }
                    None => {
                        if was_canceled {
                            let _ = self
                                .journal
                                .finalize_cancel_atomic(
                                    &envelope.tracker_id,
                                    &envelope.task_id,
                                    envelope.generation,
                                    "worker teardown confirmed cancellation".to_owned(),
                                    elapsed_ms,
                                    receipt,
                                    self.tracker.local_tx_hook(),
                                    now_utc,
                                )
                                .await;
                        } else if was_shutdown {
                            let _ = self
                                .journal
                                .release_to_queued(
                                    &envelope.tracker_id,
                                    &envelope.task_id,
                                    envelope.generation,
                                    "checkpointed on shutdown".to_owned(),
                                    elapsed_ms,
                                    receipt,
                                    now_utc,
                                )
                                .await;
                        } else {
                            let _ = self
                                .journal
                                .release_to_queued(
                                    &envelope.tracker_id,
                                    &envelope.task_id,
                                    envelope.generation,
                                    "worker exited cleanly".to_owned(),
                                    elapsed_ms,
                                    receipt,
                                    now_utc,
                                )
                                .await;
                        }
                    }
                }
                true
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_worker_failure(
        &mut self,
        tracker_id: TrackerId,
        task_id: TaskId,
        generation: u64,
        error: AgentError,
        teardown_receipt: Option<crate::agent::TeardownReceipt>,
        now_utc: DateTime<Utc>,
        now_inst: Instant,
    ) {
        // handle_worker_event rejects events for inactive tasks before dispatch.
        let Some(worker) = self.active_workers.get(&task_id) else {
            warn!(%task_id, "worker failure for inactive worker ignored");
            return;
        };
        let failed_route = worker.route.clone();
        let provider = failed_route.provider.clone();
        let quota_group = worker.quota_group.clone();
        let category = worker.category.clone();
        let elapsed_ms = self.remove_worker_elapsed_ms(&task_id, now_inst);

        let Some(failure_class) = error.failure_class() else {
            // `TeardownUnconfirmed` MUST NEVER trigger fallback; always fence and block.
            let _ = self
                .journal
                .enter_blocked(
                    &tracker_id,
                    &task_id,
                    Some(generation),
                    redact_and_bound(error.message(), MAX_HANDOFF_REASON_BYTES),
                    true,
                    elapsed_ms,
                    None,
                    now_utc,
                )
                .await;
            return;
        };

        let clean_message = redact_and_bound(error.message(), MAX_HANDOFF_REASON_BYTES);
        let effective_rate_limit_reset = match &error {
            AgentError::RateLimited {
                reset_at, limits, ..
            } => {
                let effective_reset = reset_at.unwrap_or_else(|| {
                    now_utc + ChronoDuration::seconds(UNKNOWN_RATE_LIMIT_RECHECK_SECS)
                });
                if let Err(err) = self
                    .record_rate_limit(
                        &provider,
                        quota_group.clone(),
                        &clean_message,
                        Some(effective_reset),
                        limits.as_deref().cloned(),
                        now_utc,
                    )
                    .await
                {
                    warn!(%provider, error = %err, "failed to persist worker rate limit");
                }
                Some(effective_reset)
            }
            AgentError::Authentication { .. }
            | AgentError::Unsupported { .. }
            | AgentError::ProtocolMismatch { .. } => {
                let status = ProviderStatus {
                    provider: provider.as_str().to_owned(),
                    health: ProviderHealth::Suspended,
                    reason: Some(clean_message.clone()),
                    rate_limit_reset_at: None,
                    updated_at: now_utc,
                    limits: None,
                };
                if let Err(err) = self
                    .journal
                    .store_provider_status(status, Some(failure_class), None)
                    .await
                {
                    warn!(%provider, error = %err, "failed to persist suspended provider status");
                }
                None
            }
            AgentError::Transient { .. }
            | AgentError::PermissionDenied { .. }
            | AgentError::Permanent { .. }
            | AgentError::TeardownUnconfirmed { .. } => None,
        };

        let fallback_permitted = self
            .config
            .routing
            .fallback_for(category.as_ref())
            .permits(failure_class);

        if fallback_permitted {
            let charge_failure = matches!(
                failure_class,
                FailureClass::Transient | FailureClass::Permanent
            );
            let failed_candidate = ExcludedCandidate {
                provider: provider.clone(),
                kind: route_ineligible_kind_for_failure(failure_class),
                reason: clean_message.clone(),
                quota_group: if failure_class == FailureClass::RateLimited {
                    quota_group
                } else {
                    None
                },
            };
            match self
                .journal
                .record_fallback_transfer(
                    &tracker_id,
                    &task_id,
                    generation,
                    failed_route,
                    failure_class,
                    clean_message,
                    failed_candidate,
                    charge_failure,
                    self.config.agent.max_failure_retries,
                    elapsed_ms,
                    teardown_receipt,
                    now_utc,
                )
                .await
            {
                Ok(_) => return,
                Err(JournalError::Fenced { reason, .. }) => {
                    let _ = self
                        .journal
                        .enter_blocked(
                            &tracker_id,
                            &task_id,
                            Some(generation),
                            reason,
                            true,
                            elapsed_ms,
                            None,
                            now_utc,
                        )
                        .await;
                    return;
                }
                Err(err) => {
                    warn!(%task_id, generation, error = %err, "failed to persist fallback transfer; fencing task");
                    let _ = self
                        .journal
                        .enter_blocked(
                            &tracker_id,
                            &task_id,
                            Some(generation),
                            format!(
                                "failed to persist teardown-confirmed fallback transfer: {err}"
                            ),
                            true,
                            elapsed_ms,
                            None,
                            now_utc,
                        )
                        .await;
                    return;
                }
            }
        }

        // Fallback not permitted: preserve exact Phase 4 pinned-route behavior.
        let provider_name = provider.as_str();
        match error {
            AgentError::Transient { message } => {
                let _ = self
                    .journal
                    .record_failure_and_schedule_retry(
                        &tracker_id,
                        &task_id,
                        generation,
                        message,
                        self.config.agent.max_failure_retries,
                        self.config.agent.retry_base_backoff_seconds,
                        self.config.agent.retry_max_backoff_seconds,
                        elapsed_ms,
                        teardown_receipt,
                        now_utc,
                    )
                    .await;
            }
            AgentError::RateLimited { message, .. } => {
                let effective_reset = effective_rate_limit_reset.unwrap_or_else(|| {
                    now_utc + ChronoDuration::seconds(UNKNOWN_RATE_LIMIT_RECHECK_SECS)
                });
                // Rate limit is provider-wide and consumes 0 task failure retries.
                let _ = self
                    .journal
                    .release_to_queued(
                        &tracker_id,
                        &task_id,
                        generation,
                        format!(
                            "provider `{provider_name}` rate limited until {}: {message}",
                            effective_reset.to_rfc3339()
                        ),
                        elapsed_ms,
                        teardown_receipt,
                        now_utc,
                    )
                    .await;
            }
            AgentError::Authentication { message }
            | AgentError::Unsupported { message }
            | AgentError::ProtocolMismatch { message } => {
                let _ = self
                    .journal
                    .release_to_queued(
                        &tracker_id,
                        &task_id,
                        generation,
                        format!("provider `{provider_name}` suspended: {message}"),
                        elapsed_ms,
                        teardown_receipt,
                        now_utc,
                    )
                    .await;
            }
            AgentError::PermissionDenied { message } | AgentError::Permanent { message } => {
                let _ = self
                    .journal
                    .enter_blocked(
                        &tracker_id,
                        &task_id,
                        Some(generation),
                        message,
                        false,
                        elapsed_ms,
                        teardown_receipt,
                        now_utc,
                    )
                    .await;
            }
            AgentError::TeardownUnconfirmed { .. } => unreachable!("handled above"),
        }
    }

    fn remove_worker_elapsed_ms(&mut self, task_id: &TaskId, now_inst: Instant) -> u64 {
        self.active_workers
            .remove(task_id)
            .map(|w| now_inst.saturating_duration_since(w.started_at).as_millis() as u64)
            .unwrap_or(0)
    }

    async fn handle_control(&mut self, cmd: SchedulerControl) {
        let now_utc = self.clock.now_utc();
        match cmd {
            SchedulerControl::TriggerTick { reply } => {
                self.run_tick().await;
                let _ = reply.send(());
            }
            SchedulerControl::GetStatus { reply } => {
                let status = self.build_status().await;
                let _ = reply.send(status);
            }
            SchedulerControl::CancelTask {
                task_id,
                reason,
                reply,
            } => {
                let res = self
                    .journal
                    .request_cancel(
                        self.tracker_id(),
                        &task_id,
                        reason.clone(),
                        self.tracker.local_tx_hook(),
                        now_utc,
                    )
                    .await;
                if matches!(res, Ok(CancelOutcome::Canceling { .. })) {
                    self.signal_worker_stop(&task_id, StopIntent::OperatorCancel { reason })
                        .await;
                } else if matches!(res, Ok(CancelOutcome::CanceledNow)) {
                    self.run_cleanup_reconciliation().await;
                }
                let _ = reply.send(res);
            }
            SchedulerControl::RetryTask {
                task_id,
                request,
                reply,
            } => {
                let res = self
                    .journal
                    .operator_retry(
                        self.tracker_id(),
                        &task_id,
                        request,
                        self.tracker.local_tx_hook(),
                        now_utc,
                    )
                    .await;
                if res.is_ok() {
                    self.route_diagnostics.remove(&task_id);
                    self.pending_fallbacks.remove(&task_id);
                    if let Ok(tasks) = self.tracker.by_ids(std::slice::from_ref(&task_id)).await
                        && let Some(task) = tasks.iter().find(|task| task.id == task_id)
                        && let Ok(route) = resolve_task_route(task, &self.config)
                        && let Some(state) = self.discovery.get_mut(&route.provider)
                    {
                        // Let an in-flight probe finish teardown before replacing it.
                        let in_flight = state.in_flight.take().map(|mut probe| {
                            probe.revision = None;
                            probe
                        });
                        *state = ProviderDiscovery {
                            in_flight,
                            ..ProviderDiscovery::default()
                        };
                    }
                }
                let _ = reply.send(res);
            }
            SchedulerControl::VerifyTask { task_id, reply } => {
                let res = self
                    .journal
                    .operator_verify(self.tracker_id(), &task_id, now_utc)
                    .await;
                let _ = reply.send(res);
            }
            SchedulerControl::MarkDone {
                task_id,
                expected_revision,
                reply,
            } => {
                let res = self
                    .journal
                    .mark_done_atomic(
                        self.tracker_id(),
                        &task_id,
                        expected_revision,
                        self.tracker.local_tx_hook(),
                        now_utc,
                    )
                    .await;
                if res.is_ok() {
                    self.run_cleanup_reconciliation().await;
                }
                let _ = reply.send(res);
            }
            SchedulerControl::ReloadWorkflow { candidate, reply } => {
                self.start_reload(candidate, reply).await;
            }
            SchedulerControl::ReconcileCleanup { reply } => {
                let report = self.run_cleanup_reconciliation().await;
                let _ = reply.send(report);
            }
            SchedulerControl::SetGlobalMode { mode, reply } => {
                let res = self.journal.set_global_mode(mode, now_utc).await;
                let _ = reply.send(res);
            }
            SchedulerControl::SetProjectMode { mode, reply } => {
                let res = self.journal.set_project_mode(mode, now_utc).await;
                let _ = reply.send(res);
            }
            SchedulerControl::SetTaskMode {
                task_id,
                mode,
                reply,
            } => {
                let res = self
                    .journal
                    .set_task_mode(self.tracker_id(), &task_id, mode, now_utc)
                    .await;
                if let Ok(ref receipt) = res
                    && receipt.takes_effect == ModeChangeTiming::NextSafeCheckpoint
                    && let Some(worker) = self.active_workers.get_mut(&task_id)
                {
                    if self
                        .config
                        .provider(&worker.route.provider)
                        .is_some_and(|config| config.allows_mode(mode))
                    {
                        let more_restrictive =
                            mode.is_more_restrictive_than(receipt.effective_mode);
                        if worker
                            .cmd_tx
                            .send(WorkerCommand::ApplyModeChange {
                                new_mode: mode,
                                more_restrictive,
                            })
                            .await
                            .is_ok()
                        {
                            worker.mode = mode;
                        }
                    } else {
                        self.signal_worker_stop(
                            &task_id,
                            StopIntent::NewlyUnroutable {
                                reason: format!(
                                    "pinned provider is not authorized for operating mode `{mode}`"
                                ),
                            },
                        )
                        .await;
                    }
                }
                let _ = reply.send(res);
            }
            SchedulerControl::SetTaskOwner {
                task_id,
                owner,
                reply,
            } => {
                let res = self
                    .journal
                    .set_task_owner(self.tracker_id(), &task_id, owner, now_utc)
                    .await;
                if res.is_ok() && owner == TaskOwner::Agent && !self.shutting_down {
                    self.run_tick().await;
                }
                let _ = reply.send(res);
            }
            SchedulerControl::ResolveInteractionRequest {
                task_id,
                request_id,
                expected_revision,
                decision,
                note,
                reply,
            } => {
                let res = self
                    .journal
                    .resolve_interaction_request(
                        self.tracker_id(),
                        &task_id,
                        &request_id,
                        expected_revision,
                        decision,
                        note,
                        now_utc,
                    )
                    .await;
                if res.is_ok()
                    && matches!(
                        decision,
                        InteractionDecision::Approve | InteractionDecision::Answer
                    )
                    && !self.shutting_down
                {
                    self.run_tick().await;
                }
                let _ = reply.send(res);
            }
            SchedulerControl::SendSessionMessage {
                task_id,
                text,
                reply,
            } => {
                if let Some(worker) = self.active_workers.get(&task_id) {
                    self.next_message_seq = self.next_message_seq.saturating_add(1);
                    let message_id = format!("msg-{}", self.next_message_seq);
                    self.pending_session_messages
                        .insert(message_id.clone(), reply);
                    if worker
                        .cmd_tx
                        .send(WorkerCommand::DeliverSessionMessage {
                            message_id: message_id.clone(),
                            text,
                        })
                        .await
                        .is_err()
                        && let Some(r) = self.pending_session_messages.remove(&message_id)
                    {
                        let _ = r.send(Err(JournalError::UnsupportedOperation {
                            reason: "active worker command channel closed".to_owned(),
                        }));
                    }
                } else {
                    let _ = reply.send(Err(JournalError::UnsupportedOperation {
                        reason: format!(
                            "no active session for task `{task_id}`; live session communication requires a running worker whose adapter supports it"
                        ),
                    }));
                }
            }
            SchedulerControl::LearnHint { task_id, reply } => {
                let res = self
                    .journal
                    .reveal_learn_hint(self.tracker_id(), &task_id, now_utc)
                    .await;
                let _ = reply.send(res);
            }
            SchedulerControl::LearnSubmit {
                task_id,
                human_attempt_digest,
                notes,
                reply,
            } => {
                let res = self
                    .journal
                    .submit_learn_attempt(
                        self.tracker_id(),
                        &task_id,
                        human_attempt_digest,
                        notes,
                        now_utc,
                    )
                    .await;
                if res.is_ok() && !self.shutting_down {
                    self.run_tick().await;
                }
                let _ = reply.send(res);
            }
            SchedulerControl::Shutdown { .. } => {}
        }
    }

    async fn handle_shutdown(&mut self, reason: String) -> ShutdownReport {
        self.shutting_down = true;
        self.discovery_jobs.abort_all();
        self.reload_jobs.abort_all();
        self.pending_reload.take();
        let active_ids: Vec<TaskId> = self.active_workers.keys().cloned().collect();
        let interrupted_workers = active_ids.len();

        for task_id in &active_ids {
            self.signal_worker_stop(
                task_id,
                StopIntent::Shutdown {
                    reason: reason.clone(),
                },
            )
            .await;
        }
        self.discovery_jobs.shutdown().await;
        self.reload_jobs.shutdown().await;

        let deadline = self.clock.now_instant() + Duration::from_secs(SHUTDOWN_TEARDOWN_GRACE_SECS);
        while !self.active_workers.is_empty() {
            let sleep = sleep_until(deadline);
            tokio::pin!(sleep);
            tokio::select! {
                maybe_event = self.event_rx.recv() => {
                    match maybe_event {
                        Some(envelope) => {
                            let _ = self.handle_worker_event(envelope).await;
                        }
                        None => break,
                    }
                }
                () = &mut sleep => {
                    break;
                }
            }
        }

        let unconfirmed_workers: Vec<TaskId> = self.active_workers.keys().cloned().collect();
        let cleanly_stopped_workers = interrupted_workers.saturating_sub(unconfirmed_workers.len());
        ShutdownReport {
            interrupted_workers,
            cleanly_stopped_workers,
            unconfirmed_workers,
        }
    }

    async fn build_status(&self) -> SchedulerStatus {
        let provider_statuses = self
            .journal
            .list_provider_statuses()
            .await
            .unwrap_or_default();
        let default_provider = self.config.effective_default_provider();
        let provider_status = default_provider
            .as_ref()
            .and_then(|def| {
                provider_statuses
                    .iter()
                    .find(|ps| ps.provider == def.as_str())
                    .cloned()
            })
            .or_else(|| {
                provider_statuses
                    .iter()
                    .find(|ps| ps.health != ProviderHealth::Ok)
                    .cloned()
            })
            .or_else(|| provider_statuses.first().cloned());

        let mut route_diagnostics: Vec<TaskRouteStatus> =
            self.route_diagnostics.values().cloned().collect();
        route_diagnostics.sort_by(|a, b| {
            a.identifier
                .cmp(&b.identifier)
                .then_with(|| a.task_id.cmp(&b.task_id))
        });

        let mut active_workers: Vec<ActiveWorkerSummary> = self
            .active_workers
            .values()
            .map(|w| ActiveWorkerSummary {
                chain: w.chain,
                task_id: w.task_id.clone(),
                identifier: w.identifier.clone(),
                tracker_state: w.tracker_state,
                generation: w.generation,
                provider: w.route.provider.clone(),
                matched_rule: Some(w.route.matched_rule.clone()),
                stopping: w.stop_intent.is_some(),
                stop_reason: w.stop_intent.as_ref().map(StopIntent::describe),
            })
            .collect();
        active_workers.sort_by(|a, b| a.identifier.cmp(&b.identifier));

        SchedulerStatus {
            running: !self.shutting_down,
            shutting_down: self.shutting_down,
            workflow_digest: self.workflow_digest.as_str().to_owned(),
            poll_count: self.poll_count,
            last_poll_at: self.last_poll_at,
            last_candidate_error: self.last_candidate_error.clone(),
            last_refresh_error: self.last_refresh_error.clone(),
            last_reload_at: self.last_reload_at,
            last_reload_error: self.last_reload_error.clone(),
            pending_reload_authorization: self.pending_reload_authorization.clone(),
            provider_status,
            provider_statuses,
            default_provider,
            route_diagnostics,
            active_workers,
            max_concurrent_agents: self.config.agent.max_concurrent_agents,
            max_concurrent_agents_by_state: self
                .config
                .agent
                .max_concurrent_agents_by_state
                .clone(),
            reconciliation: self.reconciliation.clone(),
            last_cleanup: self.last_cleanup.clone(),
            recent_stop_reasons: self.recent_stop_reasons.clone(),
        }
    }
}

fn utc_to_instant(target: DateTime<Utc>, now_utc: DateTime<Utc>, now_inst: Instant) -> Instant {
    let delta = target.signed_duration_since(now_utc);
    match delta.to_std() {
        Ok(std_dur) => now_inst + std_dur,
        Err(_) => now_inst,
    }
}
