use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::mpsc;

use crate::domain::{Attempt, TaskId, TrackerId, WorkflowDigest};
use crate::interaction::{
    ApprovalGrant, ConsequentialAction, ExecutionMode, LearnState, TaskOwner,
};
use crate::policy::{
    AuthorizedExecution, Availability, FailureClass, NativeSecurity, ProviderCapabilities,
    ProviderId, ProviderLimitSnapshot,
};
use crate::redaction::redact_and_bound;
use crate::routing::ResolvedRoute;
use crate::tracker::{BoxFuture, Task};
use crate::workflow::{ProviderConfig, Workflow};
use crate::worktree::{WorktreeManager, WorktreeRecord};

/// Categorized agent/provider error boundary consumed by the scheduler.
#[derive(Debug, Clone, PartialEq, Error, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum AgentError {
    #[error("transient agent error: {message}")]
    Transient { message: String },

    #[error("provider rate limited: {message}")]
    RateLimited {
        reset_at: Option<DateTime<Utc>>,
        message: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limits: Option<Box<ProviderLimitSnapshot>>,
    },

    #[error("provider authentication error: {message}")]
    Authentication { message: String },

    #[error("unsupported provider capability or configuration: {message}")]
    Unsupported { message: String },

    #[error("permission denied: {message}")]
    PermissionDenied { message: String },

    #[error("protocol mismatch: {message}")]
    ProtocolMismatch { message: String },

    #[error("provider teardown unconfirmed: {message}")]
    TeardownUnconfirmed { message: String },

    #[error("permanent task error: {message}")]
    Permanent { message: String },
}

impl AgentError {
    /// Exhaustively classifies a provider error into a fallback trigger class.
    ///
    /// `TeardownUnconfirmed` returns `None` and must never authorize fallback;
    /// the scheduler always fences the workspace and enters `Blocked`.
    pub const fn failure_class(&self) -> Option<FailureClass> {
        match self {
            Self::Transient { .. } => Some(FailureClass::Transient),
            Self::RateLimited { .. } => Some(FailureClass::RateLimited),
            Self::Authentication { .. } => Some(FailureClass::Authentication),
            Self::Unsupported { .. } | Self::ProtocolMismatch { .. } => {
                Some(FailureClass::Unsupported)
            }
            Self::Permanent { .. } | Self::PermissionDenied { .. } => Some(FailureClass::Permanent),
            Self::TeardownUnconfirmed { .. } => None,
        }
    }

    pub fn message(&self) -> &str {
        match self {
            Self::Transient { message }
            | Self::RateLimited { message, .. }
            | Self::Authentication { message }
            | Self::Unsupported { message }
            | Self::PermissionDenied { message }
            | Self::ProtocolMismatch { message }
            | Self::TeardownUnconfirmed { message }
            | Self::Permanent { message } => message,
        }
    }
}

/// Validated final-result decision reported by an agent turn via `outputSchema`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FinalResultStatus {
    Continue,
    ReadyForReview,
    Blocked,
}

/// Validated structured final result emitted on turn completion.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FinalResult {
    pub status: FinalResultStatus,
    pub summary: String,
}

/// Outcome of a single agent turn.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum TurnOutcome {
    Completed { final_result: FinalResult },
    Interrupted { reason: String },
    Failed { error: AgentError },
}

/// Cumulative token usage snapshot reported by a provider thread event.
///
/// `None` fields explicitly preserve unknown usage rather than fabricating zeros.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct UsageSnapshot {
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub total_tokens: Option<u64>,
}

impl UsageSnapshot {
    /// Returns an explicitly unknown usage snapshot (`None` across all token fields).
    pub const fn unknown() -> Self {
        Self {
            input_tokens: None,
            output_tokens: None,
            total_tokens: None,
        }
    }

    /// Returns `true` when at least one explicit token count is present.
    pub const fn has_known_counts(&self) -> bool {
        self.input_tokens.is_some() || self.output_tokens.is_some() || self.total_tokens.is_some()
    }
}

/// Classification of how completely token usage was observed for an entity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UsageCoverageKind {
    Complete,
    Partial,
    Unknown,
}

impl UsageCoverageKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Complete => "complete",
            Self::Partial => "partial",
            Self::Unknown => "unknown",
        }
    }
}

impl std::fmt::Display for UsageCoverageKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Durable per-thread cumulative high-water mark persisted by the journal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadUsage {
    pub thread_id: String,
    pub high_water_input_tokens: u64,
    pub high_water_output_tokens: u64,
    pub high_water_total_tokens: u64,
    pub last_reported_total_tokens: Option<u64>,
    pub reset_anomaly_detected: bool,
    pub updated_at: DateTime<Utc>,
}

/// Aggregated task-wide usage derived from monotonic per-thread deltas.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct UsageCoverage {
    pub known_input_tokens: u64,
    pub known_output_tokens: u64,
    pub known_total_tokens: u64,
    pub has_unknown_usage: bool,
    pub reset_anomaly_detected: bool,
}

impl UsageCoverage {
    pub fn merge(&mut self, other: Self) {
        self.known_input_tokens = self
            .known_input_tokens
            .saturating_add(other.known_input_tokens);
        self.known_output_tokens = self
            .known_output_tokens
            .saturating_add(other.known_output_tokens);
        self.known_total_tokens = self
            .known_total_tokens
            .saturating_add(other.known_total_tokens);
        self.has_unknown_usage |= other.has_unknown_usage;
        self.reset_anomaly_detected |= other.reset_anomaly_detected;
    }

    pub const fn coverage_kind(&self) -> UsageCoverageKind {
        if !self.has_unknown_usage {
            UsageCoverageKind::Complete
        } else if self.known_total_tokens > 0 {
            UsageCoverageKind::Partial
        } else {
            UsageCoverageKind::Unknown
        }
    }
}

/// Inputs needed to open an agent session for a claimed attempt generation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunContext {
    pub tracker_id: TrackerId,
    pub task_id: TaskId,
    pub identifier: String,
    pub generation: u64,
    pub attempt: Attempt,
    pub worktree_path: PathBuf,
    pub base_commit: Option<String>,
    pub workflow_digest: WorkflowDigest,
    pub execution: AuthorizedExecution,
    #[serde(default)]
    pub read_only: bool,
    #[serde(default)]
    pub native_approval: Option<String>,
}

/// Prompt payload for a single turn inside an active session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TurnInput {
    Initial {
        prompt: String,
        controller_feedback: Option<String>,
    },
    Continuation {
        guidance: String,
    },
}

/// Durable teardown receipt emitted by the worker supervisor (Milestone C)
/// only after confirmed termination of the owned process group.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TeardownReceipt {
    pub task_id: TaskId,
    pub generation: u64,
    pub worktree_path: PathBuf,
    pub confirmed_at: DateTime<Utc>,
    pub exit_status: Option<i32>,
    pub signal: Option<i32>,
    pub group_disappeared: bool,
    pub receipt_path: PathBuf,
    pub receipt_sha256: Option<String>,
}

impl TeardownReceipt {
    /// Returns `true` only when this receipt confirms process-group teardown
    /// for the exact `(task_id, generation)` attempt.
    pub fn confirms_generation(&self, task_id: &TaskId, generation: u64) -> bool {
        self.task_id == *task_id && self.generation == generation && self.group_disappeared
    }
}

/// Maximum byte length for a redacted fallback trigger reason included in handoff evidence.
pub const MAX_HANDOFF_REASON_BYTES: usize = 512;

/// Maximum byte length for the formatted fallback handoff summary passed to a new provider.
pub const MAX_HANDOFF_SUMMARY_BYTES: usize = 1024;

/// Bounded, redacted handoff evidence supplied to a newly selected fallback provider.
///
/// Carries only authorized transition metadata — never prior provider session IDs,
/// raw transcripts, or credentials.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FallbackHandoff {
    pub prior_provider: ProviderId,
    pub trigger_class: FailureClass,
    pub reason: String,
    pub prior_attempts: u32,
    pub prior_generation: u64,
}

impl FallbackHandoff {
    pub fn new(
        prior_provider: ProviderId,
        trigger_class: FailureClass,
        reason: &str,
        prior_attempts: u32,
        prior_generation: u64,
    ) -> Self {
        Self {
            prior_provider,
            trigger_class,
            reason: redact_and_bound(reason, MAX_HANDOFF_REASON_BYTES),
            prior_attempts,
            prior_generation,
        }
    }

    pub fn format_feedback(&self) -> String {
        let raw = format!(
            "Fallback handoff: prior provider `{}` failed with `{}` after {} prior attempt(s) (generation {}): {}. Inspect the existing worktree state and continue the task cleanly from a fresh session.",
            self.prior_provider,
            self.trigger_class,
            self.prior_attempts,
            self.prior_generation,
            self.reason,
        );
        redact_and_bound(&raw, MAX_HANDOFF_SUMMARY_BYTES)
    }
}

/// Lossless control commands sent from the scheduler to an active attempt worker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkerCommand {
    Cancel {
        reason: String,
    },
    Shutdown {
        reason: String,
    },
    InterruptTurn {
        reason: String,
    },
    /// Deliver a pending mode change to be applied at the worker's next safe checkpoint (Phase 3A).
    ApplyModeChange {
        new_mode: ExecutionMode,
        more_restrictive: bool,
    },
    /// Deliver a live human message to an active Collaborate session if the adapter supports it (Phase 3C).
    DeliverSessionMessage {
        message_id: String,
        text: String,
    },
}

/// Generation-tagged lossless event envelope returned by an attempt worker.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WorkerEventEnvelope {
    pub tracker_id: TrackerId,
    pub task_id: TaskId,
    pub generation: u64,
    pub event: WorkerEvent,
}

/// Lossless lifecycle/control events delivered from an attempt worker to the scheduler.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum WorkerEvent {
    Prepared {
        base_commit: Option<String>,
        worktree_path: Option<PathBuf>,
        worktree_identity: Option<String>,
    },
    SessionOpened {
        session_id: String,
        thread_id: Option<String>,
    },
    TurnStarted {
        turn_id: String,
        thread_id: Option<String>,
    },
    UsageUpdated {
        thread_id: String,
        snapshot: UsageSnapshot,
    },
    TurnCompleted {
        turn_id: String,
        outcome: TurnOutcome,
    },
    /// Clean session completion while task work continues; triggers a 1-second recheck
    /// and charges zero failure retries.
    SessionRecheckRequested { summary: String },
    /// Worker completed agent execution and confirmed process-group teardown;
    /// ready to enter `Verifying`.
    ReadyForVerification {
        summary: String,
        teardown_receipt: Option<TeardownReceipt>,
    },
    /// All required verification commands passed.
    /// For an intermediate plan step, the worker revalidates the checkpoint digest
    /// against durable verification evidence before publishing success.
    VerificationPassed {
        worktree_content_digest: String,
        evidence_path: Option<PathBuf>,
        summary: String,
    },
    /// One or more verification commands failed.
    VerificationFailed {
        command: Vec<String>,
        exit_status: Option<i32>,
        feedback: String,
    },
    /// Worker reached a durable operator block (approval/input/blocked/ambiguous ownership).
    Blocked { reason: String, fenced: bool },
    /// Worker applied a pending mode change at a safe checkpoint (Phase 3A).
    ModeCheckpointApplied {
        new_mode: ExecutionMode,
        note: Option<String>,
    },
    /// Worker paused before a configured consequential action in `Supervised` mode (Phase 3B).
    ApprovalRequired {
        action: ConsequentialAction,
        summary: String,
        detail: Option<String>,
        plan: Option<String>,
        teardown_receipt: Option<TeardownReceipt>,
    },
    /// Worker surfaced an ambiguous requirement as a human input request (Phase 3B).
    InputRequired {
        summary: String,
        detail: Option<String>,
        teardown_receipt: Option<TeardownReceipt>,
    },
    /// Worker delivered a codebase-grounded Learn explanation & progressive hints and yielded
    /// the worktree to the human for their implementation attempt (Phase 3D).
    LearnExplanationReady {
        explanation: String,
        grounded_files: Vec<String>,
        hints: Vec<String>,
        teardown_receipt: Option<TeardownReceipt>,
    },
    /// Worker completed read-only review of the human's Learn attempt and produced a learning
    /// summary while leaving the human's attempt intact (Phase 3D).
    LearnReviewReady {
        review_feedback: String,
        learning_summary: String,
        human_attempt_preserved: bool,
        worktree_content_digest: String,
        evidence_path: Option<PathBuf>,
        teardown_receipt: Option<TeardownReceipt>,
    },
    /// Result of attempting to deliver a live session message in Collaborate mode (Phase 3C).
    SessionMessageResult {
        message_id: String,
        delivered: bool,
        detail: String,
    },
    /// Worker exhausted a task-wide turn, execution-time, or configured advisory token allowance.
    BudgetExhausted {
        reason: String,
        teardown_receipt: Option<TeardownReceipt>,
    },
    /// Provider reported quota observations, optionally indicating an active rate limit.
    RateLimitUpdated {
        reset_at: Option<DateTime<Utc>>,
        detail: String,
        active: bool,
        limits: Option<ProviderLimitSnapshot>,
    },
    /// Worker failed with a categorized `AgentError`.
    Failed {
        error: AgentError,
        teardown_receipt: Option<TeardownReceipt>,
    },
    /// Worker completed teardown after cancellation or service shutdown.
    TeardownComplete {
        receipt: Option<TeardownReceipt>,
        was_canceled: bool,
        was_shutdown: bool,
    },
}

/// Coalescible progress output sent on a separate bounded channel so heavy output
/// can never block cancellation or terminal worker events.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProgressEvent {
    pub tracker_id: TrackerId,
    pub task_id: TaskId,
    pub generation: u64,
    pub timestamp: DateTime<Utc>,
    pub message: String,
}

/// Parameters passed by the scheduler to launch one attempt generation.
#[derive(Debug, Clone)]
pub struct WorkerLaunch {
    pub tracker_id: TrackerId,
    pub task_id: TaskId,
    pub task: Task,
    pub generation: u64,
    pub attempt: Attempt,
    pub workflow_digest: WorkflowDigest,
    /// Pinned authorized workflow snapshot for this attempt generation (Phase 2B).
    /// Active attempts continue running against this snapshot even after a newer workflow reloads.
    pub workflow: Option<Arc<Workflow>>,
    pub base_commit: Option<String>,
    pub worktree_path: Option<PathBuf>,
    pub worktree_identity: Option<String>,
    pub controller_feedback: Option<String>,
    pub remaining_task_turns: u32,
    pub session_max_turns: u32,
    pub inactivity_timeout: Duration,
    pub remaining_task_timeout: Duration,
    /// Effective execution mode resolved for this attempt generation (Phase 3A).
    pub effective_mode: ExecutionMode,
    /// Explicit edit/execution owner at dispatch time (Phase 3A/3C).
    pub owner: TaskOwner,
    /// Journal revision at dispatch time (used to validate exact approval grants).
    pub journal_revision: u64,
    /// Optional valid approval grant bound to this task's approved request & revision (Phase 3B).
    pub approval_grant: Option<ApprovalGrant>,
    /// Optional persisted Learn state when dispatching in `Learn` mode (Phase 3D).
    pub learn_state: Option<LearnState>,
    /// Deterministic resolved provider route pinned to this attempt generation (Phase 4A).
    pub resolved_route: ResolvedRoute,
    /// Optional pre-dispatch verified `AuthorizedExecution` from `RoutePrecheck` (Phase 4A).
    pub prechecked_execution: Option<AuthorizedExecution>,
    /// Bounded, redacted handoff summary when this attempt follows a teardown-confirmed fallback (Phase 5B).
    pub fallback_handoff: Option<FallbackHandoff>,
}

/// Pluggable worker launcher used by the scheduler actor.
///
/// Milestone B uses deterministic scripted test workers; Milestone E plugs in
/// the real worktree/supervisor/Codex worker.
pub trait WorkerSpawner: Send + Sync {
    fn spawn<'a>(
        &'a self,
        launch: WorkerLaunch,
        cmd_rx: mpsc::Receiver<WorkerCommand>,
        event_tx: mpsc::Sender<WorkerEventEnvelope>,
        progress_tx: mpsc::Sender<ProgressEvent>,
    ) -> BoxFuture<'a, Result<(), AgentError>>;
}

/// Typed events emitted by a provider `Session` (Milestone D boundary).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SessionEvent {
    ThreadStarted {
        thread_id: String,
    },
    TurnStarted {
        thread_id: String,
        turn_id: String,
    },
    OutputDelta {
        text: String,
    },
    ToolActivity {
        tool: String,
        detail: String,
    },
    UsageUpdated {
        thread_id: String,
        snapshot: UsageSnapshot,
    },
    RateLimitUpdated {
        reset_at: Option<DateTime<Utc>>,
        detail: String,
        active: bool,
        limits: Option<ProviderLimitSnapshot>,
    },
    ApprovalRequested {
        request_id: String,
        detail: String,
        fingerprint: Option<String>,
    },
    InputRequested {
        request_id: String,
        detail: String,
    },
    TurnCompleted {
        thread_id: String,
        turn_id: String,
        outcome: TurnOutcome,
    },
    TransportFailed {
        error: AgentError,
    },
}

/// Active provider session contract (implemented by `symphony-agents` in Milestone D).
pub trait Session: Send {
    fn session_id(&self) -> &str;
    fn generation(&self) -> u64;

    fn start_turn<'a>(&'a mut self, input: TurnInput) -> BoxFuture<'a, Result<String, AgentError>>;
    fn next_event<'a>(&'a mut self) -> BoxFuture<'a, Option<SessionEvent>>;
    fn interrupt<'a>(&'a mut self) -> BoxFuture<'a, Result<(), AgentError>>;
    /// Returns success only after the adapter has reaped its child and verified group exit.
    fn close<'a>(self: Box<Self>) -> BoxFuture<'a, Result<(), AgentError>>;

    /// Confirms the native decline of the approval request just reported by `ApprovalRequested`
    /// and keeps the turn running. Adapters that cannot decline natively return `Unsupported`,
    /// and the worker then pauses for a human instead.
    fn decline_approval<'a>(
        &'a mut self,
        _request_id: String,
    ) -> BoxFuture<'a, Result<(), AgentError>> {
        Box::pin(async {
            Err(AgentError::Unsupported {
                message: "active agent adapter cannot decline approval requests natively"
                    .to_owned(),
            })
        })
    }

    /// Whether this adapter session supports live human-to-session messaging in Collaborate mode (Phase 3C).
    /// Defaults to `false` so adapters never silently fake unsupported communication.
    fn supports_messaging(&self) -> bool {
        false
    }

    /// Sends a live human message to the active session when `supports_messaging()` is true.
    fn send_message<'a>(&'a mut self, _text: String) -> BoxFuture<'a, Result<(), AgentError>> {
        Box::pin(async {
            Err(AgentError::Unsupported {
                message: "active agent adapter does not support live session communication"
                    .to_owned(),
            })
        })
    }
}

/// Concrete agent adapter contract (implemented by `symphony-agents`).
pub trait Agent: Send + Sync {
    /// Typed provider identity owned by this adapter.
    fn provider_id(&self) -> ProviderId;

    fn discover<'a>(&'a self) -> BoxFuture<'a, Result<Availability, AgentError>>;

    /// Opens a session in the registered worktree under the pinned authorization.
    /// Failed startup must reap owned processes or return `TeardownUnconfirmed`.
    fn open<'a>(
        &'a self,
        context: RunContext,
    ) -> BoxFuture<'a, Result<Box<dyn Session>, AgentError>>;
}

/// Controller-supplied context for constructing a provider `Agent` from `AdapterRegistry`.
#[derive(Clone)]
pub struct AdapterBuildContext {
    pub provider_id: ProviderId,
    pub provider_config: ProviderConfig,
    pub auth_file: Option<PathBuf>,
    pub worktree: Option<(WorktreeManager, WorktreeRecord)>,
}

/// Factory registered in `AdapterRegistry` for one concrete provider identity.
pub trait AgentFactory: Send + Sync {
    fn provider_id(&self) -> ProviderId;

    /// Static capability report known before spawning a child process.
    /// Defaults to all `Unknown` so support is never inferred.
    fn declared_capabilities(&self) -> ProviderCapabilities {
        ProviderCapabilities::default()
    }

    /// Native controls declared for this configuration before an executable is launched.
    fn native_security(&self) -> NativeSecurity {
        NativeSecurity::default()
    }

    /// Validates provider-specific static configuration (profile, account class, required fields)
    /// during configuration-only preflight WITHOUT inspecting host binaries or launching children.
    fn validate_static_policy(&self, config: &ProviderConfig) -> Result<(), AgentError>;

    /// Checks runtime readiness without spawning a discovery or session process.
    fn validate_runtime(&self, config: &ProviderConfig) -> Result<(), AgentError>;

    /// Constructs a configured `Agent` bound to `ctx`.
    fn build(&self, ctx: AdapterBuildContext) -> Result<Box<dyn Agent>, AgentError>;
}

/// Single registry mapping `ProviderId` to its concrete `AgentFactory`.
///
/// Unregistered providers always fail closed as unavailable (`AgentError::Unsupported`).
#[derive(Clone, Default)]
pub struct AdapterRegistry {
    factories: BTreeMap<ProviderId, Arc<dyn AgentFactory>>,
}

impl AdapterRegistry {
    pub fn new() -> Self {
        Self {
            factories: BTreeMap::new(),
        }
    }

    pub fn register(&mut self, factory: Arc<dyn AgentFactory>) -> Result<(), AgentError> {
        let id = factory.provider_id();
        if self.factories.contains_key(&id) {
            return Err(AgentError::Permanent {
                message: format!("duplicate adapter registration for provider `{id}`"),
            });
        }
        self.factories.insert(id, factory);
        Ok(())
    }

    pub fn get(&self, id: &ProviderId) -> Option<&Arc<dyn AgentFactory>> {
        self.factories.get(id)
    }

    pub fn validate_static_policy(
        &self,
        id: &ProviderId,
        config: &ProviderConfig,
    ) -> Result<(), AgentError> {
        let factory = self
            .factories
            .get(id)
            .ok_or_else(|| AgentError::Unsupported {
                message: format!("provider `{id}` is unavailable: no adapter registered"),
            })?;
        factory.validate_static_policy(config)
    }

    pub fn validate_runtime(
        &self,
        id: &ProviderId,
        config: &ProviderConfig,
    ) -> Result<(), AgentError> {
        let factory = self
            .factories
            .get(id)
            .ok_or_else(|| AgentError::Unsupported {
                message: format!("provider `{id}` is unavailable: no adapter registered"),
            })?;
        factory.validate_static_policy(config)?;
        factory.validate_runtime(config)
    }

    pub fn build_agent(&self, ctx: AdapterBuildContext) -> Result<Box<dyn Agent>, AgentError> {
        let factory =
            self.factories
                .get(&ctx.provider_id)
                .ok_or_else(|| AgentError::Unsupported {
                    message: format!(
                        "provider `{}` is unavailable: no adapter registered",
                        ctx.provider_id
                    ),
                })?;
        let provider = ctx.provider_id.clone();
        let agent = factory.build(ctx)?;
        if agent.provider_id() != provider {
            return Err(AgentError::ProtocolMismatch {
                message: format!("adapter returned the wrong provider for `{provider}`"),
            });
        }
        Ok(agent)
    }
}
