#![forbid(unsafe_code)]

//! Core domain types, workflow parsing/rendering, discovery authorization,
//! explicit provider routing, tracker/agent contracts, SQLite runtime journal,
//! and deterministic scheduler for Symphony.

pub mod agent;
pub mod cleanup;
pub mod clock;
pub mod db;
pub mod domain;
pub mod hooks;
pub mod interaction;
pub mod journal;
pub mod policy;
pub mod prompt;
pub mod redaction;
pub mod reload;
pub mod routing;
pub mod scheduler;
pub mod supervisor;
pub mod tracker;
pub mod workflow;
pub mod worktree;

pub use agent::{
    AdapterBuildContext, AdapterRegistry, Agent, AgentError, AgentFactory, FallbackHandoff,
    FinalResult, FinalResultStatus, MAX_HANDOFF_REASON_BYTES, MAX_HANDOFF_SUMMARY_BYTES,
    ProgressEvent, RunContext, Session, SessionEvent, TeardownReceipt, ThreadUsage, TurnInput,
    TurnOutcome, UsageCoverage, UsageCoverageKind, UsageSnapshot, WorkerCommand, WorkerEvent,
    WorkerEventEnvelope, WorkerLaunch, WorkerSpawner,
};
pub use cleanup::{CleanupAction, CleanupContext, CleanupReport, reconcile_terminal_worktrees};
pub use clock::{Clock, SystemClock, TokioAnchoredClock};
pub use db::{DbError, ProjectDb};
pub use domain::{Attempt, Issue, IssueBlocker, TaskId, TrackerId, WorkflowDigest};
pub use hooks::{
    HookExecutionOutcome, HookExecutionRequest, HookKind, hook_receipt_path, run_supervised_hook,
};
pub use interaction::{
    ApprovalGrant, ConsequentialAction, ExecutionMode, InteractionConfig, InteractionDecision,
    InteractionRequest, InteractionRequestKind, InteractionRequestStatus, LearnStage, LearnState,
    ModeChangeReceipt, ModeChangeTiming, ModeSource, OwnershipClaim, ResolvedMode,
    SessionMessageOutcome, SubtaskSpec, TaskOwner, resolve_effective_mode,
};
pub use journal::{
    CancelOutcome, ChainUsageSummary, ClaimReceipt, ClaimRequest, GenerationRecord, Journal,
    JournalError, JournalEventRecord, JournalState, JournalTaskRecord, OperatorRetryRequest,
    ProviderHealth, ProviderStatus, ProviderUsageSummary, QuotaCooldown, QuotaGroupUsageSummary,
    ReconciliationReport, SeedJournalTask, ServiceMetaRecord, StageUsageSummary,
    TaskFallbackSummary, TaskProviderUsage, TaskStageUsage, UsageReport, UsageStage,
    compute_failure_backoff_seconds,
};
pub use policy::{
    AccountClass, AccountObservation, ApprovalPolicy, AuthorizationError, AuthorizedExecution,
    Availability, CODEX_PROVIDER_ID, CapabilityStatus, FailureClass, ModelCapability, ModelId,
    NativeSecurity, ProfileName, ProviderCapabilities, ProviderId, ProviderLimitSnapshot,
    ProviderLimitWindow, QuotaGroupId, REQUIRED_PROFILE_NAME, ReasoningEffort, SecurityControl,
    TaskCategory, authorize_discovery, authorize_provider_discovery,
};
pub use prompt::{MAX_PROMPT_TEMPLATE_BYTES, PromptDependency, PromptError, PromptTemplate};
pub use redaction::{redact_and_bound, redact_secrets};
pub use reload::{
    FailClosedReloadAuthorizer, PermissionChange, ReloadAuthorizer, ReloadOutcome,
    WorkflowFileFingerprint, check_permission_expansion,
};
pub use routing::{
    ExcludedCandidate, FallbackDecision, PendingFallbackTransfer, ResolvedRoute, RouteCheckOutcome,
    RouteIneligibleKind, RouteMatchRule, RoutePrecheck, TaskRouteStatus, resolve_task_route,
};
pub use scheduler::{
    ActiveWorkerSummary, Scheduler, SchedulerControl, SchedulerHandle, SchedulerStatus,
    ShutdownReport, admissible_journal_reservation, compare_candidate_rank, has_required_labels,
};
pub use supervisor::{
    DEFAULT_TEARDOWN_GRACE_MS, GroupProbe, ReceiptVerification, RecoveryPaths, SupervisorCommand,
    SupervisorError, SupervisorEvent, SupervisorLaunchSpec, SupervisorProcess,
    TeardownReceiptDocument, WorktreeExecutionLock, lock_path_for_task, probe_process_alive,
    probe_process_group, read_and_verify_teardown_receipt, receipt_path_for_generation,
    reconcile_startup_from_disk, run_supervisor_from_stdio, write_teardown_receipt_durable,
};
pub use tracker::{
    BoxFuture, ChainPosition, DependencyRef, Dispatchability, LocalTrackerTxHook, Task, Tracker,
    TrackerError, TrackerState,
};
pub use workflow::{
    AgentLimitsConfig, BaseRef, DEFAULT_HOOK_TIMEOUT_MS, FallbackPolicyConfig, HooksConfig,
    MAX_FRONT_MATTER_BYTES, MAX_WORKFLOW_BYTES, PollingConfig, ProviderConfig, RoutingConfig,
    TrackerConfig, TrackerKind, VerificationCommand, VerificationConfig, Workflow, WorkflowConfig,
    WorkflowError, WorkspaceConfig,
};
pub use worktree::{
    PreparedWorktree, WorktreeError, WorktreeFileStatus, WorktreeInspection, WorktreeManager,
    WorktreeRecord, trusted_minimal_env, validate_task_key,
};
