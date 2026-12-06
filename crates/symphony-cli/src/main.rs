#![forbid(unsafe_code)]

mod adapters;
mod autostart;
mod evidence;
mod init;
mod ipc;
mod logging;
mod planner;
mod project;
mod service;
mod tui;
mod views;
mod worker;

use std::collections::HashMap;
use std::fmt::Write as _;
use std::fs::File;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use chrono::Utc;
use clap::{Parser, Subcommand};
use serde::Serialize;
use sha2::{Digest, Sha256};
use symphony_core::{
    Attempt, ExecutionMode, InteractionDecision, Issue, Journal, JournalTaskRecord,
    ModeChangeReceipt, ProjectDb, ProviderCapabilities, ProviderId, ServiceMetaRecord,
    SessionMessageOutcome, ShutdownReport, SubtaskSpec, TaskCategory, TaskId, TaskOwner,
    TaskRouteStatus, Tracker, TrackerId, TrackerKind, TrackerState, Workflow,
    resolve_effective_mode,
};
use symphony_trackers::{
    CreateTaskInput, CreateTaskOutcome, DRAFT_INELIGIBLE_REASON, EditTaskInput, JIRA_TRACKER_ID,
    KeyedRunLookup, LOCAL_TRACKER_ID, LocalTracker, LocalTrackerHook, PlanSplitOwnership,
    TaskInteractionOptions, validate_tracker_config,
};

const MAX_DERIVED_TITLE_BYTES: usize = 120;
const MAX_PLAN_FILE_BYTES: u64 = 256 * 1024;

use crate::ipc::{IpcClientError, IpcRequest, IpcResponse, send_request};
use crate::project::{ProjectLock, ProjectPaths};
use crate::service::{TestWorkerMode, run_service};
use crate::views::{
    DecomposeView, LearnHintView, LogsView, ModeView, PlanRunView, PlanSubtaskView,
    SNAPSHOT_MODE_OFFLINE, StatusView, TaskAddView, TaskListView, TaskView,
    build_offline_status_view,
};

#[derive(Debug, Parser)]
#[command(name = "symphony", version, about = "Local Symphony Phase 1 CLI")]
struct Cli {
    /// Optional project state directory override (also honored via SYMPHONY_STATE_DIR env var).
    #[arg(long, global = true)]
    state_dir: Option<PathBuf>,

    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Initialize a local Git project and its default workflow.
    Init {
        #[arg(default_value = ".")]
        path: PathBuf,

        /// Provider to configure; by default the first of claude, codex, antigravity-acp, opencode found on PATH.
        #[arg(long, value_parser = init::PROVIDER_IDS)]
        provider: Option<String>,
    },
    /// Validate a workflow file and render deterministic example prompts without launching a provider or mutating the project.
    Preflight {
        /// Path to the workflow file (defaults to ./WORKFLOW.md).
        #[arg(long, default_value = "WORKFLOW.md")]
        workflow: PathBuf,

        /// Emit machine-readable JSON output.
        #[arg(long)]
        json: bool,
    },

    /// Run the foreground Symphony scheduler service for this project.
    Start {
        /// Path to the workflow file (defaults to ./WORKFLOW.md).
        #[arg(long, default_value = "WORKFLOW.md")]
        workflow: PathBuf,

        /// In-process / fixture worker behavior (launches zero real Codex processes).
        #[arg(long, value_enum, hide = true)]
        test_worker: Option<TestWorkerMode>,

        /// Optional JSON fixture spec for `--test-worker supervised-fixture`.
        #[arg(long, hide = true)]
        fixture_spec: Option<PathBuf>,
    },

    /// Internal private worker supervisor entry point (uses stdin as controller-lifetime pipe).
    #[command(name = "__worker-supervisor", hide = true)]
    WorkerSupervisor,

    /// Stop the running Symphony service gracefully and report final teardown status.
    Stop {
        /// Optional shutdown reason.
        #[arg(long, default_value = "operator stop")]
        reason: String,

        /// Emit machine-readable JSON output.
        #[arg(long)]
        json: bool,
    },

    /// Queue work from an idea (planned into parallel steps when long) or a Markdown plan file.
    Run {
        /// Requirement text (mutually exclusive with `--plan`).
        #[arg(
            value_name = "REQUIREMENT",
            required_unless_present = "plan",
            conflicts_with = "plan"
        )]
        requirement: Option<String>,

        /// Path to a Markdown plan file (mutually exclusive with requirement text).
        #[arg(
            long,
            value_name = "FILE",
            required_unless_present = "requirement",
            conflicts_with = "requirement"
        )]
        plan: Option<PathBuf>,

        /// Optional caller-supplied idempotency key (replays return the existing task).
        #[arg(long = "id")]
        idempotency_key: Option<String>,

        /// Optional priority (1 = highest .. 4 = lowest).
        #[arg(long)]
        priority: Option<u8>,

        /// Optional per-task execution mode override (`auto`, `supervised`, `collaborate`, `learn`).
        #[arg(long)]
        mode: Option<ExecutionMode>,

        /// Route this task to a configured provider.
        #[arg(long)]
        provider: Option<ProviderId>,

        /// Match a configured category route.
        #[arg(long)]
        category: Option<TaskCategory>,

        /// Repeatable label tag.
        #[arg(long = "label")]
        labels: Vec<String>,

        /// Repeatable dependency task ID, identifier, or idempotency key.
        #[arg(long = "dep", alias = "depends-on")]
        deps: Vec<String>,

        /// Hold the created task(s) as drafts awaiting review until `symphony task start <ID>`.
        #[arg(long)]
        review: bool,

        /// Disable deterministic `## ` section splitting for `--plan` files and create a single task.
        #[arg(long)]
        no_split: bool,

        /// Skip automatic planning and create one task from the idea.
        #[arg(long, conflicts_with = "split")]
        no_plan: bool,

        /// Deprecated alias for automatic planning; forces a planning call for the idea.
        #[arg(long, conflicts_with_all = ["no_plan", "no_split"])]
        split: bool,

        /// Emit machine-readable JSON output.
        #[arg(long)]
        json: bool,
    },

    /// Manage global and project execution mode defaults (Phase 3A).
    Mode {
        #[command(subcommand)]
        action: ModeAction,
    },

    /// Manage local queue tasks and task lifecycle transitions.
    #[command(visible_alias = "tasks")]
    Task {
        #[command(subcommand)]
        action: TaskAction,
    },

    /// Open the terminal task monitor.
    Tui,

    /// Inspect live service status or the last committed offline snapshot.
    Status {
        /// Emit machine-readable JSON output.
        #[arg(long)]
        json: bool,
    },

    /// Show structured task events and activity logs.
    Logs {
        /// Task ID, identifier (e.g. SYM-1), or idempotency key.
        id: String,

        /// Maximum number of recent events to return.
        #[arg(long, default_value_t = 100)]
        limit: usize,

        /// Emit machine-readable JSON output.
        #[arg(long)]
        json: bool,
    },
}

#[derive(Debug, Subcommand)]
enum ModeAction {
    /// Show global, project, and effective execution mode.
    Show {
        /// Emit machine-readable JSON output.
        #[arg(long)]
        json: bool,
    },
    /// Set the global or project execution mode (`auto`, `supervised`, `collaborate`, `learn`).
    Set {
        /// Execution mode to set (`auto`, `supervised`, `collaborate`, `learn`).
        mode: ExecutionMode,

        /// Apply to global default instead of project scope.
        #[arg(long)]
        global: bool,

        /// Apply to project scope (default when `--global` is omitted).
        #[arg(long)]
        project: bool,

        /// Emit machine-readable JSON output.
        #[arg(long)]
        json: bool,
    },
}

#[derive(Debug, Subcommand)]
enum LearnAction {
    /// Reveal the next progressive hint before a solution (Phase 3D).
    Hint {
        /// Task ID, identifier, or idempotency key.
        id: String,

        /// Emit machine-readable JSON output.
        #[arg(long)]
        json: bool,
    },
    /// Submit the human implementation attempt for read-only review and learning summary (Phase 3D).
    Submit {
        /// Task ID, identifier, or idempotency key.
        id: String,

        /// Optional reflection or notes from the human attempt.
        #[arg(long)]
        notes: Option<String>,

        /// Emit machine-readable JSON output.
        #[arg(long)]
        json: bool,
    },
}

#[derive(Debug, Subcommand)]
enum TaskAction {
    /// Create a local task (use `--id KEY` for replay-safe idempotency).
    Add {
        /// Optional caller-supplied idempotency key.
        #[arg(long = "id")]
        idempotency_key: Option<String>,

        /// Task title.
        #[arg(long)]
        title: String,

        /// Optional task description.
        #[arg(long)]
        description: Option<String>,

        /// Optional priority (1 = highest .. 4 = lowest).
        #[arg(long)]
        priority: Option<u8>,

        /// Repeatable label tag.
        #[arg(long = "label")]
        labels: Vec<String>,

        /// Route this task to a configured provider.
        #[arg(long)]
        provider: Option<ProviderId>,

        /// Match a configured category route.
        #[arg(long)]
        category: Option<TaskCategory>,

        /// Repeatable dependency task ID, identifier, or idempotency key.
        #[arg(long = "depends-on")]
        depends_on: Vec<String>,

        /// Optional per-task execution mode override (`auto`, `supervised`, `collaborate`, `learn`).
        #[arg(long)]
        mode: Option<ExecutionMode>,

        /// Explicit edit/execution owner (`agent` or `human`).
        #[arg(long)]
        owner: Option<TaskOwner>,

        /// Optional parent task ID/identifier for Collaborate subtask decomposition.
        #[arg(long)]
        parent: Option<String>,

        /// Optional explicit edit workspace key (duplicate active keys are refused).
        #[arg(long)]
        workspace_key: Option<String>,

        /// Emit machine-readable JSON output.
        #[arg(long)]
        json: bool,
    },

    /// List local tasks with tracker eligibility and journal state.
    List {
        /// Optional tracker state filter (`Open`, `Done`, `Canceled`).
        #[arg(long)]
        state: Option<TrackerState>,

        /// Emit machine-readable JSON output.
        #[arg(long)]
        json: bool,
    },

    /// Show detailed tracker and journal state for one task.
    Show {
        /// Task ID, identifier (e.g. SYM-1), or idempotency key.
        id: String,

        /// Emit machine-readable JSON output.
        #[arg(long)]
        json: bool,
    },

    /// Release a draft task created with `symphony run --review` for dispatch (idempotent).
    Start {
        /// Task ID, identifier, or idempotency key.
        id: String,

        /// Optional optimistic concurrency revision check.
        #[arg(long)]
        expected_revision: Option<u64>,

        /// Emit machine-readable JSON output.
        #[arg(long)]
        json: bool,
    },

    /// Edit an Open task that is not currently claimed or running.
    Edit {
        /// Task ID, identifier, or idempotency key.
        id: String,

        /// Replace task title.
        #[arg(long)]
        title: Option<String>,

        /// Replace task description text (mutually exclusive with `--description-file`).
        #[arg(long, conflicts_with = "description_file")]
        description: Option<String>,

        /// Read replacement description verbatim from a UTF-8 file (mutually exclusive with `--description`).
        #[arg(long, value_name = "FILE", conflicts_with = "description")]
        description_file: Option<PathBuf>,

        /// Replace priority (1 = highest .. 4 = lowest).
        #[arg(long)]
        priority: Option<u8>,

        /// Replace user labels (repeatable; preserves internal tracker labels).
        #[arg(long = "label")]
        labels: Vec<String>,

        /// Replace explicit provider route.
        #[arg(long)]
        provider: Option<ProviderId>,

        /// Replace category route.
        #[arg(long)]
        category: Option<TaskCategory>,

        /// Optional optimistic concurrency revision check.
        #[arg(long)]
        expected_revision: Option<u64>,

        /// Emit machine-readable JSON output.
        #[arg(long)]
        json: bool,
    },

    /// Update priority (1..=4) of an Open task.
    Priority {
        /// Task ID, identifier, or idempotency key.
        id: String,

        /// Priority (1 = highest .. 4 = lowest).
        priority: u8,

        /// Optional optimistic concurrency revision check.
        #[arg(long)]
        expected_revision: Option<u64>,

        /// Emit machine-readable JSON output.
        #[arg(long)]
        json: bool,
    },

    /// Cancel a task safely (requires a live service).
    Cancel {
        /// Task ID, identifier, or idempotency key.
        id: String,

        /// Cancellation reason.
        #[arg(long, default_value = "operator canceled")]
        reason: String,

        /// Emit machine-readable JSON output.
        #[arg(long)]
        json: bool,
    },

    /// Retry a halted task or clear a waiting task's pinned route (requires a live service).
    #[command(visible_alias = "resume")]
    Retry {
        /// Task ID, identifier, or idempotency key.
        id: String,

        /// Change request feedback (required for HumanReview).
        #[arg(long)]
        changes: Option<String>,

        /// Additional task turns allowance (for BudgetExhausted).
        #[arg(long)]
        add_turns: Option<u32>,

        /// Additional active execution seconds allowance (for BudgetExhausted).
        #[arg(long)]
        add_seconds: Option<u64>,

        /// Additional advisory token allowance (for BudgetExhausted).
        #[arg(long)]
        add_tokens: Option<u64>,

        /// Expected task revision (required for BudgetExhausted extensions).
        #[arg(long)]
        expected_revision: Option<u64>,

        /// Emit machine-readable JSON output.
        #[arg(long)]
        json: bool,
    },

    /// Re-run verification on a HumanReview task without starting Codex (requires a live service).
    Verify {
        /// Task ID, identifier, or idempotency key.
        id: String,

        /// Emit machine-readable JSON output.
        #[arg(long)]
        json: bool,
    },

    /// Mark an already verified HumanReview task Done (works online or offline under project lock).
    Done {
        /// Task ID, identifier, or idempotency key.
        id: String,

        /// Optional optimistic concurrency revision check.
        #[arg(long)]
        expected_revision: Option<u64>,

        /// Emit machine-readable JSON output.
        #[arg(long)]
        json: bool,
    },

    /// Set a task's execution mode (`auto`, `supervised`, `collaborate`, `learn`), applying at the next safe checkpoint if live.
    Mode {
        /// Task ID, identifier, or idempotency key.
        id: String,

        /// New execution mode.
        mode: ExecutionMode,

        /// Emit machine-readable JSON output.
        #[arg(long)]
        json: bool,
    },

    /// Transfer explicit edit ownership (`agent` or `human`), refusing conflicting concurrent edit ownership.
    Owner {
        /// Task ID, identifier, or idempotency key.
        id: String,

        /// New owner (`agent` or `human`).
        owner: TaskOwner,

        /// Emit machine-readable JSON output.
        #[arg(long)]
        json: bool,
    },

    /// Approve a pending Supervised consequential action bound to the exact request ID and revision.
    Approve {
        /// Task ID, identifier, or idempotency key.
        id: String,

        /// Exact pending interaction request ID.
        #[arg(long)]
        request_id: String,

        /// Exact bound journal revision.
        #[arg(long)]
        revision: u64,

        /// Optional operator note.
        #[arg(long)]
        note: Option<String>,

        /// Emit machine-readable JSON output.
        #[arg(long)]
        json: bool,
    },

    /// Reject a pending Supervised consequential action bound to the exact request ID and revision.
    Reject {
        /// Task ID, identifier, or idempotency key.
        id: String,

        /// Exact pending interaction request ID.
        #[arg(long)]
        request_id: String,

        /// Exact bound journal revision.
        #[arg(long)]
        revision: u64,

        /// Optional rejection reason.
        #[arg(long)]
        reason: Option<String>,

        /// Emit machine-readable JSON output.
        #[arg(long)]
        json: bool,
    },

    /// Answer a pending Supervised input request bound to the exact request ID and revision.
    Respond {
        /// Task ID, identifier, or idempotency key.
        id: String,

        /// Exact pending interaction request ID.
        #[arg(long)]
        request_id: String,

        /// Exact bound journal revision.
        #[arg(long)]
        revision: u64,

        /// Human answer text.
        #[arg(long)]
        answer: String,

        /// Emit machine-readable JSON output.
        #[arg(long)]
        json: bool,
    },

    /// Decompose a task into Collaborate subtasks with explicit ownership and independent workspaces.
    Decompose {
        /// Parent task ID, identifier, or idempotency key.
        id: String,

        /// Repeatable subtask spec formatted as `TITLE` or `TITLE:agent|human` or `TITLE:agent|human:WORKSPACE_KEY`.
        #[arg(long = "subtask", required = true)]
        subtasks: Vec<String>,

        /// Emit machine-readable JSON output.
        #[arg(long)]
        json: bool,
    },

    /// Send a live session message to an active Collaborate task (only when the adapter supports it).
    Message {
        /// Task ID, identifier, or idempotency key.
        id: String,

        /// Message text to deliver to the active session.
        #[arg(long)]
        text: String,

        /// Emit machine-readable JSON output.
        #[arg(long)]
        json: bool,
    },

    /// Learn mode human controls (progressive hints and attempt submission).
    Learn {
        #[command(subcommand)]
        action: LearnAction,
    },
}

#[derive(Debug, Serialize)]
struct PreflightReport {
    status: &'static str,
    mode: &'static str,
    dispatch_enabled: bool,
    provider_launched: bool,
    project_mutated: bool,
    workflow_path: PathBuf,
    workflow_digest_sha256: String,
    tracker: String,
    workspace_root: PathBuf,
    base_ref: String,
    default_provider: Option<ProviderId>,
    providers: Vec<PreflightProvider>,
    #[serde(flatten)]
    default_policy: Option<PreflightPolicy>,
    verification_commands: usize,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    configured_hooks: Vec<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    hooks_timeout_ms: Option<u64>,
    rendered_first_attempt_bytes: usize,
    rendered_retry_attempt_bytes: usize,
    note: &'static str,
}

#[derive(Debug, Serialize)]
struct PreflightProvider {
    provider: ProviderId,
    authorized: bool,
    registered: bool,
    reason: Option<String>,
    declared_capabilities: Option<ProviderCapabilities>,
    security: symphony_core::NativeSecurity,
    #[serde(flatten)]
    policy: PreflightPolicy,
}

#[derive(Debug, Clone, Serialize)]
struct PreflightPolicy {
    model: String,
    effort: Option<String>,
    account_class: String,
    profile: String,
    approval_policy: String,
}

fn main() -> Result<()> {
    let cli = Cli::parse();

    // Run the private worker supervisor synchronously with zero Tokio overhead
    // so it inherits minimal FDs and uses stdin as the controller-lifetime pipe.
    if matches!(cli.command, Command::WorkerSupervisor) {
        symphony_core::run_supervisor_from_stdio()
            .map_err(|err| anyhow::anyhow!("worker supervisor failed: {err}"))?;
        return Ok(());
    }

    if !matches!(cli.command, Command::Tui) {
        init_tracing();
    }
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("failed to build Tokio runtime")?;
    rt.block_on(run_async_cli(cli))
}

async fn run_async_cli(cli: Cli) -> Result<()> {
    match cli.command {
        Command::Init { path, provider } => init::initialize(&path, provider.as_deref()),
        Command::WorkerSupervisor => unreachable!("handled synchronously"),
        Command::Preflight { workflow, json } => {
            run_preflight(workflow, cli.state_dir.as_deref(), json)
        }
        Command::Start {
            workflow,
            test_worker,
            fixture_spec,
        } => {
            let paths = ProjectPaths::resolve(cli.state_dir)?;
            run_service(paths, workflow, test_worker, fixture_spec).await
        }
        Command::Stop { reason, json } => {
            let paths = ProjectPaths::resolve(cli.state_dir)?;
            run_stop(&paths, reason, json).await
        }
        Command::Run {
            requirement,
            plan,
            idempotency_key,
            priority,
            mode,
            provider,
            category,
            labels,
            deps,
            review,
            no_split,
            no_plan,
            split,
            json,
        } => {
            let paths = ProjectPaths::resolve(cli.state_dir.clone())?;
            if split {
                eprintln!("warning: `--split` is deprecated; `run` now plans automatically");
            }
            autostart_for_work(&paths, cli.state_dir.as_deref()).await;
            run_quick_task(
                &paths,
                QuickRunArgs {
                    requirement,
                    plan,
                    idempotency_key,
                    priority,
                    mode,
                    provider,
                    category,
                    labels,
                    deps,
                    review,
                    no_split,
                    no_plan,
                    force_plan: split,
                    json,
                },
            )
            .await
        }
        Command::Mode { action } => {
            let paths = ProjectPaths::resolve(cli.state_dir)?;
            run_mode_action(&paths, action).await
        }
        Command::Task { action } => {
            let paths = ProjectPaths::resolve(cli.state_dir.clone())?;
            if matches!(
                action,
                TaskAction::Add { .. }
                    | TaskAction::Start { .. }
                    | TaskAction::Retry { .. }
                    | TaskAction::Verify { .. }
                    | TaskAction::Approve { .. }
                    | TaskAction::Reject { .. }
                    | TaskAction::Respond { .. }
                    | TaskAction::Decompose { .. }
            ) {
                autostart_for_work(&paths, cli.state_dir.as_deref()).await;
            }
            run_task_action(&paths, action).await
        }
        Command::Tui => {
            let paths = ProjectPaths::resolve(cli.state_dir)?;
            tui::run(&paths).await
        }
        Command::Status { json } => {
            let paths = ProjectPaths::resolve(cli.state_dir)?;
            run_status(&paths, json).await
        }
        Command::Logs { id, limit, json } => {
            let paths = ProjectPaths::resolve(cli.state_dir)?;
            run_logs(&paths, id, limit, json).await
        }
    }
}

/// Starts the service on demand before commands that hand work to the scheduler. Local tracker
/// only, read from WORKFLOW.md itself: an autostarted Jira service would poll and dispatch
/// tickets nobody asked it to run, so an unreadable workflow never autostarts.
async fn autostart_for_work(paths: &ProjectPaths, state_dir_override: Option<&Path>) {
    if !autostart::disabled() && workflow_tracker_kind(paths) == Some(TrackerKind::Local) {
        autostart::autostart(paths, state_dir_override).await;
    }
}

fn init_tracing() {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn"));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .try_init();
}

fn run_preflight(
    workflow_path: PathBuf,
    state_dir_override: Option<&Path>,
    json: bool,
) -> Result<()> {
    let mut workflow = Workflow::load(&workflow_path)?;
    if workflow.config.workspace.root.as_os_str().is_empty() {
        let dir = workflow_path.parent().filter(|p| !p.as_os_str().is_empty());
        let repo = std::fs::canonicalize(dir.unwrap_or(Path::new(".")))?;
        let default = ProjectPaths::default_workspace_root_for_repo(&repo, state_dir_override)?;
        workflow = workflow.with_default_workspace_root(&default);
    }
    validate_tracker_config(&workflow.config.tracker).with_context(|| {
        format!(
            "invalid tracker configuration for kind `{}`",
            workflow.config.tracker.kind
        )
    })?;
    let registry = adapters::production_registry();
    let default_provider = workflow.config.effective_default_provider();
    let mut providers = Vec::new();
    for (provider, config) in &workflow.config.providers {
        let factory = registry.get(provider);
        let registered = factory.is_some();
        if registered {
            registry
                .validate_static_policy(provider, config)
                .with_context(|| format!("invalid provider policy for `{provider}`"))?;
        }
        providers.push(PreflightProvider {
            provider: provider.clone(),
            authorized: config.authorized,
            registered,
            declared_capabilities: factory.map(|adapter| adapter.declared_capabilities()),
            security: factory
                .map(|adapter| adapter.native_security())
                .unwrap_or_default(),
            reason: if !registered {
                Some("no adapter registered".to_owned())
            } else if !config.authorized {
                Some("unauthorized in workflow configuration".to_owned())
            } else {
                None
            },
            policy: PreflightPolicy {
                model: config.model.to_string(),
                effort: config.effort.map(|effort| effort.to_string()),
                account_class: config.account_class.to_string(),
                profile: config.profile.to_string(),
                approval_policy: config.approval_policy.to_string(),
            },
        });
    }
    let default_policy = providers
        .iter()
        .find(|configured| Some(&configured.provider) == default_provider.as_ref())
        .map(|configured| configured.policy.clone());
    let example_issue = Issue::preflight_example();

    let first_prompt = workflow.render_prompt(&example_issue, Attempt::First)?;
    let retry_attempt = Attempt::retry(1).expect("1 is non-zero");
    let retry_prompt = workflow.render_prompt(&example_issue, retry_attempt)?;

    let mut configured_hooks = Vec::new();
    if workflow.config.hooks.after_create.is_some() {
        configured_hooks.push("after_create");
    }
    if workflow.config.hooks.before_run.is_some() {
        configured_hooks.push("before_run");
    }
    if workflow.config.hooks.after_run.is_some() {
        configured_hooks.push("after_run");
    }
    if workflow.config.hooks.before_remove.is_some() {
        configured_hooks.push("before_remove");
    }
    let hooks_timeout_ms = if configured_hooks.is_empty() {
        None
    } else {
        Some(workflow.config.hooks.timeout_ms)
    };

    let report = PreflightReport {
        status: "config_ok",
        mode: "configuration-only",
        dispatch_enabled: false,
        provider_launched: false,
        project_mutated: false,
        workflow_path,
        workflow_digest_sha256: workflow.digest.as_str().to_owned(),
        tracker: workflow.config.tracker.kind.to_string(),
        workspace_root: workflow.config.workspace.root.clone(),
        base_ref: workflow.config.workspace.base_ref.to_string(),
        default_provider,
        providers,
        default_policy,
        verification_commands: workflow.config.verification.commands.len(),
        configured_hooks,
        hooks_timeout_ms,
        rendered_first_attempt_bytes: first_prompt.len(),
        rendered_retry_attempt_bytes: retry_prompt.len(),
        note: "Configuration-only preflight passed. Actual dispatch is disabled; live provider discovery and host confinement checks were not executed.",
    };

    if json {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        println!("Symphony preflight: OK (configuration-only; actual dispatch disabled)");
        println!("  workflow: {}", report.workflow_path.display());
        println!("  digest (sha256): {}", report.workflow_digest_sha256);
        println!("  tracker: {}", report.tracker);
        println!("  workspace.root: {}", report.workspace_root.display());
        println!("  workspace.base_ref: {}", report.base_ref);
        for provider in &report.providers {
            let policy = &provider.policy;
            println!(
                "  {}: model={} effort={} account={} profile={} approval={} | {}",
                provider.provider,
                policy.model,
                policy.effort.as_deref().unwrap_or("<default>"),
                policy.account_class,
                policy.profile,
                policy.approval_policy,
                security_summary(&serde_json::to_value(&provider.security)?),
            );
            if let Some(reason) = &provider.reason {
                println!("    {reason}");
            }
        }
        println!("  verification.commands: {}", report.verification_commands);
        if !report.configured_hooks.is_empty() {
            println!(
                "  hooks: {} (timeout_ms={})",
                report.configured_hooks.join(", "),
                report
                    .hooks_timeout_ms
                    .unwrap_or(workflow.config.hooks.timeout_ms)
            );
        }
        println!(
            "  prompt render: first={} bytes, retry(1)={} bytes",
            report.rendered_first_attempt_bytes, report.rendered_retry_attempt_bytes
        );
        println!("  dispatch: disabled (no provider launched, no project mutated)");
    }

    Ok(())
}

async fn run_stop(paths: &ProjectPaths, reason: String, json: bool) -> Result<()> {
    let req = IpcRequest::Stop { reason };
    let data = require_live_service(paths, &req).await?;
    let report: ShutdownReport = serde_json::from_value(data)?;
    if json {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        println!(
            "Symphony stopped: interrupted={}, cleanly_stopped={}, unconfirmed={}",
            report.interrupted_workers,
            report.cleanly_stopped_workers,
            report.unconfirmed_workers.len()
        );
    }
    Ok(())
}

struct QuickRunArgs {
    requirement: Option<String>,
    plan: Option<PathBuf>,
    idempotency_key: Option<String>,
    priority: Option<u8>,
    mode: Option<ExecutionMode>,
    provider: Option<ProviderId>,
    category: Option<TaskCategory>,
    labels: Vec<String>,
    deps: Vec<String>,
    review: bool,
    no_split: bool,
    no_plan: bool,
    /// Plan even a short idea (the deprecated `--split` alias).
    force_plan: bool,
    json: bool,
}

struct LocalTaskAddArgs {
    command_name: &'static str,
    input: CreateTaskInput,
    mode: Option<ExecutionMode>,
    owner: Option<TaskOwner>,
    parent: Option<String>,
    workspace_key: Option<String>,
    draft: bool,
    plan_split: Option<PlanSplitOwnership>,
}

fn truncate_at_char_boundary(text: &str, max_bytes: usize) -> &str {
    if text.len() <= max_bytes {
        return text;
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    text[..end].trim_end()
}

fn title_from_requirement(requirement: &str) -> Result<String> {
    for line in requirement.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let cleaned = trimmed.trim_start_matches('#').trim();
        if !cleaned.is_empty() {
            let truncated = truncate_at_char_boundary(cleaned, MAX_DERIVED_TITLE_BYTES);
            if !truncated.is_empty() {
                return Ok(truncated.to_owned());
            }
        }
    }
    bail!("requirement text must contain a non-empty title line");
}

fn read_bounded_utf8_file(path: &Path, kind: &str) -> Result<String> {
    let file =
        File::open(path).with_context(|| format!("failed to open {kind} `{}`", path.display()))?;
    if let Ok(meta) = file.metadata()
        && meta.len() > MAX_PLAN_FILE_BYTES
    {
        bail!(
            "{kind} `{}` is too large ({} bytes; maximum is {} bytes)",
            path.display(),
            meta.len(),
            MAX_PLAN_FILE_BYTES
        );
    }
    let mut bytes = Vec::new();
    file.take(MAX_PLAN_FILE_BYTES + 1)
        .read_to_end(&mut bytes)
        .with_context(|| format!("failed to read {kind} `{}`", path.display()))?;
    if bytes.len() as u64 > MAX_PLAN_FILE_BYTES {
        bail!(
            "{kind} `{}` exceeds maximum size of {} bytes",
            path.display(),
            MAX_PLAN_FILE_BYTES
        );
    }
    let content = String::from_utf8(bytes)
        .map_err(|_| anyhow::anyhow!("{kind} `{}` is not valid UTF-8", path.display()))?;
    if content.trim().is_empty() {
        bail!("{kind} `{}` is empty", path.display());
    }
    Ok(content)
}

/// Strips 0..=3 leading ASCII spaces per CommonMark's non-indented block rule.
/// Lines indented 4+ spaces or starting with a tab are indented code blocks, not fences/headings.
fn strip_up_to_3_spaces(line: &str) -> Option<&str> {
    let bytes = line.as_bytes();
    let mut i = 0;
    while i < bytes.len() && bytes[i] == b' ' {
        i += 1;
        if i > 3 {
            return None;
        }
    }
    if i < bytes.len() && bytes[i] == b'\t' {
        return None;
    }
    Some(&line[i..])
}

fn fence_run(unindented: &str) -> Option<(char, usize, &str)> {
    let first = unindented.chars().next()?;
    if first != '`' && first != '~' {
        return None;
    }
    let len = unindented.bytes().take_while(|&b| b == first as u8).count();
    if len < 3 {
        return None;
    }
    Some((first, len, &unindented[len..]))
}

/// Advances HTML comment block state starting from a line known to be inside (or opening)
/// a CommonMark §4.6 type 2 HTML comment block (`<!-- ... -->`).
/// Returns `true` when an HTML comment remains open past the end of `rest`.
fn html_comment_remains_open(mut rest: &str) -> bool {
    loop {
        let Some(close_pos) = rest.find("-->") else {
            return true;
        };
        let after_close = rest[close_pos + 3..].trim_start();
        if after_close.starts_with("<!--") {
            rest = after_close;
        } else {
            return false;
        }
    }
}

#[derive(Default)]
struct MarkdownFenceTracker {
    open_fence: Option<(char, usize)>,
    in_html_comment: bool,
    /// Set when a prior pass found an unclosed `<!--`; headings are then never hidden by comments.
    ignore_html_comments: bool,
}

impl MarkdownFenceTracker {
    /// Advances CommonMark fenced-code and HTML-comment block state for `line`
    /// (without trailing `\r`/`\n`).
    /// Returns `Some(unindented)` only for active non-indented lines outside code fences
    /// and HTML comment blocks.
    fn process_line<'a>(&mut self, line: &'a str) -> Option<&'a str> {
        let unindented = strip_up_to_3_spaces(line);
        if let Some((fence_char, fence_len)) = self.open_fence {
            if let Some(candidate) = unindented
                && let Some((ch, len, rest)) = fence_run(candidate)
                && ch == fence_char
                && len >= fence_len
                && rest.trim().is_empty()
            {
                self.open_fence = None;
            }
            return None;
        }
        if self.in_html_comment {
            self.in_html_comment = html_comment_remains_open(line);
            return None;
        }
        let candidate = unindented?;
        if let Some((ch, len, rest)) = fence_run(candidate)
            && (ch != '`' || !rest.contains('`'))
        {
            self.open_fence = Some((ch, len));
            return None;
        }
        if !self.ignore_html_comments && candidate.starts_with("<!--") {
            self.in_html_comment = html_comment_remains_open(candidate);
            return None;
        }
        Some(candidate)
    }
}

struct PlanSection {
    title: String,
    description: String,
}

/// Computes a deterministic SHA-256 hex digest over the full ordered split plan (count plus
/// each section's title and verbatim description) with length-prefixed framing.
fn compute_plan_split_digest(sections: &[PlanSection]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"symphony-plan-split-v1\0");
    hasher.update((sections.len() as u64).to_le_bytes());
    for section in sections {
        hasher.update((section.title.len() as u64).to_le_bytes());
        hasher.update(section.title.as_bytes());
        hasher.update((section.description.len() as u64).to_le_bytes());
        hasher.update(section.description.as_bytes());
    }
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(digest.len() * 2);
    for byte in digest {
        let _ = write!(&mut hex, "{byte:02x}");
    }
    hex
}

/// Deterministically splits a Markdown plan into ordered sections on CommonMark ATX level-2
/// headings (`## ` with non-empty text, indented 0..=3 spaces) outside fenced code blocks
/// and HTML comment blocks (`<!-- ... -->`).
///
/// Returns `Vec::new()` when fewer than 2 sections are found so callers keep single-task behavior.
/// When 2+ sections are found, each section's description is the verbatim shared preamble before
/// the first `## ` heading concatenated with that section verbatim.
fn split_plan_sections(content: &str) -> Vec<PlanSection> {
    let (mut section_starts, unclosed_comment) = scan_plan_sections(content, false);
    if unclosed_comment {
        // An unclosed `<!--` would hide every later heading; fail safe by not treating it as a comment.
        section_starts = scan_plan_sections(content, true).0;
    }

    if section_starts.len() < 2 {
        return Vec::new();
    }

    let preamble = &content[..section_starts[0].0];
    let mut sections = Vec::with_capacity(section_starts.len());
    for (idx, (start, title)) in section_starts.iter().enumerate() {
        let end = section_starts
            .get(idx + 1)
            .map_or(content.len(), |(next_start, _)| *next_start);
        let section_verbatim = &content[*start..end];
        let mut description = String::with_capacity(preamble.len() + section_verbatim.len());
        description.push_str(preamble);
        description.push_str(section_verbatim);
        sections.push(PlanSection {
            title: title.clone(),
            description,
        });
    }
    sections
}

/// Returns `(section starts, whether an HTML comment was still open at end of file)`.
fn scan_plan_sections(content: &str, ignore_html_comments: bool) -> (Vec<(usize, String)>, bool) {
    let mut fences = MarkdownFenceTracker {
        ignore_html_comments,
        ..MarkdownFenceTracker::default()
    };
    let mut section_starts: Vec<(usize, String)> = Vec::new();
    let mut offset = 0;
    while offset < content.len() {
        let rest = &content[offset..];
        let (raw_line, line_len) = match rest.find('\n') {
            Some(pos) => (&rest[..pos], pos + 1),
            None => (rest, rest.len()),
        };
        let line = raw_line.strip_suffix('\r').unwrap_or(raw_line);
        if let Some(candidate) = fences.process_line(line)
            && let Some(heading_rest) = candidate.strip_prefix("## ")
        {
            let heading = heading_rest.trim();
            if !heading.is_empty() {
                let title = truncate_at_char_boundary(heading, MAX_DERIVED_TITLE_BYTES);
                if !title.is_empty() {
                    section_starts.push((offset, title.to_owned()));
                }
            }
        }
        offset += line_len;
    }

    (section_starts, fences.in_html_comment)
}

fn normalize_split_idempotency_base(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || c == '/' || c == '\\')
    {
        bail!(
            "invalid idempotency key `{raw}`: must be non-empty without whitespace, control characters, or path separators"
        );
    }
    Ok(trimmed.to_owned())
}

fn title_from_plan(path: &Path, content: &str) -> Result<String> {
    let mut fences = MarkdownFenceTracker::default();
    for line in content.lines() {
        let Some(candidate) = fences.process_line(line) else {
            continue;
        };
        if let Some(rest) = candidate.strip_prefix("# ") {
            let heading = rest.trim();
            if !heading.is_empty() {
                let truncated = truncate_at_char_boundary(heading, MAX_DERIVED_TITLE_BYTES);
                if !truncated.is_empty() {
                    return Ok(truncated.to_owned());
                }
            }
        }
    }
    let stem = path
        .file_stem()
        .and_then(|s| s.to_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            anyhow::anyhow!(
                "plan file `{}` has no `# ` heading and no valid file stem",
                path.display()
            )
        })?;
    let truncated = truncate_at_char_boundary(stem, MAX_DERIVED_TITLE_BYTES);
    if truncated.is_empty() {
        bail!(
            "plan file `{}` has no `# ` heading and no usable file stem",
            path.display()
        );
    }
    Ok(truncated.to_owned())
}

async fn preflight_plan_split(
    paths: &ProjectPaths,
    base_key: &str,
    count: usize,
    plan_digest: &str,
) -> Result<()> {
    let req = IpcRequest::PlanSplitPreflight {
        base_key: base_key.to_owned(),
        count,
        plan_digest: plan_digest.to_owned(),
        command_name: Some("run".to_owned()),
    };
    match send_request(&paths.socket_path, &req).await {
        Ok(IpcResponse::Err {
            code,
            retryable: false,
            message,
        }) if code == "invalid_request" && message.contains("plan_split_preflight") => {
            bail!(
                "{code}: running service does not support keyed plan-split validation (`plan_split_preflight`); restart `symphony start` with the updated binary ({message})"
            );
        }
        Ok(resp) => {
            let _: serde_json::Value = parse_ipc_data(resp)?;
            Ok(())
        }
        Err(IpcClientError::Unavailable) => {
            ensure_local_tracker_offline(paths, "run")?;
            if !paths.db_path.exists() {
                return Ok(());
            }
            let _lock = acquire_offline_mutation_lock(paths)?;
            let db = ProjectDb::open(&paths.db_path)?;
            let tracker = LocalTracker::new(db)?;
            if let Some(conflict) =
                tracker.find_plan_split_conflict_blocking(base_key, count, plan_digest)?
            {
                bail!("idempotency_conflict: {}", conflict.message);
            }
            Ok(())
        }
        Err(IpcClientError::Protocol(msg)) => bail!("{msg}"),
    }
}

async fn submit_local_task_add(
    paths: &ProjectPaths,
    args: LocalTaskAddArgs,
) -> Result<TaskAddView> {
    let req = if args.draft {
        IpcRequest::TaskAddDraft {
            input: args.input.clone(),
            mode: args.mode,
            owner: args.owner,
            parent: args.parent.clone(),
            workspace_key: args.workspace_key.clone(),
            command_name: Some(args.command_name.to_owned()),
            plan_split: args.plan_split.clone(),
        }
    } else {
        IpcRequest::TaskAdd {
            input: args.input.clone(),
            mode: args.mode,
            owner: args.owner,
            parent: args.parent.clone(),
            workspace_key: args.workspace_key.clone(),
            command_name: Some(args.command_name.to_owned()),
            plan_split: args.plan_split.clone(),
        }
    };
    match send_request(&paths.socket_path, &req).await {
        Ok(IpcResponse::Err {
            code,
            retryable: false,
            message,
        }) if args.draft && code == "invalid_request" && message.contains("task_add_draft") => {
            bail!(
                "{code}: running service does not support draft tasks (`task_add_draft`); restart `symphony start` with the updated binary ({message})"
            );
        }
        Ok(resp) => parse_ipc_data(resp),
        Err(IpcClientError::Unavailable) => {
            ensure_local_tracker_offline(paths, args.command_name)?;
            // Offline mutation: acquire the project lock and run the exact same SQLite transaction.
            let _lock = acquire_offline_mutation_lock(paths)?;
            paths.ensure_dirs()?;
            let db = ProjectDb::open(&paths.db_path)?;
            let journal = Journal::new(db.clone())?;
            let tracker = LocalTracker::new(db)?;
            let parent_id = match args.parent {
                Some(ref pref) => Some(tracker.resolve_task_id_blocking(pref)?),
                None => None,
            };
            let interaction = TaskInteractionOptions {
                mode: args.mode,
                owner: args.owner,
                parent_task_id: parent_id,
                workspace_key: args.workspace_key,
            };
            let hold_for_setup = !interaction.is_empty();
            let outcome = tracker.add_task_with_split_options_blocking(
                args.input,
                args.draft,
                hold_for_setup,
                interaction,
                args.plan_split,
            )?;
            let replayed = outcome.replayed;
            let (task, _) = finish_task_setup_blocking(&journal, &tracker, outcome)?;
            Ok(TaskAddView {
                service_running: false,
                replayed,
                task,
            })
        }
        Err(IpcClientError::Protocol(msg)) => bail!("{msg}"),
    }
}

/// Completes setup for a task created with a setup hold. The hold in `local_tasks.control_json`
/// keeps a service starting concurrently or after an init failure from claiming the task before
/// metadata commits. Init + setup-hold release commit in ONE SQLite transaction via
/// `LocalTrackerTxHook`, using the persisted original interaction options.
fn finish_task_setup_blocking(
    journal: &Journal,
    tracker: &LocalTracker,
    outcome: CreateTaskOutcome,
) -> Result<(symphony_core::Task, Option<JournalTaskRecord>)> {
    if outcome.task.state != TrackerState::Open || !outcome.setup_pending {
        return Ok((outcome.task, None));
    }
    let persisted = outcome.interaction;
    let meta = journal.get_service_meta_blocking().unwrap_or_default();
    let resolved = resolve_effective_mode(persisted.mode, meta.project_mode, meta.global_mode);
    let jrec = journal.initialize_task_interaction_atomic_blocking(
        tracker.tracker_id(),
        &outcome.task.id,
        persisted.mode,
        resolved.mode,
        persisted.owner.unwrap_or_default(),
        persisted.parent_task_id,
        persisted.workspace_key,
        Utc::now(),
        tracker.local_tx_hook(),
    )?;
    let task = tracker.get_task_blocking(outcome.task.id.as_str())?;
    Ok((task, Some(jrec)))
}

/// Creates every unkeyed `run --plan` subtask in one local-tracker transaction (online or offline):
/// either all subtasks with their chain and split ownership exist afterwards, or none do.
async fn submit_plan_split_add(
    paths: &ProjectPaths,
    items: Vec<(CreateTaskInput, PlanSplitOwnership)>,
    mode: Option<ExecutionMode>,
    draft: bool,
) -> Result<Vec<TaskAddView>> {
    let req = IpcRequest::TaskAddPlanSplit {
        items: items.clone(),
        mode,
        draft,
    };
    match send_request(&paths.socket_path, &req).await {
        Ok(IpcResponse::Err {
            code,
            retryable: false,
            message,
        }) if code == "invalid_request" && message.contains("task_add_plan_split") => {
            bail!(
                "{code}: running service does not support atomic plan splits (`task_add_plan_split`); restart `symphony start` with the updated binary ({message})"
            );
        }
        Ok(resp) => parse_ipc_data(resp),
        Err(IpcClientError::Unavailable) => {
            ensure_local_tracker_offline(paths, "run")?;
            let _lock = acquire_offline_mutation_lock(paths)?;
            paths.ensure_dirs()?;
            let db = ProjectDb::open(&paths.db_path)?;
            let journal = Journal::new(db.clone())?;
            let tracker = LocalTracker::new(db)?;
            let interaction = TaskInteractionOptions {
                mode,
                ..TaskInteractionOptions::default()
            };
            let hold_for_setup = !interaction.is_empty();
            let outcomes =
                tracker.add_plan_split_tasks_blocking(items, draft, hold_for_setup, interaction)?;
            outcomes
                .into_iter()
                .map(|outcome| {
                    let replayed = outcome.replayed;
                    let (task, _) = finish_task_setup_blocking(&journal, &tracker, outcome)?;
                    Ok(TaskAddView {
                        service_running: false,
                        replayed,
                        task,
                    })
                })
                .collect()
        }
        Err(IpcClientError::Protocol(msg)) => bail!("{msg}"),
    }
}

fn plan_subtask_view(index: usize, view: TaskAddView) -> PlanSubtaskView {
    PlanSubtaskView {
        index,
        id: view.task.id.as_str().to_owned(),
        identifier: view.task.identifier.clone(),
        title: view.task.title.clone(),
        replayed: view.replayed,
        depends_on: view
            .task
            .dependencies
            .iter()
            .map(|dep| dep.id.as_str().to_owned())
            .collect(),
        task: view.task,
    }
}

fn is_draft_task(task: &symphony_core::Task) -> bool {
    matches!(
        &task.dispatchability,
        symphony_core::Dispatchability::Ineligible { reason }
            if reason == DRAFT_INELIGIBLE_REASON
    )
}

fn print_single_run_result(view: &TaskAddView, json: bool) -> Result<()> {
    if json {
        println!("{}", serde_json::to_string_pretty(view)?);
    } else {
        let mode = if view.service_running {
            "online"
        } else {
            "offline"
        };
        let replay_note = if view.replayed { " (replayed)" } else { "" };
        let is_draft = is_draft_task(&view.task);
        let draft_note = if is_draft { " [draft]" } else { "" };
        println!(
            "{} ({}) [{} rev {}]{draft_note}{replay_note}: {} [mode: {mode}]",
            view.task.identifier,
            view.task.id,
            view.task.state,
            view.task.revision,
            view.task.title
        );
        if !view.service_running {
            if is_draft {
                println!(
                    "Task {} is queued as a draft awaiting review (no service is running). Review with `symphony task show {}`, release with `symphony task start {}`, and run `symphony start` to begin execution.",
                    view.task.identifier, view.task.identifier, view.task.identifier
                );
            } else {
                println!(
                    "Task {} is queued (no service is running). Run `symphony start` to begin execution.",
                    view.task.identifier
                );
            }
        } else if is_draft {
            println!(
                "Task {} is held as a draft awaiting review. Review with `symphony task show {}`, edit with `symphony task edit {}`, and release with `symphony task start {}`.",
                view.task.identifier,
                view.task.identifier,
                view.task.identifier,
                view.task.identifier
            );
        }
    }
    Ok(())
}

fn print_split_run_result(view: &PlanRunView, json: bool) -> Result<()> {
    if json {
        println!("{}", serde_json::to_string_pretty(view)?);
    } else {
        let mode = if view.service_running {
            "online"
        } else {
            "offline"
        };
        let count = view.subtasks.len();
        println!("Split plan into {count} subtasks [mode: {mode}]:");
        for item in &view.subtasks {
            let draft_note = if is_draft_task(&item.task) {
                " [draft]"
            } else {
                ""
            };
            let replay_note = if item.replayed { " (replayed)" } else { "" };
            let deps = if item.task.dependencies.is_empty() {
                "none".to_owned()
            } else {
                item.task
                    .dependencies
                    .iter()
                    .map(|dep| format!("{} ({})", dep.identifier, dep.id))
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            println!(
                "  {}. {} ({}) [{} rev {}]{draft_note}{replay_note}: {} [depends on: {deps}]",
                item.index,
                item.identifier,
                item.id,
                item.task.state,
                item.task.revision,
                item.title,
            );
        }
        let any_draft = view.subtasks.iter().any(|item| is_draft_task(&item.task));
        if !view.service_running {
            if any_draft {
                println!(
                    "{count} subtasks are queued as drafts awaiting review (no service is running). Review with `symphony task show <ID>`, release with `symphony task start <ID>`, and run `symphony start` to begin execution."
                );
            } else {
                println!(
                    "{count} subtasks are queued in dependency order (no service is running). Run `symphony start` to begin execution."
                );
            }
        } else if any_draft {
            println!(
                "{count} subtasks are held as drafts awaiting review. Review with `symphony task show <ID>`, edit with `symphony task edit <ID>`, and release with `symphony task start <ID>`."
            );
        }
    }
    Ok(())
}

async fn run_quick_task(paths: &ProjectPaths, args: QuickRunArgs) -> Result<()> {
    if args.plan.is_none()
        && let Some(requirement) = args.requirement.as_deref()
    {
        // Check keyed run ownership before gating on `--no-plan` or idea length so
        // replays never create a standalone duplicate alongside existing `K-1..K-n` subtasks.
        let existing = match args.idempotency_key.as_deref() {
            Some(raw) => lookup_keyed_run(paths, &normalize_split_idempotency_base(raw)?).await?,
            None => (KeyedRunLookup::Missing, false),
        };
        match existing {
            (KeyedRunLookup::Plan { tasks }, service_running) => {
                if args.no_plan {
                    bail!(
                        "idempotency_conflict: key `{}` belongs to a planned run and cannot be replayed with `--no-plan`",
                        args.idempotency_key.as_deref().unwrap_or_default().trim()
                    );
                }
                return replay_run_plan(paths, &args, requirement, tasks, service_running).await;
            }
            // Replay or conflict through the single-task path below without planning.
            (KeyedRunLookup::Single, _) => {}
            (KeyedRunLookup::Missing, _) => {
                if !args.no_plan && (args.force_plan || planner::should_plan(requirement)) {
                    let plan_result = match Workflow::load(&paths.workflow_path) {
                        Ok(loaded) => {
                            if loaded.config.tracker.kind == TrackerKind::Jira {
                                bail!(
                                    "`run` is only supported for the local tracker; the Jira tracker is read-only"
                                );
                            }
                            let workflow = loaded
                                .with_default_workspace_root(&paths.state_dir.join("worktrees"));
                            let repo_dir = paths
                                .workflow_path
                                .parent()
                                .filter(|p| !p.as_os_str().is_empty())
                                .unwrap_or_else(|| Path::new("."))
                                .to_path_buf();
                            let source = planner::AgentPlanSource { workflow, repo_dir };
                            source.propose(requirement).await
                        }
                        Err(err) => {
                            Err(format!("failed to load WORKFLOW.md for planning: {err:#}"))
                        }
                    };
                    if let Some(plan) = planner::plan_or_none(plan_result) {
                        return submit_run_plan(paths, &args, requirement, plan).await;
                    }
                }
            }
        }
    }

    let (title, description) = match (args.requirement, args.plan) {
        (Some(req_text), None) => {
            let title = title_from_requirement(&req_text)?;
            (title, Some(req_text))
        }
        (None, Some(plan_path)) => {
            let content = read_bounded_utf8_file(&plan_path, "plan file")?;
            if !args.no_split {
                let sections = split_plan_sections(&content);
                if sections.len() >= 2 {
                    let total = sections.len();
                    let plan_digest = compute_plan_split_digest(&sections);
                    let Some(raw_key) = args.idempotency_key.as_deref() else {
                        let base_key = format!("plan-{}", uuid::Uuid::new_v4());
                        let items = sections
                            .into_iter()
                            .enumerate()
                            .map(|(idx, section)| {
                                // Chain by the previous subtask's derived key, resolved in the
                                // same transaction that creates it.
                                let dependencies = match idx {
                                    0 => args.deps.clone(),
                                    _ => vec![format!("{base_key}-{idx}")],
                                };
                                let input = CreateTaskInput {
                                    idempotency_key: Some(format!("{base_key}-{}", idx + 1)),
                                    title: section.title,
                                    description: Some(section.description),
                                    priority: args.priority,
                                    labels: args.labels.clone(),
                                    dependencies,
                                    provider: args.provider.clone(),
                                    category: args.category.clone(),
                                    created_at: None,
                                };
                                let owner = PlanSplitOwnership {
                                    base_key: base_key.clone(),
                                    index: idx + 1,
                                    count: total,
                                    plan_digest: plan_digest.clone(),
                                    root: false,
                                };
                                (input, owner)
                            })
                            .collect();
                        let views =
                            submit_plan_split_add(paths, items, args.mode, args.review).await?;
                        let plan_view = PlanRunView {
                            service_running: views.first().is_some_and(|v| v.service_running),
                            split: true,
                            subtasks: views
                                .into_iter()
                                .enumerate()
                                .map(|(idx, view)| plan_subtask_view(idx + 1, view))
                                .collect(),
                        };
                        return print_split_run_result(&plan_view, args.json);
                    };
                    let base_key = normalize_split_idempotency_base(raw_key)?;
                    preflight_plan_split(paths, &base_key, total, &plan_digest).await?;
                    let mut created: Vec<PlanSubtaskView> = Vec::with_capacity(total);
                    let mut prev_task_id: Option<String> = None;
                    let mut service_running = false;

                    for (idx, section) in sections.into_iter().enumerate() {
                        let idempotency_key = Some(format!("{base_key}-{}", idx + 1));
                        let plan_split = Some(PlanSplitOwnership {
                            base_key: base_key.clone(),
                            index: idx + 1,
                            count: total,
                            plan_digest: plan_digest.clone(),
                            root: false,
                        });
                        let dependencies = match &prev_task_id {
                            None => args.deps.clone(),
                            Some(prev_id) => vec![prev_id.clone()],
                        };
                        let input = CreateTaskInput {
                            idempotency_key,
                            title: section.title.clone(),
                            description: Some(section.description),
                            priority: args.priority,
                            labels: args.labels.clone(),
                            dependencies,
                            provider: args.provider.clone(),
                            category: args.category.clone(),
                            created_at: None,
                        };
                        match submit_local_task_add(
                            paths,
                            LocalTaskAddArgs {
                                command_name: "run",
                                input,
                                mode: args.mode,
                                owner: None,
                                parent: None,
                                workspace_key: None,
                                draft: args.review,
                                plan_split,
                            },
                        )
                        .await
                        {
                            Ok(view) => {
                                service_running = view.service_running;
                                prev_task_id = Some(view.task.id.as_str().to_owned());
                                created.push(plan_subtask_view(idx + 1, view));
                            }
                            Err(err) => {
                                if created.is_empty() {
                                    return Err(err);
                                }
                                let created_ids: Vec<String> = created
                                    .iter()
                                    .map(|item| format!("{} ({})", item.identifier, item.id))
                                    .collect();
                                bail!(
                                    "failed to create subtask {}/{total} (`{}`): {err:#}; already created: [{}]. Re-run the same command with `--id` to replay created subtasks and create the remaining ones.",
                                    idx + 1,
                                    section.title,
                                    created_ids.join(", "),
                                );
                            }
                        }
                    }

                    let plan_view = PlanRunView {
                        service_running,
                        split: true,
                        subtasks: created,
                    };
                    return print_split_run_result(&plan_view, args.json);
                }
            }
            let title = title_from_plan(&plan_path, &content)?;
            (title, Some(content))
        }
        (Some(_), Some(_)) => {
            bail!("provide either a requirement string or `--plan <FILE>`, not both")
        }
        (None, None) => {
            bail!("provide either a requirement string or `--plan <FILE>`")
        }
    };

    let input = CreateTaskInput {
        idempotency_key: args.idempotency_key,
        title,
        description,
        priority: args.priority,
        labels: args.labels,
        dependencies: args.deps,
        provider: args.provider,
        category: args.category,
        created_at: None,
    };

    let view = submit_local_task_add(
        paths,
        LocalTaskAddArgs {
            command_name: "run",
            input,
            mode: args.mode,
            owner: None,
            parent: None,
            workspace_key: None,
            draft: args.review,
            plan_split: None,
        },
    )
    .await?;

    print_single_run_result(&view, args.json)
}

fn format_planned_step_description(
    plan_title: &str,
    plan_description: &str,
    step_index: usize,
    step_count: usize,
    step_description: &str,
) -> String {
    let mut out = format!(
        "Step {step_index} of {step_count} in plan \"{plan_title}\". Do only this step; other steps run separately."
    );
    let step_body = step_description.trim();
    if !step_body.is_empty() {
        out.push_str("\n\nThis step:\n");
        out.push_str(step_body);
    }
    let plan_body = plan_description.trim();
    if !plan_body.is_empty() {
        out.push_str("\n\nPlan context (background only; do not implement other steps):\n");
        out.push_str(plan_body);
    }
    out
}

/// Creates one task per plan step in a single transaction, wiring `depends_on` indices to
/// the derived idempotency keys of earlier steps. All steps share one plan ownership so the
/// scheduler auto-accepts every non-final step and leaves exactly one `HumanReview`.
async fn submit_run_plan(
    paths: &ProjectPaths,
    args: &QuickRunArgs,
    requirement: &str,
    plan: planner::Plan,
) -> Result<()> {
    let total = plan.steps.len();
    let digest = planner::run_plan_digest(
        requirement,
        args.priority,
        &args.labels,
        &args.deps,
        args.provider.as_ref(),
        args.category.as_ref(),
        args.mode,
        args.review,
    );
    let base_key = match args.idempotency_key.as_deref() {
        Some(raw) => normalize_split_idempotency_base(raw)?,
        None => format!("plan-{}", uuid::Uuid::new_v4()),
    };
    if args.idempotency_key.is_some() {
        preflight_plan_split(paths, &base_key, total, &digest).await?;
    }
    let mut items = Vec::with_capacity(total);
    for (index, step) in plan.steps.iter().enumerate() {
        let mut dependencies = args.deps.clone();
        for dep in &step.depends_on {
            dependencies.push(format!("{base_key}-{}", dep + 1));
        }
        let description = format_planned_step_description(
            &plan.title,
            &plan.description,
            index + 1,
            total,
            &step.description,
        );
        items.push((
            CreateTaskInput {
                idempotency_key: Some(format!("{base_key}-{}", index + 1)),
                title: step.title.clone(),
                description: Some(description),
                priority: args.priority,
                labels: args.labels.clone(),
                dependencies,
                provider: args.provider.clone(),
                category: args.category.clone(),
                created_at: None,
            },
            PlanSplitOwnership {
                base_key: base_key.clone(),
                index: index + 1,
                count: total,
                plan_digest: digest.clone(),
                // Only the DAG planner marks roots; linear plan steps after the first
                // must find their predecessor or block.
                root: step.depends_on.is_empty(),
            },
        ));
    }
    let views = submit_plan_split_add(paths, items, args.mode, args.review).await?;
    let plan_view = PlanRunView {
        service_running: views.first().is_some_and(|v| v.service_running),
        split: true,
        subtasks: views
            .into_iter()
            .enumerate()
            .map(|(idx, view)| plan_subtask_view(idx + 1, view))
            .collect(),
    };
    print_split_run_result(&plan_view, args.json)
}

/// Replays a keyed planned run from its existing tasks. The stored idea digest must match,
/// so an edited idea under the same `--id` is an idempotency conflict, not a silent replay.
async fn replay_run_plan(
    paths: &ProjectPaths,
    args: &QuickRunArgs,
    requirement: &str,
    tasks: Vec<symphony_core::Task>,
    service_running: bool,
) -> Result<()> {
    let base_key = normalize_split_idempotency_base(
        args.idempotency_key
            .as_deref()
            .context("planned-run replay requires --id")?,
    )?;
    let count = tasks
        .first()
        .and_then(|task| task.chain)
        .map_or(tasks.len(), |chain| chain.count);
    let digest = planner::run_plan_digest(
        requirement,
        args.priority,
        &args.labels,
        &args.deps,
        args.provider.as_ref(),
        args.category.as_ref(),
        args.mode,
        args.review,
    );
    preflight_plan_split(paths, &base_key, count, &digest).await?;
    let plan_view = PlanRunView {
        service_running,
        split: true,
        subtasks: tasks
            .into_iter()
            .enumerate()
            .map(|(idx, task)| {
                plan_subtask_view(
                    idx + 1,
                    TaskAddView {
                        service_running,
                        replayed: true,
                        task,
                    },
                )
            })
            .collect(),
    };
    print_split_run_result(&plan_view, args.json)
}

/// Finds what a keyed `run "<idea>" --id KEY` already created, online or offline. The
/// returned flag says whether the service answered.
async fn lookup_keyed_run(paths: &ProjectPaths, key: &str) -> Result<(KeyedRunLookup, bool)> {
    let req = IpcRequest::KeyedRunLookup {
        key: key.to_owned(),
    };
    match send_request(&paths.socket_path, &req).await {
        Ok(IpcResponse::Err {
            code,
            retryable: false,
            message,
        }) if code == "invalid_request" && message.contains("keyed_run_lookup") => {
            bail!(
                "{code}: running service does not support keyed run replay (`keyed_run_lookup`); restart `symphony start` with the updated binary ({message})"
            );
        }
        Ok(resp) => Ok((parse_ipc_data(resp)?, true)),
        Err(IpcClientError::Unavailable) => {
            ensure_local_tracker_offline(paths, "run")?;
            if !paths.db_path.exists() {
                return Ok((KeyedRunLookup::Missing, false));
            }
            let _lock = acquire_offline_mutation_lock(paths)?;
            let tracker = LocalTracker::new(ProjectDb::open(&paths.db_path)?)?;
            Ok((tracker.keyed_run_lookup_blocking(key)?, false))
        }
        Err(IpcClientError::Protocol(msg)) => bail!("{msg}"),
    }
}

async fn run_mode_action(paths: &ProjectPaths, action: ModeAction) -> Result<()> {
    match action {
        ModeAction::Show { json } => {
            let view: ModeView = match send_request(&paths.socket_path, &IpcRequest::ModeShow).await
            {
                Ok(resp) => parse_ipc_data(resp)?,
                Err(IpcClientError::Unavailable) => read_mode_show_offline(paths)?,
                Err(IpcClientError::Protocol(msg)) => bail!("{msg}"),
            };
            print_mode_view(&view, json)
        }
        ModeAction::Set {
            mode,
            global,
            project,
            json,
        } => {
            if global && project {
                bail!("`--global` and `--project` are mutually exclusive");
            }
            let req = if global {
                IpcRequest::ModeSetGlobal { mode: Some(mode) }
            } else {
                IpcRequest::ModeSetProject { mode: Some(mode) }
            };
            let view: ModeView = match send_request(&paths.socket_path, &req).await {
                Ok(resp) => parse_ipc_data(resp)?,
                Err(IpcClientError::Unavailable) => {
                    let _lock = acquire_offline_mutation_lock(paths)?;
                    paths.ensure_dirs()?;
                    let db = ProjectDb::open(&paths.db_path)?;
                    let journal = Journal::new(db)?;
                    let meta = if global {
                        journal.set_global_mode_blocking(Some(mode), Utc::now())?
                    } else {
                        journal.set_project_mode_blocking(Some(mode), Utc::now())?
                    };
                    mode_view_from_meta(false, &meta)
                }
                Err(IpcClientError::Protocol(msg)) => bail!("{msg}"),
            };
            print_mode_view(&view, json)
        }
    }
}

async fn run_task_action(paths: &ProjectPaths, action: TaskAction) -> Result<()> {
    match action {
        TaskAction::Add {
            idempotency_key,
            title,
            description,
            priority,
            labels,
            depends_on,
            provider,
            category,
            mode,
            owner,
            parent,
            workspace_key,
            json,
        } => {
            let input = CreateTaskInput {
                idempotency_key,
                title,
                description,
                priority,
                labels,
                dependencies: depends_on,
                provider,
                category,
                created_at: None,
            };
            let view = submit_local_task_add(
                paths,
                LocalTaskAddArgs {
                    command_name: "task add",
                    input,
                    mode,
                    owner,
                    parent,
                    workspace_key,
                    draft: false,
                    plan_split: None,
                },
            )
            .await?;

            if json {
                println!("{}", serde_json::to_string_pretty(&view)?);
            } else {
                let mode = if view.service_running {
                    "online"
                } else {
                    "offline"
                };
                let replay_note = if view.replayed { " (replayed)" } else { "" };
                println!(
                    "{} ({}) [{} rev {}]{replay_note}: {} [mode: {mode}]",
                    view.task.identifier,
                    view.task.id,
                    view.task.state,
                    view.task.revision,
                    view.task.title
                );
            }
            Ok(())
        }

        TaskAction::Start {
            id,
            expected_revision,
            json,
        } => {
            let view = start_task(paths, id, expected_revision).await?;
            print_task_view(&view, json)
        }

        TaskAction::Edit {
            id,
            title,
            description,
            description_file,
            priority,
            labels,
            provider,
            category,
            expected_revision,
            json,
        } => {
            let resolved_description = match (description, description_file) {
                (Some(text), None) => Some(text),
                (None, Some(path)) => Some(read_bounded_utf8_file(&path, "description file")?),
                (None, None) => None,
                (Some(_), Some(_)) => {
                    bail!("`--description` and `--description-file` are mutually exclusive")
                }
            };
            let input = EditTaskInput {
                title,
                description: resolved_description,
                priority,
                labels: (!labels.is_empty()).then_some(labels),
                provider,
                category,
                expected_revision,
            };
            if input.title.is_none()
                && input.description.is_none()
                && input.priority.is_none()
                && input.labels.is_none()
                && input.provider.is_none()
                && input.category.is_none()
            {
                bail!(
                    "task edit requires at least one field to update (--title, --description, --description-file, --priority, --label, --provider, or --category)"
                );
            }
            let view = edit_task(paths, id, input).await?;
            print_task_view(&view, json)
        }

        TaskAction::List { state, json } => {
            let view = list_tasks(paths, state).await?;

            if json {
                println!("{}", serde_json::to_string_pretty(&view)?);
            } else {
                if !view.service_running {
                    println!("Offline (last committed snapshot)");
                }
                if view.tasks.is_empty() {
                    println!("No tasks.");
                } else {
                    for tv in &view.tasks {
                        let prio = tv
                            .task
                            .priority
                            .map_or_else(|| "-".to_owned(), |p| format!("P{p}"));
                        let elig = match &tv.task.dispatchability {
                            symphony_core::Dispatchability::Eligible => "eligible".to_owned(),
                            symphony_core::Dispatchability::Ineligible { reason } => {
                                format!("ineligible: {reason}")
                            }
                        };
                        println!(
                            "{} ({}) | {} | journal={} | {} | rev={} | {} | {}{}",
                            tv.task.identifier,
                            tv.task.id,
                            prio,
                            tv.journal_state,
                            tv.task.state,
                            tv.task.revision,
                            elig,
                            tv.task.title,
                            tv.task.chain.map_or_else(String::new, |p| format!(
                                " | chain: {}/{}",
                                p.index, p.count
                            ))
                        );
                    }
                }
            }
            Ok(())
        }

        TaskAction::Show { id, json } => {
            let view = show_task(paths, id).await?;

            print_task_view(&view, json)
        }

        TaskAction::Priority {
            id,
            priority,
            expected_revision,
            json,
        } => {
            let view = set_task_priority(paths, id, priority, expected_revision).await?;

            print_task_view(&view, json)
        }

        TaskAction::Cancel { id, reason, json } => {
            let view = cancel_task(paths, id, reason).await?;

            print_task_view(&view, json)
        }

        TaskAction::Retry {
            id,
            changes,
            add_turns,
            add_seconds,
            add_tokens,
            expected_revision,
            json,
        } => {
            let view = retry_task(
                paths,
                id,
                changes,
                add_turns,
                add_seconds,
                add_tokens,
                expected_revision,
            )
            .await?;

            print_task_view(&view, json)
        }

        TaskAction::Verify { id, json } => {
            let req = IpcRequest::TaskVerify { reference: id };
            let data = require_live_service(paths, &req).await?;
            let view: TaskView = serde_json::from_value(data)?;
            print_task_view(&view, json)
        }

        TaskAction::Done {
            id,
            expected_revision,
            json,
        } => {
            let req = IpcRequest::TaskDone {
                reference: id.clone(),
                expected_revision,
            };
            let view: TaskView = match send_request(&paths.socket_path, &req).await {
                Ok(resp) => parse_ipc_data(resp)?,
                Err(IpcClientError::Unavailable) => {
                    ensure_local_tracker_offline(paths, "task done")?;
                    // Offline closure of an already verified HumanReview task under project lock.
                    let _lock = acquire_offline_mutation_lock(paths)?;
                    paths.ensure_dirs()?;
                    let db = ProjectDb::open(&paths.db_path)?;
                    let journal = Journal::new(db.clone())?;
                    let tracker = LocalTracker::new(db)?;
                    let task_id = tracker.resolve_task_id_blocking(&id)?;
                    if let Ok(Some(jrec)) =
                        journal.get_task_blocking(tracker.tracker_id(), &task_id)
                        && let (Some(identity), Some(expected_digest)) = (
                            jrec.worktree_identity.as_deref(),
                            jrec.verified_content_digest.as_deref(),
                        )
                        && let Ok(record) =
                            symphony_core::WorktreeRecord::from_identity_string(identity)
                    {
                        record.verify_digest(expected_digest)?;
                    }
                    let hook = Arc::new(LocalTrackerHook::new(tracker.tracker_id().clone()));
                    let (jrec, _new_rev) = journal.mark_done_atomic_blocking_with_hook(
                        tracker.tracker_id(),
                        &task_id,
                        expected_revision,
                        hook,
                        Utc::now(),
                    )?;
                    let task = tracker.get_task_blocking(task_id.as_str())?;
                    TaskView::from_parts(false, task, Some(jrec))
                }
                Err(IpcClientError::Protocol(msg)) => bail!("{msg}"),
            };

            print_task_view(&view, json)
        }

        TaskAction::Mode { id, mode, json } => {
            let req = IpcRequest::TaskMode {
                reference: id.clone(),
                mode,
            };
            let receipt: ModeChangeReceipt = match send_request(&paths.socket_path, &req).await {
                Ok(resp) => parse_ipc_data(resp)?,
                Err(IpcClientError::Unavailable) => {
                    let _lock = acquire_offline_mutation_lock(paths)?;
                    paths.ensure_dirs()?;
                    let db = ProjectDb::open(&paths.db_path)?;
                    let journal = Journal::new(db.clone())?;
                    let (tracker_id, task_id) = resolve_offline_task_id(paths, &db, &journal, &id)?;
                    journal.set_task_mode_blocking(&tracker_id, &task_id, mode, Utc::now())?
                }
                Err(IpcClientError::Protocol(msg)) => bail!("{msg}"),
            };
            if json {
                println!("{}", serde_json::to_string_pretty(&receipt)?);
            } else {
                println!(
                    "task {}: effective_mode={} takes_effect={} journal_revision={}",
                    receipt.task_id,
                    receipt.effective_mode,
                    receipt.takes_effect,
                    receipt.journal_revision
                );
                if let Some(pending) = receipt.pending_mode {
                    println!("  pending_mode: {pending} (applies at next safe checkpoint)");
                }
            }
            Ok(())
        }

        TaskAction::Owner { id, owner, json } => {
            let req = IpcRequest::TaskOwner {
                reference: id.clone(),
                owner,
            };
            let view: TaskView = match send_request(&paths.socket_path, &req).await {
                Ok(resp) => parse_ipc_data(resp)?,
                Err(IpcClientError::Unavailable) => {
                    let _lock = acquire_offline_mutation_lock(paths)?;
                    paths.ensure_dirs()?;
                    let db = ProjectDb::open(&paths.db_path)?;
                    let journal = Journal::new(db.clone())?;
                    let (tracker_id, task_id) = resolve_offline_task_id(paths, &db, &journal, &id)?;
                    let jrec = journal.set_task_owner_blocking(
                        &tracker_id,
                        &task_id,
                        owner,
                        Utc::now(),
                    )?;
                    let task = load_offline_task(paths, &db, &journal, &tracker_id, &task_id)?;
                    TaskView::from_parts(false, task, Some(jrec))
                }
                Err(IpcClientError::Protocol(msg)) => bail!("{msg}"),
            };
            print_task_view(&view, json)
        }

        TaskAction::Approve {
            id,
            request_id,
            revision,
            note,
            json,
        } => {
            let req = IpcRequest::TaskApprove {
                reference: id.clone(),
                request_id: request_id.clone(),
                revision,
                note: note.clone(),
            };
            let view: TaskView = match send_request(&paths.socket_path, &req).await {
                Ok(resp) => parse_ipc_data(resp)?,
                Err(IpcClientError::Unavailable) => resolve_interaction_offline(
                    paths,
                    &id,
                    request_id,
                    revision,
                    InteractionDecision::Approve,
                    note,
                )?,
                Err(IpcClientError::Protocol(msg)) => bail!("{msg}"),
            };
            print_task_view(&view, json)
        }

        TaskAction::Reject {
            id,
            request_id,
            revision,
            reason,
            json,
        } => {
            let req = IpcRequest::TaskReject {
                reference: id.clone(),
                request_id: request_id.clone(),
                revision,
                reason: reason.clone(),
            };
            let view: TaskView = match send_request(&paths.socket_path, &req).await {
                Ok(resp) => parse_ipc_data(resp)?,
                Err(IpcClientError::Unavailable) => resolve_interaction_offline(
                    paths,
                    &id,
                    request_id,
                    revision,
                    InteractionDecision::Reject,
                    reason,
                )?,
                Err(IpcClientError::Protocol(msg)) => bail!("{msg}"),
            };
            print_task_view(&view, json)
        }

        TaskAction::Respond {
            id,
            request_id,
            revision,
            answer,
            json,
        } => {
            let req = IpcRequest::TaskRespond {
                reference: id.clone(),
                request_id: request_id.clone(),
                revision,
                answer: answer.clone(),
            };
            let view: TaskView = match send_request(&paths.socket_path, &req).await {
                Ok(resp) => parse_ipc_data(resp)?,
                Err(IpcClientError::Unavailable) => resolve_interaction_offline(
                    paths,
                    &id,
                    request_id,
                    revision,
                    InteractionDecision::Answer,
                    Some(answer),
                )?,
                Err(IpcClientError::Protocol(msg)) => bail!("{msg}"),
            };
            print_task_view(&view, json)
        }

        TaskAction::Decompose { id, subtasks, json } => {
            let specs = subtasks
                .iter()
                .map(|raw| parse_subtask_spec(raw))
                .collect::<Result<Vec<_>>>()?;
            let req = IpcRequest::TaskDecompose {
                parent_reference: id.clone(),
                subtasks: specs.clone(),
            };
            let view: DecomposeView = match send_request(&paths.socket_path, &req).await {
                Ok(resp) => parse_ipc_data(resp)?,
                Err(IpcClientError::Unavailable) => decompose_offline(paths, &id, specs)?,
                Err(IpcClientError::Protocol(msg)) => bail!("{msg}"),
            };
            if json {
                println!("{}", serde_json::to_string_pretty(&view)?);
            } else {
                if !view.service_running {
                    println!("Offline (last committed snapshot)");
                }
                println!("parent task: {}", view.parent_task_id);
                for tv in &view.subtasks {
                    let owner = tv
                        .journal
                        .as_ref()
                        .map_or_else(|| "-".to_owned(), |j| j.owner.to_string());
                    println!(
                        "  {} ({}) | {} | owner={} | {}",
                        tv.task.identifier, tv.task.id, tv.journal_state, owner, tv.task.title
                    );
                }
            }
            Ok(())
        }

        TaskAction::Message { id, text, json } => {
            let req = IpcRequest::TaskMessage {
                reference: id,
                text,
            };
            let data = require_live_service(paths, &req).await?;
            let outcome: SessionMessageOutcome = serde_json::from_value(data)?;
            if json {
                println!("{}", serde_json::to_string_pretty(&outcome)?);
            } else {
                println!(
                    "session message to {}: delivered={} — {}",
                    outcome.task_id, outcome.delivered, outcome.detail
                );
            }
            Ok(())
        }

        TaskAction::Learn { action } => match action {
            LearnAction::Hint { id, json } => {
                let req = IpcRequest::TaskLearnHint {
                    reference: id.clone(),
                };
                let view: LearnHintView = match send_request(&paths.socket_path, &req).await {
                    Ok(resp) => parse_ipc_data(resp)?,
                    Err(IpcClientError::Unavailable) => learn_hint_offline(paths, &id)?,
                    Err(IpcClientError::Protocol(msg)) => bail!("{msg}"),
                };
                if json {
                    println!("{}", serde_json::to_string_pretty(&view)?);
                } else {
                    if !view.service_running {
                        println!("Offline (last committed snapshot)");
                    }
                    println!(
                        "task {}: hints_revealed={}/{}",
                        view.task_id, view.hints_revealed, view.hints_total
                    );
                    match &view.hint {
                        Some(hint) => println!("  hint: {hint}"),
                        None => println!("  hint: (no further hints; solution withheld)"),
                    }
                }
                Ok(())
            }
            LearnAction::Submit { id, notes, json } => {
                let req = IpcRequest::TaskLearnSubmit {
                    reference: id.clone(),
                    notes: notes.clone(),
                };
                let view: TaskView = match send_request(&paths.socket_path, &req).await {
                    Ok(resp) => parse_ipc_data(resp)?,
                    Err(IpcClientError::Unavailable) => learn_submit_offline(paths, &id, notes)?,
                    Err(IpcClientError::Protocol(msg)) => bail!("{msg}"),
                };
                print_task_view(&view, json)
            }
        },
    }
}

async fn list_tasks(paths: &ProjectPaths, state: Option<TrackerState>) -> Result<TaskListView> {
    let req = IpcRequest::TaskList { state };
    let view: TaskListView = match send_request(&paths.socket_path, &req).await {
        Ok(resp) => parse_ipc_data(resp)?,
        Err(IpcClientError::Unavailable) => read_task_list_offline(paths, state)?,
        Err(IpcClientError::Protocol(msg)) => bail!("{msg}"),
    };
    Ok(view)
}

async fn show_task(paths: &ProjectPaths, id: String) -> Result<TaskView> {
    let req = IpcRequest::TaskShow {
        reference: id.clone(),
    };
    let view: TaskView = match send_request(&paths.socket_path, &req).await {
        Ok(resp) => parse_ipc_data(resp)?,
        Err(IpcClientError::Unavailable) => read_task_show_offline(paths, &id)?,
        Err(IpcClientError::Protocol(msg)) => bail!("{msg}"),
    };
    Ok(view)
}

async fn start_task(
    paths: &ProjectPaths,
    id: String,
    expected_revision: Option<u64>,
) -> Result<TaskView> {
    let req = IpcRequest::TaskStart {
        reference: id.clone(),
        expected_revision,
    };
    let view: TaskView = match send_request(&paths.socket_path, &req).await {
        Ok(resp) => parse_ipc_data(resp)?,
        Err(IpcClientError::Unavailable) => {
            ensure_local_tracker_offline(paths, "task start")?;
            let _lock = acquire_offline_mutation_lock(paths)?;
            paths.ensure_dirs()?;
            let db = ProjectDb::open(&paths.db_path)?;
            let journal = Journal::new(db.clone())?;
            let tracker = LocalTracker::new(db)?;
            let task = tracker.start_draft_task_blocking(&id, expected_revision)?;
            let jrec = journal.get_task_blocking(tracker.tracker_id(), &task.id)?;
            TaskView::from_parts(false, task, jrec)
        }
        Err(IpcClientError::Protocol(msg)) => bail!("{msg}"),
    };
    Ok(view)
}

async fn edit_task(paths: &ProjectPaths, id: String, input: EditTaskInput) -> Result<TaskView> {
    let req = IpcRequest::TaskEdit {
        reference: id.clone(),
        input: input.clone(),
    };
    match send_request(&paths.socket_path, &req).await {
        Ok(resp) => parse_ipc_data(resp),
        Err(IpcClientError::Unavailable) => {
            ensure_local_tracker_offline(paths, "task edit")?;
            let _lock = acquire_offline_mutation_lock(paths)?;
            paths.ensure_dirs()?;
            let db = ProjectDb::open(&paths.db_path)?;
            let journal = Journal::new(db.clone())?;
            let tracker = LocalTracker::new(db)?;
            let task = tracker.edit_task_blocking(&id, input)?;
            let jrec = journal.get_task_blocking(tracker.tracker_id(), &task.id)?;
            Ok(TaskView::from_parts(false, task, jrec))
        }
        Err(IpcClientError::Protocol(msg)) => bail!("{msg}"),
    }
}

async fn set_task_priority(
    paths: &ProjectPaths,
    id: String,
    priority: u8,
    expected_revision: Option<u64>,
) -> Result<TaskView> {
    let req = IpcRequest::TaskPriority {
        reference: id.clone(),
        priority: Some(priority),
        expected_revision,
    };
    let view: TaskView = match send_request(&paths.socket_path, &req).await {
        Ok(resp) => parse_ipc_data(resp)?,
        Err(IpcClientError::Unavailable) => {
            ensure_local_tracker_offline(paths, "task priority")?;
            let _lock = acquire_offline_mutation_lock(paths)?;
            paths.ensure_dirs()?;
            let db = ProjectDb::open(&paths.db_path)?;
            let journal = Journal::new(db.clone())?;
            let tracker = LocalTracker::new(db)?;
            let task = tracker.set_priority_blocking(&id, Some(priority), expected_revision)?;
            let jrec = journal.get_task_blocking(tracker.tracker_id(), &task.id)?;
            TaskView::from_parts(false, task, jrec)
        }
        Err(IpcClientError::Protocol(msg)) => bail!("{msg}"),
    };
    Ok(view)
}

async fn cancel_task(paths: &ProjectPaths, id: String, reason: String) -> Result<TaskView> {
    let req = IpcRequest::TaskCancel {
        reference: id,
        reason,
    };
    let data = require_live_service(paths, &req).await?;
    let view: TaskView = serde_json::from_value(data)?;
    Ok(view)
}

async fn retry_task(
    paths: &ProjectPaths,
    id: String,
    changes: Option<String>,
    add_turns: Option<u32>,
    add_seconds: Option<u64>,
    add_tokens: Option<u64>,
    expected_revision: Option<u64>,
) -> Result<TaskView> {
    let req = IpcRequest::TaskRetry {
        reference: id,
        changes,
        add_turns,
        add_seconds,
        add_tokens,
        expected_revision,
    };
    let data = require_live_service(paths, &req).await?;
    let view: TaskView = serde_json::from_value(data)?;
    Ok(view)
}

fn security_summary(report: &serde_json::Value) -> String {
    let levels = [
        "workspace",
        "network",
        "credentials",
        "destructive_commands",
        "controller_branch_actions",
        "branch_protection",
    ]
    .iter()
    .filter_map(|&control| {
        report[control]["level"]
            .as_str()
            .map(|level| format!("{control}={level}"))
    })
    .collect::<Vec<_>>()
    .join(" ");
    let limitations = report["limitations"].as_str().unwrap_or_default();
    format!("{levels} | {limitations}")
}

async fn read_status(paths: &ProjectPaths) -> Result<StatusView> {
    let mut view: StatusView = match send_request(&paths.socket_path, &IpcRequest::Status).await {
        Ok(resp) => parse_ipc_data(resp)?,
        Err(IpcClientError::Unavailable) => read_status_offline(paths)?,
        Err(IpcClientError::Protocol(msg)) => bail!("{msg}"),
    };

    if !view.service_running {
        service::read_security_snapshot(paths, &mut view);
    }

    Ok(view)
}

async fn run_status(paths: &ProjectPaths, json: bool) -> Result<()> {
    let view = read_status(paths).await?;
    if json {
        println!("{}", serde_json::to_string_pretty(&view)?);
    } else {
        if view.service_running {
            println!("Symphony status: RUNNING (live)");
        } else {
            println!("Symphony status: OFFLINE (last committed snapshot)");
        }
        println!("  project_id: {}", view.project_id);
        println!("  state_dir: {}", view.state_dir);
        if let Some(digest) = &view.workflow_digest {
            println!("  workflow_digest: {digest}");
        }
        if let Some(polls) = view.poll_count {
            println!("  polls: {polls}");
        }
        if let Some(last_poll) = view.last_poll_at {
            println!("  last_poll_at: {}", last_poll.to_rfc3339());
        }
        if let Some(err) = &view.last_refresh_error {
            println!("  last_refresh_error: {err}");
        }
        if let Some(err) = &view.last_candidate_error {
            println!("  last_candidate_error: {err}");
        }
        if let Some(last_reload) = view.last_reload_at {
            println!("  last_reload_at: {}", last_reload.to_rfc3339());
        }
        if let Some(err) = &view.last_reload_error {
            println!("  last_reload_error: {err}");
        }
        if let Some(pending) = &view.pending_reload_authorization {
            println!("  pending_reload_authorization: {pending}");
        }
        if let Some(cleanup) = &view.last_cleanup {
            println!(
                "  last_cleanup: removed={} retained={} interrupted={}",
                cleanup.removed.len(),
                cleanup.retained.len(),
                cleanup.interrupted.len()
            );
        }
        if let Some(provider) = &view.default_provider {
            println!("  default_provider: {provider}");
        }
        for (provider, report) in &view.provider_security {
            println!("  {}: {}", provider, security_summary(report));
        }
        for ps in &view.provider_statuses {
            println!("  provider ({}): {:?}", ps.provider, ps.health);
            if let Some(reset) = ps.rate_limit_reset_at {
                println!("    rate_limit_reset_at: {}", reset.to_rfc3339());
            }
            if let Some(reason) = &ps.reason {
                println!("    reason: {reason}");
            }
            println!(
                "    advisory_limits (advisory): {}",
                format_provider_limits(ps.limits.as_ref())
            );
        }
        if !view.active_quota_cooldowns.is_empty() {
            println!("  active_quota_cooldowns:");
            for cd in &view.active_quota_cooldowns {
                let reset = cd
                    .reset_at
                    .map_or_else(|| "unknown".to_owned(), |ts| ts.to_rfc3339());
                println!(
                    "    - group={} source_provider={} reset_at={} reason={}",
                    cd.quota_group, cd.source_provider, reset, cd.reason
                );
            }
        }
        if !view.budgets.is_empty() {
            println!("  budgets:");
            for ceiling in &view.budgets {
                println!("    - {}", format_budget_ceiling(ceiling));
            }
        }
        if view.total_usage.is_some()
            || !view.usage_by_stage.is_empty()
            || !view.usage_by_provider.is_empty()
            || !view.usage_by_quota_group.is_empty()
        {
            println!("  usage:");
            if let Some(total) = &view.total_usage {
                println!(
                    "    total: {} (coverage={} reset_anomaly={})",
                    total.display, total.coverage, total.reset_anomaly_detected
                );
            }
            for st in &view.usage_by_stage {
                println!(
                    "    stage {}: {} (coverage={} tasks={})",
                    st.stage, st.usage.display, st.usage.coverage, st.task_count
                );
            }
            for prov in &view.usage_by_provider {
                let group = prov
                    .quota_group
                    .as_ref()
                    .map_or_else(|| "-".to_owned(), ToString::to_string);
                println!(
                    "    provider {}: {} (coverage={} quota_group={} tasks={})",
                    prov.provider, prov.usage.display, prov.usage.coverage, group, prov.task_count
                );
            }
            for grp in &view.usage_by_quota_group {
                let providers = grp
                    .providers
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(",");
                let cooldown = match &grp.active_cooldown {
                    Some(cd) => format!(
                        " cooldown(source={} reset_at={})",
                        cd.source_provider,
                        cd.reset_at
                            .map_or_else(|| "unknown".to_owned(), |ts| ts.to_rfc3339())
                    ),
                    None => String::new(),
                };
                println!(
                    "    quota_group {}: {} (coverage={} providers=[{}]){}",
                    grp.quota_group, grp.usage.display, grp.usage.coverage, providers, cooldown
                );
            }
        }
        if !view.fallback_decisions.is_empty() {
            println!("  fallback_decisions:");
            for summary in &view.fallback_decisions {
                println!(
                    "    - {} {}",
                    summary.decision.task_id,
                    format_fallback_decision(&summary.decision)
                );
                if !summary.failed_providers.is_empty() {
                    let failed = summary
                        .failed_providers
                        .iter()
                        .map(|c| format!("{}({}: {})", c.provider, c.kind, c.reason))
                        .collect::<Vec<_>>()
                        .join("; ");
                    println!("      failed_providers: {failed}");
                }
            }
        }
        if !view.exhausted_limits.is_empty() {
            println!("  exhausted_limits:");
            for lim in &view.exhausted_limits {
                println!(
                    "    - {} [{}] {}: {}",
                    lim.identifier, lim.enforcement, lim.kind, lim.reason
                );
            }
        }
        println!(
            "  tasks: total={} queued={} active={} retry_wait={} awaiting_human={} human_review={} blocked={} budget_exhausted={} done={} canceled={}",
            view.counts.total,
            view.counts.queued,
            view.counts.active,
            view.counts.retry_wait,
            view.counts.awaiting_human,
            view.counts.human_review,
            view.counts.blocked,
            view.counts.budget_exhausted,
            view.counts.done,
            view.counts.canceled
        );
        for route in &view.route_diagnostics {
            println!("  {} {}", route.identifier, route_summary(route));
        }
        if !view.active_workers.is_empty() {
            println!("  active_workers:");
            for w in &view.active_workers {
                println!(
                    "    - {} ({}) gen={} state={} provider={} rule={} stopping={}{}",
                    w.identifier,
                    w.task_id,
                    w.generation,
                    w.tracker_state,
                    w.provider,
                    w.matched_rule
                        .as_ref()
                        .map_or_else(|| "<unknown>".to_owned(), ToString::to_string),
                    w.stopping,
                    w.chain
                        .map_or_else(String::new, |p| format!(" chain: {}/{}", p.index, p.count))
                );
            }
        }
    }
    Ok(())
}

async fn run_logs(paths: &ProjectPaths, id: String, limit: usize, json: bool) -> Result<()> {
    let req = IpcRequest::Logs {
        reference: id.clone(),
        limit,
    };
    let view: LogsView = match send_request(&paths.socket_path, &req).await {
        Ok(resp) => parse_ipc_data(resp)?,
        Err(IpcClientError::Unavailable) => read_logs_offline(paths, &id, limit)?,
        Err(IpcClientError::Protocol(msg)) => bail!("{msg}"),
    };

    if json {
        println!("{}", serde_json::to_string_pretty(&view)?);
    } else {
        if !view.service_running {
            println!("Offline (last committed snapshot)");
        }
        println!("Logs for {} ({}):", view.identifier, view.task_id);
        if view.events.is_empty() {
            println!("  (no recorded events)");
        } else {
            for ev in &view.events {
                let gen_s = ev
                    .generation
                    .map_or_else(|| "-".to_owned(), |g| format!("g{g}"));
                println!(
                    "  {} [{}] [{}] ({}) {}",
                    ev.created_at.to_rfc3339(),
                    ev.level,
                    ev.event_kind,
                    gen_s,
                    ev.message
                );
            }
        }
    }
    Ok(())
}

async fn require_live_service(paths: &ProjectPaths, req: &IpcRequest) -> Result<serde_json::Value> {
    match send_request(&paths.socket_path, req).await {
        Ok(resp) => parse_ipc_raw(resp),
        Err(IpcClientError::Unavailable) => {
            if paths.lock_path.exists() && ProjectLock::try_acquire(&paths.lock_path)?.is_none() {
                bail!(
                    "retryable service error: project lock `{}` is held while control socket `{}` is unavailable; retry shortly",
                    paths.lock_path.display(),
                    paths.socket_path.display()
                );
            }
            bail!("service is not running; execution controls require a live scheduler");
        }
        Err(IpcClientError::Protocol(msg)) => bail!("{msg}"),
    }
}

fn acquire_offline_mutation_lock(paths: &ProjectPaths) -> Result<ProjectLock> {
    match ProjectLock::try_acquire(&paths.lock_path)? {
        Some(lock) => Ok(lock),
        None => bail!(
            "retryable service error: project lock `{}` is held while control socket `{}` is unavailable; retry shortly",
            paths.lock_path.display(),
            paths.socket_path.display()
        ),
    }
}

fn parse_ipc_raw(resp: IpcResponse) -> Result<serde_json::Value> {
    match resp {
        IpcResponse::Ok { data } => Ok(data),
        IpcResponse::Err {
            code,
            retryable,
            message,
        } => {
            if retryable {
                bail!("retryable service error ({code}): {message}");
            }
            bail!("{code}: {message}");
        }
    }
}

fn parse_ipc_data<T: serde::de::DeserializeOwned>(resp: IpcResponse) -> Result<T> {
    let raw = parse_ipc_raw(resp)?;
    serde_json::from_value(raw).context("failed to decode service response payload")
}

/// Tracker kind from WORKFLOW.md, which the next service will run. The persisted
/// `tracker-state.json` can be stale after a workflow edit, so it is used only when
/// WORKFLOW.md cannot be loaded. `None` means the kind came from that fallback.
fn workflow_tracker_kind(paths: &ProjectPaths) -> Option<TrackerKind> {
    Workflow::load(&paths.workflow_path)
        .ok()
        .map(|workflow| workflow.config.tracker.kind)
}

fn offline_tracker_kind(paths: &ProjectPaths) -> TrackerKind {
    workflow_tracker_kind(paths)
        .or_else(|| service::read_tracker_state(&paths.state_dir).map(|state| state.kind))
        .unwrap_or(TrackerKind::Local)
}

fn offline_tracker_id(paths: &ProjectPaths) -> TrackerId {
    let kind = offline_tracker_kind(paths);
    if let Some(state) = service::read_tracker_state(&paths.state_dir)
        && state.kind == kind
        && let Some(id) = TrackerId::new(state.tracker_id)
    {
        return id;
    }
    match kind {
        TrackerKind::Local => TrackerId::new(LOCAL_TRACKER_ID).expect("local"),
        TrackerKind::Jira => TrackerId::new(JIRA_TRACKER_ID).expect("jira"),
    }
}

fn ensure_local_tracker_offline(paths: &ProjectPaths, command: &str) -> Result<()> {
    if offline_tracker_kind(paths) == TrackerKind::Jira {
        bail!("`{command}` is only supported for the local tracker; the Jira tracker is read-only");
    }
    Ok(())
}

fn resolve_offline_task_id(
    paths: &ProjectPaths,
    db: &ProjectDb,
    journal: &Journal,
    reference: &str,
) -> Result<(TrackerId, TaskId)> {
    match offline_tracker_kind(paths) {
        TrackerKind::Local => {
            let tracker = LocalTracker::new(db.clone())?;
            let task_id = tracker.resolve_task_id_blocking(reference)?;
            Ok((tracker.tracker_id().clone(), task_id))
        }
        TrackerKind::Jira => {
            let tracker_id = offline_tracker_id(paths);
            let task_id = TaskId::new(reference.trim())
                .ok_or_else(|| anyhow::anyhow!("invalid task id `{reference}`"))?;
            if journal.get_task_blocking(&tracker_id, &task_id)?.is_none() {
                bail!("task `{reference}` not found in runtime journal");
            }
            Ok((tracker_id, task_id))
        }
    }
}

fn load_offline_task(
    paths: &ProjectPaths,
    db: &ProjectDb,
    journal: &Journal,
    tracker_id: &TrackerId,
    task_id: &TaskId,
) -> Result<symphony_core::Task> {
    match offline_tracker_kind(paths) {
        TrackerKind::Local => {
            let tracker = LocalTracker::from_read_only(db.clone());
            Ok(tracker.get_task_blocking(task_id.as_str())?)
        }
        TrackerKind::Jira => {
            let jrec = journal
                .get_task_blocking(tracker_id, task_id)?
                .ok_or_else(|| anyhow::anyhow!("task `{task_id}` not found in runtime journal"))?;
            Ok(service::synthesize_task_from_journal(&jrec))
        }
    }
}

fn read_task_list_offline(
    paths: &ProjectPaths,
    state_filter: Option<TrackerState>,
) -> Result<TaskListView> {
    if !paths.db_path.exists() {
        return Ok(TaskListView {
            service_running: false,
            snapshot_mode: SNAPSHOT_MODE_OFFLINE.to_owned(),
            tasks: Vec::new(),
        });
    }
    let db = ProjectDb::open_read_only(&paths.db_path)?;
    let journal = Journal::from_read_only(db.clone());
    let views = match offline_tracker_kind(paths) {
        TrackerKind::Local => {
            let tracker = LocalTracker::from_read_only(db);
            let tasks = match state_filter {
                Some(st) => tracker.by_states_blocking(&[st])?,
                None => tracker.list_all_blocking()?,
            };
            let jrows = journal
                .list_tasks_blocking(tracker.tracker_id())
                .unwrap_or_default();
            let jmap: HashMap<_, _> = jrows.into_iter().map(|r| (r.task_id.clone(), r)).collect();
            tasks
                .into_iter()
                .map(|task| {
                    let jrec = jmap.get(&task.id).cloned();
                    TaskView::from_parts(false, task, jrec)
                })
                .collect()
        }
        TrackerKind::Jira => {
            let tracker_id = offline_tracker_id(paths);
            let jrows = journal.list_tasks_blocking(&tracker_id).unwrap_or_default();
            jrows
                .into_iter()
                .filter_map(|jrec| {
                    let task = service::synthesize_task_from_journal(&jrec);
                    if state_filter.is_some_and(|st| task.state != st) {
                        return None;
                    }
                    Some(TaskView::from_parts(false, task, Some(jrec)))
                })
                .collect()
        }
    };
    Ok(TaskListView {
        service_running: false,
        snapshot_mode: SNAPSHOT_MODE_OFFLINE.to_owned(),
        tasks: views,
    })
}

fn read_task_show_offline(paths: &ProjectPaths, reference: &str) -> Result<TaskView> {
    if !paths.db_path.exists() {
        bail!("task `{reference}` not found (no project database initialized)");
    }
    let db = ProjectDb::open_read_only(&paths.db_path)?;
    let journal = Journal::from_read_only(db.clone());
    let (tracker_id, task, jrec, chain_task_ids) = match offline_tracker_kind(paths) {
        TrackerKind::Local => {
            let tracker = LocalTracker::from_read_only(db);
            let task = tracker.get_task_blocking(reference)?;
            let jrec = journal
                .get_task_blocking(tracker.tracker_id(), &task.id)
                .ok()
                .flatten();
            let chain_task_ids = if task.chain.is_some() {
                tracker
                    .plan_chain_task_ids_blocking(&task.id)
                    .unwrap_or_default()
            } else {
                Vec::new()
            };
            (tracker.tracker_id().clone(), task, jrec, chain_task_ids)
        }
        TrackerKind::Jira => {
            let tracker_id = offline_tracker_id(paths);
            let task_id = TaskId::new(reference.trim())
                .ok_or_else(|| anyhow::anyhow!("invalid task id `{reference}`"))?;
            let jrec = journal
                .get_task_blocking(&tracker_id, &task_id)?
                .ok_or_else(|| {
                    anyhow::anyhow!("task `{reference}` not found in runtime journal")
                })?;
            let task = service::synthesize_task_from_journal(&jrec);
            (tracker_id, task, Some(jrec), Vec::new())
        }
    };
    let route = if jrec.is_none() {
        journal
            .get_route_status_blocking(&tracker_id, &task.id)
            .ok()
            .flatten()
    } else {
        None
    };
    let provider_usage = journal
        .task_provider_usage_blocking(&tracker_id, &task.id)
        .unwrap_or_default();
    let stage_usage = journal
        .task_stage_usage_blocking(&tracker_id, &task.id)
        .unwrap_or_default();
    let chain_usage = if chain_task_ids.is_empty() {
        None
    } else {
        journal
            .chain_usage_summary_blocking(&tracker_id, &chain_task_ids)
            .ok()
    };
    let fallback_decisions = journal
        .list_fallback_decisions_for_task_blocking(&task.id)
        .unwrap_or_default();
    let failed_providers = journal
        .fallback_summaries_blocking(&tracker_id, Some(&task.id))
        .unwrap_or_default()
        .into_iter()
        .next()
        .map(|summary| summary.failed_providers)
        .unwrap_or_default();
    let meta = journal.get_service_meta_blocking().unwrap_or_default();
    let workflow = load_matching_offline_workflow(paths, meta.workflow_digest.as_deref());
    Ok(TaskView::from_parts(false, task, jrec)
        .with_route_status(route)
        .with_accounting(
            provider_usage,
            fallback_decisions,
            failed_providers,
            workflow.as_ref().map(|wf| &wf.config),
            views::env_advisory_token_budget(),
        )
        .with_stage_and_chain_usage(stage_usage, chain_usage))
}

fn read_status_offline(paths: &ProjectPaths) -> Result<StatusView> {
    if !paths.db_path.exists() {
        let mut status = build_offline_status_view(
            paths.project_id.clone(),
            paths.state_dir.to_string_lossy().into_owned(),
            ServiceMetaRecord::default(),
            Vec::new(),
            &[],
        );
        let workflow = load_matching_offline_workflow(paths, None);
        status.apply_accounting(
            symphony_core::UsageReport::default(),
            Vec::new(),
            Vec::new(),
            &[],
            workflow.as_ref().map(|wf| &wf.config),
            views::env_advisory_token_budget(),
        );
        return Ok(status);
    }
    let db = ProjectDb::open_read_only(&paths.db_path)?;
    let journal = Journal::from_read_only(db.clone());
    let (tracker_id, views): (TrackerId, Vec<TaskView>) = match offline_tracker_kind(paths) {
        TrackerKind::Local => {
            let tracker = LocalTracker::from_read_only(db);
            let tasks = tracker.list_all_blocking().unwrap_or_default();
            let jrows = journal
                .list_tasks_blocking(tracker.tracker_id())
                .unwrap_or_default();
            let jmap: HashMap<_, _> = jrows.into_iter().map(|r| (r.task_id.clone(), r)).collect();
            let mut routes: HashMap<_, _> = journal
                .list_route_statuses_blocking(tracker.tracker_id())
                .unwrap_or_default()
                .into_iter()
                .map(|status| (status.task_id.clone(), status))
                .collect();
            let views = tasks
                .into_iter()
                .map(|task| {
                    let jrec = jmap.get(&task.id).cloned();
                    let route = routes.remove(&task.id);
                    TaskView::from_parts(false, task, jrec).with_route_status(route)
                })
                .collect();
            (tracker.tracker_id().clone(), views)
        }
        TrackerKind::Jira => {
            let tracker_id = offline_tracker_id(paths);
            let jrows = journal.list_tasks_blocking(&tracker_id).unwrap_or_default();
            let mut routes: HashMap<_, _> = journal
                .list_route_statuses_blocking(&tracker_id)
                .unwrap_or_default()
                .into_iter()
                .map(|status| (status.task_id.clone(), status))
                .collect();
            let views = jrows
                .into_iter()
                .map(|jrec| {
                    let task = service::synthesize_task_from_journal(&jrec);
                    let route = routes.remove(&task.id);
                    TaskView::from_parts(false, task, Some(jrec)).with_route_status(route)
                })
                .collect();
            (tracker_id, views)
        }
    };
    let meta = journal.get_service_meta_blocking().unwrap_or_default();
    let provider_statuses = journal
        .list_provider_statuses_blocking()
        .unwrap_or_default();
    let now = Utc::now();
    let usage_report = journal
        .usage_report_blocking(&tracker_id, now)
        .unwrap_or_default();
    let active_cooldowns = journal
        .list_active_quota_cooldowns_blocking(now)
        .unwrap_or_default();
    let fallback_decisions = journal
        .fallback_summaries_blocking(&tracker_id, None)
        .unwrap_or_default();
    let workflow = load_matching_offline_workflow(paths, meta.workflow_digest.as_deref());
    let mut status = build_offline_status_view(
        paths.project_id.clone(),
        paths.state_dir.to_string_lossy().into_owned(),
        meta,
        provider_statuses,
        &views,
    );
    status.apply_accounting(
        usage_report,
        active_cooldowns,
        fallback_decisions,
        &views,
        workflow.as_ref().map(|wf| &wf.config),
        views::env_advisory_token_budget(),
    );
    Ok(status)
}

fn load_matching_offline_workflow(
    paths: &ProjectPaths,
    expected_digest: Option<&str>,
) -> Option<Workflow> {
    let workflow = Workflow::load(&paths.workflow_path)
        .ok()?
        .with_default_workspace_root(&project::default_workspace_root(&paths.state_dir));
    if expected_digest.is_none_or(|digest| digest == workflow.digest.as_str()) {
        Some(workflow)
    } else {
        None
    }
}

fn read_logs_offline(paths: &ProjectPaths, reference: &str, limit: usize) -> Result<LogsView> {
    if !paths.db_path.exists() {
        bail!("task `{reference}` not found (no project database initialized)");
    }
    let db = ProjectDb::open_read_only(&paths.db_path)?;
    let journal = Journal::from_read_only(db.clone());
    let (tracker_id, task_id, identifier) = match offline_tracker_kind(paths) {
        TrackerKind::Local => {
            let tracker = LocalTracker::from_read_only(db);
            let task = tracker.get_task_blocking(reference)?;
            (tracker.tracker_id().clone(), task.id, task.identifier)
        }
        TrackerKind::Jira => {
            let tracker_id = offline_tracker_id(paths);
            let task_id = TaskId::new(reference.trim())
                .ok_or_else(|| anyhow::anyhow!("invalid task id `{reference}`"))?;
            let _ = journal
                .get_task_blocking(&tracker_id, &task_id)?
                .ok_or_else(|| {
                    anyhow::anyhow!("task `{reference}` not found in runtime journal")
                })?;
            let identifier = task_id.as_str().to_owned();
            (tracker_id, task_id, identifier)
        }
    };
    let mut events = journal
        .list_events_blocking(&tracker_id, &task_id, limit)
        .unwrap_or_default();
    for ev in &mut events {
        ev.message = logging::redact_secrets(&ev.message);
    }
    Ok(LogsView {
        service_running: false,
        snapshot_mode: SNAPSHOT_MODE_OFFLINE.to_owned(),
        task_id: task_id.as_str().to_owned(),
        identifier,
        events,
    })
}

fn mode_view_from_meta(service_running: bool, meta: &ServiceMetaRecord) -> ModeView {
    let resolved = resolve_effective_mode(None, meta.project_mode, meta.global_mode);
    ModeView {
        service_running,
        global_mode: meta.global_mode,
        project_mode: meta.project_mode,
        effective_mode: resolved.mode,
        source: resolved.source,
    }
}

fn read_mode_show_offline(paths: &ProjectPaths) -> Result<ModeView> {
    if !paths.db_path.exists() {
        return Ok(mode_view_from_meta(false, &ServiceMetaRecord::default()));
    }
    let db = ProjectDb::open_read_only(&paths.db_path)?;
    let journal = Journal::from_read_only(db);
    let meta = journal.get_service_meta_blocking().unwrap_or_default();
    Ok(mode_view_from_meta(false, &meta))
}

fn print_mode_view(view: &ModeView, json: bool) -> Result<()> {
    if json {
        println!("{}", serde_json::to_string_pretty(view)?);
    } else {
        if !view.service_running {
            println!("Offline (last committed snapshot)");
        }
        println!(
            "  global_mode: {}",
            view.global_mode
                .map_or_else(|| "(unset)".to_owned(), |m| m.to_string())
        );
        println!(
            "  project_mode: {}",
            view.project_mode
                .map_or_else(|| "(unset)".to_owned(), |m| m.to_string())
        );
        println!(
            "  effective_mode: {} (source: {})",
            view.effective_mode, view.source
        );
    }
    Ok(())
}

fn parse_subtask_spec(raw: &str) -> Result<SubtaskSpec> {
    let mut parts = raw.splitn(3, ':');
    let title = parts.next().unwrap_or_default().trim();
    if title.is_empty() {
        bail!("subtask spec `{raw}` is missing a title");
    }
    let owner = match parts.next() {
        Some(token) => token
            .trim()
            .parse::<TaskOwner>()
            .map_err(|err| anyhow::anyhow!("invalid subtask spec `{raw}`: {err}"))?,
        None => TaskOwner::Agent,
    };
    let workspace_key = parts
        .next()
        .map(|key| key.trim().to_owned())
        .filter(|key| !key.is_empty());
    Ok(SubtaskSpec {
        title: title.to_owned(),
        description: None,
        owner,
        workspace_key,
    })
}

fn decompose_offline(
    paths: &ProjectPaths,
    parent_reference: &str,
    specs: Vec<SubtaskSpec>,
) -> Result<DecomposeView> {
    ensure_local_tracker_offline(paths, "task decompose")?;
    let _lock = acquire_offline_mutation_lock(paths)?;
    paths.ensure_dirs()?;
    let db = ProjectDb::open(&paths.db_path)?;
    let journal = Journal::new(db.clone())?;
    let tracker = LocalTracker::new(db)?;
    let parent_id = tracker.resolve_task_id_blocking(parent_reference)?;
    let mut created = Vec::new();
    for spec in specs {
        let input = CreateTaskInput {
            idempotency_key: None,
            title: spec.title,
            description: spec.description,
            priority: None,
            labels: vec!["collaborate".to_owned()],
            dependencies: Vec::new(),
            provider: None,
            category: None,
            created_at: None,
        };
        // Setup hold: no service may claim the subtask before its Collaborate settings commit.
        let interaction = TaskInteractionOptions {
            mode: Some(ExecutionMode::Collaborate),
            owner: Some(spec.owner),
            parent_task_id: Some(parent_id.clone()),
            workspace_key: spec.workspace_key,
        };
        let outcome = tracker.add_task_with_options_blocking(input, false, true, interaction)?;
        let (task, jrec) = finish_task_setup_blocking(&journal, &tracker, outcome)?;
        created.push(TaskView::from_parts(false, task, jrec));
    }
    Ok(DecomposeView {
        service_running: false,
        parent_task_id: parent_id.as_str().to_owned(),
        subtasks: created,
    })
}

fn resolve_interaction_offline(
    paths: &ProjectPaths,
    reference: &str,
    request_id: String,
    revision: u64,
    decision: InteractionDecision,
    note: Option<String>,
) -> Result<TaskView> {
    let _lock = acquire_offline_mutation_lock(paths)?;
    paths.ensure_dirs()?;
    let db = ProjectDb::open(&paths.db_path)?;
    let journal = Journal::new(db.clone())?;
    let (tracker_id, task_id) = resolve_offline_task_id(paths, &db, &journal, reference)?;
    let (jrec, _request) = journal.resolve_interaction_request_blocking(
        &tracker_id,
        &task_id,
        &request_id,
        revision,
        decision,
        note,
        Utc::now(),
    )?;
    let task = load_offline_task(paths, &db, &journal, &tracker_id, &task_id)?;
    Ok(TaskView::from_parts(false, task, Some(jrec)))
}

fn learn_hint_offline(paths: &ProjectPaths, reference: &str) -> Result<LearnHintView> {
    let _lock = acquire_offline_mutation_lock(paths)?;
    paths.ensure_dirs()?;
    let db = ProjectDb::open(&paths.db_path)?;
    let journal = Journal::new(db.clone())?;
    let (tracker_id, task_id) = resolve_offline_task_id(paths, &db, &journal, reference)?;
    let (jrec, hint) = journal.reveal_learn_hint_blocking(&tracker_id, &task_id, Utc::now())?;
    let (hints_revealed, hints_total) = jrec
        .learn_state
        .as_ref()
        .map(|learn| (learn.hints_revealed, learn.hints.len()))
        .unwrap_or((0, 0));
    Ok(LearnHintView {
        service_running: false,
        task_id: task_id.as_str().to_owned(),
        hint,
        hints_revealed,
        hints_total,
    })
}

fn learn_submit_offline(
    paths: &ProjectPaths,
    reference: &str,
    notes: Option<String>,
) -> Result<TaskView> {
    let _lock = acquire_offline_mutation_lock(paths)?;
    paths.ensure_dirs()?;
    let db = ProjectDb::open(&paths.db_path)?;
    let journal = Journal::new(db.clone())?;
    let (tracker_id, task_id) = resolve_offline_task_id(paths, &db, &journal, reference)?;
    let jrec =
        journal.submit_learn_attempt_blocking(&tracker_id, &task_id, None, notes, Utc::now())?;
    let task = load_offline_task(paths, &db, &journal, &tracker_id, &task_id)?;
    Ok(TaskView::from_parts(false, task, Some(jrec)))
}

fn route_summary(route: &TaskRouteStatus) -> String {
    let provider = route.provider.as_ref().map_or("<none>", ProviderId::as_str);
    let rule = route
        .matched_rule
        .as_ref()
        .map_or_else(|| "<none>".to_owned(), ToString::to_string);
    let outcome = route
        .ineligible_kind
        .map_or("eligible", |kind| kind.as_str());
    match &route.reason {
        Some(reason) => format!("route provider={provider} rule={rule} {outcome}: {reason}"),
        None => format!("route provider={provider} rule={rule} {outcome}"),
    }
}

fn print_task_view(view: &TaskView, json: bool) -> Result<()> {
    if json {
        println!("{}", serde_json::to_string_pretty(view)?);
    } else {
        if !view.service_running {
            println!("Offline (last committed snapshot)");
        }
        println!(
            "{} ({}) — {}",
            view.task.identifier, view.task.id, view.task.title
        );
        println!(
            "  tracker_state: {} (rev {})",
            view.task.state, view.task.revision
        );
        if let Some(chain) = view.task.chain {
            println!("  chain: {}/{}", chain.index, chain.count);
            println!(
                "  plan_step: {}/{} state={}",
                chain.index, chain.count, view.journal_state
            );
        }
        println!("  journal_state: {}", view.journal_state);
        if let Some(route) = &view.route {
            println!("  {}", route_summary(route));
        }
        if let Some(j) = &view.journal {
            println!("  effective_mode: {}", j.effective_mode);
            if let Some(over) = j.task_mode_override {
                println!("  task_mode_override: {over}");
            }
            if let Some(pending) = j.pending_mode {
                println!("  pending_mode: {pending} (applies at next safe checkpoint)");
            }
            println!("  owner: {}", j.owner);
            if let Some(parent) = &j.parent_task_id {
                println!("  parent_task_id: {parent}");
            }
            if let Some(req) = &j.pending_request {
                println!(
                    "  pending_request: {} kind={} status={}",
                    req.request_id, req.kind, req.status
                );
                if let Some(action) = req.action {
                    println!("    action: {action}");
                }
                println!("    bound_journal_revision: {}", req.bound_journal_revision);
                println!("    summary: {}", logging::redact_secrets(&req.summary));
                if let Some(plan) = &req.plan {
                    println!("    plan: {}", logging::redact_secrets(plan));
                }
            }
            if let Some(learn) = &j.learn_state {
                println!(
                    "  learn_state: stage={} hints_revealed={}/{}",
                    learn.stage,
                    learn.hints_revealed,
                    learn.hints.len()
                );
                if let Some(explanation) = &learn.explanation {
                    println!("    explanation: {}", logging::redact_secrets(explanation));
                }
                if let Some(feedback) = &learn.review_feedback {
                    println!("    review_feedback: {}", logging::redact_secrets(feedback));
                }
                if let Some(summary) = &learn.learning_summary {
                    println!("    learning_summary: {}", logging::redact_secrets(summary));
                }
                if let Some(preserved) = learn.human_attempt_preserved {
                    println!("    human_attempt_preserved: {preserved}");
                }
            }
        }
        if let Some(p) = view.task.priority {
            println!("  priority: P{p}");
        }
        if !view.task.labels.is_empty() {
            println!("  labels: {}", view.task.labels.join(", "));
        }
        match &view.task.dispatchability {
            symphony_core::Dispatchability::Eligible => println!("  dispatchability: eligible"),
            symphony_core::Dispatchability::Ineligible { reason } => {
                println!("  dispatchability: ineligible ({reason})")
            }
        }
        if let Some(j) = &view.journal {
            println!(
                "  generation: {} (attempts={}, failures={}, turns={})",
                j.current_generation, j.cumulative_attempts, j.failure_count, j.task_turns_used
            );
            if let Some(due) = j.retry_due_at {
                println!("  retry_due_at: {}", due.to_rfc3339());
            }
            if let Some(reason) = &j.block_reason {
                println!("  block_reason: {reason}");
            }
            if j.fenced {
                println!("  fenced: true");
            }
            if let Some(wt) = &j.worktree_path {
                println!("  worktree: {}", wt.display());
            }
            if let Some(ev) = &j.evidence_path {
                println!("  evidence: {}", ev.display());
            }
            if let Some(hook) = &j.active_hook {
                if let Some(hook_gen) = j.active_hook_generation {
                    println!("  active_hook: {hook} (gen={hook_gen})");
                } else {
                    println!("  active_hook: {hook}");
                }
            }
            if let Some(hook) = &j.interrupted_hook {
                println!("  interrupted_hook: {hook}");
            }
            if let Some(state) = &j.cleanup_state {
                println!("  cleanup_state: {state}");
            }
            if let Some(reason) = &j.cleanup_reason {
                println!("  cleanup_reason: {reason}");
            }
            for line in task_usage_lines(view) {
                println!("{line}");
            }
            if let Some(review) = &view.review {
                let reused_suffix = if review.reused_evidence {
                    match review.reused_from_generation {
                        Some(origin_gen) => format!(" reused=true (from_gen={origin_gen})"),
                        None => " reused=true".to_owned(),
                    }
                } else {
                    String::new()
                };
                println!(
                    "  review: passed={} trigger={} digest={} files={} untracked={}{}",
                    review.passed,
                    review.trigger,
                    review.worktree_content_digest,
                    review.change_inventory.len(),
                    review.untracked_files.len(),
                    reused_suffix
                );
                if let Some(summary) = review.handoff() {
                    println!("  handoff: {}", logging::redact_secrets(&summary));
                }
            }
        }
        if !view.fallback_decisions.is_empty() {
            println!("  fallback_decisions:");
            for decision in &view.fallback_decisions {
                println!("    - {}", format_fallback_decision(decision));
            }
        }
        if !view.failed_providers.is_empty() {
            println!("  failed_providers:");
            for candidate in &view.failed_providers {
                let group = candidate
                    .quota_group
                    .as_ref()
                    .map_or_else(String::new, |g| format!(" quota_group={g}"));
                println!(
                    "    - {} kind={}{}: {}",
                    candidate.provider, candidate.kind, group, candidate.reason
                );
            }
        }
        for line in task_exhausted_limit_lines(view) {
            println!("{line}");
        }
    }
    Ok(())
}

fn task_usage_lines(view: &TaskView) -> Vec<String> {
    let mut lines = Vec::new();
    if let Some(j) = &view.journal {
        let usage_display = views::format_usage_coverage(&j.usage);
        lines.push(format!(
            "  usage: {} (coverage={} reset_anomaly={})",
            usage_display,
            j.usage.coverage_kind(),
            j.usage.reset_anomaly_detected
        ));
        if !view.stage_usage.is_empty() {
            lines.push("  usage_by_stage:".to_owned());
            for entry in &view.stage_usage {
                let providers = if entry.by_provider.is_empty() {
                    String::new()
                } else {
                    let parts: Vec<String> = entry
                        .by_provider
                        .iter()
                        .map(|p| format!("{}: {}", p.provider, p.usage.display))
                        .collect();
                    format!(" [{}]", parts.join(", "))
                };
                lines.push(format!(
                    "    - {}: {} (coverage={}){}",
                    entry.stage, entry.usage.display, entry.usage.coverage, providers
                ));
            }
        }
        if !view.provider_usage.is_empty() {
            lines.push("  usage_by_provider:".to_owned());
            for entry in &view.provider_usage {
                let group = entry
                    .quota_group
                    .as_ref()
                    .map_or_else(|| "-".to_owned(), ToString::to_string);
                lines.push(format!(
                    "    - {} (quota_group={}): {} (coverage={})",
                    entry.provider, group, entry.usage.display, entry.usage.coverage
                ));
            }
        }
        if let Some(chain) = &view.chain_usage {
            lines.push(format!(
                "  chain_usage ({} tasks): {} (coverage={} reset_anomaly={})",
                chain.task_count,
                chain.usage.display,
                chain.usage.coverage,
                chain.usage.reset_anomaly_detected
            ));
            if !chain.stage_usage.is_empty() {
                for entry in &chain.stage_usage {
                    lines.push(format!(
                        "    - stage {}: {} (coverage={})",
                        entry.stage, entry.usage.display, entry.usage.coverage
                    ));
                }
            }
        }
        if !view.budgets.is_empty() {
            lines.push("  budgets:".to_owned());
            for ceiling in &view.budgets {
                lines.push(format!("    - {}", format_budget_ceiling(ceiling)));
            }
        }
    }
    lines
}

fn task_exhausted_limit_lines(view: &TaskView) -> Vec<String> {
    let mut lines = Vec::new();
    if !view.exhausted_limits.is_empty() {
        lines.push("  exhausted_limits:".to_owned());
        for lim in &view.exhausted_limits {
            lines.push(format!(
                "    - [{}] {}: {}",
                lim.enforcement, lim.kind, lim.reason
            ));
        }
    }
    lines
}

fn format_provider_limits(limits: Option<&symphony_core::ProviderLimitSnapshot>) -> String {
    let Some(snapshot) = limits else {
        return "unknown".to_owned();
    };
    if snapshot.windows.is_empty() {
        return "unknown".to_owned();
    }
    let windows = snapshot
        .windows
        .iter()
        .map(|w| {
            let pct = w
                .used_percent
                .map_or_else(|| "unknown%".to_owned(), |p| format!("{p:.1}%"));
            let mut parts = vec![format!("{}={}", w.name, pct)];
            if let Some(mins) = w.window_duration_mins {
                parts.push(format!("window={}m", mins));
            }
            if let Some(reset) = w.resets_at {
                parts.push(format!("resets_at={}", reset.to_rfc3339()));
            }
            if let Some(status) = &w.status {
                parts.push(format!("status={status}"));
            }
            parts.join(" ")
        })
        .collect::<Vec<_>>()
        .join("; ");
    match &snapshot.plan_type {
        Some(plan) => format!("{windows} (plan={plan} source={})", snapshot.source),
        None => format!("{windows} (source={})", snapshot.source),
    }
}

fn format_budget_ceiling(ceiling: &views::BudgetCeilingView) -> String {
    let value = match (ceiling.used, ceiling.limit) {
        (Some(used), Some(limit)) => format!("{used}/{limit} {}", ceiling.unit),
        (Some(used), None) => format!("{used}/unconfigured {}", ceiling.unit),
        (None, Some(limit)) => format!("{limit} {}", ceiling.unit),
        (None, None) => format!("unconfigured {}", ceiling.unit),
    };
    let extra = ceiling
        .extra_allowance
        .map_or_else(String::new, |e| format!(" (+{e} extra)"));
    let detail = ceiling
        .detail
        .as_deref()
        .map_or_else(String::new, |d| format!(" — {d}"));
    format!(
        "[{}] {}: {value}{extra}{detail}",
        ceiling.enforcement, ceiling.name
    )
}

fn format_fallback_decision(decision: &symphony_core::FallbackDecision) -> String {
    let outcome = if decision.exhausted {
        match &decision.stop_reason {
            Some(reason) => format!("exhausted ({reason})"),
            None => "exhausted".to_owned(),
        }
    } else if let Some(chosen) = &decision.chosen_route {
        format!("chosen={}", chosen.provider)
    } else {
        "none".to_owned()
    };
    let excluded = if decision.excluded_candidates.is_empty() {
        String::new()
    } else {
        let items = decision
            .excluded_candidates
            .iter()
            .map(|c| {
                let group = c
                    .quota_group
                    .as_ref()
                    .map_or_else(String::new, |g| format!("/{g}"));
                format!("{}[{}{}]: {}", c.provider, c.kind, group, c.reason)
            })
            .collect::<Vec<_>>()
            .join(", ");
        format!(" excluded=[{items}]")
    };
    format!(
        "primary={} trigger={} ({}) -> {}{}",
        decision.primary_provider,
        decision.trigger_class,
        decision.trigger_reason,
        outcome,
        excluded
    )
}

#[cfg(test)]
mod plan_split_tests {
    use super::split_plan_sections;

    #[test]
    fn unclosed_html_comment_does_not_hide_later_sections() {
        let plan =
            "# Plan\n\n## One\n- item <!-- note\n  <!-- unclosed\n\n## Two\nB\n\n## Three\nC\n";
        let titles: Vec<String> = split_plan_sections(plan)
            .into_iter()
            .map(|s| s.title)
            .collect();
        assert_eq!(titles, ["One", "Two", "Three"]);
    }

    #[test]
    fn closed_html_comment_still_hides_its_heading() {
        let plan = "# Plan\n\n## One\nA\n<!--\n## Hidden\n-->\n## Two\nB\n";
        let titles: Vec<String> = split_plan_sections(plan)
            .into_iter()
            .map(|s| s.title)
            .collect();
        assert_eq!(titles, ["One", "Two"]);
    }
}
