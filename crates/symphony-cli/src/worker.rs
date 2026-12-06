use std::collections::BTreeMap;
use std::env;
use std::ffi::{OsStr, OsString};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use chrono::Utc;
use symphony_core::{
    AdapterBuildContext, AgentError, BoxFuture, ConsequentialAction, DEFAULT_TEARDOWN_GRACE_MS,
    ExecutionMode, FinalResultStatus, HookExecutionOutcome, HookExecutionRequest, HookKind, Issue,
    IssueBlocker, Journal, JournalError, LearnStage, ProfileName, ProgressEvent, PromptDependency,
    RunContext, Session, SessionEvent, SupervisorEvent, SupervisorLaunchSpec, SupervisorProcess,
    Task, TeardownReceipt, TeardownReceiptDocument, Tracker, TurnInput, TurnOutcome,
    VerificationCommand, WorkerCommand, WorkerEvent, WorkerEventEnvelope, WorkerLaunch,
    WorkerSpawner, Workflow, WorktreeExecutionLock, WorktreeManager, WorktreeRecord,
    lock_path_for_task, receipt_path_for_generation, run_supervised_hook, trusted_minimal_env,
    write_teardown_receipt_durable,
};
use tokio::sync::mpsc;

use crate::adapters::RegistryRoutePrecheck;
use crate::evidence::{
    MAX_COMMAND_OUTPUT_BYTES, ReviewRecord, VerificationCommandResult,
    find_reusable_passing_evidence,
};
use crate::logging::{MAX_FEEDBACK_BYTES, RotatingLogWriter, redact_and_bound};

const INTERRUPT_TIMEOUT: Duration = Duration::from_secs(3);
const OPEN_TIMEOUT: Duration = Duration::from_secs(35);
const CLOSE_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_VERIFIER_OUTPUT_LINES: usize = 512;

/// Real Phase 1 autonomous worker composing:
/// - Milestone B (tracker eligibility, SQLite journal, scheduler events)
/// - Milestone C (task Git worktrees, execution lock, `symphony __worker-supervisor`, durable teardown receipts)
/// - Milestone D (authorized provider session lifecycle and usage accounting)
/// - Milestone E (verification suite, review evidence records, redacted rotating logs, turn/time/token budgets)
#[derive(Clone)]
pub struct AutonomousWorker {
    workflow: Arc<Workflow>,
    repo_dir: PathBuf,
    supervisor_bin: PathBuf,
    locks_dir: PathBuf,
    receipts_dir: PathBuf,
    evidence_dir: PathBuf,
    tracker: Arc<dyn Tracker>,
    journal: Journal,
    logger: Arc<RotatingLogWriter>,
    adapters: RegistryRoutePrecheck,
    advisory_token_budget: Option<u64>,
}

impl AutonomousWorker {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        workflow: Arc<Workflow>,
        repo_dir: PathBuf,
        supervisor_bin: PathBuf,
        locks_dir: PathBuf,
        receipts_dir: PathBuf,
        evidence_dir: PathBuf,
        tracker: Arc<dyn Tracker>,
        journal: Journal,
        logger: Arc<RotatingLogWriter>,
        adapters: RegistryRoutePrecheck,
    ) -> Self {
        let advisory_token_budget = env::var("SYMPHONY_ADVISORY_TOKEN_BUDGET")
            .ok()
            .and_then(|raw| raw.trim().parse::<u64>().ok())
            .filter(|&v| v > 0);
        Self {
            workflow,
            repo_dir,
            supervisor_bin,
            locks_dir,
            receipts_dir,
            evidence_dir,
            tracker,
            journal,
            logger,
            adapters,
            advisory_token_budget,
        }
    }
}

impl WorkerSpawner for AutonomousWorker {
    fn spawn<'a>(
        &'a self,
        launch: WorkerLaunch,
        cmd_rx: mpsc::Receiver<WorkerCommand>,
        event_tx: mpsc::Sender<WorkerEventEnvelope>,
        progress_tx: mpsc::Sender<ProgressEvent>,
    ) -> BoxFuture<'a, Result<(), AgentError>> {
        let worker = self.clone();
        Box::pin(async move {
            tokio::spawn(async move {
                worker
                    .run_attempt(launch, cmd_rx, event_tx, progress_tx)
                    .await;
            });
            Ok(())
        })
    }
}

impl AutonomousWorker {
    async fn run_attempt(
        self,
        launch: WorkerLaunch,
        mut cmd_rx: mpsc::Receiver<WorkerCommand>,
        event_tx: mpsc::Sender<WorkerEventEnvelope>,
        progress_tx: mpsc::Sender<ProgressEvent>,
    ) {
        let started_at = Instant::now();
        let tracker_id = launch.tracker_id.clone();
        let task_id = launch.task_id.clone();
        let generation = launch.generation;

        self.logger.write_event(
            Some(task_id.as_str()),
            Some(generation),
            None,
            None,
            "info",
            "attempt_started",
            &format!(
                "starting autonomous attempt {} for {}",
                launch.attempt, launch.task.identifier
            ),
        );
        if let Some(handoff) = &launch.fallback_handoff {
            self.logger.write_event(
                Some(task_id.as_str()),
                Some(generation),
                None,
                None,
                "info",
                "fallback_handoff",
                &format!(
                    "starting fallback on `{}` after `{}` failed with `{}` (prior attempts: {})",
                    launch.resolved_route.provider,
                    handoff.prior_provider,
                    handoff.trigger_class,
                    handoff.prior_attempts,
                ),
            );
        }

        // Pin this attempt to the exact authorized workflow snapshot active at dispatch time (Phase 2B).
        let workflow = launch
            .workflow
            .clone()
            .unwrap_or_else(|| self.workflow.clone());

        let provider = &launch.resolved_route.provider;
        let Some(provider_config) = workflow.config.provider(provider) else {
            self.emit_blocked(
                &event_tx,
                &launch,
                format!("missing pinned provider `{provider}`"),
                false,
            )
            .await;
            return;
        };
        let Some(authorized) = launch.prechecked_execution.clone().filter(|execution| {
            execution.provider == *provider
                && execution.model == provider_config.model
                && execution.account_class == provider_config.account_class
                && execution.effort == provider_config.effort
                && execution.profile == provider_config.profile
                && execution.approval_policy == provider_config.approval_policy
        }) else {
            self.emit_blocked(
                &event_tx,
                &launch,
                format!("missing dispatch authorization for pinned provider `{provider}`"),
                false,
            )
            .await;
            return;
        };

        // 1. Prepare or revalidate the Git worktree and persist registration BEFORE launch.
        let existing_record = launch
            .worktree_identity
            .as_deref()
            .and_then(|raw| WorktreeRecord::from_identity_string(raw).ok());

        let manager = match WorktreeManager::new(&self.repo_dir, &workflow.config.workspace.root) {
            Ok(m) => m,
            Err(err) => {
                let reason = format!("worktree manager init failed: {err}");
                self.emit_blocked(&event_tx, &launch, reason, false).await;
                return;
            }
        };

        let mut base_ref = workflow.config.workspace.base_ref.clone();
        if existing_record.is_none() && launch.task.chain.is_some_and(|chain| chain.index > 1) {
            match self.accepted_plan_base(&launch, &manager).await {
                Ok((base, kind)) => {
                    if let Some(base) = base {
                        base_ref = base;
                    }
                    self.logger.write_event(
                        Some(task_id.as_str()),
                        Some(generation),
                        None,
                        None,
                        "info",
                        "plan_base_selected",
                        &format!("plan step base: {kind}"),
                    );
                }
                Err(err) => {
                    self.emit_blocked(
                        &event_tx,
                        &launch,
                        format!("plan dependency: {err:#}"),
                        false,
                    )
                    .await;
                    return;
                }
            }
        }
        let prepared = match manager.prepare_worktree_with_status(
            &task_id,
            &base_ref,
            existing_record.as_ref(),
            launch.task.chain.is_some(),
        ) {
            Ok(p) => p,
            Err(err) => {
                let reason = format!("worktree preparation failed: {err}");
                self.emit_blocked(&event_tx, &launch, reason, false).await;
                return;
            }
        };
        let created_now = prepared.created_now;
        let record = prepared.record;

        let worktree_identity = match record.to_identity_string() {
            Ok(s) => s,
            Err(err) => {
                let reason = format!("worktree identity serialization failed: {err}");
                self.emit_blocked(&event_tx, &launch, reason, false).await;
                return;
            }
        };

        if let Err(err) = self
            .journal
            .record_worktree_registration(
                &tracker_id,
                &task_id,
                generation,
                record.base_commit.clone(),
                record.worktree_path.clone(),
                worktree_identity.clone(),
                Utc::now(),
            )
            .await
        {
            let reason = format!("failed to persist worktree registration: {err}");
            self.emit_blocked(&event_tx, &launch, reason, false).await;
            return;
        }

        // Check for immediate cancellation before hooks / discovery.
        if let Ok(cmd) = cmd_rx.try_recv() {
            let (was_canceled, was_shutdown) = classify_stop_cmd(Some(cmd));
            self.emit_teardown(&event_tx, &launch, None, was_canceled, was_shutdown)
                .await;
            return;
        }

        // 1a. Workspace lifecycle hook: `after_create` (ONLY when newly created; fatal on failure/timeout).
        if created_now && let Some(script) = HookKind::AfterCreate.script(&workflow.config.hooks) {
            let hook_req = HookExecutionRequest::new(
                self.supervisor_bin.clone(),
                self.locks_dir.clone(),
                self.receipts_dir.clone(),
                tracker_id.clone(),
                task_id.clone(),
                Some(generation),
                record.clone(),
                HookKind::AfterCreate,
                script.to_owned(),
                workflow.config.hooks.timeout_ms,
                ProfileName::required(),
                workflow.digest.clone(),
            );
            match run_supervised_hook(
                &manager,
                &self.journal,
                hook_req,
                Some(&mut cmd_rx),
                Utc::now(),
            )
            .await
            {
                HookExecutionOutcome::Succeeded { .. } => {}
                HookExecutionOutcome::Failed {
                    exit_status,
                    output,
                    receipt,
                    ..
                } => {
                    let msg = format!(
                        "after_create hook failed (exit={exit_status:?}): {}",
                        redact_and_bound(&output, 512)
                    );
                    self.emit_failed(
                        &event_tx,
                        &launch,
                        AgentError::Transient { message: msg },
                        receipt,
                    )
                    .await;
                    return;
                }
                HookExecutionOutcome::TimedOut {
                    duration_ms,
                    receipt,
                    ..
                } => {
                    let msg = format!(
                        "after_create hook timed out after {duration_ms}ms (limit {}ms)",
                        workflow.config.hooks.timeout_ms
                    );
                    self.emit_failed(
                        &event_tx,
                        &launch,
                        AgentError::Transient { message: msg },
                        receipt,
                    )
                    .await;
                    return;
                }
                HookExecutionOutcome::Interrupted {
                    was_canceled,
                    was_shutdown,
                    reason,
                    receipt,
                } => {
                    if was_canceled {
                        self.emit_teardown(&event_tx, &launch, receipt, was_canceled, was_shutdown)
                            .await;
                    } else {
                        self.emit_blocked(
                            &event_tx,
                            &launch,
                            format!(
                                "interrupted hook `after_create` left uncertain side effects ({reason})"
                            ),
                            true,
                        )
                        .await;
                    }
                    return;
                }
                HookExecutionOutcome::LockContended { lock_path } => {
                    self.emit_blocked(
                        &event_tx,
                        &launch,
                        format!(
                            "after_create hook execution lock contended at `{}`",
                            lock_path.display()
                        ),
                        true,
                    )
                    .await;
                    return;
                }
                HookExecutionOutcome::Error(err) => {
                    self.emit_blocked(&event_tx, &launch, err, true).await;
                    return;
                }
            }
        }

        // 1b. Workspace lifecycle hook: `before_run` (before each attempt; fatal on failure/timeout).
        if let Some(script) = HookKind::BeforeRun.script(&workflow.config.hooks) {
            let hook_req = HookExecutionRequest::new(
                self.supervisor_bin.clone(),
                self.locks_dir.clone(),
                self.receipts_dir.clone(),
                tracker_id.clone(),
                task_id.clone(),
                Some(generation),
                record.clone(),
                HookKind::BeforeRun,
                script.to_owned(),
                workflow.config.hooks.timeout_ms,
                ProfileName::required(),
                workflow.digest.clone(),
            );
            match run_supervised_hook(
                &manager,
                &self.journal,
                hook_req,
                Some(&mut cmd_rx),
                Utc::now(),
            )
            .await
            {
                HookExecutionOutcome::Succeeded { .. } => {}
                HookExecutionOutcome::Failed {
                    exit_status,
                    output,
                    receipt,
                    ..
                } => {
                    self.run_after_run_best_effort(&workflow, &manager, &record, &launch)
                        .await;
                    let msg = format!(
                        "before_run hook failed (exit={exit_status:?}): {}",
                        redact_and_bound(&output, 512)
                    );
                    self.emit_failed(
                        &event_tx,
                        &launch,
                        AgentError::Transient { message: msg },
                        receipt,
                    )
                    .await;
                    return;
                }
                HookExecutionOutcome::TimedOut {
                    duration_ms,
                    receipt,
                    ..
                } => {
                    self.run_after_run_best_effort(&workflow, &manager, &record, &launch)
                        .await;
                    let msg = format!(
                        "before_run hook timed out after {duration_ms}ms (limit {}ms)",
                        workflow.config.hooks.timeout_ms
                    );
                    self.emit_failed(
                        &event_tx,
                        &launch,
                        AgentError::Transient { message: msg },
                        receipt,
                    )
                    .await;
                    return;
                }
                HookExecutionOutcome::Interrupted {
                    was_canceled,
                    was_shutdown,
                    reason,
                    receipt,
                } => {
                    if was_canceled {
                        self.emit_teardown(&event_tx, &launch, receipt, was_canceled, was_shutdown)
                            .await;
                    } else {
                        self.emit_blocked(
                            &event_tx,
                            &launch,
                            format!(
                                "interrupted hook `before_run` left uncertain side effects ({reason})"
                            ),
                            true,
                        )
                        .await;
                    }
                    return;
                }
                HookExecutionOutcome::LockContended { lock_path } => {
                    self.emit_blocked(
                        &event_tx,
                        &launch,
                        format!(
                            "before_run hook execution lock contended at `{}`",
                            lock_path.display()
                        ),
                        true,
                    )
                    .await;
                    return;
                }
                HookExecutionOutcome::Error(err) => {
                    self.emit_blocked(&event_tx, &launch, err, true).await;
                    return;
                }
            }
        }

        // 2. Acquire outside-the-worktree exclusive execution lock for the agent phase.
        let lock_path = match lock_path_for_task(&self.locks_dir, &task_id) {
            Ok(p) => p,
            Err(err) => {
                self.emit_blocked(&event_tx, &launch, err.to_string(), false)
                    .await;
                return;
            }
        };
        let receipt_path =
            match receipt_path_for_generation(&self.receipts_dir, &task_id, generation) {
                Ok(p) => p,
                Err(err) => {
                    self.emit_blocked(&event_tx, &launch, err.to_string(), false)
                        .await;
                    return;
                }
            };

        let agent_lock = match WorktreeExecutionLock::try_acquire(&lock_path) {
            Ok(Some(lock)) => lock,
            Ok(None) => {
                self.emit_blocked(
                    &event_tx,
                    &launch,
                    format!("execution lock contended at `{}`", lock_path.display()),
                    true,
                )
                .await;
                return;
            }
            Err(err) => {
                self.emit_blocked(&event_tx, &launch, err.to_string(), true)
                    .await;
                return;
            }
        };

        // Build the selected adapter with the validated worktree and supervisor paths.
        let agent = match self.adapters.build_agent(AdapterBuildContext {
            provider_id: provider.clone(),
            provider_config: provider_config.clone(),
            auth_file: None,
            worktree: Some((manager.clone(), record.clone())),
        }) {
            Ok(agent) => agent,
            Err(err) => {
                let receipt = publish_agent_receipt(
                    &receipt_path,
                    &task_id,
                    generation,
                    &record.worktree_path,
                    "provider agent init failed",
                );
                drop(agent_lock);
                self.run_after_run_best_effort(&workflow, &manager, &record, &launch)
                    .await;
                self.emit_failed(&event_tx, &launch, err, receipt).await;
                return;
            }
        };

        // Transition journal Preparing -> Running.
        let _ = event_tx
            .send(WorkerEventEnvelope {
                tracker_id: tracker_id.clone(),
                task_id: task_id.clone(),
                generation,
                event: WorkerEvent::Prepared {
                    base_commit: Some(record.base_commit.clone()),
                    worktree_path: Some(record.worktree_path.clone()),
                    worktree_identity: Some(worktree_identity),
                },
            })
            .await;

        // Open the session under the pinned authorization.
        let mut current_mode = launch.effective_mode;
        let mut pending_mode_tightened = false;
        let learn_stage = launch
            .learn_state
            .as_ref()
            .map(|l| l.stage)
            .unwrap_or(LearnStage::Explaining);
        let has_valid_initial_approval = launch.approval_grant.as_ref().is_some_and(|g| {
            g.approved_at_revision == launch.journal_revision
                && g.action == ConsequentialAction::Edit
        });
        let is_read_only_stage = current_mode == ExecutionMode::Learn
            || (current_mode == ExecutionMode::Supervised
                && workflow
                    .config
                    .interaction
                    .requires_approval_for(ConsequentialAction::Edit)
                && !has_valid_initial_approval);
        let pre_session_digest = if is_read_only_stage {
            manager
                .inspect_worktree(&record)
                .ok()
                .map(|i| i.content_digest)
        } else {
            None
        };

        let run_ctx = RunContext {
            tracker_id: tracker_id.clone(),
            task_id: task_id.clone(),
            identifier: launch.task.identifier.clone(),
            generation,
            attempt: launch.attempt,
            worktree_path: record.worktree_path.clone(),
            base_commit: Some(record.base_commit.clone()),
            workflow_digest: launch.workflow_digest.clone(),
            execution: authorized,
            read_only: is_read_only_stage,
            native_approval: launch
                .approval_grant
                .as_ref()
                .filter(|grant| {
                    !is_read_only_stage && grant.approved_at_revision == launch.journal_revision
                })
                .and_then(|grant| grant.native_approval.clone()),
        };

        let open = tokio::time::timeout(
            OPEN_TIMEOUT.min(launch.remaining_task_timeout),
            agent.open(run_ctx),
        );
        tokio::pin!(open);
        let open_res = tokio::select! {
            biased;
            cmd = cmd_rx.recv() => {
                let (was_canceled, was_shutdown) = classify_stop_cmd(cmd);
                match open.await {
                    Ok(Ok(session)) => {
                        if !self.close_provider_session(session, &event_tx, &launch, &record.worktree_path).await {
                            return;
                        }
                    }
                    Ok(Err(AgentError::TeardownUnconfirmed { message })) => {
                        self.emit_blocked(&event_tx, &launch, message, true).await;
                        return;
                    }
                    Err(_) => {
                        self.emit_blocked(&event_tx, &launch, "session startup teardown timed out".to_owned(), true).await;
                        return;
                    }
                    Ok(Err(_)) => {}
                }
                let receipt = publish_agent_receipt(
                    &receipt_path,
                    &task_id,
                    generation,
                    &record.worktree_path,
                    "stopped during session open",
                );
                drop(agent_lock);
                self.run_after_run_best_effort(&workflow, &manager, &record, &launch)
                    .await;
                self.emit_teardown(&event_tx, &launch, receipt, was_canceled, was_shutdown).await;
                return;
            }
            res = &mut open => res.unwrap_or_else(|_| Err(AgentError::TeardownUnconfirmed {
                message: "provider session startup exceeded its teardown deadline".to_owned(),
            })),
        };

        let mut session = match open_res {
            Ok(s) => s,
            Err(AgentError::TeardownUnconfirmed { message }) => {
                self.emit_blocked(&event_tx, &launch, message, true).await;
                return;
            }
            Err(err) => {
                let receipt = publish_agent_receipt(
                    &receipt_path,
                    &task_id,
                    generation,
                    &record.worktree_path,
                    "session open failed",
                );
                drop(agent_lock);
                self.run_after_run_best_effort(&workflow, &manager, &record, &launch)
                    .await;
                self.emit_failed(&event_tx, &launch, err, receipt).await;
                return;
            }
        };

        let session_id = session.session_id().to_owned();
        let thread_id = session_id.clone();
        let first = tokio::time::timeout(
            CLOSE_TIMEOUT
                .min(launch.inactivity_timeout)
                .min(launch.remaining_task_timeout),
            session.next_event(),
        )
        .await;
        if session.generation() != generation
            || session_id.is_empty()
            || !matches!(first, Ok(Some(SessionEvent::ThreadStarted { thread_id })) if thread_id == session_id)
        {
            if !self
                .close_provider_session(session, &event_tx, &launch, &record.worktree_path)
                .await
            {
                return;
            }
            let receipt = publish_agent_receipt(
                &receipt_path,
                &task_id,
                generation,
                &record.worktree_path,
                "invalid session startup event",
            );
            drop(agent_lock);
            self.run_after_run_best_effort(&workflow, &manager, &record, &launch)
                .await;
            self.emit_failed(
                &event_tx,
                &launch,
                AgentError::ProtocolMismatch {
                    message: "provider did not confirm the requested session startup".to_owned(),
                },
                receipt,
            )
            .await;
            return;
        }

        let _ = event_tx
            .send(WorkerEventEnvelope {
                tracker_id: tracker_id.clone(),
                task_id: task_id.clone(),
                generation,
                event: WorkerEvent::SessionOpened {
                    session_id: session_id.clone(),
                    thread_id: Some(thread_id.clone()),
                },
            })
            .await;

        self.logger.write_event(
            Some(task_id.as_str()),
            Some(generation),
            Some(&session_id),
            None,
            "info",
            "session_opened",
            &format!("opened {provider} session on thread `{thread_id}`"),
        );

        // Render initial prompt strictly via Liquid (never log the rendered prompt!).
        let issue = issue_from_task(&launch.task);
        let dependencies = self.dependency_prompt_items(&launch).await;
        let initial_prompt =
            match workflow.render_prompt_with_dependencies(&issue, launch.attempt, &dependencies) {
                Ok(p) => p,
                Err(err) => {
                    if !self
                        .close_provider_session(session, &event_tx, &launch, &record.worktree_path)
                        .await
                    {
                        return;
                    }
                    let receipt = publish_agent_receipt(
                        &receipt_path,
                        &task_id,
                        generation,
                        &record.worktree_path,
                        "prompt render failed",
                    );
                    drop(agent_lock);
                    self.run_after_run_best_effort(&workflow, &manager, &record, &launch)
                        .await;
                    self.emit_failed(
                        &event_tx,
                        &launch,
                        AgentError::Permanent {
                            message: format!("prompt render failed: {err}"),
                        },
                        receipt,
                    )
                    .await;
                    return;
                }
            };

        let mut mode_guidance = build_mode_guidance(
            current_mode,
            learn_stage,
            launch.approval_grant.as_ref(),
            launch.journal_revision,
        );
        if let Some(grant) = launch.approval_grant.as_ref().filter(|grant| {
            grant.action == ConsequentialAction::Command
                && grant.approved_at_revision == launch.journal_revision
        }) {
            let guidance = mode_guidance.get_or_insert_with(String::new);
            guidance.push_str("\nThe operator approved the pending permission request. Resume the task under the current native settings.");
            if grant.native_approval.is_some() {
                guidance.push_str("\nReissue the approved operation if it is still needed.");
            }
            if let Some(operation) = grant.approved_operation.as_deref() {
                guidance.push_str("\nApproved request details:\n");
                guidance.push_str(&redact_and_bound(operation, MAX_FEEDBACK_BYTES));
            }
            guidance.push_str("\nIf the provider cannot replay the approval, report any operation that still needs help.");
        }
        let sanitized_feedback = match (
            mode_guidance,
            launch
                .controller_feedback
                .as_deref()
                .map(|fb| redact_and_bound(fb, MAX_FEEDBACK_BYTES)),
        ) {
            (Some(guide), Some(fb)) => Some(format!("{guide}\n\n{fb}")),
            (Some(guide), None) => Some(guide),
            (None, Some(fb)) => Some(fb),
            (None, None) => None,
        };

        let mut next_turn_input = TurnInput::Initial {
            prompt: initial_prompt,
            controller_feedback: sanitized_feedback,
        };

        let mut session_turns_used: u32 = 0;
        let mut remaining_task_turns = launch.remaining_task_turns;
        let mut effective_token_budget = self
            .effective_advisory_token_budget(&workflow.config, &tracker_id, &task_id)
            .await;
        let mut local_thread_hw: std::collections::HashMap<String, u64> =
            std::collections::HashMap::new();

        let ready_summary: String;

        // 5. Turn execution loop (supports same-session continuation, 1s recheck, stalls, cancel, budgets).
        'turn_loop: loop {
            // Check task-wide turn and wall-time allowances BEFORE reserving a turn.
            if remaining_task_turns == 0 {
                if !self
                    .close_provider_session(session, &event_tx, &launch, &record.worktree_path)
                    .await
                {
                    return;
                }
                let receipt = publish_agent_receipt(
                    &receipt_path,
                    &task_id,
                    generation,
                    &record.worktree_path,
                    "task turn allowance exhausted",
                );
                drop(agent_lock);
                self.run_after_run_best_effort(&workflow, &manager, &record, &launch)
                    .await;
                self.emit_budget_exhausted(
                    &event_tx,
                    &launch,
                    "task turn allowance exhausted".to_owned(),
                    receipt,
                )
                .await;
                return;
            }

            if started_at.elapsed() >= launch.remaining_task_timeout {
                if !self
                    .close_provider_session(session, &event_tx, &launch, &record.worktree_path)
                    .await
                {
                    return;
                }
                let receipt = publish_agent_receipt(
                    &receipt_path,
                    &task_id,
                    generation,
                    &record.worktree_path,
                    "task execution time allowance exhausted",
                );
                drop(agent_lock);
                self.run_after_run_best_effort(&workflow, &manager, &record, &launch)
                    .await;
                self.emit_budget_exhausted(
                    &event_tx,
                    &launch,
                    "task execution time allowance exhausted".to_owned(),
                    receipt,
                )
                .await;
                return;
            }

            // SPEC §Contracts: Reserve one task turn BEFORE sending `turn/start`.
            let pending_turn_id = format!("pending-g{generation}-t{}", session_turns_used + 1);
            match self
                .journal
                .reserve_turn(
                    &tracker_id,
                    &task_id,
                    generation,
                    pending_turn_id,
                    Some(thread_id.clone()),
                    workflow.config.agent.max_task_turns,
                    Utc::now(),
                )
                .await
            {
                Ok(_) => {}
                Err(JournalError::BudgetExhausted { reason, .. }) => {
                    if !self
                        .close_provider_session(session, &event_tx, &launch, &record.worktree_path)
                        .await
                    {
                        return;
                    }
                    let receipt = publish_agent_receipt(
                        &receipt_path,
                        &task_id,
                        generation,
                        &record.worktree_path,
                        &reason,
                    );
                    drop(agent_lock);
                    self.run_after_run_best_effort(&workflow, &manager, &record, &launch)
                        .await;
                    self.emit_budget_exhausted(&event_tx, &launch, reason, receipt)
                        .await;
                    return;
                }
                Err(err) => {
                    if !self
                        .close_provider_session(session, &event_tx, &launch, &record.worktree_path)
                        .await
                    {
                        return;
                    }
                    let receipt = publish_agent_receipt(
                        &receipt_path,
                        &task_id,
                        generation,
                        &record.worktree_path,
                        "reserve_turn failed",
                    );
                    drop(agent_lock);
                    self.run_after_run_best_effort(&workflow, &manager, &record, &launch)
                        .await;
                    self.emit_failed(
                        &event_tx,
                        &launch,
                        AgentError::Transient {
                            message: format!("failed to reserve turn: {err}"),
                        },
                        receipt,
                    )
                    .await;
                    return;
                }
            }

            session_turns_used = session_turns_used.saturating_add(1);
            remaining_task_turns = remaining_task_turns.saturating_sub(1);

            let turn_start_res = tokio::select! {
                biased;
                cmd = cmd_rx.recv() => {
                    let (was_canceled, was_shutdown) = classify_stop_cmd(cmd);
                    if !self.close_provider_session(session, &event_tx, &launch, &record.worktree_path).await {
                        return;
                    }
                    let receipt = publish_agent_receipt(
                        &receipt_path,
                        &task_id,
                        generation,
                        &record.worktree_path,
                        "stopped before turn start",
                    );
                    drop(agent_lock);
                    self.run_after_run_best_effort(&workflow, &manager, &record, &launch)
                        .await;
                    self.emit_teardown(&event_tx, &launch, receipt, was_canceled, was_shutdown).await;
                    return;
                }
                res = session.start_turn(next_turn_input.clone()) => res,
            };

            let turn_id = match turn_start_res {
                Ok(id) => id,
                Err(err) => {
                    if !self
                        .close_provider_session(session, &event_tx, &launch, &record.worktree_path)
                        .await
                    {
                        return;
                    }
                    let receipt = publish_agent_receipt(
                        &receipt_path,
                        &task_id,
                        generation,
                        &record.worktree_path,
                        "turn/start failed",
                    );
                    drop(agent_lock);
                    self.run_after_run_best_effort(&workflow, &manager, &record, &launch)
                        .await;
                    self.emit_failed(&event_tx, &launch, err, receipt).await;
                    return;
                }
            };

            let _ = self
                .journal
                .record_turn_id(
                    &tracker_id,
                    &task_id,
                    generation,
                    turn_id.clone(),
                    Some(thread_id.clone()),
                    Utc::now(),
                )
                .await;

            self.logger.write_event(
                Some(task_id.as_str()),
                Some(generation),
                Some(&session_id),
                Some(&turn_id),
                "info",
                "turn_started",
                &format!(
                    "started turn `{turn_id}` (session turn {}/{}, remaining task turns after this: {})",
                    session_turns_used, launch.session_max_turns, remaining_task_turns
                ),
            );

            let mut last_activity = tokio::time::Instant::now();
            let task_deadline = tokio::time::Instant::now()
                + launch
                    .remaining_task_timeout
                    .saturating_sub(started_at.elapsed());
            let mut last_progress_log = Instant::now() - Duration::from_secs(10);
            let mut suppressed_progress_events: u64 = 0;

            loop {
                let stall_deadline = last_activity + launch.inactivity_timeout;
                let stall_sleep = tokio::time::sleep_until(stall_deadline);
                let task_sleep = tokio::time::sleep_until(task_deadline);
                tokio::pin!(stall_sleep);
                tokio::pin!(task_sleep);

                // `biased;` ensures control commands (Cancel / Shutdown) ALWAYS take priority
                // over flooded provider progress output!
                tokio::select! {
                    biased;

                    cmd = cmd_rx.recv() => {
                        match cmd {
                            Some(WorkerCommand::ApplyModeChange {
                                new_mode,
                                more_restrictive,
                            }) => {
                                current_mode = new_mode;
                                if more_restrictive {
                                    pending_mode_tightened = true;
                                }
                                let _ = event_tx
                                    .send(WorkerEventEnvelope {
                                        tracker_id: tracker_id.clone(),
                                        task_id: task_id.clone(),
                                        generation,
                                        event: WorkerEvent::ModeCheckpointApplied {
                                            new_mode,
                                            note: Some(format!(
                                                "mode change to `{new_mode}` armed for safe checkpoint"
                                            )),
                                        },
                                    })
                                    .await;
                                continue;
                            }
                            Some(WorkerCommand::DeliverSessionMessage { message_id, text }) => {
                                let (delivered, detail) = if session.supports_messaging() {
                                    match session.send_message(text).await {
                                        Ok(()) => (true, "delivered to active session".to_owned()),
                                        Err(err) => (false, err.to_string()),
                                    }
                                } else {
                                    (
                                        false,
                                        "active agent adapter does not support live session communication"
                                            .to_owned(),
                                    )
                                };
                                let _ = event_tx
                                    .send(WorkerEventEnvelope {
                                        tracker_id: tracker_id.clone(),
                                        task_id: task_id.clone(),
                                        generation,
                                        event: WorkerEvent::SessionMessageResult {
                                            message_id,
                                            delivered,
                                            detail,
                                        },
                                    })
                                    .await;
                                continue;
                            }
                            other => {
                                let (was_canceled, was_shutdown) = classify_stop_cmd(other);
                                let _ = tokio::time::timeout(INTERRUPT_TIMEOUT, session.interrupt()).await;
                                if !self.close_provider_session(session, &event_tx, &launch, &record.worktree_path).await {
                                    return;
                                }
                                let receipt = publish_agent_receipt(
                                    &receipt_path,
                                    &task_id,
                                    generation,
                                    &record.worktree_path,
                                    if was_canceled { "operator canceled" } else { "service shutdown" },
                                );
                                drop(agent_lock);
                                self.run_after_run_best_effort(&workflow, &manager, &record, &launch)
                                    .await;
                                self.logger.write_event(
                                    Some(task_id.as_str()),
                                    Some(generation),
                                    Some(&session_id),
                                    Some(&turn_id),
                                    "info",
                                    "teardown_complete",
                                    &format!(
                                        "stopped turn `{turn_id}` (canceled={was_canceled}, shutdown={was_shutdown}, coalesced_progress={suppressed_progress_events})"
                                    ),
                                );
                                self.emit_teardown(&event_tx, &launch, receipt, was_canceled, was_shutdown).await;
                                return;
                            }
                        }
                    }

                    () = &mut task_sleep => {
                        let _ = tokio::time::timeout(INTERRUPT_TIMEOUT, session.interrupt()).await;
                        if !self.close_provider_session(session, &event_tx, &launch, &record.worktree_path).await {
                            return;
                        }
                        let receipt = publish_agent_receipt(
                            &receipt_path,
                            &task_id,
                            generation,
                            &record.worktree_path,
                            "task execution time allowance exhausted",
                        );
                        drop(agent_lock);
                        self.run_after_run_best_effort(&workflow, &manager, &record, &launch)
                            .await;
                        self.emit_budget_exhausted(
                            &event_tx,
                            &launch,
                            "task execution time allowance exhausted".to_owned(),
                            receipt,
                        ).await;
                        return;
                    }

                    () = &mut stall_sleep => {
                        let _ = tokio::time::timeout(INTERRUPT_TIMEOUT, session.interrupt()).await;
                        if !self.close_provider_session(session, &event_tx, &launch, &record.worktree_path).await {
                            return;
                        }
                        let receipt = publish_agent_receipt(
                            &receipt_path,
                            &task_id,
                            generation,
                            &record.worktree_path,
                            "inactivity timeout exceeded (stall)",
                        );
                        drop(agent_lock);
                        self.run_after_run_best_effort(&workflow, &manager, &record, &launch)
                            .await;
                        self.logger.write_event(
                            Some(task_id.as_str()),
                            Some(generation),
                            Some(&session_id),
                            Some(&turn_id),
                            "warn",
                            "stall_timeout",
                            "inactivity timeout exceeded; tore down stalled session",
                        );
                        self.emit_failed(
                            &event_tx,
                            &launch,
                            AgentError::Transient {
                                message: "inactivity timeout exceeded (stall)".to_owned(),
                            },
                            receipt,
                        ).await;
                        return;
                    }

                    maybe_ev = session.next_event() => {
                        let Some(ev) = maybe_ev else {
                            if !self.close_provider_session(session, &event_tx, &launch, &record.worktree_path).await {
                                return;
                            }
                            let receipt = publish_agent_receipt(
                                &receipt_path,
                                &task_id,
                                generation,
                                &record.worktree_path,
                                "session closed unexpectedly",
                            );
                            drop(agent_lock);
                            self.run_after_run_best_effort(&workflow, &manager, &record, &launch)
                                .await;
                            self.emit_failed(
                                &event_tx,
                                &launch,
                                AgentError::Transient {
                                    message: "provider session ended before turn completion".to_owned(),
                                },
                                receipt,
                            ).await;
                            return;
                        };

                        last_activity = tokio::time::Instant::now();

                        match ev {
                            SessionEvent::ThreadStarted { .. } | SessionEvent::TurnStarted { .. } => {}
                            SessionEvent::OutputDelta { text } => {
                                // Coalesce progress on a non-blocking bounded channel so flooding
                                // can NEVER delay cancellation or fill logs.
                                let _ = progress_tx.try_send(ProgressEvent {
                                    tracker_id: tracker_id.clone(),
                                    task_id: task_id.clone(),
                                    generation,
                                    timestamp: Utc::now(),
                                    message: redact_and_bound(&text, 256),
                                });
                                if last_progress_log.elapsed() >= Duration::from_secs(2) {
                                    last_progress_log = Instant::now();
                                    self.logger.write_event(
                                        Some(task_id.as_str()),
                                        Some(generation),
                                        Some(&session_id),
                                        Some(&turn_id),
                                        "debug",
                                        "progress",
                                        &format!("agent output active (coalesced={suppressed_progress_events})"),
                                    );
                                    suppressed_progress_events = 0;
                                } else {
                                    suppressed_progress_events = suppressed_progress_events.saturating_add(1);
                                }
                            }
                            SessionEvent::ToolActivity { tool, detail } => {
                                let _ = progress_tx.try_send(ProgressEvent {
                                    tracker_id: tracker_id.clone(),
                                    task_id: task_id.clone(),
                                    generation,
                                    timestamp: Utc::now(),
                                    message: redact_and_bound(&format!("{tool}: {detail}"), 256),
                                });
                            }
                            SessionEvent::UsageUpdated { thread_id, snapshot } => {
                                let _ = event_tx
                                    .send(WorkerEventEnvelope {
                                        tracker_id: tracker_id.clone(),
                                        task_id: task_id.clone(),
                                        generation,
                                        event: WorkerEvent::UsageUpdated {
                                            thread_id: thread_id.clone(),
                                            snapshot,
                                        },
                                    })
                                    .await;
                                if let Some((limit, known_total)) = effective_token_budget.as_mut()
                                    && snapshot.has_known_counts()
                                {
                                    let rep_in = snapshot.input_tokens.unwrap_or(0);
                                    let rep_out = snapshot.output_tokens.unwrap_or(0);
                                    let rep_total = snapshot
                                        .total_tokens
                                        .unwrap_or_else(|| rep_in.saturating_add(rep_out));
                                    let hw = local_thread_hw.entry(thread_id).or_insert(0);
                                    let delta = rep_total.saturating_sub(*hw);
                                    *hw = (*hw).saturating_add(delta);
                                    *known_total = (*known_total).saturating_add(delta);
                                    if *known_total > *limit {
                                        let _ = tokio::time::timeout(
                                            INTERRUPT_TIMEOUT,
                                            session.interrupt(),
                                        )
                                        .await;
                                        if !self
                                            .close_provider_session(session, &event_tx, &launch, &record.worktree_path)
                                            .await
                                        {
                                            return;
                                        }
                                        let reason = format!(
                                            "advisory token budget exhausted ({}/{} tokens)",
                                            *known_total, *limit
                                        );
                                        let receipt = publish_agent_receipt(
                                            &receipt_path,
                                            &task_id,
                                            generation,
                                            &record.worktree_path,
                                            &reason,
                                        );
                                        drop(agent_lock);
                                        self.run_after_run_best_effort(
                                            &workflow, &manager, &record, &launch,
                                        )
                                        .await;
                                        self.emit_budget_exhausted(
                                            &event_tx, &launch, reason, receipt,
                                        )
                                        .await;
                                        return;
                                    }
                                }
                            }
                            SessionEvent::RateLimitUpdated {
                                reset_at,
                                detail,
                                active,
                                limits,
                            } => {
                                let _ = event_tx
                                    .send(WorkerEventEnvelope {
                                        tracker_id: tracker_id.clone(),
                                        task_id: task_id.clone(),
                                        generation,
                                        event: WorkerEvent::RateLimitUpdated {
                                            reset_at,
                                            detail: redact_and_bound(&detail, 512),
                                            active,
                                            limits,
                                        },
                                    })
                                    .await;
                            }
                            SessionEvent::InputRequested { detail, .. } => {
                                let clean = redact_and_bound(&detail, 512);
                                if !self.close_provider_session(session, &event_tx, &launch, &record.worktree_path).await {
                                    return;
                                }
                                let receipt = publish_agent_receipt(
                                    &receipt_path,
                                    &task_id,
                                    generation,
                                    &record.worktree_path,
                                    "provider requested operator input",
                                );
                                drop(agent_lock);
                                self.run_after_run_best_effort(&workflow, &manager, &record, &launch)
                                    .await;
                                let _ = event_tx
                                    .send(WorkerEventEnvelope {
                                        tracker_id: tracker_id.clone(),
                                        task_id: task_id.clone(),
                                        generation,
                                        event: WorkerEvent::InputRequired {
                                            summary: "ambiguous requirement requires human input"
                                                .to_owned(),
                                            detail: Some(clean),
                                            teardown_receipt: receipt,
                                        },
                                    })
                                    .await;
                                return;
                            }
                            SessionEvent::ApprovalRequested { request_id, detail, fingerprint } => {
                                let clean = redact_and_bound(&detail, 512);
                                // Auto mode never approves or pauses: the native decline keeps the
                                // agent inside its provider sandbox. Other modes ask a human.
                                if current_mode == ExecutionMode::Auto {
                                    match session.decline_approval(request_id).await {
                                        Ok(()) => {
                                            self.logger.write_event(
                                                Some(task_id.as_str()),
                                                Some(generation),
                                                Some(&session_id),
                                                Some(&turn_id),
                                                "info",
                                                "approval_declined",
                                                &format!("auto mode declined native approval request: {clean}"),
                                            );
                                            continue;
                                        }
                                        Err(error) => self.logger.write_event(
                                            Some(task_id.as_str()),
                                            Some(generation),
                                            Some(&session_id),
                                            Some(&turn_id),
                                            "warn",
                                            "approval_decline_unsupported",
                                            &redact_and_bound(error.message(), 256),
                                        ),
                                    }
                                }
                                self.logger.write_event(
                                    Some(task_id.as_str()),
                                    Some(generation),
                                    Some(&session_id),
                                    Some(&turn_id),
                                    "warn",
                                    "operator_block",
                                    "provider requested operator approval",
                                );
                                if !self.close_provider_session(session, &event_tx, &launch, &record.worktree_path).await {
                                    return;
                                }
                                let receipt = publish_agent_receipt(
                                    &receipt_path,
                                    &task_id,
                                    generation,
                                    &record.worktree_path,
                                    "provider requested operator approval",
                                );
                                drop(agent_lock);
                                self.run_after_run_best_effort(&workflow, &manager, &record, &launch)
                                    .await;
                                let _ = event_tx
                                    .send(WorkerEventEnvelope {
                                        tracker_id: tracker_id.clone(),
                                        task_id: task_id.clone(),
                                        generation,
                                        event: WorkerEvent::ApprovalRequired {
                                            action: ConsequentialAction::Command,
                                            summary: "approval requested for consequential action"
                                                .to_owned(),
                                            detail: Some(clean),
                                            plan: fingerprint.map(|hash| format!("Native approval fingerprint: {hash}")),
                                            teardown_receipt: receipt,
                                        },
                                    })
                                    .await;
                                return;
                            }
                            SessionEvent::TransportFailed { error } => {
                                if !self.close_provider_session(session, &event_tx, &launch, &record.worktree_path).await {
                                    return;
                                }
                                let receipt = publish_agent_receipt(
                                    &receipt_path,
                                    &task_id,
                                    generation,
                                    &record.worktree_path,
                                    "transport failed",
                                );
                                drop(agent_lock);
                                self.run_after_run_best_effort(&workflow, &manager, &record, &launch)
                                    .await;
                                self.emit_failed(&event_tx, &launch, redact_agent_error(error), receipt).await;
                                return;
                            }
                            SessionEvent::TurnCompleted { turn_id: cid, outcome, .. } => {
                                match outcome {
                                    TurnOutcome::Completed { mut final_result } => {
                                        final_result.summary = redact_and_bound(&final_result.summary, 1024);
                                        self.logger.write_event(
                                            Some(task_id.as_str()),
                                            Some(generation),
                                            Some(&session_id),
                                            Some(&cid),
                                            "info",
                                            "turn_completed",
                                            &format!(
                                                "turn `{cid}` completed ({:?}): {}",
                                                final_result.status, final_result.summary
                                            ),
                                        );
                                        let _ = event_tx
                                            .send(WorkerEventEnvelope {
                                                tracker_id: tracker_id.clone(),
                                                task_id: task_id.clone(),
                                                generation,
                                                event: WorkerEvent::TurnCompleted {
                                                    turn_id: cid,
                                                    outcome: TurnOutcome::Completed {
                                                        final_result: final_result.clone(),
                                                    },
                                                },
                                            })
                                            .await;

                                        // Phase 3D: Learn mode stages (codebase-grounded explanation + hints before solution,
                                        // then read-only review + shared verification leaving human attempt intact).
                                        if current_mode == ExecutionMode::Learn {
                                            if !self.close_provider_session(session, &event_tx, &launch, &record.worktree_path).await {
                                                return;
                                            }
                                            let post_turn_digest = manager
                                                .inspect_worktree(&record)
                                                .ok()
                                                .map(|i| i.content_digest);
                                            if is_read_only_stage
                                                && (pre_session_digest.is_none()
                                                    || pre_session_digest != post_turn_digest)
                                            {
                                                let _ = publish_agent_receipt(
                                                    &receipt_path,
                                                    &task_id,
                                                    generation,
                                                    &record.worktree_path,
                                                    "read-only stage violated: worktree modified without authorization",
                                                );
                                                drop(agent_lock);
                                                self.run_after_run_best_effort(
                                                    &workflow, &manager, &record, &launch,
                                                )
                                                .await;
                                                self.emit_blocked(
                                                    &event_tx,
                                                    &launch,
                                                    "read-only stage violated: worktree was modified without authorization"
                                                        .to_owned(),
                                                    false,
                                                )
                                                .await;
                                                return;
                                            }
                                            let receipt = publish_agent_receipt(
                                                &receipt_path,
                                                &task_id,
                                                generation,
                                                &record.worktree_path,
                                                "learn stage complete",
                                            );
                                            drop(agent_lock);
                                            if learn_stage == LearnStage::Reviewing {
                                                let remaining_ms = launch
                                                    .remaining_task_timeout
                                                    .saturating_sub(started_at.elapsed())
                                                    .as_millis()
                                                    as u64;
                                                if remaining_ms == 0 {
                                                    self.run_after_run_best_effort(
                                                        &workflow, &manager, &record, &launch,
                                                    )
                                                    .await;
                                                    self.emit_budget_exhausted(
                                                        &event_tx,
                                                        &launch,
                                                        "task execution time allowance exhausted before learn verification"
                                                            .to_owned(),
                                                        receipt,
                                                    )
                                                    .await;
                                                    return;
                                                }

                                                let commands_digest =
                                                    workflow.config.verification.commands_digest();
                                                let pre_inspection =
                                                    manager.inspect_worktree(&record).ok();
                                                let reused = pre_inspection.as_ref().and_then(
                                                    |ins| {
                                                        find_reusable_passing_evidence(
                                                            &self.evidence_dir,
                                                            task_id.as_str(),
                                                            &ins.content_digest,
                                                            &commands_digest,
                                                        )
                                                    },
                                                );
                                                let (verify_outcome, reused_from_generation) =
                                                    if let Some(prior) = reused {
                                                        let origin_gen = prior.origin_generation();
                                                        self.logger.write_event(
                                                            Some(task_id.as_str()),
                                                            Some(generation),
                                                            Some(&session_id),
                                                            None,
                                                            "info",
                                                            "verification_reused",
                                                            &format!(
                                                                "learn review reused passing verification evidence from generation {origin_gen} ({} commands); digest={} commands_digest={commands_digest}",
                                                                prior.verification_results.len(),
                                                                prior.worktree_content_digest
                                                            ),
                                                        );
                                                        (
                                                            VerificationRunOutcome::Completed {
                                                                results: prior.verification_results,
                                                            },
                                                            Some(origin_gen),
                                                        )
                                                    } else {
                                                        (
                                                            run_verification_suite(
                                                                &self.supervisor_bin,
                                                                &self.locks_dir,
                                                                &self.receipts_dir,
                                                                &task_id,
                                                                generation,
                                                                &record.worktree_path,
                                                                &workflow.config.verification.commands,
                                                                workflow
                                                                    .config
                                                                    .verification
                                                                    .timeout_seconds,
                                                                Some(remaining_ms),
                                                                Some(&mut cmd_rx),
                                                            )
                                                            .await,
                                                            None,
                                                        )
                                                    };

                                                match verify_outcome {
                                                    VerificationRunOutcome::Stopped {
                                                        was_canceled,
                                                        was_shutdown,
                                                        receipt: verify_receipt,
                                                    } => {
                                                        self.run_after_run_best_effort(
                                                            &workflow, &manager, &record, &launch,
                                                        )
                                                        .await;
                                                        self.emit_teardown(
                                                            &event_tx,
                                                            &launch,
                                                            verify_receipt.or(receipt),
                                                            was_canceled,
                                                            was_shutdown,
                                                        )
                                                        .await;
                                                    }
                                                    VerificationRunOutcome::Error(reason) => {
                                                        self.run_after_run_best_effort(
                                                            &workflow, &manager, &record, &launch,
                                                        )
                                                        .await;
                                                        self.emit_blocked(
                                                            &event_tx, &launch, reason, true,
                                                        )
                                                        .await;
                                                    }
                                                    VerificationRunOutcome::Completed {
                                                        results,
                                                    } => {
                                                        let all_passed =
                                                            results.iter().all(|r| r.passed);
                                                        let inspection = match manager
                                                            .inspect_for_review(&record, all_passed && launch.task.chain.is_some())
                                                        {
                                                            Ok(ins) => ins,
                                                            Err(err) => {
                                                                self.run_after_run_best_effort(
                                                                    &workflow, &manager, &record,
                                                                    &launch,
                                                                )
                                                                .await;
                                                                self.emit_blocked(
                                                                    &event_tx,
                                                                    &launch,
                                                                    format!(
                                                                        "worktree inspection failed after learn verification: {err}"
                                                                    ),
                                                                    false,
                                                                )
                                                                .await;
                                                                return;
                                                            }
                                                        };

                                                        let review_record =
                                                            ReviewRecord::from_inspection(
                                                                task_id.as_str().to_owned(),
                                                                launch.task.identifier.clone(),
                                                                generation,
                                                                all_passed,
                                                                "learn_review",
                                                                record.worktree_path.clone(),
                                                                &inspection,
                                                                results.clone(),
                                                                Some(&final_result.summary),
                                                            )
                                                            .with_verification_metadata(
                                                                commands_digest,
                                                                reused_from_generation,
                                                            );
                                                        let evidence_path = review_record
                                                            .write_durable(&self.evidence_dir)
                                                            .ok();

                                                        self.run_after_run_best_effort(
                                                            &workflow, &manager, &record, &launch,
                                                        )
                                                        .await;

                                                        if all_passed {
                                                            self.logger.write_event(
                                                                Some(task_id.as_str()),
                                                                Some(generation),
                                                                Some(&session_id),
                                                                None,
                                                                "info",
                                                                "verification_passed",
                                                                &format!(
                                                                    "learn review verification passed ({} commands); digest={}",
                                                                    results.len(),
                                                                    inspection.content_digest
                                                                ),
                                                            );
                                                            let learning_summary = format!(
                                                                "Learning summary for {}: reviewed human implementation attempt and passed verification ({} command(s); human attempt preserved intact: true)",
                                                                launch.task.identifier,
                                                                results.len()
                                                            );
                                                            let _ = event_tx
                                                                .send(WorkerEventEnvelope {
                                                                    tracker_id: tracker_id.clone(),
                                                                    task_id: task_id.clone(),
                                                                    generation,
                                                                    event: WorkerEvent::LearnReviewReady {
                                                                        review_feedback: final_result
                                                                            .summary,
                                                                        learning_summary,
                                                                        human_attempt_preserved: true,
                                                                        worktree_content_digest:
                                                                            inspection.content_digest,
                                                                        evidence_path,
                                                                        teardown_receipt: receipt,
                                                                    },
                                                                })
                                                                .await;
                                                        } else {
                                                            let failed = results
                                                                .iter()
                                                                .find(|r| !r.passed)
                                                                .expect("at least one failed command");
                                                            let feedback =
                                                                format_verification_feedback(
                                                                    failed,
                                                                );
                                                            self.logger.write_event(
                                                                Some(task_id.as_str()),
                                                                Some(generation),
                                                                Some(&session_id),
                                                                None,
                                                                "warn",
                                                                "verification_failed",
                                                                &format!(
                                                                    "learn verification command {:?} failed (exit={:?}, timed_out={})",
                                                                    failed.argv,
                                                                    failed.exit_status,
                                                                    failed.timed_out
                                                                ),
                                                            );
                                                            let _ = event_tx
                                                                .send(WorkerEventEnvelope {
                                                                    tracker_id: tracker_id.clone(),
                                                                    task_id: task_id.clone(),
                                                                    generation,
                                                                    event: WorkerEvent::VerificationFailed {
                                                                        command: failed
                                                                            .argv
                                                                            .clone(),
                                                                        exit_status: failed
                                                                            .exit_status,
                                                                        feedback,
                                                                    },
                                                                })
                                                                .await;
                                                        }
                                                    }
                                                }
                                            } else {
                                                self.run_after_run_best_effort(
                                                    &workflow, &manager, &record, &launch,
                                                )
                                                .await;
                                                let grounded_files =
                                                    collect_grounded_files(&record.worktree_path);
                                                let hints = build_progressive_hints(
                                                    &launch.task,
                                                    &grounded_files,
                                                );
                                                let _ = event_tx
                                                    .send(WorkerEventEnvelope {
                                                        tracker_id: tracker_id.clone(),
                                                        task_id: task_id.clone(),
                                                        generation,
                                                        event: WorkerEvent::LearnExplanationReady {
                                                            explanation: final_result.summary,
                                                            grounded_files,
                                                            hints,
                                                            teardown_receipt: receipt,
                                                        },
                                                    })
                                                    .await;
                                            }
                                            return;
                                        }

                                        // Phase 3B / 3A safe-checkpoint enforcement: in Supervised mode (including
                                        // when tightened mid-run), pause before consequential edit/verification unless
                                        // an exact, non-obsolete ApprovalGrant for this revision exists.
                                        if current_mode == ExecutionMode::Supervised
                                            && workflow
                                                .config
                                                .interaction
                                                .requires_approval_for(ConsequentialAction::Edit)
                                        {
                                            let has_valid_grant = !pending_mode_tightened
                                                && launch.approval_grant.as_ref().is_some_and(|g| {
                                                    g.approved_at_revision == launch.journal_revision
                                                        && g.action == ConsequentialAction::Edit
                                                });
                                            if !has_valid_grant {
                                                if !self.close_provider_session(session, &event_tx, &launch, &record.worktree_path).await {
                                                    return;
                                                }
                                                let post_turn_digest = manager
                                                    .inspect_worktree(&record)
                                                    .ok()
                                                    .map(|i| i.content_digest);
                                                if is_read_only_stage
                                                    && (pre_session_digest.is_none()
                                                        || pre_session_digest != post_turn_digest)
                                                {
                                                    let _ = publish_agent_receipt(
                                                        &receipt_path,
                                                        &task_id,
                                                        generation,
                                                        &record.worktree_path,
                                                        "read-only stage violated: worktree modified without authorization",
                                                    );
                                                    drop(agent_lock);
                                                    self.run_after_run_best_effort(
                                                        &workflow, &manager, &record, &launch,
                                                    )
                                                    .await;
                                                    self.emit_blocked(
                                                        &event_tx,
                                                        &launch,
                                                        "read-only stage violated: worktree was modified without authorization"
                                                            .to_owned(),
                                                        false,
                                                    )
                                                    .await;
                                                    return;
                                                }
                                                let receipt = publish_agent_receipt(
                                                    &receipt_path,
                                                    &task_id,
                                                    generation,
                                                    &record.worktree_path,
                                                    "paused for supervised plan approval",
                                                );
                                                drop(agent_lock);
                                                self.run_after_run_best_effort(
                                                    &workflow, &manager, &record, &launch,
                                                )
                                                .await;
                                                let _ = event_tx
                                                    .send(WorkerEventEnvelope {
                                                        tracker_id: tracker_id.clone(),
                                                        task_id: task_id.clone(),
                                                        generation,
                                                        event: WorkerEvent::ApprovalRequired {
                                                            action: ConsequentialAction::Edit,
                                                            summary: "Approve plan before applying edits"
                                                                .to_owned(),
                                                            detail: Some(final_result.summary.clone()),
                                                            plan: Some(final_result.summary),
                                                            teardown_receipt: receipt,
                                                        },
                                                    })
                                                    .await;
                                                return;
                                            }
                                        }

                                        match final_result.status {
                                            FinalResultStatus::Blocked => {
                                                if !self.close_provider_session(session, &event_tx, &launch, &record.worktree_path).await {
                                                    return;
                                                }
                                                let _ = publish_agent_receipt(
                                                    &receipt_path,
                                                    &task_id,
                                                    generation,
                                                    &record.worktree_path,
                                                    "agent reported blocked",
                                                );
                                                drop(agent_lock);
                                                self.run_after_run_best_effort(&workflow, &manager, &record, &launch)
                                                    .await;
                                                return;
                                            }
                                            FinalResultStatus::ReadyForReview => {
                                                ready_summary = final_result.summary;
                                                break 'turn_loop;
                                            }
                                            FinalResultStatus::Continue => {
                                                // SPEC: If both session limit and task allowance expire together,
                                                // the task allowance wins!
                                                if remaining_task_turns == 0 {
                                                    if !self.close_provider_session(session, &event_tx, &launch, &record.worktree_path).await {
                                                        return;
                                                    }
                                                    let reason = format!(
                                                        "task turn allowance exhausted ({} turns)",
                                                        workflow.config.agent.max_task_turns
                                                    );
                                                    let receipt = publish_agent_receipt(
                                                        &receipt_path,
                                                        &task_id,
                                                        generation,
                                                        &record.worktree_path,
                                                        &reason,
                                                    );
                                                    drop(agent_lock);
                                                    self.run_after_run_best_effort(&workflow, &manager, &record, &launch)
                                                        .await;
                                                    self.emit_budget_exhausted(&event_tx, &launch, reason, receipt).await;
                                                    return;
                                                }

                                                // Session turn limit reached while task allowance remains:
                                                // clean teardown -> 1s RetryWait continuation recheck (0 failure retries).
                                                if session_turns_used >= launch.session_max_turns {
                                                    if !self.close_provider_session(session, &event_tx, &launch, &record.worktree_path).await {
                                                        return;
                                                    }
                                                    let _ = publish_agent_receipt(
                                                        &receipt_path,
                                                        &task_id,
                                                        generation,
                                                        &record.worktree_path,
                                                        "session turn limit reached; scheduling 1s recheck",
                                                    );
                                                    drop(agent_lock);
                                                    self.run_after_run_best_effort(&workflow, &manager, &record, &launch)
                                                        .await;
                                                    let _ = event_tx
                                                        .send(WorkerEventEnvelope {
                                                            tracker_id: tracker_id.clone(),
                                                            task_id: task_id.clone(),
                                                            generation,
                                                            event: WorkerEvent::SessionRecheckRequested {
                                                                summary: final_result.summary,
                                                            },
                                                        })
                                                        .await;
                                                    return;
                                                }

                                                // Same-session continuation: recheck task eligibility via tracker.
                                                if let Ok(refreshed) = self.tracker.by_ids(std::slice::from_ref(&task_id)).await {
                                                    let still_eligible = refreshed.first().is_some_and(|t| {
                                                        t.state.is_active()
                                                            && t.dispatchability.is_eligible()
                                                    });
                                                    if !still_eligible {
                                                        if !self.close_provider_session(session, &event_tx, &launch, &record.worktree_path).await {
                                                            return;
                                                        }
                                                        let receipt = publish_agent_receipt(
                                                            &receipt_path,
                                                            &task_id,
                                                            generation,
                                                            &record.worktree_path,
                                                            "task no longer eligible for continuation",
                                                        );
                                                        drop(agent_lock);
                                                        self.run_after_run_best_effort(&workflow, &manager, &record, &launch)
                                                            .await;
                                                        self.emit_teardown(&event_tx, &launch, receipt, false, false).await;
                                                        return;
                                                    }
                                                }

                                                next_turn_input = TurnInput::Continuation {
                                                    guidance: format!(
                                                        "Continue task {} (session turn {}/{}). Prior summary: {}",
                                                        launch.task.identifier,
                                                        session_turns_used + 1,
                                                        launch.session_max_turns,
                                                        redact_and_bound(&final_result.summary, 512)
                                                    ),
                                                };
                                                break;
                                            }
                                        }
                                    }
                                    TurnOutcome::Failed { error } => {
                                        if !self.close_provider_session(session, &event_tx, &launch, &record.worktree_path).await {
                                            return;
                                        }
                                        let receipt = publish_agent_receipt(
                                            &receipt_path,
                                            &task_id,
                                            generation,
                                            &record.worktree_path,
                                            "turn failed",
                                        );
                                        drop(agent_lock);
                                        self.run_after_run_best_effort(&workflow, &manager, &record, &launch)
                                            .await;
                                        self.emit_failed(&event_tx, &launch, redact_agent_error(error), receipt).await;
                                        return;
                                    }
                                    TurnOutcome::Interrupted { reason } => {
                                        if !self.close_provider_session(session, &event_tx, &launch, &record.worktree_path).await {
                                            return;
                                        }
                                        let receipt = publish_agent_receipt(
                                            &receipt_path,
                                            &task_id,
                                            generation,
                                            &record.worktree_path,
                                            &reason,
                                        );
                                        drop(agent_lock);
                                        self.run_after_run_best_effort(&workflow, &manager, &record, &launch)
                                            .await;
                                        self.emit_teardown(&event_tx, &launch, receipt, false, false).await;
                                        return;
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        // 6. ReadyForReview: close agent session, confirm process stopped, release agent lock,
        // run `after_run` hook best-effort (per §9.4), then enter `Verifying` and run configured
        // verification commands under `symphony __worker-supervisor`.
        if !self
            .close_provider_session(session, &event_tx, &launch, &record.worktree_path)
            .await
        {
            return;
        }
        let agent_receipt = publish_agent_receipt(
            &receipt_path,
            &task_id,
            generation,
            &record.worktree_path,
            "agent ready_for_review teardown complete",
        );
        drop(agent_lock);

        self.run_after_run_best_effort(&workflow, &manager, &record, &launch)
            .await;

        // Check if cancellation arrived right before verification.
        if let Ok(cmd) = cmd_rx.try_recv() {
            let (was_canceled, was_shutdown) = classify_stop_cmd(Some(cmd));
            self.emit_teardown(
                &event_tx,
                &launch,
                agent_receipt,
                was_canceled,
                was_shutdown,
            )
            .await;
            return;
        }

        let _ = event_tx
            .send(WorkerEventEnvelope {
                tracker_id: tracker_id.clone(),
                task_id: task_id.clone(),
                generation,
                event: WorkerEvent::ReadyForVerification {
                    summary: ready_summary.clone(),
                    teardown_receipt: agent_receipt,
                },
            })
            .await;

        let remaining_ms = launch
            .remaining_task_timeout
            .saturating_sub(started_at.elapsed())
            .as_millis() as u64;
        if remaining_ms == 0 {
            self.emit_budget_exhausted(
                &event_tx,
                &launch,
                "task execution time allowance exhausted before verification".to_owned(),
                None,
            )
            .await;
            return;
        }

        let commands_digest = workflow.config.verification.commands_digest();
        let pre_inspection = manager.inspect_worktree(&record).ok();
        let reused = pre_inspection.as_ref().and_then(|ins| {
            find_reusable_passing_evidence(
                &self.evidence_dir,
                task_id.as_str(),
                &ins.content_digest,
                &commands_digest,
            )
        });
        let (verify_outcome, reused_from_generation) = if let Some(prior) = reused {
            let origin_gen = prior.origin_generation();
            self.logger.write_event(
                Some(task_id.as_str()),
                Some(generation),
                Some(&session_id),
                None,
                "info",
                "verification_reused",
                &format!(
                    "reused passing verification evidence from generation {origin_gen} ({} commands); digest={} commands_digest={commands_digest}",
                    prior.verification_results.len(),
                    prior.worktree_content_digest
                ),
            );
            (
                VerificationRunOutcome::Completed {
                    results: prior.verification_results,
                },
                Some(origin_gen),
            )
        } else {
            (
                run_verification_suite(
                    &self.supervisor_bin,
                    &self.locks_dir,
                    &self.receipts_dir,
                    &task_id,
                    generation,
                    &record.worktree_path,
                    &workflow.config.verification.commands,
                    workflow.config.verification.timeout_seconds,
                    Some(remaining_ms),
                    Some(&mut cmd_rx),
                )
                .await,
                None,
            )
        };

        match verify_outcome {
            VerificationRunOutcome::Stopped {
                was_canceled,
                was_shutdown,
                receipt,
            } => {
                self.emit_teardown(&event_tx, &launch, receipt, was_canceled, was_shutdown)
                    .await;
            }
            VerificationRunOutcome::Completed { results } => {
                let all_passed = results.iter().all(|r| r.passed);
                let inspection = match manager
                    .inspect_for_review(&record, all_passed && launch.task.chain.is_some())
                {
                    Ok(ins) => ins,
                    Err(err) => {
                        self.emit_blocked(
                            &event_tx,
                            &launch,
                            format!("worktree inspection failed after verification: {err}"),
                            false,
                        )
                        .await;
                        return;
                    }
                };

                let review_record = ReviewRecord::from_inspection(
                    task_id.as_str().to_owned(),
                    launch.task.identifier.clone(),
                    generation,
                    all_passed,
                    "autonomous",
                    record.worktree_path.clone(),
                    &inspection,
                    results.clone(),
                    Some(&ready_summary),
                )
                .with_verification_metadata(commands_digest, reused_from_generation);
                let evidence_path = review_record.write_durable(&self.evidence_dir).ok();

                if all_passed && launch.task.chain.is_some() {
                    if evidence_path.is_none() {
                        self.emit_blocked(
                            &event_tx,
                            &launch,
                            "could not persist plan verification evidence".to_owned(),
                            false,
                        )
                        .await;
                        return;
                    }
                    if launch.task.chain.is_some_and(|p| p.has_successor())
                        && let Err(err) = record.verify_digest(&inspection.content_digest)
                    {
                        self.emit_blocked(&event_tx, &launch, err.to_string(), false)
                            .await;
                        return;
                    }
                }
                if all_passed {
                    self.logger.write_event(
                        Some(task_id.as_str()),
                        Some(generation),
                        Some(&session_id),
                        None,
                        "info",
                        "verification_passed",
                        &format!(
                            "verification passed ({} commands); digest={}",
                            results.len(),
                            inspection.content_digest
                        ),
                    );
                    let _ = event_tx
                        .send(WorkerEventEnvelope {
                            tracker_id,
                            task_id,
                            generation,
                            event: WorkerEvent::VerificationPassed {
                                worktree_content_digest: inspection.content_digest,
                                evidence_path,
                                summary: ready_summary,
                            },
                        })
                        .await;
                } else {
                    let failed = results
                        .iter()
                        .find(|r| !r.passed)
                        .expect("at least one failed command");
                    let feedback = format_verification_feedback(failed);
                    self.logger.write_event(
                        Some(task_id.as_str()),
                        Some(generation),
                        Some(&session_id),
                        None,
                        "warn",
                        "verification_failed",
                        &format!(
                            "verification command {:?} failed (exit={:?}, timed_out={})",
                            failed.argv, failed.exit_status, failed.timed_out
                        ),
                    );
                    let _ = event_tx
                        .send(WorkerEventEnvelope {
                            tracker_id,
                            task_id,
                            generation,
                            event: WorkerEvent::VerificationFailed {
                                command: failed.argv.clone(),
                                exit_status: failed.exit_status,
                                feedback,
                            },
                        })
                        .await;
                }
            }
            VerificationRunOutcome::Error(reason) => {
                self.emit_blocked(&event_tx, &launch, reason, true).await;
            }
        }
    }

    /// Loads the accepted checkpoint evidence of every same-plan dependency, in plan order.
    /// Each must be Done with a passing, clean, current-generation checkpoint.
    async fn accepted_plan_dependencies(&self, launch: &WorkerLaunch) -> Result<Vec<ReviewRecord>> {
        let dep_ids = self
            .tracker
            .plan_dependencies(&launch.task_id)
            .await
            .context("failed to resolve plan_split dependencies")?;
        let mut accepted = Vec::with_capacity(dep_ids.len());
        for dep_id in dep_ids {
            anyhow::ensure!(
                launch.task.dependencies.iter().any(|dep| dep.id == dep_id),
                "plan_split dependency `{dep_id}` is not listed in task dependencies"
            );
            let rec = self
                .journal
                .get_task(&launch.tracker_id, &dep_id)
                .await?
                .with_context(|| format!("missing journal record for dependency `{dep_id}`"))?;
            let evidence = ReviewRecord::load(
                rec.evidence_path
                    .as_deref()
                    .with_context(|| format!("missing verification evidence for `{dep_id}`"))?,
            )?;
            anyhow::ensure!(
                rec.state == symphony_core::JournalState::Done
                    && evidence.passed
                    && evidence.task_id == dep_id.as_str()
                    && evidence.generation == rec.current_generation
                    && Some(evidence.worktree_content_digest.as_str())
                        == rec.verified_content_digest.as_deref()
                    && evidence.change_inventory.is_empty(),
                "dependency `{dep_id}` lacks an accepted clean checkpoint"
            );
            accepted.push(evidence);
        }
        // Fail closed: only a step the DAG planner marked as a root may start from the
        // workflow base. A linear step whose predecessor link is missing must not.
        if let Some(chain) = launch.task.chain
            && chain.index > 1
            && !chain.root
        {
            anyhow::ensure!(
                !accepted.is_empty(),
                "plan_split step {}/{} has no same-plan dependency and is not a plan root",
                chain.index,
                chain.count
            );
        }
        Ok(accepted)
    }

    /// Base commit for a plan step. No same-plan dependency (DAG root only): the workflow base. One: its
    /// accepted checkpoint SHA. Several: a controller-built merge of their checkpoints that
    /// fails closed on conflict. Accepted SHAs are pinned even if a branch later moves.
    async fn accepted_plan_base(
        &self,
        launch: &WorkerLaunch,
        manager: &WorktreeManager,
    ) -> Result<(Option<symphony_core::BaseRef>, &'static str)> {
        let accepted = self.accepted_plan_dependencies(launch).await?;
        let heads: Vec<String> = accepted.into_iter().map(|e| e.head_commit).collect();
        let (sha, kind) = match heads.as_slice() {
            [] => return Ok((None, "workflow_base")),
            [single] => (single.clone(), "dependency_checkpoint"),
            _ => (
                manager.merge_commits(
                    &heads,
                    &format!("Merge plan dependencies for {}", launch.task_id),
                )?,
                "merged_dependencies",
            ),
        };
        let base = symphony_core::BaseRef::parse(&sha)?;
        anyhow::ensure!(
            matches!(base, symphony_core::BaseRef::CommitSha(_)),
            "invalid checkpoint commit"
        );
        Ok((Some(base), kind))
    }

    /// Direct dependencies with their durable handoff summaries for the prompt. Missing or
    /// unreadable evidence yields no handoff instead of failing the attempt.
    async fn dependency_prompt_items(&self, launch: &WorkerLaunch) -> Vec<PromptDependency> {
        let mut items = Vec::with_capacity(launch.task.dependencies.len());
        for dep in &launch.task.dependencies {
            let handoff = match self.journal.get_task(&launch.tracker_id, &dep.id).await {
                Ok(Some(rec)) => rec
                    .evidence_path
                    .as_deref()
                    .and_then(|path| ReviewRecord::load(path).ok())
                    .filter(|evidence| {
                        evidence.passed && evidence.generation == rec.current_generation
                    })
                    .and_then(|evidence| evidence.handoff()),
                _ => None,
            };
            items.push(PromptDependency {
                id: dep.id.as_str().to_owned(),
                identifier: dep.identifier.clone(),
                title: dep.title.clone().unwrap_or_default(),
                handoff,
            });
        }
        items
    }

    async fn run_after_run_best_effort(
        &self,
        workflow: &Workflow,
        manager: &WorktreeManager,
        record: &WorktreeRecord,
        launch: &WorkerLaunch,
    ) {
        let Some(script) = HookKind::AfterRun.script(&workflow.config.hooks) else {
            return;
        };
        let hook_req = HookExecutionRequest::new(
            self.supervisor_bin.clone(),
            self.locks_dir.clone(),
            self.receipts_dir.clone(),
            launch.tracker_id.clone(),
            launch.task_id.clone(),
            Some(launch.generation),
            record.clone(),
            HookKind::AfterRun,
            script.to_owned(),
            workflow.config.hooks.timeout_ms,
            ProfileName::required(),
            workflow.digest.clone(),
        );
        match run_supervised_hook(manager, &self.journal, hook_req, None, Utc::now()).await {
            HookExecutionOutcome::Succeeded { duration_ms, .. } => {
                self.logger.write_event(
                    Some(launch.task_id.as_str()),
                    Some(launch.generation),
                    None,
                    None,
                    "info",
                    "hook_after_run_succeeded",
                    &format!("after_run hook succeeded in {duration_ms}ms"),
                );
            }
            HookExecutionOutcome::Failed { exit_status, .. } => {
                self.logger.write_event(
                    Some(launch.task_id.as_str()),
                    Some(launch.generation),
                    None,
                    None,
                    "warn",
                    "hook_after_run_failed",
                    &format!("after_run hook failed (exit={exit_status:?}); logged and ignored per policy"),
                );
            }
            HookExecutionOutcome::TimedOut { duration_ms, .. } => {
                self.logger.write_event(
                    Some(launch.task_id.as_str()),
                    Some(launch.generation),
                    None,
                    None,
                    "warn",
                    "hook_after_run_timed_out",
                    &format!("after_run hook timed out after {duration_ms}ms; logged and ignored per policy"),
                );
            }
            HookExecutionOutcome::Interrupted { reason, .. } => {
                self.logger.write_event(
                    Some(launch.task_id.as_str()),
                    Some(launch.generation),
                    None,
                    None,
                    "warn",
                    "hook_after_run_interrupted",
                    &format!("after_run hook interrupted: {reason}"),
                );
            }
            HookExecutionOutcome::LockContended { lock_path } => {
                self.logger.write_event(
                    Some(launch.task_id.as_str()),
                    Some(launch.generation),
                    None,
                    None,
                    "warn",
                    "hook_after_run_lock_contended",
                    &format!(
                        "after_run hook skipped due to lock contention at `{}`",
                        lock_path.display()
                    ),
                );
            }
            HookExecutionOutcome::Error(err) => {
                self.logger.write_event(
                    Some(launch.task_id.as_str()),
                    Some(launch.generation),
                    None,
                    None,
                    "warn",
                    "hook_after_run_error",
                    &format!("after_run hook error ({err}); logged and ignored per policy"),
                );
            }
        }
    }

    async fn effective_advisory_token_budget(
        &self,
        workflow: &symphony_core::WorkflowConfig,
        tracker_id: &symphony_core::TrackerId,
        task_id: &symphony_core::TaskId,
    ) -> Option<(u64, u64)> {
        let base = self
            .advisory_token_budget
            .or(workflow.agent.advisory_token_budget)?;
        let task = self
            .journal
            .get_task(tracker_id, task_id)
            .await
            .ok()
            .flatten();
        let extra = task.as_ref().map_or(0, |r| r.extra_tokens_allowance);
        let initial_known_total = task.as_ref().map_or(0, |r| r.usage.known_total_tokens);
        Some((base.saturating_add(extra), initial_known_total))
    }

    async fn close_provider_session(
        &self,
        session: Box<dyn Session>,
        event_tx: &mpsc::Sender<WorkerEventEnvelope>,
        launch: &WorkerLaunch,
        worktree_path: &Path,
    ) -> bool {
        let reason = match tokio::time::timeout(CLOSE_TIMEOUT, session.close()).await {
            Ok(Ok(())) => {
                remove_worktree_tmp(worktree_path);
                return true;
            }
            Ok(Err(error)) => format!("could not confirm provider teardown: {error}"),
            Err(_) => "provider teardown timed out".to_owned(),
        };
        self.emit_blocked(event_tx, launch, reason, true).await;
        false
    }

    async fn emit_blocked(
        &self,
        event_tx: &mpsc::Sender<WorkerEventEnvelope>,
        launch: &WorkerLaunch,
        reason: String,
        fenced: bool,
    ) {
        let clean = redact_and_bound(&reason, 1024);
        self.logger.write_event(
            Some(launch.task_id.as_str()),
            Some(launch.generation),
            None,
            None,
            "warn",
            "blocked",
            &clean,
        );
        let _ = event_tx
            .send(WorkerEventEnvelope {
                tracker_id: launch.tracker_id.clone(),
                task_id: launch.task_id.clone(),
                generation: launch.generation,
                event: WorkerEvent::Blocked {
                    reason: clean,
                    fenced,
                },
            })
            .await;
    }

    async fn emit_budget_exhausted(
        &self,
        event_tx: &mpsc::Sender<WorkerEventEnvelope>,
        launch: &WorkerLaunch,
        reason: String,
        teardown_receipt: Option<TeardownReceipt>,
    ) {
        let clean = redact_and_bound(&reason, 1024);
        self.logger.write_event(
            Some(launch.task_id.as_str()),
            Some(launch.generation),
            None,
            None,
            "warn",
            "budget_exhausted",
            &clean,
        );
        let _ = event_tx
            .send(WorkerEventEnvelope {
                tracker_id: launch.tracker_id.clone(),
                task_id: launch.task_id.clone(),
                generation: launch.generation,
                event: WorkerEvent::BudgetExhausted {
                    reason: clean,
                    teardown_receipt,
                },
            })
            .await;
    }

    async fn emit_failed(
        &self,
        event_tx: &mpsc::Sender<WorkerEventEnvelope>,
        launch: &WorkerLaunch,
        error: AgentError,
        teardown_receipt: Option<TeardownReceipt>,
    ) {
        let error = redact_agent_error(error);
        self.logger.write_event(
            Some(launch.task_id.as_str()),
            Some(launch.generation),
            None,
            None,
            "warn",
            "attempt_failed",
            &error.to_string(),
        );
        let _ = event_tx
            .send(WorkerEventEnvelope {
                tracker_id: launch.tracker_id.clone(),
                task_id: launch.task_id.clone(),
                generation: launch.generation,
                event: WorkerEvent::Failed {
                    error,
                    teardown_receipt,
                },
            })
            .await;
    }

    async fn emit_teardown(
        &self,
        event_tx: &mpsc::Sender<WorkerEventEnvelope>,
        launch: &WorkerLaunch,
        receipt: Option<TeardownReceipt>,
        was_canceled: bool,
        was_shutdown: bool,
    ) {
        let _ = event_tx
            .send(WorkerEventEnvelope {
                tracker_id: launch.tracker_id.clone(),
                task_id: launch.task_id.clone(),
                generation: launch.generation,
                event: WorkerEvent::TeardownComplete {
                    receipt,
                    was_canceled,
                    was_shutdown,
                },
            })
            .await;
    }
}

pub enum VerificationRunOutcome {
    Completed {
        results: Vec<VerificationCommandResult>,
    },
    Stopped {
        was_canceled: bool,
        was_shutdown: bool,
        receipt: Option<TeardownReceipt>,
    },
    Error(String),
}

/// Runs configured `verification.commands` argv arrays sequentially in `worktree_path`
/// under `symphony __worker-supervisor` (owned process group, execution lock, restricted env,
/// bounded output, timeout enforcement, and cooperative cancellation).
#[allow(clippy::too_many_arguments)]
pub async fn run_verification_suite(
    supervisor_bin: &Path,
    locks_dir: &Path,
    receipts_dir: &Path,
    task_id: &symphony_core::TaskId,
    generation: u64,
    worktree_path: &Path,
    commands: &[VerificationCommand],
    timeout_seconds: u64,
    remaining_task_ms: Option<u64>,
    mut cmd_rx: Option<&mut mpsc::Receiver<WorkerCommand>>,
) -> VerificationRunOutcome {
    let Ok(lock_path) = lock_path_for_task(locks_dir, task_id) else {
        return VerificationRunOutcome::Error("invalid task_id for verification lock".to_owned());
    };
    let mut results = Vec::with_capacity(commands.len());
    let suite_start = Instant::now();
    let per_cmd_timeout_ms = timeout_seconds.saturating_mul(1000).max(1);

    for (idx, cmd) in commands.iter().enumerate() {
        let Some(raw_program) = cmd.argv.first() else {
            return VerificationRunOutcome::Error("empty verification command argv".to_owned());
        };
        let program = resolve_verifier_program(raw_program);
        let args: Vec<String> = cmd.argv[1..].to_vec();

        let effective_timeout_ms = match remaining_task_ms {
            Some(rem) => {
                let left = rem.saturating_sub(suite_start.elapsed().as_millis() as u64);
                if left == 0 {
                    results.push(VerificationCommandResult {
                        argv: cmd.argv.clone(),
                        exit_status: None,
                        timed_out: true,
                        passed: false,
                        duration_ms: 0,
                        output:
                            "task execution time allowance exhausted before verification command"
                                .to_owned(),
                    });
                    break;
                }
                per_cmd_timeout_ms.min(left)
            }
            None => per_cmd_timeout_ms,
        };

        let verify_receipt_path = receipts_dir.join(format!(
            "{}-g{}-verify-{idx}.json",
            task_id.as_str(),
            generation
        ));
        let env = verification_env();
        let sup_spec = SupervisorLaunchSpec {
            task_id: task_id.clone(),
            generation,
            worktree_path: worktree_path.to_path_buf(),
            lock_path: lock_path.clone(),
            receipt_path: verify_receipt_path,
            program,
            args,
            env,
            clear_env: true,
            grace_period_ms: DEFAULT_TEARDOWN_GRACE_MS,
            timeout_ms: Some(effective_timeout_ms),
            pause_after_reap_before_receipt_ms: None,
        };

        let cmd_start = Instant::now();
        let mut supervisor = match SupervisorProcess::spawn(supervisor_bin, &sup_spec).await {
            Ok(s) => s,
            Err(err) => {
                return VerificationRunOutcome::Error(format!(
                    "failed to spawn verifier supervisor: {err}"
                ));
            }
        };

        let mut output_lines: Vec<String> = Vec::new();
        let mut exit_status: Option<i32> = None;
        let mut timed_out = false;
        let mut stop_requested: Option<(bool, bool)> = None;
        let mut final_receipt: Option<TeardownReceipt> = None;

        loop {
            let next_cmd = async {
                match cmd_rx.as_mut() {
                    Some(rx) if stop_requested.is_none() => rx.recv().await,
                    _ => std::future::pending().await,
                }
            };

            tokio::select! {
                biased;
                maybe_cmd = next_cmd => {
                    let (was_canceled, was_shutdown) = classify_stop_cmd(maybe_cmd);
                    stop_requested = Some((was_canceled, was_shutdown));
                    let reason = if was_canceled { "operator cancel during verification" } else { "service shutdown during verification" };
                    let _ = supervisor.send_cancel(reason).await;
                }
                ev = supervisor.next_event() => {
                    match ev {
                        Ok(Some(SupervisorEvent::ChildStdout { line })) => {
                            if output_lines.len() < MAX_VERIFIER_OUTPUT_LINES {
                                output_lines.push(line);
                            }
                        }
                        Ok(Some(SupervisorEvent::ChildStderr { line })) => {
                            if output_lines.len() < MAX_VERIFIER_OUTPUT_LINES {
                                output_lines.push(line);
                            }
                        }
                        Ok(Some(SupervisorEvent::ChildReaped { exit_status: es, signal, .. })) => {
                            exit_status = es;
                            if es.is_none() && signal.is_some() && stop_requested.is_none() {
                                timed_out = true;
                            }
                        }
                        Ok(Some(SupervisorEvent::TeardownComplete { receipt })) => {
                            if exit_status.is_none() {
                                exit_status = receipt.exit_status;
                            }
                            final_receipt = Some(receipt);
                            break;
                        }
                        Ok(Some(SupervisorEvent::LockContended { lock_path })) => {
                            let _ = supervisor.wait().await;
                            return VerificationRunOutcome::Error(format!(
                                "verification execution lock contended at `{}`",
                                lock_path.display()
                            ));
                        }
                        Ok(Some(SupervisorEvent::TeardownUnconfirmed { reason })) => {
                            let _ = supervisor.wait().await;
                            return VerificationRunOutcome::Error(reason);
                        }
                        Ok(Some(SupervisorEvent::Error { message })) => {
                            let _ = supervisor.wait().await;
                            output_lines.push(message);
                            break;
                        }
                        Ok(Some(_)) => {}
                        Ok(None) | Err(_) => break,
                    }
                }
            }
        }

        let _ = supervisor.wait().await;

        if let Some((was_canceled, was_shutdown)) = stop_requested {
            return VerificationRunOutcome::Stopped {
                was_canceled,
                was_shutdown,
                receipt: final_receipt,
            };
        }

        let duration_ms = cmd_start.elapsed().as_millis() as u64;
        if !timed_out && exit_status.is_none() && duration_ms >= effective_timeout_ms {
            timed_out = true;
        }
        let passed = !timed_out && exit_status == Some(0);
        let combined_output = redact_and_bound(&output_lines.join("\n"), MAX_COMMAND_OUTPUT_BYTES);

        results.push(VerificationCommandResult {
            argv: cmd.argv.clone(),
            exit_status,
            timed_out,
            passed,
            duration_ms,
            output: combined_output,
        });

        if !passed {
            break;
        }
    }

    VerificationRunOutcome::Completed { results }
}

pub fn format_verification_feedback(failed: &VerificationCommandResult) -> String {
    let status_desc = if failed.timed_out {
        "timed out".to_owned()
    } else {
        match failed.exit_status {
            Some(code) => format!("exit status {code}"),
            None => "terminated by signal".to_owned(),
        }
    };
    let raw = format!(
        "Verification command failed: {:?} ({status_desc})\nOutput:\n{}",
        failed.argv, failed.output
    );
    redact_and_bound(&raw, MAX_FEEDBACK_BYTES)
}

fn publish_agent_receipt(
    receipt_path: &Path,
    task_id: &symphony_core::TaskId,
    generation: u64,
    worktree_path: &Path,
    reason: &str,
) -> Option<TeardownReceipt> {
    let doc = TeardownReceiptDocument {
        schema_version: 1,
        task_id: task_id.clone(),
        generation,
        worktree_path: worktree_path.to_path_buf(),
        confirmed_at: Utc::now(),
        exit_status: Some(0),
        signal: None,
        child_reaped: true,
        group_disappeared: true,
        escalated_to_sigkill: false,
        termination_reason: redact_and_bound(reason, 256),
    };
    write_teardown_receipt_durable(receipt_path, &doc).ok()
}

fn remove_worktree_tmp(worktree_path: &Path) {
    let wt_tmp = worktree_path.join(".symphony-tmp");
    if fs::symlink_metadata(&wt_tmp)
        .is_ok_and(|meta| meta.is_dir() && !meta.file_type().is_symlink())
    {
        let _ = fs::remove_dir_all(&wt_tmp);
    }
}

const VERIFICATION_ENV_ALLOWLIST: &[&str] = &[
    "TMPDIR",
    "TEMP",
    "TMP",
    "USER",
    "LOGNAME",
    "RUSTUP_HOME",
    "CARGO_HOME",
    "RUSTUP_TOOLCHAIN",
    "GOPATH",
    "GOMODCACHE",
    "GOCACHE",
    "VIRTUAL_ENV",
];

fn verification_env() -> BTreeMap<String, String> {
    verification_env_from(|key| env::var_os(key))
}

fn verification_env_from(get: impl Fn(&str) -> Option<OsString>) -> BTreeMap<String, String> {
    let non_empty = |key: &str| get(key).filter(|val| !val.is_empty());
    let home = non_empty("HOME").map(PathBuf::from);
    let mut env = trusted_minimal_env(home.as_deref(), None);
    if let Some(path) = non_empty("PATH").and_then(|val| val.into_string().ok()) {
        env.insert("PATH".to_owned(), path);
    }
    for &key in VERIFICATION_ENV_ALLOWLIST {
        if let Some(val) = non_empty(key).and_then(|val| val.into_string().ok()) {
            env.insert(key.to_owned(), val);
        }
    }
    env
}

fn resolve_verifier_program(program: &str) -> PathBuf {
    resolve_verifier_program_in(program, env::var_os("PATH").as_deref())
}

fn resolve_verifier_program_in(program: &str, path_var: Option<&OsStr>) -> PathBuf {
    let path = Path::new(program);
    if path.components().count() > 1 {
        return path.to_path_buf();
    }
    if let Some(paths) = path_var {
        for dir in env::split_paths(paths) {
            let candidate = dir.join(path);
            if is_executable_file(&candidate) {
                // Canonicalize only the directory so multicall symlinks (cargo -> rustup) keep argv[0].
                return fs::canonicalize(&dir)
                    .map(|d| d.join(path))
                    .unwrap_or_else(|_| std::path::absolute(&candidate).unwrap_or(candidate));
            }
        }
    }
    path.to_path_buf()
}

fn is_executable_file(path: &Path) -> bool {
    let Ok(meta) = fs::metadata(path) else {
        return false;
    };
    if !meta.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        meta.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        true
    }
}

fn classify_stop_cmd(cmd: Option<WorkerCommand>) -> (bool, bool) {
    match cmd {
        Some(WorkerCommand::Cancel { .. }) => (true, false),
        Some(WorkerCommand::Shutdown { .. }) | None => (false, true),
        Some(WorkerCommand::InterruptTurn { .. })
        | Some(WorkerCommand::ApplyModeChange { .. })
        | Some(WorkerCommand::DeliverSessionMessage { .. }) => (false, false),
    }
}

fn build_mode_guidance(
    mode: ExecutionMode,
    learn_stage: LearnStage,
    approval_grant: Option<&symphony_core::ApprovalGrant>,
    journal_revision: u64,
) -> Option<String> {
    match mode {
        ExecutionMode::Auto => None,
        ExecutionMode::Collaborate => Some(
            "[SYMPHONY MODE: COLLABORATE] Work only inside your assigned task/subtask worktree."
                .to_owned(),
        ),
        ExecutionMode::Supervised => {
            if approval_grant.is_some_and(|grant| {
                grant.approved_at_revision == journal_revision && grant.action == ConsequentialAction::Command
            }) {
                return None;
            }
            let approved = approval_grant.is_some_and(|g| {
                g.approved_at_revision == journal_revision && g.action == ConsequentialAction::Edit
            });
            if approved {
                Some(
                    "[SYMPHONY MODE: SUPERVISED:APPROVED] Operator approved the plan for this revision. Apply the approved changes cleanly."
                        .to_owned(),
                )
            } else {
                Some(
                    "[SYMPHONY MODE: SUPERVISED:PLAN] Discover and investigate autonomously and return a concrete plan. Do NOT apply edits yet; pause for operator approval."
                        .to_owned(),
                )
            }
        }
        ExecutionMode::Learn => match learn_stage {
            LearnStage::Explaining | LearnStage::AwaitingHumanAttempt => Some(
                "[SYMPHONY MODE: LEARN:EXPLAIN] Provide a codebase-grounded explanation and hints without modifying files or giving away the full solution."
                    .to_owned(),
            ),
            LearnStage::Reviewing | LearnStage::Completed => Some(
                "[SYMPHONY MODE: LEARN:REVIEW] Review the human's implementation attempt in the worktree read-only. Do NOT modify or overwrite their files."
                    .to_owned(),
            ),
        },
    }
}

fn collect_grounded_files(worktree_path: &Path) -> Vec<String> {
    let mut files = Vec::new();
    if let Ok(entries) = fs::read_dir(worktree_path) {
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            if name == ".git" {
                continue;
            }
            files.push(name);
            if files.len() >= 12 {
                break;
            }
        }
    }
    files.sort();
    files
}

fn build_progressive_hints(task: &Task, grounded_files: &[String]) -> Vec<String> {
    let file_hint = if grounded_files.is_empty() {
        "Inspect the files in your assigned worktree before editing.".to_owned()
    } else {
        format!(
            "Start by inspecting these files in your worktree: {}.",
            grounded_files.join(", ")
        )
    };
    vec![
        file_hint,
        format!(
            "Focus on the smallest change that satisfies `{}` and run the verification command to check your attempt.",
            task.title
        ),
    ]
}

fn issue_from_task(task: &Task) -> Issue {
    Issue {
        id: task.id.as_str().to_owned(),
        identifier: task.identifier.clone(),
        title: task.title.clone(),
        description: task.description.clone(),
        priority: task.priority,
        state: task.state.as_str().to_owned(),
        labels: task.labels.clone(),
        blockers: task
            .dependencies
            .iter()
            .map(|dep| IssueBlocker {
                id: dep.id.as_str().to_owned(),
                identifier: dep.identifier.clone(),
                title: dep.title.clone(),
                state: dep.state.as_str().to_owned(),
            })
            .collect(),
        created_at: task.created_at.map(|ts| ts.to_rfc3339()),
        updated_at: task.updated_at.map(|ts| ts.to_rfc3339()),
    }
}

fn redact_agent_error(error: AgentError) -> AgentError {
    match error {
        AgentError::Transient { message } => AgentError::Transient {
            message: redact_and_bound(&message, 1024),
        },
        AgentError::RateLimited {
            reset_at,
            message,
            limits,
        } => AgentError::RateLimited {
            reset_at,
            message: redact_and_bound(&message, 1024),
            limits,
        },
        AgentError::Authentication { message } => AgentError::Authentication {
            message: redact_and_bound(&message, 1024),
        },
        AgentError::Unsupported { message } => AgentError::Unsupported {
            message: redact_and_bound(&message, 1024),
        },
        AgentError::PermissionDenied { message } => AgentError::PermissionDenied {
            message: redact_and_bound(&message, 1024),
        },
        AgentError::ProtocolMismatch { message } => AgentError::ProtocolMismatch {
            message: redact_and_bound(&message, 1024),
        },
        AgentError::TeardownUnconfirmed { message } => AgentError::TeardownUnconfirmed {
            message: redact_and_bound(&message, 1024),
        },
        AgentError::Permanent { message } => AgentError::Permanent {
            message: redact_and_bound(&message, 1024),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::evidence::REVIEW_RECORD_SCHEMA_VERSION;
    use symphony_core::{
        AccountClass, Attempt, ClaimRequest, JournalState, ModelId, ProjectDb, ProviderId,
        ResolvedRoute, RouteMatchRule, TaskId, TaskOwner,
    };
    use symphony_trackers::{CreateTaskInput, LocalTracker, PlanSplitOwnership};

    fn test_workflow() -> Arc<Workflow> {
        let doc = r#"---
tracker:
  kind: local
  required_labels: []
workspace:
  root: /tmp/symphony-worker-test-worktrees
  base_ref: refs/heads/main
polling:
  interval_seconds: 30
agent:
  max_concurrent_agents: 1
providers:
  claude:
    command: [claude]
    account_class: subscription
    model: sonnet
    authorized: true
routing:
  default_provider: claude
verification:
  commands:
    - - /bin/sh
      - -c
      - "true"
---
Task {{ issue.identifier }}: {{ issue.title }}
"#;
        Arc::new(Workflow::parse_str(doc).expect("valid workflow"))
    }

    async fn mark_task_done_with_checkpoint(
        tracker: &LocalTracker,
        journal: &Journal,
        evidence_dir: &Path,
        task_id: &TaskId,
        identifier: &str,
        head_commit: &str,
    ) {
        let now = Utc::now();
        let digest = format!("digest-{}", task_id.as_str());
        let record = ReviewRecord {
            schema_version: REVIEW_RECORD_SCHEMA_VERSION,
            task_id: task_id.as_str().to_owned(),
            identifier: identifier.to_owned(),
            generation: 1,
            verified_at: now,
            passed: true,
            trigger: "worker".to_owned(),
            pinned_base_commit: "0".repeat(40),
            head_commit: head_commit.to_owned(),
            worktree_path: PathBuf::from(format!("/tmp/wt/{}", task_id.as_str())),
            worktree_content_digest: digest.clone(),
            verification_commands_digest: None,
            reused_evidence: false,
            reused_from_generation: None,
            change_inventory: Vec::new(),
            untracked_files: Vec::new(),
            diff_stat: String::new(),
            diff_patch: String::new(),
            verification_results: Vec::new(),
            agent_summary: Some("ok".to_owned()),
        };
        let evidence_path = record.write_durable(evidence_dir).expect("write evidence");

        journal
            .claim_task_atomic(
                ClaimRequest {
                    resolved_route: None,
                    tracker_id: tracker.tracker_id().clone(),
                    task_id: task_id.clone(),
                    expected_tracker_revision: 1,
                    expected_retry_generation: None,
                    required_labels: Vec::new(),
                    workflow_digest: test_workflow().digest.clone(),
                    max_task_turns: 20,
                    task_timeout_seconds: 3600,
                    now,
                },
                tracker.local_tx_hook(),
            )
            .await
            .expect("claim task");
        let done = journal
            .finish_verification(
                tracker.tracker_id(),
                task_id,
                1,
                digest,
                Some(evidence_path),
                tracker.local_tx_hook(),
                "verified".to_owned(),
                10,
                now,
            )
            .await
            .expect("finish verification");
        assert_eq!(done.state, JournalState::Done);
    }

    fn make_launch(task: Task, wf: &Arc<Workflow>) -> WorkerLaunch {
        WorkerLaunch {
            tracker_id: task.tracker_id.clone(),
            task_id: task.id.clone(),
            task,
            generation: 1,
            attempt: Attempt::First,
            workflow_digest: wf.digest.clone(),
            workflow: Some(wf.clone()),
            base_commit: None,
            worktree_path: None,
            worktree_identity: None,
            controller_feedback: None,
            remaining_task_turns: 20,
            session_max_turns: 20,
            inactivity_timeout: Duration::from_secs(300),
            remaining_task_timeout: Duration::from_secs(3600),
            effective_mode: ExecutionMode::Auto,
            owner: TaskOwner::Agent,
            journal_revision: 1,
            approval_grant: None,
            learn_state: None,
            resolved_route: ResolvedRoute {
                provider: ProviderId::new("claude").unwrap(),
                matched_rule: RouteMatchRule::ProjectDefault,
                model: Some(ModelId::new("sonnet").unwrap()),
                account_class: Some(AccountClass::Subscription),
                effort: None,
                profile: Some(ProfileName::required()),
            },
            prechecked_execution: None,
            fallback_handoff: None,
        }
    }

    #[tokio::test]
    async fn accepted_plan_dependencies_match_plan_split_ownership_only() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let db = ProjectDb::open_in_memory_inline().expect("db");
        let tracker = Arc::new(LocalTracker::new(db.clone()).expect("tracker"));
        let journal = Journal::new(db).expect("journal");
        let wf = test_workflow();
        let evidence_dir = tmp.path().join("evidence");
        fs::create_dir_all(&evidence_dir).expect("evidence dir");
        let logs_dir = tmp.path().join("logs");
        fs::create_dir_all(&logs_dir).expect("logs dir");

        let worker = AutonomousWorker::new(
            wf.clone(),
            tmp.path().to_path_buf(),
            PathBuf::from("/bin/true"),
            tmp.path().join("locks"),
            tmp.path().join("receipts"),
            evidence_dir.clone(),
            tracker.clone(),
            journal.clone(),
            Arc::new(RotatingLogWriter::new("test".to_owned(), logs_dir)),
            RegistryRoutePrecheck::new(crate::adapters::production_registry(), None),
        );

        let sha_standalone = "1".repeat(40);
        let sha_other_plan = "2".repeat(40);
        let sha_plan_c_1 = "3".repeat(40);
        let sha_plan_a_1 = "4".repeat(40);
        let sha_plan_d_1 = "5".repeat(40);

        let standalone = tracker
            .add_task(CreateTaskInput {
                idempotency_key: None,
                title: "Standalone".to_owned(),
                description: None,
                priority: None,
                labels: Vec::new(),
                dependencies: Vec::new(),
                provider: None,
                category: None,
                created_at: None,
            })
            .await
            .unwrap()
            .task;
        mark_task_done_with_checkpoint(
            &tracker,
            &journal,
            &evidence_dir,
            &standalone.id,
            &standalone.identifier,
            &sha_standalone,
        )
        .await;

        let other_plan_1 = tracker
            .add_task_with_split_options(
                CreateTaskInput {
                    idempotency_key: Some("plan-other-1".to_owned()),
                    title: "Other plan step 1".to_owned(),
                    description: None,
                    priority: None,
                    labels: Vec::new(),
                    dependencies: Vec::new(),
                    provider: None,
                    category: None,
                    created_at: None,
                },
                false,
                false,
                Default::default(),
                Some(PlanSplitOwnership {
                    base_key: "plan-other".to_owned(),
                    index: 1,
                    count: 2,
                    plan_digest: "digest-other".to_owned(),
                    root: false,
                }),
            )
            .await
            .unwrap()
            .task;
        mark_task_done_with_checkpoint(
            &tracker,
            &journal,
            &evidence_dir,
            &other_plan_1.id,
            &other_plan_1.identifier,
            &sha_other_plan,
        )
        .await;

        // 1. Linear step 2 whose only dependency is from a DIFFERENT plan must be refused.
        let wrong_base_step_2 = tracker
            .add_task_with_split_options(
                CreateTaskInput {
                    idempotency_key: Some("plan-wrong-base-2".to_owned()),
                    title: "Wrong base step 2".to_owned(),
                    description: None,
                    priority: None,
                    labels: Vec::new(),
                    dependencies: vec![other_plan_1.id.as_str().to_owned()],
                    provider: None,
                    category: None,
                    created_at: None,
                },
                false,
                false,
                Default::default(),
                Some(PlanSplitOwnership {
                    base_key: "plan-wrong-base".to_owned(),
                    index: 2,
                    count: 2,
                    plan_digest: "digest-wrong-base".to_owned(),
                    root: false,
                }),
            )
            .await
            .unwrap()
            .task;
        let err = worker
            .accepted_plan_dependencies(&make_launch(wrong_base_step_2, &wf))
            .await
            .expect_err("must refuse dependency from a different plan base_key");
        assert!(
            err.to_string().contains("not a plan root"),
            "unexpected error: {err:#}"
        );

        // 1b. A DAG root step with the same foreign dependency starts from the workflow base:
        // the foreign task gates eligibility only.
        let dag_root_step_2 = tracker
            .add_task_with_split_options(
                CreateTaskInput {
                    idempotency_key: Some("plan-dag-root-2".to_owned()),
                    title: "DAG root step 2".to_owned(),
                    description: None,
                    priority: None,
                    labels: Vec::new(),
                    dependencies: vec![other_plan_1.id.as_str().to_owned()],
                    provider: None,
                    category: None,
                    created_at: None,
                },
                false,
                false,
                Default::default(),
                Some(PlanSplitOwnership {
                    base_key: "plan-dag-root".to_owned(),
                    index: 2,
                    count: 3,
                    plan_digest: "digest-dag-root".to_owned(),
                    root: true,
                }),
            )
            .await
            .unwrap()
            .task;
        let launch = make_launch(dag_root_step_2, &wf);
        assert!(
            worker
                .accepted_plan_dependencies(&launch)
                .await
                .expect("DAG root step needs no same-plan dependency")
                .is_empty(),
            "foreign plan SHA must not become a base"
        );
        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        let git = |args: &[&str]| {
            let out = std::process::Command::new("git")
                .args(args)
                .current_dir(&repo)
                .output()
                .expect("git");
            assert!(
                out.status.success(),
                "{}",
                String::from_utf8_lossy(&out.stderr)
            );
        };
        git(&["init", "-q", "-b", "main"]);
        git(&[
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t",
            "commit",
            "-q",
            "--allow-empty",
            "-m",
            "init",
        ]);
        let manager = WorktreeManager::new(&repo, tmp.path().join("wt")).expect("manager");
        let (base, kind) = worker
            .accepted_plan_base(&launch, &manager)
            .await
            .expect("root base");
        assert!(base.is_none());
        assert_eq!(kind, "workflow_base");

        // 2. Linear step 2 whose only dependency is standalone (no plan_split) must be refused.
        let standalone_dep_step_2 = tracker
            .add_task_with_split_options(
                CreateTaskInput {
                    idempotency_key: Some("plan-b-2".to_owned()),
                    title: "Standalone dep step 2".to_owned(),
                    description: None,
                    priority: None,
                    labels: Vec::new(),
                    dependencies: vec![standalone.id.as_str().to_owned()],
                    provider: None,
                    category: None,
                    created_at: None,
                },
                false,
                false,
                Default::default(),
                Some(PlanSplitOwnership {
                    base_key: "plan-b".to_owned(),
                    index: 2,
                    count: 2,
                    plan_digest: "digest-b".to_owned(),
                    root: false,
                }),
            )
            .await
            .unwrap()
            .task;
        let err = worker
            .accepted_plan_dependencies(&make_launch(standalone_dep_step_2, &wf))
            .await
            .expect_err("must refuse standalone dependency lacking plan_split ownership");
        assert!(
            err.to_string().contains("not a plan root"),
            "unexpected error: {err:#}"
        );

        // 3. A DAG step may depend on any earlier step of the same plan, not only index - 1.
        let plan_a_1 = tracker
            .add_task_with_split_options(
                CreateTaskInput {
                    idempotency_key: Some("plan-a-1".to_owned()),
                    title: "Plan A step 1".to_owned(),
                    description: None,
                    priority: None,
                    labels: Vec::new(),
                    dependencies: Vec::new(),
                    provider: None,
                    category: None,
                    created_at: None,
                },
                false,
                false,
                Default::default(),
                Some(PlanSplitOwnership {
                    base_key: "plan-a".to_owned(),
                    index: 1,
                    count: 3,
                    plan_digest: "digest-a".to_owned(),
                    root: false,
                }),
            )
            .await
            .unwrap()
            .task;
        mark_task_done_with_checkpoint(
            &tracker,
            &journal,
            &evidence_dir,
            &plan_a_1.id,
            &plan_a_1.identifier,
            &sha_plan_a_1,
        )
        .await;
        let plan_a_3 = tracker
            .add_task_with_split_options(
                CreateTaskInput {
                    idempotency_key: Some("plan-a-3".to_owned()),
                    title: "Plan A step 3".to_owned(),
                    description: None,
                    priority: None,
                    labels: Vec::new(),
                    dependencies: vec![plan_a_1.id.as_str().to_owned()],
                    provider: None,
                    category: None,
                    created_at: None,
                },
                false,
                false,
                Default::default(),
                Some(PlanSplitOwnership {
                    base_key: "plan-a".to_owned(),
                    index: 3,
                    count: 3,
                    plan_digest: "digest-a".to_owned(),
                    root: false,
                }),
            )
            .await
            .unwrap()
            .task;
        let accepted = worker
            .accepted_plan_dependencies(&make_launch(plan_a_3, &wf))
            .await
            .expect("earlier same-plan dependency is accepted");
        assert_eq!(
            accepted
                .iter()
                .map(|e| e.head_commit.as_str())
                .collect::<Vec<_>>(),
            vec![sha_plan_a_1.as_str()]
        );

        // 4. Matching same-plan dependency succeeds alongside an extra standalone dependency.
        let plan_c_1 = tracker
            .add_task_with_split_options(
                CreateTaskInput {
                    idempotency_key: Some("plan-c-1".to_owned()),
                    title: "Plan C step 1".to_owned(),
                    description: None,
                    priority: None,
                    labels: Vec::new(),
                    dependencies: Vec::new(),
                    provider: None,
                    category: None,
                    created_at: None,
                },
                false,
                false,
                Default::default(),
                Some(PlanSplitOwnership {
                    base_key: "plan-c".to_owned(),
                    index: 1,
                    count: 2,
                    plan_digest: "digest-c".to_owned(),
                    root: false,
                }),
            )
            .await
            .unwrap()
            .task;
        mark_task_done_with_checkpoint(
            &tracker,
            &journal,
            &evidence_dir,
            &plan_c_1.id,
            &plan_c_1.identifier,
            &sha_plan_c_1,
        )
        .await;
        let plan_c_2 = tracker
            .add_task_with_split_options(
                CreateTaskInput {
                    idempotency_key: Some("plan-c-2".to_owned()),
                    title: "Plan C step 2".to_owned(),
                    description: None,
                    priority: None,
                    labels: Vec::new(),
                    dependencies: vec![
                        standalone.id.as_str().to_owned(),
                        plan_c_1.id.as_str().to_owned(),
                    ],
                    provider: None,
                    category: None,
                    created_at: None,
                },
                false,
                false,
                Default::default(),
                Some(PlanSplitOwnership {
                    base_key: "plan-c".to_owned(),
                    index: 2,
                    count: 2,
                    plan_digest: "digest-c".to_owned(),
                    root: false,
                }),
            )
            .await
            .unwrap()
            .task;
        let accepted = worker
            .accepted_plan_dependencies(&make_launch(plan_c_2, &wf))
            .await
            .expect("matching same-plan dependency must succeed");
        assert_eq!(
            accepted
                .iter()
                .map(|e| e.head_commit.as_str())
                .collect::<Vec<_>>(),
            vec![sha_plan_c_1.as_str()]
        );

        // 5. Linear step 2 that does not depend on its plan predecessor must be refused.
        let plan_d_1 = tracker
            .add_task_with_split_options(
                CreateTaskInput {
                    idempotency_key: Some("plan-d-1".to_owned()),
                    title: "Plan D step 1".to_owned(),
                    description: None,
                    priority: None,
                    labels: Vec::new(),
                    dependencies: Vec::new(),
                    provider: None,
                    category: None,
                    created_at: None,
                },
                false,
                false,
                Default::default(),
                Some(PlanSplitOwnership {
                    base_key: "plan-d".to_owned(),
                    index: 1,
                    count: 2,
                    plan_digest: "digest-d".to_owned(),
                    root: false,
                }),
            )
            .await
            .unwrap()
            .task;
        mark_task_done_with_checkpoint(
            &tracker,
            &journal,
            &evidence_dir,
            &plan_d_1.id,
            &plan_d_1.identifier,
            &sha_plan_d_1,
        )
        .await;
        let plan_d_2 = tracker
            .add_task_with_split_options(
                CreateTaskInput {
                    idempotency_key: Some("plan-d-2".to_owned()),
                    title: "Plan D step 2".to_owned(),
                    description: None,
                    priority: None,
                    labels: Vec::new(),
                    dependencies: vec![standalone.id.as_str().to_owned()],
                    provider: None,
                    category: None,
                    created_at: None,
                },
                false,
                false,
                Default::default(),
                Some(PlanSplitOwnership {
                    base_key: "plan-d".to_owned(),
                    index: 2,
                    count: 2,
                    plan_digest: "digest-d".to_owned(),
                    root: false,
                }),
            )
            .await
            .unwrap()
            .task;
        let err = worker
            .accepted_plan_dependencies(&make_launch(plan_d_2, &wf))
            .await
            .expect_err("must refuse when a linear step omits its plan predecessor");
        assert!(
            err.to_string().contains("not a plan root"),
            "unexpected error: {err:#}"
        );

        // 6. A same-plan dependency without an accepted checkpoint blocks before launch.
        let plan_e_1 = tracker
            .add_task_with_split_options(
                CreateTaskInput {
                    idempotency_key: Some("plan-e-1".to_owned()),
                    title: "Plan E step 1".to_owned(),
                    description: None,
                    priority: None,
                    labels: Vec::new(),
                    dependencies: Vec::new(),
                    provider: None,
                    category: None,
                    created_at: None,
                },
                false,
                false,
                Default::default(),
                Some(PlanSplitOwnership {
                    base_key: "plan-e".to_owned(),
                    index: 1,
                    count: 2,
                    plan_digest: "digest-e".to_owned(),
                    root: false,
                }),
            )
            .await
            .unwrap()
            .task;
        let plan_e_2 = tracker
            .add_task_with_split_options(
                CreateTaskInput {
                    idempotency_key: Some("plan-e-2".to_owned()),
                    title: "Plan E step 2".to_owned(),
                    description: None,
                    priority: None,
                    labels: Vec::new(),
                    dependencies: vec![plan_e_1.id.as_str().to_owned()],
                    provider: None,
                    category: None,
                    created_at: None,
                },
                false,
                false,
                Default::default(),
                Some(PlanSplitOwnership {
                    base_key: "plan-e".to_owned(),
                    index: 2,
                    count: 2,
                    plan_digest: "digest-e".to_owned(),
                    root: false,
                }),
            )
            .await
            .unwrap()
            .task;
        let err = worker
            .accepted_plan_dependencies(&make_launch(plan_e_2, &wf))
            .await
            .expect_err("unaccepted dependency must block");
        assert!(
            err.to_string().contains("missing journal record")
                || err.to_string().contains("accepted clean checkpoint"),
            "unexpected error: {err:#}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn resolve_verifier_program_preserves_symlinks_and_skips_non_executables() {
        use std::os::unix::fs::PermissionsExt;
        let tmp = tempfile::tempdir().unwrap();
        let dir_first = tmp.path().join("first");
        let dir_second = tmp.path().join("second");
        fs::create_dir_all(&dir_first).unwrap();
        fs::create_dir_all(&dir_second).unwrap();

        // Non-executable file in first PATH entry must be skipped.
        let non_exec = dir_first.join("fake-cargo");
        fs::write(&non_exec, "#!/bin/sh\nexit 1\n").unwrap();
        fs::set_permissions(&non_exec, fs::Permissions::from_mode(0o644)).unwrap();

        let target_bin = tmp.path().join("rustup-real");
        fs::write(&target_bin, "#!/bin/sh\nexit 0\n").unwrap();
        fs::set_permissions(&target_bin, fs::Permissions::from_mode(0o755)).unwrap();

        let symlink_cargo = dir_second.join("fake-cargo");
        std::os::unix::fs::symlink(&target_bin, &symlink_cargo).unwrap();

        let path_env = env::join_paths([&dir_first, &dir_second]).unwrap();
        let resolved = resolve_verifier_program_in("fake-cargo", Some(path_env.as_os_str()));
        let expected = fs::canonicalize(&dir_second).unwrap().join("fake-cargo");
        assert_eq!(resolved, expected);
        assert_eq!(
            resolved.file_name().and_then(|n| n.to_str()),
            Some("fake-cargo")
        );
    }

    #[test]
    fn verification_env_forwards_toolchain_vars_and_drops_secrets() {
        let env_map = verification_env_from(|key| match key {
            "HOME" => Some(OsString::from("/Users/dev")),
            "PATH" => Some(OsString::from("/Users/dev/.cargo/bin:/usr/bin:/bin")),
            "TMPDIR" => Some(OsString::from("/tmp/work")),
            "CARGO_HOME" => Some(OsString::from("/Users/dev/.cargo")),
            "RUSTUP_HOME" => Some(OsString::from("/Users/dev/.rustup")),
            "OPENAI_API_KEY" => Some(OsString::from("sk-secret-openai")),
            "SYMPHONY_JIRA_API_TOKEN" => Some(OsString::from("jira-secret")),
            _ => None,
        });
        assert_eq!(env_map.get("HOME").map(String::as_str), Some("/Users/dev"));
        assert_eq!(
            env_map.get("PATH").map(String::as_str),
            Some("/Users/dev/.cargo/bin:/usr/bin:/bin")
        );
        assert_eq!(env_map.get("TMPDIR").map(String::as_str), Some("/tmp/work"));
        assert_eq!(
            env_map.get("CARGO_HOME").map(String::as_str),
            Some("/Users/dev/.cargo")
        );
        assert_eq!(
            env_map.get("RUSTUP_HOME").map(String::as_str),
            Some("/Users/dev/.rustup")
        );
        assert_eq!(
            env_map.get("GIT_CONFIG_GLOBAL").map(String::as_str),
            Some("/dev/null")
        );
        assert!(!env_map.contains_key("OPENAI_API_KEY"));
        assert!(!env_map.contains_key("SYMPHONY_JIRA_API_TOKEN"));
    }
}
