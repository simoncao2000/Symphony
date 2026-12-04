use std::path::{Path, PathBuf};
use std::time::Instant;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use crate::agent::{TeardownReceipt, WorkerCommand};
use crate::domain::{TaskId, TrackerId, WorkflowDigest};
use crate::journal::Journal;
use crate::policy::ProfileName;
use crate::supervisor::{
    DEFAULT_TEARDOWN_GRACE_MS, SupervisorEvent, SupervisorLaunchSpec, SupervisorProcess,
    lock_path_for_task,
};
use crate::workflow::HooksConfig;
use crate::worktree::{WorktreeManager, WorktreeRecord, trusted_minimal_env};

const MAX_HOOK_OUTPUT_LINES: usize = 256;
const MAX_HOOK_OUTPUT_BYTES: usize = 8 * 1024;

/// Supported workspace lifecycle hooks (upstream SPEC §5.3.4 & §9.4).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HookKind {
    AfterCreate,
    BeforeRun,
    AfterRun,
    BeforeRemove,
}

impl HookKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AfterCreate => "after_create",
            Self::BeforeRun => "before_run",
            Self::AfterRun => "after_run",
            Self::BeforeRemove => "before_remove",
        }
    }

    /// Per upstream SPEC §9.4:
    /// - `after_create` failure or timeout is fatal to workspace creation.
    /// - `before_run` failure or timeout is fatal to the current run attempt.
    /// - `after_run` failure or timeout is logged and ignored.
    /// - `before_remove` failure or timeout is logged and ignored.
    pub const fn is_fatal_on_failure(self) -> bool {
        matches!(self, Self::AfterCreate | Self::BeforeRun)
    }

    pub fn script(self, config: &HooksConfig) -> Option<&str> {
        match self {
            Self::AfterCreate => config.after_create.as_deref(),
            Self::BeforeRun => config.before_run.as_deref(),
            Self::AfterRun => config.after_run.as_deref(),
            Self::BeforeRemove => config.before_remove.as_deref(),
        }
    }
}

impl std::fmt::Display for HookKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Parameters for executing a workspace lifecycle hook under `symphony __worker-supervisor`.
#[derive(Debug, Clone)]
pub struct HookExecutionRequest {
    pub supervisor_bin: PathBuf,
    pub locks_dir: PathBuf,
    pub receipts_dir: PathBuf,
    pub tracker_id: TrackerId,
    pub task_id: TaskId,
    pub generation: Option<u64>,
    pub worktree: WorktreeRecord,
    pub hook_kind: HookKind,
    pub script: String,
    pub timeout_ms: u64,
    pub profile: ProfileName,
    pub workflow_digest: WorkflowDigest,
    pub grace_period_ms: u64,
}

impl HookExecutionRequest {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        supervisor_bin: PathBuf,
        locks_dir: PathBuf,
        receipts_dir: PathBuf,
        tracker_id: TrackerId,
        task_id: TaskId,
        generation: Option<u64>,
        worktree: WorktreeRecord,
        hook_kind: HookKind,
        script: String,
        timeout_ms: u64,
        profile: ProfileName,
        workflow_digest: WorkflowDigest,
    ) -> Self {
        Self {
            supervisor_bin,
            locks_dir,
            receipts_dir,
            tracker_id,
            task_id,
            generation,
            worktree,
            hook_kind,
            script,
            timeout_ms,
            profile,
            workflow_digest,
            grace_period_ms: DEFAULT_TEARDOWN_GRACE_MS,
        }
    }
}

/// Observable result of running a supervised workspace lifecycle hook.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HookExecutionOutcome {
    Succeeded {
        output: String,
        duration_ms: u64,
        receipt: Option<TeardownReceipt>,
    },
    Failed {
        exit_status: Option<i32>,
        output: String,
        duration_ms: u64,
        receipt: Option<TeardownReceipt>,
    },
    TimedOut {
        output: String,
        duration_ms: u64,
        receipt: Option<TeardownReceipt>,
    },
    Interrupted {
        was_canceled: bool,
        was_shutdown: bool,
        reason: String,
        receipt: Option<TeardownReceipt>,
    },
    LockContended {
        lock_path: PathBuf,
    },
    Error(String),
}

/// Runs a workspace lifecycle hook bound to the validated task directory, permission profile,
/// timeout, and `symphony __worker-supervisor`.
///
/// Durably records `active_hook` in the journal BEFORE spawning the supervisor so an abrupt
/// controller crash cannot silently replay an uncertain hook side effect on restart.
pub async fn run_supervised_hook(
    manager: &WorktreeManager,
    journal: &Journal,
    req: HookExecutionRequest,
    mut cmd_rx: Option<&mut mpsc::Receiver<WorkerCommand>>,
    now: DateTime<Utc>,
) -> HookExecutionOutcome {
    // 1. Validate the task worktree ownership and path invariants before execution.
    if let Err(err) = manager.revalidate_worktree(&req.worktree) {
        return HookExecutionOutcome::Error(format!(
            "refusing to run hook `{}`: worktree validation failed: {err}",
            req.hook_kind
        ));
    }

    let lock_path = match lock_path_for_task(&req.locks_dir, &req.task_id) {
        Ok(p) => p,
        Err(err) => {
            return HookExecutionOutcome::Error(format!(
                "invalid task key for hook `{}` lock: {err}",
                req.hook_kind
            ));
        }
    };

    let receipt_path = hook_receipt_path(
        &req.receipts_dir,
        &req.task_id,
        req.generation,
        req.hook_kind,
    );

    // 2. Durably mark hook in-flight BEFORE spawning the supervisor.
    if let Err(err) = journal
        .record_hook_started(
            &req.tracker_id,
            &req.task_id,
            req.generation,
            req.hook_kind.as_str(),
            now,
        )
        .await
    {
        return HookExecutionOutcome::Error(format!(
            "failed to record start of hook `{}`: {err}",
            req.hook_kind
        ));
    }

    // 3. Build restricted environment bound to the validated worktree & profile.
    let mut env = trusted_minimal_env(None, None);
    env.insert(
        "SYMPHONY_HOOK_NAME".to_owned(),
        req.hook_kind.as_str().to_owned(),
    );
    env.insert(
        "SYMPHONY_TASK_ID".to_owned(),
        req.task_id.as_str().to_owned(),
    );
    if let Some(gen_id) = req.generation {
        env.insert("SYMPHONY_GENERATION".to_owned(), gen_id.to_string());
    }
    env.insert(
        "SYMPHONY_WORKTREE_PATH".to_owned(),
        req.worktree.worktree_path.to_string_lossy().into_owned(),
    );
    env.insert(
        "SYMPHONY_PROFILE".to_owned(),
        req.profile.as_str().to_owned(),
    );
    env.insert(
        "SYMPHONY_WORKFLOW_DIGEST".to_owned(),
        req.workflow_digest.as_str().to_owned(),
    );

    let shell_bin = resolve_posix_shell();
    let sup_spec = SupervisorLaunchSpec {
        task_id: req.task_id.clone(),
        generation: req.generation.unwrap_or(0),
        worktree_path: req.worktree.worktree_path.clone(),
        lock_path: lock_path.clone(),
        receipt_path,
        program: shell_bin,
        args: vec!["-lc".to_owned(), req.script.clone()],
        env,
        clear_env: true,
        grace_period_ms: req.grace_period_ms,
        timeout_ms: Some(req.timeout_ms.max(1)),
        pause_after_reap_before_receipt_ms: None,
    };

    let started = Instant::now();
    let mut supervisor = match SupervisorProcess::spawn(&req.supervisor_bin, &sup_spec).await {
        Ok(s) => s,
        Err(err) => {
            let msg = format!(
                "failed to spawn supervisor for hook `{}`: {err}",
                req.hook_kind
            );
            let _ = journal
                .record_hook_finished(
                    &req.tracker_id,
                    &req.task_id,
                    req.generation,
                    req.hook_kind.as_str(),
                    "hook_failed",
                    "warn",
                    &msg,
                    Utc::now(),
                )
                .await;
            return HookExecutionOutcome::Error(msg);
        }
    };

    let mut output_lines: Vec<String> = Vec::new();
    let mut exit_status: Option<i32> = None;
    let mut timed_out = false;
    let mut stop_requested: Option<(bool, bool, String)> = None;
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
                let (was_canceled, was_shutdown, reason) = match maybe_cmd {
                    Some(WorkerCommand::Cancel { reason }) => (true, false, reason),
                    Some(WorkerCommand::Shutdown { reason }) => (false, true, reason),
                    Some(WorkerCommand::InterruptTurn { reason }) => (true, false, reason),
                    Some(WorkerCommand::ApplyModeChange { .. })
                    | Some(WorkerCommand::DeliverSessionMessage { .. }) => continue,
                    None => (false, true, "controller channel closed".to_owned()),
                };
                stop_requested = Some((was_canceled, was_shutdown, reason.clone()));
                let _ = supervisor
                    .send_cancel(format!("hook `{}` interrupted: {reason}", req.hook_kind))
                    .await;
            }
            ev = supervisor.next_event() => {
                match ev {
                    Ok(Some(SupervisorEvent::ChildStdout { line }))
                    | Ok(Some(SupervisorEvent::ChildStderr { line })) => {
                        if output_lines.len() < MAX_HOOK_OUTPUT_LINES {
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
                        let msg = format!(
                            "hook `{}` execution lock contended at `{}`",
                            req.hook_kind,
                            lock_path.display()
                        );
                        let _ = journal
                            .record_hook_finished(
                                &req.tracker_id,
                                &req.task_id,
                                req.generation,
                                req.hook_kind.as_str(),
                                "hook_lock_contended",
                                "warn",
                                &msg,
                                Utc::now(),
                            )
                            .await;
                        return HookExecutionOutcome::LockContended { lock_path };
                    }
                    Ok(Some(SupervisorEvent::TeardownUnconfirmed { reason })) => {
                        let _ = supervisor.wait().await;
                        let _ = journal
                            .record_hook_interrupted(
                                &req.tracker_id,
                                &req.task_id,
                                req.generation,
                                req.hook_kind.as_str(),
                                &reason,
                                Utc::now(),
                            )
                            .await;
                        return HookExecutionOutcome::Error(reason);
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
    let duration_ms = started.elapsed().as_millis() as u64;
    let output = truncate_utf8(&output_lines.join("\n"), MAX_HOOK_OUTPUT_BYTES);

    if let Some((was_canceled, was_shutdown, reason)) = stop_requested {
        let _ = journal
            .record_hook_interrupted(
                &req.tracker_id,
                &req.task_id,
                req.generation,
                req.hook_kind.as_str(),
                &reason,
                Utc::now(),
            )
            .await;
        return HookExecutionOutcome::Interrupted {
            was_canceled,
            was_shutdown,
            reason,
            receipt: final_receipt,
        };
    }

    if !timed_out && exit_status.is_none() && duration_ms >= req.timeout_ms {
        timed_out = true;
    }

    if timed_out {
        let msg = format!(
            "workspace hook `{}` timed out after {}ms (limit {}ms)",
            req.hook_kind, duration_ms, req.timeout_ms
        );
        let _ = journal
            .record_hook_finished(
                &req.tracker_id,
                &req.task_id,
                req.generation,
                req.hook_kind.as_str(),
                "hook_timed_out",
                "warn",
                &msg,
                Utc::now(),
            )
            .await;
        return HookExecutionOutcome::TimedOut {
            output,
            duration_ms,
            receipt: final_receipt,
        };
    }

    if exit_status == Some(0) {
        let msg = format!(
            "workspace hook `{}` succeeded in {}ms",
            req.hook_kind, duration_ms
        );
        let _ = journal
            .record_hook_finished(
                &req.tracker_id,
                &req.task_id,
                req.generation,
                req.hook_kind.as_str(),
                "hook_succeeded",
                "info",
                &msg,
                Utc::now(),
            )
            .await;
        HookExecutionOutcome::Succeeded {
            output,
            duration_ms,
            receipt: final_receipt,
        }
    } else {
        let msg = format!(
            "workspace hook `{}` failed (exit={:?}) in {}ms",
            req.hook_kind, exit_status, duration_ms
        );
        let _ = journal
            .record_hook_finished(
                &req.tracker_id,
                &req.task_id,
                req.generation,
                req.hook_kind.as_str(),
                "hook_failed",
                "warn",
                &msg,
                Utc::now(),
            )
            .await;
        HookExecutionOutcome::Failed {
            exit_status,
            output,
            duration_ms,
            receipt: final_receipt,
        }
    }
}

pub fn hook_receipt_path(
    receipts_dir: &Path,
    task_id: &TaskId,
    generation: Option<u64>,
    hook_kind: HookKind,
) -> PathBuf {
    match generation {
        Some(g) => receipts_dir.join(format!(
            "{}-g{}-hook-{}.json",
            task_id.as_str(),
            g,
            hook_kind.as_str()
        )),
        None => receipts_dir.join(format!(
            "{}-cleanup-hook-{}.json",
            task_id.as_str(),
            hook_kind.as_str()
        )),
    }
}

fn resolve_posix_shell() -> PathBuf {
    let sh = Path::new("/bin/sh");
    if sh.is_file() {
        sh.to_path_buf()
    } else {
        PathBuf::from("sh")
    }
}

fn truncate_utf8(input: &str, max_bytes: usize) -> String {
    if input.len() <= max_bytes {
        return input.to_owned();
    }
    let mut end = max_bytes;
    while end > 0 && !input.is_char_boundary(end) {
        end -= 1;
    }
    let mut out = input[..end].to_owned();
    out.push_str("\n...[truncated]");
    out
}
