use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use chrono::Utc;
use clap::ValueEnum;
use serde::{Deserialize, Serialize};
use symphony_core::{
    AdapterRegistry, AgentError, BaseRef, BoxFuture, CleanupContext, DEFAULT_TEARDOWN_GRACE_MS,
    Dispatchability, ExecutionMode, InteractionDecision, Journal, JournalState, JournalTaskRecord,
    OperatorRetryRequest, ProfileName, ProgressEvent, ProjectDb, ProviderConfig, ProviderId,
    RecoveryPaths, ReloadAuthorizer, ReloadOutcome, RouteCheckOutcome, RoutePrecheck, Scheduler,
    SchedulerHandle, SupervisorEvent, SupervisorLaunchSpec, SupervisorProcess, Task, TaskId,
    TeardownReceipt, Tracker, TrackerError, TrackerId, TrackerKind, TrackerState, WorkerCommand,
    WorkerEvent, WorkerEventEnvelope, WorkerLaunch, WorkerSpawner, Workflow, WorkflowConfig,
    WorkflowFileFingerprint, WorktreeManager, WorktreeRecord, lock_path_for_task,
    receipt_path_for_generation, resolve_effective_mode,
};
use symphony_trackers::{
    CreateTaskOutcome, JiraTracker, LocalTracker, TaskInteractionOptions, validate_tracker_config,
};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::mpsc;
use tracing::{error, info, warn};

use crate::adapters::{RegistryRoutePrecheck, production_registry};
use crate::evidence::{ReviewRecord, find_reusable_passing_evidence};
use crate::ipc::{IpcRequest, IpcResponse};
use crate::logging::{MAX_FEEDBACK_BYTES, RotatingLogWriter, redact_and_bound, redact_secrets};
use crate::project::{ProjectLock, ProjectPaths, default_workspace_root};
use crate::views::{
    DecomposeView, LearnHintView, LogsView, ModeView, SNAPSHOT_MODE_LIVE, TaskAddView,
    TaskListView, TaskView, build_live_status_view, env_advisory_token_budget,
};
use crate::worker::{
    AutonomousWorker, VerificationRunOutcome, format_verification_feedback, run_verification_suite,
};

#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;

/// In-process / fixture worker behavior for Milestone B & C testing (launches zero Codex turns).
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum TestWorkerMode {
    /// Holds claimed generations in `Running` until canceled or stopped.
    Hold,
    /// Completes immediately into `HumanReview` with a deterministic test digest.
    CompleteReview,
    /// Emits a `Transient` failure immediately (exercises failure backoff).
    FailTransient,
    /// Launches real `symphony __worker-supervisor` child processes from `--fixture-spec`.
    SupervisedFixture,
}

/// Fixture specification for `TestWorkerMode::SupervisedFixture` (Milestone C integration).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SupervisedFixtureSpec {
    pub repo_dir: Option<PathBuf>,
    pub program: PathBuf,
    pub args: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(default = "default_fixture_grace_ms")]
    pub grace_period_ms: u64,
    #[serde(default)]
    pub pause_before_spawn_ms: Option<u64>,
    #[serde(default)]
    pub pause_before_session_ms: Option<u64>,
    #[serde(default)]
    pub pause_after_turn_before_commit_ms: Option<u64>,
    #[serde(default)]
    pub pause_after_reap_before_receipt_ms: Option<u64>,
    #[serde(default)]
    pub telemetry_file: Option<PathBuf>,
}

const fn default_fixture_grace_ms() -> u64 {
    DEFAULT_TEARDOWN_GRACE_MS
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct FixtureTelemetry {
    stage: String,
    task_id: String,
    generation: u64,
    worktree_path: PathBuf,
    supervisor_pid: Option<u32>,
    child_pid: Option<u32>,
    pgid: Option<u32>,
    receipt_path: Option<PathBuf>,
}

fn write_fixture_telemetry(path: &Path, telemetry: &FixtureTelemetry) {
    if let Ok(bytes) = serde_json::to_vec_pretty(telemetry) {
        let tmp = path.with_extension("tmp");
        if fs::write(&tmp, &bytes).is_ok() {
            let _ = fs::rename(&tmp, path);
        }
    }
}

/// Real worktree + `symphony __worker-supervisor` worker used by Milestone C service tests.
#[derive(Debug, Clone)]
pub struct SupervisedFixtureWorker {
    spec: SupervisedFixtureSpec,
    supervisor_bin: PathBuf,
    workspace_root: PathBuf,
    base_ref: BaseRef,
    locks_dir: PathBuf,
    receipts_dir: PathBuf,
    journal: Journal,
}

impl SupervisedFixtureWorker {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        spec: SupervisedFixtureSpec,
        supervisor_bin: PathBuf,
        workspace_root: PathBuf,
        base_ref: BaseRef,
        locks_dir: PathBuf,
        receipts_dir: PathBuf,
        journal: Journal,
    ) -> Self {
        Self {
            spec,
            supervisor_bin,
            workspace_root,
            base_ref,
            locks_dir,
            receipts_dir,
            journal,
        }
    }
}

impl WorkerSpawner for SupervisedFixtureWorker {
    fn spawn<'a>(
        &'a self,
        launch: WorkerLaunch,
        mut cmd_rx: mpsc::Receiver<WorkerCommand>,
        event_tx: mpsc::Sender<WorkerEventEnvelope>,
        _progress_tx: mpsc::Sender<ProgressEvent>,
    ) -> BoxFuture<'a, Result<(), AgentError>> {
        let spec = self.spec.clone();
        let supervisor_bin = self.supervisor_bin.clone();
        let workspace_root = self.workspace_root.clone();
        let base_ref = self.base_ref.clone();
        let locks_dir = self.locks_dir.clone();
        let receipts_dir = self.receipts_dir.clone();
        let journal = self.journal.clone();

        Box::pin(async move {
            tokio::spawn(async move {
                let emit_telemetry = |stage: &str,
                                      wt: &Path,
                                      sup_pid: Option<u32>,
                                      child_pid: Option<u32>,
                                      pgid: Option<u32>,
                                      rcpt: Option<PathBuf>| {
                    if let Some(tf) = &spec.telemetry_file {
                        write_fixture_telemetry(
                            tf,
                            &FixtureTelemetry {
                                stage: stage.to_owned(),
                                task_id: launch.task_id.as_str().to_owned(),
                                generation: launch.generation,
                                worktree_path: wt.to_path_buf(),
                                supervisor_pid: sup_pid,
                                child_pid,
                                pgid,
                                receipt_path: rcpt,
                            },
                        );
                    }
                };

                // 1. Prepare or reuse real task Git worktree (if repo_dir provided).
                let (worktree_path, base_commit, worktree_identity) =
                    if let Some(repo_dir) = &spec.repo_dir {
                        let existing_rec = launch
                            .worktree_identity
                            .as_deref()
                            .and_then(|raw| WorktreeRecord::from_identity_string(raw).ok());
                        let mgr = match WorktreeManager::new(repo_dir, &workspace_root) {
                            Ok(m) => m,
                            Err(err) => {
                                let _ = event_tx
                                    .send(WorkerEventEnvelope {
                                        tracker_id: launch.tracker_id,
                                        task_id: launch.task_id,
                                        generation: launch.generation,
                                        event: WorkerEvent::Blocked {
                                            reason: format!("worktree manager init failed: {err}"),
                                            fenced: false,
                                        },
                                    })
                                    .await;
                                return;
                            }
                        };
                        let rec = match mgr.prepare_worktree(
                            &launch.task_id,
                            &base_ref,
                            existing_rec.as_ref(),
                        ) {
                            Ok(r) => r,
                            Err(err) => {
                                let _ = event_tx
                                    .send(WorkerEventEnvelope {
                                        tracker_id: launch.tracker_id,
                                        task_id: launch.task_id,
                                        generation: launch.generation,
                                        event: WorkerEvent::Blocked {
                                            reason: format!("worktree prepare failed: {err}"),
                                            fenced: false,
                                        },
                                    })
                                    .await;
                                return;
                            }
                        };
                        let id_str = rec.to_identity_string().unwrap_or_default();
                        // Persist path, pinned base commit, and Git worktree registration BEFORE launch.
                        let _ = journal
                            .record_worktree_registration(
                                &launch.tracker_id,
                                &launch.task_id,
                                launch.generation,
                                rec.base_commit.clone(),
                                rec.worktree_path.clone(),
                                id_str.clone(),
                                Utc::now(),
                            )
                            .await;
                        (rec.worktree_path, Some(rec.base_commit), Some(id_str))
                    } else {
                        let wt = launch
                            .worktree_path
                            .clone()
                            .unwrap_or_else(|| workspace_root.join(launch.task_id.as_str()));
                        let _ = fs::create_dir_all(&wt);
                        (
                            wt,
                            launch.base_commit.clone(),
                            launch.worktree_identity.clone(),
                        )
                    };

                emit_telemetry("preparing", &worktree_path, None, None, None, None);

                // Optional pre-spawn pause (supports C2 Preparing cancellation & C3 pre-spawn crash).
                if let Some(pause_ms) = spec.pause_before_spawn_ms {
                    let sleep = tokio::time::sleep(Duration::from_millis(pause_ms));
                    tokio::pin!(sleep);
                    tokio::select! {
                        cmd = cmd_rx.recv() => {
                            let (was_canceled, was_shutdown) = classify_stop_cmd(cmd);
                            let _ = event_tx
                                .send(WorkerEventEnvelope {
                                    tracker_id: launch.tracker_id,
                                    task_id: launch.task_id,
                                    generation: launch.generation,
                                    event: WorkerEvent::TeardownComplete {
                                        receipt: None,
                                        was_canceled,
                                        was_shutdown,
                                    },
                                })
                                .await;
                            return;
                        }
                        () = &mut sleep => {}
                    }
                }

                // Transition to Running.
                let _ = event_tx
                    .send(WorkerEventEnvelope {
                        tracker_id: launch.tracker_id.clone(),
                        task_id: launch.task_id.clone(),
                        generation: launch.generation,
                        event: WorkerEvent::Prepared {
                            base_commit,
                            worktree_path: Some(worktree_path.clone()),
                            worktree_identity,
                        },
                    })
                    .await;

                // 2. Spawn real `symphony __worker-supervisor`.
                let Ok(lock_path) = lock_path_for_task(&locks_dir, &launch.task_id) else {
                    return;
                };
                let Ok(receipt_path) =
                    receipt_path_for_generation(&receipts_dir, &launch.task_id, launch.generation)
                else {
                    return;
                };

                let mut env = spec.env.clone();
                env.entry("PATH".to_owned())
                    .or_insert_with(|| "/usr/bin:/bin".to_owned());
                env.insert(
                    "SYMPHONY_TASK_ID".to_owned(),
                    launch.task_id.as_str().to_owned(),
                );
                env.insert(
                    "SYMPHONY_GENERATION".to_owned(),
                    launch.generation.to_string(),
                );

                let sup_spec = SupervisorLaunchSpec {
                    task_id: launch.task_id.clone(),
                    generation: launch.generation,
                    worktree_path: worktree_path.clone(),
                    lock_path,
                    receipt_path: receipt_path.clone(),
                    program: spec.program.clone(),
                    args: spec.args.clone(),
                    env,
                    clear_env: true,
                    grace_period_ms: spec.grace_period_ms,
                    timeout_ms: None,
                    pause_after_reap_before_receipt_ms: spec.pause_after_reap_before_receipt_ms,
                };

                let mut supervisor =
                    match SupervisorProcess::spawn(&supervisor_bin, &sup_spec).await {
                        Ok(s) => s,
                        Err(err) => {
                            let _ = event_tx
                                .send(WorkerEventEnvelope {
                                    tracker_id: launch.tracker_id,
                                    task_id: launch.task_id,
                                    generation: launch.generation,
                                    event: WorkerEvent::Failed {
                                        error: AgentError::Transient {
                                            message: format!("failed to spawn supervisor: {err}"),
                                        },
                                        teardown_receipt: None,
                                    },
                                })
                                .await;
                            return;
                        }
                    };

                let mut sup_pid = supervisor.pid();
                let mut child_pid = None;
                let mut pgid = None;
                let mut stop_requested: Option<(bool, bool)> = None;
                let mut final_receipt: Option<TeardownReceipt> = None;
                let mut session_sent = false;
                let mut spawn_pause_deadline: Option<tokio::time::Instant> = None;

                loop {
                    let current_pause_deadline = spawn_pause_deadline;
                    let pause_fut = async move {
                        match current_pause_deadline {
                            Some(dl) => tokio::time::sleep_until(dl).await,
                            None => std::future::pending::<()>().await,
                        }
                    };
                    tokio::pin!(pause_fut);

                    tokio::select! {
                        cmd = cmd_rx.recv(), if stop_requested.is_none() => {
                            let (was_canceled, was_shutdown) = classify_stop_cmd(cmd);
                            stop_requested = Some((was_canceled, was_shutdown));
                            let reason = if was_canceled { "operator cancel" } else { "service shutdown" };
                            let _ = supervisor.send_cancel(reason).await;
                        }
                        () = &mut pause_fut, if spawn_pause_deadline.is_some() && !session_sent => {
                            spawn_pause_deadline = None;
                            session_sent = true;
                            let _ = event_tx
                                .send(WorkerEventEnvelope {
                                    tracker_id: launch.tracker_id.clone(),
                                    task_id: launch.task_id.clone(),
                                    generation: launch.generation,
                                    event: WorkerEvent::SessionOpened {
                                        session_id: format!("sup-session-g{}", launch.generation),
                                        thread_id: Some(format!("sup-thread-g{}", launch.generation)),
                                    },
                                })
                                .await;
                            emit_telemetry("session_opened", &worktree_path, sup_pid, child_pid, pgid, None);
                        }
                        ev = supervisor.next_event() => {
                            match ev {
                                Ok(Some(SupervisorEvent::LockAcquired { supervisor_pid })) => {
                                    sup_pid = Some(supervisor_pid);
                                }
                                Ok(Some(SupervisorEvent::LockContended { lock_path })) => {
                                    let _ = supervisor.wait().await;
                                    let _ = event_tx
                                        .send(WorkerEventEnvelope {
                                            tracker_id: launch.tracker_id,
                                            task_id: launch.task_id,
                                            generation: launch.generation,
                                            event: WorkerEvent::Blocked {
                                                reason: format!(
                                                    "execution lock contended at `{}`",
                                                    lock_path.display()
                                                ),
                                                fenced: true,
                                            },
                                        })
                                        .await;
                                    return;
                                }
                                Ok(Some(SupervisorEvent::ChildSpawned {
                                    supervisor_pid,
                                    child_pid: cpid,
                                    pgid: cpgid,
                                })) => {
                                    sup_pid = Some(supervisor_pid);
                                    child_pid = Some(cpid);
                                    pgid = Some(cpgid);
                                    emit_telemetry("spawned", &worktree_path, sup_pid, child_pid, pgid, None);
                                    if let Some(ms) = spec.pause_before_session_ms {
                                        spawn_pause_deadline =
                                            Some(tokio::time::Instant::now() + Duration::from_millis(ms));
                                    } else {
                                        session_sent = true;
                                        let _ = event_tx
                                            .send(WorkerEventEnvelope {
                                                tracker_id: launch.tracker_id.clone(),
                                                task_id: launch.task_id.clone(),
                                                generation: launch.generation,
                                                event: WorkerEvent::SessionOpened {
                                                    session_id: format!("sup-session-g{}", launch.generation),
                                                    thread_id: Some(format!("sup-thread-g{}", launch.generation)),
                                                },
                                            })
                                            .await;
                                        emit_telemetry("session_opened", &worktree_path, sup_pid, child_pid, pgid, None);
                                    }
                                }
                                Ok(Some(SupervisorEvent::ChildReaped { .. })) => {
                                    emit_telemetry("child_reaped", &worktree_path, sup_pid, child_pid, pgid, None);
                                }
                                Ok(Some(SupervisorEvent::TeardownComplete { receipt })) => {
                                    emit_telemetry(
                                        "teardown_complete",
                                        &worktree_path,
                                        sup_pid,
                                        child_pid,
                                        pgid,
                                        Some(receipt.receipt_path.clone()),
                                    );
                                    final_receipt = Some(receipt);
                                    break;
                                }
                                Ok(Some(SupervisorEvent::TeardownUnconfirmed { reason })) => {
                                    let _ = supervisor.wait().await;
                                    let _ = event_tx
                                        .send(WorkerEventEnvelope {
                                            tracker_id: launch.tracker_id,
                                            task_id: launch.task_id,
                                            generation: launch.generation,
                                            event: WorkerEvent::Blocked {
                                                reason,
                                                fenced: true,
                                            },
                                        })
                                        .await;
                                    return;
                                }
                                Ok(Some(SupervisorEvent::ChildStdout { .. } | SupervisorEvent::ChildStderr { .. })) => {}
                                Ok(Some(SupervisorEvent::Error { message })) => {
                                    let _ = supervisor.wait().await;
                                    let _ = event_tx
                                        .send(WorkerEventEnvelope {
                                            tracker_id: launch.tracker_id,
                                            task_id: launch.task_id,
                                            generation: launch.generation,
                                            event: WorkerEvent::Failed {
                                                error: AgentError::Transient { message },
                                                teardown_receipt: None,
                                            },
                                        })
                                        .await;
                                    return;
                                }
                                Ok(None) | Err(_) => {
                                    break;
                                }
                            }
                        }
                    }
                }

                // Reap supervisor process itself so zero zombies leak.
                let _ = supervisor.wait().await;

                if let Some((was_canceled, was_shutdown)) = stop_requested {
                    let _ = event_tx
                        .send(WorkerEventEnvelope {
                            tracker_id: launch.tracker_id,
                            task_id: launch.task_id,
                            generation: launch.generation,
                            event: WorkerEvent::TeardownComplete {
                                receipt: final_receipt,
                                was_canceled,
                                was_shutdown,
                            },
                        })
                        .await;
                } else if let Some(receipt) = final_receipt {
                    if let Some(pause_ms) = spec.pause_after_turn_before_commit_ms {
                        emit_telemetry(
                            "turn_completed_before_commit",
                            &worktree_path,
                            sup_pid,
                            child_pid,
                            pgid,
                            Some(receipt.receipt_path.clone()),
                        );
                        tokio::time::sleep(Duration::from_millis(pause_ms)).await;
                    }
                    let _ = event_tx
                        .send(WorkerEventEnvelope {
                            tracker_id: launch.tracker_id.clone(),
                            task_id: launch.task_id.clone(),
                            generation: launch.generation,
                            event: WorkerEvent::ReadyForVerification {
                                summary: "supervised fixture completed".to_owned(),
                                teardown_receipt: Some(receipt),
                            },
                        })
                        .await;
                    let _ = event_tx
                        .send(WorkerEventEnvelope {
                            tracker_id: launch.tracker_id,
                            task_id: launch.task_id.clone(),
                            generation: launch.generation,
                            event: WorkerEvent::VerificationPassed {
                                worktree_content_digest: format!(
                                    "supervised-verified-{}-g{}",
                                    launch.task_id, launch.generation
                                ),
                                evidence_path: None,
                                summary: "supervised fixture passed".to_owned(),
                            },
                        })
                        .await;
                } else {
                    // Supervisor died abruptly without TeardownComplete -> fence!
                    let _ = event_tx
                        .send(WorkerEventEnvelope {
                            tracker_id: launch.tracker_id,
                            task_id: launch.task_id,
                            generation: launch.generation,
                            event: WorkerEvent::Blocked {
                                reason: "supervisor exited without confirmed teardown receipt"
                                    .to_owned(),
                                fenced: true,
                            },
                        })
                        .await;
                }
            });
            Ok(())
        })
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

/// Safe in-process test-only `WorkerSpawner` (launches zero external Codex processes).
#[derive(Debug, Clone)]
pub struct ScriptedServiceWorker {
    mode: TestWorkerMode,
    receipts_dir: PathBuf,
}

impl ScriptedServiceWorker {
    pub fn new(mode: TestWorkerMode, receipts_dir: PathBuf) -> Self {
        Self { mode, receipts_dir }
    }
}

impl WorkerSpawner for ScriptedServiceWorker {
    fn spawn<'a>(
        &'a self,
        launch: WorkerLaunch,
        mut cmd_rx: mpsc::Receiver<WorkerCommand>,
        event_tx: mpsc::Sender<WorkerEventEnvelope>,
        _progress_tx: mpsc::Sender<ProgressEvent>,
    ) -> BoxFuture<'a, Result<(), AgentError>> {
        let mode = self.mode;
        let receipts_dir = self.receipts_dir.clone();
        Box::pin(async move {
            tokio::spawn(async move {
                let worktree_path = launch.worktree_path.clone().unwrap_or_else(|| {
                    receipts_dir
                        .parent()
                        .unwrap_or(&receipts_dir)
                        .join("worktrees")
                        .join(launch.task_id.as_str())
                });

                let _ = event_tx
                    .send(WorkerEventEnvelope {
                        tracker_id: launch.tracker_id.clone(),
                        task_id: launch.task_id.clone(),
                        generation: launch.generation,
                        event: WorkerEvent::Prepared {
                            base_commit: launch.base_commit.clone(),
                            worktree_path: Some(worktree_path.clone()),
                            worktree_identity: Some(format!(
                                "test-worker:{}:g{}",
                                launch.task_id, launch.generation
                            )),
                        },
                    })
                    .await;

                match mode {
                    TestWorkerMode::Hold => {
                        let cmd = cmd_rx.recv().await;
                        let (was_canceled, was_shutdown) = match cmd {
                            Some(WorkerCommand::Cancel { .. }) => (true, false),
                            Some(WorkerCommand::Shutdown { .. }) | None => (false, true),
                            Some(WorkerCommand::InterruptTurn { .. })
                            | Some(WorkerCommand::ApplyModeChange { .. })
                            | Some(WorkerCommand::DeliverSessionMessage { .. }) => (false, false),
                        };
                        let receipt = TeardownReceipt {
                            task_id: launch.task_id.clone(),
                            generation: launch.generation,
                            worktree_path,
                            confirmed_at: Utc::now(),
                            exit_status: Some(0),
                            signal: None,
                            group_disappeared: true,
                            receipt_path: receipts_dir
                                .join(format!("{}-g{}.json", launch.task_id, launch.generation)),
                            receipt_sha256: None,
                        };
                        let _ = event_tx
                            .send(WorkerEventEnvelope {
                                tracker_id: launch.tracker_id,
                                task_id: launch.task_id,
                                generation: launch.generation,
                                event: WorkerEvent::TeardownComplete {
                                    receipt: Some(receipt),
                                    was_canceled,
                                    was_shutdown,
                                },
                            })
                            .await;
                    }
                    TestWorkerMode::CompleteReview => {
                        let receipt = TeardownReceipt {
                            task_id: launch.task_id.clone(),
                            generation: launch.generation,
                            worktree_path: worktree_path.clone(),
                            confirmed_at: Utc::now(),
                            exit_status: Some(0),
                            signal: None,
                            group_disappeared: true,
                            receipt_path: receipts_dir
                                .join(format!("{}-g{}.json", launch.task_id, launch.generation)),
                            receipt_sha256: None,
                        };
                        let _ = event_tx
                            .send(WorkerEventEnvelope {
                                tracker_id: launch.tracker_id.clone(),
                                task_id: launch.task_id.clone(),
                                generation: launch.generation,
                                event: WorkerEvent::ReadyForVerification {
                                    summary: "test worker ready for verification".to_owned(),
                                    teardown_receipt: Some(receipt),
                                },
                            })
                            .await;
                        let _ = event_tx
                            .send(WorkerEventEnvelope {
                                tracker_id: launch.tracker_id,
                                task_id: launch.task_id.clone(),
                                generation: launch.generation,
                                event: WorkerEvent::VerificationPassed {
                                    worktree_content_digest: format!(
                                        "test-verified-{}-g{}",
                                        launch.task_id, launch.generation
                                    ),
                                    evidence_path: None,
                                    summary: "test worker verification passed".to_owned(),
                                },
                            })
                            .await;
                    }
                    TestWorkerMode::FailTransient | TestWorkerMode::SupervisedFixture => {
                        let _ = event_tx
                            .send(WorkerEventEnvelope {
                                tracker_id: launch.tracker_id,
                                task_id: launch.task_id,
                                generation: launch.generation,
                                event: WorkerEvent::Failed {
                                    error: AgentError::Transient {
                                        message: "scripted transient test failure".to_owned(),
                                    },
                                    teardown_receipt: None,
                                },
                            })
                            .await;
                    }
                }
            });
            Ok(())
        })
    }
}

/// Always-eligible route check used by the scripted test worker.
struct FixtureWorkerPrecheck;

impl RoutePrecheck for FixtureWorkerPrecheck {
    fn check_route<'a>(
        &'a self,
        _workflow: &'a WorkflowConfig,
        _provider: &'a ProviderId,
        _config: &'a ProviderConfig,
        _mode: ExecutionMode,
    ) -> BoxFuture<'a, RouteCheckOutcome> {
        Box::pin(async {
            RouteCheckOutcome::Eligible {
                execution: None,
                limits: None,
            }
        })
    }
}

/// Check the expanded workflow against the same registry used at dispatch.
struct RegistryReloadAuthorizer {
    repo_dir: PathBuf,
    adapters: RegistryRoutePrecheck,
}

impl ReloadAuthorizer for RegistryReloadAuthorizer {
    fn authorize_reload<'a>(
        &'a self,
        old: &'a WorkflowConfig,
        new: &'a WorkflowConfig,
        _expansion_reasons: &'a [String],
    ) -> BoxFuture<'a, std::result::Result<(), String>> {
        Box::pin(async move {
            validate_tracker_config(&new.tracker).map_err(|err| {
                format!(
                    "tracker `{}` validation failed during reload: {err}",
                    new.tracker.kind
                )
            })?;
            if old.tracker.kind != new.tracker.kind {
                return Err(format!(
                    "changing tracker.kind from `{}` to `{}` requires restarting the service",
                    old.tracker.kind, new.tracker.kind
                ));
            }
            if old.tracker.settings != new.tracker.settings {
                return Err(
                    "changing tracker settings on live reload requires restarting the service"
                        .to_owned(),
                );
            }
            if old.workspace.root != new.workspace.root {
                WorktreeManager::new(&self.repo_dir, &new.workspace.root).map_err(|err| {
                    format!(
                        "workspace.root `{}` validation failed during reload authorization: {err}",
                        new.workspace.root.display()
                    )
                })?;
            }
            let project_mode = new.interaction.mode.unwrap_or(ExecutionMode::Auto);
            for provider in symphony_core::reload::reload_providers_to_check(old, new) {
                let config = &new.providers[&provider];
                let mode = config
                    .allowed_modes
                    .as_ref()
                    .filter(|_| !config.allows_mode(project_mode))
                    .and_then(|modes| modes.first().copied())
                    .unwrap_or(project_mode);
                match self
                    .adapters
                    .check_route(new, &provider, config, mode)
                    .await
                {
                    RouteCheckOutcome::Eligible {
                        execution: Some(_), ..
                    } => {}
                    RouteCheckOutcome::Ineligible { reason, .. }
                    | RouteCheckOutcome::Transient { reason } => {
                        return Err(format!(
                            "provider `{provider}` reload authorization rejected: {reason}"
                        ));
                    }
                    RouteCheckOutcome::Eligible { .. } => {
                        return Err(format!(
                            "provider `{provider}` reload authorization returned no execution evidence"
                        ));
                    }
                }
            }
            Ok(())
        })
    }
}

#[derive(Clone)]
enum ServiceTracker {
    Local(Arc<LocalTracker>),
    Jira(Arc<JiraTracker>),
}

impl Tracker for ServiceTracker {
    fn tracker_id(&self) -> &TrackerId {
        match self {
            Self::Local(t) => t.tracker_id(),
            Self::Jira(t) => t.tracker_id(),
        }
    }

    fn by_states<'a>(
        &'a self,
        states: &'a [TrackerState],
    ) -> BoxFuture<'a, std::result::Result<Vec<Task>, TrackerError>> {
        match self {
            Self::Local(t) => t.by_states(states),
            Self::Jira(t) => t.by_states(states),
        }
    }

    fn by_ids<'a>(
        &'a self,
        ids: &'a [TaskId],
    ) -> BoxFuture<'a, std::result::Result<Vec<Task>, TrackerError>> {
        match self {
            Self::Local(t) => t.by_ids(ids),
            Self::Jira(t) => t.by_ids(ids),
        }
    }

    fn retained_plan_worktrees(
        &self,
    ) -> BoxFuture<'_, std::result::Result<std::collections::HashSet<TaskId>, TrackerError>> {
        match self {
            Self::Local(t) => t.retained_plan_worktrees(),
            Self::Jira(t) => t.retained_plan_worktrees(),
        }
    }

    fn plan_dependencies<'a>(
        &'a self,
        task_id: &'a TaskId,
    ) -> BoxFuture<'a, std::result::Result<Vec<TaskId>, TrackerError>> {
        match self {
            Self::Local(t) => t.plan_dependencies(task_id),
            Self::Jira(t) => t.plan_dependencies(task_id),
        }
    }

    fn local_tx_hook(&self) -> Option<Arc<dyn symphony_core::LocalTrackerTxHook>> {
        match self {
            Self::Local(t) => t.local_tx_hook(),
            Self::Jira(t) => t.local_tx_hook(),
        }
    }
}

impl ServiceTracker {
    fn from_workflow_and_db(workflow: &Workflow, db: ProjectDb) -> Result<Self> {
        match workflow.config.tracker.kind {
            TrackerKind::Local => Ok(Self::Local(Arc::new(
                LocalTracker::new(db).context("failed to initialize local tracker")?,
            ))),
            TrackerKind::Jira => Ok(Self::Jira(Arc::new(
                JiraTracker::from_tracker_config(&workflow.config.tracker)
                    .context("failed to initialize Jira tracker")?,
            ))),
        }
    }

    fn kind(&self) -> TrackerKind {
        match self {
            Self::Local(_) => TrackerKind::Local,
            Self::Jira(_) => TrackerKind::Jira,
        }
    }

    fn require_local(&self, op: &str) -> std::result::Result<&Arc<LocalTracker>, IpcResponse> {
        match self {
            Self::Local(local) => Ok(local),
            Self::Jira(_) => Err(IpcResponse::err(
                "unsupported_tracker_operation",
                false,
                format!(
                    "`{op}` is only supported for the local tracker; the Jira tracker is read-only"
                ),
            )),
        }
    }

    async fn resolve_task_id(
        &self,
        reference: &str,
        journal: &Journal,
    ) -> std::result::Result<TaskId, TrackerError> {
        match self {
            Self::Local(local) => local.resolve_task_id(reference).await,
            Self::Jira(jira) => {
                if let Some(task) = jira.cached_task(reference) {
                    return Ok(task.id);
                }
                if let Some(task_id) = TaskId::new(reference.trim())
                    && journal
                        .get_task(jira.tracker_id(), &task_id)
                        .await
                        .ok()
                        .flatten()
                        .is_some()
                {
                    return Ok(task_id);
                }
                Err(TrackerError::NotFound {
                    task_id: reference.to_owned(),
                })
            }
        }
    }

    async fn get_task_view_record(
        &self,
        reference: &str,
        journal: &Journal,
    ) -> std::result::Result<Task, TrackerError> {
        match self {
            Self::Local(local) => local.get_task(reference).await,
            Self::Jira(jira) => {
                if let Some(task) = jira.cached_task(reference) {
                    return Ok(task);
                }
                if let Some(task_id) = TaskId::new(reference.trim())
                    && let Some(jrec) = journal
                        .get_task(jira.tracker_id(), &task_id)
                        .await
                        .ok()
                        .flatten()
                {
                    return Ok(synthesize_task_from_journal(&jrec));
                }
                Err(TrackerError::NotFound {
                    task_id: reference.to_owned(),
                })
            }
        }
    }
}

pub(crate) fn synthesize_task_from_journal(jrec: &JournalTaskRecord) -> Task {
    let state = match jrec.state {
        JournalState::Done => TrackerState::Done,
        JournalState::Canceled => TrackerState::Canceled,
        _ => TrackerState::Open,
    };
    let dispatchability = match state {
        TrackerState::Open => Dispatchability::Eligible,
        TrackerState::Done => Dispatchability::Ineligible {
            reason: "task is already Done".to_owned(),
        },
        TrackerState::Canceled => Dispatchability::Ineligible {
            reason: "task is Canceled".to_owned(),
        },
    };
    Task {
        tracker_id: jrec.tracker_id.clone(),
        id: jrec.task_id.clone(),
        identifier: jrec.task_id.as_str().to_owned(),
        title: format!("Task {}", jrec.task_id),
        description: None,
        state,
        revision: jrec.tracker_revision_at_claim.unwrap_or(0),
        created_at: None,
        updated_at: Some(jrec.updated_at),
        priority: None,
        labels: Vec::new(),
        provider: jrec.pinned_route.as_ref().map(|r| r.provider.clone()),
        category: None,
        dependencies: Vec::new(),
        chain: None,
        dispatchability,
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct PersistedTrackerState {
    pub kind: TrackerKind,
    pub tracker_id: String,
}

fn write_tracker_state(state_dir: &Path, kind: TrackerKind, tracker_id: &TrackerId) {
    let payload = PersistedTrackerState {
        kind,
        tracker_id: tracker_id.as_str().to_owned(),
    };
    let temporary = state_dir.join("tracker-state.json.tmp");
    let durable = state_dir.join("tracker-state.json");
    if let Ok(encoded) = serde_json::to_string(&payload)
        && fs::write(&temporary, encoded).is_ok()
    {
        let _ = fs::rename(&temporary, &durable);
    }
}

pub(crate) fn read_tracker_state(state_dir: &Path) -> Option<PersistedTrackerState> {
    let raw = fs::read_to_string(state_dir.join("tracker-state.json")).ok()?;
    serde_json::from_str(&raw).ok()
}

#[derive(Clone)]
struct ServiceContext {
    registry: AdapterRegistry,
    workflow: Arc<std::sync::RwLock<Arc<Workflow>>>,
    supervisor_bin: PathBuf,
    is_autonomous: bool,
    logger: Arc<RotatingLogWriter>,
}

impl ServiceContext {
    fn current_workflow(&self) -> Arc<Workflow> {
        self.workflow
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
}

/// Runs the foreground Symphony service:
/// 1. Acquires the exclusive OS project lock BEFORE binding socket or dispatching work.
/// 2. Validates the startup workflow snapshot.
/// 3. Opens the shared SQLite DB, journal, and local tracker.
/// 4. Binds the private Unix control socket (`0o600`).
/// 5. Runs the deterministic scheduler loop, socket RPC handler, and SIGINT/SIGTERM handler.
pub async fn run_service(
    paths: ProjectPaths,
    workflow_path: PathBuf,
    worker_mode: Option<TestWorkerMode>,
    fixture_spec_path: Option<PathBuf>,
) -> Result<()> {
    run_service_with_registry(
        paths,
        workflow_path,
        worker_mode,
        fixture_spec_path,
        production_registry(),
    )
    .await
}

pub(crate) async fn run_service_with_registry(
    paths: ProjectPaths,
    workflow_path: PathBuf,
    worker_mode: Option<TestWorkerMode>,
    fixture_spec_path: Option<PathBuf>,
    registry: AdapterRegistry,
) -> Result<()> {
    paths.ensure_dirs()?;

    // 1. Acquire exclusive OS project lock BEFORE binding socket or launching any worker.
    let Some(_project_lock) = ProjectLock::try_acquire(&paths.lock_path)? else {
        bail!(
            "another symphony service already holds the project lock `{}`; refusing to start competing scheduler",
            paths.lock_path.display()
        );
    };

    // 2. Validate workflow snapshot and tracker configuration before dispatch.
    let workflow = Arc::new(
        Workflow::load(&workflow_path)
            .with_context(|| format!("failed to load workflow `{}`", workflow_path.display()))?
            .with_default_workspace_root(&default_workspace_root(&paths.state_dir)),
    );
    validate_tracker_config(&workflow.config.tracker).with_context(|| {
        format!(
            "invalid tracker configuration for kind `{}`",
            workflow.config.tracker.kind
        )
    })?;

    // 3. Open shared SQLite DB, journal, and configured tracker.
    let db = ProjectDb::open(&paths.db_path).with_context(|| {
        format!(
            "failed to open project database `{}`",
            paths.db_path.display()
        )
    })?;
    let journal = Journal::new(db.clone()).context("failed to initialize runtime journal")?;
    let tracker = ServiceTracker::from_workflow_and_db(&workflow, db)?;
    let shared_tracker = Arc::new(tracker.clone());
    write_tracker_state(&paths.state_dir, tracker.kind(), tracker.tracker_id());
    let logger = Arc::new(RotatingLogWriter::new(
        paths.project_id.clone(),
        paths.logs_dir.clone(),
    ));
    let supervisor_bin = std::env::current_exe()
        .context("failed to resolve current symphony executable for supervisor")?;

    // 4. Only the lock holder may remove a stale socket and bind the private control socket.
    crate::project::validate_socket_path(&paths.socket_path)?;
    if paths.socket_path.exists() {
        let _ = fs::remove_file(&paths.socket_path);
    }
    let listener = UnixListener::bind(&paths.socket_path).with_context(|| {
        format!(
            "failed to bind private control socket `{}`",
            paths.socket_path.display()
        )
    })?;
    #[cfg(unix)]
    {
        fs::set_permissions(&paths.socket_path, fs::Permissions::from_mode(0o600)).with_context(
            || {
                format!(
                    "failed to set 0o600 permissions on `{}`",
                    paths.socket_path.display()
                )
            },
        )?;
    }

    // 5. Start scheduler actor with disk-lock + durable-receipt startup recovery.
    let recovery_paths = RecoveryPaths::new(paths.locks_dir.clone(), paths.receipts_dir.clone());
    let pause_before_remove_ms = std::env::var("SYMPHONY_CLEANUP_PAUSE_BEFORE_REMOVE_MS")
        .ok()
        .and_then(|raw| raw.trim().parse::<u64>().ok())
        .filter(|&v| v > 0);
    let auth_file = codex_auth_file(|key| std::env::var_os(key));

    let (handle, scheduler_task) = match worker_mode {
        None => {
            let repo_dir = resolve_service_repo_dir(&workflow_path)?;
            let adapters = RegistryRoutePrecheck::new(registry.clone(), auth_file);
            let spawner = Arc::new(AutonomousWorker::new(
                workflow.clone(),
                repo_dir.clone(),
                supervisor_bin.clone(),
                paths.locks_dir.clone(),
                paths.receipts_dir.clone(),
                paths.evidence_dir.clone(),
                shared_tracker.clone(),
                journal.clone(),
                logger.clone(),
                adapters.clone(),
            ));
            let (scheduler, handle) = Scheduler::new(
                workflow.config.clone(),
                workflow.digest.clone(),
                shared_tracker.clone(),
                journal.clone(),
                spawner,
                Arc::new(adapters.clone()),
            );
            let reload_authorizer = Arc::new(RegistryReloadAuthorizer {
                repo_dir: repo_dir.clone(),
                adapters: adapters.clone(),
            });
            let cleanup_ctx = CleanupContext {
                repo_dir,
                workspace_root: workflow.config.workspace.root.clone(),
                locks_dir: paths.locks_dir.clone(),
                receipts_dir: paths.receipts_dir.clone(),
                supervisor_bin: supervisor_bin.clone(),
                profile: ProfileName::required(),
                workflow_digest: workflow.digest.clone(),
                hooks: workflow.config.hooks.clone(),
                pause_before_remove_ms,
            };
            let scheduler = scheduler
                .with_recovery_paths(recovery_paths)
                .with_workflow(workflow.clone())
                .with_reload_authorizer(reload_authorizer)
                .with_cleanup_context(cleanup_ctx);
            (handle, tokio::spawn(scheduler.run()))
        }
        Some(TestWorkerMode::SupervisedFixture) => {
            let spec_path = fixture_spec_path.ok_or_else(|| {
                anyhow::anyhow!(
                    "--fixture-spec <PATH> is required when --test-worker=supervised-fixture"
                )
            })?;
            let raw = fs::read_to_string(&spec_path).with_context(|| {
                format!("failed to read fixture spec `{}`", spec_path.display())
            })?;
            let fixture_spec: SupervisedFixtureSpec =
                serde_json::from_str(&raw).with_context(|| {
                    format!("failed to parse fixture spec `{}`", spec_path.display())
                })?;
            let fixture_repo_dir = fixture_spec.repo_dir.clone();
            let spawner = Arc::new(SupervisedFixtureWorker::new(
                fixture_spec,
                supervisor_bin.clone(),
                workflow.config.workspace.root.clone(),
                workflow.config.workspace.base_ref.clone(),
                paths.locks_dir.clone(),
                paths.receipts_dir.clone(),
                journal.clone(),
            ));
            let (scheduler, handle) = Scheduler::new(
                workflow.config.clone(),
                workflow.digest.clone(),
                shared_tracker.clone(),
                journal.clone(),
                spawner,
                Arc::new(FixtureWorkerPrecheck),
            );
            let mut scheduler = scheduler
                .with_recovery_paths(recovery_paths)
                .with_workflow(workflow.clone());
            if let Some(repo_dir) = fixture_repo_dir {
                scheduler = scheduler.with_cleanup_context(CleanupContext {
                    repo_dir,
                    workspace_root: workflow.config.workspace.root.clone(),
                    locks_dir: paths.locks_dir.clone(),
                    receipts_dir: paths.receipts_dir.clone(),
                    supervisor_bin: supervisor_bin.clone(),
                    profile: ProfileName::required(),
                    workflow_digest: workflow.digest.clone(),
                    hooks: workflow.config.hooks.clone(),
                    pause_before_remove_ms,
                });
            }
            (handle, tokio::spawn(scheduler.run()))
        }
        Some(mode) => {
            let spawner = Arc::new(ScriptedServiceWorker::new(mode, paths.receipts_dir.clone()));
            let (scheduler, handle) = Scheduler::new(
                workflow.config.clone(),
                workflow.digest.clone(),
                shared_tracker.clone(),
                journal.clone(),
                spawner,
                Arc::new(FixtureWorkerPrecheck),
            );
            let scheduler = scheduler
                .with_recovery_paths(recovery_paths)
                .with_workflow(workflow.clone());
            (handle, tokio::spawn(scheduler.run()))
        }
    };

    let shared_workflow = Arc::new(std::sync::RwLock::new(workflow.clone()));
    let svc_ctx = ServiceContext {
        registry: registry.clone(),
        workflow: shared_workflow.clone(),
        supervisor_bin,
        is_autonomous: worker_mode.is_none(),
        logger: logger.clone(),
    };

    write_security_snapshot(&paths.state_dir, &workflow, &registry);

    // 6. Spawn background workflow watcher polling file fingerprint every 150ms.
    let watcher_task = spawn_workflow_watcher(
        workflow_path.clone(),
        handle.clone(),
        shared_workflow,
        logger.clone(),
        paths.state_dir.clone(),
        registry,
    );

    logger.write_event(
        None,
        None,
        None,
        None,
        "info",
        "service_started",
        &format!(
            "symphony service started (autonomous={}, workflow_digest={})",
            svc_ctx.is_autonomous, workflow.digest
        ),
    );

    info!(
        project_id = %paths.project_id,
        state_dir = %paths.state_dir.display(),
        socket = %paths.socket_path.display(),
        workflow_digest = %workflow.digest,
        "symphony service started"
    );

    let (stop_tx, mut stop_rx) = mpsc::channel::<String>(4);

    // Handle SIGINT and SIGTERM through the exact same graceful shutdown path as `stop`.
    #[cfg(unix)]
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .context("failed to install SIGTERM handler")?;

    let shutdown_reason = loop {
        tokio::select! {
            accept_res = listener.accept() => {
                match accept_res {
                    Ok((stream, _addr)) => {
                        let tracker = tracker.clone();
                        let journal = journal.clone();
                        let handle = handle.clone();
                        let paths = paths.clone();
                        let svc_ctx = svc_ctx.clone();
                        let stop_tx = stop_tx.clone();
                        tokio::spawn(async move {
                            if let Err(err) = handle_ipc_connection(
                                stream,
                                paths,
                                tracker,
                                journal,
                                handle,
                                svc_ctx,
                                stop_tx,
                            )
                            .await
                            {
                                warn!(error = %err, "IPC connection handler error");
                            }
                        });
                    }
                    Err(err) => {
                        error!(error = %err, "Unix socket accept failed");
                    }
                }
            }
            Some(reason) = stop_rx.recv() => {
                break reason;
            }
            _ = tokio::signal::ctrl_c() => {
                break "SIGINT".to_owned();
            }
            _ = async {
                #[cfg(unix)]
                {
                    let _ = sigterm.recv().await;
                }
                #[cfg(not(unix))]
                {
                    std::future::pending::<()>().await;
                }
            } => {
                break "SIGTERM".to_owned();
            }
        }
    };

    info!(reason = %shutdown_reason, "symphony service shutting down");
    logger.write_event(
        None,
        None,
        None,
        None,
        "info",
        "service_stopping",
        &format!("symphony service shutting down: {shutdown_reason}"),
    );

    // Abort background workflow watcher cleanly before shutting down scheduler.
    watcher_task.abort();

    // Ensure scheduler shuts down cleanly if triggered by signal rather than IPC Stop.
    let _ = handle.shutdown(shutdown_reason).await;
    let _ = scheduler_task.await;

    // Remove control socket before releasing lock; NEVER unlink `project.lock`.
    let _ = fs::remove_file(&paths.socket_path);
    Ok(())
}

#[derive(PartialEq, Eq)]
enum WatcherProbeState {
    Present(WorkflowFileFingerprint),
    Error(String),
}

fn configured_security(
    registry: &AdapterRegistry,
    workflow: &Workflow,
) -> crate::adapters::ProviderSecurityReports {
    crate::adapters::security_reports(registry, &workflow.config)
}

fn write_security_snapshot(
    state_dir: &std::path::Path,
    workflow: &Workflow,
    registry: &AdapterRegistry,
) {
    let snapshot = serde_json::json!({
        "version": 1,
        "workflow_digest": workflow.digest,
        "providers": configured_security(registry, workflow),
    });
    let temporary = state_dir.join("provider-security.json.tmp");
    let durable = state_dir.join("provider-security.json");
    if let Err(error) = std::fs::write(&temporary, snapshot.to_string())
        .and_then(|()| std::fs::rename(&temporary, &durable))
    {
        tracing::warn!(%error, "could not persist provider security report");
    }
}

/// Codex login copied into the private Codex home: `SYMPHONY_CODEX_AUTH_FILE` when set,
/// else `${CODEX_HOME:-$HOME/.codex}/auth.json` when that file exists.
pub(crate) fn codex_auth_file(var: impl Fn(&str) -> Option<std::ffi::OsString>) -> Option<PathBuf> {
    let set = |key: &str| var(key).filter(|v| !v.is_empty()).map(PathBuf::from);
    if let Some(explicit) = set("SYMPHONY_CODEX_AUTH_FILE") {
        return Some(explicit);
    }
    let home = set("CODEX_HOME").or_else(|| set("HOME").map(|home| home.join(".codex")))?;
    Some(home.join("auth.json")).filter(|path| path.is_file())
}

pub(crate) fn read_security_snapshot(paths: &ProjectPaths, status: &mut crate::views::StatusView) {
    let snapshot = std::fs::read(paths.state_dir.join("provider-security.json"))
        .ok()
        .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok());
    if let Some(mut snapshot) = snapshot
        && snapshot["version"] == 1
        && snapshot["workflow_digest"].as_str() == status.workflow_digest.as_deref()
    {
        status.provider_security =
            serde_json::from_value(snapshot["providers"].take()).unwrap_or_default();
    } else if let Ok(workflow) = Workflow::load(&paths.workflow_path)
        && status
            .workflow_digest
            .as_deref()
            .is_none_or(|digest| digest == workflow.digest.as_str())
    {
        status.provider_security = configured_security(&production_registry(), &workflow);
    }
}

fn spawn_workflow_watcher(
    workflow_path: PathBuf,
    handle: SchedulerHandle,
    shared_workflow: Arc<std::sync::RwLock<Arc<Workflow>>>,
    logger: Arc<RotatingLogWriter>,
    state_dir: PathBuf,
    registry: AdapterRegistry,
) -> tokio::task::JoinHandle<()> {
    let initial_state = match WorkflowFileFingerprint::probe(&workflow_path) {
        Ok(fp) => WatcherProbeState::Present(fp),
        Err(err) => WatcherProbeState::Error(format!(
            "failed to probe workflow `{}`: {err}",
            workflow_path.display()
        )),
    };

    tokio::spawn(async move {
        let mut last_state = initial_state;
        let mut interval = tokio::time::interval(Duration::from_millis(150));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // Consume the immediate first tick so polling begins after 150ms.
        interval.tick().await;

        loop {
            interval.tick().await;
            let current_state = match WorkflowFileFingerprint::probe(&workflow_path) {
                Ok(fp) => WatcherProbeState::Present(fp),
                Err(err) => WatcherProbeState::Error(format!(
                    "failed to probe workflow `{}`: {err}",
                    workflow_path.display()
                )),
            };

            if current_state == last_state {
                continue;
            }
            last_state = current_state;

            let (candidate, candidate_copy) = match &last_state {
                WatcherProbeState::Error(err_msg) => (Err(err_msg.clone()), None),
                WatcherProbeState::Present(_) => match Workflow::load(&workflow_path) {
                    Ok(loaded) => {
                        let loaded =
                            loaded.with_default_workspace_root(&default_workspace_root(&state_dir));
                        if let Err(err) = validate_tracker_config(&loaded.config.tracker) {
                            let msg = format!(
                                "invalid tracker configuration for kind `{}`: {err}",
                                loaded.config.tracker.kind
                            );
                            (Err(msg), None)
                        } else {
                            let copy = Arc::new(loaded.clone());
                            (Ok(loaded), Some(copy))
                        }
                    }
                    Err(err) => (
                        Err(format!(
                            "failed to load workflow `{}`: {err}",
                            workflow_path.display()
                        )),
                        None,
                    ),
                },
            };

            match handle.reload_workflow(candidate).await {
                Ok(ReloadOutcome::Published {
                    old_digest,
                    new_digest,
                    reauthorized,
                }) => {
                    if let Some(wf) = candidate_copy {
                        write_security_snapshot(&state_dir, &wf, &registry);
                        *shared_workflow.write().unwrap_or_else(|e| e.into_inner()) = wf;
                    }
                    logger.write_event(
                        None,
                        None,
                        None,
                        None,
                        "info",
                        "workflow_reloaded",
                        &format!(
                            "reloaded workflow (old_digest={old_digest}, new_digest={new_digest}, reauthorized={reauthorized})"
                        ),
                    );
                }
                Ok(ReloadOutcome::Unchanged) => {}
                Ok(ReloadOutcome::RejectedInvalid {
                    active_digest,
                    error,
                }) => {
                    logger.write_event(
                        None,
                        None,
                        None,
                        None,
                        "warn",
                        "workflow_reload_rejected_invalid",
                        &format!(
                            "workflow reload rejected (keeping active_digest={active_digest}): {}",
                            redact_secrets(&error)
                        ),
                    );
                }
                Ok(ReloadOutcome::RejectedUnauthorized {
                    active_digest,
                    reasons,
                    error,
                }) => {
                    logger.write_event(
                        None,
                        None,
                        None,
                        None,
                        "warn",
                        "workflow_reload_rejected_unauthorized",
                        &format!(
                            "workflow reload requires authorization (keeping active_digest={active_digest}, reasons=[{}]): {}",
                            reasons.join("; "),
                            redact_secrets(&error)
                        ),
                    );
                }
                Err(_) => {
                    // Scheduler has stopped.
                    break;
                }
            }
        }
    })
}

fn resolve_service_repo_dir(workflow_path: &Path) -> Result<PathBuf> {
    let cwd = std::env::current_dir().context("failed to read current working directory")?;
    if is_git_dir_candidate(&cwd) {
        return Ok(cwd);
    }
    if let Some(parent) = workflow_path.parent()
        && !parent.as_os_str().is_empty()
        && is_git_dir_candidate(parent)
    {
        return Ok(parent.to_path_buf());
    }
    Ok(cwd)
}

fn is_git_dir_candidate(dir: &Path) -> bool {
    std::process::Command::new("/usr/bin/git")
        .args([
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "core.fsmonitor=false",
            "-C",
        ])
        .arg(dir)
        .args(["rev-parse", "--git-common-dir"])
        .output()
        .is_ok_and(|o| o.status.success())
}

async fn handle_ipc_connection(
    stream: UnixStream,
    paths: ProjectPaths,
    tracker: ServiceTracker,
    journal: Journal,
    handle: SchedulerHandle,
    svc_ctx: ServiceContext,
    stop_tx: mpsc::Sender<String>,
) -> Result<()> {
    let (reader, mut writer) = stream.into_split();
    let mut line = String::new();
    let mut buf_reader = BufReader::new(reader);
    let n = buf_reader.read_line(&mut line).await?;
    if n == 0 {
        return Ok(());
    }

    let req: IpcRequest = match serde_json::from_str(&line) {
        Ok(r) => r,
        Err(err) => {
            let resp = IpcResponse::err("invalid_request", false, err.to_string());
            write_response(&mut writer, &resp).await?;
            return Ok(());
        }
    };

    let (resp, trigger_stop) =
        dispatch_ipc(req, &paths, &tracker, &journal, &handle, &svc_ctx).await;
    write_response(&mut writer, &resp).await?;
    if let Some(reason) = trigger_stop {
        let _ = stop_tx.send(reason).await;
    }
    Ok(())
}

async fn write_response(
    writer: &mut tokio::net::unix::OwnedWriteHalf,
    resp: &IpcResponse,
) -> Result<()> {
    let mut encoded = serde_json::to_string(resp)?;
    encoded.push('\n');
    writer.write_all(encoded.as_bytes()).await?;
    writer.shutdown().await?;
    Ok(())
}

/// Completes setup for a task created with a setup hold. The hold in `local_tasks.control_json`
/// keeps the scheduler from claiming/dispatching the task before metadata commits. Init +
/// setup-hold release commit in ONE SQLite transaction via `LocalTrackerTxHook`, using the
/// persisted original interaction options.
async fn finish_task_setup(
    local: &LocalTracker,
    journal: &Journal,
    svc_ctx: &ServiceContext,
    outcome: CreateTaskOutcome,
) -> std::result::Result<(Task, Option<JournalTaskRecord>), IpcResponse> {
    if outcome.task.state != TrackerState::Open || !outcome.setup_pending {
        return Ok((outcome.task, None));
    }
    let persisted = outcome.interaction;
    let meta = journal.get_service_meta().await.unwrap_or_default();
    let wf_mode = svc_ctx.current_workflow().config.interaction.mode;
    let resolved = resolve_effective_mode(
        persisted.mode,
        meta.project_mode.or(wf_mode),
        meta.global_mode,
    );
    let jrec = journal
        .initialize_task_interaction_atomic(
            local.tracker_id(),
            &outcome.task.id,
            persisted.mode,
            resolved.mode,
            persisted.owner.unwrap_or_default(),
            persisted.parent_task_id,
            persisted.workspace_key,
            Utc::now(),
            local.local_tx_hook(),
        )
        .await
        .map_err(journal_err_to_ipc)?;
    let task = local
        .get_task(outcome.task.id.as_str())
        .await
        .map_err(tracker_err_to_ipc)?;
    Ok((task, Some(jrec)))
}

async fn dispatch_ipc(
    req: IpcRequest,
    paths: &ProjectPaths,
    tracker: &ServiceTracker,
    journal: &Journal,
    handle: &SchedulerHandle,
    svc_ctx: &ServiceContext,
) -> (IpcResponse, Option<String>) {
    match req {
        IpcRequest::Status => match handle.status().await {
            Ok(sched_status) => {
                let views = build_task_views_live(tracker, journal, None).await;
                match views {
                    Ok(views) => {
                        let now = Utc::now();
                        let mut status = build_live_status_view(
                            paths.project_id.clone(),
                            paths.state_dir.to_string_lossy().into_owned(),
                            sched_status,
                            &views,
                        );
                        let workflow = svc_ctx.current_workflow();
                        if status.workflow_digest.as_deref() == Some(workflow.digest.as_str()) {
                            status.provider_security =
                                configured_security(&svc_ctx.registry, &workflow);
                        } else {
                            read_security_snapshot(paths, &mut status);
                        }
                        let usage_report = journal
                            .usage_report(tracker.tracker_id(), now)
                            .await
                            .unwrap_or_default();
                        let active_cooldowns = journal
                            .list_active_quota_cooldowns(now)
                            .await
                            .unwrap_or_default();
                        let fallback_decisions = journal
                            .fallback_summaries(tracker.tracker_id(), None)
                            .await
                            .unwrap_or_default();
                        status.apply_accounting(
                            usage_report,
                            active_cooldowns,
                            fallback_decisions,
                            &views,
                            Some(&workflow.config),
                            env_advisory_token_budget(),
                        );
                        (IpcResponse::ok(&status), None)
                    }
                    Err(err) => (IpcResponse::err("read_error", false, err), None),
                }
            }
            Err(err) => (IpcResponse::err("scheduler_error", true, err), None),
        },
        IpcRequest::Stop { reason } => match handle.shutdown(reason.clone()).await {
            Ok(report) => (IpcResponse::ok(&report), Some(reason)),
            Err(err) => (IpcResponse::err("shutdown_error", false, err), Some(reason)),
        },
        IpcRequest::TaskAdd { .. } | IpcRequest::TaskAddDraft { .. } => {
            let (draft, input, mode, owner, parent, workspace_key, command_name, plan_split) =
                match req {
                    IpcRequest::TaskAdd {
                        input,
                        mode,
                        owner,
                        parent,
                        workspace_key,
                        command_name,
                        plan_split,
                    } => (
                        false,
                        input,
                        mode,
                        owner,
                        parent,
                        workspace_key,
                        command_name,
                        plan_split,
                    ),
                    IpcRequest::TaskAddDraft {
                        input,
                        mode,
                        owner,
                        parent,
                        workspace_key,
                        command_name,
                        plan_split,
                    } => (
                        true,
                        input,
                        mode,
                        owner,
                        parent,
                        workspace_key,
                        command_name,
                        plan_split,
                    ),
                    _ => unreachable!(),
                };
            let local = match tracker.require_local(command_name.as_deref().unwrap_or("task add")) {
                Ok(local) => local,
                Err(resp) => return (resp, None),
            };
            let parent_task_id = match parent {
                Some(ref pref) => match local.resolve_task_id(pref).await {
                    Ok(pid) => Some(pid),
                    Err(err) => return (tracker_err_to_ipc(err), None),
                },
                None => None,
            };
            let interaction = TaskInteractionOptions {
                mode,
                owner,
                parent_task_id,
                workspace_key,
            };
            let hold_for_setup = !interaction.is_empty();
            match local
                .add_task_with_split_options(input, draft, hold_for_setup, interaction, plan_split)
                .await
            {
                Ok(outcome) => {
                    let replayed = outcome.replayed;
                    let task = match finish_task_setup(local, journal, svc_ctx, outcome).await {
                        Ok((task, _)) => task,
                        Err(resp) => return (resp, None),
                    };
                    let _ = handle.trigger_tick().await;
                    let view = TaskAddView {
                        service_running: true,
                        replayed,
                        task,
                    };
                    (IpcResponse::ok(&view), None)
                }
                Err(err) => (tracker_err_to_ipc(err), None),
            }
        }
        IpcRequest::TaskAddPlanSplit { items, mode, draft } => {
            let local = match tracker.require_local("run") {
                Ok(local) => local,
                Err(resp) => return (resp, None),
            };
            let interaction = TaskInteractionOptions {
                mode,
                ..TaskInteractionOptions::default()
            };
            let hold_for_setup = !interaction.is_empty();
            let outcomes = match local
                .add_plan_split_tasks(items, draft, hold_for_setup, interaction)
                .await
            {
                Ok(outcomes) => outcomes,
                Err(err) => return (tracker_err_to_ipc(err), None),
            };
            let mut views = Vec::with_capacity(outcomes.len());
            for outcome in outcomes {
                let replayed = outcome.replayed;
                match finish_task_setup(local, journal, svc_ctx, outcome).await {
                    Ok((task, _)) => views.push(TaskAddView {
                        service_running: true,
                        replayed,
                        task,
                    }),
                    Err(resp) => return (resp, None),
                }
            }
            let _ = handle.trigger_tick().await;
            (IpcResponse::ok(&views), None)
        }
        IpcRequest::PlanSplitPreflight {
            base_key,
            count,
            plan_digest,
            command_name,
        } => {
            let local = match tracker.require_local(command_name.as_deref().unwrap_or("run")) {
                Ok(local) => local,
                Err(resp) => return (resp, None),
            };
            match local
                .find_plan_split_conflict(&base_key, count, &plan_digest)
                .await
            {
                Ok(None) => (IpcResponse::ok(&serde_json::json!({ "ok": true })), None),
                Ok(Some(conflict)) => (
                    IpcResponse::err("idempotency_conflict", false, conflict.message),
                    None,
                ),
                Err(err) => (tracker_err_to_ipc(err), None),
            }
        }
        IpcRequest::KeyedRunLookup { key } => {
            let local = match tracker.require_local("run") {
                Ok(local) => local,
                Err(resp) => return (resp, None),
            };
            match local.keyed_run_lookup(&key).await {
                Ok(lookup) => (IpcResponse::ok(&lookup), None),
                Err(err) => (tracker_err_to_ipc(err), None),
            }
        }
        IpcRequest::TaskStart {
            reference,
            expected_revision,
        } => {
            let local = match tracker.require_local("task start") {
                Ok(local) => local,
                Err(resp) => return (resp, None),
            };
            match local.start_draft_task(&reference, expected_revision).await {
                Ok(task) => {
                    let _ = handle.trigger_tick().await;
                    let jrec = journal
                        .get_task(local.tracker_id(), &task.id)
                        .await
                        .ok()
                        .flatten();
                    let view = TaskView::from_parts(true, task, jrec);
                    (IpcResponse::ok(&view), None)
                }
                Err(err) => (tracker_err_to_ipc(err), None),
            }
        }
        IpcRequest::TaskEdit { reference, input } => {
            let local = match tracker.require_local("task edit") {
                Ok(local) => local,
                Err(resp) => return (resp, None),
            };
            match local.edit_task(&reference, input).await {
                Ok(task) => {
                    let _ = handle.trigger_tick().await;
                    let jrec = journal
                        .get_task(local.tracker_id(), &task.id)
                        .await
                        .ok()
                        .flatten();
                    let view = TaskView::from_parts(true, task, jrec);
                    (IpcResponse::ok(&view), None)
                }
                Err(err) => (tracker_err_to_ipc(err), None),
            }
        }
        IpcRequest::TaskList { state } => {
            match build_task_views_live(tracker, journal, state).await {
                Ok(tasks) => {
                    let view = TaskListView {
                        service_running: true,
                        snapshot_mode: SNAPSHOT_MODE_LIVE.to_owned(),
                        tasks,
                    };
                    (IpcResponse::ok(&view), None)
                }
                Err(err) => (IpcResponse::err("read_error", false, err), None),
            }
        }
        IpcRequest::TaskShow { reference } => {
            match tracker.get_task_view_record(&reference, journal).await {
                Ok(task) => {
                    let jrec = journal
                        .get_task(tracker.tracker_id(), &task.id)
                        .await
                        .ok()
                        .flatten();
                    let route = if jrec.is_none() {
                        journal
                            .get_route_status(tracker.tracker_id(), &task.id)
                            .await
                            .ok()
                            .flatten()
                    } else {
                        None
                    };
                    let provider_usage = journal
                        .task_provider_usage(tracker.tracker_id(), &task.id)
                        .await
                        .unwrap_or_default();
                    let stage_usage = journal
                        .task_stage_usage(tracker.tracker_id(), &task.id)
                        .await
                        .unwrap_or_default();
                    let chain_usage = if task.chain.is_some()
                        && let ServiceTracker::Local(local) = tracker
                    {
                        let chain_ids = local
                            .plan_chain_task_ids(&task.id)
                            .await
                            .unwrap_or_default();
                        if chain_ids.is_empty() {
                            None
                        } else {
                            journal
                                .chain_usage_summary(tracker.tracker_id(), &chain_ids)
                                .await
                                .ok()
                        }
                    } else {
                        None
                    };
                    let fallback_decisions = journal
                        .list_fallback_decisions_for_task(&task.id)
                        .await
                        .unwrap_or_default();
                    let failed_providers = journal
                        .fallback_summaries(tracker.tracker_id(), Some(&task.id))
                        .await
                        .unwrap_or_default()
                        .into_iter()
                        .next()
                        .map(|summary| summary.failed_providers)
                        .unwrap_or_default();
                    let workflow = svc_ctx.current_workflow();
                    let view = TaskView::from_parts(true, task, jrec)
                        .with_route_status(route)
                        .with_accounting(
                            provider_usage,
                            fallback_decisions,
                            failed_providers,
                            Some(&workflow.config),
                            env_advisory_token_budget(),
                        )
                        .with_stage_and_chain_usage(stage_usage, chain_usage);
                    (IpcResponse::ok(&view), None)
                }
                Err(err) => (tracker_err_to_ipc(err), None),
            }
        }
        IpcRequest::TaskPriority {
            reference,
            priority,
            expected_revision,
        } => {
            let local = match tracker.require_local("task priority") {
                Ok(local) => local,
                Err(resp) => return (resp, None),
            };
            match local
                .set_priority(&reference, priority, expected_revision)
                .await
            {
                Ok(task) => {
                    let _ = handle.trigger_tick().await;
                    let jrec = journal
                        .get_task(local.tracker_id(), &task.id)
                        .await
                        .ok()
                        .flatten();
                    let view = TaskView::from_parts(true, task, jrec);
                    (IpcResponse::ok(&view), None)
                }
                Err(err) => (tracker_err_to_ipc(err), None),
            }
        }
        IpcRequest::TaskCancel { reference, reason } => {
            match tracker.resolve_task_id(&reference, journal).await {
                Ok(task_id) => match handle.cancel_task(task_id.clone(), reason).await {
                    Ok(_outcome) => match tracker
                        .get_task_view_record(task_id.as_str(), journal)
                        .await
                    {
                        Ok(task) => {
                            let jrec = journal
                                .get_task(tracker.tracker_id(), &task.id)
                                .await
                                .ok()
                                .flatten();
                            let view = TaskView::from_parts(true, task, jrec);
                            (IpcResponse::ok(&view), None)
                        }
                        Err(err) => (tracker_err_to_ipc(err), None),
                    },
                    Err(err) => (journal_err_to_ipc(err), None),
                },
                Err(err) => (tracker_err_to_ipc(err), None),
            }
        }
        IpcRequest::TaskRetry {
            reference,
            changes,
            add_turns,
            add_seconds,
            add_tokens,
            expected_revision,
        } => match tracker.resolve_task_id(&reference, journal).await {
            Ok(task_id) => {
                let req = OperatorRetryRequest {
                    changes: changes.map(|c| redact_and_bound(&c, MAX_FEEDBACK_BYTES)),
                    add_turns,
                    add_seconds,
                    add_tokens,
                    expected_revision,
                    teardown_proof_verified: false,
                };
                match handle.retry_task(task_id.clone(), req).await {
                    Ok((jrec, _new_rev)) => {
                        let _ = handle.trigger_tick().await;
                        match tracker
                            .get_task_view_record(task_id.as_str(), journal)
                            .await
                        {
                            Ok(task) => {
                                let view = TaskView::from_parts(true, task, Some(jrec));
                                (IpcResponse::ok(&view), None)
                            }
                            Err(err) => (tracker_err_to_ipc(err), None),
                        }
                    }
                    Err(err) => (journal_err_to_ipc(err), None),
                }
            }
            Err(err) => (tracker_err_to_ipc(err), None),
        },
        IpcRequest::TaskVerify { reference } => {
            match tracker.resolve_task_id(&reference, journal).await {
                Ok(task_id) => match handle.verify_task(task_id.clone()).await {
                    Ok(jrec) => {
                        if !svc_ctx.is_autonomous {
                            return match tracker
                                .get_task_view_record(task_id.as_str(), journal)
                                .await
                            {
                                Ok(task) => {
                                    let view = TaskView::from_parts(true, task, Some(jrec));
                                    (IpcResponse::ok(&view), None)
                                }
                                Err(err) => (tracker_err_to_ipc(err), None),
                            };
                        }
                        let verify_resp =
                            run_operator_verify(paths, tracker, journal, svc_ctx, &task_id, &jrec)
                                .await;
                        (verify_resp, None)
                    }
                    Err(err) => (journal_err_to_ipc(err), None),
                },
                Err(err) => (tracker_err_to_ipc(err), None),
            }
        }
        IpcRequest::TaskDone {
            reference,
            expected_revision,
        } => {
            let local = match tracker.require_local("task done") {
                Ok(local) => local,
                Err(resp) => return (resp, None),
            };
            match local.resolve_task_id(&reference).await {
                Ok(task_id) => {
                    // Revalidate worktree content_digest against the latest passing verification record.
                    if let Ok(Some(jrec)) = journal.get_task(local.tracker_id(), &task_id).await
                        && let (Some(identity), Some(expected_digest)) = (
                            jrec.worktree_identity.as_deref(),
                            jrec.verified_content_digest.as_deref(),
                        )
                        && let Ok(record) = WorktreeRecord::from_identity_string(identity)
                        && let Err(err) = record.verify_digest(expected_digest)
                    {
                        return (
                            IpcResponse::err("worktree_changed", false, err.to_string()),
                            None,
                        );
                    }
                    match handle.mark_done(task_id.clone(), expected_revision).await {
                        Ok((jrec, _rev)) => {
                            let _ = handle.trigger_tick().await;
                            match local.get_task(task_id.as_str()).await {
                                Ok(task) => {
                                    let view = TaskView::from_parts(true, task, Some(jrec));
                                    (IpcResponse::ok(&view), None)
                                }
                                Err(err) => (tracker_err_to_ipc(err), None),
                            }
                        }
                        Err(err) => (journal_err_to_ipc(err), None),
                    }
                }
                Err(err) => (tracker_err_to_ipc(err), None),
            }
        }
        IpcRequest::Logs { reference, limit } => {
            match tracker.get_task_view_record(&reference, journal).await {
                Ok(task) => match journal
                    .list_events(tracker.tracker_id(), &task.id, limit)
                    .await
                {
                    Ok(mut events) => {
                        for ev in &mut events {
                            ev.message = redact_secrets(&ev.message);
                        }
                        let view = LogsView {
                            service_running: true,
                            snapshot_mode: SNAPSHOT_MODE_LIVE.to_owned(),
                            task_id: task.id.as_str().to_owned(),
                            identifier: task.identifier,
                            events,
                        };
                        (IpcResponse::ok(&view), None)
                    }
                    Err(err) => (journal_err_to_ipc(err), None),
                },
                Err(err) => (tracker_err_to_ipc(err), None),
            }
        }
        IpcRequest::ModeShow => {
            let meta = journal.get_service_meta().await.unwrap_or_default();
            let project_mode =
                meta.project_mode
                    .or(svc_ctx.current_workflow().config.interaction.mode);
            let resolved = resolve_effective_mode(None, project_mode, meta.global_mode);
            let view = ModeView {
                service_running: true,
                global_mode: meta.global_mode,
                project_mode,
                effective_mode: resolved.mode,
                source: resolved.source,
            };
            (IpcResponse::ok(&view), None)
        }
        IpcRequest::ModeSetGlobal { mode } => match handle.set_global_mode(mode).await {
            Ok(meta) => {
                let project_mode =
                    meta.project_mode
                        .or(svc_ctx.current_workflow().config.interaction.mode);
                let resolved = resolve_effective_mode(None, project_mode, meta.global_mode);
                let view = ModeView {
                    service_running: true,
                    global_mode: meta.global_mode,
                    project_mode,
                    effective_mode: resolved.mode,
                    source: resolved.source,
                };
                (IpcResponse::ok(&view), None)
            }
            Err(err) => (journal_err_to_ipc(err), None),
        },
        IpcRequest::ModeSetProject { mode } => match handle.set_project_mode(mode).await {
            Ok(meta) => {
                let project_mode =
                    meta.project_mode
                        .or(svc_ctx.current_workflow().config.interaction.mode);
                let resolved = resolve_effective_mode(None, project_mode, meta.global_mode);
                let view = ModeView {
                    service_running: true,
                    global_mode: meta.global_mode,
                    project_mode,
                    effective_mode: resolved.mode,
                    source: resolved.source,
                };
                (IpcResponse::ok(&view), None)
            }
            Err(err) => (journal_err_to_ipc(err), None),
        },
        IpcRequest::TaskMode { reference, mode } => {
            match tracker.resolve_task_id(&reference, journal).await {
                Ok(task_id) => match handle.set_task_mode(task_id, mode).await {
                    Ok(receipt) => (IpcResponse::ok(&receipt), None),
                    Err(err) => (journal_err_to_ipc(err), None),
                },
                Err(err) => (tracker_err_to_ipc(err), None),
            }
        }
        IpcRequest::TaskOwner { reference, owner } => {
            match tracker.resolve_task_id(&reference, journal).await {
                Ok(task_id) => match handle.set_task_owner(task_id.clone(), owner).await {
                    Ok(jrec) => match tracker
                        .get_task_view_record(task_id.as_str(), journal)
                        .await
                    {
                        Ok(task) => {
                            let view = TaskView::from_parts(true, task, Some(jrec));
                            (IpcResponse::ok(&view), None)
                        }
                        Err(err) => (tracker_err_to_ipc(err), None),
                    },
                    Err(err) => (journal_err_to_ipc(err), None),
                },
                Err(err) => (tracker_err_to_ipc(err), None),
            }
        }
        IpcRequest::TaskApprove {
            reference,
            request_id,
            revision,
            note,
        } => match tracker.resolve_task_id(&reference, journal).await {
            Ok(task_id) => match handle
                .resolve_interaction_request(
                    task_id.clone(),
                    request_id,
                    revision,
                    InteractionDecision::Approve,
                    note,
                )
                .await
            {
                Ok((jrec, _req)) => match tracker
                    .get_task_view_record(task_id.as_str(), journal)
                    .await
                {
                    Ok(task) => (
                        IpcResponse::ok(&TaskView::from_parts(true, task, Some(jrec))),
                        None,
                    ),
                    Err(err) => (tracker_err_to_ipc(err), None),
                },
                Err(err) => (journal_err_to_ipc(err), None),
            },
            Err(err) => (tracker_err_to_ipc(err), None),
        },
        IpcRequest::TaskReject {
            reference,
            request_id,
            revision,
            reason,
        } => match tracker.resolve_task_id(&reference, journal).await {
            Ok(task_id) => match handle
                .resolve_interaction_request(
                    task_id.clone(),
                    request_id,
                    revision,
                    InteractionDecision::Reject,
                    reason,
                )
                .await
            {
                Ok((jrec, _req)) => match tracker
                    .get_task_view_record(task_id.as_str(), journal)
                    .await
                {
                    Ok(task) => (
                        IpcResponse::ok(&TaskView::from_parts(true, task, Some(jrec))),
                        None,
                    ),
                    Err(err) => (tracker_err_to_ipc(err), None),
                },
                Err(err) => (journal_err_to_ipc(err), None),
            },
            Err(err) => (tracker_err_to_ipc(err), None),
        },
        IpcRequest::TaskRespond {
            reference,
            request_id,
            revision,
            answer,
        } => match tracker.resolve_task_id(&reference, journal).await {
            Ok(task_id) => match handle
                .resolve_interaction_request(
                    task_id.clone(),
                    request_id,
                    revision,
                    InteractionDecision::Answer,
                    Some(answer),
                )
                .await
            {
                Ok((jrec, _req)) => match tracker
                    .get_task_view_record(task_id.as_str(), journal)
                    .await
                {
                    Ok(task) => (
                        IpcResponse::ok(&TaskView::from_parts(true, task, Some(jrec))),
                        None,
                    ),
                    Err(err) => (tracker_err_to_ipc(err), None),
                },
                Err(err) => (journal_err_to_ipc(err), None),
            },
            Err(err) => (tracker_err_to_ipc(err), None),
        },
        IpcRequest::TaskDecompose {
            parent_reference,
            subtasks,
        } => {
            let local = match tracker.require_local("task decompose") {
                Ok(local) => local,
                Err(resp) => return (resp, None),
            };
            match local.resolve_task_id(&parent_reference).await {
                Ok(parent_id) => {
                    let mut created = Vec::new();
                    for spec in subtasks {
                        let input = symphony_trackers::CreateTaskInput {
                            idempotency_key: None,
                            title: spec.title,
                            description: spec.description,
                            priority: None,
                            labels: vec!["collaborate".to_owned()],
                            dependencies: Vec::new(),
                            category: None,
                            provider: None,
                            created_at: None,
                        };
                        // Setup hold: the scheduler cannot claim the subtask before its
                        // Collaborate settings commit.
                        let interaction = TaskInteractionOptions {
                            mode: Some(ExecutionMode::Collaborate),
                            owner: Some(spec.owner),
                            parent_task_id: Some(parent_id.clone()),
                            workspace_key: spec.workspace_key,
                        };
                        let outcome = match local
                            .add_task_with_options(input, false, true, interaction)
                            .await
                        {
                            Ok(o) => o,
                            Err(err) => return (tracker_err_to_ipc(err), None),
                        };
                        let (task, jrec) =
                            match finish_task_setup(local, journal, svc_ctx, outcome).await {
                                Ok(done) => done,
                                Err(resp) => return (resp, None),
                            };
                        created.push(TaskView::from_parts(true, task, jrec));
                    }
                    let _ = handle.trigger_tick().await;
                    let view = DecomposeView {
                        service_running: true,
                        parent_task_id: parent_id.as_str().to_owned(),
                        subtasks: created,
                    };
                    (IpcResponse::ok(&view), None)
                }
                Err(err) => (tracker_err_to_ipc(err), None),
            }
        }
        IpcRequest::TaskMessage { reference, text } => {
            match tracker.resolve_task_id(&reference, journal).await {
                Ok(task_id) => match handle.send_session_message(task_id, text).await {
                    Ok(outcome) => (IpcResponse::ok(&outcome), None),
                    Err(err) => (journal_err_to_ipc(err), None),
                },
                Err(err) => (tracker_err_to_ipc(err), None),
            }
        }
        IpcRequest::TaskLearnHint { reference } => {
            match tracker.resolve_task_id(&reference, journal).await {
                Ok(task_id) => match handle.learn_hint(task_id.clone()).await {
                    Ok((jrec, hint)) => {
                        let (revealed, total) = jrec
                            .learn_state
                            .as_ref()
                            .map(|l| (l.hints_revealed, l.hints.len()))
                            .unwrap_or((0, 0));
                        let view = LearnHintView {
                            service_running: true,
                            task_id: task_id.as_str().to_owned(),
                            hint,
                            hints_revealed: revealed,
                            hints_total: total,
                        };
                        (IpcResponse::ok(&view), None)
                    }
                    Err(err) => (journal_err_to_ipc(err), None),
                },
                Err(err) => (tracker_err_to_ipc(err), None),
            }
        }
        IpcRequest::TaskLearnSubmit { reference, notes } => {
            match tracker.resolve_task_id(&reference, journal).await {
                Ok(task_id) => {
                    let digest = if let Ok(Some(jrec)) =
                        journal.get_task(tracker.tracker_id(), &task_id).await
                        && let Some(identity) = jrec.worktree_identity.as_deref()
                        && let Ok(wt_rec) = WorktreeRecord::from_identity_string(identity)
                        && let Ok(mgr) =
                            WorktreeManager::new(&wt_rec.git_common_dir, &wt_rec.workspace_root)
                    {
                        mgr.inspect_worktree(&wt_rec).ok().map(|i| i.content_digest)
                    } else {
                        None
                    };
                    match handle.learn_submit(task_id.clone(), digest, notes).await {
                        Ok(jrec) => match tracker
                            .get_task_view_record(task_id.as_str(), journal)
                            .await
                        {
                            Ok(task) => (
                                IpcResponse::ok(&TaskView::from_parts(true, task, Some(jrec))),
                                None,
                            ),
                            Err(err) => (tracker_err_to_ipc(err), None),
                        },
                        Err(err) => (journal_err_to_ipc(err), None),
                    }
                }
                Err(err) => (tracker_err_to_ipc(err), None),
            }
        }
    }
}

async fn run_operator_verify(
    paths: &ProjectPaths,
    tracker: &ServiceTracker,
    journal: &Journal,
    svc_ctx: &ServiceContext,
    task_id: &symphony_core::TaskId,
    jrec: &symphony_core::JournalTaskRecord,
) -> IpcResponse {
    let start = std::time::Instant::now();
    let task = match tracker
        .get_task_view_record(task_id.as_str(), journal)
        .await
    {
        Ok(t) => t,
        Err(err) => return tracker_err_to_ipc(err),
    };
    let Some(identity) = jrec.worktree_identity.as_deref() else {
        let reason = "cannot verify task without a registered worktree".to_owned();
        let _ = journal
            .complete_operator_verify_failed(
                tracker.tracker_id(),
                task_id,
                None,
                reason.clone(),
                start.elapsed().as_millis() as u64,
                Utc::now(),
            )
            .await;
        return IpcResponse::err("verification_error", false, reason);
    };
    let record = match WorktreeRecord::from_identity_string(identity) {
        Ok(r) => r,
        Err(err) => {
            let reason = format!("invalid registered worktree identity: {err}");
            let _ = journal
                .complete_operator_verify_failed(
                    tracker.tracker_id(),
                    task_id,
                    None,
                    reason.clone(),
                    start.elapsed().as_millis() as u64,
                    Utc::now(),
                )
                .await;
            return IpcResponse::err("verification_error", false, reason);
        }
    };
    let manager = match WorktreeManager::new(&record.git_common_dir, &record.workspace_root) {
        Ok(m) => m,
        Err(err) => {
            let reason = format!("worktree manager init failed: {err}");
            let _ = journal
                .complete_operator_verify_failed(
                    tracker.tracker_id(),
                    task_id,
                    None,
                    reason.clone(),
                    start.elapsed().as_millis() as u64,
                    Utc::now(),
                )
                .await;
            return IpcResponse::err("verification_error", false, reason);
        }
    };
    if let Err(err) = manager.revalidate_worktree(&record) {
        let reason = format!("worktree revalidation failed: {err}");
        let _ = journal
            .complete_operator_verify_failed(
                tracker.tracker_id(),
                task_id,
                None,
                reason.clone(),
                start.elapsed().as_millis() as u64,
                Utc::now(),
            )
            .await;
        return IpcResponse::err("verification_error", false, reason);
    }

    let workflow = svc_ctx.current_workflow();
    let commands_digest = workflow.config.verification.commands_digest();
    let pre_inspection = match manager.inspect_worktree(&record) {
        Ok(ins) => ins,
        Err(err) => {
            let reason = format!("worktree inspection failed before verification: {err}");
            let _ = journal
                .complete_operator_verify_failed(
                    tracker.tracker_id(),
                    task_id,
                    None,
                    reason.clone(),
                    start.elapsed().as_millis() as u64,
                    Utc::now(),
                )
                .await;
            return IpcResponse::err("verification_error", false, reason);
        }
    };

    let (results, reused_from_generation, inspection) = if let Some(reused) =
        find_reusable_passing_evidence(
            &paths.evidence_dir,
            task_id.as_str(),
            &pre_inspection.content_digest,
            &commands_digest,
        ) {
        let origin_gen = reused.origin_generation();
        svc_ctx.logger.write_event(
            Some(task_id.as_str()),
            Some(jrec.current_generation),
            None,
            None,
            "info",
            "verification_reused",
            &format!(
                "operator verification reused passing evidence from generation {origin_gen} ({} commands); digest={} commands_digest={commands_digest}",
                reused.verification_results.len(),
                pre_inspection.content_digest
            ),
        );
        let inspection = if task.chain.is_some() {
            match manager.inspect_for_review(&record, true) {
                Ok(ins) => ins,
                Err(err) => {
                    let reason = format!("worktree inspection failed: {err}");
                    let _ = journal
                        .complete_operator_verify_failed(
                            tracker.tracker_id(),
                            task_id,
                            None,
                            reason.clone(),
                            start.elapsed().as_millis() as u64,
                            Utc::now(),
                        )
                        .await;
                    return IpcResponse::err("verification_error", false, reason);
                }
            }
        } else {
            pre_inspection
        };
        (reused.verification_results, Some(origin_gen), inspection)
    } else {
        svc_ctx.logger.write_event(
            Some(task_id.as_str()),
            Some(jrec.current_generation),
            None,
            None,
            "info",
            "operator_verify_started",
            "running configured verification commands without starting Codex",
        );

        let outcome = run_verification_suite(
            &svc_ctx.supervisor_bin,
            &paths.locks_dir,
            &paths.receipts_dir,
            task_id,
            jrec.current_generation,
            &record.worktree_path,
            &workflow.config.verification.commands,
            workflow.config.verification.timeout_seconds,
            None,
            None,
        )
        .await;

        let elapsed_ms = start.elapsed().as_millis() as u64;
        let results = match outcome {
            VerificationRunOutcome::Completed { results } => results,
            VerificationRunOutcome::Stopped { .. } => {
                let reason = "operator verification interrupted".to_owned();
                let _ = journal
                    .complete_operator_verify_failed(
                        tracker.tracker_id(),
                        task_id,
                        None,
                        reason.clone(),
                        elapsed_ms,
                        Utc::now(),
                    )
                    .await;
                return IpcResponse::err("verification_interrupted", true, reason);
            }
            VerificationRunOutcome::Error(reason) => {
                let _ = journal
                    .complete_operator_verify_failed(
                        tracker.tracker_id(),
                        task_id,
                        None,
                        reason.clone(),
                        elapsed_ms,
                        Utc::now(),
                    )
                    .await;
                return IpcResponse::err("verification_error", false, reason);
            }
        };

        let all_passed = results.iter().all(|r| r.passed);
        let inspection =
            match manager.inspect_for_review(&record, all_passed && task.chain.is_some()) {
                Ok(ins) => ins,
                Err(err) => {
                    let reason = format!("worktree inspection failed: {err}");
                    let _ = journal
                        .complete_operator_verify_failed(
                            tracker.tracker_id(),
                            task_id,
                            None,
                            reason.clone(),
                            elapsed_ms,
                            Utc::now(),
                        )
                        .await;
                    return IpcResponse::err("verification_error", false, reason);
                }
            };
        (results, None, inspection)
    };

    let elapsed_ms = start.elapsed().as_millis() as u64;
    let all_passed = results.iter().all(|r| r.passed);

    let review_record = ReviewRecord::from_inspection(
        task_id.as_str().to_owned(),
        task.identifier.clone(),
        jrec.current_generation,
        all_passed,
        "operator_verify",
        record.worktree_path.clone(),
        &inspection,
        results.clone(),
        None,
    )
    .with_verification_metadata(commands_digest, reused_from_generation);
    let evidence_path = review_record.write_durable(&paths.evidence_dir).ok();

    let updated_jrec = if all_passed {
        let passed_summary = match reused_from_generation {
            Some(origin_gen) => {
                format!(
                    "operator verification reused passing evidence from generation {origin_gen}"
                )
            }
            None => "operator verification passed".to_owned(),
        };
        svc_ctx.logger.write_event(
            Some(task_id.as_str()),
            Some(jrec.current_generation),
            None,
            None,
            "info",
            "operator_verify_passed",
            &format!("{passed_summary}; digest={}", inspection.content_digest),
        );
        journal
            .complete_operator_verify_passed(
                tracker.tracker_id(),
                task_id,
                inspection.content_digest,
                evidence_path,
                passed_summary,
                elapsed_ms,
                Utc::now(),
            )
            .await
    } else {
        let failed = results
            .iter()
            .find(|r| !r.passed)
            .expect("at least one failed command");
        let feedback = format_verification_feedback(failed);
        svc_ctx.logger.write_event(
            Some(task_id.as_str()),
            Some(jrec.current_generation),
            None,
            None,
            "warn",
            "operator_verify_failed",
            &format!(
                "operator verification failed ({:?}, exit={:?})",
                failed.argv, failed.exit_status
            ),
        );
        journal
            .complete_operator_verify_failed(
                tracker.tracker_id(),
                task_id,
                evidence_path,
                feedback,
                elapsed_ms,
                Utc::now(),
            )
            .await
    };

    match updated_jrec {
        Ok(rec) => {
            let view = TaskView::from_parts(true, task, Some(rec));
            IpcResponse::ok(&view)
        }
        Err(err) => journal_err_to_ipc(err),
    }
}

async fn build_task_views_live(
    tracker: &ServiceTracker,
    journal: &Journal,
    state_filter: Option<symphony_core::TrackerState>,
) -> std::result::Result<Vec<TaskView>, String> {
    let jrows = journal
        .list_tasks(tracker.tracker_id())
        .await
        .map_err(|e| e.to_string())?;
    let mut jmap: HashMap<_, _> = jrows.into_iter().map(|r| (r.task_id.clone(), r)).collect();

    match tracker {
        ServiceTracker::Local(local) => {
            let tasks = match state_filter {
                Some(st) => local.by_states(&[st]).await,
                None => local.list_all().await,
            }
            .map_err(|e| e.to_string())?;
            Ok(tasks
                .into_iter()
                .map(|task| {
                    let jrec = jmap.remove(&task.id);
                    TaskView::from_parts(true, task, jrec)
                })
                .collect())
        }
        ServiceTracker::Jira(jira) => {
            let mut tasks: Vec<Task> = jira.cached_tasks();
            let mut seen: std::collections::HashSet<TaskId> =
                tasks.iter().map(|t| t.id.clone()).collect();
            for jrec in jmap.values() {
                if seen.insert(jrec.task_id.clone()) {
                    tasks.push(synthesize_task_from_journal(jrec));
                }
            }
            if let Some(st) = state_filter {
                tasks.retain(|task| task.state == st);
            }
            tasks.sort_by(|a, b| {
                a.identifier
                    .cmp(&b.identifier)
                    .then_with(|| a.id.cmp(&b.id))
            });
            Ok(tasks
                .into_iter()
                .map(|task| {
                    let jrec = jmap.remove(&task.id);
                    TaskView::from_parts(true, task, jrec)
                })
                .collect())
        }
    }
}

fn tracker_err_to_ipc(err: symphony_core::TrackerError) -> IpcResponse {
    use symphony_core::TrackerError;
    let code = match &err {
        TrackerError::NotFound { .. } => "not_found",
        TrackerError::IdempotencyConflict { .. } => "idempotency_conflict",
        TrackerError::InvalidPriority { .. } => "invalid_priority",
        TrackerError::MissingDependency { .. } => "missing_dependency",
        TrackerError::DependencyCycle { .. } => "dependency_cycle",
        TrackerError::InvalidTransition { .. } => "invalid_transition",
        TrackerError::StaleRevision { .. } => "stale_revision",
        TrackerError::InvalidInput { .. } => "invalid_input",
        TrackerError::NotDispatchable { .. } => "not_dispatchable",
        TrackerError::Unavailable { .. } => "unavailable",
        TrackerError::Db(_) => "db_error",
    };
    IpcResponse::err(
        code,
        matches!(err, TrackerError::Unavailable { .. }),
        err.to_string(),
    )
}

fn journal_err_to_ipc(err: symphony_core::JournalError) -> IpcResponse {
    use symphony_core::JournalError;
    let code = match &err {
        JournalError::NotAdmissible { .. } => "not_admissible",
        JournalError::AlreadyClaimed { .. } => "already_claimed",
        JournalError::Fenced { .. } => "fenced",
        JournalError::StaleGeneration { .. } => "stale_generation",
        JournalError::BudgetExhausted { .. } => "budget_exhausted",
        JournalError::InvalidTransition { .. } => "invalid_transition",
        JournalError::StaleRevision { .. } => "stale_revision",
        JournalError::OwnershipConflict { .. } => "ownership_conflict",
        JournalError::ObsoleteRequest { .. } => "obsolete_request",
        JournalError::UnsupportedOperation { .. } => "unsupported",
        JournalError::Tracker(te) => return tracker_err_to_ipc(te.clone()),
        JournalError::Db(_) | JournalError::Sqlite(_) | JournalError::CorruptState { .. } => {
            "journal_error"
        }
    };
    IpcResponse::err(code, false, err.to_string())
}

#[cfg(test)]
mod codex_auth_tests {
    use std::collections::HashMap;
    use std::ffi::OsString;

    use super::codex_auth_file;

    fn resolve(vars: &[(&str, &std::path::Path)]) -> Option<std::path::PathBuf> {
        let vars: HashMap<String, OsString> = vars
            .iter()
            .map(|(k, v)| ((*k).to_owned(), v.as_os_str().to_owned()))
            .collect();
        codex_auth_file(|key| vars.get(key).cloned())
    }

    #[test]
    fn codex_home_auth_file_is_used_when_env_override_is_unset() {
        let tmp = tempfile::tempdir().unwrap();
        let codex_home = tmp.path().join("codex-home");
        std::fs::create_dir(&codex_home).unwrap();
        std::fs::write(codex_home.join("auth.json"), "{}").unwrap();
        assert_eq!(
            resolve(&[("CODEX_HOME", &codex_home), ("HOME", tmp.path())]),
            Some(codex_home.join("auth.json"))
        );
    }

    #[test]
    fn home_dot_codex_is_the_default_codex_home() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::create_dir(tmp.path().join(".codex")).unwrap();
        std::fs::write(tmp.path().join(".codex/auth.json"), "{}").unwrap();
        assert_eq!(
            resolve(&[("HOME", tmp.path())]),
            Some(tmp.path().join(".codex/auth.json"))
        );
    }

    #[test]
    fn env_override_wins_over_codex_home() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join("auth.json"), "{}").unwrap();
        let explicit = tmp.path().join("explicit.json");
        assert_eq!(
            resolve(&[
                ("SYMPHONY_CODEX_AUTH_FILE", &explicit),
                ("CODEX_HOME", tmp.path())
            ]),
            Some(explicit)
        );
    }

    #[test]
    fn missing_auth_file_means_no_copy() {
        let tmp = tempfile::tempdir().unwrap();
        assert_eq!(
            resolve(&[("CODEX_HOME", tmp.path()), ("HOME", tmp.path())]),
            None
        );
        assert_eq!(resolve(&[]), None);
    }
}
