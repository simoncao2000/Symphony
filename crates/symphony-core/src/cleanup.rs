use std::collections::HashSet;
use std::fs;
use std::path::PathBuf;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use crate::agent::WorkerCommand;
use crate::domain::{TaskId, TrackerId, WorkflowDigest};
use crate::hooks::{HookExecutionOutcome, HookExecutionRequest, HookKind, run_supervised_hook};
use crate::interaction::{ExecutionMode, TaskOwner};
use crate::journal::{Journal, JournalState};
use crate::policy::ProfileName;
use crate::supervisor::{WorktreeExecutionLock, lock_path_for_task};
use crate::workflow::HooksConfig;
use crate::worktree::{WorktreeManager, WorktreeRecord};

/// One reconciliation outcome for a terminal or unowned worktree path.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum CleanupAction {
    Removed {
        task_id: TaskId,
        worktree_path: PathBuf,
        before_remove_ran: bool,
        before_remove_warning: Option<String>,
    },
    Retained {
        task_id: Option<TaskId>,
        path: PathBuf,
        reason: String,
    },
    Interrupted {
        task_id: TaskId,
        path: PathBuf,
        reason: String,
    },
}

/// Summary of a terminal worktree cleanup reconciliation pass.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CleanupReport {
    pub removed: Vec<CleanupAction>,
    pub retained: Vec<CleanupAction>,
    pub interrupted: Vec<CleanupAction>,
}

/// Execution context for reconciling and cleaning up positively owned terminal worktrees.
#[derive(Debug, Clone)]
pub struct CleanupContext {
    pub repo_dir: PathBuf,
    pub workspace_root: PathBuf,
    pub locks_dir: PathBuf,
    pub receipts_dir: PathBuf,
    pub supervisor_bin: PathBuf,
    pub profile: ProfileName,
    pub workflow_digest: WorkflowDigest,
    pub hooks: HooksConfig,
    /// Optional deterministic test pause inserted after recording `removing` in the journal
    /// and before invoking `git worktree remove` (used to test interrupted cleanup recovery).
    pub pause_before_remove_ms: Option<u64>,
}

/// Reconciles terminal worktrees against journal ownership, independent review evidence,
/// trusted Git content digests, worker teardown/locks, and `before_remove` hooks.
///
/// Invariants:
/// - Only positively owned, reviewed (`Done` with `verified_content_digest` + intact
///   independent `evidence_path`) worktrees whose contents still match the accepted revision
///   and whose workers have stopped (no active worker, not fenced, lock free) are removed.
/// - Independent verification evidence (`evidence_path`) is NEVER deleted.
/// - Dirty, unreviewed (`Canceled` or missing digest/evidence), human-owned, interrupted,
///   or ambiguously owned worktrees are ALWAYS retained with an explicit reported reason.
/// - Repeated reconciliation is idempotent and preserves interrupted/uncertain work.
pub async fn reconcile_terminal_worktrees(
    journal: &Journal,
    tracker_id: &TrackerId,
    active_task_ids: &HashSet<TaskId>,
    retained_plan_ids: &HashSet<TaskId>,
    ctx: &CleanupContext,
    mut shutdown_rx: Option<&mut mpsc::Receiver<WorkerCommand>>,
    now: DateTime<Utc>,
) -> CleanupReport {
    let mut report = CleanupReport::default();

    let records = match journal.list_tasks(tracker_id).await {
        Ok(recs) => recs,
        Err(_) => return report,
    };

    let manager = match WorktreeManager::new(&ctx.repo_dir, &ctx.workspace_root) {
        Ok(m) => m,
        Err(err) => {
            report.retained.push(CleanupAction::Retained {
                task_id: None,
                path: ctx.workspace_root.clone(),
                reason: format!("cleanup skipped: failed to initialize worktree manager: {err}"),
            });
            return report;
        }
    };

    let mut owned_paths: HashSet<PathBuf> = HashSet::new();

    for rec in records {
        if let Some(wt_path) = &rec.worktree_path {
            owned_paths.insert(wt_path.clone());
            if let Ok(canon) = fs::canonicalize(wt_path) {
                owned_paths.insert(canon);
            }
        }

        if !rec.state.is_terminal() {
            continue;
        }

        // Already cleaned previously -> idempotent no-op.
        if rec.cleanup_state.as_deref() == Some("cleaned") {
            continue;
        }

        let Some(wt_path) = rec.worktree_path.clone() else {
            continue;
        };

        // Previously interrupted cleanup -> preserve uncertain state idempotently!
        if rec.cleanup_state.as_deref() == Some("interrupted") {
            let reason = rec.cleanup_reason.clone().unwrap_or_else(|| {
                "interrupted cleanup left uncertain state; preserving worktree".to_owned()
            });
            report.retained.push(CleanupAction::Retained {
                task_id: Some(rec.task_id),
                path: wt_path,
                reason,
            });
            continue;
        }

        // Interrupted hook -> preserve uncertain state!
        if let Some(hook_name) = &rec.interrupted_hook {
            let reason = format!(
                "interrupted hook `{hook_name}` left uncertain side effects; retaining worktree"
            );
            record_retained_if_changed(journal, tracker_id, &rec, &reason, now).await;
            report.retained.push(CleanupAction::Retained {
                task_id: Some(rec.task_id),
                path: wt_path,
                reason,
            });
            continue;
        }

        if retained_plan_ids.contains(&rec.task_id) {
            let reason = "unfinished plan still needs its predecessor worktree".to_owned();
            record_retained_if_changed(journal, tracker_id, &rec, &reason, now).await;
            report.retained.push(CleanupAction::Retained {
                task_id: Some(rec.task_id),
                path: wt_path,
                reason,
            });
            continue;
        }

        // Unreviewed terminal tasks (`Canceled`) -> retain worktree!
        if rec.state == JournalState::Canceled {
            if !wt_path.exists() {
                continue;
            }
            let reason =
                "unreviewed worktree (task canceled without accepted review); retaining worktree"
                    .to_owned();
            record_retained_if_changed(journal, tracker_id, &rec, &reason, now).await;
            report.retained.push(CleanupAction::Retained {
                task_id: Some(rec.task_id),
                path: wt_path,
                reason,
            });
            continue;
        }

        // Human-owned or Learn-mode human-attempt worktrees -> always retain!
        if rec.owner == TaskOwner::Human || rec.effective_mode == ExecutionMode::Learn {
            if !wt_path.exists() {
                continue;
            }
            let reason = if rec.effective_mode == ExecutionMode::Learn {
                "Learn mode human attempt worktree; retaining worktree".to_owned()
            } else {
                "human-owned worktree; retaining worktree".to_owned()
            };
            record_retained_if_changed(journal, tracker_id, &rec, &reason, now).await;
            report.retained.push(CleanupAction::Retained {
                task_id: Some(rec.task_id),
                path: wt_path,
                reason,
            });
            continue;
        }

        // Must be `Done` with an accepted verification digest and intact independent evidence.
        let Some(expected_digest) = rec.verified_content_digest.as_deref() else {
            let reason =
                "unreviewed worktree (no accepted verification digest); retaining worktree"
                    .to_owned();
            record_retained_if_changed(journal, tracker_id, &rec, &reason, now).await;
            report.retained.push(CleanupAction::Retained {
                task_id: Some(rec.task_id),
                path: wt_path,
                reason,
            });
            continue;
        };

        let evidence_intact = rec.evidence_path.as_deref().is_some_and(|p| p.is_file());
        if !evidence_intact {
            let reason = "unreviewed worktree (independent verification evidence missing); retaining worktree".to_owned();
            record_retained_if_changed(journal, tracker_id, &rec, &reason, now).await;
            report.retained.push(CleanupAction::Retained {
                task_id: Some(rec.task_id),
                path: wt_path,
                reason,
            });
            continue;
        }

        // Worker must be completely stopped (no active worker, not fenced, no active claim, lock free).
        if active_task_ids.contains(&rec.task_id) || rec.fenced || rec.claimed_generation.is_some()
        {
            let reason = "worker still active, claimed, or fenced; retaining worktree".to_owned();
            record_retained_if_changed(journal, tracker_id, &rec, &reason, now).await;
            report.retained.push(CleanupAction::Retained {
                task_id: Some(rec.task_id),
                path: wt_path,
                reason,
            });
            continue;
        }

        let lock_path = match lock_path_for_task(&ctx.locks_dir, &rec.task_id) {
            Ok(p) => p,
            Err(err) => {
                let reason = format!("ambiguously owned worktree: invalid lock path: {err}");
                record_retained_if_changed(journal, tracker_id, &rec, &reason, now).await;
                report.retained.push(CleanupAction::Retained {
                    task_id: Some(rec.task_id),
                    path: wt_path,
                    reason,
                });
                continue;
            }
        };

        match WorktreeExecutionLock::is_held(&lock_path) {
            Ok(true) => {
                let reason = "worker execution lock still held; retaining worktree".to_owned();
                record_retained_if_changed(journal, tracker_id, &rec, &reason, now).await;
                report.retained.push(CleanupAction::Retained {
                    task_id: Some(rec.task_id),
                    path: wt_path,
                    reason,
                });
                continue;
            }
            Ok(false) => {}
            Err(err) => {
                let reason =
                    format!("failed to probe worker execution lock ({err}); retaining worktree");
                record_retained_if_changed(journal, tracker_id, &rec, &reason, now).await;
                report.retained.push(CleanupAction::Retained {
                    task_id: Some(rec.task_id),
                    path: wt_path,
                    reason,
                });
                continue;
            }
        }

        // Positive ownership check: must have valid WorktreeRecord and pass full revalidation.
        let wt_record = match rec
            .worktree_identity
            .as_deref()
            .ok_or_else(|| "missing worktree_identity in journal".to_owned())
            .and_then(|raw| WorktreeRecord::from_identity_string(raw).map_err(|e| e.to_string()))
        {
            Ok(r) => r,
            Err(err) => {
                let reason = format!("ambiguously owned worktree: {err}");
                record_retained_if_changed(journal, tracker_id, &rec, &reason, now).await;
                report.retained.push(CleanupAction::Retained {
                    task_id: Some(rec.task_id),
                    path: wt_path,
                    reason,
                });
                continue;
            }
        };

        if !wt_record.worktree_path.exists() {
            let reason =
                "ambiguously owned worktree: recorded worktree path no longer exists on disk"
                    .to_owned();
            record_retained_if_changed(journal, tracker_id, &rec, &reason, now).await;
            report.retained.push(CleanupAction::Retained {
                task_id: Some(rec.task_id),
                path: wt_path,
                reason,
            });
            continue;
        }

        if let Err(err) = manager.revalidate_worktree(&wt_record) {
            let reason = format!("ambiguously owned worktree: {err}");
            record_retained_if_changed(journal, tracker_id, &rec, &reason, now).await;
            report.retained.push(CleanupAction::Retained {
                task_id: Some(rec.task_id),
                path: wt_path,
                reason,
            });
            continue;
        }

        // Content digest check: contents must still match the accepted verification revision.
        let inspection = match manager.inspect_worktree(&wt_record) {
            Ok(ins) => ins,
            Err(err) => {
                let reason = format!("failed to inspect worktree ({err}); retaining worktree");
                record_retained_if_changed(journal, tracker_id, &rec, &reason, now).await;
                report.retained.push(CleanupAction::Retained {
                    task_id: Some(rec.task_id),
                    path: wt_path,
                    reason,
                });
                continue;
            }
        };

        if inspection.content_digest != expected_digest {
            let reason = format!(
                "dirty worktree: contents no longer match accepted verification digest (expected {}, observed {})",
                expected_digest, inspection.content_digest
            );
            record_retained_if_changed(journal, tracker_id, &rec, &reason, now).await;
            report.retained.push(CleanupAction::Retained {
                task_id: Some(rec.task_id),
                path: wt_path,
                reason,
            });
            continue;
        }

        // All invariants satisfied: run `before_remove` hook (if configured) and remove worktree.
        let mut before_remove_ran = false;
        let mut before_remove_warning: Option<String> = None;

        if let Some(script) = HookKind::BeforeRemove.script(&ctx.hooks) {
            let _ = journal
                .record_cleanup_state(
                    tracker_id,
                    &rec.task_id,
                    "running_before_remove",
                    Some("running before_remove hook prior to worktree removal".to_owned()),
                    Some("cleanup_started"),
                    Utc::now(),
                )
                .await;

            let hook_req = HookExecutionRequest::new(
                ctx.supervisor_bin.clone(),
                ctx.locks_dir.clone(),
                ctx.receipts_dir.clone(),
                tracker_id.clone(),
                rec.task_id.clone(),
                None,
                wt_record.clone(),
                HookKind::BeforeRemove,
                script.to_owned(),
                ctx.hooks.timeout_ms,
                ctx.profile.clone(),
                ctx.workflow_digest.clone(),
            );
            before_remove_ran = true;
            match run_supervised_hook(
                &manager,
                journal,
                hook_req,
                shutdown_rx.as_deref_mut(),
                Utc::now(),
            )
            .await
            {
                HookExecutionOutcome::Succeeded { .. } => {}
                HookExecutionOutcome::Failed { exit_status, .. } => {
                    // Per upstream SPEC §9.4: before_remove failure is logged and ignored; cleanup proceeds.
                    before_remove_warning = Some(format!(
                        "before_remove hook failed (exit={exit_status:?}); ignored per policy"
                    ));
                }
                HookExecutionOutcome::TimedOut { duration_ms, .. } => {
                    // Per upstream SPEC §9.4: before_remove timeout is logged and ignored; cleanup proceeds.
                    before_remove_warning = Some(format!(
                        "before_remove hook timed out after {duration_ms}ms; ignored per policy"
                    ));
                }
                HookExecutionOutcome::Interrupted { reason, .. } => {
                    let msg = format!(
                        "cleanup interrupted during before_remove hook ({reason}); preserving worktree"
                    );
                    let _ = journal
                        .record_cleanup_state(
                            tracker_id,
                            &rec.task_id,
                            "interrupted",
                            Some(msg.clone()),
                            Some("cleanup_interrupted"),
                            Utc::now(),
                        )
                        .await;
                    report.interrupted.push(CleanupAction::Interrupted {
                        task_id: rec.task_id,
                        path: wt_path,
                        reason: msg,
                    });
                    continue;
                }
                HookExecutionOutcome::LockContended { lock_path } => {
                    let reason = format!(
                        "cleanup deferred: execution lock contended at `{}`",
                        lock_path.display()
                    );
                    record_retained_if_changed(journal, tracker_id, &rec, &reason, now).await;
                    report.retained.push(CleanupAction::Retained {
                        task_id: Some(rec.task_id),
                        path: wt_path,
                        reason,
                    });
                    continue;
                }
                HookExecutionOutcome::Error(err) => {
                    before_remove_warning = Some(format!(
                        "before_remove hook error ({err}); ignored per policy"
                    ));
                }
            }
        }

        // Record `removing` stage durably BEFORE executing git worktree removal.
        let _ = journal
            .record_cleanup_state(
                tracker_id,
                &rec.task_id,
                "removing",
                Some("removing positively owned reviewed worktree".to_owned()),
                None,
                Utc::now(),
            )
            .await;

        if let Some(pause_ms) = ctx.pause_before_remove_ms {
            let sleep = tokio::time::sleep(Duration::from_millis(pause_ms));
            tokio::pin!(sleep);
            let interrupted = match shutdown_rx.as_deref_mut() {
                Some(rx) => tokio::select! {
                    biased;
                    cmd = rx.recv() => {
                        let reason = match cmd {
                            Some(WorkerCommand::Cancel { reason })
                            | Some(WorkerCommand::Shutdown { reason })
                            | Some(WorkerCommand::InterruptTurn { reason }) => reason,
                            Some(WorkerCommand::ApplyModeChange { .. })
                            | Some(WorkerCommand::DeliverSessionMessage { .. }) => continue,
                            None => "shutdown channel closed".to_owned(),
                        };
                        Some(reason)
                    }
                    () = &mut sleep => None,
                },
                None => {
                    sleep.await;
                    None
                }
            };
            if let Some(reason) = interrupted {
                let msg = format!(
                    "cleanup interrupted before worktree removal ({reason}); preserving worktree"
                );
                let _ = journal
                    .record_cleanup_state(
                        tracker_id,
                        &rec.task_id,
                        "interrupted",
                        Some(msg.clone()),
                        Some("cleanup_interrupted"),
                        Utc::now(),
                    )
                    .await;
                report.interrupted.push(CleanupAction::Interrupted {
                    task_id: rec.task_id,
                    path: wt_path,
                    reason: msg,
                });
                continue;
            }
        }

        // Acquire exclusive execution lock, re-verify digest under the lock, and remove worktree.
        let exec_lock = match WorktreeExecutionLock::try_acquire(&lock_path) {
            Ok(Some(lock)) => lock,
            Ok(None) => {
                let reason =
                    "cleanup deferred: execution lock became held before removal".to_owned();
                record_retained_if_changed(journal, tracker_id, &rec, &reason, now).await;
                report.retained.push(CleanupAction::Retained {
                    task_id: Some(rec.task_id),
                    path: wt_path,
                    reason,
                });
                continue;
            }
            Err(err) => {
                let reason = format!("cleanup deferred: failed to acquire lock: {err}");
                record_retained_if_changed(journal, tracker_id, &rec, &reason, now).await;
                report.retained.push(CleanupAction::Retained {
                    task_id: Some(rec.task_id),
                    path: wt_path,
                    reason,
                });
                continue;
            }
        };

        // Final TOCTOU check under exclusive execution lock before removal.
        let final_digest_ok = manager
            .inspect_worktree(&wt_record)
            .is_ok_and(|ins| ins.content_digest == expected_digest);
        if !final_digest_ok {
            drop(exec_lock);
            let reason =
                "dirty worktree: contents changed before removal; retaining worktree".to_owned();
            record_retained_if_changed(journal, tracker_id, &rec, &reason, now).await;
            report.retained.push(CleanupAction::Retained {
                task_id: Some(rec.task_id),
                path: wt_path,
                reason,
            });
            continue;
        }

        match manager.remove_worktree(&wt_record) {
            Ok(()) => {
                drop(exec_lock);
                let msg = match &before_remove_warning {
                    Some(w) => format!(
                        "removed positively owned reviewed worktree (evidence preserved; {w})"
                    ),
                    None => {
                        "removed positively owned reviewed worktree (evidence preserved)".to_owned()
                    }
                };
                let _ = journal
                    .record_cleanup_state(
                        tracker_id,
                        &rec.task_id,
                        "cleaned",
                        Some(msg),
                        Some("worktree_cleaned"),
                        Utc::now(),
                    )
                    .await;
                report.removed.push(CleanupAction::Removed {
                    task_id: rec.task_id,
                    worktree_path: wt_path,
                    before_remove_ran,
                    before_remove_warning,
                });
            }
            Err(err) => {
                drop(exec_lock);
                let reason = format!("worktree removal failed ({err}); retaining worktree");
                record_retained_if_changed(journal, tracker_id, &rec, &reason, now).await;
                report.retained.push(CleanupAction::Retained {
                    task_id: Some(rec.task_id),
                    path: wt_path,
                    reason,
                });
            }
        }
    }

    // Scan workspace_root for human-owned or ambiguously owned directories not in journal.
    if let Ok(entries) = fs::read_dir(manager.workspace_root()) {
        for entry in entries.flatten() {
            let path = entry.path();
            let canonical = fs::canonicalize(&path).unwrap_or_else(|_| path.clone());
            if !owned_paths.contains(&path) && !owned_paths.contains(&canonical) {
                report.retained.push(CleanupAction::Retained {
                    task_id: None,
                    path,
                    reason: "human-owned or ambiguously owned worktree (no matching journal ownership record)".to_owned(),
                });
            }
        }
    }

    report
}

async fn record_retained_if_changed(
    journal: &Journal,
    tracker_id: &TrackerId,
    rec: &crate::journal::JournalTaskRecord,
    reason: &str,
    now: DateTime<Utc>,
) {
    if rec.cleanup_state.as_deref() == Some("retained")
        && rec.cleanup_reason.as_deref() == Some(reason)
    {
        return;
    }
    let _ = journal
        .record_cleanup_state(
            tracker_id,
            &rec.task_id,
            "retained",
            Some(reason.to_owned()),
            Some("worktree_retained"),
            now,
        )
        .await;
}
