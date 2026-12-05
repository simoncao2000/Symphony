use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[path = "support/fixture_route.rs"]
mod fixture_route;

use chrono::{DateTime, TimeZone, Utc};
use symphony_core::{
    BaseRef, BoxFuture, ClaimRequest, CleanupAction, CleanupContext, CleanupReport,
    Dispatchability, FailClosedReloadAuthorizer, HookKind, HooksConfig, Journal, JournalState,
    PermissionChange, ProjectDb, REQUIRED_PROFILE_NAME, ReloadAuthorizer, ReloadOutcome, Scheduler,
    SeedJournalTask, SystemClock, Task, TaskId, TeardownReceipt, Tracker, TrackerError, TrackerId,
    TrackerState, WorkerCommand, WorkerEvent, WorkerEventEnvelope, WorkerLaunch, WorkerSpawner,
    Workflow, WorkflowConfig, WorkflowDigest, WorkflowFileFingerprint, check_permission_expansion,
    reconcile_terminal_worktrees,
};
use tokio::sync::mpsc;

// ---------------------------------------------------------------------------
// Shared fixtures
// ---------------------------------------------------------------------------

fn now() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 3, 1, 12, 0, 0).unwrap()
}

fn tracker_id() -> TrackerId {
    TrackerId::new("scripted").unwrap()
}

fn workflow_digest() -> WorkflowDigest {
    WorkflowDigest::from_bytes(b"phase2-lifecycle-tests")
}

fn base_doc() -> String {
    r#"---
tracker:
  kind: local
workspace:
  root: /tmp/symphony-phase2-worktrees
  base_ref: refs/heads/main
polling:
  interval_seconds: 30
agent:
  max_concurrent_agents: 1
codex:
  model: gpt-6.2-sol
  effort: high
  profile: symphony-worktree
verification:
  commands:
    - - cargo
      - check
---
Task {{ issue.identifier }}
"#
    .to_owned()
}

fn doc_with_hooks(hooks_body: &str) -> String {
    base_doc().replace("codex:\n", &format!("hooks:\n{hooks_body}codex:\n"))
}

async fn make_journal() -> Journal {
    let db = ProjectDb::open_in_memory_inline().expect("in-memory db");
    Journal::new(db).expect("journal schema")
}

async fn claim(journal: &Journal, task_id: &TaskId) -> u64 {
    journal
        .claim_task_atomic(
            ClaimRequest {
                resolved_route: None,
                tracker_id: tracker_id(),
                task_id: task_id.clone(),
                expected_tracker_revision: 1,
                expected_retry_generation: None,
                required_labels: Vec::new(),
                workflow_digest: workflow_digest(),
                max_task_turns: 20,
                task_timeout_seconds: 3600,
                now: now(),
            },
            None,
        )
        .await
        .expect("task claim")
        .generation
}

#[allow(clippy::too_many_arguments)]
async fn seed_record(
    journal: &Journal,
    task_id: &TaskId,
    state: JournalState,
    claimed_generation: Option<u64>,
    verified_content_digest: Option<String>,
    evidence_path: Option<PathBuf>,
    worktree_path: Option<PathBuf>,
) {
    journal
        .seed_task_record(SeedJournalTask {
            tracker_id: tracker_id(),
            task_id: task_id.clone(),
            state,
            current_generation: 1,
            claimed_generation,
            failure_count: 0,
            task_turns_used: 0,
            retry_due_at: None,
            block_reason: None,
            fenced: false,
            verified_content_digest,
            evidence_path,
            worktree_path,
            base_commit: None,
            now: now(),
        })
        .await
        .expect("seed task record");
}

// ---------------------------------------------------------------------------
// 2A: Hooks configuration and startup recovery
// ---------------------------------------------------------------------------

#[test]
fn a_hooks_config_defaults_validation_and_fatal_policy_match_upstream_9_4() {
    let defaults = Workflow::parse_str(&base_doc()).expect("default workflow");
    assert_eq!(defaults.config.hooks.timeout_ms, 60_000);
    assert!(!defaults.config.hooks.has_any_hook());
    assert_eq!(defaults.config.hooks, HooksConfig::default());

    let with_hooks = Workflow::parse_str(&doc_with_hooks(
        "  after_create: \"echo create\"\n  before_run: \"echo before\"\n  after_run: \"echo after\"\n  before_remove: \"echo remove\"\n  timeout_ms: 4500\n",
    ))
    .expect("valid hooks");
    assert_eq!(
        with_hooks.config.hooks.after_create.as_deref(),
        Some("echo create")
    );
    assert_eq!(with_hooks.config.hooks.timeout_ms, 4500);

    // Zero timeout is rejected.
    assert!(Workflow::parse_str(&doc_with_hooks("  timeout_ms: 0\n")).is_err());
    // Empty/whitespace-only script is rejected.
    assert!(Workflow::parse_str(&doc_with_hooks("  after_run: \"\"\n")).is_err());
    assert!(Workflow::parse_str(&doc_with_hooks("  after_run: \"  \"\n")).is_err());
    // NUL byte (YAML `\0` escape) is rejected.
    assert!(Workflow::parse_str(&doc_with_hooks("  before_run: \"echo \\0\"\n")).is_err());
    // Unknown field inside `hooks` is rejected.
    assert!(Workflow::parse_str(&doc_with_hooks("  bogus: \"x\"\n")).is_err());

    // Upstream SPEC §9.4 fatal-vs-non-fatal policy.
    assert!(HookKind::AfterCreate.is_fatal_on_failure());
    assert!(HookKind::BeforeRun.is_fatal_on_failure());
    assert!(!HookKind::AfterRun.is_fatal_on_failure());
    assert!(!HookKind::BeforeRemove.is_fatal_on_failure());
}

#[tokio::test]
async fn a_startup_recovery_fences_in_flight_hooks_even_with_teardown_receipt() {
    let journal = make_journal().await;

    // Live task interrupted mid-hook with a valid teardown receipt: fenced Blocked.
    let fenced = TaskId::new("hook-fenced").unwrap();
    let fenced_gen = claim(&journal, &fenced).await;
    seed_record(
        &journal,
        &fenced,
        JournalState::Running,
        Some(fenced_gen),
        None,
        None,
        None,
    )
    .await;
    journal
        .record_hook_started(
            &tracker_id(),
            &fenced,
            Some(fenced_gen),
            "before_remove",
            now(),
        )
        .await
        .unwrap();
    journal
        .record_teardown_receipt(
            &tracker_id(),
            TeardownReceipt {
                task_id: fenced.clone(),
                generation: fenced_gen,
                worktree_path: PathBuf::from("/tmp/symphony-phase2-worktrees/hook-fenced"),
                confirmed_at: now(),
                exit_status: Some(0),
                signal: None,
                group_disappeared: true,
                receipt_path: PathBuf::from("/tmp/receipts/hook-fenced.json"),
                receipt_sha256: Some("deadbeef".to_owned()),
            },
        )
        .await
        .unwrap();

    // Canceling task interrupted mid-hook with a valid receipt: finalized Canceled, hook preserved.
    let canceling = TaskId::new("hook-canceling").unwrap();
    let canceling_gen = claim(&journal, &canceling).await;
    seed_record(
        &journal,
        &canceling,
        JournalState::Canceling,
        Some(canceling_gen),
        None,
        None,
        None,
    )
    .await;
    journal
        .record_hook_started(
            &tracker_id(),
            &canceling,
            Some(canceling_gen),
            "before_remove",
            now(),
        )
        .await
        .unwrap();
    journal
        .record_teardown_receipt(
            &tracker_id(),
            TeardownReceipt {
                task_id: canceling.clone(),
                generation: canceling_gen,
                worktree_path: PathBuf::from("/tmp/symphony-phase2-worktrees/hook-canceling"),
                confirmed_at: now(),
                exit_status: Some(0),
                signal: None,
                group_disappeared: true,
                receipt_path: PathBuf::from("/tmp/receipts/hook-canceling.json"),
                receipt_sha256: Some("cafebabe".to_owned()),
            },
        )
        .await
        .unwrap();

    let report = journal
        .reconcile_on_startup_with_locked(
            &tracker_id(),
            None,
            &HashSet::new(),
            &HashMap::new(),
            now(),
        )
        .await
        .expect("startup reconciliation");

    assert!(report.interrupted_hooks.contains(&fenced));
    assert!(report.fenced_blocked.contains(&fenced));
    let fenced_rec = journal
        .get_task(&tracker_id(), &fenced)
        .await
        .unwrap()
        .expect("fenced record");
    assert_eq!(fenced_rec.state, JournalState::Blocked);
    assert!(fenced_rec.fenced);
    assert_eq!(fenced_rec.active_hook, None);
    assert_eq!(
        fenced_rec.interrupted_hook.as_deref(),
        Some("before_remove")
    );

    assert!(report.interrupted_hooks.contains(&canceling));
    assert!(report.finalized_canceled.contains(&canceling));
    let canceling_rec = journal
        .get_task(&tracker_id(), &canceling)
        .await
        .unwrap()
        .expect("canceling record");
    assert_eq!(canceling_rec.state, JournalState::Canceled);
    assert_eq!(canceling_rec.active_hook, None);
    assert_eq!(
        canceling_rec.interrupted_hook.as_deref(),
        Some("before_remove")
    );
}

// ---------------------------------------------------------------------------
// 2B: Reload permission expansion, fingerprinting, scheduler reload
// ---------------------------------------------------------------------------

#[test]
fn provider_capacity_and_category_fallback_expand_reload_permissions() {
    let mut old = Workflow::parse_str(&doc_with_hooks(
        "  after_run: \"echo after\"\n  timeout_ms: 60000\n",
    ))
    .unwrap()
    .config;
    let codex = symphony_core::ProviderId::codex();
    let other = symphony_core::ProviderId::new("other").unwrap();
    let category = symphony_core::policy::TaskCategory::new("docs").unwrap();
    old.provider_mut(&codex).unwrap().max_concurrent_agents = Some(2);
    old.providers
        .insert(other.clone(), old.provider(&codex).unwrap().clone());
    old.routing.categories.insert(category.clone(), other);

    for cap in [Some(3), None] {
        let mut candidate = old.clone();
        candidate
            .provider_mut(&codex)
            .unwrap()
            .max_concurrent_agents = cap;
        assert!(
            check_permission_expansion(&old, &candidate).is_expanded(),
            "provider cap {cap:?} widened"
        );
    }
    let mut candidate = old.clone();
    candidate.routing.categories.remove(&category);
    assert!(
        check_permission_expansion(&old, &candidate).is_expanded(),
        "category now routes to Codex"
    );
    let mut same_provider = old.clone();
    same_provider.routing.categories.insert(category, codex);
    assert!(!check_permission_expansion(&same_provider, &candidate).is_expanded());
}

#[test]
fn b_permission_expansion_classifies_narrowing_and_expanding_changes() {
    let old = Workflow::parse_str(&doc_with_hooks(
        "  after_run: \"echo after\"\n  timeout_ms: 60000\n",
    ))
    .expect("old workflow");
    let old_config = old.config.clone();

    // Scheduling/turn/retry/label changes are unchanged or narrowed.
    let mut polling = old_config.clone();
    polling.polling.interval_seconds = 45;
    assert_eq!(
        check_permission_expansion(&old_config, &polling),
        PermissionChange::UnchangedOrNarrowed
    );

    let mut concurrency = old_config.clone();
    concurrency.agent.max_concurrent_agents = 4;
    concurrency.agent.max_turns = 8;
    concurrency.agent.max_task_turns = 40;
    concurrency.agent.max_failure_retries = 5;
    concurrency.agent.retry_base_backoff_seconds = 30;
    assert_eq!(
        check_permission_expansion(&old_config, &concurrency),
        PermissionChange::UnchangedOrNarrowed
    );

    let mut labels = old_config.clone();
    labels
        .tracker
        .required_labels
        .push("extra-label".to_owned());
    assert_eq!(
        check_permission_expansion(&old_config, &labels),
        PermissionChange::UnchangedOrNarrowed
    );

    // Prompt-only changes never alter the config, so reload stays non-expanding.
    let prompt_changed = Workflow::parse_str(
        &doc_with_hooks("  after_run: \"echo after\"\n  timeout_ms: 60000\n").replace(
            "Task {{ issue.identifier }}",
            "Task changed {{ issue.identifier }}",
        ),
    )
    .expect("prompt-changed workflow");
    assert_eq!(
        check_permission_expansion(&old_config, &prompt_changed.config),
        PermissionChange::UnchangedOrNarrowed
    );

    // Hook removal and timeout decrease are narrowing.
    let mut removed_hook = old_config.clone();
    removed_hook.hooks.after_run = None;
    assert_eq!(
        check_permission_expansion(&old_config, &removed_hook),
        PermissionChange::UnchangedOrNarrowed
    );
    let mut shorter_timeout = old_config.clone();
    shorter_timeout.hooks.timeout_ms = 1000;
    assert_eq!(
        check_permission_expansion(&old_config, &shorter_timeout),
        PermissionChange::UnchangedOrNarrowed
    );

    // Permission/execution-surface expansions carry reasons.
    for (mutate, expected_reason) in [
        (
            Box::new(|cfg: &mut WorkflowConfig| {
                cfg.codex_mut().unwrap().model = symphony_core::ModelId::new("gpt-6-luna").unwrap();
            }) as Box<dyn Fn(&mut WorkflowConfig)>,
            "codex.model",
        ),
        (
            Box::new(|cfg: &mut WorkflowConfig| {
                cfg.codex_mut().unwrap().effort = Some(symphony_core::ReasoningEffort::Low);
            }),
            "codex.effort",
        ),
        (
            Box::new(|cfg: &mut WorkflowConfig| {
                cfg.codex_mut().unwrap().command.push("--extra".to_owned());
            }),
            "codex.command",
        ),
        (
            Box::new(|cfg: &mut WorkflowConfig| {
                cfg.workspace.root = PathBuf::from("/tmp/other-root");
            }),
            "workspace.root",
        ),
        (
            Box::new(|cfg: &mut WorkflowConfig| {
                cfg.hooks.after_create = Some("echo new".to_owned());
            }),
            "hooks.after_create added",
        ),
        (
            Box::new(|cfg: &mut WorkflowConfig| {
                cfg.hooks.after_run = Some("echo modified".to_owned());
            }),
            "hooks.after_run script modified",
        ),
        (
            Box::new(|cfg: &mut WorkflowConfig| {
                cfg.hooks.timeout_ms = 120_000;
            }),
            "hooks.timeout_ms increased",
        ),
        (
            Box::new(|cfg: &mut WorkflowConfig| {
                cfg.verification
                    .commands
                    .push(symphony_core::VerificationCommand {
                        argv: vec!["cargo".to_owned(), "test".to_owned()],
                    });
            }),
            "verification.commands",
        ),
    ] {
        let mut candidate = old_config.clone();
        mutate(&mut candidate);
        match check_permission_expansion(&old_config, &candidate) {
            PermissionChange::Expanded { reasons } => {
                assert!(
                    reasons
                        .iter()
                        .any(|reason| reason.contains(expected_reason)),
                    "expected reason containing `{expected_reason}`, got {reasons:?}"
                );
            }
            PermissionChange::UnchangedOrNarrowed => {
                panic!("expected expansion for `{expected_reason}`");
            }
        }
    }
}

#[test]
fn b_fingerprint_detects_editor_style_atomic_rename() {
    let dir = tempfile::tempdir().expect("tempdir");
    let target = dir.path().join("WORKFLOW.md");
    fs::write(&target, "version one\n").expect("write target");
    let before = WorkflowFileFingerprint::probe(&target).expect("probe before");

    let replacement = dir.path().join(".WORKFLOW.md.tmp");
    fs::write(&replacement, "version two is longer\n").expect("write temp replacement");
    fs::rename(&replacement, &target).expect("atomic rename over target");
    let after = WorkflowFileFingerprint::probe(&target).expect("probe after");

    assert_ne!(before.sha256, after.sha256);
    assert_ne!(before.len, after.len);
    #[cfg(unix)]
    assert_ne!(before.ino, after.ino, "rename must change the target inode");
}

struct ScriptedTracker {
    tracker_id: TrackerId,
    tasks: Vec<Task>,
}

impl ScriptedTracker {
    fn new(tasks: Vec<Task>) -> Self {
        Self {
            tracker_id: tracker_id(),
            tasks,
        }
    }
}

impl Tracker for ScriptedTracker {
    fn tracker_id(&self) -> &TrackerId {
        &self.tracker_id
    }

    fn by_states<'a>(
        &'a self,
        states: &'a [TrackerState],
    ) -> BoxFuture<'a, Result<Vec<Task>, TrackerError>> {
        let tasks: Vec<Task> = self
            .tasks
            .iter()
            .filter(|task| states.contains(&task.state))
            .cloned()
            .collect();
        Box::pin(async move { Ok(tasks) })
    }

    fn by_ids<'a>(&'a self, ids: &'a [TaskId]) -> BoxFuture<'a, Result<Vec<Task>, TrackerError>> {
        let tasks: Vec<Task> = self
            .tasks
            .iter()
            .filter(|task| ids.contains(&task.id))
            .cloned()
            .collect();
        Box::pin(async move { Ok(tasks) })
    }
}

fn open_task() -> Task {
    Task {
        provider: None,
        category: None,
        tracker_id: tracker_id(),
        id: TaskId::new("reload-task").unwrap(),
        identifier: "REL-1".to_owned(),
        title: "Reload task".to_owned(),
        description: None,
        state: TrackerState::Open,
        revision: 1,
        created_at: Some(now()),
        updated_at: Some(now()),
        priority: Some(1),
        labels: Vec::new(),
        dependencies: Vec::new(),
        chain: None,
        dispatchability: Dispatchability::Eligible,
    }
}

#[derive(Debug, Clone)]
struct RecordedLaunch {
    workflow_digest: Option<WorkflowDigest>,
}

struct RecordingWorker {
    launches: Mutex<Vec<RecordedLaunch>>,
}

impl RecordingWorker {
    fn new() -> Self {
        Self {
            launches: Mutex::new(Vec::new()),
        }
    }

    fn launches(&self) -> Vec<RecordedLaunch> {
        self.launches.lock().unwrap().clone()
    }
}

impl WorkerSpawner for RecordingWorker {
    fn spawn<'a>(
        &'a self,
        launch: WorkerLaunch,
        mut cmd_rx: mpsc::Receiver<WorkerCommand>,
        event_tx: mpsc::Sender<WorkerEventEnvelope>,
        _progress_tx: mpsc::Sender<symphony_core::ProgressEvent>,
    ) -> BoxFuture<'a, Result<(), symphony_core::AgentError>> {
        self.launches.lock().unwrap().push(RecordedLaunch {
            workflow_digest: launch.workflow.as_ref().map(|wf| wf.digest.clone()),
        });
        let tracker_id = launch.tracker_id;
        let task_id = launch.task_id;
        let generation = launch.generation;
        Box::pin(async move {
            tokio::spawn(async move {
                if let Some(cmd) = cmd_rx.recv().await {
                    let (was_canceled, was_shutdown) = match cmd {
                        WorkerCommand::Cancel { .. } => (true, false),
                        WorkerCommand::Shutdown { .. } => (false, true),
                        WorkerCommand::InterruptTurn { .. }
                        | WorkerCommand::ApplyModeChange { .. }
                        | WorkerCommand::DeliverSessionMessage { .. } => (false, false),
                    };
                    let _ = event_tx
                        .send(WorkerEventEnvelope {
                            tracker_id,
                            task_id,
                            generation,
                            event: WorkerEvent::TeardownComplete {
                                receipt: None,
                                was_canceled,
                                was_shutdown,
                            },
                        })
                        .await;
                }
            });
            Ok(())
        })
    }
}

async fn wait_for_launches(worker: &RecordingWorker, target: usize) {
    for _ in 0..2000 {
        if worker.launches().len() >= target {
            return;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    panic!("worker did not launch {target} task(s)");
}

#[tokio::test]
async fn b_scheduler_reload_rejects_invalid_and_unauthorized_and_pins_running_snapshot() {
    let original = Workflow::parse_str(&base_doc()).expect("original workflow");
    let original_digest = original.digest.clone();
    let candidate =
        Workflow::parse_str(&base_doc().replace("interval_seconds: 30", "interval_seconds: 45"))
            .expect("non-expanding candidate");
    let expanding =
        Workflow::parse_str(&base_doc().replace("model: gpt-6.2-sol", "model: gpt-6-luna"))
            .expect("expanding candidate");

    let journal = make_journal().await;
    let tracker = Arc::new(ScriptedTracker::new(vec![open_task()]));
    let worker = Arc::new(RecordingWorker::new());
    let (scheduler, handle) = Scheduler::with_clock(
        original.config.clone(),
        original_digest.clone(),
        tracker,
        journal,
        worker.clone(),
        std::sync::Arc::new(fixture_route::FixturePrecheck),
        Arc::new(SystemClock),
    );
    let scheduler = scheduler
        .with_workflow(Arc::new(original))
        .with_reload_authorizer(Arc::new(FailClosedReloadAuthorizer));
    let run_task = tokio::spawn(scheduler.run());

    wait_for_launches(&worker, 1).await;
    let pinned = worker.launches()[0]
        .workflow_digest
        .clone()
        .expect("worker launch carries pinned workflow snapshot");
    assert_eq!(pinned, original_digest);

    // Invalid candidate keeps the last valid digest and surfaces the error.
    let outcome = handle
        .reload_workflow(Err("invalid workflow candidate".to_owned()))
        .await
        .expect("reload response");
    match outcome {
        ReloadOutcome::RejectedInvalid {
            active_digest,
            error,
        } => {
            assert_eq!(active_digest, original_digest);
            assert!(error.contains("invalid workflow candidate"));
        }
        other => panic!("expected RejectedInvalid, got {other:?}"),
    }
    let status = handle.status().await.expect("status");
    assert_eq!(status.workflow_digest, original_digest.as_str());
    assert!(
        status
            .last_reload_error
            .as_deref()
            .is_some_and(|error| error.contains("invalid workflow candidate"))
    );

    // Valid non-expanding reload publishes without reauthorization.
    let outcome = handle
        .reload_workflow(Ok(candidate.clone()))
        .await
        .expect("reload response");
    match &outcome {
        ReloadOutcome::Published {
            reauthorized,
            new_digest,
            ..
        } => {
            assert!(!reauthorized);
            assert_eq!(new_digest, &candidate.digest);
        }
        other => panic!("expected Published, got {other:?}"),
    }
    let status = handle.status().await.expect("status");
    assert_eq!(status.workflow_digest, candidate.digest.as_str());
    // Already-running worker keeps its pinned snapshot across the reload.
    assert_eq!(
        worker.launches()[0].workflow_digest.as_ref(),
        Some(&original_digest)
    );

    // Permission-expanding reload is rejected fail-closed and exposes pending authorization.
    let outcome = handle
        .reload_workflow(Ok(expanding))
        .await
        .expect("reload response");
    match outcome {
        ReloadOutcome::RejectedUnauthorized {
            active_digest,
            reasons,
            error,
        } => {
            assert_eq!(active_digest, candidate.digest);
            assert!(reasons.iter().any(|reason| reason.contains("codex.model")));
            assert!(error.contains("requires authorization"));
        }
        other => panic!("expected RejectedUnauthorized, got {other:?}"),
    }
    let status = handle.status().await.expect("status");
    assert_eq!(status.workflow_digest, candidate.digest.as_str());
    assert!(
        status
            .pending_reload_authorization
            .as_deref()
            .is_some_and(|pending| pending.contains("codex.model"))
    );

    let _ = handle.shutdown("done".to_owned()).await;
    let _ = run_task.await;
}

struct ApproveAllReloads;

impl ReloadAuthorizer for ApproveAllReloads {
    fn authorize_reload<'a>(
        &'a self,
        _old: &'a WorkflowConfig,
        _new: &'a WorkflowConfig,
        _expansion_reasons: &'a [String],
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move { Ok(()) })
    }
}

#[tokio::test]
async fn b_scheduler_publishes_expanding_reload_with_approving_authorizer() {
    let original = Workflow::parse_str(&base_doc()).expect("original workflow");
    let expanding =
        Workflow::parse_str(&base_doc().replace("model: gpt-6.2-sol", "model: gpt-6-luna"))
            .expect("expanding candidate");
    let journal = make_journal().await;
    let tracker = Arc::new(ScriptedTracker::new(Vec::new()));
    let worker = Arc::new(RecordingWorker::new());
    let (scheduler, handle) = Scheduler::with_clock(
        original.config.clone(),
        original.digest.clone(),
        tracker,
        journal,
        worker,
        std::sync::Arc::new(fixture_route::FixturePrecheck),
        Arc::new(SystemClock),
    );
    let scheduler = scheduler
        .with_workflow(Arc::new(original))
        .with_reload_authorizer(Arc::new(ApproveAllReloads));
    let run_task = tokio::spawn(scheduler.run());

    let outcome = handle
        .reload_workflow(Ok(expanding.clone()))
        .await
        .expect("reload response");
    match outcome {
        ReloadOutcome::Published {
            reauthorized,
            new_digest,
            ..
        } => {
            assert!(reauthorized);
            assert_eq!(new_digest, expanding.digest);
        }
        other => panic!("expected Published, got {other:?}"),
    }
    let status = handle.status().await.expect("status");
    assert_eq!(status.workflow_digest, expanding.digest.as_str());
    assert!(status.pending_reload_authorization.is_none());

    let _ = handle.shutdown("done".to_owned()).await;
    let _ = run_task.await;
}

// ---------------------------------------------------------------------------
// 2C: Terminal worktree cleanup and interrupted cleanup recovery
// ---------------------------------------------------------------------------

fn git_cmd(repo: &Path, args: &[&str]) -> String {
    let out = Command::new("/usr/bin/git")
        .args([
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "core.fsmonitor=false",
            "-c",
            "user.name=Symphony Test",
            "-c",
            "user.email=test@example.invalid",
        ])
        .arg("-C")
        .arg(repo)
        .args(args)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .output()
        .expect("run git");
    assert!(
        out.status.success(),
        "git {args:?} failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

fn init_temp_repo(base_dir: &Path) -> PathBuf {
    let repo = base_dir.join("repo");
    fs::create_dir_all(&repo).expect("create repo dir");
    git_cmd(&repo, &["init", "-q", "-b", "main"]);
    fs::write(repo.join("README.md"), "base line\n").expect("write README");
    fs::write(repo.join("src.rs"), "pub fn value() -> u32 { 1 }\n").expect("write src");
    git_cmd(&repo, &["add", "."]);
    git_cmd(&repo, &["commit", "-q", "-m", "initial commit"]);
    repo
}

fn cleanup_context(repo: &Path, workspace_root: &Path, scratch: &Path) -> CleanupContext {
    let locks_dir = scratch.join("locks");
    let receipts_dir = scratch.join("receipts");
    fs::create_dir_all(&locks_dir).expect("locks dir");
    fs::create_dir_all(&receipts_dir).expect("receipts dir");
    CleanupContext {
        repo_dir: repo.to_path_buf(),
        workspace_root: workspace_root.to_path_buf(),
        locks_dir,
        receipts_dir,
        supervisor_bin: PathBuf::from("/usr/bin/false"),
        profile: symphony_core::ProfileName::new(REQUIRED_PROFILE_NAME).unwrap(),
        workflow_digest: workflow_digest(),
        hooks: HooksConfig::default(),
        pause_before_remove_ms: None,
    }
}

async fn claim_and_register(
    journal: &Journal,
    manager: &symphony_core::WorktreeManager,
    task_id: &TaskId,
) -> symphony_core::WorktreeRecord {
    let generation = claim(journal, task_id).await;
    let record = manager
        .prepare_worktree(
            task_id,
            &BaseRef::QualifiedRef("refs/heads/main".to_owned()),
            None,
        )
        .expect("prepare worktree");
    journal
        .record_worktree_registration(
            &tracker_id(),
            task_id,
            generation,
            record.base_commit.clone(),
            record.worktree_path.clone(),
            record.to_identity_string().expect("worktree identity"),
            now(),
        )
        .await
        .expect("register worktree");
    record
}

fn content_digest_of(
    manager: &symphony_core::WorktreeManager,
    record: &symphony_core::WorktreeRecord,
) -> String {
    manager
        .inspect_worktree(record)
        .expect("inspect worktree")
        .content_digest
}

fn retained_reason<'a>(report: &'a CleanupReport, task_id: &TaskId) -> Option<&'a str> {
    report.retained.iter().find_map(|action| match action {
        CleanupAction::Retained {
            task_id: Some(id),
            reason,
            ..
        } if id == task_id => Some(reason.as_str()),
        _ => None,
    })
}

fn was_removed(report: &CleanupReport, task_id: &TaskId) -> bool {
    report.removed.iter().any(|action| match action {
        CleanupAction::Removed { task_id: id, .. } => id == task_id,
        _ => false,
    })
}

fn human_owned_retained(report: &CleanupReport) -> bool {
    report.retained.iter().any(|action| match action {
        CleanupAction::Retained {
            task_id: None,
            reason,
            ..
        } => reason.contains("human-owned or ambiguously owned"),
        _ => false,
    })
}

#[tokio::test]
async fn c_cleanup_removes_only_owned_reviewed_stopped_worktrees_and_preserves_evidence() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let repo = init_temp_repo(tmp.path());
    let workspace_root = tmp.path().join("worktrees");
    let manager = symphony_core::WorktreeManager::new(&repo, &workspace_root).expect("manager");
    let journal = make_journal().await;
    let ctx = cleanup_context(&repo, &workspace_root, tmp.path());
    let evidence_dir = tmp.path().join("evidence");
    fs::create_dir_all(&evidence_dir).expect("evidence dir");

    // Positively owned, reviewed, clean, and stopped -> removed while evidence survives.
    let owned_id = TaskId::new("cleanup-owned").unwrap();
    let owned = claim_and_register(&journal, &manager, &owned_id).await;
    let owned_digest = content_digest_of(&manager, &owned);
    let owned_evidence = evidence_dir.join("cleanup-owned.md");
    fs::write(&owned_evidence, "review evidence\n").expect("owned evidence");
    seed_record(
        &journal,
        &owned_id,
        JournalState::Done,
        None,
        Some(owned_digest),
        Some(owned_evidence.clone()),
        Some(owned.worktree_path.clone()),
    )
    .await;

    // Dirty after verification -> retained.
    let dirty_id = TaskId::new("cleanup-dirty").unwrap();
    let dirty = claim_and_register(&journal, &manager, &dirty_id).await;
    let dirty_digest = content_digest_of(&manager, &dirty);
    let dirty_evidence = evidence_dir.join("cleanup-dirty.md");
    fs::write(&dirty_evidence, "review evidence\n").expect("dirty evidence");
    seed_record(
        &journal,
        &dirty_id,
        JournalState::Done,
        None,
        Some(dirty_digest),
        Some(dirty_evidence.clone()),
        Some(dirty.worktree_path.clone()),
    )
    .await;
    fs::write(
        dirty.worktree_path.join("README.md"),
        "edited after verification\n",
    )
    .expect("dirty edit");

    // Missing accepted digest -> retained as unreviewed.
    let no_digest_id = TaskId::new("cleanup-no-digest").unwrap();
    let no_digest = manager
        .prepare_worktree(
            &no_digest_id,
            &BaseRef::QualifiedRef("refs/heads/main".to_owned()),
            None,
        )
        .expect("prepare no-digest worktree");
    let no_digest_evidence = evidence_dir.join("cleanup-no-digest.md");
    fs::write(&no_digest_evidence, "review evidence\n").expect("no-digest evidence");
    seed_record(
        &journal,
        &no_digest_id,
        JournalState::Done,
        None,
        None,
        Some(no_digest_evidence),
        Some(no_digest.worktree_path.clone()),
    )
    .await;

    // Missing independent evidence -> retained as unreviewed.
    let no_evidence_id = TaskId::new("cleanup-no-evidence").unwrap();
    let no_evidence = claim_and_register(&journal, &manager, &no_evidence_id).await;
    let no_evidence_digest = content_digest_of(&manager, &no_evidence);
    seed_record(
        &journal,
        &no_evidence_id,
        JournalState::Done,
        None,
        Some(no_evidence_digest),
        Some(evidence_dir.join("missing-evidence.md")),
        Some(no_evidence.worktree_path.clone()),
    )
    .await;

    // Canceled without accepted review -> retained.
    let canceled_id = TaskId::new("cleanup-canceled").unwrap();
    let canceled = manager
        .prepare_worktree(
            &canceled_id,
            &BaseRef::QualifiedRef("refs/heads/main".to_owned()),
            None,
        )
        .expect("prepare canceled worktree");
    seed_record(
        &journal,
        &canceled_id,
        JournalState::Canceled,
        None,
        None,
        None,
        Some(canceled.worktree_path.clone()),
    )
    .await;

    // Interrupted hook -> retained.
    let interrupted_hook_id = TaskId::new("cleanup-hook").unwrap();
    let interrupted_hook = claim_and_register(&journal, &manager, &interrupted_hook_id).await;
    let interrupted_hook_digest = content_digest_of(&manager, &interrupted_hook);
    let interrupted_hook_evidence = evidence_dir.join("cleanup-hook.md");
    fs::write(&interrupted_hook_evidence, "review evidence\n").expect("hook evidence");
    seed_record(
        &journal,
        &interrupted_hook_id,
        JournalState::Done,
        None,
        Some(interrupted_hook_digest),
        Some(interrupted_hook_evidence.clone()),
        Some(interrupted_hook.worktree_path.clone()),
    )
    .await;
    journal
        .record_hook_interrupted(
            &tracker_id(),
            &interrupted_hook_id,
            Some(1),
            "before_remove",
            "controller crashed",
            now(),
        )
        .await
        .unwrap();

    // Interrupted cleanup state -> retained.
    let interrupted_cleanup_id = TaskId::new("cleanup-interrupted").unwrap();
    let interrupted_cleanup = claim_and_register(&journal, &manager, &interrupted_cleanup_id).await;
    let interrupted_cleanup_digest = content_digest_of(&manager, &interrupted_cleanup);
    let interrupted_cleanup_evidence = evidence_dir.join("cleanup-interrupted.md");
    fs::write(&interrupted_cleanup_evidence, "review evidence\n").expect("cleanup evidence");
    seed_record(
        &journal,
        &interrupted_cleanup_id,
        JournalState::Done,
        None,
        Some(interrupted_cleanup_digest),
        Some(interrupted_cleanup_evidence.clone()),
        Some(interrupted_cleanup.worktree_path.clone()),
    )
    .await;
    journal
        .record_cleanup_state(
            &tracker_id(),
            &interrupted_cleanup_id,
            "interrupted",
            Some("cleanup was interrupted mid-removal".to_owned()),
            Some("cleanup_interrupted"),
            now(),
        )
        .await
        .unwrap();

    // Human-owned directory without a journal ownership record -> retained.
    let human_dir = workspace_root.join("human-owned-dir");
    fs::create_dir_all(&human_dir).expect("human dir");

    let report = reconcile_terminal_worktrees(
        &journal,
        &tracker_id(),
        &HashSet::new(),
        &HashSet::new(),
        &ctx,
        None,
        now(),
    )
    .await;

    assert!(was_removed(&report, &owned_id));
    assert_eq!(report.removed.len(), 1);
    assert!(!owned.worktree_path.exists());
    assert!(
        owned_evidence.is_file(),
        "independent evidence must survive removal"
    );

    assert!(
        retained_reason(&report, &dirty_id).is_some_and(|reason| reason.contains("dirty worktree"))
    );
    assert!(dirty.worktree_path.exists());

    assert!(
        retained_reason(&report, &no_digest_id).is_some_and(|reason| reason.contains("unreviewed"))
    );
    assert!(no_digest.worktree_path.exists());

    assert!(
        retained_reason(&report, &no_evidence_id)
            .is_some_and(|reason| { reason.contains("unreviewed") && reason.contains("evidence") })
    );
    assert!(no_evidence.worktree_path.exists());

    assert!(
        retained_reason(&report, &canceled_id).is_some_and(|reason| reason.contains("canceled"))
    );
    assert!(canceled.worktree_path.exists());

    assert!(
        retained_reason(&report, &interrupted_hook_id)
            .is_some_and(|reason| reason.contains("interrupted hook"))
    );
    assert!(interrupted_hook.worktree_path.exists());
    assert!(interrupted_hook_evidence.is_file());

    assert!(
        retained_reason(&report, &interrupted_cleanup_id)
            .is_some_and(|reason| reason.contains("interrupted"))
    );
    assert!(interrupted_cleanup.worktree_path.exists());
    assert!(interrupted_cleanup_evidence.is_file());

    assert!(human_owned_retained(&report));
    assert!(human_dir.is_dir());

    // Repeated reconciliation is idempotent and preserves remaining work/evidence.
    let second = reconcile_terminal_worktrees(
        &journal,
        &tracker_id(),
        &HashSet::new(),
        &HashSet::new(),
        &ctx,
        None,
        now(),
    )
    .await;
    assert!(second.removed.is_empty());
    assert!(!owned.worktree_path.exists());
    assert!(owned_evidence.is_file());
    for path in [
        &dirty.worktree_path,
        &no_digest.worktree_path,
        &no_evidence.worktree_path,
        &canceled.worktree_path,
        &interrupted_hook.worktree_path,
        &interrupted_cleanup.worktree_path,
        &human_dir,
    ] {
        assert!(
            path.exists(),
            "retained path must survive: {}",
            path.display()
        );
    }
    assert!(
        retained_reason(&second, &interrupted_cleanup_id)
            .is_some_and(|reason| reason.contains("interrupted"))
    );
}

#[tokio::test]
async fn c_startup_recovery_marks_inflight_cleanup_interrupted_and_is_idempotent() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let repo = init_temp_repo(tmp.path());
    let workspace_root = tmp.path().join("worktrees");
    let manager = symphony_core::WorktreeManager::new(&repo, &workspace_root).expect("manager");
    let journal = make_journal().await;
    let ctx = cleanup_context(&repo, &workspace_root, tmp.path());
    let evidence_dir = tmp.path().join("evidence");
    fs::create_dir_all(&evidence_dir).expect("evidence dir");

    for (name, stage) in [
        ("cleanup-before-remove", "running_before_remove"),
        ("cleanup-removing", "removing"),
    ] {
        let task_id = TaskId::new(name).unwrap();
        let record = manager
            .prepare_worktree(
                &task_id,
                &BaseRef::QualifiedRef("refs/heads/main".to_owned()),
                None,
            )
            .expect("prepare worktree");
        let evidence = evidence_dir.join(format!("{name}.md"));
        fs::write(&evidence, "review evidence\n").expect("evidence");
        seed_record(
            &journal,
            &task_id,
            JournalState::Done,
            None,
            None,
            Some(evidence.clone()),
            Some(record.worktree_path.clone()),
        )
        .await;
        journal
            .record_cleanup_state(
                &tracker_id(),
                &task_id,
                stage,
                Some("cleanup was running when the controller died".to_owned()),
                Some("cleanup_started"),
                now(),
            )
            .await
            .unwrap();
    }

    let report = journal
        .reconcile_on_startup_with_locked(
            &tracker_id(),
            None,
            &HashSet::new(),
            &HashMap::new(),
            now(),
        )
        .await
        .expect("startup reconciliation");
    assert_eq!(report.interrupted_cleanups.len(), 2);

    for (name, expected_hook) in [
        ("cleanup-before-remove", Some("before_remove")),
        ("cleanup-removing", None),
    ] {
        let task_id = TaskId::new(name).unwrap();
        let rec = journal
            .get_task(&tracker_id(), &task_id)
            .await
            .unwrap()
            .expect("task record");
        assert_eq!(rec.cleanup_state.as_deref(), Some("interrupted"));
        assert!(
            rec.cleanup_reason
                .as_deref()
                .is_some_and(|reason| reason.contains("interrupted cleanup"))
        );
        assert_eq!(rec.interrupted_hook.as_deref(), expected_hook);
        assert_eq!(rec.active_hook, None);
    }

    for _ in 0..2 {
        let cleanup = reconcile_terminal_worktrees(
            &journal,
            &tracker_id(),
            &HashSet::new(),
            &HashSet::new(),
            &ctx,
            None,
            now(),
        )
        .await;
        assert!(cleanup.removed.is_empty());
        for name in ["cleanup-before-remove", "cleanup-removing"] {
            let task_id = TaskId::new(name).unwrap();
            let rec = journal
                .get_task(&tracker_id(), &task_id)
                .await
                .unwrap()
                .expect("task record");
            assert_eq!(rec.cleanup_state.as_deref(), Some("interrupted"));
            assert!(
                retained_reason(&cleanup, &task_id)
                    .is_some_and(|reason| reason.contains("interrupted"))
            );
            assert!(rec.worktree_path.as_ref().is_some_and(|path| path.exists()));
            assert!(
                rec.evidence_path
                    .as_ref()
                    .is_some_and(|path| path.is_file())
            );
        }
    }
}
