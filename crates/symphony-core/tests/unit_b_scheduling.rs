use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[path = "support/fixture_route.rs"]
mod fixture_route;
#[path = "support/phase5a_fallback.rs"]
mod phase5a_fallback;
#[path = "support/phase5b_fallback.rs"]
mod phase5b_fallback;
#[path = "support/phase5c_accounting.rs"]
mod phase5c_accounting;

use chrono::{DateTime, TimeZone, Utc};
use symphony_core::{
    AgentError, Attempt, BoxFuture, ChainPosition, ClaimRequest, Clock, DependencyRef,
    Dispatchability, Journal, JournalError, JournalState, LocalTrackerTxHook, ProgressEvent,
    ProjectDb, Scheduler, SeedJournalTask, Task, TaskId, TeardownReceipt, TokioAnchoredClock,
    Tracker, TrackerError, TrackerId, TrackerState, UsageSnapshot, WorkerCommand, WorkerEvent,
    WorkerEventEnvelope, WorkerLaunch, WorkerSpawner, Workflow, WorkflowDigest,
};
use tempfile::tempdir;
use tokio::sync::{Notify, mpsc};

fn make_workflow(
    required_labels: &[&str],
    max_concurrent: u32,
    max_open_by_state: Option<u32>,
    max_failure_retries: u32,
    retry_base_secs: u64,
    retry_max_secs: u64,
) -> Workflow {
    let labels_yaml = if required_labels.is_empty() {
        "[]".to_owned()
    } else {
        format!(
            "[{}]",
            required_labels
                .iter()
                .map(|l| format!("\"{l}\""))
                .collect::<Vec<_>>()
                .join(", ")
        )
    };
    let by_state_yaml = match max_open_by_state {
        Some(limit) => format!("    Open: {limit}"),
        None => "    {}".to_owned(),
    };
    let doc = if max_open_by_state.is_some() {
        format!(
            r#"---
tracker:
  kind: local
  required_labels: {labels_yaml}
workspace:
  root: /tmp/symphony-test-worktrees
  base_ref: refs/heads/main
polling:
  interval_seconds: 30
agent:
  max_concurrent_agents: {max_concurrent}
  max_concurrent_agents_by_state:
{by_state_yaml}
  max_turns: 4
  max_task_turns: 20
  max_failure_retries: {max_failure_retries}
  retry_base_backoff_seconds: {retry_base_secs}
  retry_max_backoff_seconds: {retry_max_secs}
  inactivity_timeout_seconds: 300
  task_timeout_seconds: 3600
codex:
  model: gpt-6.2-sol
  effort: high
  profile: symphony-worktree
verification:
  commands:
    - - cargo
      - check
---
Task {{{{ issue.identifier }}}}: {{{{ issue.title }}}}
"#
        )
    } else {
        format!(
            r#"---
tracker:
  kind: local
  required_labels: {labels_yaml}
workspace:
  root: /tmp/symphony-test-worktrees
  base_ref: refs/heads/main
polling:
  interval_seconds: 30
agent:
  max_concurrent_agents: {max_concurrent}
  max_turns: 4
  max_task_turns: 20
  max_failure_retries: {max_failure_retries}
  retry_base_backoff_seconds: {retry_base_secs}
  retry_max_backoff_seconds: {retry_max_secs}
  inactivity_timeout_seconds: 300
  task_timeout_seconds: 3600
codex:
  model: gpt-6.2-sol
  effort: high
  profile: symphony-worktree
verification:
  commands:
    - - cargo
      - check
---
Task {{{{ issue.identifier }}}}: {{{{ issue.title }}}}
"#
        )
    };
    Workflow::parse_str(&doc).expect("valid workflow")
}

#[derive(Default)]
struct ScriptedTrackerState {
    tasks: BTreeMap<TaskId, Task>,
    fail_by_states: Option<String>,
    fail_by_ids: Option<String>,
    omit_ids_on_refresh: Vec<TaskId>,
}

struct ScriptedTracker {
    tracker_id: TrackerId,
    state: Mutex<ScriptedTrackerState>,
}

impl ScriptedTracker {
    fn new(tasks: Vec<Task>) -> Self {
        let mut map = BTreeMap::new();
        for t in tasks {
            map.insert(t.id.clone(), t);
        }
        Self {
            tracker_id: TrackerId::new("scripted").unwrap(),
            state: Mutex::new(ScriptedTrackerState {
                tasks: map,
                ..Default::default()
            }),
        }
    }

    fn set_fail_by_states(&self, msg: Option<&str>) {
        self.state.lock().unwrap().fail_by_states = msg.map(str::to_owned);
    }

    fn set_fail_by_ids(&self, msg: Option<&str>) {
        self.state.lock().unwrap().fail_by_ids = msg.map(str::to_owned);
    }

    fn omit_on_refresh(&self, id: TaskId) {
        self.state.lock().unwrap().omit_ids_on_refresh.push(id);
    }

    fn set_dispatchability(&self, id: &TaskId, disp: Dispatchability) {
        if let Some(task) = self.state.lock().unwrap().tasks.get_mut(id) {
            task.dispatchability = disp;
            task.revision += 1;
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
        let state = self.state.lock().unwrap();
        let res = if let Some(ref msg) = state.fail_by_states {
            Err(TrackerError::Unavailable {
                reason: msg.clone(),
            })
        } else {
            Ok(state
                .tasks
                .values()
                .filter(|t| states.contains(&t.state))
                .cloned()
                .collect())
        };
        Box::pin(async move { res })
    }

    fn by_ids<'a>(&'a self, ids: &'a [TaskId]) -> BoxFuture<'a, Result<Vec<Task>, TrackerError>> {
        let state = self.state.lock().unwrap();
        let res = if let Some(ref msg) = state.fail_by_ids {
            Err(TrackerError::Unavailable {
                reason: msg.clone(),
            })
        } else {
            Ok(ids
                .iter()
                .filter(|id| !state.omit_ids_on_refresh.contains(id))
                .filter_map(|id| state.tasks.get(id).cloned())
                .collect())
        };
        Box::pin(async move { res })
    }
}

#[allow(clippy::too_many_arguments)]
fn make_task(
    tracker_id: &str,
    id: &str,
    identifier: &str,
    priority: Option<u8>,
    created_at: Option<DateTime<Utc>>,
    labels: &[&str],
    dependencies: Vec<DependencyRef>,
    dispatchability: Dispatchability,
    state: TrackerState,
) -> Task {
    Task {
        provider: None,
        category: None,
        tracker_id: TrackerId::new(tracker_id).unwrap(),
        id: TaskId::new(id).unwrap(),
        identifier: identifier.to_owned(),
        title: format!("Title {identifier}"),
        description: None,
        state,
        revision: 1,
        created_at,
        updated_at: created_at,
        priority,
        labels: labels.iter().map(|s| (*s).to_owned()).collect(),
        dependencies,
        chain: None,
        dispatchability,
    }
}

#[derive(Debug, Clone)]
struct LaunchRecord {
    task_id: TaskId,
    identifier: String,
    attempt: Attempt,
    launched_at: DateTime<Utc>,
    route: symphony_core::ResolvedRoute,
}

enum WorkerBehavior {
    ImmediateReview,
    ImmediateTransientFail,
}

struct ScriptedWorker<C: Clock> {
    clock: Arc<C>,
    behavior: WorkerBehavior,
    launches: Mutex<Vec<LaunchRecord>>,
    launch_notify: Notify,
}

impl<C: Clock> ScriptedWorker<C> {
    fn new(clock: Arc<C>, behavior: WorkerBehavior) -> Self {
        Self {
            clock,
            behavior,
            launches: Mutex::new(Vec::new()),
            launch_notify: Notify::new(),
        }
    }

    fn launches(&self) -> Vec<LaunchRecord> {
        self.launches.lock().unwrap().clone()
    }

    async fn wait_for_launches(&self, target: usize) {
        while self.launches.lock().unwrap().len() < target {
            self.launch_notify.notified().await;
        }
    }
}

impl<C: Clock + 'static> WorkerSpawner for ScriptedWorker<C> {
    fn spawn<'a>(
        &'a self,
        launch: WorkerLaunch,
        _cmd_rx: mpsc::Receiver<WorkerCommand>,
        event_tx: mpsc::Sender<WorkerEventEnvelope>,
        _progress_tx: mpsc::Sender<ProgressEvent>,
    ) -> BoxFuture<'a, Result<(), AgentError>> {
        let now = self.clock.now_utc();
        self.launches.lock().unwrap().push(LaunchRecord {
            task_id: launch.task_id.clone(),
            identifier: launch.task.identifier.clone(),
            attempt: launch.attempt,
            launched_at: now,
            route: launch.resolved_route.clone(),
        });
        self.launch_notify.notify_waiters();

        match self.behavior {
            WorkerBehavior::ImmediateReview => Box::pin(async move {
                tokio::spawn(async move {
                    let _ = event_tx
                        .send(WorkerEventEnvelope {
                            tracker_id: launch.tracker_id.clone(),
                            task_id: launch.task_id.clone(),
                            generation: launch.generation,
                            event: WorkerEvent::Prepared {
                                base_commit: None,
                                worktree_path: Some(PathBuf::from(format!(
                                    "/tmp/wt/{}",
                                    launch.task_id
                                ))),
                                worktree_identity: None,
                            },
                        })
                        .await;
                    let _ = event_tx
                        .send(WorkerEventEnvelope {
                            tracker_id: launch.tracker_id.clone(),
                            task_id: launch.task_id.clone(),
                            generation: launch.generation,
                            event: WorkerEvent::ReadyForVerification {
                                summary: "done".to_owned(),
                                teardown_receipt: None,
                            },
                        })
                        .await;
                    let _ = event_tx
                        .send(WorkerEventEnvelope {
                            tracker_id: launch.tracker_id,
                            task_id: launch.task_id.clone(),
                            generation: launch.generation,
                            event: WorkerEvent::VerificationPassed {
                                worktree_content_digest: format!("ok-{}", launch.task_id),
                                evidence_path: None,
                                summary: "verified".to_owned(),
                            },
                        })
                        .await;
                });
                Ok(())
            }),
            WorkerBehavior::ImmediateTransientFail => Box::pin(async move {
                tokio::spawn(async move {
                    let _ = event_tx
                        .send(WorkerEventEnvelope {
                            tracker_id: launch.tracker_id.clone(),
                            task_id: launch.task_id.clone(),
                            generation: launch.generation,
                            event: WorkerEvent::Prepared {
                                base_commit: None,
                                worktree_path: None,
                                worktree_identity: None,
                            },
                        })
                        .await;
                    let _ = event_tx
                        .send(WorkerEventEnvelope {
                            tracker_id: launch.tracker_id,
                            task_id: launch.task_id,
                            generation: launch.generation,
                            event: WorkerEvent::Failed {
                                error: AgentError::Transient {
                                    message: "injected transient failure".to_owned(),
                                },
                                teardown_receipt: None,
                            },
                        })
                        .await;
                });
                Ok(())
            }),
        }
    }
}

// Clean shared-Arc stop-recording worker for B3!
struct HoldWorker<C: Clock> {
    clock: Arc<C>,
    launches: Arc<Mutex<Vec<LaunchRecord>>>,
    stopped: Arc<Mutex<Vec<(TaskId, String)>>>,
    releases: Arc<Mutex<HashMap<TaskId, Arc<Notify>>>>,
}

impl<C: Clock> HoldWorker<C> {
    fn new(clock: Arc<C>) -> Self {
        Self {
            clock,
            launches: Arc::new(Mutex::new(Vec::new())),
            stopped: Arc::new(Mutex::new(Vec::new())),
            releases: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    fn launches(&self) -> Vec<LaunchRecord> {
        self.launches.lock().unwrap().clone()
    }

    fn stopped(&self) -> Vec<(TaskId, String)> {
        self.stopped.lock().unwrap().clone()
    }

    fn release_to_review(&self, id: &TaskId) {
        if let Some(n) = self.releases.lock().unwrap().get(id) {
            n.notify_one();
        }
    }
}

impl<C: Clock + 'static> WorkerSpawner for HoldWorker<C> {
    fn spawn<'a>(
        &'a self,
        launch: WorkerLaunch,
        mut cmd_rx: mpsc::Receiver<WorkerCommand>,
        event_tx: mpsc::Sender<WorkerEventEnvelope>,
        _progress_tx: mpsc::Sender<ProgressEvent>,
    ) -> BoxFuture<'a, Result<(), AgentError>> {
        let now = self.clock.now_utc();
        self.launches.lock().unwrap().push(LaunchRecord {
            task_id: launch.task_id.clone(),
            identifier: launch.task.identifier.clone(),
            attempt: launch.attempt,
            launched_at: now,
            route: launch.resolved_route.clone(),
        });
        let release = Arc::new(Notify::new());
        self.releases
            .lock()
            .unwrap()
            .insert(launch.task_id.clone(), release.clone());
        let stopped = self.stopped.clone();

        Box::pin(async move {
            tokio::spawn(async move {
                let _ = event_tx
                    .send(WorkerEventEnvelope {
                        tracker_id: launch.tracker_id.clone(),
                        task_id: launch.task_id.clone(),
                        generation: launch.generation,
                        event: WorkerEvent::Prepared {
                            base_commit: None,
                            worktree_path: Some(PathBuf::from(format!(
                                "/tmp/wt/{}",
                                launch.task_id
                            ))),
                            worktree_identity: None,
                        },
                    })
                    .await;
                tokio::select! {
                    maybe_cmd = cmd_rx.recv() => {
                        let (reason, was_canceled, was_shutdown) = match maybe_cmd {
                            Some(WorkerCommand::Cancel { reason }) => (reason, true, false),
                            Some(WorkerCommand::Shutdown { reason }) => (reason, false, true),
                            Some(WorkerCommand::InterruptTurn { reason }) => (reason, false, false),
                            Some(WorkerCommand::ApplyModeChange { .. })
                            | Some(WorkerCommand::DeliverSessionMessage { .. }) => {
                                ("control".to_owned(), false, false)
                            }
                            None => ("closed".to_owned(), false, true),
                        };
                        stopped.lock().unwrap().push((launch.task_id.clone(), reason));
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
                    }
                    () = release.notified() => {
                        let _ = event_tx
                            .send(WorkerEventEnvelope {
                                tracker_id: launch.tracker_id,
                                task_id: launch.task_id.clone(),
                                generation: launch.generation,
                                event: WorkerEvent::VerificationPassed {
                                    worktree_content_digest: format!("ok-{}", launch.task_id),
                                    evidence_path: None,
                                    summary: "released to review".to_owned(),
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

async fn wait_until_idle(handle: &symphony_core::SchedulerHandle) {
    loop {
        let st = handle.status().await.expect("scheduler status");
        if st.active_workers.is_empty() {
            return;
        }
        tokio::task::yield_now().await;
    }
}

async fn settle_scheduler() {
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
}

/// B1: Paused Tokio clock, out-of-order insertion, exact priority/created_at/identifier
/// ordering (including missing priority and missing created_at), required labels,
/// and advisory blocker metadata with confirmed dispatchability (proving ONLY the
/// adapter interprets blocker semantics).
#[tokio::test(start_paused = true)]
async fn b1_deterministic_ranking_required_labels_and_advisory_blockers() {
    let t_early = Utc.with_ymd_and_hms(2026, 1, 1, 10, 0, 0).unwrap();
    let t_mid = Utc.with_ymd_and_hms(2026, 1, 1, 11, 0, 0).unwrap();
    let t_late = Utc.with_ymd_and_hms(2026, 1, 1, 12, 0, 0).unwrap();
    let clock = Arc::new(TokioAnchoredClock::new(t_late));

    // Deliberately insert tasks out of order!
    let tasks = vec![
        // Unranked (None priority), very early timestamp -> must rank AFTER P1..P4.
        make_task(
            "scripted",
            "t-unranked",
            "SYM-01",
            None,
            Some(t_early),
            &["ready", "phase-1"],
            vec![],
            Dispatchability::Eligible,
            TrackerState::Open,
        ),
        // Priority 4 -> must rank before unranked, after P1..P3.
        make_task(
            "scripted",
            "t-p4",
            "SYM-09",
            Some(4),
            Some(t_early),
            &["ready", "phase-1"],
            vec![],
            Dispatchability::Eligible,
            TrackerState::Open,
        ),
        // Priority 1, missing created_at -> must rank AFTER P1 with created_at!
        make_task(
            "scripted",
            "t-p1-notime",
            "SYM-00",
            Some(1),
            None,
            &["ready", "phase-1"],
            vec![],
            Dispatchability::Eligible,
            TrackerState::Open,
        ),
        // Priority 1, later created_at.
        make_task(
            "scripted",
            "t-p1-mid",
            "SYM-03",
            Some(1),
            Some(t_mid),
            &["ready", "phase-1"],
            vec![],
            Dispatchability::Eligible,
            TrackerState::Open,
        ),
        // Priority 1, earliest created_at, identifier SYM-10 (ties with SYM-02 -> SYM-02 first).
        make_task(
            "scripted",
            "t-p1-early-b",
            "SYM-10",
            Some(1),
            Some(t_early),
            &["ready", "phase-1"],
            vec![],
            Dispatchability::Eligible,
            TrackerState::Open,
        ),
        // Priority 1, earliest created_at, identifier SYM-02 -> MUST BE FIRST!
        make_task(
            "scripted",
            "t-p1-early-a",
            "SYM-02",
            Some(1),
            Some(t_early),
            &["ready", "phase-1"],
            vec![],
            Dispatchability::Eligible,
            TrackerState::Open,
        ),
        // Priority 2, MISSING required label "phase-1" -> MUST BE EXCLUDED!
        make_task(
            "scripted",
            "t-missing-label",
            "SYM-05",
            Some(2),
            Some(t_early),
            &["ready"],
            vec![],
            Dispatchability::Eligible,
            TrackerState::Open,
        ),
        // Priority 2, adapter says Ineligible -> MUST BE EXCLUDED!
        make_task(
            "scripted",
            "t-ineligible",
            "SYM-06",
            Some(2),
            Some(t_early),
            &["ready", "phase-1"],
            vec![],
            Dispatchability::Ineligible {
                reason: "adapter marked blocked".to_owned(),
            },
            TrackerState::Open,
        ),
        // Priority 2, carries an OPEN advisory blocker in `dependencies` metadata,
        // YET adapter confirms `Dispatchability::Eligible`!
        // Proves ONLY the adapter interprets blocker semantics (never duplicated in scheduler).
        make_task(
            "scripted",
            "t-advisory-blocker",
            "SYM-07",
            Some(2),
            Some(t_early),
            &["ready", "phase-1"],
            vec![DependencyRef {
                id: TaskId::new("advisory-open-parent").unwrap(),
                identifier: "EXT-99".to_owned(),
                state: TrackerState::Open,
                title: Some("Advisory non-blocking metadata".to_owned()),
            }],
            Dispatchability::Eligible,
            TrackerState::Open,
        ),
    ];

    let db = ProjectDb::open_in_memory_inline().unwrap();
    let journal = Journal::new(db).unwrap();
    let tracker = Arc::new(ScriptedTracker::new(tasks));
    let worker = Arc::new(ScriptedWorker::new(
        clock.clone(),
        WorkerBehavior::ImmediateReview,
    ));
    let wf = make_workflow(&["ready", "phase-1"], 1, Some(1), 3, 10, 300);

    let (scheduler, handle) = Scheduler::with_clock(
        wf.config,
        wf.digest,
        tracker,
        journal,
        worker.clone(),
        std::sync::Arc::new(fixture_route::FixturePrecheck),
        clock,
    );
    let sched_task = tokio::spawn(scheduler.run());

    // Wait for all 7 eligible tasks to dispatch one-by-one (max_concurrent = 1) in exact ranked order.
    worker.wait_for_launches(7).await;
    wait_until_idle(&handle).await;
    handle.trigger_tick().await.unwrap();
    wait_until_idle(&handle).await;

    let order: Vec<String> = worker
        .launches()
        .into_iter()
        .map(|r| r.identifier)
        .collect();
    assert_eq!(
        order,
        vec![
            "SYM-02", // P1, early, SYM-02
            "SYM-10", // P1, early, SYM-10
            "SYM-03", // P1, mid
            "SYM-00", // P1, missing created_at (last among P1)
            "SYM-07", // P2 with OPEN advisory blocker + adapter Dispatchability::Eligible
            "SYM-09", // P4
            "SYM-01", // unranked (None priority)
        ],
        "dispatch order must follow priority -> created_at (missing last) -> identifier, honoring adapter dispatchability and required_labels"
    );

    let _ = handle.shutdown("done".to_owned()).await;
    let _ = sched_task.await;
}

/// B2 (journal admission matrix & unique active generation constraint):
/// Admit 1 queued control task alongside Open tracker tasks held in HumanReview,
/// Blocked (plain and fenced), BudgetExhausted, Canceled, and Running (already claimed),
/// plus terminal Done/Canceled tracker tasks. ONLY the queued control task starts.
#[tokio::test(start_paused = true)]
async fn b2_journal_admission_excludes_halted_claimed_and_terminal_and_enforces_unique_active_gen()
{
    let t0 = Utc.with_ymd_and_hms(2026, 2, 1, 0, 0, 0).unwrap();
    let clock = Arc::new(TokioAnchoredClock::new(t0));
    let tracker_id = TrackerId::new("scripted").unwrap();

    let tasks = vec![
        make_task(
            "scripted",
            "control-queued",
            "SYM-1",
            Some(4),
            Some(t0),
            &[],
            vec![],
            Dispatchability::Eligible,
            TrackerState::Open,
        ),
        make_task(
            "scripted",
            "held-review",
            "SYM-2",
            Some(1),
            Some(t0),
            &[],
            vec![],
            Dispatchability::Eligible,
            TrackerState::Open,
        ),
        make_task(
            "scripted",
            "held-blocked",
            "SYM-3",
            Some(1),
            Some(t0),
            &[],
            vec![],
            Dispatchability::Eligible,
            TrackerState::Open,
        ),
        make_task(
            "scripted",
            "held-fenced",
            "SYM-4",
            Some(1),
            Some(t0),
            &[],
            vec![],
            Dispatchability::Eligible,
            TrackerState::Open,
        ),
        make_task(
            "scripted",
            "held-budget",
            "SYM-5",
            Some(1),
            Some(t0),
            &[],
            vec![],
            Dispatchability::Eligible,
            TrackerState::Open,
        ),
        make_task(
            "scripted",
            "held-canceled",
            "SYM-6",
            Some(1),
            Some(t0),
            &[],
            vec![],
            Dispatchability::Eligible,
            TrackerState::Open,
        ),
        make_task(
            "scripted",
            "already-claimed",
            "SYM-7",
            Some(1),
            Some(t0),
            &[],
            vec![],
            Dispatchability::Eligible,
            TrackerState::Open,
        ),
        make_task(
            "scripted",
            "terminal-done",
            "SYM-8",
            Some(1),
            Some(t0),
            &[],
            vec![],
            Dispatchability::Eligible,
            TrackerState::Done,
        ),
        make_task(
            "scripted",
            "terminal-canceled",
            "SYM-9",
            Some(1),
            Some(t0),
            &[],
            vec![],
            Dispatchability::Eligible,
            TrackerState::Canceled,
        ),
    ];

    let db = ProjectDb::open_in_memory_inline().unwrap();
    let journal = Journal::new(db).unwrap();

    // Seed journal fixtures for each held Open task.
    let fixtures = [
        ("held-review", JournalState::HumanReview, false, None),
        ("held-blocked", JournalState::Blocked, false, None),
        ("held-fenced", JournalState::Blocked, true, None),
        ("held-budget", JournalState::BudgetExhausted, false, None),
        ("held-canceled", JournalState::Canceled, false, None),
    ];
    for (id, st, fenced, claimed_gen) in fixtures {
        journal
            .seed_task_record(SeedJournalTask {
                tracker_id: tracker_id.clone(),
                task_id: TaskId::new(id).unwrap(),
                state: st,
                current_generation: 1,
                claimed_generation: claimed_gen,
                failure_count: 0,
                task_turns_used: 1,
                retry_due_at: None,
                block_reason: Some(format!("fixture {st}")),
                fenced,
                verified_content_digest: (st == JournalState::HumanReview)
                    .then(|| "digest-review".to_owned()),
                evidence_path: None,
                worktree_path: None,
                base_commit: None,
                now: t0,
            })
            .await
            .unwrap();
    }

    // Create a genuine active generation claim for `already-claimed` and verify a second
    // concurrent/duplicate claim is rejected by the journal + SQLite unique index!
    let wf = make_workflow(&[], 4, Some(4), 3, 10, 300);
    let first_claim = journal
        .claim_task_atomic(
            ClaimRequest {
                resolved_route: None,
                tracker_id: tracker_id.clone(),
                task_id: TaskId::new("already-claimed").unwrap(),
                expected_tracker_revision: 1,
                expected_retry_generation: None,
                required_labels: vec![],
                workflow_digest: wf.digest.clone(),
                max_task_turns: 20,
                task_timeout_seconds: 3600,
                now: t0,
            },
            None,
        )
        .await
        .expect("first claim succeeds");
    assert_eq!(first_claim.generation, 1);

    let duplicate_claim = journal
        .claim_task_atomic(
            ClaimRequest {
                resolved_route: None,
                tracker_id: tracker_id.clone(),
                task_id: TaskId::new("already-claimed").unwrap(),
                expected_tracker_revision: 1,
                expected_retry_generation: None,
                required_labels: vec![],
                workflow_digest: wf.digest.clone(),
                max_task_turns: 20,
                task_timeout_seconds: 3600,
                now: t0,
            },
            None,
        )
        .await
        .expect_err("second active claim on same task must be rejected");
    assert!(matches!(
        duplicate_claim,
        JournalError::NotAdmissible { .. } | JournalError::AlreadyClaimed { .. }
    ));

    // Note: Startup reconciliation will fence `already-claimed` (missing teardown receipt),
    // which ALSO keeps it excluded from dispatch! Let's run the scheduler and assert ONLY
    // `control-queued` starts.
    let tracker = Arc::new(ScriptedTracker::new(tasks));
    let worker = Arc::new(HoldWorker::new(clock.clone()));
    let (scheduler, handle) = Scheduler::with_clock(
        wf.config,
        wf.digest,
        tracker,
        journal.clone(),
        worker.clone(),
        std::sync::Arc::new(fixture_route::FixturePrecheck),
        clock,
    );
    let sched_task = tokio::spawn(scheduler.run());

    settle_scheduler().await;
    handle.trigger_tick().await.unwrap();
    settle_scheduler().await;
    handle.trigger_tick().await.unwrap();
    settle_scheduler().await;

    let launched_ids: Vec<String> = worker
        .launches()
        .into_iter()
        .map(|l| l.task_id.as_str().to_owned())
        .collect();
    assert_eq!(
        launched_ids,
        vec!["control-queued"],
        "ONLY the unclaimed Queued control task may dispatch"
    );

    let _ = handle.shutdown("done".to_owned()).await;
    let _ = sched_task.await;
}

/// B3: Saturate global and per-state slots (3rd eligible task waits for capacity);
/// inject candidate-fetch failure, ID-refresh failure, missing ID on refresh, and
/// newly unroutable task; verify which workers continue, which stop, and operator-visible state.
#[tokio::test(start_paused = true)]
async fn b3_slot_saturation_and_failure_injection_reconciliation() {
    let t0 = Utc.with_ymd_and_hms(2026, 3, 1, 0, 0, 0).unwrap();
    let clock = Arc::new(TokioAnchoredClock::new(t0));

    let t1 = TaskId::new("t1").unwrap();
    let t2 = TaskId::new("t2").unwrap();
    let t3 = TaskId::new("t3").unwrap();

    let tasks = vec![
        make_task(
            "scripted",
            "t1",
            "SYM-1",
            Some(1),
            Some(t0),
            &[],
            vec![],
            Dispatchability::Eligible,
            TrackerState::Open,
        ),
        make_task(
            "scripted",
            "t2",
            "SYM-2",
            Some(2),
            Some(t0),
            &[],
            vec![],
            Dispatchability::Eligible,
            TrackerState::Open,
        ),
        make_task(
            "scripted",
            "t3",
            "SYM-3",
            Some(3),
            Some(t0),
            &[],
            vec![],
            Dispatchability::Eligible,
            TrackerState::Open,
        ),
    ];

    // Global slots = 4, per-state Open slots = 2 -> tests per-state slot saturation first!
    let db = ProjectDb::open_in_memory_inline().unwrap();
    let journal = Journal::new(db).unwrap();
    let tracker = Arc::new(ScriptedTracker::new(tasks));
    let worker = Arc::new(HoldWorker::new(clock.clone()));
    let wf = make_workflow(&[], 4, Some(2), 3, 10, 300);

    let (scheduler, handle) = Scheduler::with_clock(
        wf.config,
        wf.digest,
        tracker.clone(),
        journal.clone(),
        worker.clone(),
        std::sync::Arc::new(fixture_route::FixturePrecheck),
        clock.clone(),
    );
    let sched_task = tokio::spawn(scheduler.run());

    settle_scheduler().await;
    let status = handle.status().await.unwrap();
    assert_eq!(
        status.active_workers.len(),
        2,
        "per-state Open limit 2 saturates at 2 workers"
    );
    let active_ids: Vec<&str> = status
        .active_workers
        .iter()
        .map(|w| w.task_id.as_str())
        .collect();
    assert_eq!(active_ids, vec!["t1", "t2"]);
    // T3 waited for capacity with 0 retries consumed.
    assert!(
        journal
            .get_task(tracker.tracker_id(), &t3)
            .await
            .unwrap()
            .is_none()
    );

    // 1. Inject candidate-fetch failure -> T1 and T2 CONTINUE; operator sees candidate error.
    tracker.set_fail_by_states(Some("candidate store unreachable"));
    handle.trigger_tick().await.unwrap();
    settle_scheduler().await;
    let status = handle.status().await.unwrap();
    assert_eq!(status.active_workers.len(), 2);
    assert!(
        status
            .last_candidate_error
            .as_deref()
            .unwrap_or("")
            .contains("candidate store unreachable")
    );
    tracker.set_fail_by_states(None);

    // 2. Inject ID-refresh failure -> T1 and T2 CONTINUE under their deadlines; operator sees refresh error.
    tracker.set_fail_by_ids(Some("transient by_ids outage"));
    handle.trigger_tick().await.unwrap();
    settle_scheduler().await;
    let status = handle.status().await.unwrap();
    assert_eq!(status.active_workers.len(), 2);
    assert!(
        worker.stopped().is_empty(),
        "ID refresh failure must NOT stop active workers"
    );
    assert!(
        status
            .last_refresh_error
            .as_deref()
            .unwrap_or("")
            .contains("transient by_ids outage")
    );
    tracker.set_fail_by_ids(None);

    // 3. Inject missing ID on successful refresh (omit T1) -> T1 STOPS (workspace retained, Blocked),
    //    T2 CONTINUES, and freed slot allows T3 to launch!
    tracker.omit_on_refresh(t1.clone());
    handle.trigger_tick().await.unwrap();
    settle_scheduler().await;
    handle.trigger_tick().await.unwrap();
    settle_scheduler().await;

    let t1_journal = journal
        .get_task(tracker.tracker_id(), &t1)
        .await
        .unwrap()
        .expect("t1 journal exists");
    assert_eq!(t1_journal.state, JournalState::Blocked);
    assert!(
        t1_journal
            .block_reason
            .as_deref()
            .unwrap_or("")
            .contains("missing from tracker")
    );
    assert!(
        t1_journal.worktree_path.is_some(),
        "workspace path must be retained when stopping missing task"
    );

    let status = handle.status().await.unwrap();
    let active_ids: Vec<&str> = status
        .active_workers
        .iter()
        .map(|w| w.task_id.as_str())
        .collect();
    assert_eq!(
        active_ids,
        vec!["t2", "t3"],
        "T2 continues and T3 takes the freed slot after T1 stops"
    );

    // 4. Inject newly unroutable task (T2 becomes Ineligible) -> T2 STOPS (workspace retained,
    //    released to Queued and not re-dispatched while ineligible), T3 CONTINUES, operator sees stop reason!
    tracker.set_dispatchability(
        &t2,
        Dispatchability::Ineligible {
            reason: "dependency added".to_owned(),
        },
    );
    handle.trigger_tick().await.unwrap();
    settle_scheduler().await;
    handle.trigger_tick().await.unwrap();
    settle_scheduler().await;

    let t2_journal = journal
        .get_task(tracker.tracker_id(), &t2)
        .await
        .unwrap()
        .expect("t2 journal exists");
    assert_eq!(t2_journal.state, JournalState::Queued);
    assert_eq!(t2_journal.failure_count, 0);
    assert!(t2_journal.worktree_path.is_some(), "workspace retained");
    assert!(
        t2_journal
            .retry_reason
            .as_deref()
            .unwrap_or("")
            .contains("unroutable")
    );

    let status = handle.status().await.unwrap();
    assert_eq!(status.active_workers.len(), 1);
    assert_eq!(status.active_workers[0].task_id, t3);
    assert!(
        status
            .recent_stop_reasons
            .get("t2")
            .map(String::as_str)
            .unwrap_or("")
            .contains("dependency added"),
        "operator status must expose stop reason for newly unroutable task"
    );

    // Also explicitly verify global concurrency saturation (`max_concurrent_agents = 1`, no per-state cap).
    let _ = handle.shutdown("done".to_owned()).await;
    let _ = sched_task.await;

    let db2 = ProjectDb::open_in_memory_inline().unwrap();
    let journal2 = Journal::new(db2).unwrap();
    let global_tasks = vec![
        make_task(
            "scripted",
            "g1",
            "SYM-1",
            Some(1),
            Some(t0),
            &[],
            vec![],
            Dispatchability::Eligible,
            TrackerState::Open,
        ),
        make_task(
            "scripted",
            "g2",
            "SYM-2",
            Some(2),
            Some(t0),
            &[],
            vec![],
            Dispatchability::Eligible,
            TrackerState::Open,
        ),
    ];
    let tracker2 = Arc::new(ScriptedTracker::new(global_tasks));
    let worker2 = Arc::new(HoldWorker::new(clock.clone()));
    let wf_global = make_workflow(&[], 1, None, 3, 10, 300);
    let (sched2, handle2) = Scheduler::with_clock(
        wf_global.config,
        wf_global.digest,
        tracker2,
        journal2,
        worker2,
        std::sync::Arc::new(fixture_route::FixturePrecheck),
        clock,
    );
    let sched_task2 = tokio::spawn(sched2.run());
    settle_scheduler().await;
    let st2 = handle2.status().await.unwrap();
    assert_eq!(
        st2.active_workers.len(),
        1,
        "global max_concurrent_agents=1 saturates at 1"
    );
    assert_eq!(st2.active_workers[0].task_id.as_str(), "g1");
    let _ = handle2.shutdown("done".to_owned()).await;
    let _ = sched_task2.await;
}

/// B4 (defaults + repeated polls + service restart):
/// 1 initial launch + at most 3 failure retries after 10s, 20s, and 40s.
/// Repeated polls and service restart cannot bypass backoff or the retry cap.
#[tokio::test(start_paused = true)]
async fn b4_failure_retry_backoff_10_20_40_and_restart_cannot_bypass_cap() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("b4.sqlite");
    let t0 = Utc.with_ymd_and_hms(2026, 4, 1, 0, 0, 0).unwrap();
    let clock = Arc::new(TokioAnchoredClock::new(t0));

    let task = make_task(
        "scripted",
        "flaky-1",
        "SYM-1",
        Some(1),
        Some(t0),
        &[],
        vec![],
        Dispatchability::Eligible,
        TrackerState::Open,
    );
    let tracker = Arc::new(ScriptedTracker::new(vec![task]));
    let wf = make_workflow(&[], 1, Some(1), 3, 10, 300);

    // Phase 1: Initial launch (t=0), retry #1 (t=10s), retry #2 (t=30s).
    let db1 = ProjectDb::open_inline(&db_path).unwrap();
    let journal1 = Journal::new(db1).unwrap();
    let worker1 = Arc::new(ScriptedWorker::new(
        clock.clone(),
        WorkerBehavior::ImmediateTransientFail,
    ));
    let (sched1, handle1) = Scheduler::with_clock(
        wf.config.clone(),
        wf.digest.clone(),
        tracker.clone(),
        journal1.clone(),
        worker1.clone(),
        std::sync::Arc::new(fixture_route::FixturePrecheck),
        clock.clone(),
    );
    let sched_task1 = tokio::spawn(sched1.run());

    // Launch 1 at t = 0s.
    worker1.wait_for_launches(1).await;
    wait_until_idle(&handle1).await;
    assert_eq!(worker1.launches().len(), 1);
    assert_eq!(worker1.launches()[0].attempt, Attempt::First);
    assert_eq!(worker1.launches()[0].launched_at, t0);

    // Advance 9s + repeated polls -> must NOT launch early!
    tokio::time::advance(Duration::from_secs(9)).await;
    handle1.trigger_tick().await.unwrap();
    handle1.trigger_tick().await.unwrap();
    wait_until_idle(&handle1).await;
    assert_eq!(worker1.launches().len(), 1, "must not bypass 10s backoff");

    // Advance 1s (t = 10s) -> Launch 2 (Retry #1).
    tokio::time::advance(Duration::from_secs(1)).await;
    worker1.wait_for_launches(2).await;
    wait_until_idle(&handle1).await;
    assert_eq!(worker1.launches().len(), 2);
    assert_eq!(worker1.launches()[1].attempt, Attempt::retry(1).unwrap());
    assert_eq!((worker1.launches()[1].launched_at - t0).num_seconds(), 10);

    // Advance 19s (t = 29s) + repeated polls -> still 2 launches.
    tokio::time::advance(Duration::from_secs(19)).await;
    handle1.trigger_tick().await.unwrap();
    wait_until_idle(&handle1).await;
    assert_eq!(worker1.launches().len(), 2, "must not bypass 20s backoff");

    // Advance 1s (t = 30s, +20s) -> Launch 3 (Retry #2).
    tokio::time::advance(Duration::from_secs(1)).await;
    worker1.wait_for_launches(3).await;
    wait_until_idle(&handle1).await;
    assert_eq!(worker1.launches().len(), 3);
    assert_eq!(worker1.launches()[2].attempt, Attempt::retry(2).unwrap());
    assert_eq!((worker1.launches()[2].launched_at - t0).num_seconds(), 30);

    // Simulate SERVICE RESTART mid-backoff (t = 30s, next retry due at t = 70s)!
    let _ = handle1.shutdown("simulated restart 1".to_owned()).await;
    let _ = sched_task1.await;

    let db2 = ProjectDb::open_inline(&db_path).unwrap();
    let journal2 = Journal::new(db2).unwrap();
    let worker2 = Arc::new(ScriptedWorker::new(
        clock.clone(),
        WorkerBehavior::ImmediateTransientFail,
    ));
    let (sched2, handle2) = Scheduler::with_clock(
        wf.config.clone(),
        wf.digest.clone(),
        tracker.clone(),
        journal2.clone(),
        worker2.clone(),
        std::sync::Arc::new(fixture_route::FixturePrecheck),
        clock.clone(),
    );
    let sched_task2 = tokio::spawn(sched2.run());

    // Advance 39s (t = 69s) + repeated polls after restart -> 0 new launches!
    wait_until_idle(&handle2).await;
    assert_eq!(worker2.launches().len(), 0);
    tokio::time::advance(Duration::from_secs(39)).await;
    handle2.trigger_tick().await.unwrap();
    handle2.trigger_tick().await.unwrap();
    wait_until_idle(&handle2).await;
    assert_eq!(
        worker2.launches().len(),
        0,
        "restart and repeated polls must not bypass remaining 40s backoff"
    );

    // Advance 1s (t = 70s, +40s) -> Launch 4 (Retry #3, the final failure retry!).
    tokio::time::advance(Duration::from_secs(1)).await;
    worker2.wait_for_launches(1).await;
    wait_until_idle(&handle2).await;
    assert_eq!(worker2.launches().len(), 1);
    assert_eq!(worker2.launches()[0].attempt, Attempt::retry(3).unwrap());
    assert_eq!((worker2.launches()[0].launched_at - t0).num_seconds(), 70);

    // After Launch 4 fails, task must be durably Blocked with failure_count = 4.
    let jrec = journal2
        .get_task(tracker.tracker_id(), &TaskId::new("flaky-1").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(jrec.state, JournalState::Blocked);
    assert_eq!(jrec.failure_count, 4);
    assert_eq!(jrec.cumulative_attempts, 4);

    // Repeated polls + long clock advance cannot bypass cap.
    tokio::time::advance(Duration::from_secs(600)).await;
    for _ in 0..4 {
        handle2.trigger_tick().await.unwrap();
        wait_until_idle(&handle2).await;
    }
    assert_eq!(worker2.launches().len(), 1);

    // Simulate SERVICE RESTART after hitting cap -> STILL 0 new launches!
    let _ = handle2.shutdown("simulated restart 2".to_owned()).await;
    let _ = sched_task2.await;

    let db3 = ProjectDb::open_inline(&db_path).unwrap();
    let journal3 = Journal::new(db3).unwrap();
    let worker3 = Arc::new(ScriptedWorker::new(
        clock.clone(),
        WorkerBehavior::ImmediateTransientFail,
    ));
    let (sched3, handle3) = Scheduler::with_clock(
        wf.config,
        wf.digest,
        tracker,
        journal3,
        worker3.clone(),
        std::sync::Arc::new(fixture_route::FixturePrecheck),
        clock,
    );
    let sched_task3 = tokio::spawn(sched3.run());
    wait_until_idle(&handle3).await;
    tokio::time::advance(Duration::from_secs(600)).await;
    handle3.trigger_tick().await.unwrap();
    wait_until_idle(&handle3).await;
    assert_eq!(
        worker3.launches().len(),
        0,
        "service restart after reaching retry cap must launch 0 additional attempts"
    );

    let _ = handle3.shutdown("done".to_owned()).await;
    let _ = sched_task3.await;
}

/// B4 (configured backoff ceiling tested separately):
/// base = 10s, max = 25s, max_failure_retries = 3 -> delays 10s, 20s, 25s (clamped!).
#[tokio::test(start_paused = true)]
async fn b4_configured_backoff_ceiling_clamps_exponential_growth() {
    let t0 = Utc.with_ymd_and_hms(2026, 4, 2, 0, 0, 0).unwrap();
    let clock = Arc::new(TokioAnchoredClock::new(t0));

    let task = make_task(
        "scripted",
        "cap-test",
        "SYM-1",
        Some(1),
        Some(t0),
        &[],
        vec![],
        Dispatchability::Eligible,
        TrackerState::Open,
    );
    let tracker = Arc::new(ScriptedTracker::new(vec![task]));
    let db = ProjectDb::open_in_memory_inline().unwrap();
    let journal = Journal::new(db).unwrap();
    let worker = Arc::new(ScriptedWorker::new(
        clock.clone(),
        WorkerBehavior::ImmediateTransientFail,
    ));
    let wf = make_workflow(&[], 1, Some(1), 3, 10, 25);

    let (sched, handle) = Scheduler::with_clock(
        wf.config,
        wf.digest,
        tracker,
        journal,
        worker.clone(),
        std::sync::Arc::new(fixture_route::FixturePrecheck),
        clock,
    );
    let sched_task = tokio::spawn(sched.run());

    worker.wait_for_launches(1).await;
    wait_until_idle(&handle).await;
    tokio::time::advance(Duration::from_secs(10)).await;
    worker.wait_for_launches(2).await;
    wait_until_idle(&handle).await;
    tokio::time::advance(Duration::from_secs(20)).await;
    worker.wait_for_launches(3).await;
    wait_until_idle(&handle).await;
    tokio::time::advance(Duration::from_secs(25)).await;
    worker.wait_for_launches(4).await;
    wait_until_idle(&handle).await;
    tokio::time::advance(Duration::from_secs(120)).await;
    handle.trigger_tick().await.unwrap();
    wait_until_idle(&handle).await;

    let offsets: Vec<i64> = worker
        .launches()
        .into_iter()
        .map(|l| (l.launched_at - t0).num_seconds())
        .collect();
    assert_eq!(
        offsets,
        vec![0, 10, 30, 55],
        "expected delays 10s, 20s, 25s (clamped by retry_max_backoff_seconds=25)"
    );

    let _ = handle.shutdown("done".to_owned()).await;
    let _ = sched_task.await;
}

/// B4 (slot contention consumes zero retries):
#[tokio::test(start_paused = true)]
async fn b4_slot_contention_consumes_zero_retries() {
    let t0 = Utc.with_ymd_and_hms(2026, 4, 3, 0, 0, 0).unwrap();
    let clock = Arc::new(TokioAnchoredClock::new(t0));
    let t1 = TaskId::new("slot-holder").unwrap();
    let t2 = TaskId::new("waiting-task").unwrap();

    let tasks = vec![
        make_task(
            "scripted",
            "slot-holder",
            "SYM-1",
            Some(1),
            Some(t0),
            &[],
            vec![],
            Dispatchability::Eligible,
            TrackerState::Open,
        ),
        make_task(
            "scripted",
            "waiting-task",
            "SYM-2",
            Some(2),
            Some(t0),
            &[],
            vec![],
            Dispatchability::Eligible,
            TrackerState::Open,
        ),
    ];

    let db = ProjectDb::open_in_memory_inline().unwrap();
    let journal = Journal::new(db).unwrap();
    let tracker = Arc::new(ScriptedTracker::new(tasks));
    let worker = Arc::new(HoldWorker::new(clock.clone()));
    let wf = make_workflow(&[], 1, Some(1), 3, 10, 300);

    let (sched, handle) = Scheduler::with_clock(
        wf.config,
        wf.digest,
        tracker.clone(),
        journal.clone(),
        worker.clone(),
        std::sync::Arc::new(fixture_route::FixturePrecheck),
        clock,
    );
    let sched_task = tokio::spawn(sched.run());

    settle_scheduler().await;
    // Run 5 polls across 150 seconds while T1 holds the single slot.
    for _ in 0..5 {
        tokio::time::advance(Duration::from_secs(30)).await;
        handle.trigger_tick().await.unwrap();
        settle_scheduler().await;
    }

    assert_eq!(worker.launches().len(), 1);
    assert!(
        journal
            .get_task(tracker.tracker_id(), &t2)
            .await
            .unwrap()
            .is_none()
    );

    // Release T1 -> T2 starts as Attempt::First with failure_count == 0!
    worker.release_to_review(&t1);
    settle_scheduler().await;
    handle.trigger_tick().await.unwrap();
    settle_scheduler().await;

    let launches = worker.launches();
    assert_eq!(launches.len(), 2);
    assert_eq!(launches[1].task_id, t2);
    assert_eq!(launches[1].attempt, Attempt::First);

    let t2_rec = journal
        .get_task(tracker.tracker_id(), &t2)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(t2_rec.failure_count, 0);

    let _ = handle.shutdown("done".to_owned()).await;
    let _ = sched_task.await;
}

/// D4 hook verification: per-thread cumulative usage high-water marks + task aggregate
/// updated atomically in one SQLite transaction, surviving restarts and duplicate/out-of-order delivery.
#[tokio::test]
async fn d4_hook_thread_usage_high_water_mark_atomic_and_restart_safe() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("usage.sqlite");
    let t0 = Utc.with_ymd_and_hms(2026, 5, 1, 0, 0, 0).unwrap();
    let tracker_id = TrackerId::new("local").unwrap();
    let task_id = TaskId::new("task-usage").unwrap();

    let db1 = ProjectDb::open(&db_path).unwrap();
    let journal1 = Journal::new(db1).unwrap();
    journal1
        .seed_task_record(SeedJournalTask {
            tracker_id: tracker_id.clone(),
            task_id: task_id.clone(),
            state: JournalState::Running,
            current_generation: 1,
            claimed_generation: Some(1),
            failure_count: 0,
            task_turns_used: 1,
            retry_due_at: None,
            block_reason: None,
            fenced: false,
            verified_content_digest: None,
            evidence_path: None,
            worktree_path: None,
            base_commit: None,
            now: t0,
        })
        .await
        .unwrap();

    // Replay cumulative totals 100, 100, 90, 140 on thread A -> expect 140 & reset anomaly detected.
    for total in [100u64, 100, 90, 140] {
        journal1
            .record_thread_usage(
                &tracker_id,
                &task_id,
                "thread-a",
                UsageSnapshot {
                    input_tokens: Some(total / 2),
                    output_tokens: Some(total - total / 2),
                    total_tokens: Some(total),
                },
                t0,
            )
            .await
            .unwrap();
    }
    let rec = journal1
        .get_task(&tracker_id, &task_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rec.usage.known_total_tokens, 140);
    assert!(rec.usage.reset_anomaly_detected);
    assert!(!rec.usage.has_unknown_usage);

    // Reopen DB (simulated process restart), replay 140 on thread-a, then report 10 on thread-b -> 150!
    drop(journal1);
    let db2 = ProjectDb::open(&db_path).unwrap();
    let journal2 = Journal::new(db2).unwrap();
    let after_dup = journal2
        .record_thread_usage(
            &tracker_id,
            &task_id,
            "thread-a",
            UsageSnapshot {
                input_tokens: Some(70),
                output_tokens: Some(70),
                total_tokens: Some(140),
            },
            t0,
        )
        .await
        .unwrap();
    assert_eq!(after_dup.known_total_tokens, 140);

    let after_b = journal2
        .record_thread_usage(
            &tracker_id,
            &task_id,
            "thread-b",
            UsageSnapshot {
                input_tokens: Some(4),
                output_tokens: Some(6),
                total_tokens: Some(10),
            },
            t0,
        )
        .await
        .unwrap();
    assert_eq!(after_b.known_total_tokens, 150);

    // Missing usage marks has_unknown_usage = true without erasing known totals.
    let after_missing = journal2
        .record_thread_usage(
            &tracker_id,
            &task_id,
            "thread-c",
            UsageSnapshot::default(),
            t0,
        )
        .await
        .unwrap();
    assert_eq!(after_missing.known_total_tokens, 150);
    assert!(after_missing.has_unknown_usage);
}

/// C3 hook verification: startup reconciliation recovers a generation with a valid
/// teardown receipt and fences a generation whose teardown receipt is missing.
#[tokio::test]
async fn c3_hook_startup_reconciliation_receipt_vs_missing_fencing() {
    let t0 = Utc.with_ymd_and_hms(2026, 6, 1, 0, 0, 0).unwrap();
    let db = ProjectDb::open_in_memory().unwrap();
    let journal = Journal::new(db).unwrap();
    let tracker_id = TrackerId::new("local").unwrap();
    let digest = WorkflowDigest::from_bytes(b"test-workflow");

    let with_receipt = TaskId::new("task-with-receipt").unwrap();
    let without_receipt = TaskId::new("task-without-receipt").unwrap();

    for id in [&with_receipt, &without_receipt] {
        journal
            .claim_task_atomic(
                ClaimRequest {
                    resolved_route: None,
                    tracker_id: tracker_id.clone(),
                    task_id: id.clone(),
                    expected_tracker_revision: 1,
                    expected_retry_generation: None,
                    required_labels: vec![],
                    workflow_digest: digest.clone(),
                    max_task_turns: 20,
                    task_timeout_seconds: 3600,
                    now: t0,
                },
                None,
            )
            .await
            .unwrap();
    }

    journal
        .record_teardown_receipt(
            &tracker_id,
            TeardownReceipt {
                task_id: with_receipt.clone(),
                generation: 1,
                worktree_path: PathBuf::from("/tmp/wt/with-receipt"),
                confirmed_at: t0,
                exit_status: Some(0),
                signal: None,
                group_disappeared: true,
                receipt_path: PathBuf::from("/tmp/receipts/g1.json"),
                receipt_sha256: Some("abc".to_owned()),
            },
        )
        .await
        .unwrap();

    let report = journal
        .reconcile_on_startup(&tracker_id, None, t0)
        .await
        .unwrap();
    assert_eq!(report.recovered_to_retry, vec![with_receipt.clone()]);
    assert_eq!(report.fenced_blocked, vec![without_receipt.clone()]);

    let rec_ok = journal
        .get_task(&tracker_id, &with_receipt)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rec_ok.state, JournalState::RetryWait);
    assert!(!rec_ok.fenced);

    let rec_fenced = journal
        .get_task(&tracker_id, &without_receipt)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rec_fenced.state, JournalState::Blocked);
    assert!(rec_fenced.fenced);
}

struct RefusingDoneHook {
    done_attempts: std::sync::atomic::AtomicUsize,
}

impl LocalTrackerTxHook for RefusingDoneHook {
    fn verify_claim_preconditions_in_tx(
        &self,
        _tx: &rusqlite::Transaction<'_>,
        _task_id: &TaskId,
        _expected_revision: u64,
        _required_labels: &[String],
    ) -> Result<(), TrackerError> {
        Ok(())
    }

    fn check_and_bump_revision_in_tx(
        &self,
        _tx: &rusqlite::Transaction<'_>,
        _task_id: &TaskId,
        _expected_revision: Option<u64>,
        _now: DateTime<Utc>,
    ) -> Result<u64, TrackerError> {
        Ok(2)
    }

    fn mark_canceled_in_tx(
        &self,
        _tx: &rusqlite::Transaction<'_>,
        _task_id: &TaskId,
        _now: DateTime<Utc>,
    ) -> Result<u64, TrackerError> {
        Ok(2)
    }

    fn mark_done_in_tx(
        &self,
        _tx: &rusqlite::Transaction<'_>,
        task_id: &TaskId,
        _expected_revision: Option<u64>,
        _now: DateTime<Utc>,
    ) -> Result<u64, TrackerError> {
        self.done_attempts
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Err(TrackerError::InvalidTransition {
            task_id: task_id.as_str().to_owned(),
            from: "Canceled".to_owned(),
            to: "Done".to_owned(),
            reason: "local task is no longer Open".to_owned(),
        })
    }
}

struct HookedTracker {
    inner: ScriptedTracker,
    hook: Arc<RefusingDoneHook>,
}

impl Tracker for HookedTracker {
    fn tracker_id(&self) -> &TrackerId {
        self.inner.tracker_id()
    }

    fn by_states<'a>(
        &'a self,
        states: &'a [TrackerState],
    ) -> BoxFuture<'a, Result<Vec<Task>, TrackerError>> {
        self.inner.by_states(states)
    }

    fn by_ids<'a>(&'a self, ids: &'a [TaskId]) -> BoxFuture<'a, Result<Vec<Task>, TrackerError>> {
        self.inner.by_ids(ids)
    }

    fn local_tx_hook(&self) -> Option<Arc<dyn LocalTrackerTxHook>> {
        Some(self.hook.clone())
    }
}

struct EvidenceVerificationWorker {
    evidence_path: PathBuf,
    done: Arc<Notify>,
}

impl WorkerSpawner for EvidenceVerificationWorker {
    fn spawn<'a>(
        &'a self,
        launch: WorkerLaunch,
        _cmd_rx: mpsc::Receiver<WorkerCommand>,
        event_tx: mpsc::Sender<WorkerEventEnvelope>,
        _progress_tx: mpsc::Sender<ProgressEvent>,
    ) -> BoxFuture<'a, Result<(), AgentError>> {
        let evidence_path = self.evidence_path.clone();
        let done = self.done.clone();
        Box::pin(async move {
            tokio::spawn(async move {
                let _ = event_tx
                    .send(WorkerEventEnvelope {
                        tracker_id: launch.tracker_id.clone(),
                        task_id: launch.task_id.clone(),
                        generation: launch.generation,
                        event: WorkerEvent::Prepared {
                            base_commit: None,
                            worktree_path: Some(PathBuf::from("/tmp/wt/step-1")),
                            worktree_identity: None,
                        },
                    })
                    .await;
                let _ = event_tx
                    .send(WorkerEventEnvelope {
                        tracker_id: launch.tracker_id,
                        task_id: launch.task_id,
                        generation: launch.generation,
                        event: WorkerEvent::VerificationPassed {
                            worktree_content_digest: "verified-digest-1".to_owned(),
                            evidence_path: Some(evidence_path),
                            summary: "verified step 1".to_owned(),
                        },
                    })
                    .await;
                done.notify_one();
            });
            Ok(())
        })
    }
}

#[tokio::test(start_paused = true)]
async fn auto_accept_tracker_refusal_falls_back_to_human_review_instead_of_stranding() {
    let t0 = Utc.with_ymd_and_hms(2026, 4, 2, 12, 0, 0).unwrap();
    let clock = Arc::new(TokioAnchoredClock::new(t0));

    let mut task = make_task(
        "scripted",
        "chain-step-1",
        "SYM-1",
        Some(1),
        Some(t0),
        &[],
        vec![],
        Dispatchability::Eligible,
        TrackerState::Open,
    );
    task.chain = Some(ChainPosition {
        index: 1,
        count: 2,
        root: false,
    });
    let task_id = task.id.clone();

    let hook = Arc::new(RefusingDoneHook {
        done_attempts: std::sync::atomic::AtomicUsize::new(0),
    });
    let tracker = Arc::new(HookedTracker {
        inner: ScriptedTracker::new(vec![task]),
        hook: hook.clone(),
    });
    let db = ProjectDb::open_in_memory_inline().unwrap();
    let journal = Journal::new(db).unwrap();
    let evidence_path = PathBuf::from("/tmp/evidence/chain-step-1.json");
    let worker_done = Arc::new(Notify::new());
    let worker = Arc::new(EvidenceVerificationWorker {
        evidence_path: evidence_path.clone(),
        done: worker_done.clone(),
    });
    let wf = make_workflow(&[], 1, Some(1), 3, 10, 300);

    let (scheduler, handle) = Scheduler::with_clock(
        wf.config,
        wf.digest,
        tracker.clone(),
        journal.clone(),
        worker,
        Arc::new(fixture_route::FixturePrecheck),
        clock,
    );
    let sched_task = tokio::spawn(scheduler.run());

    handle.trigger_tick().await.unwrap();
    worker_done.notified().await;
    // Let the scheduler drain the VerificationPassed event.
    let mut snapshot = handle.status().await.unwrap();
    for _ in 0..20 {
        if snapshot.active_workers.is_empty() {
            break;
        }
        tokio::task::yield_now().await;
        snapshot = handle.status().await.unwrap();
    }
    assert!(snapshot.active_workers.is_empty());
    assert_eq!(
        hook.done_attempts.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "auto-accept must have attempted mark_done_in_tx"
    );

    let rec = journal
        .get_task(tracker.tracker_id(), &task_id)
        .await
        .unwrap()
        .expect("journal task record");
    assert_eq!(
        rec.state,
        JournalState::HumanReview,
        "failed auto-accept must fall back to HumanReview instead of stranding in {:?}",
        rec.state
    );
    assert_eq!(rec.claimed_generation, None);
    assert_eq!(
        rec.verified_content_digest.as_deref(),
        Some("verified-digest-1")
    );
    assert_eq!(rec.evidence_path.as_deref(), Some(evidence_path.as_path()));

    let _ = handle.shutdown("test done".to_owned()).await;
    let _ = sched_task.await;
}
