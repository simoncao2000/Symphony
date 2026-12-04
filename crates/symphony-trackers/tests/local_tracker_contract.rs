use chrono::{TimeZone, Utc};
use std::sync::{Arc, Mutex};
use symphony_core::{
    Dispatchability, Journal, ProjectDb, Scheduler, TokioAnchoredClock, Tracker, TrackerError,
    TrackerState, WorkerCommand, WorkerEvent, WorkerEventEnvelope, WorkerLaunch, WorkerSpawner,
    Workflow,
};
use symphony_trackers::{CreateTaskInput, LocalTracker};
use tokio::sync::mpsc;

#[path = "../../symphony-core/tests/support/fixture_route.rs"]
mod fixture_route;

fn test_workflow_with_labels(required_labels: &[&str]) -> Workflow {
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
    let doc = format!(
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
  max_concurrent_agents: 2
  max_concurrent_agents_by_state:
    Open: 2
  max_turns: 4
  max_task_turns: 8
  max_failure_retries: 3
  retry_base_backoff_seconds: 10
  retry_max_backoff_seconds: 300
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
    );
    Workflow::parse_str(&doc).expect("valid test workflow")
}

#[derive(Default)]
struct RecordingCompletingWorker {
    launched: Mutex<Vec<String>>,
}

impl WorkerSpawner for RecordingCompletingWorker {
    fn spawn<'a>(
        &'a self,
        launch: WorkerLaunch,
        _cmd_rx: mpsc::Receiver<WorkerCommand>,
        event_tx: mpsc::Sender<WorkerEventEnvelope>,
        _progress_tx: mpsc::Sender<symphony_core::ProgressEvent>,
    ) -> symphony_core::BoxFuture<'a, Result<(), symphony_core::AgentError>> {
        self.launched
            .lock()
            .unwrap()
            .push(launch.task.identifier.clone());
        Box::pin(async move {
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
                            worktree_content_digest: format!("digest-{}", launch.task_id),
                            evidence_path: None,
                            summary: "verified".to_owned(),
                        },
                    })
                    .await;
            });
            Ok(())
        })
    }
}

#[tokio::test(start_paused = true)]
async fn b1_local_tracker_dependencies_canceled_predecessor_and_cycle_rejection() {
    let db = ProjectDb::open_in_memory_inline().expect("in-memory sqlite");
    let journal = Journal::new(db.clone()).expect("journal init");
    let tracker = Arc::new(LocalTracker::new(db).expect("local tracker init"));

    let t0 = Utc.with_ymd_and_hms(2026, 12, 1, 0, 0, 0).unwrap();
    let clock = Arc::new(TokioAnchoredClock::new(t0));

    // Create task A, and B depending on A.
    let task_a = tracker
        .add_task(CreateTaskInput {
            provider: None,
            category: None,
            idempotency_key: Some("dep-a".to_owned()),
            title: "Task A".to_owned(),
            description: None,
            priority: Some(2),
            labels: vec!["ready".to_owned()],
            dependencies: vec![],
            created_at: Some(t0),
        })
        .await
        .expect("add A")
        .task;

    let task_b = tracker
        .add_task(CreateTaskInput {
            provider: None,
            category: None,
            idempotency_key: Some("dep-b".to_owned()),
            title: "Task B depends on A".to_owned(),
            description: None,
            priority: Some(1),
            labels: vec!["ready".to_owned()],
            dependencies: vec![task_a.id.as_str().to_owned()],
            created_at: Some(t0),
        })
        .await
        .expect("add B")
        .task;

    // Missing dependency rejected.
    let missing_err = tracker
        .add_task(CreateTaskInput {
            provider: None,
            category: None,
            idempotency_key: None,
            title: "Bad dep".to_owned(),
            description: None,
            priority: None,
            labels: vec![],
            dependencies: vec!["non-existent-task".to_owned()],
            created_at: None,
        })
        .await
        .expect_err("missing dependency must fail");
    assert!(matches!(
        missing_err,
        TrackerError::MissingDependency { .. }
    ));

    // Self-cycle and multi-hop cycles rejected.
    let self_cycle = tracker
        .add_dependency(task_a.id.as_str(), task_a.id.as_str(), None)
        .await
        .expect_err("self-dependency must fail");
    assert!(matches!(self_cycle, TrackerError::DependencyCycle { .. }));

    let direct_cycle = tracker
        .add_dependency(task_a.id.as_str(), task_b.id.as_str(), None)
        .await
        .expect_err("A -> B when B -> A must fail");
    assert!(matches!(direct_cycle, TrackerError::DependencyCycle { .. }));

    let task_c = tracker
        .add_task(CreateTaskInput {
            provider: None,
            category: None,
            idempotency_key: None,
            title: "Task C depends on B".to_owned(),
            description: None,
            priority: Some(1),
            labels: vec!["ready".to_owned()],
            dependencies: vec![task_b.id.as_str().to_owned()],
            created_at: Some(t0),
        })
        .await
        .expect("add C")
        .task;
    let transitive_cycle = tracker
        .add_dependency(task_a.id.as_str(), task_c.id.as_str(), None)
        .await
        .expect_err("A -> C when C -> B -> A must fail");
    assert!(matches!(
        transitive_cycle,
        TrackerError::DependencyCycle { .. }
    ));

    // Create task D and E depending on D, then cancel D -> E must remain ineligible with visible reason.
    let task_d = tracker
        .add_task(CreateTaskInput {
            provider: None,
            category: None,
            idempotency_key: None,
            title: "Task D will be canceled".to_owned(),
            description: None,
            priority: Some(3),
            labels: vec!["ready".to_owned()],
            dependencies: vec![],
            created_at: Some(t0),
        })
        .await
        .expect("add D")
        .task;
    let task_e = tracker
        .add_task(CreateTaskInput {
            provider: None,
            category: None,
            idempotency_key: None,
            title: "Task E depends on canceled D".to_owned(),
            description: None,
            priority: Some(1),
            labels: vec!["ready".to_owned()],
            dependencies: vec![task_d.id.as_str().to_owned()],
            created_at: Some(t0),
        })
        .await
        .expect("add E")
        .task;
    tracker
        .mark_canceled(task_d.id.as_str())
        .await
        .expect("cancel D");

    let refreshed_e = tracker.get_task(task_e.id.as_str()).await.expect("get E");
    match &refreshed_e.dispatchability {
        Dispatchability::Ineligible { reason } => {
            assert!(
                reason.to_lowercase().contains("canceled"),
                "expected canceled reason, got: {reason}"
            );
        }
        Dispatchability::Eligible => {
            panic!("dependent of Canceled predecessor must be ineligible")
        }
    }

    // While A is Open, B is ineligible with reason; scheduler dispatches ONLY A.
    let refreshed_b = tracker.get_task(task_b.id.as_str()).await.expect("get B");
    assert!(!refreshed_b.dispatchability.is_eligible());

    let workflow = test_workflow_with_labels(&["ready"]);
    let worker = Arc::new(RecordingCompletingWorker::default());
    let (scheduler, handle) = Scheduler::with_clock(
        workflow.config,
        workflow.digest,
        tracker.clone(),
        journal.clone(),
        worker.clone(),
        std::sync::Arc::new(fixture_route::FixturePrecheck),
        clock,
    );
    let sched_task = tokio::spawn(scheduler.run());

    // Wait for initial poll and worker completion of A into HumanReview.
    loop {
        let st = handle.status().await.unwrap();
        if st.active_workers.is_empty() && !worker.launched.lock().unwrap().is_empty() {
            break;
        }
        tokio::task::yield_now().await;
    }

    assert_eq!(
        *worker.launched.lock().unwrap(),
        vec![task_a.identifier.clone()],
        "only A should dispatch while B waits on A and E waits on canceled D"
    );

    // Marking A Done makes B eligible!
    handle
        .mark_done(task_a.id.clone(), None)
        .await
        .expect("mark A done");
    handle.trigger_tick().await.unwrap();
    loop {
        let st = handle.status().await.unwrap();
        if st.active_workers.is_empty() && worker.launched.lock().unwrap().len() >= 2 {
            break;
        }
        tokio::task::yield_now().await;
    }

    assert_eq!(
        *worker.launched.lock().unwrap(),
        vec![task_a.identifier.clone(), task_b.identifier.clone()],
        "B must dispatch once A is marked Done; C waits on B and E stays permanently ineligible"
    );

    // Mark B Done -> C now dispatches, E STILL never dispatches!
    handle
        .mark_done(task_b.id.clone(), None)
        .await
        .expect("mark B done");
    handle.trigger_tick().await.unwrap();
    loop {
        let st = handle.status().await.unwrap();
        if st.active_workers.is_empty() && worker.launched.lock().unwrap().len() >= 3 {
            break;
        }
        tokio::task::yield_now().await;
    }
    handle.trigger_tick().await.unwrap();
    let _ = handle.status().await.unwrap();

    assert_eq!(
        *worker.launched.lock().unwrap(),
        vec![
            task_a.identifier.clone(),
            task_b.identifier.clone(),
            task_c.identifier.clone(),
        ],
        "E (canceled predecessor D) must never dispatch"
    );

    let _ = handle.shutdown("test complete".to_owned()).await;
    let _ = sched_task.await;
}

#[tokio::test]
async fn local_tracker_idempotency_priority_and_invalid_transitions() {
    let db = ProjectDb::open_in_memory().expect("in-memory sqlite");
    let tracker = LocalTracker::new(db).expect("local tracker");

    // Keyed add + identical replay + conflicting replay.
    let first = tracker
        .add_task(CreateTaskInput {
            provider: None,
            category: None,
            idempotency_key: Some("k-1".to_owned()),
            title: "Build scheduler".to_owned(),
            description: Some("Deterministic queue".to_owned()),
            priority: Some(2),
            labels: vec!["b".to_owned(), "a".to_owned()],
            dependencies: vec![],
            created_at: None,
        })
        .await
        .expect("first add");
    assert!(!first.replayed);
    assert_eq!(first.task.labels, vec!["a", "b"]);

    let replay = tracker
        .add_task(CreateTaskInput {
            provider: None,
            category: None,
            idempotency_key: Some("k-1".to_owned()),
            title: "Build scheduler".to_owned(),
            description: Some("Deterministic queue".to_owned()),
            priority: Some(2),
            labels: vec!["a".to_owned(), "b".to_owned()],
            dependencies: vec![],
            created_at: None,
        })
        .await
        .expect("identical replay");
    assert!(replay.replayed);
    assert_eq!(replay.task.id, first.task.id);
    assert_eq!(replay.task.identifier, first.task.identifier);

    let conflict = tracker
        .add_task(CreateTaskInput {
            provider: None,
            category: None,
            idempotency_key: Some("k-1".to_owned()),
            title: "Different title".to_owned(),
            description: Some("Deterministic queue".to_owned()),
            priority: Some(2),
            labels: vec!["a".to_owned(), "b".to_owned()],
            dependencies: vec![],
            created_at: None,
        })
        .await
        .expect_err("conflicting replay must fail");
    assert!(matches!(conflict, TrackerError::IdempotencyConflict { .. }));

    // Unkeyed adds create distinct tasks.
    let u1 = tracker
        .add_task(CreateTaskInput {
            provider: None,
            category: None,
            idempotency_key: None,
            title: "Same title".to_owned(),
            description: None,
            priority: None,
            labels: vec![],
            dependencies: vec![],
            created_at: None,
        })
        .await
        .expect("u1");
    let u2 = tracker
        .add_task(CreateTaskInput {
            provider: None,
            category: None,
            idempotency_key: None,
            title: "Same title".to_owned(),
            description: None,
            priority: None,
            labels: vec![],
            dependencies: vec![],
            created_at: None,
        })
        .await
        .expect("u2");
    assert_ne!(u1.task.id, u2.task.id);

    // Invalid priorities rejected.
    assert!(matches!(
        tracker
            .set_priority(first.task.id.as_str(), Some(0), None)
            .await,
        Err(TrackerError::InvalidPriority { priority: 0 })
    ));
    assert!(matches!(
        tracker
            .set_priority(first.task.id.as_str(), Some(5), None)
            .await,
        Err(TrackerError::InvalidPriority { priority: 5 })
    ));

    // Stale revision rejected.
    let stale = tracker
        .set_priority(first.task.id.as_str(), Some(1), Some(99))
        .await
        .expect_err("stale revision must fail");
    assert!(matches!(stale, TrackerError::StaleRevision { .. }));

    // Done -> Done and Done -> Canceled rejected.
    let done = tracker
        .mark_done(first.task.id.as_str(), Some(first.task.revision))
        .await
        .expect("mark done");
    assert_eq!(done.state, TrackerState::Done);
    assert!(matches!(
        tracker.mark_done(first.task.id.as_str(), None).await,
        Err(TrackerError::InvalidTransition { .. })
    ));
    assert!(matches!(
        tracker.mark_canceled(first.task.id.as_str()).await,
        Err(TrackerError::InvalidTransition { .. })
    ));
    assert!(matches!(
        tracker
            .set_priority(first.task.id.as_str(), Some(1), None)
            .await,
        Err(TrackerError::InvalidTransition { .. })
    ));

    // by_ids omits missing IDs on success.
    let missing_id = symphony_core::TaskId::new("task-missing").unwrap();
    let batch = tracker
        .by_ids(&[first.task.id.clone(), missing_id])
        .await
        .expect("by_ids succeeds");
    assert_eq!(batch.len(), 1);
    assert_eq!(batch[0].id, first.task.id);
}
