use chrono::{TimeZone, Utc};
use std::sync::{Arc, Mutex};
use symphony_core::{
    ClaimRequest, DbError, Dispatchability, ExecutionMode, Journal, JournalError, JournalState,
    ProjectDb, ProviderId, Scheduler, SeedJournalTask, TaskCategory, TaskOwner, TokioAnchoredClock,
    Tracker, TrackerError, TrackerState, WorkerCommand, WorkerEvent, WorkerEventEnvelope,
    WorkerLaunch, WorkerSpawner, Workflow, WorkflowDigest,
};
use symphony_trackers::{
    CreateTaskInput, DRAFT_INELIGIBLE_REASON, EditTaskInput, LocalTracker, PlanSplitOwnership,
    SETUP_PENDING_INELIGIBLE_REASON, TaskInteractionOptions,
};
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

#[tokio::test]
async fn local_tracker_draft_hold_start_edit_and_reserved_label_rejection() {
    let db = ProjectDb::open_in_memory().expect("in-memory sqlite");
    let journal = Journal::new(db.clone()).expect("journal init");
    let tracker = LocalTracker::new(db).expect("local tracker");

    // 1. User labels starting with `__symphony:` are opaque user labels and NEVER create a hold.
    for label in [
        "__symphony:draft",
        "__SYMPHONY:draft",
        "__symphony:setup_pending",
    ] {
        let out = tracker
            .add_task(CreateTaskInput {
                idempotency_key: None,
                title: format!("Opaque label task {label}"),
                description: None,
                priority: None,
                labels: vec![label.to_owned()],
                provider: None,
                category: None,
                dependencies: vec![],
                created_at: None,
            })
            .await
            .expect("user label with __symphony: prefix stays allowed");
        assert_eq!(out.task.labels, vec![label]);
        assert_eq!(out.task.dispatchability, Dispatchability::Eligible);
        assert!(matches!(
            tracker.start_draft_task(out.task.id.as_str(), None).await,
            Err(TrackerError::InvalidTransition { .. })
        ));
    }

    // 2. Creating a draft task holds it as Ineligible with DRAFT_INELIGIBLE_REASON
    //    and hides internal labels from Task::labels while preserving description verbatim.
    let raw_desc = "  # Draft Plan\n\n- step 1\n- step 2\n";
    let draft_out = tracker
        .add_task_with_draft(
            CreateTaskInput {
                idempotency_key: Some("draft-key-1".to_owned()),
                title: "Draft Plan".to_owned(),
                description: Some(raw_desc.to_owned()),
                priority: Some(3),
                labels: vec!["backend".to_owned()],
                provider: None,
                category: None,
                dependencies: vec![],
                created_at: None,
            },
            true,
        )
        .await
        .expect("add draft");
    assert!(!draft_out.replayed);
    assert_eq!(draft_out.task.labels, vec!["backend"]);
    assert_eq!(draft_out.task.description.as_deref(), Some(raw_desc));
    assert_eq!(
        draft_out.task.dispatchability,
        Dispatchability::Ineligible {
            reason: DRAFT_INELIGIBLE_REASON.to_owned(),
        }
    );

    // Identical draft replay succeeds; non-draft replay with same idempotency key conflicts.
    let draft_replay = tracker
        .add_task_with_draft(
            CreateTaskInput {
                idempotency_key: Some("draft-key-1".to_owned()),
                title: "Draft Plan".to_owned(),
                description: Some(raw_desc.to_owned()),
                priority: Some(3),
                labels: vec!["backend".to_owned()],
                provider: None,
                category: None,
                dependencies: vec![],
                created_at: None,
            },
            true,
        )
        .await
        .expect("replay draft");
    assert!(draft_replay.replayed);
    assert_eq!(draft_replay.task.id, draft_out.task.id);

    let draft_conflict = tracker
        .add_task_with_draft(
            CreateTaskInput {
                idempotency_key: Some("draft-key-1".to_owned()),
                title: "Draft Plan".to_owned(),
                description: Some(raw_desc.to_owned()),
                priority: Some(3),
                labels: vec!["backend".to_owned()],
                provider: None,
                category: None,
                dependencies: vec![],
                created_at: None,
            },
            false,
        )
        .await
        .expect_err("non-draft replay of draft key must conflict");
    assert!(matches!(
        draft_conflict,
        TrackerError::IdempotencyConflict { .. }
    ));

    // 3. Editing a draft task (including labels) preserves the draft hold, bumps revision,
    //    and rejects stale revisions.
    let stale_edit = tracker
        .edit_task(
            draft_out.task.id.as_str(),
            EditTaskInput {
                title: Some("Updated".to_owned()),
                expected_revision: Some(99),
                ..Default::default()
            },
        )
        .await
        .expect_err("stale revision must fail");
    assert!(matches!(stale_edit, TrackerError::StaleRevision { .. }));

    let edited = tracker
        .edit_task(
            draft_out.task.id.as_str(),
            EditTaskInput {
                title: Some("Refined Draft Plan".to_owned()),
                description: Some("Updated body\n".to_owned()),
                priority: Some(1),
                labels: Some(vec!["api".to_owned(), "urgent".to_owned()]),
                provider: Some(ProviderId::try_from("codex".to_owned()).unwrap()),
                category: Some(TaskCategory::try_from("backend".to_owned()).unwrap()),
                expected_revision: Some(draft_out.task.revision),
            },
        )
        .await
        .expect("edit draft task");
    assert_eq!(edited.title, "Refined Draft Plan");
    assert_eq!(edited.description.as_deref(), Some("Updated body\n"));
    assert_eq!(edited.priority, Some(1));
    assert_eq!(edited.labels, vec!["api", "urgent"]);
    assert_eq!(
        edited.provider.as_ref().map(ProviderId::as_str),
        Some("codex")
    );
    assert_eq!(
        edited.category.as_ref().map(TaskCategory::as_str),
        Some("backend")
    );
    assert_eq!(edited.revision, draft_out.task.revision + 1);
    assert_eq!(
        edited.dispatchability,
        Dispatchability::Ineligible {
            reason: DRAFT_INELIGIBLE_REASON.to_owned(),
        }
    );

    // 4. Starting the draft releases it; starting twice is idempotent.
    let started = tracker
        .start_draft_task(edited.id.as_str(), Some(edited.revision))
        .await
        .expect("start draft");
    assert_eq!(started.dispatchability, Dispatchability::Eligible);
    assert_eq!(started.revision, edited.revision + 1);
    assert_eq!(started.labels, vec!["api", "urgent"]);

    let started_again = tracker
        .start_draft_task(started.id.as_str(), None)
        .await
        .expect("second start is idempotent");
    assert_eq!(started_again.dispatchability, Dispatchability::Eligible);
    assert_eq!(started_again.revision, started.revision);

    // 5. Non-draft Open task refuses `start_draft_task`.
    let non_draft = tracker
        .add_task(CreateTaskInput {
            idempotency_key: None,
            title: "Regular task".to_owned(),
            description: None,
            priority: None,
            labels: vec![],
            provider: None,
            category: None,
            dependencies: vec![],
            created_at: None,
        })
        .await
        .expect("add non-draft")
        .task;
    let non_draft_start = tracker
        .start_draft_task(non_draft.id.as_str(), None)
        .await
        .expect_err("non-draft task must refuse start");
    assert!(matches!(
        non_draft_start,
        TrackerError::InvalidTransition { .. }
    ));

    // 6. Claimed / running task refuses `edit_task`.
    journal
        .seed_task_record(SeedJournalTask {
            tracker_id: tracker.tracker_id().clone(),
            task_id: started.id.clone(),
            state: JournalState::Running,
            current_generation: 1,
            claimed_generation: Some(1),
            failure_count: 0,
            task_turns_used: 0,
            retry_due_at: None,
            block_reason: None,
            fenced: false,
            verified_content_digest: None,
            evidence_path: None,
            worktree_path: None,
            base_commit: None,
            now: Utc::now(),
        })
        .await
        .expect("seed running journal row");
    let running_edit = tracker
        .edit_task(
            started.id.as_str(),
            EditTaskInput {
                title: Some("Should fail".to_owned()),
                ..Default::default()
            },
        )
        .await
        .expect_err("edit while running must fail");
    assert!(matches!(
        running_edit,
        TrackerError::InvalidTransition { .. }
    ));

    // 7. Terminal task refuses both `start_draft_task` and `edit_task`.
    tracker
        .mark_done(non_draft.id.as_str(), None)
        .await
        .expect("mark done");
    assert!(matches!(
        tracker.start_draft_task(non_draft.id.as_str(), None).await,
        Err(TrackerError::InvalidTransition { .. })
    ));
    assert!(matches!(
        tracker
            .edit_task(
                non_draft.id.as_str(),
                EditTaskInput {
                    title: Some("Nope".to_owned()),
                    ..Default::default()
                },
            )
            .await,
        Err(TrackerError::InvalidTransition { .. })
    ));
}

#[tokio::test]
async fn local_tracker_draft_claim_rejection_and_replay_after_start() {
    let db = ProjectDb::open_in_memory().expect("in-memory sqlite");
    let journal = Journal::new(db.clone()).expect("journal init");
    let tracker = LocalTracker::new(db).expect("local tracker");

    let input = CreateTaskInput {
        idempotency_key: Some("draft-replay-after-start".to_owned()),
        title: "Draft before start".to_owned(),
        description: Some("Draft body\n".to_owned()),
        priority: Some(2),
        labels: vec!["api".to_owned()],
        provider: None,
        category: None,
        dependencies: vec![],
        created_at: None,
    };
    let created = tracker
        .add_task_with_draft(input.clone(), true)
        .await
        .expect("create draft");
    assert!(!created.replayed);

    // Claim precondition in tx must reject a draft task atomically.
    let workflow_digest = WorkflowDigest::from_bytes(b"test-draft-claim");
    let claim_err = journal
        .claim_task_atomic(
            ClaimRequest {
                tracker_id: tracker.tracker_id().clone(),
                task_id: created.task.id.clone(),
                expected_tracker_revision: created.task.revision,
                expected_retry_generation: None,
                required_labels: vec![],
                workflow_digest: workflow_digest.clone(),
                max_task_turns: 4,
                task_timeout_seconds: 600,
                resolved_route: None,
                now: Utc::now(),
            },
            tracker.local_tx_hook(),
        )
        .await
        .expect_err("claiming a draft task must fail in tx precondition");
    match claim_err {
        JournalError::Tracker(TrackerError::NotDispatchable { reason }) => {
            assert_eq!(reason, DRAFT_INELIGIBLE_REASON);
        }
        other => panic!("expected NotDispatchable for draft claim, got: {other:?}"),
    }
    assert!(
        journal
            .get_task(tracker.tracker_id(), &created.task.id)
            .await
            .expect("get journal task")
            .is_none(),
        "rejected draft claim must not commit a journal row"
    );

    // Release the draft with `start_draft_task`.
    let started = tracker
        .start_draft_task(created.task.id.as_str(), Some(created.task.revision))
        .await
        .expect("start draft");
    assert_eq!(started.dispatchability, Dispatchability::Eligible);

    // Replaying the identical draft creation after `task start` must succeed as a replay
    // (treating `__symphony:draft` and `__symphony:draft_started` as equivalent draft origin)
    // and keep the task Eligible.
    let replayed = tracker
        .add_task_with_draft(input.clone(), true)
        .await
        .expect("identical draft replay after start must succeed");
    assert!(replayed.replayed);
    assert_eq!(replayed.task.id, created.task.id);
    assert_eq!(replayed.task.dispatchability, Dispatchability::Eligible);

    // Replaying the same key as a non-draft must still conflict.
    let non_draft_conflict = tracker
        .add_task_with_draft(input, false)
        .await
        .expect_err("non-draft replay of started draft must still conflict");
    assert!(matches!(
        non_draft_conflict,
        TrackerError::IdempotencyConflict { .. }
    ));

    // Once started, claiming in tx succeeds.
    let receipt = journal
        .claim_task_atomic(
            ClaimRequest {
                tracker_id: tracker.tracker_id().clone(),
                task_id: started.id.clone(),
                expected_tracker_revision: started.revision,
                expected_retry_generation: None,
                required_labels: vec![],
                workflow_digest,
                max_task_turns: 4,
                task_timeout_seconds: 600,
                resolved_route: None,
                now: Utc::now(),
            },
            tracker.local_tx_hook(),
        )
        .await
        .expect("started draft can be claimed");
    assert_eq!(receipt.generation, 1);
}

#[tokio::test]
async fn local_tracker_edit_refused_in_human_review_or_with_verification_record() {
    let db = ProjectDb::open_in_memory().expect("in-memory sqlite");
    let journal = Journal::new(db.clone()).expect("journal init");
    let tracker = LocalTracker::new(db).expect("local tracker");

    let task_hr_verified = tracker
        .add_task(CreateTaskInput {
            idempotency_key: None,
            title: "Verified review task".to_owned(),
            description: Some("Original spec".to_owned()),
            priority: Some(2),
            labels: vec!["backend".to_owned()],
            provider: None,
            category: None,
            dependencies: vec![],
            created_at: None,
        })
        .await
        .expect("add hr verified")
        .task;
    journal
        .seed_task_record(SeedJournalTask {
            tracker_id: tracker.tracker_id().clone(),
            task_id: task_hr_verified.id.clone(),
            state: JournalState::HumanReview,
            current_generation: 1,
            claimed_generation: None,
            failure_count: 0,
            task_turns_used: 1,
            retry_due_at: None,
            block_reason: None,
            fenced: false,
            verified_content_digest: Some("sha256:verified-digest".to_owned()),
            evidence_path: None,
            worktree_path: None,
            base_commit: None,
            now: Utc::now(),
        })
        .await
        .expect("seed HumanReview verified");

    for edit_input in [
        EditTaskInput {
            title: Some("Mutated title".to_owned()),
            ..Default::default()
        },
        EditTaskInput {
            description: Some("Mutated description".to_owned()),
            ..Default::default()
        },
        EditTaskInput {
            labels: Some(vec!["mutated".to_owned()]),
            ..Default::default()
        },
        EditTaskInput {
            priority: Some(1),
            ..Default::default()
        },
    ] {
        let err = tracker
            .edit_task(task_hr_verified.id.as_str(), edit_input)
            .await
            .expect_err("edit in HumanReview must be refused");
        match err {
            TrackerError::InvalidTransition { reason, .. } => {
                assert!(
                    reason.contains("HumanReview")
                        && reason.contains("task retry")
                        && reason.contains("--changes"),
                    "expected HumanReview + task retry --changes guidance, got: {reason}"
                );
            }
            other => panic!("expected InvalidTransition, got: {other:?}"),
        }
    }

    // HumanReview even without a verified_content_digest must also refuse edits.
    let task_hr_unverified = tracker
        .add_task(CreateTaskInput {
            idempotency_key: None,
            title: "Unverified review task".to_owned(),
            description: None,
            priority: None,
            labels: vec![],
            provider: None,
            category: None,
            dependencies: vec![],
            created_at: None,
        })
        .await
        .expect("add hr unverified")
        .task;
    journal
        .seed_task_record(SeedJournalTask {
            tracker_id: tracker.tracker_id().clone(),
            task_id: task_hr_unverified.id.clone(),
            state: JournalState::HumanReview,
            current_generation: 1,
            claimed_generation: None,
            failure_count: 0,
            task_turns_used: 1,
            retry_due_at: None,
            block_reason: None,
            fenced: false,
            verified_content_digest: None,
            evidence_path: None,
            worktree_path: None,
            base_commit: None,
            now: Utc::now(),
        })
        .await
        .expect("seed HumanReview unverified");
    let err = tracker
        .edit_task(
            task_hr_unverified.id.as_str(),
            EditTaskInput {
                title: Some("Nope".to_owned()),
                ..Default::default()
            },
        )
        .await
        .expect_err("edit in HumanReview without digest must also be refused");
    assert!(matches!(err, TrackerError::InvalidTransition { .. }));

    // Any other non-running state holding a verification record must also refuse edits.
    let task_blocked_verified = tracker
        .add_task(CreateTaskInput {
            idempotency_key: None,
            title: "Blocked with verification record".to_owned(),
            description: None,
            priority: None,
            labels: vec![],
            provider: None,
            category: None,
            dependencies: vec![],
            created_at: None,
        })
        .await
        .expect("add blocked verified")
        .task;
    journal
        .seed_task_record(SeedJournalTask {
            tracker_id: tracker.tracker_id().clone(),
            task_id: task_blocked_verified.id.clone(),
            state: JournalState::Blocked,
            current_generation: 1,
            claimed_generation: None,
            failure_count: 0,
            task_turns_used: 1,
            retry_due_at: None,
            block_reason: Some("awaiting check".to_owned()),
            fenced: false,
            verified_content_digest: Some("sha256:held-digest".to_owned()),
            evidence_path: None,
            worktree_path: None,
            base_commit: None,
            now: Utc::now(),
        })
        .await
        .expect("seed Blocked with verification digest");
    let err = tracker
        .edit_task(
            task_blocked_verified.id.as_str(),
            EditTaskInput {
                title: Some("Nope".to_owned()),
                ..Default::default()
            },
        )
        .await
        .expect_err("edit while holding verification record must be refused");
    match err {
        TrackerError::InvalidTransition { reason, .. } => {
            assert!(
                reason.contains("verification record")
                    && reason.contains("task retry")
                    && reason.contains("--changes"),
                "expected verification record + task retry --changes guidance, got: {reason}"
            );
        }
        other => panic!("expected InvalidTransition, got: {other:?}"),
    }
}

#[tokio::test]
async fn local_tracker_edit_succeeds_before_journal_tasks_table_exists() {
    let db = ProjectDb::open_in_memory().expect("in-memory sqlite");
    // Deliberately initialize ONLY LocalTracker (no Journal::new), so `journal_tasks` does not exist.
    let tracker = LocalTracker::new(db.clone()).expect("local tracker without journal");

    let has_journal_table: bool = db
        .interact(|conn| {
            let mut stmt = conn
                .prepare(
                    "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'journal_tasks'",
                )
                .map_err(DbError::Sqlite)?;
            stmt.exists([]).map_err(DbError::Sqlite)
        })
        .await
        .expect("check sqlite_master");
    assert!(
        !has_journal_table,
        "journal_tasks table must not exist in this test"
    );

    let created = tracker
        .add_task_with_draft(
            CreateTaskInput {
                idempotency_key: None,
                title: "Pre-journal draft".to_owned(),
                description: Some("Initial".to_owned()),
                priority: Some(3),
                labels: vec!["draft-tag".to_owned()],
                provider: None,
                category: None,
                dependencies: vec![],
                created_at: None,
            },
            true,
        )
        .await
        .expect("add draft without journal");

    let edited = tracker
        .edit_task(
            created.task.id.as_str(),
            EditTaskInput {
                title: Some("Edited pre-journal draft".to_owned()),
                description: Some("Updated".to_owned()),
                priority: Some(1),
                labels: Some(vec!["updated-tag".to_owned()]),
                expected_revision: Some(created.task.revision),
                ..Default::default()
            },
        )
        .await
        .expect("edit_task must succeed before journal_tasks exists");
    assert_eq!(edited.title, "Edited pre-journal draft");
    assert_eq!(edited.description.as_deref(), Some("Updated"));
    assert_eq!(edited.priority, Some(1));
    assert_eq!(edited.labels, vec!["updated-tag"]);
    assert_eq!(edited.revision, created.task.revision + 1);
    assert_eq!(
        edited.dispatchability,
        Dispatchability::Ineligible {
            reason: DRAFT_INELIGIBLE_REASON.to_owned(),
        }
    );
}

#[tokio::test]
async fn local_tracker_setup_pending_hold_blocks_claim_and_preserves_draft() {
    let db = ProjectDb::open_in_memory().expect("in-memory sqlite");
    let journal = Journal::new(db.clone()).expect("journal init");
    let tracker = LocalTracker::new(db).expect("local tracker");

    // 1. Non-draft task with setup hold: Ineligible, control hold hidden from labels, claim rejected.
    let input = CreateTaskInput {
        idempotency_key: Some("setup-hold-key".to_owned()),
        title: "Setup-held task".to_owned(),
        description: Some("Body\n".to_owned()),
        priority: Some(2),
        labels: vec!["ops".to_owned()],
        provider: None,
        category: None,
        dependencies: vec![],
        created_at: None,
    };
    let created = tracker
        .add_task_with_holds(input.clone(), false, true)
        .await
        .expect("create with setup hold");
    assert!(!created.replayed);
    assert!(created.setup_pending);
    assert_eq!(created.task.labels, vec!["ops"]);
    assert_eq!(
        created.task.dispatchability,
        Dispatchability::Ineligible {
            reason: SETUP_PENDING_INELIGIBLE_REASON.to_owned(),
        }
    );

    // Polling reports Ineligible with SETUP_PENDING_INELIGIBLE_REASON.
    let open = tracker
        .by_states(&[TrackerState::Open])
        .await
        .expect("by_states");
    assert_eq!(open.len(), 1);
    assert_eq!(open[0].labels, vec!["ops"]);
    assert_eq!(
        open[0].dispatchability,
        Dispatchability::Ineligible {
            reason: SETUP_PENDING_INELIGIBLE_REASON.to_owned(),
        }
    );

    // In-tx claim precondition rejects claiming while setup hold is present, without creating a journal row.
    let workflow_digest = WorkflowDigest::from_bytes(b"test-setup-pending-claim");
    let claim_err = journal
        .claim_task_atomic(
            ClaimRequest {
                tracker_id: tracker.tracker_id().clone(),
                task_id: created.task.id.clone(),
                expected_tracker_revision: created.task.revision,
                expected_retry_generation: None,
                required_labels: vec![],
                workflow_digest: workflow_digest.clone(),
                max_task_turns: 4,
                task_timeout_seconds: 600,
                resolved_route: None,
                now: Utc::now(),
            },
            tracker.local_tx_hook(),
        )
        .await
        .expect_err("claim while setup_pending must fail");
    match claim_err {
        JournalError::Tracker(TrackerError::NotDispatchable { reason }) => {
            assert_eq!(reason, SETUP_PENDING_INELIGIBLE_REASON);
        }
        other => panic!("expected NotDispatchable for setup_pending claim, got: {other:?}"),
    }
    assert!(
        journal
            .get_task(tracker.tracker_id(), &created.task.id)
            .await
            .expect("get journal task")
            .is_none(),
        "rejected setup_pending claim must not commit a journal row"
    );

    // Keyed replay while setup_pending is still set reports replayed=true, setup_pending=true.
    let replay_pending = tracker
        .add_task_with_holds(input.clone(), false, true)
        .await
        .expect("replay while setup_pending");
    assert!(replay_pending.replayed);
    assert!(replay_pending.setup_pending);
    assert_eq!(replay_pending.task.id, created.task.id);

    // Release setup hold atomically -> task becomes Eligible; repeat release is idempotent.
    let released = tracker
        .release_setup_hold(&created.task.id)
        .await
        .expect("release setup hold");
    assert_eq!(released.dispatchability, Dispatchability::Eligible);
    assert_eq!(released.labels, vec!["ops"]);
    assert_eq!(released.revision, created.task.revision + 1);

    let released_again = tracker
        .release_setup_hold(&created.task.id)
        .await
        .expect("idempotent release setup hold");
    assert_eq!(released_again.revision, released.revision);
    assert_eq!(released_again.dispatchability, Dispatchability::Eligible);

    // Replay after release ignores SETUP_PENDING_LABEL in comparison and reports setup_pending=false.
    let replay_released = tracker
        .add_task_with_holds(input, false, true)
        .await
        .expect("replay after setup hold release");
    assert!(replay_released.replayed);
    assert!(!replay_released.setup_pending);
    assert_eq!(
        replay_released.task.dispatchability,
        Dispatchability::Eligible
    );

    // Claiming now succeeds.
    let receipt = journal
        .claim_task_atomic(
            ClaimRequest {
                tracker_id: tracker.tracker_id().clone(),
                task_id: released.id.clone(),
                expected_tracker_revision: released.revision,
                expected_retry_generation: None,
                required_labels: vec![],
                workflow_digest,
                max_task_turns: 4,
                task_timeout_seconds: 600,
                resolved_route: None,
                now: Utc::now(),
            },
            tracker.local_tx_hook(),
        )
        .await
        .expect("released task can be claimed");
    assert_eq!(receipt.generation, 1);

    // 2. Draft task with setup hold stays a draft after setup hold is released.
    let draft_setup = tracker
        .add_task_with_holds(
            CreateTaskInput {
                idempotency_key: Some("draft-and-setup".to_owned()),
                title: "Draft with setup hold".to_owned(),
                description: None,
                priority: None,
                labels: vec!["review".to_owned()],
                provider: None,
                category: None,
                dependencies: vec![],
                created_at: None,
            },
            true,
            true,
        )
        .await
        .expect("create draft + setup hold");
    assert!(draft_setup.setup_pending);
    assert_eq!(draft_setup.task.labels, vec!["review"]);
    assert_eq!(
        draft_setup.task.dispatchability,
        Dispatchability::Ineligible {
            reason: SETUP_PENDING_INELIGIBLE_REASON.to_owned(),
        }
    );

    // Cannot `start_draft_task` while setup is still pending.
    let start_err = tracker
        .start_draft_task(draft_setup.task.id.as_str(), None)
        .await
        .expect_err("start_draft_task must fail while setup is pending");
    assert!(matches!(start_err, TrackerError::InvalidTransition { .. }));

    // Releasing setup hold leaves the draft hold intact.
    let draft_released_setup = tracker
        .release_setup_hold(&draft_setup.task.id)
        .await
        .expect("release setup hold on draft");
    assert_eq!(draft_released_setup.labels, vec!["review"]);
    assert_eq!(
        draft_released_setup.dispatchability,
        Dispatchability::Ineligible {
            reason: DRAFT_INELIGIBLE_REASON.to_owned(),
        }
    );

    // Now `start_draft_task` releases the draft to Eligible.
    let draft_started = tracker
        .start_draft_task(draft_released_setup.id.as_str(), None)
        .await
        .expect("start draft after setup hold released");
    assert_eq!(draft_started.dispatchability, Dispatchability::Eligible);
}

#[tokio::test]
async fn local_tracker_edit_rejects_routing_fields_when_route_pinned_and_allows_other_fields() {
    let db = ProjectDb::open_in_memory().expect("in-memory sqlite");
    let journal = Journal::new(db.clone()).expect("journal init");
    let tracker = LocalTracker::new(db).expect("local tracker");
    let wf = test_workflow_with_labels(&[]);
    let workflow_digest = WorkflowDigest::from_bytes(b"test-pinned-route-edit");
    let now = Utc::now();

    let created = tracker
        .add_task(CreateTaskInput {
            idempotency_key: Some("pinned-edit-key".to_owned()),
            title: "Original title".to_owned(),
            description: Some("Initial body\n".to_owned()),
            priority: Some(3),
            labels: vec!["backend".to_owned()],
            provider: Some(ProviderId::try_from("codex".to_owned()).unwrap()),
            category: Some(TaskCategory::try_from("api".to_owned()).unwrap()),
            dependencies: vec![],
            created_at: None,
        })
        .await
        .expect("add task");

    let resolved_route =
        symphony_core::resolve_task_route(&created.task, &wf.config).expect("resolve route");
    let receipt = journal
        .claim_task_atomic(
            ClaimRequest {
                tracker_id: tracker.tracker_id().clone(),
                task_id: created.task.id.clone(),
                expected_tracker_revision: created.task.revision,
                expected_retry_generation: None,
                required_labels: vec![],
                workflow_digest,
                max_task_turns: 4,
                task_timeout_seconds: 600,
                resolved_route: Some(resolved_route),
                now,
            },
            tracker.local_tx_hook(),
        )
        .await
        .expect("claim task with pinned route");

    let retry_rec = journal
        .record_failure_and_schedule_retry(
            tracker.tracker_id(),
            &created.task.id,
            receipt.generation,
            "transient worker failure".to_owned(),
            3,
            60,
            300,
            100,
            None,
            now,
        )
        .await
        .expect("schedule retry wait");
    assert_eq!(retry_rec.state, JournalState::RetryWait);
    assert!(retry_rec.pinned_route.is_some());

    // Editing `--provider` while route is pinned must fail with a message naming `task retry`/`resume`.
    let provider_err = tracker
        .edit_task(
            created.task.id.as_str(),
            EditTaskInput {
                provider: Some(ProviderId::try_from("claude".to_owned()).unwrap()),
                ..Default::default()
            },
        )
        .await
        .expect_err("routing provider edit must be rejected while route pin exists");
    match provider_err {
        TrackerError::InvalidTransition { reason, .. } => {
            assert!(
                reason.contains("task retry") && reason.contains("task resume"),
                "expected error to name retry/resume command, got: {reason}"
            );
        }
        other => panic!("expected InvalidTransition for pinned provider edit, got: {other:?}"),
    }

    // Editing `--category` alongside a non-routing field must fail atomically (neither changes).
    let category_err = tracker
        .edit_task(
            created.task.id.as_str(),
            EditTaskInput {
                title: Some("Should not commit".to_owned()),
                category: Some(TaskCategory::try_from("docs".to_owned()).unwrap()),
                ..Default::default()
            },
        )
        .await
        .expect_err("routing category edit must be rejected while route pin exists");
    assert!(matches!(
        category_err,
        TrackerError::InvalidTransition { .. }
    ));

    let unchanged = tracker
        .get_task(created.task.id.as_str())
        .await
        .expect("get unchanged task");
    assert_eq!(unchanged.title, "Original title");
    assert_eq!(
        unchanged.provider.as_ref().map(ProviderId::as_str),
        Some("codex")
    );
    assert_eq!(
        unchanged.category.as_ref().map(TaskCategory::as_str),
        Some("api")
    );
    assert_eq!(unchanged.revision, created.task.revision);

    // Non-routing edits MUST stay allowed while in RetryWait with a route pin.
    let edited_non_routing = tracker
        .edit_task(
            created.task.id.as_str(),
            EditTaskInput {
                title: Some("Clarified title".to_owned()),
                description: Some("Updated notes\n".to_owned()),
                priority: Some(1),
                labels: Some(vec!["urgent".to_owned()]),
                ..Default::default()
            },
        )
        .await
        .expect("non-routing edits stay allowed with route pin");
    assert_eq!(edited_non_routing.title, "Clarified title");
    assert_eq!(edited_non_routing.priority, Some(1));
    assert_eq!(edited_non_routing.labels, vec!["urgent"]);
    assert_eq!(edited_non_routing.revision, created.task.revision + 1);

    // Clearing the route pin via `operator_retry` allows routing-field edits again.
    let (cleared_rec, _) = journal
        .operator_retry(
            tracker.tracker_id(),
            &created.task.id,
            symphony_core::OperatorRetryRequest::default(),
            tracker.local_tx_hook(),
            now,
        )
        .await
        .expect("clear pinned route");
    assert!(cleared_rec.pinned_route.is_none());

    let edited_routing = tracker
        .edit_task(
            created.task.id.as_str(),
            EditTaskInput {
                provider: Some(ProviderId::try_from("claude".to_owned()).unwrap()),
                category: Some(TaskCategory::try_from("docs".to_owned()).unwrap()),
                ..Default::default()
            },
        )
        .await
        .expect("routing edit succeeds after pin cleared");
    assert_eq!(
        edited_routing.provider.as_ref().map(ProviderId::as_str),
        Some("claude")
    );
    assert_eq!(
        edited_routing.category.as_ref().map(TaskCategory::as_str),
        Some("docs")
    );

    // 1b. Also verify Blocked state with a pinned route (`claimed_generation == None`) rejects
    //     routing edits until cleared while allowing non-routing edits.
    let blocked_task = tracker
        .add_task(CreateTaskInput {
            idempotency_key: Some("pinned-blocked-key".to_owned()),
            title: "Blocked pinned task".to_owned(),
            description: None,
            priority: Some(2),
            labels: vec![],
            provider: Some(ProviderId::try_from("codex".to_owned()).unwrap()),
            category: None,
            dependencies: vec![],
            created_at: None,
        })
        .await
        .expect("add blocked task");
    let blocked_route =
        symphony_core::resolve_task_route(&blocked_task.task, &wf.config).expect("route");
    let blocked_receipt = journal
        .claim_task_atomic(
            ClaimRequest {
                tracker_id: tracker.tracker_id().clone(),
                task_id: blocked_task.task.id.clone(),
                expected_tracker_revision: blocked_task.task.revision,
                expected_retry_generation: None,
                required_labels: vec![],
                workflow_digest: WorkflowDigest::from_bytes(b"test-blocked-pin"),
                max_task_turns: 4,
                task_timeout_seconds: 600,
                resolved_route: Some(blocked_route),
                now,
            },
            tracker.local_tx_hook(),
        )
        .await
        .expect("claim blocked task");
    let blocked_rec = journal
        .record_failure_and_schedule_retry(
            tracker.tracker_id(),
            &blocked_task.task.id,
            blocked_receipt.generation,
            "exhausted retries".to_owned(),
            0,
            60,
            300,
            100,
            None,
            now,
        )
        .await
        .expect("exhaust retries into Blocked");
    assert_eq!(blocked_rec.state, JournalState::Blocked);
    assert!(blocked_rec.claimed_generation.is_none());
    assert!(blocked_rec.pinned_route.is_some());

    let blocked_route_err = tracker
        .edit_task(
            blocked_task.task.id.as_str(),
            EditTaskInput {
                provider: Some(ProviderId::try_from("claude".to_owned()).unwrap()),
                ..Default::default()
            },
        )
        .await
        .expect_err("Blocked pinned task must reject routing edit");
    assert!(matches!(
        blocked_route_err,
        TrackerError::InvalidTransition { .. }
    ));
    let blocked_title_edit = tracker
        .edit_task(
            blocked_task.task.id.as_str(),
            EditTaskInput {
                title: Some("Blocked clarified".to_owned()),
                ..Default::default()
            },
        )
        .await
        .expect("Blocked pinned task allows non-routing edit");
    assert_eq!(blocked_title_edit.title, "Blocked clarified");
}

#[tokio::test]
async fn local_tracker_keyed_replay_checks_interaction_options_and_atomic_setup_release() {
    let db = ProjectDb::open_in_memory().expect("in-memory sqlite");
    let journal = Journal::new(db.clone()).expect("journal init");
    let tracker = LocalTracker::new(db).expect("local tracker");
    let now = Utc::now();

    let parent1 = tracker
        .add_task(CreateTaskInput {
            idempotency_key: None,
            title: "Parent 1".to_owned(),
            description: None,
            priority: None,
            labels: vec![],
            provider: None,
            category: None,
            dependencies: vec![],
            created_at: None,
        })
        .await
        .expect("parent 1");
    let parent2 = tracker
        .add_task(CreateTaskInput {
            idempotency_key: None,
            title: "Parent 2".to_owned(),
            description: None,
            priority: None,
            labels: vec![],
            provider: None,
            category: None,
            dependencies: vec![],
            created_at: None,
        })
        .await
        .expect("parent 2");

    // Hold workspace key `ws-atomic` so atomic init + release rolls back together.
    let holder = tracker
        .add_task(CreateTaskInput {
            idempotency_key: None,
            title: "Holder".to_owned(),
            description: None,
            priority: None,
            labels: vec![],
            provider: None,
            category: None,
            dependencies: vec![],
            created_at: None,
        })
        .await
        .expect("holder");
    journal
        .initialize_task_interaction(
            tracker.tracker_id(),
            &holder.task.id,
            None,
            ExecutionMode::Auto,
            TaskOwner::Human,
            None,
            Some("ws-atomic".to_owned()),
            now,
        )
        .await
        .expect("holder init");

    let input = CreateTaskInput {
        idempotency_key: Some("opt-key-1".to_owned()),
        title: "Keyed task with options".to_owned(),
        description: Some("Details\n".to_owned()),
        priority: Some(2),
        labels: vec!["core".to_owned()],
        provider: None,
        category: None,
        dependencies: vec![],
        created_at: None,
    };
    let original_opts = TaskInteractionOptions {
        mode: Some(ExecutionMode::Supervised),
        owner: Some(TaskOwner::Human),
        parent_task_id: Some(parent1.task.id.clone()),
        workspace_key: Some("ws-atomic".to_owned()),
    };

    let created = tracker
        .add_task_with_options(input.clone(), true, true, original_opts.clone())
        .await
        .expect("create with options");
    assert!(!created.replayed);
    assert!(created.setup_pending);
    assert_eq!(created.interaction, original_opts);

    // Failing atomic init rolls back without releasing setup_pending hold.
    let conflict_init = journal
        .initialize_task_interaction_atomic(
            tracker.tracker_id(),
            &created.task.id,
            original_opts.mode,
            ExecutionMode::Supervised,
            original_opts.owner.unwrap_or_default(),
            original_opts.parent_task_id.clone(),
            original_opts.workspace_key.clone(),
            now,
            tracker.local_tx_hook(),
        )
        .await
        .expect_err("workspace conflict must fail atomic init");
    assert!(matches!(
        conflict_init,
        JournalError::OwnershipConflict { .. }
    ));
    let still_held = tracker
        .get_task(created.task.id.as_str())
        .await
        .expect("still held");
    assert_eq!(
        still_held.dispatchability,
        Dispatchability::Ineligible {
            reason: SETUP_PENDING_INELIGIBLE_REASON.to_owned(),
        }
    );

    // Replays with ANY differing interaction option must fail with IdempotencyConflict.
    let mismatched = [
        TaskInteractionOptions {
            mode: Some(ExecutionMode::Auto),
            ..original_opts.clone()
        },
        TaskInteractionOptions {
            owner: Some(TaskOwner::Agent),
            ..original_opts.clone()
        },
        TaskInteractionOptions {
            parent_task_id: Some(parent2.task.id.clone()),
            ..original_opts.clone()
        },
        TaskInteractionOptions {
            workspace_key: Some("ws-other".to_owned()),
            ..original_opts.clone()
        },
        TaskInteractionOptions::default(),
    ];
    for opts in mismatched {
        let err = tracker
            .add_task_with_options(input.clone(), true, !opts.is_empty(), opts)
            .await
            .expect_err("differing interaction options must conflict");
        assert!(matches!(err, TrackerError::IdempotencyConflict { .. }));
    }

    // Identical replay returns persisted original options with setup_pending=true.
    let replayed_pending = tracker
        .add_task_with_options(input.clone(), true, true, original_opts.clone())
        .await
        .expect("identical replay while pending");
    assert!(replayed_pending.replayed);
    assert!(replayed_pending.setup_pending);
    assert_eq!(replayed_pending.interaction, original_opts);

    // Cancel holder, then commit init + setup-hold release atomically in one transaction.
    journal
        .request_cancel(
            tracker.tracker_id(),
            &holder.task.id,
            "free ws".to_owned(),
            tracker.local_tx_hook(),
            now,
        )
        .await
        .expect("cancel holder");
    let jrec = journal
        .initialize_task_interaction_atomic(
            tracker.tracker_id(),
            &created.task.id,
            replayed_pending.interaction.mode,
            ExecutionMode::Supervised,
            replayed_pending.interaction.owner.unwrap_or_default(),
            replayed_pending.interaction.parent_task_id.clone(),
            replayed_pending.interaction.workspace_key.clone(),
            now,
            tracker.local_tx_hook(),
        )
        .await
        .expect("atomic init + setup hold release");
    assert_eq!(jrec.effective_mode, ExecutionMode::Supervised);
    assert_eq!(jrec.owner, TaskOwner::Human);
    assert_eq!(jrec.parent_task_id, Some(parent1.task.id.clone()));
    assert_eq!(jrec.edit_workspace_key.as_deref(), Some("ws-atomic"));

    // Task transitioned atomically from setup_pending -> draft hold (still a draft!).
    let after_init = tracker
        .get_task(created.task.id.as_str())
        .await
        .expect("read after atomic init");
    assert_eq!(
        after_init.dispatchability,
        Dispatchability::Ineligible {
            reason: DRAFT_INELIGIBLE_REASON.to_owned(),
        }
    );

    // After setup release AND after `start_draft_task`, replays STILL enforce original options.
    let started = tracker
        .start_draft_task(created.task.id.as_str(), None)
        .await
        .expect("start draft");
    assert_eq!(started.dispatchability, Dispatchability::Eligible);

    let err_after_start = tracker
        .add_task_with_options(
            input.clone(),
            true,
            true,
            TaskInteractionOptions {
                mode: Some(ExecutionMode::Auto),
                ..original_opts.clone()
            },
        )
        .await
        .expect_err("different mode after start must conflict");
    assert!(matches!(
        err_after_start,
        TrackerError::IdempotencyConflict { .. }
    ));

    let ok_after_start = tracker
        .add_task_with_options(input, true, true, original_opts.clone())
        .await
        .expect("identical replay after start");
    assert!(ok_after_start.replayed);
    assert!(!ok_after_start.setup_pending);
    assert_eq!(ok_after_start.interaction, original_opts);

    // A task created WITHOUT interaction options rejects a replay that supplies options.
    let plain_input = CreateTaskInput {
        idempotency_key: Some("plain-opt-key".to_owned()),
        title: "No interaction options".to_owned(),
        description: None,
        priority: None,
        labels: vec![],
        provider: None,
        category: None,
        dependencies: vec![],
        created_at: None,
    };
    let _ = tracker
        .add_task_with_options(
            plain_input.clone(),
            false,
            false,
            TaskInteractionOptions::default(),
        )
        .await
        .expect("create plain");
    let plain_conflict = tracker
        .add_task_with_options(
            plain_input,
            false,
            true,
            TaskInteractionOptions {
                mode: Some(ExecutionMode::Auto),
                ..Default::default()
            },
        )
        .await
        .expect_err("adding mode on replay of plain task must conflict");
    assert!(matches!(
        plain_conflict,
        TrackerError::IdempotencyConflict { .. }
    ));
}

#[tokio::test]
async fn local_tracker_upgrade_preserves_legacy_symphony_prefix_labels_without_hold() {
    let db = ProjectDb::open_in_memory().expect("in-memory sqlite");
    let journal = Journal::new(db.clone()).expect("journal init");
    let now = Utc::now().to_rfc3339();

    // Simulate a pre-6D (base 444097b, schema v2) local_tasks table with user labels
    // starting with `__symphony:` and no `control_json` column.
    db.interact_blocking::<_, (), DbError>(move |conn| {
        conn.execute_batch(
            "CREATE TABLE local_tasks (
                id TEXT PRIMARY KEY,
                identifier TEXT NOT NULL UNIQUE,
                idempotency_key TEXT UNIQUE,
                title TEXT NOT NULL,
                description TEXT,
                state TEXT NOT NULL,
                revision INTEGER NOT NULL DEFAULT 1,
                priority INTEGER,
                labels_json TEXT NOT NULL,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                provider TEXT,
                category TEXT
            );
            CREATE TABLE local_task_seq (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                next_number INTEGER NOT NULL
            );
            CREATE TABLE local_task_dependencies (
                task_id TEXT NOT NULL,
                depends_on_id TEXT NOT NULL,
                PRIMARY KEY (task_id, depends_on_id)
            );
            INSERT INTO schema_versions (component, version, applied_at)
            VALUES ('local_tracker', 2, '2026-01-01T00:00:00Z');
            INSERT INTO local_task_seq (id, next_number) VALUES (1, 2);",
        )?;
        conn.execute(
            "INSERT INTO local_tasks (
                id, identifier, idempotency_key, title, description, state, revision,
                priority, labels_json, provider, category, created_at, updated_at
             ) VALUES (
                'task-legacy-1', 'SYM-1', 'legacy-key', 'Legacy user labels', NULL, 'Open', 1,
                2, '[\"__symphony:custom\",\"__symphony:draft\",\"__symphony:setup_pending\",\"ops\"]',
                NULL, NULL, ?1, ?1
             )",
            rusqlite::params![now],
        )?;
        Ok(())
    })
    .expect("seed v2 legacy db");

    // Read-only read BEFORE v3 migration must treat legacy `__symphony:*` labels as normal
    // user labels (Eligible, NOT a draft or setup hold).
    let ro = LocalTracker::from_read_only(db.clone());
    let before = ro
        .get_task_blocking("SYM-1")
        .expect("read legacy task before migration");
    assert_eq!(before.dispatchability, Dispatchability::Eligible);
    assert_eq!(
        before.labels,
        vec![
            "__symphony:custom",
            "__symphony:draft",
            "__symphony:setup_pending",
            "ops"
        ]
    );

    // Opening LocalTracker runs additive migration without turning legacy labels into holds.
    let tracker = LocalTracker::new(db).expect("migrate legacy db");
    let after = tracker.get_task("SYM-1").await.expect("read legacy task");
    assert_eq!(after.dispatchability, Dispatchability::Eligible);
    assert_eq!(after.labels, before.labels);

    // Legacy task is NOT a draft.
    let start_err = tracker
        .start_draft_task("SYM-1", None)
        .await
        .expect_err("legacy task with __symphony:draft label must not be treated as a draft");
    assert!(matches!(start_err, TrackerError::InvalidTransition { .. }));

    // Legacy task can be claimed normally by the scheduler.
    let workflow_digest = WorkflowDigest::from_bytes(b"test-legacy-labels-claim");
    let receipt = journal
        .claim_task_atomic(
            ClaimRequest {
                tracker_id: tracker.tracker_id().clone(),
                task_id: after.id.clone(),
                expected_tracker_revision: after.revision,
                expected_retry_generation: None,
                required_labels: vec!["__symphony:custom".to_owned()],
                workflow_digest,
                max_task_turns: 4,
                task_timeout_seconds: 600,
                resolved_route: None,
                now: Utc::now(),
            },
            tracker.local_tx_hook(),
        )
        .await
        .expect("legacy task with __symphony:* labels must be claimable");
    assert_eq!(receipt.generation, 1);
}

#[tokio::test]
async fn local_tracker_v2_upgrade_legacy_keyed_replay_and_v3_explicit_empty_control() {
    let db = ProjectDb::open_in_memory().expect("in-memory sqlite");
    let journal = Journal::new(db.clone()).expect("journal init");
    let now = Utc::now();
    let now_str = now.to_rfc3339();

    // Seed a pre-6D (schema v2, 444097b) local_tasks table without `control_json`, plus an
    // existing journal row whose ownership was already initialized and later handed off.
    db.interact_blocking::<_, (), DbError>(move |conn| {
        conn.execute_batch(
            "CREATE TABLE local_tasks (
                id TEXT PRIMARY KEY,
                identifier TEXT NOT NULL UNIQUE,
                idempotency_key TEXT UNIQUE,
                title TEXT NOT NULL,
                description TEXT,
                state TEXT NOT NULL,
                revision INTEGER NOT NULL DEFAULT 1,
                priority INTEGER,
                labels_json TEXT NOT NULL,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                provider TEXT,
                category TEXT
            );
            CREATE TABLE local_task_seq (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                next_number INTEGER NOT NULL
            );
            CREATE TABLE local_task_dependencies (
                task_id TEXT NOT NULL,
                depends_on_id TEXT NOT NULL,
                PRIMARY KEY (task_id, depends_on_id)
            );
            INSERT INTO schema_versions (component, version, applied_at)
            VALUES ('local_tracker', 2, '2026-01-01T00:00:00Z');
            INSERT INTO local_task_seq (id, next_number) VALUES (1, 2);",
        )?;
        conn.execute(
            "INSERT INTO local_tasks (
                id, identifier, idempotency_key, title, description, state, revision,
                priority, labels_json, provider, category, created_at, updated_at
             ) VALUES (
                'task-v2-human', 'SYM-1', 'legacy-human-key', 'Legacy human task', NULL, 'Open', 1,
                NULL, '[]', NULL, NULL, ?1, ?1
             )",
            rusqlite::params![now_str],
        )?;
        Ok(())
    })
    .expect("seed v2 legacy db");

    // Migrate V2 -> V3 (`control_json` column added as NULL for existing rows).
    let tracker = LocalTracker::new(db.clone()).expect("migrate v2 to v3");
    let legacy_task = tracker
        .get_task("legacy-human-key")
        .await
        .expect("read migrated v2 task");

    // Seed existing journal row (created with human owner, later handed off to agent).
    journal
        .initialize_task_interaction(
            tracker.tracker_id(),
            &legacy_task.id,
            None,
            ExecutionMode::Supervised,
            TaskOwner::Human,
            None,
            None,
            now,
        )
        .await
        .expect("seed legacy journal row");
    let handed_off = journal
        .set_task_owner(tracker.tracker_id(), &legacy_task.id, TaskOwner::Agent, now)
        .await
        .expect("handoff to agent");
    assert_eq!(handed_off.owner, TaskOwner::Agent);
    assert_eq!(handed_off.journal_revision, 2);

    // Replaying identical `task add --id legacy-human-key --title "Legacy human task" --owner human`
    // against a V2 row (control_json NULL) must succeed without re-arming setup_pending.
    let legacy_input = CreateTaskInput {
        idempotency_key: Some("legacy-human-key".to_owned()),
        title: "Legacy human task".to_owned(),
        description: None,
        priority: None,
        labels: vec![],
        provider: None,
        category: None,
        dependencies: vec![],
        created_at: None,
    };
    let replayed = tracker
        .add_task_with_options(
            legacy_input.clone(),
            false,
            true,
            TaskInteractionOptions {
                owner: Some(TaskOwner::Human),
                ..Default::default()
            },
        )
        .await
        .expect("legacy V2 replay with --owner human must succeed");
    assert!(replayed.replayed);
    assert!(!replayed.setup_pending);
    assert_eq!(replayed.task.id, legacy_task.id);

    // Existing journal row must remain untouched.
    let jrec = journal
        .get_task(tracker.tracker_id(), &legacy_task.id)
        .await
        .expect("read journal")
        .expect("journal row exists");
    assert_eq!(jrec.owner, TaskOwner::Agent);
    assert_eq!(jrec.journal_revision, 2);

    // Non-matching fields on a V2 row still conflict.
    let diff_title = tracker
        .add_task_with_options(
            CreateTaskInput {
                title: "Different title".to_owned(),
                ..legacy_input.clone()
            },
            false,
            true,
            TaskInteractionOptions {
                owner: Some(TaskOwner::Human),
                ..Default::default()
            },
        )
        .await
        .expect_err("different title on legacy V2 row must conflict");
    assert!(matches!(
        diff_title,
        TrackerError::IdempotencyConflict { .. }
    ));

    let diff_draft = tracker
        .add_task_with_options(legacy_input, true, false, TaskInteractionOptions::default())
        .await
        .expect_err("draft mismatch on legacy V2 row must conflict");
    assert!(matches!(
        diff_draft,
        TrackerError::IdempotencyConflict { .. }
    ));

    // A NEW V3 keyed task created with explicit empty interaction options persists explicit
    // non-NULL `control_json`, so replaying it with `--owner human` MUST still conflict.
    let v3_plain_input = CreateTaskInput {
        idempotency_key: Some("v3-empty-opt-key".to_owned()),
        title: "V3 plain keyed task".to_owned(),
        description: None,
        priority: None,
        labels: vec![],
        provider: None,
        category: None,
        dependencies: vec![],
        created_at: None,
    };
    let v3_created = tracker
        .add_task_with_options(
            v3_plain_input.clone(),
            false,
            false,
            TaskInteractionOptions::default(),
        )
        .await
        .expect("create v3 plain keyed task");
    let v3_id = v3_created.task.id.as_str().to_owned();
    let stored_control_json: Option<String> = db
        .interact_blocking::<_, Option<String>, DbError>(move |conn| {
            let val: Option<String> = conn.query_row(
                "SELECT control_json FROM local_tasks WHERE id = ?1",
                rusqlite::params![v3_id],
                |row| row.get(0),
            )?;
            Ok(val)
        })
        .expect("query control_json");
    assert!(
        stored_control_json.is_some(),
        "new V3 keyed tasks must persist explicit non-NULL control_json"
    );

    let v3_conflict = tracker
        .add_task_with_options(
            v3_plain_input,
            false,
            true,
            TaskInteractionOptions {
                owner: Some(TaskOwner::Human),
                ..Default::default()
            },
        )
        .await
        .expect_err("replaying V3 empty-options keyed task with --owner human must conflict");
    assert!(matches!(
        v3_conflict,
        TrackerError::IdempotencyConflict { .. }
    ));

    // Releasing a setup hold on a V3 keyed task with empty interaction options must also keep
    // `control_json` non-NULL so mismatch checks continue to apply.
    let v3_held_input = CreateTaskInput {
        idempotency_key: Some("v3-held-empty-key".to_owned()),
        title: "V3 held empty task".to_owned(),
        description: None,
        priority: None,
        labels: vec![],
        provider: None,
        category: None,
        dependencies: vec![],
        created_at: None,
    };
    let v3_held = tracker
        .add_task_with_holds(v3_held_input.clone(), false, true)
        .await
        .expect("create v3 held empty");
    tracker
        .release_setup_hold(&v3_held.task.id)
        .await
        .expect("release hold");
    let v3_held_conflict = tracker
        .add_task_with_options(
            v3_held_input,
            false,
            true,
            TaskInteractionOptions {
                owner: Some(TaskOwner::Human),
                ..Default::default()
            },
        )
        .await
        .expect_err("replaying released V3 empty-options keyed task with options must conflict");
    assert!(matches!(
        v3_held_conflict,
        TrackerError::IdempotencyConflict { .. }
    ));
}

#[tokio::test]
async fn concurrent_keyed_replay_does_not_overwrite_post_setup_ownership() {
    let db = ProjectDb::open_in_memory().expect("in-memory sqlite");
    let journal = Journal::new(db.clone()).expect("journal init");
    let tracker = LocalTracker::new(db.clone()).expect("tracker init");
    let now = Utc::now();

    // --- Live / async path: two concurrent identical `run --id K --mode collaborate` requests ---
    let input = CreateTaskInput {
        idempotency_key: Some("race-collab-key".to_owned()),
        title: "Concurrent collaborate run".to_owned(),
        description: Some("Initial requirement".to_owned()),
        priority: None,
        labels: vec![],
        provider: None,
        category: None,
        dependencies: vec![],
        created_at: None,
    };
    let opts = TaskInteractionOptions {
        mode: Some(ExecutionMode::Collaborate),
        owner: None,
        parent_task_id: None,
        workspace_key: None,
    };

    // Both concurrent requests read `setup_pending = true` before either initializes the journal.
    let req1 = tracker
        .add_task_with_options(input.clone(), false, true, opts.clone())
        .await
        .expect("request 1 creates task");
    let req2 = tracker
        .add_task_with_options(input, false, true, opts.clone())
        .await
        .expect("request 2 replays while setup_pending");
    assert!(!req1.replayed);
    assert!(req1.setup_pending);
    assert!(req2.replayed);
    assert!(req2.setup_pending);
    assert_eq!(req1.task.id, req2.task.id);

    // Request 1 commits interaction init + setup-hold release atomically.
    let first_jrec = journal
        .initialize_task_interaction_atomic(
            tracker.tracker_id(),
            &req1.task.id,
            req1.interaction.mode,
            ExecutionMode::Collaborate,
            req1.interaction.owner.unwrap_or_default(),
            req1.interaction.parent_task_id.clone(),
            req1.interaction.workspace_key.clone(),
            now,
            tracker.local_tx_hook(),
        )
        .await
        .expect("request 1 atomic init");
    assert_eq!(first_jrec.owner, TaskOwner::Agent);
    assert_eq!(first_jrec.state, JournalState::Queued);
    assert_eq!(first_jrec.journal_revision, 1);

    let after_first_task = tracker
        .get_task(req1.task.id.as_str())
        .await
        .expect("read task after first init");
    assert_eq!(after_first_task.dispatchability, Dispatchability::Eligible);
    let rev_after_first = after_first_task.revision;

    // A human handoff occurs before Request 2 runs its initializer.
    let handed_off = journal
        .set_task_owner(tracker.tracker_id(), &req1.task.id, TaskOwner::Human, now)
        .await
        .expect("human handoff");
    assert_eq!(handed_off.owner, TaskOwner::Human);
    assert_eq!(handed_off.state, JournalState::AwaitingHuman);
    assert_eq!(handed_off.journal_revision, 2);

    // Request 2 now runs its initializer with the stale `setup_pending = true` view.
    // Inside the IMMEDIATE transaction it must observe setup_pending already released,
    // do nothing, and return the existing record without overwriting ownership.
    let second_jrec = journal
        .initialize_task_interaction_atomic(
            tracker.tracker_id(),
            &req2.task.id,
            req2.interaction.mode,
            ExecutionMode::Collaborate,
            req2.interaction.owner.unwrap_or_default(),
            req2.interaction.parent_task_id.clone(),
            req2.interaction.workspace_key.clone(),
            now,
            tracker.local_tx_hook(),
        )
        .await
        .expect("request 2 replay init must return existing record");
    assert_eq!(
        second_jrec.owner,
        TaskOwner::Human,
        "stale concurrent replay must not overwrite human ownership back to agent"
    );
    assert_eq!(second_jrec.state, JournalState::AwaitingHuman);
    assert_eq!(second_jrec.journal_revision, 2);

    // Confirm durable DB state (journal row, tracker revision, and init event count).
    let durable = journal
        .get_task(tracker.tracker_id(), &req1.task.id)
        .await
        .expect("read durable journal")
        .expect("journal exists");
    assert_eq!(durable.owner, TaskOwner::Human);
    assert_eq!(durable.state, JournalState::AwaitingHuman);
    assert_eq!(durable.journal_revision, 2);

    let after_second_task = tracker
        .get_task(req1.task.id.as_str())
        .await
        .expect("read task after second init");
    assert_eq!(after_second_task.revision, rev_after_first);

    let task_id_str = req1.task.id.as_str().to_owned();
    let init_event_count: i64 = db
        .interact_blocking::<_, i64, DbError>(move |conn| {
            let count: i64 = conn.query_row(
                "SELECT COUNT(*) FROM journal_events
                 WHERE task_id = ?1 AND event_kind = 'interaction_initialized'",
                rusqlite::params![task_id_str],
                |row| row.get(0),
            )?;
            Ok(count)
        })
        .expect("count init events");
    assert_eq!(
        init_event_count, 1,
        "stale concurrent replay must not emit a duplicate interaction_initialized event"
    );

    // --- Offline / blocking equivalent: initial owner=human -> handoff to agent -> stale replay ---
    let offline_input = CreateTaskInput {
        idempotency_key: Some("race-offline-key".to_owned()),
        title: "Offline race test".to_owned(),
        description: None,
        priority: None,
        labels: vec![],
        provider: None,
        category: None,
        dependencies: vec![],
        created_at: None,
    };
    let offline_opts = TaskInteractionOptions {
        mode: Some(ExecutionMode::Collaborate),
        owner: Some(TaskOwner::Human),
        parent_task_id: None,
        workspace_key: None,
    };
    let off1 = tracker
        .add_task_with_options_blocking(offline_input.clone(), false, true, offline_opts.clone())
        .expect("offline req 1");
    let off2 = tracker
        .add_task_with_options_blocking(offline_input, false, true, offline_opts)
        .expect("offline req 2");
    assert!(off1.setup_pending && off2.setup_pending);

    let off_first = journal
        .initialize_task_interaction_atomic_blocking(
            tracker.tracker_id(),
            &off1.task.id,
            off1.interaction.mode,
            ExecutionMode::Collaborate,
            off1.interaction.owner.unwrap_or_default(),
            off1.interaction.parent_task_id.clone(),
            off1.interaction.workspace_key.clone(),
            now,
            tracker.local_tx_hook(),
        )
        .expect("offline first init");
    assert_eq!(off_first.owner, TaskOwner::Human);
    assert_eq!(off_first.state, JournalState::AwaitingHuman);

    let off_handed = journal
        .set_task_owner_blocking(tracker.tracker_id(), &off1.task.id, TaskOwner::Agent, now)
        .expect("offline handoff to agent");
    assert_eq!(off_handed.owner, TaskOwner::Agent);
    assert_eq!(off_handed.state, JournalState::Queued);
    assert_eq!(off_handed.journal_revision, 2);

    let off_second = journal
        .initialize_task_interaction_atomic_blocking(
            tracker.tracker_id(),
            &off2.task.id,
            off2.interaction.mode,
            ExecutionMode::Collaborate,
            off2.interaction.owner.unwrap_or_default(),
            off2.interaction.parent_task_id.clone(),
            off2.interaction.workspace_key.clone(),
            now,
            tracker.local_tx_hook(),
        )
        .expect("offline second init must return existing record");
    assert_eq!(off_second.owner, TaskOwner::Agent);
    assert_eq!(off_second.state, JournalState::Queued);
    assert_eq!(off_second.journal_revision, 2);
}

#[tokio::test]
async fn plan_split_ownership_prevents_standalone_adoption_and_detects_edited_plan() {
    let db = ProjectDb::open_in_memory().expect("open db");
    let tracker = LocalTracker::new(db).expect("init tracker");

    let standalone_input = CreateTaskInput {
        idempotency_key: Some("collision-1".to_owned()),
        title: "First Step".to_owned(),
        description: Some("Exact body".to_owned()),
        priority: Some(2),
        labels: vec!["alpha".to_owned()],
        provider: None,
        category: None,
        dependencies: vec![],
        created_at: None,
    };
    tracker
        .add_task(standalone_input.clone())
        .await
        .expect("create standalone task");

    let owner_1 = PlanSplitOwnership {
        base_key: "collision".to_owned(),
        index: 1,
        count: 2,
        plan_digest: "digest-a".to_owned(),
        root: false,
    };
    let err = tracker
        .add_task_with_split_options(
            standalone_input,
            false,
            false,
            TaskInteractionOptions::default(),
            Some(owner_1),
        )
        .await
        .expect_err("split replay must reject standalone task with matching fields");
    assert_eq!(
        err,
        TrackerError::IdempotencyConflict {
            key: "collision-1".to_owned()
        }
    );

    let preflight = tracker
        .find_plan_split_conflict("collision", 2, "digest-a")
        .await
        .expect("preflight check")
        .expect("standalone collision-1 must report preflight conflict");
    assert_eq!(preflight.key, "collision-1");

    // Create a genuine 3-section split under base `plan`, plus an unrelated sibling `plan-1-1`.
    let make_split_input = |key: &str, title: &str| CreateTaskInput {
        idempotency_key: Some(key.to_owned()),
        title: title.to_owned(),
        description: Some(format!("Body for {title}")),
        priority: None,
        labels: vec![],
        provider: None,
        category: None,
        dependencies: vec![],
        created_at: None,
    };
    for idx in 1..=3 {
        let key = format!("plan-{idx}");
        let owner = PlanSplitOwnership {
            base_key: "plan".to_owned(),
            index: idx,
            count: 3,
            plan_digest: "digest-v1".to_owned(),
            root: false,
        };
        let created = tracker
            .add_task_with_split_options(
                make_split_input(&key, &format!("Step {idx}")),
                false,
                false,
                TaskInteractionOptions::default(),
                Some(owner.clone()),
            )
            .await
            .expect("create split subtask");
        assert!(!created.replayed);

        // Identical split replay succeeds.
        let replayed = tracker
            .add_task_with_split_options(
                make_split_input(&key, &format!("Step {idx}")),
                false,
                false,
                TaskInteractionOptions::default(),
                Some(owner),
            )
            .await
            .expect("identical split replay succeeds");
        assert!(replayed.replayed);
        assert_eq!(replayed.task.id, created.task.id);
    }

    // Sibling split with base `plan-1` (`plan-1-1`) does not interfere with `plan` replay.
    tracker
        .add_task_with_split_options(
            make_split_input("plan-1-1", "Sibling"),
            false,
            false,
            TaskInteractionOptions::default(),
            Some(PlanSplitOwnership {
                base_key: "plan-1".to_owned(),
                index: 1,
                count: 2,
                plan_digest: "digest-sibling".to_owned(),
                root: false,
            }),
        )
        .await
        .expect("create sibling split task");

    // Standalone add with key `plan-1` cannot adopt split subtask 1.
    let reverse_err = tracker
        .add_task(make_split_input("plan-1", "Step 1"))
        .await
        .expect_err("standalone add must not adopt split subtask");
    assert_eq!(
        reverse_err,
        TrackerError::IdempotencyConflict {
            key: "plan-1".to_owned()
        }
    );

    // Same plan preflight passes; changed count or changed digest fails cleanly.
    assert!(
        tracker
            .find_plan_split_conflict("plan", 3, "digest-v1")
            .await
            .expect("same plan preflight")
            .is_none()
    );
    let count_conflict = tracker
        .find_plan_split_conflict("plan", 2, "digest-v2")
        .await
        .expect("count mismatch preflight")
        .expect("must detect 3 -> 2 count mismatch");
    assert_eq!(count_conflict.key, "plan-1");
    assert!(count_conflict.message.contains("3-section"));
    assert!(count_conflict.message.contains("2 sections"));

    let digest_conflict = tracker
        .find_plan_split_conflict("plan", 3, "digest-v2")
        .await
        .expect("digest mismatch preflight")
        .expect("must detect digest mismatch");
    assert_eq!(digest_conflict.key, "plan-1");
    assert!(digest_conflict.message.contains("digest mismatch"));
}

fn plan_split_items(base_key: &str, titles: &[&str]) -> Vec<(CreateTaskInput, PlanSplitOwnership)> {
    titles
        .iter()
        .enumerate()
        .map(|(idx, title)| {
            let dependencies = match idx {
                0 => vec![],
                _ => vec![format!("{base_key}-{idx}")],
            };
            let input = CreateTaskInput {
                idempotency_key: Some(format!("{base_key}-{}", idx + 1)),
                title: (*title).to_owned(),
                description: Some(format!("Section {}\n", idx + 1)),
                priority: None,
                labels: vec![],
                provider: None,
                category: None,
                dependencies,
                created_at: None,
            };
            let owner = PlanSplitOwnership {
                base_key: base_key.to_owned(),
                index: idx + 1,
                count: titles.len(),
                plan_digest: "digest".to_owned(),
                root: false,
            };
            (input, owner)
        })
        .collect()
}

#[tokio::test]
async fn plan_split_batch_is_all_or_nothing_and_creates_chain() {
    let db = ProjectDb::open_in_memory().expect("in-memory sqlite");
    let tracker = LocalTracker::new(db).expect("local tracker");

    // Inject a failure on the k-th subtask (k = 3: empty title; k = 2: missing dependency).
    let mut bad_title = plan_split_items("plan-a", &["One", "Two", "Three", "Four"]);
    bad_title[2].0.title = "   ".to_owned();
    let err = tracker
        .add_plan_split_tasks(bad_title, false, false, TaskInteractionOptions::default())
        .await
        .expect_err("k-th subtask failure must fail the whole split");
    assert!(matches!(err, TrackerError::InvalidInput { .. }), "{err:?}");

    let mut bad_dep = plan_split_items("plan-b", &["One", "Two", "Three"]);
    bad_dep[1].0.dependencies = vec!["no-such-task".to_owned()];
    let err = tracker
        .add_plan_split_tasks_blocking(bad_dep, false, false, TaskInteractionOptions::default())
        .expect_err("blocking k-th subtask failure must fail the whole split");
    assert!(
        matches!(err, TrackerError::MissingDependency { .. }),
        "{err:?}"
    );
    assert!(
        tracker.list_all().await.expect("list").is_empty(),
        "zero subtasks may remain after a failed split"
    );

    // A successful split creates every subtask with its chain and split ownership, and the
    // identifier sequence was rolled back with the failed attempts.
    let interaction = TaskInteractionOptions {
        mode: Some(ExecutionMode::Supervised),
        ..TaskInteractionOptions::default()
    };
    let outcomes = tracker
        .add_plan_split_tasks(
            plan_split_items("plan-c", &["One", "Two", "Three"]),
            false,
            true,
            interaction.clone(),
        )
        .await
        .expect("split");
    assert_eq!(outcomes.len(), 3);
    for (idx, outcome) in outcomes.iter().enumerate() {
        assert!(!outcome.replayed);
        assert!(
            outcome.setup_pending,
            "mode option holds each subtask for setup"
        );
        assert_eq!(outcome.interaction, interaction);
        assert_eq!(outcome.task.identifier, format!("SYM-{}", idx + 1));
        let chain = outcome.task.chain.as_ref().expect("chain position");
        assert_eq!((chain.index, chain.count), (idx + 1, 3));
        let deps: Vec<_> = outcome
            .task
            .dependencies
            .iter()
            .map(|d| d.id.clone())
            .collect();
        match idx {
            0 => assert!(deps.is_empty()),
            _ => assert_eq!(deps, vec![outcomes[idx - 1].task.id.clone()]),
        }
    }
    assert_eq!(tracker.list_all().await.expect("list").len(), 3);
}
