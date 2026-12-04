use std::collections::VecDeque;

use super::*;
use symphony_core::{
    ExecutionMode, FailureClass, FallbackHandoff, MAX_HANDOFF_SUMMARY_BYTES, OperatorRetryRequest,
    ProviderConfig, ProviderId, RouteCheckOutcome, RouteIneligibleKind, RouteMatchRule,
    RoutePrecheck, TaskRouteStatus, WorkflowConfig,
};

const ROUTES_5B: &str = r#"
providers:
  alpha:
    command: [fixture-alpha]
    account_class: local
    model: alpha-model
    authorized: true
    quota_group: shared
  beta:
    command: [fixture-beta]
    account_class: local
    model: beta-model
    authorized: true
    quota_group: shared
  denied:
    command: [fixture-denied]
    account_class: local
    model: denied-model
  unsupported:
    command: [fixture-unsupported]
    account_class: local
    model: unsupported-model
    authorized: true
  gamma:
    command: [fixture-gamma]
    account_class: local
    model: gamma-model
    authorized: true
    quota_group: independent
  first:
    command: [fixture-first]
    account_class: local
    model: first-model
    authorized: true
  second:
    command: [fixture-second]
    account_class: local
    model: second-model
    authorized: true
routing:
  default_provider: alpha
  categories:
    independent: gamma
    shared-sibling: beta
"#;

const WORKFLOW_PREFIX_5B: &str = r#"---
tracker:
  kind: local
workspace:
  root: /tmp/symphony-phase5b-worktrees
  base_ref: refs/heads/main
polling:
  interval_seconds: 30
agent:
  max_concurrent_agents: 4
  max_turns: 10
  max_task_turns: 10
  task_timeout_seconds: 300
  max_failure_retries: 5
  retry_base_backoff_seconds: 10
  retry_max_backoff_seconds: 60
codex:
  model: gpt-6.2-sol
  effort: high
  profile: symphony-worktree
verification:
  commands: [[true-command]]
"#;

fn workflow_5b(policy: &str) -> Workflow {
    Workflow::parse_str(&format!(
        "{WORKFLOW_PREFIX_5B}{ROUTES_5B}{policy}\n---\nTask {{{{ issue.identifier }}}}\n"
    ))
    .unwrap()
}

fn task_5b(id: &str, identifier: &str) -> Task {
    make_task(
        "scripted",
        id,
        identifier,
        Some(1),
        None,
        &[],
        vec![],
        Dispatchability::Eligible,
        TrackerState::Open,
    )
}

fn anchored_clock_5b() -> Arc<TokioAnchoredClock> {
    Arc::new(TokioAnchoredClock::new(
        Utc.with_ymd_and_hms(2026, 1, 1, 9, 0, 0).unwrap(),
    ))
}

fn confirmed_receipt(task_id: &TaskId, generation: u64, now: DateTime<Utc>) -> TeardownReceipt {
    TeardownReceipt {
        task_id: task_id.clone(),
        generation,
        worktree_path: PathBuf::from(format!("/tmp/wt/{task_id}")),
        confirmed_at: now,
        exit_status: Some(0),
        signal: None,
        group_disappeared: true,
        receipt_path: PathBuf::from(format!("/tmp/receipts/{task_id}-g{generation}.json")),
        receipt_sha256: Some("abc123".to_owned()),
    }
}

#[derive(Debug, Clone)]
struct RecordedLaunch {
    task_id: TaskId,
    generation: u64,
    attempt: Attempt,
    route: symphony_core::ResolvedRoute,
    remaining_task_turns: u32,
    remaining_task_timeout: Duration,
    controller_feedback: Option<String>,
    fallback_handoff: Option<FallbackHandoff>,
}

enum ScriptedAction {
    Review,
    Fail {
        error: AgentError,
        confirm_teardown: bool,
        group_disappeared: bool,
        open_session_id: Option<String>,
        reserve_turns: u32,
        advance_ms: u64,
    },
}

struct FlexiblePrecheck {
    calls: Mutex<Vec<ProviderId>>,
    outcomes: Mutex<HashMap<String, VecDeque<RouteCheckOutcome>>>,
    hang_providers: Mutex<Vec<String>>,
    hang_entered: Notify,
}

impl FlexiblePrecheck {
    fn new() -> Self {
        Self {
            calls: Mutex::default(),
            outcomes: Mutex::default(),
            hang_providers: Mutex::default(),
            hang_entered: Notify::new(),
        }
    }

    fn with_unsupported() -> Self {
        let precheck = Self::new();
        precheck.push_outcome(
            "unsupported",
            RouteCheckOutcome::Ineligible {
                kind: RouteIneligibleKind::MissingCapability,
                reason: "fixture lacks required capability".to_owned(),
                rate_limit_reset_at: None,
                suspend_provider: false,
                limits: None,
            },
        );
        precheck
    }

    fn push_outcome(&self, provider: &str, outcome: RouteCheckOutcome) {
        self.outcomes
            .lock()
            .unwrap()
            .entry(provider.to_owned())
            .or_default()
            .push_back(outcome);
    }

    fn hang_provider(&self, provider: &str) {
        self.hang_providers
            .lock()
            .unwrap()
            .push(provider.to_owned());
    }

    fn calls(&self) -> Vec<ProviderId> {
        self.calls.lock().unwrap().clone()
    }
}

impl RoutePrecheck for FlexiblePrecheck {
    fn check_route<'a>(
        &'a self,
        _workflow: &'a WorkflowConfig,
        provider: &'a ProviderId,
        _config: &'a ProviderConfig,
        _mode: ExecutionMode,
    ) -> BoxFuture<'a, RouteCheckOutcome> {
        self.calls.lock().unwrap().push(provider.clone());
        if self
            .hang_providers
            .lock()
            .unwrap()
            .iter()
            .any(|p| p == provider.as_str())
        {
            self.hang_entered.notify_waiters();
            return Box::pin(async { std::future::pending::<RouteCheckOutcome>().await });
        }
        let outcome = {
            let mut map = self.outcomes.lock().unwrap();
            if let Some(queue) = map.get_mut(provider.as_str()) {
                if queue.len() > 1 {
                    queue.pop_front().unwrap()
                } else {
                    queue
                        .front()
                        .cloned()
                        .unwrap_or(RouteCheckOutcome::Eligible {
                            execution: None,
                            limits: None,
                        })
                }
            } else {
                RouteCheckOutcome::Eligible {
                    execution: None,
                    limits: None,
                }
            }
        };
        Box::pin(async move { outcome })
    }
}

struct ScriptedFallbackWorker {
    clock: Arc<TokioAnchoredClock>,
    actions: Mutex<HashMap<String, VecDeque<ScriptedAction>>>,
    launches: Mutex<Vec<RecordedLaunch>>,
    launch_notify: Notify,
}

impl ScriptedFallbackWorker {
    fn new(clock: Arc<TokioAnchoredClock>) -> Self {
        Self {
            clock,
            actions: Mutex::default(),
            launches: Mutex::default(),
            launch_notify: Notify::new(),
        }
    }

    fn push_action(&self, provider: &str, action: ScriptedAction) {
        self.actions
            .lock()
            .unwrap()
            .entry(provider.to_owned())
            .or_default()
            .push_back(action);
    }

    fn launches(&self) -> Vec<RecordedLaunch> {
        self.launches.lock().unwrap().clone()
    }

    async fn wait_for_launches(&self, target: usize) {
        while self.launches.lock().unwrap().len() < target {
            self.launch_notify.notified().await;
        }
    }
}

impl WorkerSpawner for ScriptedFallbackWorker {
    fn spawn<'a>(
        &'a self,
        launch: WorkerLaunch,
        _cmd_rx: mpsc::Receiver<WorkerCommand>,
        event_tx: mpsc::Sender<WorkerEventEnvelope>,
        _progress_tx: mpsc::Sender<ProgressEvent>,
    ) -> BoxFuture<'a, Result<(), AgentError>> {
        let provider = launch.resolved_route.provider.as_str().to_owned();
        let action = self
            .actions
            .lock()
            .unwrap()
            .get_mut(&provider)
            .and_then(VecDeque::pop_front)
            .unwrap_or(ScriptedAction::Review);

        self.launches.lock().unwrap().push(RecordedLaunch {
            task_id: launch.task_id.clone(),
            generation: launch.generation,
            attempt: launch.attempt,
            route: launch.resolved_route.clone(),
            remaining_task_turns: launch.remaining_task_turns,
            remaining_task_timeout: launch.remaining_task_timeout,
            controller_feedback: launch.controller_feedback.clone(),
            fallback_handoff: launch.fallback_handoff.clone(),
        });
        self.launch_notify.notify_waiters();

        let clock = self.clock.clone();
        Box::pin(async move {
            tokio::spawn(async move {
                let _ = event_tx
                    .send(WorkerEventEnvelope {
                        tracker_id: launch.tracker_id.clone(),
                        task_id: launch.task_id.clone(),
                        generation: launch.generation,
                        event: WorkerEvent::Prepared {
                            base_commit: Some("abc1234".to_owned()),
                            worktree_path: Some(PathBuf::from(format!(
                                "/tmp/wt/{}",
                                launch.task_id
                            ))),
                            worktree_identity: Some(format!("wt-{}", launch.task_id)),
                        },
                    })
                    .await;

                match action {
                    ScriptedAction::Review => {
                        let _ = event_tx
                            .send(WorkerEventEnvelope {
                                tracker_id: launch.tracker_id.clone(),
                                task_id: launch.task_id.clone(),
                                generation: launch.generation,
                                event: WorkerEvent::ReadyForVerification {
                                    summary: "completed".to_owned(),
                                    teardown_receipt: Some(confirmed_receipt(
                                        &launch.task_id,
                                        launch.generation,
                                        clock.now_utc(),
                                    )),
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
                                        "verified-{}-g{}",
                                        launch.task_id, launch.generation
                                    ),
                                    evidence_path: None,
                                    summary: "verified".to_owned(),
                                },
                            })
                            .await;
                    }
                    ScriptedAction::Fail {
                        error,
                        confirm_teardown,
                        group_disappeared,
                        open_session_id,
                        reserve_turns,
                        advance_ms,
                    } => {
                        if let Some(sess_id) = open_session_id {
                            let _ = event_tx
                                .send(WorkerEventEnvelope {
                                    tracker_id: launch.tracker_id.clone(),
                                    task_id: launch.task_id.clone(),
                                    generation: launch.generation,
                                    event: WorkerEvent::SessionOpened {
                                        session_id: sess_id.clone(),
                                        thread_id: Some(format!("{sess_id}-thread")),
                                    },
                                })
                                .await;
                        }
                        for turn in 0..reserve_turns {
                            let _ = event_tx
                                .send(WorkerEventEnvelope {
                                    tracker_id: launch.tracker_id.clone(),
                                    task_id: launch.task_id.clone(),
                                    generation: launch.generation,
                                    event: WorkerEvent::TurnStarted {
                                        turn_id: format!(
                                            "g{}-turn-{}",
                                            launch.generation,
                                            turn + 1
                                        ),
                                        thread_id: None,
                                    },
                                })
                                .await;
                        }
                        if advance_ms > 0 {
                            tokio::time::sleep(Duration::from_millis(advance_ms)).await;
                        }
                        let receipt = confirm_teardown.then(|| {
                            let mut r = confirmed_receipt(
                                &launch.task_id,
                                launch.generation,
                                clock.now_utc(),
                            );
                            r.group_disappeared = group_disappeared;
                            r
                        });
                        let _ = event_tx
                            .send(WorkerEventEnvelope {
                                tracker_id: launch.tracker_id,
                                task_id: launch.task_id,
                                generation: launch.generation,
                                event: WorkerEvent::Failed {
                                    error,
                                    teardown_receipt: receipt,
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

async fn wait_for_state(
    journal: &Journal,
    tracker_id: &TrackerId,
    task_id: &TaskId,
    expected: JournalState,
) -> symphony_core::JournalTaskRecord {
    for _ in 0..64 {
        if let Some(rec) = journal.get_task(tracker_id, task_id).await.unwrap()
            && rec.state == expected
        {
            return rec;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let actual = journal.get_task(tracker_id, task_id).await.unwrap();
    panic!("task {task_id} did not reach {expected}; actual={actual:?}");
}

async fn wait_for_route_diagnostic(
    handle: &symphony_core::SchedulerHandle,
    task_id: &TaskId,
    kind: RouteIneligibleKind,
) -> TaskRouteStatus {
    for _ in 0..64 {
        let status = handle.status().await.unwrap();
        if let Some(diag) = status
            .route_diagnostics
            .into_iter()
            .find(|r| r.task_id == *task_id && r.ineligible_kind == Some(kind))
        {
            return diag;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("missing {kind} route diagnostic for {task_id}");
}

#[test]
fn agent_error_failure_class_mapping_is_exhaustive_and_never_classifies_teardown_unconfirmed() {
    assert_eq!(
        AgentError::Transient {
            message: "retry".to_owned()
        }
        .failure_class(),
        Some(FailureClass::Transient)
    );
    assert_eq!(
        AgentError::RateLimited {
            reset_at: None,
            message: "429".to_owned(),
            limits: None,
        }
        .failure_class(),
        Some(FailureClass::RateLimited)
    );
    assert_eq!(
        AgentError::Authentication {
            message: "401".to_owned()
        }
        .failure_class(),
        Some(FailureClass::Authentication)
    );
    assert_eq!(
        AgentError::Unsupported {
            message: "bad model".to_owned()
        }
        .failure_class(),
        Some(FailureClass::Unsupported)
    );
    assert_eq!(
        AgentError::ProtocolMismatch {
            message: "bad frame".to_owned()
        }
        .failure_class(),
        Some(FailureClass::Unsupported)
    );
    assert_eq!(
        AgentError::Permanent {
            message: "fatal".to_owned()
        }
        .failure_class(),
        Some(FailureClass::Permanent)
    );
    assert_eq!(
        AgentError::PermissionDenied {
            message: "403".to_owned()
        }
        .failure_class(),
        Some(FailureClass::Permanent)
    );
    assert_eq!(
        AgentError::TeardownUnconfirmed {
            message: "still alive".to_owned()
        }
        .failure_class(),
        None
    );
}

#[tokio::test(start_paused = true)]
async fn runtime_rate_limit_transfers_after_teardown_and_preserves_counts_and_allowances() {
    let clock = anchored_clock_5b();
    let now = clock.now_utc();
    let journal = Journal::new(ProjectDb::open_in_memory_inline().unwrap()).unwrap();
    let task = task_5b("task-5b-rl", "SYM-5B-1");

    // Seed prior failure count, turns used, active time, and operator budget extensions.
    journal
        .seed_task_record(SeedJournalTask {
            tracker_id: task.tracker_id.clone(),
            task_id: task.id.clone(),
            state: JournalState::BudgetExhausted,
            current_generation: 0,
            claimed_generation: None,
            failure_count: 1,
            task_turns_used: 2,
            retry_due_at: None,
            block_reason: Some("prior budget exhaustion".to_owned()),
            fenced: false,
            verified_content_digest: None,
            evidence_path: None,
            worktree_path: None,
            base_commit: None,
            now,
        })
        .await
        .unwrap();
    // Extend allowances via operator_retry so extra_*_allowance are non-zero and state is Queued.
    journal
        .operator_retry(
            &task.tracker_id,
            &task.id,
            OperatorRetryRequest {
                changes: None,
                add_turns: Some(5),
                add_seconds: Some(120),
                add_tokens: Some(4000),
                expected_revision: Some(1),
                teardown_proof_verified: false,
            },
            None,
            now,
        )
        .await
        .unwrap();

    let wf = workflow_5b(
        "  fallback:\n    alternatives: [beta, second, first]\n    on_failures: [rate_limited]\n",
    );
    let tracker = Arc::new(ScriptedTracker::new(vec![task.clone()]));
    let precheck = Arc::new(FlexiblePrecheck::new());
    let worker = Arc::new(ScriptedFallbackWorker::new(clock.clone()));
    worker.push_action(
        "alpha",
        ScriptedAction::Fail {
            error: AgentError::RateLimited {
                reset_at: Some(now + chrono::Duration::minutes(5)),
                message: "Free usage limit reached".to_owned(),
                limits: None,
            },
            confirm_teardown: true,
            group_disappeared: true,
            open_session_id: Some("alpha-sess-1".to_owned()),
            reserve_turns: 2,
            advance_ms: 2500,
        },
    );
    worker.push_action("second", ScriptedAction::Review);

    let (scheduler, handle) = Scheduler::with_clock(
        wf.config,
        wf.digest,
        tracker,
        journal.clone(),
        worker.clone(),
        precheck,
        clock,
    );
    let sched_handle = tokio::spawn(scheduler.run());

    tokio::time::timeout(Duration::from_secs(10), worker.wait_for_launches(2))
        .await
        .unwrap();
    let final_rec = wait_for_state(
        &journal,
        &task.tracker_id,
        &task.id,
        JournalState::HumanReview,
    )
    .await;

    let launches = worker.launches();
    assert_eq!(launches.len(), 2);
    assert_eq!(launches[0].route.provider.as_str(), "alpha");
    assert_eq!(launches[0].attempt, Attempt::First);
    assert_eq!(launches[1].route.provider.as_str(), "second");
    assert_eq!(launches[1].attempt, Attempt::retry(1).unwrap());
    assert_eq!(
        launches[1].route.matched_rule,
        RouteMatchRule::OrderedFallback
    );
    assert_eq!(launches[1].generation, 2);

    // Task-wide allowances and counts MUST carry forward across the provider switch:
    // max_task_turns (10) + extra_turns_allowance (5) - task_turns_used (2 seeded + 2 used on alpha) = 11
    assert_eq!(launches[1].remaining_task_turns, 11);
    assert!(
        launches[1].remaining_task_timeout <= Duration::from_millis((300 + 120) * 1000 - 2500),
        "remaining_task_timeout must deduct prior active_execution_ms: {:?}",
        launches[1].remaining_task_timeout
    );
    assert_eq!(final_rec.failure_count, 1);
    assert_eq!(final_rec.task_turns_used, 4);
    assert!(final_rec.active_execution_ms >= 2500);
    assert_eq!(final_rec.extra_turns_allowance, 5);
    assert_eq!(final_rec.extra_seconds_allowance, 120);
    assert_eq!(final_rec.extra_tokens_allowance, 4000);
    assert_eq!(
        final_rec.pinned_route.as_ref().unwrap().provider.as_str(),
        "second"
    );
    assert!(final_rec.pending_fallback_transfer.is_none());

    let decision = journal
        .latest_fallback_decision(&task.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(decision.generation, Some(2));
    assert_eq!(decision.primary_provider.as_str(), "alpha");
    assert_eq!(decision.trigger_class, FailureClass::RateLimited);
    assert_eq!(
        decision.chosen_route.as_ref().unwrap().provider.as_str(),
        "second"
    );
    assert_eq!(decision.excluded_candidates.len(), 1);
    assert_eq!(decision.excluded_candidates[0].provider.as_str(), "beta");
    assert_eq!(
        decision.excluded_candidates[0].kind,
        RouteIneligibleKind::QuotaCooldown
    );

    handle.shutdown("done".to_owned()).await.unwrap();
    sched_handle.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn runtime_rate_limit_on_pinned_route_launches_zero_alternatives() {
    for policy in [
        "",
        "  fallback:\n    alternatives: [second]\n    on_failures: [authentication]\n",
    ] {
        let clock = anchored_clock_5b();
        let now = clock.now_utc();
        let journal = Journal::new(ProjectDb::open_in_memory_inline().unwrap()).unwrap();
        let task = task_5b("task-5b-pinned", "SYM-5B-2");
        let wf = workflow_5b(policy);
        let tracker = Arc::new(ScriptedTracker::new(vec![task.clone()]));
        let precheck = Arc::new(FlexiblePrecheck::new());
        let worker = Arc::new(ScriptedFallbackWorker::new(clock.clone()));
        worker.push_action(
            "alpha",
            ScriptedAction::Fail {
                error: AgentError::RateLimited {
                    reset_at: Some(now + chrono::Duration::minutes(5)),
                    message: "primary limited".to_owned(),
                    limits: None,
                },
                confirm_teardown: true,
                group_disappeared: true,
                open_session_id: None,
                reserve_turns: 0,
                advance_ms: 0,
            },
        );

        let (scheduler, handle) = Scheduler::with_clock(
            wf.config,
            wf.digest,
            tracker,
            journal.clone(),
            worker.clone(),
            precheck.clone(),
            clock,
        );
        let sched_handle = tokio::spawn(scheduler.run());

        wait_for_route_diagnostic(&handle, &task.id, RouteIneligibleKind::RateLimited).await;
        handle.trigger_tick().await.unwrap();

        let launches = worker.launches();
        assert_eq!(launches.len(), 1);
        assert_eq!(launches[0].route.provider.as_str(), "alpha");
        assert_eq!(precheck.calls(), vec!["alpha".parse().unwrap()]);
        assert!(
            journal
                .latest_fallback_decision(&task.id)
                .await
                .unwrap()
                .is_none()
        );
        let rec = journal
            .get_task(&task.tracker_id, &task.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            rec.pinned_route.as_ref().unwrap().provider.as_str(),
            "alpha"
        );
        assert!(rec.pending_fallback_transfer.is_none());

        handle.shutdown("done".to_owned()).await.unwrap();
        sched_handle.await.unwrap().unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn unconfirmed_teardown_never_transfers_and_fences_task() {
    let cases = [
        (
            "explicit_teardown_unconfirmed",
            AgentError::TeardownUnconfirmed {
                message: "child group survived SIGKILL".to_owned(),
            },
            true,
            true,
        ),
        (
            "missing_teardown_receipt_on_rate_limit",
            AgentError::RateLimited {
                reset_at: None,
                message: "rate limited without receipt".to_owned(),
                limits: None,
            },
            false,
            false,
        ),
        (
            "receipt_with_group_not_disappeared",
            AgentError::RateLimited {
                reset_at: None,
                message: "rate limited with live process group".to_owned(),
                limits: None,
            },
            true,
            false,
        ),
    ];

    for (label, error, confirm_teardown, group_disappeared) in cases {
        let clock = anchored_clock_5b();
        let journal = Journal::new(ProjectDb::open_in_memory_inline().unwrap()).unwrap();
        let task = task_5b(&format!("task-{label}"), "SYM-5B-3");
        let wf = workflow_5b(
            "  fallback:\n    alternatives: [second, first]\n    on_failures: [rate_limited, transient, authentication, unsupported, permanent]\n",
        );
        let tracker = Arc::new(ScriptedTracker::new(vec![task.clone()]));
        let precheck = Arc::new(FlexiblePrecheck::new());
        let worker = Arc::new(ScriptedFallbackWorker::new(clock.clone()));
        worker.push_action(
            "alpha",
            ScriptedAction::Fail {
                error,
                confirm_teardown,
                group_disappeared,
                open_session_id: None,
                reserve_turns: 0,
                advance_ms: 0,
            },
        );

        let (scheduler, handle) = Scheduler::with_clock(
            wf.config,
            wf.digest,
            tracker,
            journal.clone(),
            worker.clone(),
            precheck,
            clock,
        );
        let sched_handle = tokio::spawn(scheduler.run());

        let rec = wait_for_state(&journal, &task.tracker_id, &task.id, JournalState::Blocked).await;
        handle.trigger_tick().await.unwrap();

        assert!(rec.fenced, "{label}: task must be fenced");
        assert!(rec.pending_fallback_transfer.is_none(), "{label}");
        assert_eq!(
            worker.launches().len(),
            1,
            "{label}: zero alternatives may launch"
        );
        assert_eq!(worker.launches()[0].route.provider.as_str(), "alpha");
        assert!(
            journal
                .latest_fallback_decision(&task.id)
                .await
                .unwrap()
                .is_none(),
            "{label}: no fallback decision should be recorded when teardown is unconfirmed"
        );

        handle.shutdown("done".to_owned()).await.unwrap();
        sched_handle.await.unwrap().unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn shared_quota_cooldown_excludes_sibling_without_affecting_independent_groups() {
    let clock = anchored_clock_5b();
    let now = clock.now_utc();
    let journal = Journal::new(ProjectDb::open_in_memory_inline().unwrap()).unwrap();

    let primary_task = task_5b("task-shared-1", "SYM-5B-4A");
    let mut sibling_task = task_5b("task-shared-2", "SYM-5B-4B");
    sibling_task.category = Some("shared-sibling".parse().unwrap());
    let mut independent_task = task_5b("task-indep-3", "SYM-5B-4C");
    independent_task.category = Some("independent".parse().unwrap());

    let wf = workflow_5b(
        "  fallback:\n    alternatives: [beta, gamma]\n    on_failures: [rate_limited]\n  category_fallbacks:\n    shared-sibling: {}\n    independent: {}\n",
    );

    // Start with only primary_task so alpha hits runtime rate limit first and sets shared cooldown.
    let tracker = Arc::new(ScriptedTracker::new(vec![primary_task.clone()]));
    let precheck = Arc::new(FlexiblePrecheck::new());
    let worker = Arc::new(ScriptedFallbackWorker::new(clock.clone()));
    worker.push_action(
        "alpha",
        ScriptedAction::Fail {
            error: AgentError::RateLimited {
                reset_at: Some(now + chrono::Duration::minutes(5)),
                message: "shared pool exhausted".to_owned(),
                limits: None,
            },
            confirm_teardown: true,
            group_disappeared: true,
            open_session_id: None,
            reserve_turns: 0,
            advance_ms: 0,
        },
    );
    worker.push_action("gamma", ScriptedAction::Review);
    worker.push_action("gamma", ScriptedAction::Review);

    let (scheduler, handle) = Scheduler::with_clock(
        wf.config,
        wf.digest,
        tracker.clone(),
        journal.clone(),
        worker.clone(),
        precheck.clone(),
        clock,
    );
    let sched_handle = tokio::spawn(scheduler.run());

    wait_for_state(
        &journal,
        &primary_task.tracker_id,
        &primary_task.id,
        JournalState::HumanReview,
    )
    .await;

    // Now expose both the shared-sibling task (beta) and the independent-group task (gamma).
    {
        let mut guard = tracker.state.lock().unwrap();
        guard
            .tasks
            .insert(sibling_task.id.clone(), sibling_task.clone());
        guard
            .tasks
            .insert(independent_task.id.clone(), independent_task.clone());
    }
    handle.trigger_tick().await.unwrap();

    wait_for_state(
        &journal,
        &independent_task.tracker_id,
        &independent_task.id,
        JournalState::HumanReview,
    )
    .await;
    let sibling_diag = wait_for_route_diagnostic(
        &handle,
        &sibling_task.id,
        RouteIneligibleKind::QuotaCooldown,
    )
    .await;
    assert!(
        sibling_diag
            .reason
            .as_deref()
            .unwrap_or("")
            .contains("shared"),
        "{sibling_diag:?}"
    );

    let launches = worker.launches();
    assert_eq!(launches.len(), 3);
    assert_eq!(launches[0].task_id, primary_task.id);
    assert_eq!(launches[0].route.provider.as_str(), "alpha");
    assert_eq!(launches[1].task_id, primary_task.id);
    assert_eq!(launches[1].route.provider.as_str(), "gamma");
    assert_eq!(launches[2].task_id, independent_task.id);
    assert_eq!(launches[2].route.provider.as_str(), "gamma");

    // Sibling `beta` in shared quota_group was never launched or prechecked.
    assert!(!launches.iter().any(|l| l.route.provider.as_str() == "beta"));
    assert!(!precheck.calls().iter().any(|p| p.as_str() == "beta"));

    handle.shutdown("done".to_owned()).await.unwrap();
    sched_handle.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn restart_between_teardown_failure_and_next_dispatch_resumes_onto_alternative_once() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("phase5b-restart.db");
    let task = task_5b("task-5b-restart", "SYM-5B-5");
    let wf = workflow_5b(
        "  fallback:\n    alternatives: [beta, second, first]\n    on_failures: [rate_limited]\n",
    );

    // Run 1: alpha fails with confirmed teardown; alternative precheck hangs so shutdown occurs
    // strictly between the teardown-confirmed failure and the next dispatch.
    let clock1 = anchored_clock_5b();
    let now = clock1.now_utc();
    let journal1 = Journal::new(ProjectDb::open_inline(&db_path).unwrap()).unwrap();
    let tracker1 = Arc::new(ScriptedTracker::new(vec![task.clone()]));
    let precheck1 = Arc::new(FlexiblePrecheck::new());
    precheck1.hang_provider("second");
    let worker1 = Arc::new(ScriptedFallbackWorker::new(clock1.clone()));
    worker1.push_action(
        "alpha",
        ScriptedAction::Fail {
            error: AgentError::RateLimited {
                reset_at: Some(now + chrono::Duration::minutes(5)),
                message: "primary limited before restart".to_owned(),
                limits: None,
            },
            confirm_teardown: true,
            group_disappeared: true,
            open_session_id: Some("alpha-sess-pre-restart".to_owned()),
            reserve_turns: 1,
            advance_ms: 0,
        },
    );

    let (sched1, handle1) = Scheduler::with_clock(
        wf.config.clone(),
        wf.digest.clone(),
        tracker1,
        journal1.clone(),
        worker1.clone(),
        precheck1.clone(),
        clock1,
    );
    let join1 = tokio::spawn(sched1.run());
    tokio::time::timeout(Duration::from_secs(5), precheck1.hang_entered.notified())
        .await
        .unwrap();
    handle1
        .shutdown("simulated restart".to_owned())
        .await
        .unwrap();
    join1.await.unwrap().unwrap();

    assert_eq!(worker1.launches().len(), 1);
    assert_eq!(worker1.launches()[0].route.provider.as_str(), "alpha");
    let persisted = journal1
        .get_task(&task.tracker_id, &task.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(persisted.state, JournalState::Queued);
    assert!(persisted.pending_fallback_transfer.is_some());
    drop(journal1);

    // Run 2: reopen the same SQLite DB; scheduler must dispatch directly onto `second` once
    // without re-launching `alpha` or duplicating `second`.
    let clock2 = anchored_clock_5b();
    let journal2 = Journal::new(ProjectDb::open_inline(&db_path).unwrap()).unwrap();
    let tracker2 = Arc::new(ScriptedTracker::new(vec![task.clone()]));
    let precheck2 = Arc::new(FlexiblePrecheck::new());
    let worker2 = Arc::new(ScriptedFallbackWorker::new(clock2.clone()));
    worker2.push_action("second", ScriptedAction::Review);

    let (sched2, handle2) = Scheduler::with_clock(
        wf.config,
        wf.digest,
        tracker2,
        journal2.clone(),
        worker2.clone(),
        precheck2,
        clock2,
    );
    let join2 = tokio::spawn(sched2.run());

    let final_rec = wait_for_state(
        &journal2,
        &task.tracker_id,
        &task.id,
        JournalState::HumanReview,
    )
    .await;
    handle2.trigger_tick().await.unwrap();

    let launches2 = worker2.launches();
    assert_eq!(launches2.len(), 1, "alternative must launch exactly once");
    assert_eq!(launches2[0].route.provider.as_str(), "second");
    assert_eq!(launches2[0].generation, 2);
    assert_eq!(final_rec.task_turns_used, 1);
    assert_eq!(
        final_rec.pinned_route.as_ref().unwrap().provider.as_str(),
        "second"
    );

    handle2.shutdown("done".to_owned()).await.unwrap();
    join2.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn exhausted_runtime_fallback_stops_dispatch_and_deduplicates_decisions_across_ticks() {
    let clock = anchored_clock_5b();
    let now = clock.now_utc();
    let journal = Journal::new(ProjectDb::open_in_memory_inline().unwrap()).unwrap();
    let task = task_5b("task-5b-exhausted", "SYM-5B-6");
    let wf = workflow_5b(
        "  fallback:\n    alternatives: [beta, denied, unsupported, first]\n    on_failures: [rate_limited]\n",
    );
    let tracker = Arc::new(ScriptedTracker::new(vec![task.clone()]));
    let precheck = Arc::new(FlexiblePrecheck::with_unsupported());
    // `first` returns rate_limited with changing reset timestamps across rechecks!
    precheck.push_outcome(
        "first",
        RouteCheckOutcome::Ineligible {
            kind: RouteIneligibleKind::RateLimited,
            reason: "first rate limited window 1".to_owned(),
            rate_limit_reset_at: Some(now + chrono::Duration::seconds(30)),
            suspend_provider: false,
            limits: None,
        },
    );
    precheck.push_outcome(
        "first",
        RouteCheckOutcome::Ineligible {
            kind: RouteIneligibleKind::RateLimited,
            reason: "first rate limited window 2".to_owned(),
            rate_limit_reset_at: Some(now + chrono::Duration::seconds(90)),
            suspend_provider: false,
            limits: None,
        },
    );
    precheck.push_outcome(
        "first",
        RouteCheckOutcome::Ineligible {
            kind: RouteIneligibleKind::RateLimited,
            reason: "first rate limited window 3".to_owned(),
            rate_limit_reset_at: Some(now + chrono::Duration::seconds(180)),
            suspend_provider: false,
            limits: None,
        },
    );

    let worker = Arc::new(ScriptedFallbackWorker::new(clock.clone()));
    worker.push_action(
        "alpha",
        ScriptedAction::Fail {
            error: AgentError::RateLimited {
                reset_at: Some(now + chrono::Duration::minutes(10)),
                message: "primary exhausted".to_owned(),
                limits: None,
            },
            confirm_teardown: true,
            group_disappeared: true,
            open_session_id: None,
            reserve_turns: 0,
            advance_ms: 0,
        },
    );

    let (scheduler, handle) = Scheduler::with_clock(
        wf.config,
        wf.digest,
        tracker,
        journal.clone(),
        worker.clone(),
        precheck,
        clock,
    );
    let sched_handle = tokio::spawn(scheduler.run());

    let diag =
        wait_for_route_diagnostic(&handle, &task.id, RouteIneligibleKind::FallbackExhausted).await;
    let stop_reason = diag.reason.as_deref().unwrap_or("");
    assert!(stop_reason.contains("fallback exhausted"), "{stop_reason}");

    // Advance across multiple cooldown refresh ticks so `first` gets new reset timestamps.
    for _ in 0..4 {
        tokio::time::sleep(Duration::from_secs(35)).await;
        handle.trigger_tick().await.unwrap();
    }

    assert_eq!(
        worker.launches().len(),
        1,
        "no alternative may launch once fallback list is exhausted"
    );
    let decisions = journal
        .list_fallback_decisions_for_task(&task.id)
        .await
        .unwrap();
    assert_eq!(
        decisions.len(),
        1,
        "repeated exhaustion rechecks with changing reset timestamps must not grow journal_fallback_decisions: {decisions:?}"
    );
    assert!(decisions[0].exhausted);
    assert!(decisions[0].stop_reason.is_some());

    handle.shutdown("done".to_owned()).await.unwrap();
    sched_handle.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn handoff_isolation_starts_fresh_session_with_bounded_redacted_feedback() {
    let clock = anchored_clock_5b();
    let now = clock.now_utc();
    let journal = Journal::new(ProjectDb::open_in_memory_inline().unwrap()).unwrap();
    let task = task_5b("task-5b-handoff", "SYM-5B-7");
    let wf =
        workflow_5b("  fallback:\n    alternatives: [second]\n    on_failures: [rate_limited]\n");
    let tracker = Arc::new(ScriptedTracker::new(vec![task.clone()]));
    let precheck = Arc::new(FlexiblePrecheck::new());
    let worker = Arc::new(ScriptedFallbackWorker::new(clock.clone()));

    let long_noise = "x".repeat(2000);
    let leaky_error = format!(
        "rate limited: Authorization: Bearer secret_tok_999999 OPENAI_API_KEY=sk-proj-secretvalue12345 {long_noise}"
    );
    worker.push_action(
        "alpha",
        ScriptedAction::Fail {
            error: AgentError::RateLimited {
                reset_at: Some(now + chrono::Duration::minutes(5)),
                message: leaky_error,
                limits: None,
            },
            confirm_teardown: true,
            group_disappeared: true,
            open_session_id: Some("alpha-private-session-42".to_owned()),
            reserve_turns: 1,
            advance_ms: 0,
        },
    );
    worker.push_action("second", ScriptedAction::Review);

    let (scheduler, handle) = Scheduler::with_clock(
        wf.config,
        wf.digest,
        tracker,
        journal.clone(),
        worker.clone(),
        precheck,
        clock,
    );
    let sched_handle = tokio::spawn(scheduler.run());

    wait_for_state(
        &journal,
        &task.tracker_id,
        &task.id,
        JournalState::HumanReview,
    )
    .await;

    let launches = worker.launches();
    assert_eq!(launches.len(), 2);
    assert!(launches[0].fallback_handoff.is_none());

    let handoff = launches[1]
        .fallback_handoff
        .as_ref()
        .expect("fallback launch must carry structured handoff");
    assert_eq!(handoff.prior_provider.as_str(), "alpha");
    assert_eq!(handoff.trigger_class, FailureClass::RateLimited);
    assert_eq!(handoff.prior_attempts, 1);
    assert_eq!(handoff.prior_generation, 1);
    assert!(!handoff.reason.contains("secret_tok_999999"));
    assert!(!handoff.reason.contains("sk-proj-secretvalue12345"));
    assert!(handoff.reason.contains("[REDACTED]"));

    let feedback = launches[1]
        .controller_feedback
        .as_deref()
        .expect("fallback launch must include bounded handoff feedback");
    assert!(feedback.len() <= MAX_HANDOFF_SUMMARY_BYTES);
    assert!(feedback.contains("alpha"));
    assert!(feedback.contains("rate_limited"));
    assert!(feedback.contains("[REDACTED]"));
    assert!(!feedback.contains("secret_tok_999999"));
    assert!(!feedback.contains("sk-proj-secretvalue12345"));
    assert!(!feedback.contains("alpha-private-session-42"));

    // Verify generation 2 started with a fresh session (no prior provider session/thread ID).
    let gens = journal
        .list_generations(&task.tracker_id, &task.id)
        .await
        .unwrap();
    assert_eq!(gens.len(), 2);
    assert_eq!(
        gens[0].session_id.as_deref(),
        Some("alpha-private-session-42")
    );
    assert_eq!(gens[1].session_id, None);
    assert_eq!(gens[1].thread_id, None);

    handle.shutdown("done".to_owned()).await.unwrap();
    sched_handle.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn chained_transient_fallback_excludes_previously_failed_alternatives() {
    let clock = anchored_clock_5b();
    let journal = Journal::new(ProjectDb::open_in_memory_inline().unwrap()).unwrap();
    let task = task_5b("task-5b-chain", "SYM-5B-8");
    let wf = workflow_5b(
        "  fallback:\n    alternatives: [first, second]\n    on_failures: [transient]\n",
    );
    let tracker = Arc::new(ScriptedTracker::new(vec![task.clone()]));
    let precheck = Arc::new(FlexiblePrecheck::new());
    let worker = Arc::new(ScriptedFallbackWorker::new(clock.clone()));
    worker.push_action(
        "alpha",
        ScriptedAction::Fail {
            error: AgentError::Transient {
                message: "alpha overloaded".to_owned(),
            },
            confirm_teardown: true,
            group_disappeared: true,
            open_session_id: None,
            reserve_turns: 1,
            advance_ms: 0,
        },
    );
    worker.push_action(
        "first",
        ScriptedAction::Fail {
            error: AgentError::Transient {
                message: "first connection reset".to_owned(),
            },
            confirm_teardown: true,
            group_disappeared: true,
            open_session_id: None,
            reserve_turns: 1,
            advance_ms: 0,
        },
    );
    worker.push_action("second", ScriptedAction::Review);

    let (scheduler, handle) = Scheduler::with_clock(
        wf.config,
        wf.digest,
        tracker,
        journal.clone(),
        worker.clone(),
        precheck,
        clock,
    );
    let sched_handle = tokio::spawn(scheduler.run());

    let final_rec = wait_for_state(
        &journal,
        &task.tracker_id,
        &task.id,
        JournalState::HumanReview,
    )
    .await;

    let launches = worker.launches();
    assert_eq!(
        launches
            .iter()
            .map(|l| l.route.provider.as_str())
            .collect::<Vec<_>>(),
        ["alpha", "first", "second"]
    );
    assert_eq!(final_rec.failure_count, 2);
    assert_eq!(final_rec.task_turns_used, 2);

    handle.shutdown("done".to_owned()).await.unwrap();
    sched_handle.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn sqlite_upgrades_v5_to_v6_idempotently() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("phase5b-v5.db");
    let db = ProjectDb::open_inline(&path).unwrap();
    let journal = Journal::new(db.clone()).unwrap();
    db.interact_blocking(|conn| -> Result<(), JournalError> {
        conn.execute_batch(
            "DROP TABLE journal_fallback_transfers;
             UPDATE schema_versions SET version = 5 WHERE component = 'journal';",
        )?;
        Ok(())
    })
    .unwrap();
    drop(journal);
    drop(db);

    let journal = Journal::new(ProjectDb::open_inline(&path).unwrap()).unwrap();
    // Re-running migration after downgrading schema_versions without dropping table is idempotent.
    journal
        .db()
        .interact_blocking(|conn| -> Result<(), JournalError> {
            conn.execute(
                "UPDATE schema_versions SET version = 5 WHERE component = 'journal'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let _journal2 = Journal::new(ProjectDb::open_inline(&path).unwrap()).unwrap();
}
