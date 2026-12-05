use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Duration as ChronoDuration, TimeZone, Utc};
use symphony_core::{
    AgentError, BoxFuture, ClaimRequest, Clock, Dispatchability, ExecutionMode, Journal,
    JournalError, JournalState, ProgressEvent, ProjectDb, ProviderConfig, ProviderHealth,
    ProviderId, ProviderLimitSnapshot, ProviderLimitWindow, QuotaCooldown, QuotaGroupId,
    ResolvedRoute, RouteCheckOutcome, RouteMatchRule, RoutePrecheck, Scheduler, TaskId,
    TeardownReceipt, TokioAnchoredClock, TrackerId, TrackerState, TurnOutcome, UsageCoverageKind,
    UsageSnapshot, UsageStage, WorkerCommand, WorkerEvent, WorkerEventEnvelope, WorkerLaunch,
    WorkerSpawner, Workflow, WorkflowConfig, WorkflowDigest,
};
use tempfile::tempdir;
use tokio::sync::{Notify, mpsc};

use super::{ScriptedTracker, make_task};

fn t0() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 4, 15, 0, 0).unwrap()
}

fn workflow_5c(extra_agent: &str) -> Workflow {
    let md = format!(
        r#"---
tracker:
  kind: local
workspace:
  root: /tmp/symphony-phase5c
  base_ref: refs/heads/main
polling:
  interval_seconds: 1
agent:
  max_concurrent_agents: 2
  max_turns: 4
  max_task_turns: 8
  max_failure_retries: 3
  retry_base_backoff_seconds: 5
  retry_max_backoff_seconds: 60
  inactivity_timeout_seconds: 30
  task_timeout_seconds: 600
{extra_agent}providers:
  alpha:
    command: ["/usr/bin/true"]
    account_class: subscription
    model: alpha-1
    profile: symphony-worktree
    approval_policy: on-request
    authorized: true
    quota_group: pool-a
  beta:
    command: ["/usr/bin/true"]
    account_class: oauth
    model: beta-1
    profile: symphony-worktree
    approval_policy: on-request
    authorized: true
    quota_group: pool-b
routing:
  default_provider: alpha
  fallback:
    alternatives: [beta]
    on_failures: [rate_limited, transient]
verification:
  commands:
    - ["/usr/bin/true"]
---
Work on {{{{ issue.title }}}}.
"#
    );
    Workflow::parse_str(&md).expect("valid Phase 5C workflow")
}

struct LimitsPrecheck {
    outcomes: Mutex<HashMap<String, RouteCheckOutcome>>,
}

impl LimitsPrecheck {
    fn new() -> Self {
        Self {
            outcomes: Mutex::new(HashMap::new()),
        }
    }

    fn set(&self, provider: &str, outcome: RouteCheckOutcome) {
        self.outcomes
            .lock()
            .unwrap()
            .insert(provider.to_owned(), outcome);
    }
}

impl RoutePrecheck for LimitsPrecheck {
    fn check_route<'a>(
        &'a self,
        _workflow: &'a WorkflowConfig,
        provider: &'a ProviderId,
        _config: &'a ProviderConfig,
        _mode: ExecutionMode,
    ) -> BoxFuture<'a, RouteCheckOutcome> {
        let outcome = self
            .outcomes
            .lock()
            .unwrap()
            .get(provider.as_str())
            .cloned()
            .unwrap_or(RouteCheckOutcome::Eligible {
                execution: None,
                limits: None,
            });
        Box::pin(async move { outcome })
    }
}

enum ScriptStep {
    UsageAndRateLimit {
        thread_id: String,
        snapshots: Vec<UsageSnapshot>,
        reset_at: DateTime<Utc>,
        limits: ProviderLimitSnapshot,
    },
    AdvisoryLimitsAndUnknownUsageComplete {
        thread_id: String,
        limits: ProviderLimitSnapshot,
    },
}

struct AccountingWorker {
    clock: Arc<TokioAnchoredClock>,
    steps: Mutex<HashMap<String, VecDeque<ScriptStep>>>,
    done_notify: Notify,
}

impl AccountingWorker {
    fn new(clock: Arc<TokioAnchoredClock>) -> Self {
        Self {
            clock,
            steps: Mutex::new(HashMap::new()),
            done_notify: Notify::new(),
        }
    }

    fn push(&self, provider: &str, step: ScriptStep) {
        self.steps
            .lock()
            .unwrap()
            .entry(provider.to_owned())
            .or_default()
            .push_back(step);
    }
}

impl WorkerSpawner for AccountingWorker {
    fn spawn<'a>(
        &'a self,
        launch: WorkerLaunch,
        _cmd_rx: mpsc::Receiver<WorkerCommand>,
        event_tx: mpsc::Sender<WorkerEventEnvelope>,
        _progress_tx: mpsc::Sender<ProgressEvent>,
    ) -> BoxFuture<'a, Result<(), AgentError>> {
        let step = self
            .steps
            .lock()
            .unwrap()
            .get_mut(launch.resolved_route.provider.as_str())
            .and_then(VecDeque::pop_front);
        let now = self.clock.now_utc();
        Box::pin(async move {
            let Some(step) = step else {
                return Ok(());
            };
            tokio::spawn(async move {
                let send = |event: WorkerEvent| {
                    let tx = event_tx.clone();
                    let tracker_id = launch.tracker_id.clone();
                    let task_id = launch.task_id.clone();
                    let generation = launch.generation;
                    async move {
                        let _ = tx
                            .send(WorkerEventEnvelope {
                                tracker_id,
                                task_id,
                                generation,
                                event,
                            })
                            .await;
                    }
                };
                send(WorkerEvent::Prepared {
                    base_commit: Some("deadbeef".to_owned()),
                    worktree_path: Some(std::path::PathBuf::from("/tmp/wt")),
                    worktree_identity: None,
                })
                .await;
                match step {
                    ScriptStep::UsageAndRateLimit {
                        thread_id,
                        snapshots,
                        reset_at,
                        limits,
                    } => {
                        for snapshot in snapshots {
                            send(WorkerEvent::UsageUpdated {
                                thread_id: thread_id.clone(),
                                snapshot,
                            })
                            .await;
                        }
                        let receipt = TeardownReceipt {
                            task_id: launch.task_id.clone(),
                            generation: launch.generation,
                            worktree_path: std::path::PathBuf::from("/tmp/wt"),
                            confirmed_at: now,
                            exit_status: Some(1),
                            signal: None,
                            group_disappeared: true,
                            receipt_path: std::path::PathBuf::from("/tmp/receipt.json"),
                            receipt_sha256: None,
                        };
                        send(WorkerEvent::Failed {
                            error: AgentError::RateLimited {
                                reset_at: Some(reset_at),
                                message: "alpha rate limited".to_owned(),
                                limits: Some(Box::new(limits)),
                            },
                            teardown_receipt: Some(receipt),
                        })
                        .await;
                    }
                    ScriptStep::AdvisoryLimitsAndUnknownUsageComplete { thread_id, limits } => {
                        send(WorkerEvent::RateLimitUpdated {
                            reset_at: None,
                            detail: "beta advisory usage window".to_owned(),
                            active: false,
                            limits: Some(limits),
                        })
                        .await;
                        send(WorkerEvent::UsageUpdated {
                            thread_id: thread_id.clone(),
                            snapshot: UsageSnapshot::unknown(),
                        })
                        .await;
                        send(WorkerEvent::TurnCompleted {
                            turn_id: "turn-1".to_owned(),
                            outcome: TurnOutcome::Completed {
                                final_result: symphony_core::FinalResult {
                                    status: symphony_core::FinalResultStatus::ReadyForReview,
                                    summary: "completed on beta".to_owned(),
                                },
                            },
                        })
                        .await;
                        send(WorkerEvent::ReadyForVerification {
                            summary: "completed on beta".to_owned(),
                            teardown_receipt: None,
                        })
                        .await;
                        send(WorkerEvent::VerificationPassed {
                            worktree_content_digest: "abc123".to_owned(),
                            evidence_path: Some(std::path::PathBuf::from("/tmp/evidence.json")),
                            summary: "verified".to_owned(),
                        })
                        .await;
                    }
                }
            });
            self.done_notify.notify_waiters();
            Ok(())
        })
    }
}

#[tokio::test]
async fn sqlite_upgrades_v6_to_v7_idempotently_and_backfills_unknown_usage() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("v6-to-v7.db");
    let now = t0();
    let tracker_id = TrackerId::new("local").unwrap();
    let task_id = TaskId::new("task-v6").unwrap();

    let db = ProjectDb::open_inline(&path).unwrap();
    let journal = Journal::new(db.clone()).unwrap();
    journal
        .claim_task_atomic(
            ClaimRequest {
                tracker_id: tracker_id.clone(),
                task_id: task_id.clone(),
                expected_tracker_revision: 1,
                expected_retry_generation: None,
                required_labels: Vec::new(),
                workflow_digest: WorkflowDigest::from_bytes(b"v6"),
                max_task_turns: 8,
                task_timeout_seconds: 600,
                resolved_route: None,
                now,
            },
            None,
        )
        .await
        .unwrap();
    db.interact_blocking(|conn| -> Result<(), JournalError> {
        conn.execute_batch(
            "DROP TABLE journal_thread_usage;
             CREATE TABLE journal_thread_usage (
                 tracker_id TEXT NOT NULL,
                 task_id TEXT NOT NULL,
                 thread_id TEXT NOT NULL,
                 high_water_input_tokens INTEGER NOT NULL DEFAULT 0,
                 high_water_output_tokens INTEGER NOT NULL DEFAULT 0,
                 high_water_total_tokens INTEGER NOT NULL DEFAULT 0,
                 last_reported_total_tokens INTEGER,
                 reset_anomaly_detected INTEGER NOT NULL DEFAULT 0,
                 updated_at TEXT NOT NULL,
                 PRIMARY KEY (tracker_id, task_id, thread_id)
             );
             INSERT INTO journal_thread_usage (
                 tracker_id, task_id, thread_id,
                 high_water_input_tokens, high_water_output_tokens, high_water_total_tokens,
                 last_reported_total_tokens, reset_anomaly_detected, updated_at
             ) VALUES
                 ('local', 'task-v6', 'th-known', 40, 60, 100, 100, 0, '2026-12-04T15:00:00Z'),
                 ('local', 'task-v6', 'th-unknown', 0, 0, 0, NULL, 0, '2026-12-04T15:00:00Z');
             DROP TABLE journal_provider_state;
             CREATE TABLE journal_provider_state (
                 provider TEXT PRIMARY KEY,
                 status TEXT NOT NULL,
                 reason TEXT,
                 rate_limit_reset_at TEXT,
                 updated_at TEXT NOT NULL
             );
             INSERT INTO journal_provider_state (provider, status, reason, rate_limit_reset_at, updated_at)
             VALUES ('alpha', 'ok', NULL, NULL, '2026-12-04T15:00:00Z');
             UPDATE schema_versions SET version = 6 WHERE component = 'journal';",
        )?;
        Ok(())
    })
    .unwrap();
    drop(journal);
    drop(db);

    // Upgrade V6 -> V7.
    let db = ProjectDb::open_inline(&path).unwrap();
    let journal = Journal::new(db.clone()).unwrap();
    let unknown_flag: i64 = db
        .interact_blocking(|conn| -> Result<i64, JournalError> {
            Ok(conn.query_row(
                "SELECT has_unknown_usage FROM journal_thread_usage WHERE thread_id = 'th-unknown'",
                [],
                |row| row.get(0),
            )?)
        })
        .unwrap();
    assert_eq!(
        unknown_flag, 1,
        "legacy NULL total row must backfill has_unknown_usage=1"
    );

    let known_flag: i64 = db
        .interact_blocking(|conn| -> Result<i64, JournalError> {
            Ok(conn.query_row(
                "SELECT has_unknown_usage FROM journal_thread_usage WHERE thread_id = 'th-known'",
                [],
                |row| row.get(0),
            )?)
        })
        .unwrap();
    assert_eq!(known_flag, 0);

    // Re-running migration after resetting schema_versions to 6 is idempotent.
    db.interact_blocking(|conn| -> Result<(), JournalError> {
        conn.execute(
            "UPDATE schema_versions SET version = 6 WHERE component = 'journal'",
            [],
        )?;
        Ok(())
    })
    .unwrap();
    drop(journal);
    drop(db);

    let journal2 = Journal::new(ProjectDb::open_inline(&path).unwrap()).unwrap();
    let status = journal2
        .get_provider_status("alpha")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status.health, ProviderHealth::Ok);
    assert!(status.limits.is_none());
}

#[tokio::test(start_paused = true)]
async fn usage_aggregates_per_task_provider_and_quota_group_across_fallback_and_restart_replay() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("phase5c-fallback-usage.db");
    let clock = Arc::new(TokioAnchoredClock::new(t0()));
    let now = clock.now_utc();
    let task = make_task(
        "scripted",
        "task-5c-1",
        "SYM-5C-1",
        Some(1),
        None,
        &[],
        vec![],
        Dispatchability::Eligible,
        TrackerState::Open,
    );
    let tracker_id = task.tracker_id.clone();
    let task_id = task.id.clone();

    let wf = workflow_5c("  advisory_token_budget: 50000\n");
    let db = ProjectDb::open_inline(&path).unwrap();
    let journal = Journal::new(db).unwrap();
    let tracker = Arc::new(ScriptedTracker::new(vec![task.clone()]));

    let alpha_limits = ProviderLimitSnapshot {
        windows: vec![ProviderLimitWindow {
            name: "primary".to_owned(),
            used_percent: Some(100.0),
            window_duration_mins: Some(300),
            resets_at: Some(now + ChronoDuration::minutes(15)),
            status: Some("reached".to_owned()),
        }],
        plan_type: Some("pro".to_owned()),
        advisory: true,
        source: "codex/account/rateLimits/read".to_owned(),
        observed_at: now,
    };
    let beta_discovery_limits = ProviderLimitSnapshot {
        windows: vec![ProviderLimitWindow {
            name: "five_hour".to_owned(),
            used_percent: Some(35.0),
            window_duration_mins: Some(300),
            resets_at: Some(now + ChronoDuration::hours(2)),
            status: Some("allowed".to_owned()),
        }],
        plan_type: None,
        advisory: true,
        source: "antigravity/agy-usage".to_owned(),
        observed_at: now,
    };
    let beta_mid_session_limits = ProviderLimitSnapshot {
        windows: vec![ProviderLimitWindow {
            name: "five_hour".to_owned(),
            used_percent: Some(42.5),
            window_duration_mins: Some(300),
            resets_at: Some(now + ChronoDuration::hours(2)),
            status: Some("allowed_warning".to_owned()),
        }],
        plan_type: None,
        advisory: true,
        source: "claude-code/rate_limit_event".to_owned(),
        observed_at: now,
    };

    let precheck = Arc::new(LimitsPrecheck::new());
    precheck.set(
        "beta",
        RouteCheckOutcome::Eligible {
            execution: None,
            limits: Some(beta_discovery_limits),
        },
    );

    let worker = Arc::new(AccountingWorker::new(clock.clone()));
    worker.push(
        "alpha",
        ScriptStep::UsageAndRateLimit {
            thread_id: "thread-alpha-1".to_owned(),
            snapshots: vec![
                UsageSnapshot {
                    input_tokens: Some(60),
                    output_tokens: Some(40),
                    total_tokens: Some(100),
                },
                UsageSnapshot {
                    input_tokens: Some(150),
                    output_tokens: Some(100),
                    total_tokens: Some(250),
                },
            ],
            reset_at: now + ChronoDuration::minutes(15),
            limits: alpha_limits.clone(),
        },
    );
    worker.push(
        "beta",
        ScriptStep::AdvisoryLimitsAndUnknownUsageComplete {
            thread_id: "thread-beta-1".to_owned(),
            limits: beta_mid_session_limits.clone(),
        },
    );

    let (scheduler, handle) = Scheduler::with_clock(
        wf.config,
        wf.digest,
        tracker,
        journal.clone(),
        worker,
        precheck,
        clock.clone(),
    );
    let sched_task = tokio::spawn(scheduler.run());

    for _ in 0..20 {
        handle.trigger_tick().await.unwrap();
        tokio::task::yield_now().await;
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        if let Some(rec) = journal.get_task(&tracker_id, &task_id).await.unwrap()
            && rec.state == JournalState::HumanReview
        {
            break;
        }
    }

    let rec = journal
        .get_task(&tracker_id, &task_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rec.state, JournalState::HumanReview);
    assert_eq!(rec.usage.known_input_tokens, 150);
    assert_eq!(rec.usage.known_output_tokens, 100);
    assert_eq!(rec.usage.known_total_tokens, 250);
    assert!(rec.usage.has_unknown_usage);
    assert_eq!(rec.usage.coverage_kind(), UsageCoverageKind::Partial);

    // Phase 6H: the alternate route after handoff is attributed to the fallback stage.
    let stages = journal
        .task_stage_usage(&tracker_id, &task_id)
        .await
        .unwrap();
    assert_eq!(stages.len(), 2);
    assert_eq!(stages[0].stage, UsageStage::Initial);
    assert_eq!(stages[0].usage.known_total_tokens, 250);
    assert_eq!(stages[0].by_provider[0].provider.as_str(), "alpha");
    assert_eq!(stages[1].stage, UsageStage::Fallback);
    assert_eq!(stages[1].usage.coverage_kind(), UsageCoverageKind::Unknown);
    assert_eq!(stages[1].by_provider[0].provider.as_str(), "beta");
    let gens = journal
        .list_generations(&tracker_id, &task_id)
        .await
        .unwrap();
    assert_eq!(gens.last().unwrap().stage, Some(UsageStage::Fallback));

    let report = journal.usage_report(&tracker_id, now).await.unwrap();
    assert_eq!(report.stages.len(), 2);
    assert_eq!(report.stages[1].stage, UsageStage::Fallback);
    assert!(report.stages[1].usage.has_unknown_usage);
    assert_eq!(report.providers.len(), 2);
    let alpha_prov = report
        .providers
        .iter()
        .find(|p| p.provider.as_str() == "alpha")
        .unwrap();
    assert_eq!(alpha_prov.usage.known_total_tokens, 250);
    assert!(!alpha_prov.usage.has_unknown_usage);
    assert_eq!(alpha_prov.task_count, 1);
    assert_eq!(
        alpha_prov.quota_group.as_ref().map(QuotaGroupId::as_str),
        Some("pool-a")
    );

    let beta_prov = report
        .providers
        .iter()
        .find(|p| p.provider.as_str() == "beta")
        .unwrap();
    assert_eq!(beta_prov.usage.known_total_tokens, 0);
    assert!(beta_prov.usage.has_unknown_usage);
    assert_eq!(beta_prov.usage.coverage_kind(), UsageCoverageKind::Unknown);
    assert_eq!(beta_prov.task_count, 1);
    assert_eq!(
        beta_prov.quota_group.as_ref().map(QuotaGroupId::as_str),
        Some("pool-b")
    );

    let pool_a = report
        .quota_groups
        .iter()
        .find(|g| g.quota_group.as_str() == "pool-a")
        .unwrap();
    assert_eq!(pool_a.usage.known_total_tokens, 250);
    assert!(pool_a.active_cooldown.is_some());

    let pool_b = report
        .quota_groups
        .iter()
        .find(|g| g.quota_group.as_str() == "pool-b")
        .unwrap();
    assert_eq!(pool_b.usage.known_total_tokens, 0);
    assert!(pool_b.usage.has_unknown_usage);
    assert!(pool_b.active_cooldown.is_none());

    // Beta's advisory mid-session limits persisted without marking beta RateLimited.
    let beta_status = journal.get_provider_status("beta").await.unwrap().unwrap();
    assert_eq!(beta_status.health, ProviderHealth::Ok);
    assert_eq!(beta_status.limits, Some(beta_mid_session_limits));

    let alpha_status = journal.get_provider_status("alpha").await.unwrap().unwrap();
    assert_eq!(alpha_status.health, ProviderHealth::RateLimited);
    assert_eq!(alpha_status.limits, Some(alpha_limits));

    handle.shutdown("done".to_owned()).await.unwrap();
    sched_task.await.unwrap().unwrap();
    drop(journal);

    // Simulate restart and replay duplicate cumulative usage event -> zero double charge.
    let journal2 = Journal::new(ProjectDb::open_inline(&path).unwrap()).unwrap();
    let alpha_id = ProviderId::new("alpha").unwrap();
    let pool_a_id: QuotaGroupId = "pool-a".parse().unwrap();
    let replayed = journal2
        .record_routed_thread_usage(
            &tracker_id,
            &task_id,
            "thread-alpha-1",
            UsageSnapshot {
                input_tokens: Some(150),
                output_tokens: Some(100),
                total_tokens: Some(250),
            },
            Some((&alpha_id, Some(&pool_a_id))),
            now,
        )
        .await
        .unwrap();
    assert_eq!(replayed.known_total_tokens, 250);
    assert!(replayed.has_unknown_usage);

    let report2 = journal2.usage_report(&tracker_id, now).await.unwrap();
    let alpha_after = report2
        .providers
        .iter()
        .find(|p| p.provider.as_str() == "alpha")
        .unwrap();
    assert_eq!(alpha_after.usage.known_total_tokens, 250);

    // Verify fallback summary persists across restart.
    let summaries = journal2
        .fallback_summaries(&tracker_id, Some(&task_id))
        .await
        .unwrap();
    assert_eq!(summaries.len(), 1);
    assert_eq!(summaries[0].decision.primary_provider.as_str(), "alpha");
    assert_eq!(
        summaries[0]
            .decision
            .chosen_route
            .as_ref()
            .map(|r| r.provider.as_str()),
        Some("beta")
    );
}

#[tokio::test]
async fn unknown_usage_only_preserves_unknown_coverage_and_limits_roundtrip() {
    let db = ProjectDb::open_in_memory().unwrap();
    let journal = Journal::new(db).unwrap();
    let now = t0();
    let tracker_id = TrackerId::new("local").unwrap();
    let task_id = TaskId::new("task-unknown-only").unwrap();
    let provider = ProviderId::new("antigravity-acp").unwrap();
    let group: QuotaGroupId = "google-oauth".parse().unwrap();

    journal
        .claim_task_atomic(
            ClaimRequest {
                tracker_id: tracker_id.clone(),
                task_id: task_id.clone(),
                expected_tracker_revision: 1,
                expected_retry_generation: None,
                required_labels: Vec::new(),
                workflow_digest: WorkflowDigest::from_bytes(b"wf"),
                max_task_turns: 8,
                task_timeout_seconds: 600,
                resolved_route: Some(ResolvedRoute {
                    provider: provider.clone(),
                    matched_rule: RouteMatchRule::ProjectDefault,
                    model: None,
                    account_class: None,
                    effort: None,
                    profile: None,
                }),
                now,
            },
            None,
        )
        .await
        .unwrap();

    let cov = journal
        .record_routed_thread_usage(
            &tracker_id,
            &task_id,
            "acp-sess-1",
            UsageSnapshot::unknown(),
            Some((&provider, Some(&group))),
            now,
        )
        .await
        .unwrap();
    assert_eq!(cov.known_total_tokens, 0);
    assert!(cov.has_unknown_usage);
    assert_eq!(cov.coverage_kind(), UsageCoverageKind::Unknown);

    let per_task = journal
        .task_provider_usage(&tracker_id, &task_id)
        .await
        .unwrap();
    assert_eq!(per_task.len(), 1);
    assert_eq!(per_task[0].provider, provider);
    assert_eq!(per_task[0].usage.known_total_tokens, 0);
    assert!(per_task[0].usage.has_unknown_usage);
    assert_eq!(
        per_task[0].usage.coverage_kind(),
        UsageCoverageKind::Unknown
    );

    // Record a quota cooldown with no other usage and verify it appears in usage_report.
    let other_group: QuotaGroupId = "claude-sub".parse().unwrap();
    journal
        .set_quota_cooldown(QuotaCooldown {
            quota_group: other_group.clone(),
            source_provider: ProviderId::new("claude-code").unwrap(),
            reason: "rate limit".to_owned(),
            reset_at: Some(now + ChronoDuration::minutes(10)),
            updated_at: now,
        })
        .await
        .unwrap();

    let report = journal.usage_report(&tracker_id, now).await.unwrap();
    assert!(
        report
            .quota_groups
            .iter()
            .any(|g| g.quota_group == other_group && g.active_cooldown.is_some())
    );

    // Verify ProviderLimitSnapshot persistence and forced advisory=true.
    let mut snapshot = ProviderLimitSnapshot::new(
        "antigravity/agy-usage",
        now,
        vec![ProviderLimitWindow {
            name: "Gemini Pro".to_owned(),
            used_percent: Some(60.0),
            window_duration_mins: None,
            resets_at: Some(now + ChronoDuration::hours(1)),
            status: None,
        }],
    );
    snapshot.advisory = false; // Journal must force advisory = true.
    journal
        .record_provider_limits(&provider, snapshot)
        .await
        .unwrap();
    let status = journal
        .get_provider_status(provider.as_str())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status.health, ProviderHealth::Ok);
    let stored = status.limits.expect("limits stored");
    assert!(stored.advisory);
    assert_eq!(stored.windows.len(), 1);
    assert_eq!(stored.windows[0].used_percent, Some(60.0));
}

#[test]
fn workflow_parses_optional_advisory_token_budget_and_rejects_zero() {
    let default_wf = workflow_5c("");
    assert_eq!(default_wf.config.agent.advisory_token_budget, None);

    let budgeted_wf = workflow_5c("  advisory_token_budget: 120000\n");
    assert_eq!(
        budgeted_wf.config.agent.advisory_token_budget,
        Some(120_000)
    );

    let zero_md = r#"---
tracker:
  kind: local
workspace:
  root: /tmp/symphony-phase5c
  base_ref: refs/heads/main
agent:
  advisory_token_budget: 0
codex:
  command: ["/usr/bin/true"]
  account_class: chatgpt
  model: gpt-6.2-sol
  effort: high
  profile: symphony-worktree
  approval_policy: on-request
verification:
  commands:
    - ["/usr/bin/true"]
---
Work on {{ issue.title }}.
"#;
    let err = Workflow::parse_str(zero_md).unwrap_err();
    assert!(
        err.to_string().contains("agent.advisory_token_budget"),
        "unexpected error: {err}"
    );
}
