use super::*;
use symphony_core::{
    ExecutionMode, FailureClass, ProviderConfig, ProviderHealth, ProviderId, QuotaCooldown,
    RouteCheckOutcome, RouteIneligibleKind, RouteMatchRule, RoutePrecheck, TaskRouteStatus,
    WorkflowConfig, WorkflowError, check_permission_expansion, resolve_task_route,
};

const ROUTES: &str = r#"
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
    docs: beta
"#;

const WORKFLOW_PREFIX: &str = r#"---
tracker:
  kind: local
workspace:
  root: /tmp/symphony-fallback-worktrees
  base_ref: refs/heads/main
polling:
  interval_seconds: 30
codex:
  model: gpt-6.2-sol
  effort: high
  profile: symphony-worktree
verification:
  commands: [[true-command]]
"#;

fn parse_routes(routes: &str) -> Result<Workflow, WorkflowError> {
    Workflow::parse_str(&format!(
        "{WORKFLOW_PREFIX}{routes}\n---\nTask {{{{ issue.identifier }}}}\n"
    ))
}

fn workflow(policy: &str) -> Workflow {
    parse_routes(&format!("{ROUTES}{policy}")).unwrap()
}

fn task() -> Task {
    make_task(
        "scripted",
        "fallback-task",
        "SYM-5A",
        Some(1),
        None,
        &[],
        vec![],
        Dispatchability::Eligible,
        TrackerState::Open,
    )
}

fn anchored_clock() -> Arc<TokioAnchoredClock> {
    Arc::new(TokioAnchoredClock::new(
        Utc.with_ymd_and_hms(2026, 1, 1, 9, 0, 0).unwrap(),
    ))
}

#[test]
fn strict_fallback_config_preserves_phase4_routes() {
    let legacy = parse_routes("").unwrap();
    let route = resolve_task_route(&task(), &legacy.config).unwrap();
    assert_eq!(route.provider, ProviderId::codex());
    assert_eq!(route.matched_rule, RouteMatchRule::LegacyCodexDefault);
    assert!(legacy.config.codex().unwrap().quota_group.is_none());
    assert_eq!(
        serde_json::to_value(&legacy.config.routing).unwrap(),
        serde_json::json!({})
    );

    let pinned = workflow("");
    assert!(
        !pinned
            .config
            .routing
            .fallback_for(None)
            .permits(FailureClass::RateLimited)
    );

    let configured = workflow(
        "  fallback:\n    alternatives: [second, beta, first]\n    on_failures: [rate_limited, authentication]\n  category_fallbacks:\n    docs: {}\n",
    );
    let config = &configured.config;
    let mut task = task();
    assert_eq!(
        resolve_task_route(&task, config).unwrap().provider.as_str(),
        "alpha"
    );
    let policy = config.routing.fallback_for(None);
    let alternatives: Vec<_> = policy.alternatives.iter().map(ProviderId::as_str).collect();
    assert_eq!(alternatives, ["second", "beta", "first"]);
    assert!(policy.permits(FailureClass::RateLimited));
    assert!(policy.permits(FailureClass::Authentication));
    assert!(!policy.permits(FailureClass::Permanent));
    task.category = Some("docs".parse().unwrap());
    assert_eq!(
        resolve_task_route(&task, config).unwrap().provider.as_str(),
        "beta"
    );
    assert!(
        !config
            .routing
            .fallback_for(task.category.as_ref())
            .permits(FailureClass::RateLimited)
    );
    assert_eq!(
        config
            .provider(&"beta".parse().unwrap())
            .unwrap()
            .quota_group
            .as_ref()
            .unwrap()
            .as_str(),
        "shared"
    );
    assert!(check_permission_expansion(&pinned.config, config).is_expanded());
    assert!(!check_permission_expansion(config, &pinned.config).is_expanded());
    let inherited = workflow(
        "  fallback:\n    alternatives: [second, beta, first]\n    on_failures: [rate_limited, authentication]\n",
    );
    assert!(check_permission_expansion(config, &inherited.config).is_expanded());
}

#[test]
fn invalid_fallback_and_quota_group_configs_are_rejected() {
    for (invalid, expected) in [
        (
            "  fallback:\n    alternatives: [first, first]\n",
            "duplicate fallback provider `first`",
        ),
        (
            "  fallback:\n    alternatives: [missing]\n",
            "unknown provider `missing`",
        ),
        (
            "  category_fallbacks:\n    docs:\n      alternatives: [missing]\n",
            "routing.category_fallbacks.docs.alternatives",
        ),
        (
            "  fallback:\n    unknown: true\n",
            "unknown field `unknown`",
        ),
        (
            "  fallback:\n    on_failures: [timeout]\n",
            "unknown variant `timeout`",
        ),
    ] {
        let error = parse_routes(&format!("{ROUTES}{invalid}")).unwrap_err();
        assert!(error.to_string().contains(expected), "{error}");
    }
    for invalid in ["''", "' shared '", "'not a slug'"] {
        let routes = ROUTES.replace("quota_group: shared", &format!("quota_group: {invalid}"));
        let error = parse_routes(&routes).unwrap_err();
        assert!(error.to_string().contains("invalid quota group"), "{error}");
    }
}

struct Precheck {
    calls: Mutex<Vec<ProviderId>>,
    alpha_outcome: RouteCheckOutcome,
    delays: BTreeMap<&'static str, Duration>,
}

impl RoutePrecheck for Precheck {
    fn check_route<'a>(
        &'a self,
        _workflow: &'a WorkflowConfig,
        provider: &'a ProviderId,
        _config: &'a ProviderConfig,
        _mode: ExecutionMode,
    ) -> BoxFuture<'a, RouteCheckOutcome> {
        self.calls.lock().unwrap().push(provider.clone());
        let outcome = match provider.as_str() {
            "alpha" => self.alpha_outcome.clone(),
            "unsupported" => RouteCheckOutcome::Ineligible {
                kind: RouteIneligibleKind::MissingCapability,
                reason: "fixture lacks required capability".to_owned(),
                rate_limit_reset_at: None,
                suspend_provider: false,
                limits: None,
            },
            _ => RouteCheckOutcome::Eligible {
                execution: None,
                limits: None,
            },
        };
        let delay = self.delays.get(provider.as_str()).copied();
        Box::pin(async move {
            if let Some(delay) = delay {
                tokio::time::sleep(delay).await;
            }
            outcome
        })
    }
}

fn rate_limit(now: DateTime<Utc>) -> RouteCheckOutcome {
    RouteCheckOutcome::Ineligible {
        kind: RouteIneligibleKind::RateLimited,
        reason: "scripted rate limit".to_owned(),
        rate_limit_reset_at: Some(now + chrono::Duration::minutes(5)),
        suspend_provider: false,
        limits: None,
    }
}

struct Fixture {
    handle: symphony_core::SchedulerHandle,
    scheduler: tokio::task::JoinHandle<Result<symphony_core::ShutdownReport, JournalError>>,
    worker: Arc<ScriptedWorker<TokioAnchoredClock>>,
    precheck: Arc<Precheck>,
}

impl Fixture {
    fn start(
        workflow: Workflow,
        task: Task,
        journal: Journal,
        clock: Arc<TokioAnchoredClock>,
        alpha_outcome: RouteCheckOutcome,
    ) -> Self {
        Self::with_delays(
            workflow,
            task,
            journal,
            clock,
            alpha_outcome,
            BTreeMap::new(),
        )
    }

    fn with_delays(
        workflow: Workflow,
        task: Task,
        journal: Journal,
        clock: Arc<TokioAnchoredClock>,
        alpha_outcome: RouteCheckOutcome,
        delays: BTreeMap<&'static str, Duration>,
    ) -> Self {
        let tracker = Arc::new(ScriptedTracker::new(vec![task]));
        let worker = Arc::new(ScriptedWorker::new(
            clock.clone(),
            WorkerBehavior::ImmediateReview,
        ));
        let precheck = Arc::new(Precheck {
            calls: Mutex::default(),
            alpha_outcome,
            delays,
        });
        let (scheduler, handle) = Scheduler::with_clock(
            workflow.config,
            workflow.digest,
            tracker,
            journal,
            worker.clone(),
            precheck.clone(),
            clock,
        );
        Self {
            handle,
            scheduler: tokio::spawn(scheduler.run()),
            worker,
            precheck,
        }
    }

    fn calls(&self) -> Vec<ProviderId> {
        self.precheck.calls.lock().unwrap().clone()
    }

    async fn route_status(&self, kind: RouteIneligibleKind) -> TaskRouteStatus {
        for _ in 0..32 {
            let status = self.handle.status().await.unwrap();
            if let Some(diagnostic) = status
                .route_diagnostics
                .into_iter()
                .find(|route| route.ineligible_kind == Some(kind))
            {
                return diagnostic;
            }
            tokio::task::yield_now().await;
        }
        panic!("missing {kind} route status");
    }

    async fn stop(self) {
        self.handle
            .shutdown("fixture complete".to_owned())
            .await
            .unwrap();
        self.scheduler.await.unwrap().unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn pinned_primary_rate_limit_checks_and_launches_zero_alternatives() {
    for policy in [
        "",
        "  fallback:\n    alternatives: [second]\n",
        "  fallback:\n    alternatives: [second]\n    on_failures: [authentication]\n",
    ] {
        let clock = anchored_clock();
        let journal = Journal::new(ProjectDb::open_in_memory_inline().unwrap()).unwrap();
        let task = task();
        let outcome = rate_limit(clock.now_utc());
        let fixture = Fixture::start(
            workflow(policy),
            task.clone(),
            journal.clone(),
            clock,
            outcome,
        );
        fixture.route_status(RouteIneligibleKind::RateLimited).await;
        assert_eq!(fixture.calls(), ["alpha".parse().unwrap()]);
        assert!(fixture.worker.launches().is_empty());
        assert!(
            journal
                .latest_fallback_decision(&task.id)
                .await
                .unwrap()
                .is_none()
        );
        fixture.stop().await;
    }
}

#[tokio::test(start_paused = true)]
async fn ordered_fallback_repeats_and_pins_the_first_eligible_alternative() {
    let policy = "  fallback:\n    alternatives: [alpha, beta, denied, unsupported, second, first]\n    on_failures: [rate_limited]\n";
    let mut previous = None;
    for _ in 0..2 {
        let clock = anchored_clock();
        let journal = Journal::new(ProjectDb::open_in_memory_inline().unwrap()).unwrap();
        let task = task();
        let outcome = rate_limit(clock.now_utc());
        let fixture = Fixture::start(
            workflow(policy),
            task.clone(),
            journal.clone(),
            clock,
            outcome,
        );
        tokio::time::timeout(Duration::from_secs(1), fixture.worker.wait_for_launches(1))
            .await
            .unwrap();
        let calls = fixture.calls();
        assert_eq!(
            calls.iter().map(ProviderId::as_str).collect::<Vec<_>>(),
            ["alpha", "unsupported", "second"]
        );
        let decision = journal
            .latest_fallback_decision(&task.id)
            .await
            .unwrap()
            .unwrap();
        let launches = fixture.worker.launches();
        assert_eq!(launches.len(), 1);
        assert_eq!(launches[0].route.provider.as_str(), "second");
        assert_eq!(
            launches[0].route.matched_rule,
            RouteMatchRule::OrderedFallback
        );
        assert_eq!(decision.chosen_route.as_ref(), Some(&launches[0].route));
        assert_eq!(decision.generation, Some(1));
        assert_eq!(decision.trigger_class, FailureClass::RateLimited);
        assert!(!decision.exhausted);
        assert_eq!(decision.stop_reason, None);
        assert_eq!(
            decision
                .excluded_candidates
                .iter()
                .map(|candidate| (candidate.provider.as_str(), candidate.kind))
                .collect::<Vec<_>>(),
            [
                ("alpha", RouteIneligibleKind::PrimaryProvider),
                ("beta", RouteIneligibleKind::QuotaCooldown),
                ("denied", RouteIneligibleKind::Unauthorized),
                ("unsupported", RouteIneligibleKind::MissingCapability)
            ],
        );
        assert_eq!(
            decision.excluded_candidates[1]
                .quota_group
                .as_ref()
                .unwrap()
                .as_str(),
            "shared"
        );
        if let Some(previous) = &previous {
            assert_eq!(&decision, previous);
        }
        previous = Some(decision);
        fixture.stop().await;
    }
}

#[tokio::test(start_paused = true)]
async fn exhausted_fallback_and_shared_cooldown_survive_restart() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("phase5a.db");
    let policy = "  fallback:\n    alternatives: [alpha, beta, denied, unsupported]\n    on_failures: [rate_limited]\n";
    let task = task();
    let mut previous = None;
    for restarted in [false, true] {
        let clock = anchored_clock();
        let now = clock.now_utc();
        let journal = Journal::new(ProjectDb::open_inline(&path).unwrap()).unwrap();
        let fixture = Fixture::start(
            workflow(policy),
            task.clone(),
            journal.clone(),
            clock,
            rate_limit(now),
        );
        let status = fixture
            .route_status(RouteIneligibleKind::FallbackExhausted)
            .await;
        assert!(fixture.worker.launches().is_empty());
        let calls = fixture.calls();
        let expected = if restarted {
            vec!["unsupported"]
        } else {
            vec!["alpha", "unsupported"]
        };
        assert_eq!(
            calls.iter().map(ProviderId::as_str).collect::<Vec<_>>(),
            expected
        );
        let decisions = journal
            .list_fallback_decisions_for_task(&task.id)
            .await
            .unwrap();
        assert_eq!(decisions.len(), 1);
        let decision = decisions.into_iter().next().unwrap();
        assert_eq!(decision.generation, None);
        assert_eq!(decision.trigger_class, FailureClass::RateLimited);
        assert_eq!(decision.trigger_reason, "scripted rate limit");
        assert_eq!(decision.primary_provider.as_str(), "alpha");
        assert!(decision.chosen_route.is_none());
        assert!(decision.exhausted);
        assert_eq!(decision.stop_reason, status.reason);
        let stop_reason = status.reason.unwrap();
        for (candidate, provider) in
            decision
                .excluded_candidates
                .iter()
                .zip(["alpha", "beta", "denied", "unsupported"])
        {
            assert_eq!(candidate.provider.as_str(), provider);
            assert!(stop_reason.contains(&candidate.reason));
        }
        assert_eq!(decision.excluded_candidates.len(), 4);
        assert!(stop_reason.contains("after rate_limited"));
        assert_eq!(
            journal
                .get_route_status(&task.tracker_id, &task.id)
                .await
                .unwrap()
                .unwrap()
                .ineligible_kind,
            Some(RouteIneligibleKind::FallbackExhausted),
        );
        let cooldowns = journal.list_active_quota_cooldowns(now).await.unwrap();
        assert_eq!(cooldowns.len(), 1);
        assert_eq!(cooldowns[0].source_provider.as_str(), "alpha");
        assert_eq!(cooldowns[0].reason, "scripted rate limit");
        let expires_at = cooldowns[0].reset_at.unwrap();
        assert!(
            journal
                .list_active_quota_cooldowns(expires_at)
                .await
                .unwrap()
                .is_empty()
        );
        if let Some(previous) = &previous {
            assert_eq!(&decision, previous);
        }
        previous = Some(decision);
        fixture.stop().await;
    }
}

#[tokio::test(start_paused = true)]
async fn sqlite_upgrades_v4_and_keeps_durable_quota_and_provider_state() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("phase4.db");
    let clock = anchored_clock();
    let now = clock.now_utc();
    let db = ProjectDb::open_inline(&path).unwrap();
    let journal = Journal::new(db.clone()).unwrap();
    journal
        .set_provider_status("alpha", ProviderHealth::Ok, None, None, now)
        .await
        .unwrap();
    db.interact_blocking(|conn| -> Result<(), JournalError> {
        conn.execute_batch(
            "DROP TABLE journal_quota_cooldowns;
             DROP TABLE journal_fallback_decisions;
             UPDATE schema_versions SET version = 4 WHERE component = 'journal';",
        )?;
        Ok(())
    })
    .unwrap();
    drop(journal);
    drop(db);

    let journal = Journal::new(ProjectDb::open_inline(&path).unwrap()).unwrap();
    assert_eq!(
        journal
            .get_provider_status("alpha")
            .await
            .unwrap()
            .unwrap()
            .health,
        ProviderHealth::Ok
    );
    let cooldown = QuotaCooldown {
        quota_group: "shared".parse().unwrap(),
        source_provider: "alpha".parse().unwrap(),
        reason: "fixture".to_owned(),
        reset_at: None,
        updated_at: now,
    };
    journal.set_quota_cooldown(cooldown.clone()).await.unwrap();
    journal
        .set_quota_cooldown(QuotaCooldown {
            reset_at: Some(now + chrono::Duration::seconds(60)),
            updated_at: now + chrono::Duration::seconds(1),
            ..cooldown.clone()
        })
        .await
        .unwrap();
    drop(journal);

    let journal = Journal::new(ProjectDb::open_inline(&path).unwrap()).unwrap();
    assert_eq!(
        journal
            .list_active_quota_cooldowns(now + chrono::Duration::minutes(2))
            .await
            .unwrap(),
        std::slice::from_ref(&cooldown)
    );
    journal
        .clear_quota_cooldown(&cooldown.quota_group)
        .await
        .unwrap();
    journal
        .clear_quota_cooldown(&cooldown.quota_group)
        .await
        .unwrap();
    assert!(
        journal
            .list_active_quota_cooldowns(now)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        journal
            .list_fallback_decisions_for_task(&task().id)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test(start_paused = true)]
async fn fallback_enabled_keeps_a_previously_claimed_primary_pinned() {
    let clock = anchored_clock();
    let now = clock.now_utc();
    let workflow =
        workflow("  fallback:\n    alternatives: [first]\n    on_failures: [rate_limited]\n");
    let task = task();
    let route = resolve_task_route(&task, &workflow.config).unwrap();
    let journal = Journal::new(ProjectDb::open_in_memory_inline().unwrap()).unwrap();
    let claim = journal
        .claim_task_atomic(
            ClaimRequest {
                tracker_id: task.tracker_id.clone(),
                task_id: task.id.clone(),
                expected_tracker_revision: task.revision,
                expected_retry_generation: None,
                required_labels: vec![],
                workflow_digest: workflow.digest.clone(),
                max_task_turns: 20,
                task_timeout_seconds: 3600,
                resolved_route: Some(route.clone()),
                now,
            },
            None,
        )
        .await
        .unwrap();
    journal
        .release_to_queued(
            &task.tracker_id,
            &task.id,
            claim.generation,
            "scripted rate limit".to_owned(),
            0,
            None,
            now,
        )
        .await
        .unwrap();

    let fixture = Fixture::start(
        workflow,
        task.clone(),
        journal.clone(),
        clock,
        rate_limit(now),
    );
    fixture.route_status(RouteIneligibleKind::RateLimited).await;
    assert_eq!(fixture.calls(), [route.provider]);
    assert!(fixture.worker.launches().is_empty());
    assert!(
        journal
            .latest_fallback_decision(&task.id)
            .await
            .unwrap()
            .is_none()
    );
    fixture.stop().await;
}

#[tokio::test(start_paused = true)]
async fn authentication_remains_the_trigger_after_reopening_the_journal() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("suspended.db");
    let outcome = RouteCheckOutcome::Ineligible {
        kind: RouteIneligibleKind::AuthenticationFailed,
        reason: "fixture authentication failed".to_owned(),
        rate_limit_reset_at: None,
        suspend_provider: true,
        limits: None,
    };
    let task = task();
    let journal = Journal::new(ProjectDb::open_inline(&path).unwrap()).unwrap();
    let fixture = Fixture::start(
        workflow(""),
        task.clone(),
        journal,
        anchored_clock(),
        outcome.clone(),
    );
    fixture
        .route_status(RouteIneligibleKind::AuthenticationFailed)
        .await;
    fixture.stop().await;

    let journal = Journal::new(ProjectDb::open_inline(&path).unwrap()).unwrap();
    let fallback =
        workflow("  fallback:\n    alternatives: [first]\n    on_failures: [authentication]\n");
    let fixture = Fixture::start(
        fallback,
        task.clone(),
        journal.clone(),
        anchored_clock(),
        outcome,
    );
    tokio::time::timeout(Duration::from_secs(1), fixture.worker.wait_for_launches(1))
        .await
        .unwrap();
    assert_eq!(fixture.calls(), ["first".parse().unwrap()]);
    let decision = journal
        .latest_fallback_decision(&task.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(decision.trigger_class, FailureClass::Authentication);
    assert_eq!(decision.trigger_reason, "fixture authentication failed");
    assert_eq!(
        decision.chosen_route.as_ref().unwrap().provider.as_str(),
        "first"
    );
    fixture.stop().await;
}

#[tokio::test(start_paused = true)]
async fn pending_alternative_keeps_its_place_after_earlier_rejection_cache_expires() {
    let clock = anchored_clock();
    let now = clock.now_utc();
    let journal = Journal::new(ProjectDb::open_in_memory_inline().unwrap()).unwrap();
    let task = task();
    let policy =
        "  fallback:\n    alternatives: [unsupported, second]\n    on_failures: [rate_limited]\n";
    let fixture = Fixture::with_delays(
        workflow(policy),
        task.clone(),
        journal.clone(),
        clock,
        rate_limit(now),
        BTreeMap::from([
            ("unsupported", Duration::from_secs(12)),
            ("second", Duration::from_secs(18)),
        ]),
    );
    tokio::time::timeout(Duration::from_secs(33), fixture.worker.wait_for_launches(1))
        .await
        .unwrap();
    let calls = fixture.calls();
    assert_eq!(
        calls.iter().map(ProviderId::as_str).collect::<Vec<_>>(),
        ["alpha", "unsupported", "second"]
    );
    let decision = journal
        .latest_fallback_decision(&task.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        decision.excluded_candidates[0].kind,
        RouteIneligibleKind::MissingCapability
    );
    assert_eq!(
        decision.chosen_route.as_ref().unwrap().provider.as_str(),
        "second"
    );
    fixture.stop().await;
}
