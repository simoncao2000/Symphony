use chrono::{DateTime, Duration as ChronoDuration, TimeZone, Utc};
use symphony_core::{
    ClaimRequest, Journal, OperatorRetryRequest, ProjectDb, ProviderId, QuotaGroupId,
    ResolvedRoute, RouteMatchRule, TaskId, TrackerId, UsageCoverageKind, UsageSnapshot, UsageStage,
    Workflow,
};
use tempfile::tempdir;

fn t0() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 5, 10, 0, 0).unwrap()
}

fn workflow_6h() -> Workflow {
    let md = r#"---
tracker:
  kind: local
workspace:
  root: /tmp/symphony-phase6h
  base_ref: refs/heads/main
polling:
  interval_seconds: 1
agent:
  max_concurrent_agents: 2
  max_turns: 4
  max_task_turns: 10
  max_failure_retries: 3
  retry_base_backoff_seconds: 1
  retry_max_backoff_seconds: 5
  inactivity_timeout_seconds: 30
  task_timeout_seconds: 600
providers:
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
Work on {{ issue.title }}.
"#;
    Workflow::parse_str(md).expect("valid workflow")
}

#[tokio::test]
async fn stage_attribution_covers_initial_retry_rework_and_replay_dedupe_with_unknown() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("journal.db");
    let db = ProjectDb::open_inline(&db_path).unwrap();
    let journal = Journal::new(db).unwrap();
    let tracker_id = TrackerId::new("local").unwrap();
    let task_id = TaskId::new("task-stages").unwrap();
    let wf = workflow_6h();
    let now = t0();
    let alpha = ProviderId::new("alpha").unwrap();
    let beta = ProviderId::new("beta").unwrap();
    let pool_a: QuotaGroupId = "pool-a".parse().unwrap();
    let pool_b: QuotaGroupId = "pool-b".parse().unwrap();

    let route_alpha = ResolvedRoute {
        provider: alpha.clone(),
        matched_rule: RouteMatchRule::ProjectDefault,
        model: None,
        account_class: None,
        effort: None,
        profile: None,
    };

    // 1. Initial attempt (gen 1)
    let c1 = journal
        .claim_task_atomic(
            ClaimRequest {
                tracker_id: tracker_id.clone(),
                task_id: task_id.clone(),
                expected_tracker_revision: 1,
                expected_retry_generation: None,
                required_labels: Vec::new(),
                workflow_digest: wf.digest.clone(),
                max_task_turns: 10,
                task_timeout_seconds: 600,
                resolved_route: Some(route_alpha.clone()),
                now,
            },
            None,
        )
        .await
        .unwrap();
    assert_eq!(c1.stage, UsageStage::Initial);

    journal
        .record_routed_thread_usage(
            &tracker_id,
            &task_id,
            "thr-initial",
            UsageSnapshot {
                input_tokens: Some(100),
                output_tokens: Some(50),
                total_tokens: Some(150),
            },
            Some((&alpha, Some(&pool_a))),
            now,
        )
        .await
        .unwrap();

    // Verification fails -> RetryWait
    journal
        .enter_verifying(&tracker_id, &task_id, c1.generation, None, now)
        .await
        .unwrap();
    journal
        .record_verification_failure(
            &tracker_id,
            &task_id,
            c1.generation,
            "test failed".to_owned(),
            "fix the failing test".to_owned(),
            3,
            1,
            5,
            10,
            600,
            100,
            None,
            now,
        )
        .await
        .unwrap();

    // 2. Retry attempt (gen 2)
    let retry_now = now + ChronoDuration::seconds(10);
    let c2 = journal
        .claim_task_atomic(
            ClaimRequest {
                tracker_id: tracker_id.clone(),
                task_id: task_id.clone(),
                expected_tracker_revision: 1,
                expected_retry_generation: Some(c1.generation),
                required_labels: Vec::new(),
                workflow_digest: wf.digest.clone(),
                max_task_turns: 10,
                task_timeout_seconds: 600,
                resolved_route: Some(route_alpha.clone()),
                now: retry_now,
            },
            None,
        )
        .await
        .unwrap();
    assert_eq!(c2.stage, UsageStage::Retry);

    journal
        .record_routed_thread_usage(
            &tracker_id,
            &task_id,
            "thr-retry",
            UsageSnapshot {
                input_tokens: Some(200),
                output_tokens: Some(80),
                total_tokens: Some(280),
            },
            Some((&alpha, Some(&pool_a))),
            retry_now,
        )
        .await
        .unwrap();

    // Pass verification -> HumanReview
    journal
        .enter_verifying(&tracker_id, &task_id, c2.generation, None, retry_now)
        .await
        .unwrap();
    journal
        .finish_verification(
            &tracker_id,
            &task_id,
            c2.generation,
            "d".repeat(64),
            None,
            None,
            "passed".to_owned(),
            100,
            retry_now,
        )
        .await
        .unwrap();

    // 3. Rework attempt (operator requested changes -> gen 3) with unknown usage
    let rework_now = retry_now + ChronoDuration::seconds(10);
    journal
        .operator_retry(
            &tracker_id,
            &task_id,
            OperatorRetryRequest {
                changes: Some("tighten error handling".to_owned()),
                ..Default::default()
            },
            None,
            rework_now,
        )
        .await
        .unwrap();

    let c3 = journal
        .claim_task_atomic(
            ClaimRequest {
                tracker_id: tracker_id.clone(),
                task_id: task_id.clone(),
                expected_tracker_revision: 1,
                expected_retry_generation: None,
                required_labels: Vec::new(),
                workflow_digest: wf.digest.clone(),
                max_task_turns: 10,
                task_timeout_seconds: 600,
                resolved_route: Some(ResolvedRoute {
                    provider: beta.clone(),
                    matched_rule: RouteMatchRule::ProjectDefault,
                    model: None,
                    account_class: None,
                    effort: None,
                    profile: None,
                }),
                now: rework_now,
            },
            None,
        )
        .await
        .unwrap();
    assert_eq!(c3.stage, UsageStage::Rework);

    journal
        .record_routed_thread_usage(
            &tracker_id,
            &task_id,
            "thr-rework",
            UsageSnapshot::unknown(),
            Some((&beta, Some(&pool_b))),
            rework_now,
        )
        .await
        .unwrap();

    // Replay duplicate cumulative report for `thr-initial` AFTER rework generation is active!
    // Must add zero duplicate charge AND preserve `thr-initial`'s stage as `initial`.
    let replayed = journal
        .record_routed_thread_usage(
            &tracker_id,
            &task_id,
            "thr-initial",
            UsageSnapshot {
                input_tokens: Some(100),
                output_tokens: Some(50),
                total_tokens: Some(150),
            },
            Some((&alpha, Some(&pool_a))),
            rework_now,
        )
        .await
        .unwrap();
    assert_eq!(replayed.known_total_tokens, 430);
    assert!(replayed.has_unknown_usage);
    assert_eq!(replayed.coverage_kind(), UsageCoverageKind::Partial);

    let stages = journal
        .task_stage_usage(&tracker_id, &task_id)
        .await
        .unwrap();
    assert_eq!(stages.len(), 3);
    assert_eq!(stages[0].stage, UsageStage::Initial);
    assert_eq!(stages[0].usage.known_total_tokens, 150);
    assert!(!stages[0].usage.has_unknown_usage);
    assert_eq!(stages[0].by_provider.len(), 1);
    assert_eq!(stages[0].by_provider[0].provider, alpha);

    assert_eq!(stages[1].stage, UsageStage::Retry);
    assert_eq!(stages[1].usage.known_total_tokens, 280);
    assert!(!stages[1].usage.has_unknown_usage);

    assert_eq!(stages[2].stage, UsageStage::Rework);
    assert_eq!(stages[2].usage.known_total_tokens, 0);
    assert!(stages[2].usage.has_unknown_usage);
    assert_eq!(stages[2].usage.coverage_kind(), UsageCoverageKind::Unknown);
    assert_eq!(stages[2].by_provider[0].provider, beta);

    // Check generation records persist stage metadata.
    let gens = journal
        .list_generations(&tracker_id, &task_id)
        .await
        .unwrap();
    assert_eq!(gens.len(), 3);
    assert_eq!(gens[0].stage, Some(UsageStage::Initial));
    assert_eq!(gens[1].stage, Some(UsageStage::Retry));
    assert_eq!(gens[2].stage, Some(UsageStage::Rework));

    // Check usage_report exposes per-stage totals.
    let report = journal.usage_report(&tracker_id, rework_now).await.unwrap();
    assert_eq!(report.stages.len(), 3);
    assert_eq!(report.stages[0].stage, UsageStage::Initial);
    assert_eq!(report.stages[0].usage.known_total_tokens, 150);
    assert_eq!(report.stages[0].task_count, 1);
    assert_eq!(report.stages[1].stage, UsageStage::Retry);
    assert_eq!(report.stages[1].usage.known_total_tokens, 280);
    assert_eq!(report.stages[2].stage, UsageStage::Rework);
    assert_eq!(
        report.stages[2].usage.coverage_kind(),
        UsageCoverageKind::Unknown
    );
}

#[tokio::test]
async fn journal_v7_to_v8_migration_is_additive_and_replay_safe() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("migrate_v7_v8.db");
    let tracker_id = TrackerId::new("local").unwrap();
    let legacy_id = TaskId::new("legacy-1").unwrap();
    let alpha = ProviderId::new("alpha").unwrap();
    let now = t0();
    let legacy_snapshot = UsageSnapshot {
        input_tokens: Some(100),
        output_tokens: Some(50),
        total_tokens: Some(150),
    };

    // Seed a v8 journal, then strip the v8 columns to reproduce a v7 database.
    let db = ProjectDb::open_inline(&path).unwrap();
    let journal = Journal::new(db.clone()).unwrap();
    journal
        .claim_task_atomic(
            ClaimRequest {
                tracker_id: tracker_id.clone(),
                task_id: legacy_id.clone(),
                expected_tracker_revision: 1,
                expected_retry_generation: None,
                required_labels: Vec::new(),
                workflow_digest: workflow_6h().digest,
                max_task_turns: 10,
                task_timeout_seconds: 600,
                resolved_route: None,
                now,
            },
            None,
        )
        .await
        .unwrap();
    journal
        .record_routed_thread_usage(
            &tracker_id,
            &legacy_id,
            "legacy-thr",
            legacy_snapshot,
            Some((&alpha, None)),
            now,
        )
        .await
        .unwrap();
    db.interact_blocking(|conn| -> Result<(), symphony_core::JournalError> {
        conn.execute_batch(
            "ALTER TABLE journal_thread_usage DROP COLUMN stage;
             ALTER TABLE journal_generations DROP COLUMN stage;
             UPDATE schema_versions SET version = 7 WHERE component = 'journal';",
        )?;
        Ok(())
    })
    .unwrap();
    drop(journal);
    drop(db);

    // Reopen: v7 -> v8 adds nullable columns and keeps every existing row.
    let journal = Journal::new(ProjectDb::open_inline(&path).unwrap()).unwrap();
    let prov = journal
        .task_provider_usage(&tracker_id, &legacy_id)
        .await
        .unwrap();
    assert_eq!(prov.len(), 1);
    assert_eq!(prov[0].usage.known_total_tokens, 150);
    // Pre-v8 rows carry no stage until a post-upgrade report infers one from task state.
    assert!(
        journal
            .task_stage_usage(&tracker_id, &legacy_id)
            .await
            .unwrap()
            .is_empty()
    );
    let gens = journal
        .list_generations(&tracker_id, &legacy_id)
        .await
        .unwrap();
    assert_eq!(gens[0].stage, None);

    // Replaying the legacy thread fills its stage without double-charging.
    let replayed = journal
        .record_routed_thread_usage(
            &tracker_id,
            &legacy_id,
            "legacy-thr",
            legacy_snapshot,
            Some((&alpha, None)),
            now,
        )
        .await
        .unwrap();
    assert_eq!(replayed.known_total_tokens, 150);
    let stages = journal
        .task_stage_usage(&tracker_id, &legacy_id)
        .await
        .unwrap();
    assert_eq!(stages.len(), 1);
    assert_eq!(stages[0].stage, UsageStage::Initial);
    assert_eq!(stages[0].usage.known_total_tokens, 150);
}
