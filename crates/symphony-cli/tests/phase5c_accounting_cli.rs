use std::fs;
use std::path::Path;
use std::process::Command;

use chrono::{Duration as ChronoDuration, Utc};
use serde_json::Value;
use symphony_core::{
    ClaimRequest, ExcludedCandidate, FailureClass, FallbackDecision, Journal, ProjectDb,
    ProviderHealth, ProviderId, ProviderLimitSnapshot, ProviderLimitWindow, QuotaCooldown,
    QuotaGroupId, ResolvedRoute, RouteIneligibleKind, RouteMatchRule, ServiceMetaRecord,
    TaskRouteStatus, TrackerId, UsageSnapshot, Workflow,
};
use symphony_trackers::{CreateTaskInput, LocalTracker};
use tempfile::tempdir;

fn symphony_bin() -> &'static str {
    env!("CARGO_BIN_EXE_symphony")
}

fn write_workflow(path: &Path) -> Workflow {
    let content = r#"---
tracker:
  kind: local
workspace:
  root: /tmp/symphony-phase5c-cli
  base_ref: refs/heads/main
polling:
  interval_seconds: 1
agent:
  max_concurrent_agents: 2
  max_turns: 4
  max_task_turns: 10
  max_failure_retries: 3
  retry_base_backoff_seconds: 5
  retry_max_backoff_seconds: 60
  inactivity_timeout_seconds: 30
  task_timeout_seconds: 900
  advisory_token_budget: 25000
providers:
  codex:
    command: ["/usr/bin/true"]
    account_class: chatgpt
    model: gpt-6.2-sol
    effort: high
    profile: symphony-worktree
    approval_policy: on-request
    authorized: true
    quota_group: openai-pool
  antigravity-acp:
    command: ["/usr/bin/true"]
    account_class: oauth
    model: gemini-4-neon
    profile: symphony-p1
    approval_policy: on-request
    authorized: true
    quota_group: google-pool
  opencode:
    command: ["/usr/bin/true"]
    account_class: oauth
    model: opencode/deepseek-v4.1-flash-free
    profile: symphony-p1
    approval_policy: on-request
    authorized: true
    quota_group: opencode-free
routing:
  default_provider: codex
  fallback:
    alternatives: [antigravity-acp, opencode]
    on_failures: [rate_limited, transient]
verification:
  commands:
    - ["/usr/bin/true"]
---
Solve {{ issue.title }}.
"#;
    fs::write(path, content).unwrap();
    Workflow::load(path).unwrap()
}

#[tokio::test]
async fn phase5c_status_and_task_show_expose_accounting_cooldowns_fallbacks_and_ceilings() {
    let dir = tempdir().unwrap();
    let repo_dir = dir.path().join("repo");
    fs::create_dir_all(&repo_dir).unwrap();
    let state_dir = dir.path().join("state");
    fs::create_dir_all(&state_dir).unwrap();

    // Place WORKFLOW.md in repo_dir and run CLI from repo_dir (or copy to state_dir parent).
    // ProjectPaths::resolve resolves workflow_path relative to current_dir ("WORKFLOW.md").
    let workflow_path = repo_dir.join("WORKFLOW.md");
    let workflow = write_workflow(&workflow_path);

    let db_path = state_dir.join("symphony.db");
    let db = ProjectDb::open(&db_path).unwrap();
    let tracker = LocalTracker::new(db.clone()).unwrap();
    let journal = Journal::new(db).unwrap();
    let tracker_id = TrackerId::new("local").unwrap();
    let now = Utc::now();
    let reset_future = now + ChronoDuration::minutes(20);

    let codex_id = ProviderId::new("codex").unwrap();
    let agy_id = ProviderId::new("antigravity-acp").unwrap();
    let opencode_id = ProviderId::new("opencode").unwrap();
    let openai_group: QuotaGroupId = "openai-pool".parse().unwrap();
    let google_group: QuotaGroupId = "google-pool".parse().unwrap();
    let opencode_group: QuotaGroupId = "opencode-free".parse().unwrap();

    // Task 1: mixed known (codex: 300 tokens) + unknown (antigravity-acp: unknown) -> partial coverage + fallback decision.
    let t1 = tracker
        .add_task(CreateTaskInput {
            idempotency_key: Some("k-mixed".to_owned()),
            title: "Mixed fallback task".to_owned(),
            description: None,
            priority: Some(1),
            labels: Vec::new(),
            dependencies: Vec::new(),
            provider: None,
            category: None,
            created_at: Some(now),
        })
        .await
        .unwrap()
        .task;
    journal
        .claim_task_atomic(
            ClaimRequest {
                tracker_id: tracker_id.clone(),
                task_id: t1.id.clone(),
                expected_tracker_revision: t1.revision,
                expected_retry_generation: None,
                required_labels: Vec::new(),
                workflow_digest: workflow.digest.clone(),
                max_task_turns: 10,
                task_timeout_seconds: 900,
                resolved_route: Some(ResolvedRoute {
                    provider: codex_id.clone(),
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
    journal
        .record_routed_thread_usage(
            &tracker_id,
            &t1.id,
            "codex-thread-1",
            UsageSnapshot {
                input_tokens: Some(180),
                output_tokens: Some(120),
                total_tokens: Some(300),
            },
            Some((&codex_id, Some(&openai_group))),
            now,
        )
        .await
        .unwrap();
    journal
        .record_routed_thread_usage(
            &tracker_id,
            &t1.id,
            "agy-thread-1",
            UsageSnapshot::unknown(),
            Some((&agy_id, Some(&google_group))),
            now,
        )
        .await
        .unwrap();
    journal
        .record_fallback_decision(FallbackDecision {
            task_id: t1.id.clone(),
            generation: Some(1),
            trigger_class: FailureClass::RateLimited,
            trigger_reason: "codex primary window reached".to_owned(),
            primary_provider: codex_id.clone(),
            chosen_route: Some(ResolvedRoute {
                provider: agy_id.clone(),
                matched_rule: RouteMatchRule::OrderedFallback,
                model: None,
                account_class: None,
                effort: None,
                profile: None,
            }),
            excluded_candidates: vec![ExcludedCandidate {
                provider: codex_id.clone(),
                kind: RouteIneligibleKind::RateLimited,
                reason: "rate limited until reset".to_owned(),
                quota_group: Some(openai_group.clone()),
            }],
            exhausted: false,
            stop_reason: None,
            created_at: now,
        })
        .await
        .unwrap();

    // Task 2: unknown usage only (opencode) + BudgetExhausted!
    let t2 = tracker
        .add_task(CreateTaskInput {
            idempotency_key: Some("k-unknown-budget".to_owned()),
            title: "Unknown usage budget task".to_owned(),
            description: None,
            priority: Some(2),
            labels: Vec::new(),
            dependencies: Vec::new(),
            provider: Some(opencode_id.clone()),
            category: None,
            created_at: Some(now),
        })
        .await
        .unwrap()
        .task;
    let c2 = journal
        .claim_task_atomic(
            ClaimRequest {
                tracker_id: tracker_id.clone(),
                task_id: t2.id.clone(),
                expected_tracker_revision: t2.revision,
                expected_retry_generation: None,
                required_labels: Vec::new(),
                workflow_digest: workflow.digest.clone(),
                max_task_turns: 10,
                task_timeout_seconds: 900,
                resolved_route: Some(ResolvedRoute {
                    provider: opencode_id.clone(),
                    matched_rule: RouteMatchRule::TaskSelection,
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
    journal
        .record_routed_thread_usage(
            &tracker_id,
            &t2.id,
            "opencode-thread-1",
            UsageSnapshot::unknown(),
            Some((&opencode_id, Some(&opencode_group))),
            now,
        )
        .await
        .unwrap();
    journal
        .enter_budget_exhausted(
            &tracker_id,
            &t2.id,
            Some(c2.generation),
            "task turn allowance exhausted".to_owned(),
            12_000,
            None,
            now,
        )
        .await
        .unwrap();

    // Task 3: exhausted fallback decision!
    let t3 = tracker
        .add_task(CreateTaskInput {
            idempotency_key: Some("k-exhausted-fb".to_owned()),
            title: "Fallback exhausted task".to_owned(),
            description: None,
            priority: Some(3),
            labels: Vec::new(),
            dependencies: Vec::new(),
            provider: None,
            category: None,
            created_at: Some(now),
        })
        .await
        .unwrap()
        .task;
    journal
        .record_route_status(
            &tracker_id,
            TaskRouteStatus::ineligible(
                t3.id.clone(),
                t3.identifier.clone(),
                None,
                RouteIneligibleKind::FallbackExhausted,
                "all authorized alternatives exhausted",
                now,
            ),
        )
        .await
        .unwrap();
    journal
        .record_fallback_decision(FallbackDecision {
            task_id: t3.id.clone(),
            generation: None,
            trigger_class: FailureClass::RateLimited,
            trigger_reason: "primary rate limited".to_owned(),
            primary_provider: codex_id.clone(),
            chosen_route: None,
            excluded_candidates: vec![
                ExcludedCandidate {
                    provider: codex_id.clone(),
                    kind: RouteIneligibleKind::RateLimited,
                    reason: "primary limited".to_owned(),
                    quota_group: Some(openai_group.clone()),
                },
                ExcludedCandidate {
                    provider: agy_id.clone(),
                    kind: RouteIneligibleKind::QuotaCooldown,
                    reason: "quota group cooling down".to_owned(),
                    quota_group: Some(google_group.clone()),
                },
            ],
            exhausted: true,
            stop_reason: Some("all authorized alternatives exhausted".to_owned()),
            created_at: now,
        })
        .await
        .unwrap();

    // Provider statuses, advisory limits, and active quota cooldown.
    journal
        .set_provider_status(
            "codex",
            ProviderHealth::RateLimited,
            Some("primary window reached".to_owned()),
            Some(reset_future),
            now,
        )
        .await
        .unwrap();
    journal
        .record_provider_limits(
            &codex_id,
            ProviderLimitSnapshot {
                windows: vec![ProviderLimitWindow {
                    name: "primary".to_owned(),
                    used_percent: Some(100.0),
                    window_duration_mins: Some(300),
                    resets_at: Some(reset_future),
                    status: Some("reached".to_owned()),
                }],
                plan_type: Some("plus".to_owned()),
                advisory: true,
                source: "codex/account/rateLimits/read".to_owned(),
                observed_at: now,
            },
        )
        .await
        .unwrap();
    journal
        .set_provider_status("opencode", ProviderHealth::Ok, None, None, now)
        .await
        .unwrap();
    journal
        .set_quota_cooldown(QuotaCooldown {
            quota_group: openai_group.clone(),
            source_provider: codex_id.clone(),
            reason: "primary window reached".to_owned(),
            reset_at: Some(reset_future),
            updated_at: now,
        })
        .await
        .unwrap();

    // Set service meta workflow_digest so offline CLI loads WORKFLOW.md from repo_dir.
    journal
        .update_service_meta(ServiceMetaRecord {
            workflow_digest: Some(workflow.digest.as_str().to_owned()),
            updated_at: Some(now),
            ..Default::default()
        })
        .await
        .unwrap();

    drop(journal);
    drop(tracker);

    let run_in_repo = |args: &[&str], extra_env: &[(&str, &str)]| -> String {
        let mut cmd = Command::new(symphony_bin());
        cmd.env("SYMPHONY_NO_AUTOSTART", "1")
            .env("CODEX_HOME", "/nonexistent/symphony-test-codex-home");
        cmd.current_dir(&repo_dir)
            .arg("--state-dir")
            .arg(&state_dir)
            .args(args);
        cmd.env_remove("SYMPHONY_ADVISORY_TOKEN_BUDGET");
        for (k, v) in extra_env {
            cmd.env(k, v);
        }
        let output = cmd.output().expect("execute symphony CLI");
        assert!(
            output.status.success(),
            "symphony {:?} failed: stdout={} stderr={}",
            args,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).expect("utf-8 stdout")
    };

    // 1. status --json
    let status_json: Value =
        serde_json::from_str(&run_in_repo(&["status", "--json"], &[])).unwrap();
    assert_eq!(status_json["total_usage"]["coverage"], "partial");
    assert_eq!(
        status_json["total_usage"]["display"],
        "300 known (+ unknown)"
    );
    let providers = status_json["usage_by_provider"].as_array().unwrap();
    assert_eq!(providers.len(), 3);
    let opencode_usage = providers
        .iter()
        .find(|p| p["provider"] == "opencode")
        .unwrap();
    assert_eq!(opencode_usage["usage"]["coverage"], "unknown");
    assert_eq!(opencode_usage["usage"]["display"], "unknown");
    let codex_usage = providers.iter().find(|p| p["provider"] == "codex").unwrap();
    assert_eq!(codex_usage["usage"]["coverage"], "complete");
    assert_eq!(codex_usage["usage"]["display"], "300 tokens");

    let groups = status_json["usage_by_quota_group"].as_array().unwrap();
    let openai_grp = groups
        .iter()
        .find(|g| g["quota_group"] == "openai-pool")
        .unwrap();
    assert!(openai_grp["active_cooldown"].is_object());
    assert_eq!(openai_grp["active_cooldown"]["source_provider"], "codex");

    assert_eq!(
        status_json["active_quota_cooldowns"]
            .as_array()
            .unwrap()
            .len(),
        1
    );

    let budgets = status_json["budgets"].as_array().unwrap();
    assert!(
        budgets
            .iter()
            .any(|b| b["name"] == "max_concurrent_agents" && b["enforcement"] == "enforced")
    );
    assert!(
        budgets
            .iter()
            .any(|b| b["name"] == "max_task_turns" && b["enforcement"] == "enforced")
    );
    assert!(
        budgets
            .iter()
            .any(|b| b["name"] == "task_timeout_seconds" && b["enforcement"] == "enforced")
    );
    assert!(budgets.iter().any(|b| {
        b["name"] == "advisory_token_budget"
            && b["enforcement"] == "advisory"
            && b["limit"] == 25_000
    }));
    assert!(
        budgets
            .iter()
            .any(|b| b["name"] == "provider_reported_limits" && b["enforcement"] == "advisory")
    );

    // Verify SYMPHONY_ADVISORY_TOKEN_BUDGET env var overrides WORKFLOW.md.
    let status_env_json: Value = serde_json::from_str(&run_in_repo(
        &["status", "--json"],
        &[("SYMPHONY_ADVISORY_TOKEN_BUDGET", "99999")],
    ))
    .unwrap();
    assert!(
        status_env_json["budgets"]
            .as_array()
            .unwrap()
            .iter()
            .any(|b| {
                b["name"] == "advisory_token_budget"
                    && b["enforcement"] == "advisory"
                    && b["limit"] == 99_999
            })
    );

    // Verify exhausted_limits includes both BudgetExhausted and fallback_exhausted.
    let exhausted = status_json["exhausted_limits"].as_array().unwrap();
    assert!(exhausted.iter().any(|e| e["kind"] == "budget_exhausted"));
    assert!(exhausted.iter().any(|e| e["kind"] == "fallback_exhausted"));

    // Verify advisory provider limits are present on codex and absent (unknown) on opencode.
    let ps = status_json["provider_statuses"].as_array().unwrap();
    let codex_ps = ps.iter().find(|p| p["provider"] == "codex").unwrap();
    assert_eq!(codex_ps["limits"]["advisory"], true);
    assert_eq!(codex_ps["limits"]["windows"][0]["used_percent"], 100.0);
    let opencode_ps = ps.iter().find(|p| p["provider"] == "opencode").unwrap();
    assert!(opencode_ps["limits"].is_null());

    // 2. status human-readable output
    let status_human = run_in_repo(&["status"], &[]);
    assert!(status_human.contains("300 known (+ unknown)"));
    assert!(status_human.contains("advisory_limits (advisory): primary=100.0%"));
    assert!(status_human.contains("advisory_limits (advisory): unknown"));
    assert!(status_human.contains("active_quota_cooldowns:"));
    assert!(status_human.contains("group=openai-pool source_provider=codex"));
    assert!(status_human.contains("[enforced] max_concurrent_agents:"));
    assert!(status_human.contains("[advisory] advisory_token_budget:"));
    assert!(status_human.contains("fallback_decisions:"));
    assert!(status_human.contains("exhausted_limits:"));
    assert!(status_human.contains("budget_exhausted"));
    assert!(status_human.contains("fallback_exhausted"));

    // 3. task show (mixed usage + fallback decision) — JSON and human
    let t1_json: Value = serde_json::from_str(&run_in_repo(
        &["task", "show", t1.id.as_str(), "--json"],
        &[],
    ))
    .unwrap();
    assert_eq!(t1_json["usage_summary"]["coverage"], "partial");
    assert_eq!(t1_json["usage_summary"]["display"], "300 known (+ unknown)");
    assert_eq!(t1_json["provider_usage"].as_array().unwrap().len(), 2);
    assert_eq!(t1_json["fallback_decisions"].as_array().unwrap().len(), 1);
    assert!(
        t1_json["budgets"]
            .as_array()
            .unwrap()
            .iter()
            .any(|b| b["name"] == "task_turns" && b["enforcement"] == "enforced")
    );
    assert!(
        t1_json["budgets"]
            .as_array()
            .unwrap()
            .iter()
            .any(|b| b["name"] == "advisory_token_budget" && b["enforcement"] == "advisory")
    );

    let t1_human = run_in_repo(&["task", "show", t1.id.as_str()], &[]);
    assert!(t1_human.contains("usage: 300 known (+ unknown)"));
    assert!(t1_human.contains("usage_by_provider:"));
    assert!(t1_human.contains("fallback_decisions:"));
    assert!(t1_human.contains("chosen=antigravity-acp"));
    assert!(t1_human.contains("[enforced] task_turns:"));
    assert!(t1_human.contains("[advisory] advisory_token_budget:"));

    // 4. task show (unknown usage only + BudgetExhausted) — must show `unknown`, NEVER `0 tokens`!
    let t2_json: Value = serde_json::from_str(&run_in_repo(
        &["task", "show", t2.id.as_str(), "--json"],
        &[],
    ))
    .unwrap();
    assert_eq!(t2_json["usage_summary"]["coverage"], "unknown");
    assert_eq!(t2_json["usage_summary"]["display"], "unknown");
    assert_eq!(t2_json["exhausted_limits"][0]["kind"], "budget_exhausted");

    let t2_human = run_in_repo(&["task", "show", t2.id.as_str()], &[]);
    assert!(t2_human.contains("usage: unknown (coverage=unknown"));
    assert!(!t2_human.contains("usage: 0 tokens"));
    assert!(t2_human.contains("exhausted_limits:"));
    assert!(t2_human.contains("task turn allowance exhausted"));
}
