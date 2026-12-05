#![forbid(unsafe_code)]

#[path = "support/contract.rs"]
mod contract;

use std::{fs, path::Path};

use symphony_agents::{
    AccountClass, AntigravityAcpAgent, AntigravityAcpAgentFactory, ApprovalPolicy,
    AuthorizedExecution, CapabilityStatus, ModelId, ProfileName, ProviderCapabilities, ProviderId,
    ReasoningEffort, antigravity_acp_capabilities, antigravity_acp_provider_id,
};
use symphony_core::{
    agent::{Agent, AgentError, AgentFactory, SessionEvent, TurnInput, TurnOutcome},
    workflow::ProviderConfig,
};

const FIXTURE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/acp_stdio.py");
fn fixture_command(scenario: &str, marker: &Path) -> Vec<String> {
    let binary = fs::canonicalize("/usr/bin/python3").expect("canonical python3");
    vec![
        binary.to_str().expect("utf-8 python3 path").to_owned(),
        FIXTURE.to_owned(),
        scenario.to_owned(),
        marker.to_str().expect("utf-8 marker path").to_owned(),
    ]
}

fn base_provider_config(command: Vec<String>) -> ProviderConfig {
    ProviderConfig {
        command,
        account_class: AccountClass::OAuth,
        model: ModelId::new("gemini-4-neon").expect("valid model id"),
        effort: Some(ReasoningEffort::Medium),
        profile: ProfileName::new("antigravity-sandbox").expect("valid profile name"),
        approval_policy: ApprovalPolicy::OnRequest,
        authorized: true,
        max_concurrent_agents: Some(1),
        allowed_modes: None,
        quota_group: None,
    }
}

struct AcpContractDriver;

impl contract::AdapterContractDriver for AcpContractDriver {
    fn provider_id(&self) -> ProviderId {
        antigravity_acp_provider_id()
    }

    fn provider_config(&self, env: &contract::ContractFixtureEnv) -> ProviderConfig {
        base_provider_config(fixture_command("discover", &env.marker_path))
    }

    fn authorized_execution(&self) -> AuthorizedExecution {
        AuthorizedExecution {
            provider: self.provider_id(),
            account_class: AccountClass::OAuth,
            model: ModelId::new("gemini-4-neon").expect("valid model id"),
            effort: Some(ReasoningEffort::Medium),
            profile: ProfileName::new("antigravity-sandbox").expect("valid profile name"),
            approval_policy: ApprovalPolicy::OnRequest,
        }
    }

    fn expected_capabilities(&self) -> ProviderCapabilities {
        antigravity_acp_capabilities()
    }

    fn build_agent(
        &self,
        scenario: contract::ContractScenario,
        env: &contract::ContractFixtureEnv,
    ) -> Box<dyn Agent> {
        use contract::ContractScenario::*;
        let scenario_name = match scenario {
            Discover => "discover",
            Happy => "happy",
            AuthError => "auth",
            UnsupportedModel => "unsupported",
            UnsupportedEffort => "effort",
            ReadOnlyBroader => "broader",
            ReadOnlyWorktreeWrite => "happy",
            RateLimited => "discover",
            ApprovalRequest => "approval",
            InputRequest => "discover",
            Usage => "happy",
            Interrupt => "interrupt",
            CrashDuringTurn => "disconnect",
            HangDiscovery => "hang",
            HangOpen => "hang_open",
        };
        let config = base_provider_config(fixture_command(scenario_name, &env.marker_path));
        let inner = AntigravityAcpAgent::from_provider_config(config)
            .expect("build AntigravityAcpAgent")
            .with_worktree(env.worktree_manager.clone(), env.worktree_record.clone())
            .with_rpc_timeout(env.rpc_timeout);
        Box::new(inner)
    }

    fn verify_clean_eof(
        &self,
        _scenario: contract::ContractScenario,
        env: &contract::ContractFixtureEnv,
    ) {
        assert_eq!(fs::read_to_string(&env.marker_path).unwrap(), "EOF");
    }
}

#[tokio::test]
async fn phase4_antigravity_acp_adapter_contract() {
    let report = contract::run_adapter_contract_suite(&AcpContractDriver).await;
    assert_eq!(report.provider, antigravity_acp_provider_id());
    for required_check in [
        "discovery_and_capabilities",
        "auth_error",
        "model_and_effort",
        "unregistered_worktree_rejected",
        "open_rechecks_authorization",
        "session_stream_tools_continuation",
        "approval_requests",
        "cancellation",
        "crash_bounded_teardown",
        "hang_bounded_teardown",
        "drop_in_progress_teardown",
    ] {
        assert!(
            report.checks_passed.contains(&required_check),
            "missing expected contract check `{required_check}` in {:?}",
            report.checks_passed
        );
    }
    assert!(
        report.open_checks.is_empty(),
        "unexpected open contract checks: {:?}",
        report.open_checks
    );
    assert!(matches!(
        report.observed_capabilities.usage,
        CapabilityStatus::Unknown { .. }
    ));
    assert!(matches!(
        report.observed_capabilities.rate_limits,
        CapabilityStatus::Unknown { .. }
    ));
    assert!(matches!(
        report.observed_capabilities.read_only_sandbox,
        CapabilityStatus::Unsupported { .. }
    ));
}

#[test]
fn antigravity_acp_factory_rejects_forbidden_flags_and_wrong_policy() {
    let factory = AntigravityAcpAgentFactory;

    let mut skip_perms = base_provider_config(vec![
        "agy".to_owned(),
        "acp".to_owned(),
        "--dangerously-skip-permissions".to_owned(),
    ]);
    assert!(matches!(
        factory.validate_static_policy(&skip_perms),
        Err(AgentError::PermissionDenied { .. })
    ));

    skip_perms.command = vec![
        "agy".to_owned(),
        "acp".to_owned(),
        "--add-dir=/tmp".to_owned(),
    ];
    assert!(matches!(
        factory.validate_static_policy(&skip_perms),
        Err(AgentError::PermissionDenied { .. })
    ));

    for value in ["false", "other", ""] {
        let config = base_provider_config(vec![
            "agy".into(),
            "acp".into(),
            format!("--sandbox={value}"),
        ]);
        assert!(matches!(
            factory.validate_static_policy(&config),
            Err(AgentError::PermissionDenied { .. })
        ));
    }

    let mut api_key = base_provider_config(vec!["agy".to_owned(), "acp".to_owned()]);
    api_key.account_class = AccountClass::ApiKey;
    assert!(matches!(
        factory.validate_static_policy(&api_key),
        Err(AgentError::Authentication { .. })
    ));

    let mut never = base_provider_config(vec!["agy".to_owned(), "acp".to_owned()]);
    never.approval_policy = ApprovalPolicy::Never;
    assert!(matches!(
        factory.validate_static_policy(&never),
        Err(AgentError::PermissionDenied { .. })
    ));
}

#[tokio::test]
async fn antigravity_forwards_and_replays_an_exact_one_time_permission() {
    use contract::AdapterContractDriver as _;
    let mut authorized = AcpContractDriver.authorized_execution();
    authorized.approval_policy = ApprovalPolicy::OnRequest;
    let mut env =
        contract::ContractFixtureEnv::create(authorized, std::time::Duration::from_secs(5));
    for scenario in ["standard_approval", "standard_approved"] {
        let mut config = base_provider_config(fixture_command(scenario, &env.marker_path));
        config.approval_policy = ApprovalPolicy::OnRequest;
        let agent = AntigravityAcpAgent::from_provider_config(config)
            .unwrap()
            .with_worktree(env.worktree_manager.clone(), env.worktree_record.clone());
        let mut session = agent.open(env.context.clone()).await.unwrap();
        session
            .start_turn(TurnInput::Initial {
                prompt: "fixture".into(),
                controller_feedback: None,
            })
            .await
            .unwrap();
        loop {
            match tokio::time::timeout(std::time::Duration::from_secs(5), session.next_event())
                .await
                .unwrap()
                .unwrap()
            {
                SessionEvent::ApprovalRequested {
                    fingerprint: Some(hash),
                    detail,
                    ..
                } if scenario == "standard_approval" => {
                    assert!(detail.contains("requested for"));
                    env.context.native_approval = Some(hash);
                    break;
                }
                SessionEvent::TurnCompleted {
                    outcome: TurnOutcome::Completed { .. },
                    ..
                } if scenario == "standard_approved" => break,
                SessionEvent::ApprovalRequested { .. }
                | SessionEvent::TurnCompleted { .. }
                | SessionEvent::TransportFailed { .. } => {
                    panic!("unexpected permission outcome for {scenario}")
                }
                _ => {}
            }
        }
        session.close().await.unwrap();
    }
}

#[tokio::test]
async fn acp_declines_permission_natively_and_turn_continues() {
    use contract::AdapterContractDriver as _;
    let mut authorized = AcpContractDriver.authorized_execution();
    authorized.approval_policy = ApprovalPolicy::OnRequest;
    let env = contract::ContractFixtureEnv::create(authorized, std::time::Duration::from_secs(5));
    let mut config = base_provider_config(fixture_command("standard_approval", &env.marker_path));
    config.approval_policy = ApprovalPolicy::OnRequest;
    let agent = AntigravityAcpAgent::from_provider_config(config)
        .unwrap()
        .with_worktree(env.worktree_manager.clone(), env.worktree_record.clone());
    let mut session = agent.open(env.context.clone()).await.unwrap();
    session
        .start_turn(TurnInput::Initial {
            prompt: "fixture".into(),
            controller_feedback: None,
        })
        .await
        .unwrap();
    loop {
        match tokio::time::timeout(std::time::Duration::from_secs(5), session.next_event())
            .await
            .unwrap()
            .unwrap()
        {
            // The fixture asserts the reply selected the `reject_once` option.
            SessionEvent::ApprovalRequested { request_id, .. } => {
                session.decline_approval(request_id).await.unwrap();
            }
            SessionEvent::TurnCompleted {
                outcome: TurnOutcome::Completed { .. },
                ..
            } => break,
            SessionEvent::TurnCompleted { .. } | SessionEvent::TransportFailed { .. } => {
                panic!("declined permission must not fail the turn")
            }
            _ => {}
        }
    }
    session.close().await.unwrap();
}

#[tokio::test]
async fn acp_emits_unknown_usage_when_turn_completes_without_token_counts() {
    use contract::AdapterContractDriver as _;
    use symphony_core::UsageSnapshot;

    let authorized = AcpContractDriver.authorized_execution();
    let env = contract::ContractFixtureEnv::create(authorized, std::time::Duration::from_secs(5));
    let config = base_provider_config(fixture_command("happy", &env.marker_path));
    let agent = AntigravityAcpAgent::from_provider_config(config)
        .unwrap()
        .with_worktree(env.worktree_manager.clone(), env.worktree_record.clone());
    let mut session = agent.open(env.context.clone()).await.unwrap();
    session
        .start_turn(TurnInput::Initial {
            prompt: "fixture".into(),
            controller_feedback: None,
        })
        .await
        .unwrap();

    let mut saw_unknown_usage_before_completion = false;
    loop {
        match tokio::time::timeout(std::time::Duration::from_secs(5), session.next_event())
            .await
            .unwrap()
            .unwrap()
        {
            SessionEvent::UsageUpdated { snapshot, .. } => {
                assert_eq!(snapshot, UsageSnapshot::unknown());
                saw_unknown_usage_before_completion = true;
            }
            SessionEvent::TurnCompleted {
                outcome: TurnOutcome::Completed { .. },
                ..
            } => break,
            SessionEvent::TurnCompleted { outcome, .. } => {
                panic!("unexpected turn outcome: {outcome:?}");
            }
            SessionEvent::TransportFailed { error } => {
                panic!("unexpected transport failure: {error:?}");
            }
            _ => {}
        }
    }
    assert!(
        saw_unknown_usage_before_completion,
        "ACP turn completing without real token counts must emit unknown UsageUpdated"
    );
    session.close().await.unwrap();
}

#[test]
fn parse_agy_usage_json_handles_valid_buckets_groups_and_malformed_inputs() {
    use chrono::{TimeZone, Utc};
    use symphony_agents::parse_agy_usage_json;

    let now = Utc.with_ymd_and_hms(2026, 12, 4, 15, 0, 0).unwrap();

    let buckets_json = r#"{
        "planType": "ultra",
        "buckets": [
            {
                "bucketId": "gemini-pro",
                "displayName": "Gemini Pro",
                "remainingFraction": 0.25,
                "resetTime": "2026-12-04T20:00:00Z"
            },
            {
                "bucketId": "claude-family",
                "remainingFraction": 0.9,
                "resetTime": "2026-12-05T00:00:00Z",
                "status": "healthy"
            }
        ]
    }"#;
    let parsed = parse_agy_usage_json(buckets_json, now).expect("valid buckets payload");
    assert!(parsed.advisory);
    assert_eq!(parsed.plan_type.as_deref(), Some("ultra"));
    assert_eq!(parsed.source, "antigravity/agy-usage");
    assert_eq!(parsed.windows.len(), 2);
    assert_eq!(parsed.windows[0].name, "Gemini Pro");
    assert_eq!(parsed.windows[0].used_percent, Some(75.0));
    assert_eq!(
        parsed.windows[0].resets_at.map(|ts| ts.to_rfc3339()),
        Some("2026-12-04T20:00:00+00:00".to_owned())
    );
    assert_eq!(parsed.windows[1].name, "claude-family");
    assert!((parsed.windows[1].used_percent.unwrap() - 10.0).abs() < 1e-6);
    assert_eq!(parsed.windows[1].status.as_deref(), Some("healthy"));

    let groups_json = r#"{
        "groups": [
            {"bucketId": "flash", "remainingFraction": 0.0, "resetTime": 1800000000}
        ]
    }"#;
    let parsed_groups = parse_agy_usage_json(groups_json, now).expect("valid groups payload");
    assert_eq!(parsed_groups.windows.len(), 1);
    assert_eq!(parsed_groups.windows[0].name, "flash");
    assert_eq!(parsed_groups.windows[0].used_percent, Some(100.0));
    assert_eq!(
        parsed_groups.windows[0].resets_at.map(|ts| ts.timestamp()),
        Some(1_800_000_000)
    );

    for invalid in [
        "",
        "   ",
        "{not json",
        "{}",
        r#"{"buckets": []}"#,
        r#"{"buckets": [{}]}"#,
    ] {
        assert!(
            parse_agy_usage_json(invalid, now).is_none(),
            "invalid/empty agy usage payload must yield None: {invalid:?}"
        );
    }
}

#[test]
fn parse_agy_usage_json_handles_live_nested_command_data_snake_case_payload() {
    use chrono::{TimeZone, Utc};
    use symphony_agents::parse_agy_usage_json;

    let now = Utc.with_ymd_and_hms(2026, 12, 4, 15, 0, 0).unwrap();

    let live_json = r#"{
        "command": {
            "name": "usage",
            "data": {
                "plan_type": "pro",
                "groups": [
                    {
                        "display_name": "Gemini Pro",
                        "buckets": [
                            {
                                "bucket_id": "gemini-pro-5h",
                                "display_name": "Gemini Pro 5h",
                                "window": "5h",
                                "remaining_fraction": 0.2950,
                                "reset_time": "2026-12-10T07:10:28Z",
                                "disabled": false
                            },
                            {
                                "window": "weekly",
                                "remaining_fraction": 0.9308,
                                "reset_time": "2026-12-10T07:10:28Z",
                                "disabled": true
                            }
                        ]
                    }
                ]
            }
        }
    }"#;

    let parsed = parse_agy_usage_json(live_json, now).expect("valid live nested payload");
    assert!(parsed.advisory);
    assert_eq!(parsed.plan_type.as_deref(), Some("pro"));
    assert_eq!(parsed.source, "antigravity/agy-usage");
    assert_eq!(parsed.windows.len(), 2);

    assert_eq!(parsed.windows[0].name, "Gemini Pro 5h");
    assert!((parsed.windows[0].used_percent.unwrap() - 70.5).abs() < 1e-6);
    assert_eq!(parsed.windows[0].window_duration_mins, Some(300));
    assert_eq!(
        parsed.windows[0].resets_at.map(|ts| ts.to_rfc3339()),
        Some("2026-12-10T07:10:28+00:00".to_owned())
    );
    assert_eq!(parsed.windows[0].status.as_deref(), Some("allowed"));

    assert_eq!(parsed.windows[1].name, "Gemini Pro (weekly)");
    assert!((parsed.windows[1].used_percent.unwrap() - 6.92).abs() < 1e-6);
    assert_eq!(parsed.windows[1].window_duration_mins, Some(10_080));
    assert_eq!(
        parsed.windows[1].resets_at.map(|ts| ts.to_rfc3339()),
        Some("2026-12-10T07:10:28+00:00".to_owned())
    );
    assert_eq!(parsed.windows[1].status.as_deref(), Some("disabled"));

    let flat_command_buckets = r#"{
        "command": {
            "data": {
                "buckets": [
                    {
                        "bucket_id": "claude-5h",
                        "window": "5h",
                        "remaining_fraction": 0.5,
                        "reset_time": "2026-12-10T07:10:28Z"
                    }
                ]
            }
        }
    }"#;
    let parsed_flat =
        parse_agy_usage_json(flat_command_buckets, now).expect("valid command.data.buckets");
    assert_eq!(parsed_flat.windows.len(), 1);
    assert_eq!(parsed_flat.windows[0].name, "claude-5h");
    assert!((parsed_flat.windows[0].used_percent.unwrap() - 50.0).abs() < 1e-6);
    assert_eq!(parsed_flat.windows[0].window_duration_mins, Some(300));
    assert_eq!(parsed_flat.windows[0].status, None);
}
