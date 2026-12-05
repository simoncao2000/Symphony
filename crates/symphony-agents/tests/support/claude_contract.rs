#[path = "contract.rs"]
mod contract;

use std::os::unix::fs::PermissionsExt;

use symphony_core::{ApprovalPolicy, AuthorizedExecution, ProfileName, SessionEvent, TurnInput};

use self::contract::{AdapterContractDriver, ContractFixtureEnv, ContractScenario};
use super::*;

struct Driver;

impl AdapterContractDriver for Driver {
    fn provider_id(&self) -> ProviderId {
        ClaudeAgentFactory.provider_id()
    }

    fn provider_config(&self, env: &ContractFixtureEnv) -> ProviderConfig {
        let execution = self.authorized_execution();
        ProviderConfig {
            command: vec![env.root_dir.join("claude-fixture").display().to_string()],
            account_class: execution.account_class,
            model: execution.model,
            effort: execution.effort,
            profile: execution.profile,
            approval_policy: execution.approval_policy,
            authorized: true,
            max_concurrent_agents: None,
            allowed_modes: None,
            quota_group: None,
        }
    }

    fn authorized_execution(&self) -> AuthorizedExecution {
        AuthorizedExecution {
            provider: self.provider_id(),
            account_class: AccountClass::Subscription,
            model: ModelId::new("sonnet").unwrap(),
            effort: Some(ReasoningEffort::High),
            profile: ProfileName::required(),
            approval_policy: ApprovalPolicy::OnRequest,
        }
    }

    fn expected_capabilities(&self) -> ProviderCapabilities {
        ClaudeAgentFactory.declared_capabilities()
    }

    fn build_agent(&self, scenario: ContractScenario, env: &ContractFixtureEnv) -> Box<dyn Agent> {
        Box::new(self.fixture(scenario, env))
    }

    fn resume_session<'a>(
        &'a self,
        env: &'a ContractFixtureEnv,
        previous_id: &'a str,
    ) -> BoxFuture<'a, Result<Box<dyn Session>, AgentError>> {
        Box::pin(async move {
            self.fixture(ContractScenario::Happy, env)
                .open_protocol(env.context.clone(), Some(previous_id))
                .await
        })
    }
}

impl Driver {
    fn fixture(&self, scenario: ContractScenario, env: &ContractFixtureEnv) -> ClaudeAgent {
        let cfg = self.provider_config(env);
        let path = &cfg.command[0];
        let fixture = include_str!("claude_fixture.py");
        let (head, body) = fixture.split_once('\n').expect("fixture shebang");
        let setup = json!([format!("{scenario:?}"), env.marker_path]).to_string();
        fs::write(path, format!("{head}\nsetup = {setup}\n{body}")).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
        let mut agent = ClaudeAgent::new(AdapterBuildContext {
            provider_id: self.provider_id(),
            provider_config: cfg,
            auth_file: None,
            worktree: Some((env.worktree_manager.clone(), env.worktree_record.clone())),
        })
        .unwrap();
        agent.timeout = env.rpc_timeout;
        agent
    }
}

#[tokio::test]
async fn claude_contract() {
    let report = contract::run_adapter_contract_suite(&Driver).await;
    for check in [
        "resume",
        "usage",
        "rate_limits",
        "cancellation",
        "crash_bounded_teardown",
        "hang_bounded_teardown",
        "drop_in_progress_teardown",
    ] {
        assert!(report.checks_passed.contains(&check), "missing {check}");
    }
    assert!(report.open_checks.is_empty());
    eprintln!(
        "passed {:?}; open {:?}",
        report.checks_passed, report.open_checks
    );
}

#[tokio::test]
async fn claude_contract_cumulative_usage() {
    use symphony_core::{SessionEvent, TurnInput, UsageSnapshot};

    let env = ContractFixtureEnv::create(Driver.authorized_execution(), Duration::from_secs(4));
    let agent = Driver.fixture(ContractScenario::Usage, &env);
    let mut session = agent
        .open_protocol(env.context.clone(), None)
        .await
        .unwrap();
    for expected in [Some(23), Some(46), None] {
        session
            .start_turn(TurnInput::Continuation {
                guidance: "Continue.".into(),
            })
            .await
            .unwrap();
        let snapshot = timeout(Duration::from_secs(4), async {
            let mut usage = None;
            loop {
                match session.next_event().await.unwrap() {
                    SessionEvent::UsageUpdated { snapshot, .. } => usage = Some(snapshot),
                    SessionEvent::TurnCompleted { .. } => break usage.unwrap(),
                    other => assert!(!matches!(other, SessionEvent::TransportFailed { .. })),
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(snapshot.total_tokens, expected);
        if expected.is_none() {
            assert_eq!(snapshot, UsageSnapshot::default());
        }
    }
    session.close().await.unwrap();
}

#[tokio::test]
async fn claude_flags_credentials_and_permission_event() {
    let env = ContractFixtureEnv::create(Driver.authorized_execution(), Duration::from_secs(4));
    let agent = Driver.fixture(ContractScenario::ApprovalRequest, &env);
    let mut session = agent
        .open(env.context.clone())
        .await
        .expect("Standard session");
    session
        .start_turn(TurnInput::Initial {
            prompt: "fixture".into(),
            controller_feedback: None,
        })
        .await
        .unwrap();
    loop {
        match tokio::time::timeout(Duration::from_secs(4), session.next_event())
            .await
            .unwrap()
            .unwrap()
        {
            SessionEvent::ApprovalRequested {
                request_id,
                fingerprint,
                ..
            } => {
                assert_eq!(request_id, "permission");
                assert!(fingerprint.is_some());
                break;
            }
            SessionEvent::TurnCompleted { .. } | SessionEvent::TransportFailed { .. } => {
                panic!("no permission event")
            }
            _ => {}
        }
    }
    session.close().await.unwrap();
}

#[tokio::test]
async fn claude_declines_permission_natively_and_turn_continues() {
    let env = ContractFixtureEnv::create(Driver.authorized_execution(), Duration::from_secs(4));
    let agent = Driver.fixture(ContractScenario::ApprovalRequest, &env);
    let mut session = agent.open(env.context.clone()).await.unwrap();
    session
        .start_turn(TurnInput::Initial {
            prompt: "fixture".into(),
            controller_feedback: None,
        })
        .await
        .unwrap();
    timeout(Duration::from_secs(4), async {
        loop {
            match session.next_event().await.unwrap() {
                // The fixture asserts the reply is a native `deny`.
                SessionEvent::ApprovalRequested { request_id, .. } => {
                    session.decline_approval(request_id).await.unwrap();
                }
                SessionEvent::TurnCompleted { outcome, .. } => {
                    assert!(matches!(
                        outcome,
                        symphony_core::TurnOutcome::Completed { .. }
                    ));
                    break;
                }
                SessionEvent::TransportFailed { .. } => panic!("declined permission failed"),
                _ => {}
            }
        }
    })
    .await
    .unwrap();
    session.close().await.unwrap();
}

#[tokio::test]
async fn claude_allows_matching_approval_fingerprint() {
    let mut env = ContractFixtureEnv::create(Driver.authorized_execution(), Duration::from_secs(4));
    let operation = json!(["claude-code", "Bash", {"command": "rm ./disposable"}]);
    env.context.native_approval = Some(
        symphony_core::WorkflowDigest::from_bytes(operation.to_string().as_bytes()).to_string(),
    );
    let agent = Driver.fixture(ContractScenario::ApprovalRequest, &env);
    let mut session = agent.open(env.context.clone()).await.unwrap();
    session
        .start_turn(TurnInput::Continuation {
            guidance: "Continue.".into(),
        })
        .await
        .unwrap();
    timeout(Duration::from_secs(4), async {
        loop {
            match session.next_event().await.unwrap() {
                SessionEvent::TurnCompleted { outcome, .. } => {
                    assert!(matches!(
                        outcome,
                        symphony_core::TurnOutcome::Completed { .. }
                    ));
                    break;
                }
                SessionEvent::ApprovalRequested { .. } | SessionEvent::TransportFailed { .. } => {
                    panic!("matching approval did not complete the turn");
                }
                _ => {}
            }
        }
    })
    .await
    .unwrap();
    session.close().await.unwrap();
}
