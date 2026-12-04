#[path = "contract.rs"]
mod contract;

use std::os::unix::fs::PermissionsExt;

use symphony_core::{AuthorizedExecution, ProfileName};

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
        }
    }

    fn authorized_execution(&self) -> AuthorizedExecution {
        AuthorizedExecution {
            provider: self.provider_id(),
            account_class: AccountClass::Subscription,
            model: ModelId::new("sonnet").unwrap(),
            effort: Some(ReasoningEffort::High),
            profile: ProfileName::required(),
            approval_policy: ApprovalPolicy::Never,
        }
    }

    fn expected_capabilities(&self) -> ProviderCapabilities {
        ClaudeAgentFactory.declared_capabilities()
    }

    fn build_agent(&self, scenario: ContractScenario, env: &ContractFixtureEnv) -> Box<dyn Agent> {
        Box::new(FixtureAgent(self.fixture(scenario, env)))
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

    fn protocol_only(&self) -> bool {
        true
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

// The real open path stays fail-closed. Only the disposable fixture enters the protocol directly.
struct FixtureAgent(ClaudeAgent);

impl Agent for FixtureAgent {
    fn provider_id(&self) -> ProviderId {
        self.0.provider_id()
    }
    fn native_security(&self) -> NativeSecurity {
        self.0.native_security()
    }
    fn discover(&self) -> BoxFuture<'_, Result<Availability, AgentError>> {
        self.0.discover()
    }
    fn open(&self, context: RunContext) -> BoxFuture<'_, Result<Box<dyn Session>, AgentError>> {
        Box::pin(self.0.open_protocol(context, None))
    }
}

#[tokio::test]
async fn claude_contract() {
    let env = ContractFixtureEnv::create(Driver.authorized_execution(), Duration::from_secs(4));
    let agent = Driver.fixture(ContractScenario::Happy, &env);
    assert!(matches!(
        agent.open(env.context.clone()).await,
        Err(AgentError::PermissionDenied { message }) if message.contains(ISOLATION_REASON)
    ));
    assert!(matches!(
        agent.sandbox_probe_command(SandboxProbe {
            scratch: &env.root_dir,
            worktree: &env.context.worktree_path,
            read_only: false
        }),
        Err(AgentError::Unsupported { .. })
    ));

    let report = contract::run_adapter_contract_suite(&Driver).await;
    for check in [
        "strict_native_isolation_refusal",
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
    assert_eq!(report.open_checks, ["native_tool_sandbox_unverified"]);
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
