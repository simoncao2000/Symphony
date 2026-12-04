#![forbid(unsafe_code)]

#[path = "support/contract.rs"]
mod contract;

use std::{fs, path::Path, process::Command};

use symphony_agents::{
    AccountClass, AntigravityAcpAgent, AntigravityAcpAgentFactory, ApprovalPolicy,
    AuthorizedExecution, CapabilityStatus, ModelId, ProfileName, ProviderCapabilities, ProviderId,
    ReasoningEffort, antigravity_acp_capabilities, antigravity_acp_provider_id,
};
use symphony_core::{
    agent::{Agent, AgentError, AgentFactory, RunContext, Session},
    confinement::{NativeApproval, NativeSecurity, SandboxProbe, verify_native_sandbox},
    tracker::BoxFuture,
    workflow::ProviderConfig,
};

const FIXTURE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/acp_stdio.py");
const SANDBOX_SCRIPT: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../fixtures/scripted_native_sandbox.sh"
);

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
        approval_policy: ApprovalPolicy::Never,
        authorized: true,
        max_concurrent_agents: Some(1),
        allowed_modes: None,
    }
}

/// Test-only wrapper that delegates all ACP protocol, session, and teardown behavior to
/// production [`AntigravityAcpAgent`] while supplying the test Seatbelt fixture script
/// for `verify_native_sandbox` inside the scripted contract suite.
struct ContractProbeAgent {
    inner: AntigravityAcpAgent,
    approval_policy: ApprovalPolicy,
}

impl Agent for ContractProbeAgent {
    fn provider_id(&self) -> ProviderId {
        self.inner.provider_id()
    }

    fn native_security(&self) -> NativeSecurity {
        NativeSecurity {
            approval: Some(NativeApproval {
                mechanism: "acp session/request_permission (deny all under never) + mode=default",
                policy: self.approval_policy.clone(),
            }),
            isolation_mechanism: "test-only Seatbelt fixture",
            isolation: CapabilityStatus::Supported,
        }
    }

    fn sandbox_probe_command(&self, probe: SandboxProbe<'_>) -> Result<Command, AgentError> {
        let mut command = Command::new("/bin/sh");
        command
            .arg(SANDBOX_SCRIPT)
            .arg("proven")
            .arg(probe.worktree)
            .arg(if probe.read_only {
                "read-only"
            } else {
                "write"
            });
        Ok(command)
    }

    fn discover(&self) -> BoxFuture<'_, Result<symphony_core::Availability, AgentError>> {
        self.inner.discover()
    }

    fn open(&self, context: RunContext) -> BoxFuture<'_, Result<Box<dyn Session>, AgentError>> {
        self.inner.open(context)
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
            approval_policy: ApprovalPolicy::Never,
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
            BroaderConfinement => "broader",
            ReadOnlyBroader => "broader",
            ReadOnlyWorktreeWrite => "happy",
            ConfinementProbe => "confinement_probe",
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
        let approval_policy = config.approval_policy.clone();
        let inner = AntigravityAcpAgent::from_provider_config(config)
            .expect("build AntigravityAcpAgent")
            .with_worktree(env.worktree_manager.clone(), env.worktree_record.clone())
            .with_rpc_timeout(env.rpc_timeout);
        Box::new(ContractProbeAgent {
            inner,
            approval_policy,
        })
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
        "confinement",
        "open_rechecks_authorization",
        "confinement_probe_os_enforced",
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

#[tokio::test]
async fn antigravity_acp_strict_mode_refuses_unproven_native_sandbox() {
    let config = base_provider_config(vec!["/usr/bin/true".to_owned()]);
    let policy = config.security_policy();
    let agent = AntigravityAcpAgent::from_provider_config(config).expect("build production agent");

    let native = agent.native_security();
    assert!(matches!(native.isolation, CapabilityStatus::Unknown { .. }));
    assert_eq!(native.isolation_mechanism, "agy --sandbox");

    let probe_err = agent
        .sandbox_probe_command(SandboxProbe {
            scratch: Path::new("/tmp"),
            worktree: Path::new("/tmp"),
            read_only: false,
        })
        .expect_err("production agy adapter has no standalone sandbox probe command");
    assert!(matches!(probe_err, AgentError::Unsupported { .. }));

    let strict_err = verify_native_sandbox(&agent, &policy, None, false)
        .await
        .expect_err("strict mode must refuse agy when native sandbox cannot run the canary");
    assert!(
        matches!(strict_err, AgentError::PermissionDenied { ref message } if message.contains("antigravity-acp") && message.contains("unproven")),
        "expected PermissionDenied mentioning unproven isolation, got {strict_err:?}"
    );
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

    let mut api_key = base_provider_config(vec!["agy".to_owned(), "acp".to_owned()]);
    api_key.account_class = AccountClass::ApiKey;
    assert!(matches!(
        factory.validate_static_policy(&api_key),
        Err(AgentError::Authentication { .. })
    ));

    let mut on_request = base_provider_config(vec!["agy".to_owned(), "acp".to_owned()]);
    on_request.approval_policy = ApprovalPolicy::OnRequest;
    assert!(matches!(
        factory.validate_static_policy(&on_request),
        Err(AgentError::PermissionDenied { .. })
    ));
}
