#![forbid(unsafe_code)]

#[path = "support/contract.rs"]
mod contract;

use std::{fs, path::Path};

use symphony_agents::{
    AccountClass, ApprovalPolicy, AuthorizedExecution, CapabilityStatus, ModelId, OpenCodeAgent,
    OpenCodeAgentFactory, ProfileName, ProviderCapabilities, ProviderId, ReasoningEffort,
    opencode_capabilities, opencode_provider_id,
};
use symphony_core::{Agent, AgentError, AgentFactory, ProviderConfig};

const FIXTURE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/opencode_stdio.py");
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
        account_class: AccountClass::Free,
        model: ModelId::new("opencode/deepseek-v4.1-flash-free").expect("valid model id"),
        effort: Some(ReasoningEffort::High),
        profile: ProfileName::new("opencode-native").expect("valid profile name"),
        approval_policy: ApprovalPolicy::OnRequest,
        authorized: true,
        max_concurrent_agents: Some(1),
        allowed_modes: None,
        quota_group: None,
    }
}

struct OpenCodeContractDriver;

impl contract::AdapterContractDriver for OpenCodeContractDriver {
    fn provider_id(&self) -> ProviderId {
        opencode_provider_id()
    }

    fn provider_config(&self, env: &contract::ContractFixtureEnv) -> ProviderConfig {
        base_provider_config(fixture_command("discover", &env.marker_path))
    }

    fn authorized_execution(&self) -> AuthorizedExecution {
        AuthorizedExecution {
            provider: self.provider_id(),
            account_class: AccountClass::Free,
            model: ModelId::new("opencode/deepseek-v4.1-flash-free").expect("valid model id"),
            effort: Some(ReasoningEffort::High),
            profile: ProfileName::new("opencode-native").expect("valid profile name"),
            approval_policy: ApprovalPolicy::OnRequest,
        }
    }

    fn expected_capabilities(&self) -> ProviderCapabilities {
        opencode_capabilities()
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
            ReadOnlyBroader => "readonly_broader",
            ReadOnlyWorktreeWrite => "readonly_write",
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
        let agent = OpenCodeAgent::from_provider_config(config)
            .expect("build production OpenCodeAgent")
            .with_worktree(env.worktree_manager.clone(), env.worktree_record.clone())
            .with_rpc_timeout(env.rpc_timeout);
        Box::new(agent)
    }

    fn verify_clean_eof(
        &self,
        _scenario: contract::ContractScenario,
        env: &contract::ContractFixtureEnv,
    ) {
        assert_eq!(fs::read_to_string(&env.marker_path).unwrap(), "EOF");
    }
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn phase4_opencode_adapter_contract() {
    let report = contract::run_adapter_contract_suite(&OpenCodeContractDriver).await;
    assert_eq!(report.provider, opencode_provider_id());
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
fn opencode_factory_rejects_forbidden_flags_subcommands_and_wrong_policy() {
    let factory = OpenCodeAgentFactory;

    for bad_cmd in [
        vec!["opencode".to_owned(), "acp".to_owned(), "--auto".to_owned()],
        vec![
            "opencode".to_owned(),
            "acp".to_owned(),
            "--server=http://127.0.0.1:4096".to_owned(),
        ],
        vec![
            "opencode".to_owned(),
            "acp".to_owned(),
            "--login".to_owned(),
        ],
    ] {
        let cfg = base_provider_config(bad_cmd);
        assert!(matches!(
            factory.validate_static_policy(&cfg),
            Err(AgentError::PermissionDenied { .. })
        ));
    }

    let serve_cfg = base_provider_config(vec!["opencode".to_owned(), "serve".to_owned()]);
    assert!(matches!(
        factory.validate_static_policy(&serve_cfg),
        Err(AgentError::Unsupported { .. })
    ));

    let mut api_key = base_provider_config(vec!["opencode".to_owned(), "acp".to_owned()]);
    api_key.account_class = AccountClass::ApiKey;
    assert!(matches!(
        factory.validate_static_policy(&api_key),
        Err(AgentError::Authentication { .. })
    ));

    let mut never = base_provider_config(vec!["opencode".to_owned(), "acp".to_owned()]);
    never.approval_policy = ApprovalPolicy::Never;
    assert!(matches!(
        factory.validate_static_policy(&never),
        Err(AgentError::PermissionDenied { .. })
    ));
}
