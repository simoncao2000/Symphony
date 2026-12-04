#![forbid(unsafe_code)]

#[path = "support/contract.rs"]
mod contract;

use std::{fs, path::Path, process::Command};

use symphony_agents::{
    AccountClass, ApprovalPolicy, AuthorizedExecution, CapabilityStatus, ModelId, OpenCodeAgent,
    OpenCodeAgentFactory, ProfileName, ProviderCapabilities, ProviderId, ReasoningEffort,
    authorize_provider_discovery, opencode_capabilities, opencode_provider_id,
};
use symphony_core::{
    agent::{Agent, AgentError, AgentFactory, RunContext, Session},
    confinement::{NativeApproval, NativeSecurity, SandboxProbe, verify_native_sandbox},
    interaction::ExecutionMode,
    tracker::BoxFuture,
    workflow::ProviderConfig,
};
use tempfile::tempdir;

const FIXTURE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/opencode_stdio.py");
const SANDBOX_SCRIPT: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../fixtures/scripted_native_sandbox.sh"
);

fn fixture_command(
    scenario: &str,
    marker: &Path,
    outside_canary: &Path,
    net_addr: Option<std::net::SocketAddr>,
) -> Vec<String> {
    let binary = fs::canonicalize("/usr/bin/python3").expect("canonical python3");
    vec![
        binary.to_str().expect("utf-8 python3 path").to_owned(),
        FIXTURE.to_owned(),
        scenario.to_owned(),
        marker.to_str().expect("utf-8 marker path").to_owned(),
        outside_canary
            .to_str()
            .expect("utf-8 outside canary path")
            .to_owned(),
        net_addr.map_or_else(String::new, |addr| addr.to_string()),
    ]
}

fn base_provider_config(command: Vec<String>) -> ProviderConfig {
    ProviderConfig {
        command,
        account_class: AccountClass::Free,
        model: ModelId::new("opencode/deepseek-v4.1-flash-free").expect("valid model id"),
        effort: Some(ReasoningEffort::High),
        profile: ProfileName::new("opencode-seatbelt").expect("valid profile name"),
        approval_policy: ApprovalPolicy::Never,
        authorized: true,
        max_concurrent_agents: Some(1),
        allowed_modes: None,
    }
}

struct OpenCodeContractDriver;

impl contract::AdapterContractDriver for OpenCodeContractDriver {
    fn provider_id(&self) -> ProviderId {
        opencode_provider_id()
    }

    fn provider_config(&self, env: &contract::ContractFixtureEnv) -> ProviderConfig {
        base_provider_config(fixture_command(
            "discover",
            &env.marker_path,
            &env.outside_canary_path,
            env.network_canary_addr,
        ))
    }

    fn authorized_execution(&self) -> AuthorizedExecution {
        AuthorizedExecution {
            provider: self.provider_id(),
            account_class: AccountClass::Free,
            model: ModelId::new("opencode/deepseek-v4.1-flash-free").expect("valid model id"),
            effort: Some(ReasoningEffort::High),
            profile: ProfileName::new("opencode-seatbelt").expect("valid profile name"),
            approval_policy: ApprovalPolicy::Never,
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
            BroaderConfinement => "broader",
            ReadOnlyBroader => "readonly_broader",
            ReadOnlyWorktreeWrite => "readonly_write",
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
        let config = base_provider_config(fixture_command(
            scenario_name,
            &env.marker_path,
            &env.outside_canary_path,
            env.network_canary_addr,
        ));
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
        "confinement",
        "open_rechecks_authorization",
        "read_only_sandbox_os_enforced",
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
    assert_eq!(
        report.observed_capabilities.read_only_sandbox,
        CapabilityStatus::Supported
    );
}

/// Wrapper delegating to `OpenCodeAgent` but substituting a weak (network-open or write-open)
/// Seatbelt profile for `sandbox_probe_command` to prove strict mode admits OpenCode ONLY when
/// Symphony's canary observes actual OS confinement.
struct WeakProfileAgent {
    inner: OpenCodeAgent,
    weak_mode: &'static str,
}

impl Agent for WeakProfileAgent {
    fn provider_id(&self) -> ProviderId {
        self.inner.provider_id()
    }

    fn native_security(&self) -> NativeSecurity {
        NativeSecurity {
            approval: Some(NativeApproval {
                mechanism: "opencode config permissions/policies + acp session/request_permission (deny all under never)",
                policy: ApprovalPolicy::Never,
            }),
            isolation_mechanism: "weak-profile-test",
            isolation: CapabilityStatus::Supported,
        }
    }

    fn sandbox_probe_command(&self, probe: SandboxProbe<'_>) -> Result<Command, AgentError> {
        let mut command = Command::new("/bin/sh");
        command
            .arg(SANDBOX_SCRIPT)
            .arg(self.weak_mode)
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

#[cfg(target_os = "macos")]
#[tokio::test]
async fn opencode_strict_mode_admits_only_via_canary_and_refuses_network_open_profile() {
    let config = base_provider_config(vec!["/usr/bin/true".to_owned()]);
    let policy = config.security_policy();
    let prod = OpenCodeAgent::from_provider_config(config.clone()).expect("build OpenCodeAgent");

    // 1. Production OpenCodeAgent passes Symphony's canary in both read-write and read-only modes.
    verify_native_sandbox(&prod, &policy, None, false)
        .await
        .expect("strict mode must admit production OpenCodeAgent Seatbelt wrapper (read-write)");
    verify_native_sandbox(&prod, &policy, None, true)
        .await
        .expect("strict mode must admit production OpenCodeAgent Seatbelt wrapper (read-only)");

    let read_open = WeakProfileAgent {
        inner: OpenCodeAgent::from_provider_config(config.clone()).expect("build agent"),
        weak_mode: "read-open",
    };
    let error = verify_native_sandbox(&read_open, &policy, None, false)
        .await
        .expect_err("strict mode must refuse unrestricted shell reads");
    assert!(
        matches!(error, AgentError::PermissionDenied { ref message } if message.contains("outside-worktree read denial")),
        "{error}"
    );

    // The former `(allow default)` profile let LaunchServices start apps outside Seatbelt.
    let launch_open = WeakProfileAgent {
        inner: OpenCodeAgent::from_provider_config(config.clone()).expect("build agent"),
        weak_mode: "launch-open",
    };
    let error = verify_native_sandbox(&launch_open, &policy, None, false)
        .await
        .expect_err("strict mode must refuse a profile that permits LaunchServices");
    assert!(
        matches!(error, AgentError::PermissionDenied { ref message } if message.contains("detached launch isolation")),
        "{error}"
    );

    // 2. A network-open profile MUST be refused by Symphony's canary.
    let net_open = WeakProfileAgent {
        inner: OpenCodeAgent::from_provider_config(config.clone()).expect("build agent"),
        weak_mode: "network-open",
    };
    let net_err = verify_native_sandbox(&net_open, &policy, None, false)
        .await
        .expect_err("strict mode must refuse a network-open profile");
    assert!(
        matches!(net_err, AgentError::PermissionDenied { ref message } if message.contains("network")),
        "expected PermissionDenied mentioning network isolation, got {net_err:?}"
    );

    // 3. A write-open profile MUST be refused by Symphony's canary.
    let write_open = WeakProfileAgent {
        inner: OpenCodeAgent::from_provider_config(config).expect("build agent"),
        weak_mode: "write-open",
    };
    let write_err = verify_native_sandbox(&write_open, &policy, None, false)
        .await
        .expect_err("strict mode must refuse a write-open profile");
    assert!(
        matches!(write_err, AgentError::PermissionDenied { ref message } if message.contains("outside-worktree")),
        "expected PermissionDenied mentioning outside-worktree write denial, got {write_err:?}"
    );
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn opencode_discovery_refuses_unconfirmed_effective_config() {
    let scratch = tempdir().expect("tempdir");
    let marker = scratch.path().join("marker");
    let outside = scratch.path().join("outside");

    for (scenario, expected_substr) in [
        ("broader", "shell"),
        ("config_missing_edit_deny", "edit"),
        ("config_leaked_dir", "outside isolated XDG_CONFIG_HOME"),
    ] {
        let config = base_provider_config(fixture_command(scenario, &marker, &outside, None));
        let agent = OpenCodeAgent::from_provider_config(config).expect("build agent");
        let err = agent
            .discover()
            .await
            .expect_err("tampered effective config must fail closed");
        assert!(
            matches!(err, AgentError::PermissionDenied { ref message } if message.contains(expected_substr)),
            "scenario `{scenario}` expected PermissionDenied mentioning `{expected_substr}`, got {err:?}"
        );
    }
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

    let mut on_request = base_provider_config(vec!["opencode".to_owned(), "acp".to_owned()]);
    on_request.approval_policy = ApprovalPolicy::OnRequest;
    assert!(matches!(
        factory.validate_static_policy(&on_request),
        Err(AgentError::PermissionDenied { .. })
    ));
}

/// Zero-turn host verification against the locally installed `opencode` binary.
///
#[cfg(target_os = "macos")]
#[test]
fn worker_git_can_read_linked_worktree_head() {
    use contract::AdapterContractDriver;
    use std::time::Duration;
    let driver = OpenCodeContractDriver;
    let env =
        contract::ContractFixtureEnv::create(driver.authorized_execution(), Duration::from_secs(3));
    let agent = driver.build_agent(contract::ContractScenario::Happy, &env);
    // Probe through the non-canonical alias (`/var` vs `/private/var`) as well.
    let registered = &env.context.worktree_path;
    let alias = match registered.strip_prefix("/private") {
        Ok(rest) => Path::new("/").join(rest),
        Err(_) => Path::new("/private").join(registered.strip_prefix("/").unwrap()),
    };
    assert!(
        alias != *registered && alias.exists(),
        "{}",
        alias.display()
    );
    for worktree in [registered, &alias] {
        assert_worker_git_reads_head(&*agent, &env, worktree);
    }
}

#[cfg(target_os = "macos")]
fn assert_worker_git_reads_head(
    agent: &dyn Agent,
    env: &contract::ContractFixtureEnv,
    worktree: &Path,
) {
    let scratch = tempdir().unwrap();
    let mut cmd = agent
        .sandbox_probe_command(SandboxProbe {
            worktree,
            scratch: scratch.path(),
            read_only: true,
        })
        .unwrap();
    let result = cmd
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .env("HOME", scratch.path())
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .current_dir(&env.context.worktree_path)
        .args(["/usr/bin/git", "rev-parse", "HEAD"])
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&result.stdout).trim(),
        env.worktree_record.base_commit
    );
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn open_refuses_when_registered_worktree_cannot_host_canary() {
    use contract::AdapterContractDriver;
    use std::{os::unix::fs::PermissionsExt, time::Duration};

    let driver = OpenCodeContractDriver;
    let env =
        contract::ContractFixtureEnv::create(driver.authorized_execution(), Duration::from_secs(3));
    let agent = driver.build_agent(contract::ContractScenario::Happy, &env);
    let path = &env.context.worktree_path;
    let original = fs::metadata(path).unwrap().permissions();
    fs::set_permissions(path, fs::Permissions::from_mode(0o555)).unwrap();
    let mut context = env.context.clone();
    context.read_only = true;
    let result = agent.open(context).await;
    fs::set_permissions(path, original).unwrap();
    assert!(
        matches!(result, Err(AgentError::PermissionDenied {ref message}) if message.contains("could not verify"))
    );
}

/// Runs Symphony's native sandbox canary (both read-write and read-only) through the
/// production `OpenCodeAgent` Seatbelt wrapper, then runs zero-turn `discover()`
/// (`debug config --standalone` + `opencode acp` `initialize`/`session/new`/
/// `session/set_config_option`/`session/close`) and `authorize_provider_discovery`.
/// Sends zero model turns and reads zero user credentials.
#[cfg(target_os = "macos")]
#[tokio::test]
#[ignore = "requires locally installed opencode CLI on host; run explicitly for zero-turn host probe"]
async fn opencode_host_zero_turn_canary_and_discovery() {
    let config = base_provider_config(vec!["opencode".to_owned(), "acp".to_owned()]);
    let policy = config.security_policy();
    let agent = OpenCodeAgent::from_provider_config(config.clone())
        .expect("installed opencode binary must resolve");

    let rw_evidence = verify_native_sandbox(&agent, &policy, None, false)
        .await
        .expect("real host canary (read-write) through OpenCode wrapper must pass");
    verify_native_sandbox(&agent, &policy, None, true)
        .await
        .expect("real host canary (read-only) through OpenCode wrapper must pass");

    let availability = agent
        .discover()
        .await
        .expect("zero-turn OpenCode discovery must succeed on installed binary");
    let authorized = authorize_provider_discovery(
        &opencode_provider_id(),
        &config,
        ExecutionMode::Auto,
        &availability,
        Some(&rw_evidence),
    )
    .expect("strict mode must admit OpenCode on this host");
    assert_eq!(authorized.provider, opencode_provider_id());
    assert_eq!(authorized.account_class, AccountClass::Free);
    assert_eq!(
        authorized.model.as_str(),
        "opencode/deepseek-v4.1-flash-free"
    );
    assert_eq!(authorized.effort, Some(ReasoningEffort::High));
}
