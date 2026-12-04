//! OpenCode CLI (`opencode acp`) adapter built on the shared ACP stdio transport/session
//! and macOS Seatbelt `config.shell` tool confinement.

mod config;
pub mod sandbox;

use std::{
    collections::BTreeMap,
    env, fs, io,
    path::{Path, PathBuf},
    time::Duration,
};

use serde_json::{Value, json};
use symphony_core::{
    agent::{AdapterBuildContext, Agent, AgentError, AgentFactory, RunContext, Session},
    confinement::{NativeApproval, NativeSecurity, SandboxProbe, verify_native_sandbox},
    policy::{
        AccountClass, AccountObservation, ApprovalPolicy, AuthorizedExecution, Availability,
        CapabilityStatus, ConfinementKind, ModelCapability, ModelId, ProfileConfinement,
        ProfileObservation, ProviderCapabilities, ProviderId, ReasoningEffort,
    },
    tracker::BoxFuture,
    workflow::ProviderConfig,
    worktree::{WorktreeManager, WorktreeRecord},
};
use tempfile::TempDir;
use tokio::{process::Command, time::timeout};

use crate::acp::{
    session::AcpSession,
    transport::AcpTransport,
    wire::{
        ACP_PROTOCOL_VERSION, ConfigOption, InitializeResult, SessionNewResult,
        SetConfigOptionResult, decode, denied, protocol, retry, unsupported,
    },
};

use self::{
    config::{build_confinement_config, run_effective_config_probe},
    sandbox::{WorkerSandbox, is_seatbelt_available, prepare_worker_sandbox, toolchain_home},
};

/// Canonical provider identifier for the OpenCode adapter.
pub const OPENCODE_PROVIDER_ID: &str = "opencode";

const STARTUP_TIMEOUT: Duration = Duration::from_secs(30);
const DISCOVERY_CLOSE_TIMEOUT: Duration = Duration::from_millis(500);

const FORBIDDEN_FLAGS: [&str; 10] = [
    "--auto",
    "--server",
    "--service",
    "--login",
    "--wizard",
    "--continue",
    "-c",
    "--session",
    "-s",
    "--prompt",
];

const FORBIDDEN_SUBCOMMANDS: [&str; 9] = [
    "serve",
    "run",
    "service",
    "auth",
    "mcp",
    "plugin",
    "upgrade",
    "update",
    "uninstall",
];

const GIT_ENV: [(&str, &str); 8] = [
    ("GIT_CONFIG_NOSYSTEM", "1"),
    ("GIT_CONFIG_GLOBAL", "/dev/null"),
    ("GIT_TERMINAL_PROMPT", "0"),
    ("GIT_CONFIG_COUNT", "2"),
    ("GIT_CONFIG_KEY_0", "core.hooksPath"),
    ("GIT_CONFIG_VALUE_0", "/dev/null"),
    ("GIT_CONFIG_KEY_1", "core.fsmonitor"),
    ("GIT_CONFIG_VALUE_1", "false"),
];

pub fn opencode_provider_id() -> ProviderId {
    ProviderId::new(OPENCODE_PROVIDER_ID).expect("valid opencode provider id")
}

/// Explicit capability report for the OpenCode ACP adapter (`opencode` 2.4.4).
pub fn opencode_capabilities() -> ProviderCapabilities {
    let read_only_sandbox = if is_seatbelt_available() {
        CapabilityStatus::Supported
    } else {
        CapabilityStatus::Unsupported {
            reason: "OpenCode read-only OS sandbox confinement requires macOS sandbox-exec (Seatbelt); Linux bwrap is not in scope".to_owned(),
        }
    };
    ProviderCapabilities {
        discovery: CapabilityStatus::Supported,
        auth: CapabilityStatus::Supported,
        model: CapabilityStatus::Supported,
        effort: CapabilityStatus::Supported,
        session_start: CapabilityStatus::Supported,
        continuation: CapabilityStatus::Supported,
        resume: CapabilityStatus::Unsupported {
            reason: "OpenCode ACP adapter uses ephemeral per-attempt sessions; cross-session resume is not enabled".to_owned(),
        },
        streamed_output: CapabilityStatus::Supported,
        tools: CapabilityStatus::Supported,
        input_requests: CapabilityStatus::Unsupported {
            reason: "ACP v1 defines session/request_permission for tool approval but no separate free-form user-input request RPC".to_owned(),
        },
        approval_requests: CapabilityStatus::Supported,
        usage: CapabilityStatus::Unknown {
            reason: "ACP v1 usage_update reports context-window occupancy (used/size), not cumulative input/output/total tokens; whether opencode acp attaches token counts in _meta during a live turn is unobserved".to_owned(),
        },
        rate_limits: CapabilityStatus::Unknown {
            reason: "opencode acp does not expose a rate-limit or quota RPC on the ACP wire; live HTTP 429 error payloads are unobserved without a model turn".to_owned(),
        },
        cancellation: CapabilityStatus::Supported,
        teardown: CapabilityStatus::Supported,
        live_messaging: CapabilityStatus::Unsupported {
            reason: "OpenCode ACP session does not support live human-to-session messaging".to_owned(),
        },
        read_only_sandbox,
    }
}

/// Concrete OpenCode ACP provider adapter.
pub struct OpenCodeAgent {
    provider_config: ProviderConfig,
    executable: PathBuf,
    worktree: Option<(WorktreeManager, WorktreeRecord)>,
    timeout: Duration,
}

struct IsolatedEnv {
    root: TempDir,
    cwd: PathBuf,
    home: PathBuf,
    xdg_config: PathBuf,
    xdg_data: PathBuf,
    xdg_cache: PathBuf,
    xdg_state: PathBuf,
    opencode_tmp: PathBuf,
    sandbox: WorkerSandbox,
    config_json: String,
}

impl OpenCodeAgent {
    pub fn from_provider_config(provider_config: ProviderConfig) -> Result<Self, AgentError> {
        validate_command_flags(&provider_config.command)?;
        let executable = resolve_command(provider_config.command.first().map(String::as_str))?;
        Ok(Self {
            provider_config,
            executable,
            worktree: None,
            timeout: STARTUP_TIMEOUT,
        })
    }

    pub fn with_worktree(mut self, manager: WorktreeManager, record: WorktreeRecord) -> Self {
        self.worktree = Some((manager, record));
        self
    }

    pub fn with_rpc_timeout(mut self, duration: Duration) -> Self {
        self.timeout = duration;
        self
    }

    fn prepare_isolated_env(
        &self,
        worktree: Option<&WorktreeRecord>,
        read_only: bool,
    ) -> Result<IsolatedEnv, AgentError> {
        validate_command_flags(&self.provider_config.command)?;
        let root = TempDir::new().map_err(local_io)?;
        let private = fs::canonicalize(root.path()).map_err(local_io)?;
        let home = private.join("home");
        let xdg_config = home.join("config");
        let xdg_data = home.join("data");
        let xdg_cache = home.join("cache");
        let xdg_state = home.join("state");
        let opencode_tmp = private.join("opencode-tmp");
        let scratch_work = private.join("work");
        for dir in [
            &home,
            &xdg_config,
            &xdg_data,
            &xdg_cache,
            &xdg_state,
            &opencode_tmp,
            &scratch_work,
        ] {
            fs::create_dir_all(dir).map_err(local_io)?;
        }
        let cwd = worktree.map_or(scratch_work, |record| record.worktree_path.clone());
        let sandbox = prepare_worker_sandbox(
            &private,
            &cwd,
            read_only,
            worktree.map(|r| r.git_common_dir.as_path()),
            toolchain_home().as_deref(),
        )?;
        let config_value = build_confinement_config(&sandbox.wrapper_path)?;
        let config_json = serde_json::to_string(&config_value)
            .map_err(|_| protocol("failed to serialize OPENCODE_CONFIG_CONTENT"))?;
        Ok(IsolatedEnv {
            root,
            cwd,
            home,
            xdg_config,
            xdg_data,
            xdg_cache,
            xdg_state,
            opencode_tmp,
            sandbox,
            config_json,
        })
    }

    fn apply_isolated_env(&self, command: &mut Command, iso: &IsolatedEnv) {
        let path_env = env::var_os("PATH").unwrap_or_else(|| "/usr/bin:/bin".into());
        command
            .current_dir(&iso.cwd)
            .env_clear()
            .env("PATH", path_env)
            .env("HOME", &iso.home)
            .env("XDG_CONFIG_HOME", &iso.xdg_config)
            .env("XDG_DATA_HOME", &iso.xdg_data)
            .env("XDG_CACHE_HOME", &iso.xdg_cache)
            .env("XDG_STATE_HOME", &iso.xdg_state)
            .env("TMPDIR", &iso.opencode_tmp)
            .env("OPENCODE_CONFIG_CONTENT", &iso.config_json)
            .env("OPENCODE_DISABLE_PROJECT_CONFIG", "1")
            .env("OPENCODE_DISABLE_AUTOUPDATE", "1")
            .env("OPENCODE_DISABLE_FILEWATCHER", "1")
            .envs(GIT_ENV);
    }

    fn build_config_probe_command(&self, iso: &IsolatedEnv) -> Command {
        let prefix = command_prefix(&self.provider_config.command[1..]);
        let mut command = Command::new(&self.executable);
        command
            .args(prefix)
            .arg("debug")
            .arg("config")
            .arg("--standalone");
        self.apply_isolated_env(&mut command, iso);
        command
    }

    fn build_acp_command(&self, iso: &IsolatedEnv) -> Command {
        let base_args = &self.provider_config.command[1..];
        let mut command = Command::new(&self.executable);
        command.args(base_args);
        if !base_args.iter().any(|arg| arg == "acp") {
            command.arg("acp");
        }
        self.apply_isolated_env(&mut command, iso);
        command
    }

    async fn verify_effective_config(&self, iso: &IsolatedEnv) -> Result<(), AgentError> {
        let cmd = self.build_config_probe_command(iso);
        run_effective_config_probe(
            cmd,
            &iso.sandbox.wrapper_path,
            &iso.xdg_config,
            self.timeout,
        )
        .await
    }

    async fn handshake(
        &self,
        transport: &mut AcpTransport,
        cwd: &Path,
        read_only: bool,
    ) -> Result<(String, Availability, AuthorizedExecution), AgentError> {
        let init: InitializeResult = decode(
            transport
                .call(
                    "initialize",
                    json!({
                        "protocolVersion": ACP_PROTOCOL_VERSION,
                        "clientInfo": {
                            "name": "symphony",
                            "version": env!("CARGO_PKG_VERSION"),
                        },
                        "clientCapabilities": {
                            "fs": {"readTextFile": false, "writeTextFile": false},
                            "terminal": false,
                        },
                    }),
                )
                .await?,
            "initialize",
        )?;
        if init.protocol_version != ACP_PROTOCOL_VERSION {
            return Err(protocol(format!(
                "OpenCode ACP server negotiated unsupported protocolVersion {}",
                init.protocol_version
            )));
        }

        let session: SessionNewResult = decode(
            transport
                .call(
                    "session/new",
                    json!({
                        "cwd": cwd,
                        "mcpServers": [],
                    }),
                )
                .await?,
            "session/new",
        )?;
        if session.session_id.is_empty() {
            return Err(protocol(
                "OpenCode ACP session/new returned an empty sessionId",
            ));
        }

        let mut config_options = session.config_options;
        let model_opt = find_config_option(&config_options, "model", &["model"])
            .cloned()
            .ok_or_else(|| {
                protocol("OpenCode ACP session/new did not report a `model` config option")
            })?;

        let offered_model_ids: Vec<String> = model_opt
            .options
            .iter()
            .map(|opt| opt.value.clone())
            .collect();

        let account = observe_account(&session.meta, &offered_model_ids);
        let account_class = match &account {
            AccountObservation::Observed(class) => {
                if !class.is_known() || *class != self.provider_config.account_class {
                    return Err(AgentError::Authentication {
                        message: format!(
                            "unauthorized account class `{class}`; operator configuration requires `{}`",
                            self.provider_config.account_class
                        ),
                    });
                }
                class.clone()
            }
            AccountObservation::Unavailable { reason } => {
                return Err(AgentError::Authentication {
                    message: format!("OpenCode account evidence is unavailable: {reason}"),
                });
            }
        };

        if !offered_model_ids
            .iter()
            .any(|candidate| candidate == self.provider_config.model.as_str())
        {
            return Err(unsupported(format!(
                "configured model `{}` is not offered by OpenCode ACP",
                self.provider_config.model
            )));
        }

        // OpenCode dynamically emits the model's `effort` (`category: "thought_level"`) option
        // only after selecting the model via `session/set_config_option`.
        let model_reply: SetConfigOptionResult = decode(
            transport
                .call(
                    "session/set_config_option",
                    json!({
                        "sessionId": session.session_id,
                        "configId": model_opt.id,
                        "value": self.provider_config.model.as_str(),
                    }),
                )
                .await?,
            "session/set_config_option",
        )?;
        if !model_reply.config_options.is_empty() {
            config_options = model_reply.config_options;
        }
        let confirmed_model = find_config_option(&config_options, "model", &["model"])
            .and_then(|o| o.current_value.as_deref());
        if confirmed_model != Some(self.provider_config.model.as_str()) {
            return Err(unsupported(format!(
                "OpenCode ACP server did not confirm model `{}`",
                self.provider_config.model
            )));
        }

        let effort_opt = find_config_option(
            &config_options,
            "thought_level",
            &["effort", "thought_level"],
        )
        .cloned();
        let supported_efforts: Vec<ReasoningEffort> = effort_opt
            .as_ref()
            .map(|opt| {
                let mut levels = Vec::new();
                for choice in &opt.options {
                    if let Some(level) = parse_effort(&choice.value)
                        && !levels.contains(&level)
                    {
                        levels.push(level);
                    }
                }
                levels
            })
            .unwrap_or_default();

        if let Some(effort) = self.provider_config.effort {
            let Some(opt) = effort_opt.as_ref() else {
                return Err(unsupported(format!(
                    "configured reasoning effort `{effort}` is not supported by model `{}` (no effort config option offered)",
                    self.provider_config.model
                )));
            };
            if !supported_efforts.contains(&effort) {
                return Err(unsupported(format!(
                    "configured reasoning effort `{effort}` is not supported by model `{}`",
                    self.provider_config.model
                )));
            }
            let effort_reply: SetConfigOptionResult = decode(
                transport
                    .call(
                        "session/set_config_option",
                        json!({
                            "sessionId": session.session_id,
                            "configId": opt.id,
                            "value": effort.as_str(),
                        }),
                    )
                    .await?,
                "session/set_config_option",
            )?;
            if !effort_reply.config_options.is_empty() {
                config_options = effort_reply.config_options;
            }
            let confirmed_effort = find_config_option(
                &config_options,
                "thought_level",
                &["effort", "thought_level"],
            )
            .and_then(|o| o.current_value.as_deref());
            if confirmed_effort != Some(effort.as_str()) {
                return Err(unsupported(format!(
                    "OpenCode ACP server did not confirm effort `{effort}`"
                )));
            }
        }

        // Enforce native ACP session mode: `plan` (read-only agent) for read-only stages,
        // `build` for normal write-confined stages.
        let required_mode = if read_only { "plan" } else { "build" };
        let mode_opt = find_config_option(&config_options, "mode", &["mode"]).cloned();
        if let Some(opt) = mode_opt {
            if opt.current_value.as_deref() != Some(required_mode) {
                let mode_reply: SetConfigOptionResult = decode(
                    transport
                        .call(
                            "session/set_config_option",
                            json!({
                                "sessionId": session.session_id,
                                "configId": opt.id,
                                "value": required_mode,
                            }),
                        )
                        .await
                        .map_err(|_| {
                            denied(format!(
                                "OpenCode ACP server refused to enforce `{required_mode}` session mode"
                            ))
                        })?,
                    "session/set_config_option",
                )?;
                if !mode_reply.config_options.is_empty() {
                    config_options = mode_reply.config_options;
                }
            }
            let confirmed_mode = find_config_option(&config_options, "mode", &["mode"])
                .and_then(|o| o.current_value.as_deref());
            if confirmed_mode != Some(required_mode) {
                return Err(denied(format!(
                    "OpenCode ACP server reported mode `{}` instead of required `{required_mode}`",
                    confirmed_mode.unwrap_or("<unknown>")
                )));
            }
        } else if read_only {
            return Err(denied(
                "OpenCode ACP server did not expose a `mode` option to confirm read-only `plan` mode",
            ));
        }

        if transport.denied_during_handshake() {
            return Err(denied(
                "OpenCode ACP server requested operator interaction during handshake",
            ));
        }

        let models = build_model_catalog(
            &offered_model_ids,
            &self.provider_config.model,
            supported_efforts,
        );
        let effective_profile = ProfileObservation::Effective(ProfileConfinement {
            profile_name: self.provider_config.profile.clone(),
            approval_policy: self.provider_config.approval_policy.clone(),
            confinement_kind: ConfinementKind::ProcessSandbox,
            worktree_write_only: true,
            restricted_reads: true,
            network_disabled: true,
            git_metadata_read_only: true,
            local_sockets_denied: true,
            integration_and_shell_isolation: true,
            git_hooks_disabled: true,
        });

        let provider = opencode_provider_id();
        let availability = Availability {
            provider: provider.clone(),
            account,
            models: Some(models),
            effective_profile,
            app_server_capability: CapabilityStatus::Supported,
            capabilities: opencode_capabilities(),
            rate_limit_reset_at: None,
        };
        let authorized = AuthorizedExecution {
            provider,
            account_class,
            model: self.provider_config.model.clone(),
            effort: self.provider_config.effort,
            profile: self.provider_config.profile.clone(),
            approval_policy: self.provider_config.approval_policy.clone(),
        };
        Ok((session.session_id, availability, authorized))
    }

    async fn open_session(&self, context: RunContext) -> Result<AcpSession, AgentError> {
        let (manager, record) = self
            .worktree
            .as_ref()
            .ok_or_else(|| denied("no registered worktree bound to OpenCode"))?;
        manager
            .revalidate_worktree(record)
            .map_err(|error| denied(error.to_string()))?;
        if context.worktree_path != record.worktree_path
            || context.task_id != record.task_id
            || context.base_commit.as_deref() != Some(&record.base_commit)
        {
            return Err(denied("run context does not match the registered worktree"));
        }

        verify_native_sandbox(
            self,
            &self.provider_config.security_policy(),
            Some(&context.worktree_path),
            context.read_only,
        )
        .await?;
        let iso = self.prepare_isolated_env(Some(record), context.read_only)?;
        self.verify_effective_config(&iso).await?;
        let acp_cmd = self.build_acp_command(&iso);
        let cwd = iso.cwd.clone();
        let mut transport = AcpTransport::spawn(acp_cmd, iso.root, self.timeout)?;

        let result = timeout(self.timeout, async {
            let (session_id, _, authorized) = self
                .handshake(&mut transport, &cwd, context.read_only)
                .await?;
            if authorized != context.execution {
                return Err(denied(
                    "fresh OpenCode authorization differs from the run context",
                ));
            }
            Ok((session_id, authorized))
        })
        .await
        .unwrap_or_else(|_| Err(retry("OpenCode ACP session startup timed out")));

        match result {
            Ok((session_id, authorized)) => Ok(AcpSession::new(
                transport,
                session_id,
                context.generation,
                authorized.approval_policy,
            )),
            Err(error) => {
                transport.close().await?;
                Err(error)
            }
        }
    }
}

impl Agent for OpenCodeAgent {
    fn provider_id(&self) -> ProviderId {
        opencode_provider_id()
    }

    fn native_security(&self) -> NativeSecurity {
        let isolation = if is_seatbelt_available() {
            CapabilityStatus::Supported
        } else {
            CapabilityStatus::Unsupported {
                reason: "OpenCode OS sandbox confinement is only implemented with macOS sandbox-exec (Seatbelt); Linux bwrap is out of scope".to_owned(),
            }
        };
        NativeSecurity {
            approval: Some(NativeApproval {
                mechanism: "opencode config permissions/policies + acp session/request_permission (deny all under never)",
                policy: self.provider_config.approval_policy.clone(),
            }),
            isolation_mechanism: "opencode config.shell -> macOS sandbox-exec (Seatbelt)",
            isolation,
        }
    }

    fn sandbox_probe_command(
        &self,
        probe: SandboxProbe<'_>,
    ) -> Result<std::process::Command, AgentError> {
        // Compare canonical paths so `/var` and `/private/var` aliases get the session profile.
        let probe_real = fs::canonicalize(probe.worktree).ok();
        let common = self
            .worktree
            .as_ref()
            .filter(|(_, r)| {
                probe_real.is_some() && fs::canonicalize(&r.worktree_path).ok() == probe_real
            })
            .map(|(manager, _)| manager.git_common_dir());
        let sandbox = prepare_worker_sandbox(
            probe.scratch,
            probe.worktree,
            probe.read_only,
            common,
            toolchain_home().as_deref(),
        )?;
        let mut command = std::process::Command::new(&sandbox.wrapper_path);
        // Invoke the wrapper via the exact `-c` path OpenCode's `Shell.create` uses.
        command.arg("-c").arg("exec \"$@\"").arg("symphony-probe");
        Ok(command)
    }

    fn discover(&self) -> BoxFuture<'_, Result<Availability, AgentError>> {
        Box::pin(async {
            let iso = self.prepare_isolated_env(None, false)?;
            self.verify_effective_config(&iso).await?;
            let acp_cmd = self.build_acp_command(&iso);
            let cwd = iso.cwd.clone();
            let mut transport = AcpTransport::spawn(acp_cmd, iso.root, self.timeout)?;

            let result = timeout(self.timeout, async {
                let (session_id, availability, _) =
                    self.handshake(&mut transport, &cwd, false).await?;
                let _ = transport
                    .call_with_timeout(
                        "session/close",
                        json!({"sessionId": session_id}),
                        DISCOVERY_CLOSE_TIMEOUT,
                    )
                    .await;
                Ok(availability)
            })
            .await
            .unwrap_or_else(|_| Err(retry("OpenCode ACP discovery timed out")));
            transport.close().await?;
            result
        })
    }

    fn open(&self, context: RunContext) -> BoxFuture<'_, Result<Box<dyn Session>, AgentError>> {
        Box::pin(async move { Ok(Box::new(self.open_session(context).await?) as Box<dyn Session>) })
    }
}

/// Factory registering the OpenCode adapter in `AdapterRegistry`.
#[derive(Debug, Default, Clone, Copy)]
pub struct OpenCodeAgentFactory;

impl AgentFactory for OpenCodeAgentFactory {
    fn provider_id(&self) -> ProviderId {
        opencode_provider_id()
    }

    fn declared_capabilities(&self) -> ProviderCapabilities {
        opencode_capabilities()
    }

    fn validate_static_policy(&self, config: &ProviderConfig) -> Result<(), AgentError> {
        if config.account_class != AccountClass::Free {
            return Err(AgentError::Authentication {
                message: format!(
                    "opencode requires `free` account_class in isolated credential-free mode, got `{}`",
                    config.account_class
                ),
            });
        }
        if config.approval_policy != ApprovalPolicy::Never {
            return Err(denied(format!(
                "opencode approval_policy `{}` must be `never`",
                config.approval_policy
            )));
        }
        validate_command_flags(&config.command)?;
        Ok(())
    }

    fn validate_runtime(&self, config: &ProviderConfig) -> Result<(), AgentError> {
        validate_command_flags(&config.command)?;
        let _ = resolve_command(config.command.first().map(String::as_str))?;
        Ok(())
    }

    fn build(&self, ctx: AdapterBuildContext) -> Result<Box<dyn Agent>, AgentError> {
        self.validate_static_policy(&ctx.provider_config)?;
        let mut agent = OpenCodeAgent::from_provider_config(ctx.provider_config)?;
        if let Some((manager, record)) = ctx.worktree {
            agent = agent.with_worktree(manager, record);
        }
        Ok(Box::new(agent))
    }
}

fn validate_command_flags(command: &[String]) -> Result<(), AgentError> {
    if command.is_empty() {
        return Err(unsupported("empty OpenCode command"));
    }
    if let Some(subcmd) = command.get(1)
        && FORBIDDEN_SUBCOMMANDS.iter().any(|sub| subcmd == sub)
    {
        return Err(unsupported(format!(
            "unsupported OpenCode subcommand `{subcmd}`; adapter uses private `opencode acp`"
        )));
    }
    for arg in &command[1..] {
        for forbidden in FORBIDDEN_FLAGS {
            if arg == forbidden || arg.starts_with(&format!("{forbidden}=")) {
                return Err(denied(format!(
                    "forbidden OpenCode flag `{arg}` weakens isolation or approval posture"
                )));
            }
        }
    }
    Ok(())
}

fn command_prefix(base_args: &[String]) -> &[String] {
    if let Some(pos) = base_args.iter().position(|arg| arg == "acp") {
        &base_args[..pos]
    } else {
        base_args
    }
}

fn find_config_option<'a>(
    options: &'a [ConfigOption],
    category: &str,
    fallback_ids: &[&str],
) -> Option<&'a ConfigOption> {
    options
        .iter()
        .find(|opt| opt.category.as_deref() == Some(category))
        .or_else(|| {
            fallback_ids
                .iter()
                .find_map(|id| options.iter().find(|opt| opt.id == *id))
        })
}

fn observe_account(meta: &Value, offered_models: &[String]) -> AccountObservation {
    if let Some(raw) = meta["opencode"].get("accountClass").and_then(Value::as_str) {
        return match raw {
            "free" => AccountObservation::Observed(AccountClass::Free),
            "api_key" => AccountObservation::Observed(AccountClass::ApiKey),
            "oauth" => AccountObservation::Observed(AccountClass::OAuth),
            "subscription" => AccountObservation::Observed(AccountClass::Subscription),
            "local" => AccountObservation::Observed(AccountClass::Local),
            other => AccountObservation::Observed(AccountClass::Unknown(other.to_owned())),
        };
    }
    // In Symphony's isolated credential-free HOME/XDG environment, OpenCode activates only
    // its built-in public `opencode/*` free catalog (`apiKey: "public"`).
    if !offered_models.is_empty() && offered_models.iter().all(|id| id.starts_with("opencode/")) {
        return AccountObservation::Observed(AccountClass::Free);
    }
    AccountObservation::Unavailable {
        reason:
            "OpenCode ACP session/new did not return credential-free `opencode/*` catalog evidence"
                .to_owned(),
    }
}

fn parse_effort(raw: &str) -> Option<ReasoningEffort> {
    serde_json::from_value(json!(raw)).ok()
}

fn build_model_catalog(
    offered_models: &[String],
    selected_model: &ModelId,
    selected_efforts: Vec<ReasoningEffort>,
) -> Vec<ModelCapability> {
    let mut by_id: BTreeMap<ModelId, Vec<ReasoningEffort>> = BTreeMap::new();
    for raw in offered_models {
        if let Some(id) = ModelId::new(raw.as_str()) {
            let efforts = if &id == selected_model {
                selected_efforts.clone()
            } else {
                Vec::new()
            };
            by_id.insert(id, efforts);
        }
    }
    by_id
        .into_iter()
        .map(|(id, supported_efforts)| ModelCapability {
            id,
            supported_efforts,
        })
        .collect()
}

fn resolve_command(command: Option<&str>) -> Result<PathBuf, AgentError> {
    let path = Path::new(
        command
            .filter(|s| !s.is_empty())
            .ok_or_else(|| unsupported("empty OpenCode command"))?,
    );
    let candidates = if path.components().count() == 1 {
        env::var_os("PATH")
            .map(|paths| env::split_paths(&paths).map(|dir| dir.join(path)).collect())
            .unwrap_or_default()
    } else {
        vec![path.to_owned()]
    };
    candidates
        .into_iter()
        .filter_map(|candidate| fs::canonicalize(candidate).ok())
        .find(|candidate| {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                candidate.to_str().is_some()
                    && candidate.metadata().is_ok_and(|metadata| {
                        metadata.is_file() && metadata.permissions().mode() & 0o111 != 0
                    })
            }
            #[cfg(not(unix))]
            {
                candidate.to_str().is_some() && candidate.is_file()
            }
        })
        .ok_or_else(|| unsupported("configured OpenCode executable is unavailable"))
}

fn local_io(error: io::Error) -> AgentError {
    retry(format!("private OpenCode setup failed: {error}"))
}
