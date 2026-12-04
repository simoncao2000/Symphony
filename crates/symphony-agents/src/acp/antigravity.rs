//! Antigravity CLI (`agy acp`) adapter built on the generic ACP transport and session.

use std::{
    collections::BTreeMap,
    env, fs, io,
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};

use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use symphony_core::{
    agent::{AdapterBuildContext, Agent, AgentError, AgentFactory, RunContext, Session},
    policy::{
        AccountClass, AccountObservation, AuthorizedExecution, Availability, CapabilityStatus,
        ModelCapability, ModelId, ProviderCapabilities, ProviderId, ProviderLimitSnapshot,
        ProviderLimitWindow, ReasoningEffort,
    },
    tracker::BoxFuture,
    workflow::ProviderConfig,
    worktree::{WorktreeManager, WorktreeRecord},
};
use tempfile::TempDir;
use tokio::{process::Command, time::timeout};

use super::{
    session::AcpSession,
    transport::AcpTransport,
    wire::{
        ACP_PROTOCOL_VERSION, ConfigOption, InitializeResult, SessionNewResult,
        SetConfigOptionResult, decode, denied, protocol, retry, unsupported,
    },
};

/// Canonical provider identifier for the Antigravity ACP adapter.
pub const ANTIGRAVITY_ACP_PROVIDER_ID: &str = "antigravity-acp";

const STARTUP_TIMEOUT: Duration = Duration::from_secs(30);
const DISCOVERY_CLOSE_TIMEOUT: Duration = Duration::from_millis(500);
const AGY_USAGE_PROBE_TIMEOUT: Duration = Duration::from_secs(3);

const FORBIDDEN_FLAGS: [&str; 7] = [
    "--dangerously-skip-permissions",
    "--add-dir",
    "--ide-mcp-port",
    "--ide_mcp_port",
    "--remote-control",
    "--remote-agent",
    "--login",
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

pub fn antigravity_acp_provider_id() -> ProviderId {
    ProviderId::new(ANTIGRAVITY_ACP_PROVIDER_ID).expect("valid antigravity-acp provider id")
}

/// Explicit capability report for the Antigravity ACP adapter (`agy` 1.5.23).
pub fn antigravity_acp_capabilities() -> ProviderCapabilities {
    ProviderCapabilities {
        discovery: CapabilityStatus::Supported,
        auth: CapabilityStatus::Supported,
        model: CapabilityStatus::Supported,
        effort: CapabilityStatus::Supported,
        session_start: CapabilityStatus::Supported,
        continuation: CapabilityStatus::Supported,
        resume: CapabilityStatus::Unsupported {
            reason: "Antigravity ACP adapter uses ephemeral per-attempt sessions; cross-session resume is not enabled".to_owned(),
        },
        streamed_output: CapabilityStatus::Supported,
        tools: CapabilityStatus::Supported,
        input_requests: CapabilityStatus::Unsupported {
            reason: "ACP v1 defines session/request_permission for tool approval but no separate free-form user-input request RPC".to_owned(),
        },
        approval_requests: CapabilityStatus::Supported,
        usage: CapabilityStatus::Unknown {
            reason: "ACP v1 usage_update reports context-window occupancy (used/size), not cumulative input/output/total tokens; whether agy attaches token counts in _meta during a live turn is unobserved".to_owned(),
        },
        rate_limits: CapabilityStatus::Unknown {
            reason: "agy acp does not expose a rate-limit or quota RPC on the ACP wire; quota buckets are only observed via the separate `agy usage --json` CLI command".to_owned(),
        },
        cancellation: CapabilityStatus::Supported,
        teardown: CapabilityStatus::Supported,
        live_messaging: CapabilityStatus::Unsupported {
            reason: "Antigravity ACP session does not support live human-to-session messaging".to_owned(),
        },
        read_only_sandbox: CapabilityStatus::Unsupported {
            reason: "agy 1.5.23 --sandbox does not provide a verified read-only filesystem sandbox mode for tool commands".to_owned(),
        },
    }
}

/// Concrete Antigravity ACP provider adapter.
pub struct AntigravityAcpAgent {
    provider_config: ProviderConfig,
    executable: PathBuf,
    worktree: Option<(WorktreeManager, WorktreeRecord)>,
    timeout: Duration,
}

impl AntigravityAcpAgent {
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

    fn launch(
        &self,
        worktree: Option<&WorktreeRecord>,
    ) -> Result<(AcpTransport, PathBuf), AgentError> {
        validate_command_flags(&self.provider_config.command)?;
        let root = TempDir::new().map_err(local_io)?;
        let private = fs::canonicalize(root.path()).map_err(local_io)?;
        let gemini_dir = private.join("gemini");
        let tmp = private.join("tmp");
        let empty = private.join("work");
        let log_file = private.join("agy-acp.log");
        fs::create_dir(&gemini_dir)
            .and_then(|()| fs::create_dir(&tmp))
            .and_then(|()| fs::create_dir(&empty))
            .map_err(local_io)?;
        let cwd = worktree.map_or(empty, |record| record.worktree_path.clone());

        let base_args = &self.provider_config.command[1..];
        let mut command = Command::new(&self.executable);
        command.args(base_args);
        if !has_flag(base_args, "--stdio") {
            command.arg("--stdio");
        }
        if !has_flag(base_args, "--sandbox") {
            command.arg("--sandbox");
        }
        if !has_flag(base_args, "--disable-telemetry")
            && !has_flag(base_args, "--disable_telemetry")
        {
            command.arg("--disable-telemetry");
        }
        if !has_flag(base_args, "--include-default-customizations") {
            command.arg("--include-default-customizations=false");
        }
        if !has_flag(base_args, "--gemini-dir") && !has_flag(base_args, "--gemini_dir") {
            command.arg("--gemini-dir").arg(&gemini_dir);
        }
        if !has_flag(base_args, "--log-file") && !has_flag(base_args, "--cli_log_file") {
            command.arg("--log-file").arg(&log_file);
        }

        command.current_dir(&cwd).env_clear();
        if let Some(home) = env::var_os("HOME") {
            command.env("HOME", home);
        }
        let path_env = env::var_os("PATH").unwrap_or_else(|| "/usr/bin:/bin".into());
        command
            .env("PATH", path_env)
            .env("TMPDIR", &tmp)
            .envs(GIT_ENV);

        let transport = AcpTransport::spawn(command, root, self.timeout)?;
        Ok((transport, cwd))
    }

    async fn handshake(
        &self,
        transport: &mut AcpTransport,
        cwd: &Path,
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
                "ACP server negotiated unsupported protocolVersion {}",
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
            return Err(protocol("ACP session/new returned an empty sessionId"));
        }

        let account = observe_account(&session.meta);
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
                    message: format!("Antigravity ACP account evidence is unavailable: {reason}"),
                });
            }
        };

        let mut config_options = session.config_options;
        let current_mode = current_mode_id(session.modes.as_ref(), &config_options);
        if current_mode.as_deref() != Some("default") {
            let reply: SetConfigOptionResult = decode(
                transport
                    .call(
                        "session/set_config_option",
                        json!({
                            "sessionId": session.session_id,
                            "configId": "mode",
                            "value": "default",
                        }),
                    )
                    .await
                    .map_err(|_| {
                        denied("Antigravity ACP server refused to enforce default permission mode")
                    })?,
                "session/set_config_option",
            )?;
            if !reply.config_options.is_empty() {
                config_options = reply.config_options;
            }
            let updated_mode = config_option_value(&config_options, "mode");
            if updated_mode.as_deref() != Some("default") {
                return Err(denied(format!(
                    "Antigravity ACP server reported broader permission mode `{}` instead of `default`",
                    updated_mode.as_deref().unwrap_or("<unknown>")
                )));
            }
        }

        if transport.denied_during_handshake() {
            return Err(denied(
                "Antigravity ACP server requested operator interaction during handshake",
            ));
        }

        let models = extract_models(&config_options, session.models.as_ref());
        let model_cap = models
            .iter()
            .find(|candidate| candidate.id == self.provider_config.model)
            .ok_or_else(|| {
                unsupported(format!(
                    "configured model `{}` is not offered by Antigravity ACP",
                    self.provider_config.model
                ))
            })?;

        if let Some(effort) = self.provider_config.effort
            && !model_cap.supported_efforts.contains(&effort)
        {
            return Err(unsupported(format!(
                "configured reasoning effort `{effort}` is not supported by model `{}`",
                self.provider_config.model
            )));
        }

        // Actively apply the configured model and effort on the live ACP session.
        if has_config_option(&config_options, "model") {
            let reply: SetConfigOptionResult = decode(
                transport
                    .call(
                        "session/set_config_option",
                        json!({
                            "sessionId": session.session_id,
                            "configId": "model",
                            "value": self.provider_config.model.as_str(),
                        }),
                    )
                    .await?,
                "session/set_config_option",
            )?;
            if !reply.config_options.is_empty() {
                config_options = reply.config_options;
            }
            if config_option_value(&config_options, "model").as_deref()
                != Some(self.provider_config.model.as_str())
            {
                return Err(unsupported(format!(
                    "Antigravity ACP server did not confirm model `{}`",
                    self.provider_config.model
                )));
            }
        } else {
            let _ = transport
                .call(
                    "session/set_model",
                    json!({
                        "sessionId": session.session_id,
                        "modelId": self.provider_config.model.as_str(),
                    }),
                )
                .await?;
        }

        if let Some(effort) = self.provider_config.effort {
            let reply: SetConfigOptionResult = decode(
                transport
                    .call(
                        "session/set_config_option",
                        json!({
                            "sessionId": session.session_id,
                            "configId": "thought_level",
                            "value": effort.as_str(),
                        }),
                    )
                    .await?,
                "session/set_config_option",
            )?;
            if !reply.config_options.is_empty() {
                config_options = reply.config_options;
            }
            if config_option_value(&config_options, "thought_level").as_deref()
                != Some(effort.as_str())
            {
                return Err(unsupported(format!(
                    "Antigravity ACP server did not confirm thinking level `{effort}`"
                )));
            }
        }

        let provider = antigravity_acp_provider_id();
        let availability = Availability {
            provider: provider.clone(),
            account,
            models: Some(models),
            app_server_capability: CapabilityStatus::Supported,
            capabilities: antigravity_acp_capabilities(),
            rate_limit_reset_at: None,
            limits: None,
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

    async fn probe_agy_usage_limits(&self) -> Option<ProviderLimitSnapshot> {
        if !is_real_agy_command(&self.executable, &self.provider_config.command) {
            return None;
        }
        let mut command = Command::new(&self.executable);
        command
            .args(["usage", "--json"])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .env_clear();
        if let Some(home) = env::var_os("HOME") {
            command.env("HOME", home);
        }
        if let Some(user) = env::var_os("USER") {
            command.env("USER", user);
        }
        if let Some(tmpdir) = env::var_os("TMPDIR") {
            command.env("TMPDIR", tmpdir);
        }
        let path_env = env::var_os("PATH").unwrap_or_else(|| "/usr/bin:/bin".into());
        command.env("PATH", path_env).envs(GIT_ENV);

        let output = timeout(AGY_USAGE_PROBE_TIMEOUT, command.output())
            .await
            .ok()?
            .ok()?;
        if !output.status.success() {
            return None;
        }
        let raw = std::str::from_utf8(&output.stdout).ok()?;
        parse_agy_usage_json(raw, Utc::now())
    }

    async fn open_session(&self, context: RunContext) -> Result<AcpSession, AgentError> {
        let (manager, record) = self
            .worktree
            .as_ref()
            .ok_or_else(|| denied("no registered worktree bound to Antigravity ACP"))?;
        manager
            .revalidate_worktree(record)
            .map_err(|error| denied(error.to_string()))?;
        if context.worktree_path != record.worktree_path
            || context.task_id != record.task_id
            || context.base_commit.as_deref() != Some(&record.base_commit)
        {
            return Err(denied("run context does not match the registered worktree"));
        }
        if context.read_only {
            return Err(denied(
                "antigravity-acp does not support verified read-only sandbox mode",
            ));
        }

        let (mut transport, cwd) = self.launch(Some(record))?;
        let result = timeout(self.timeout, async {
            let (session_id, _, authorized) = self.handshake(&mut transport, &cwd).await?;
            if authorized != context.execution {
                return Err(denied(
                    "fresh Antigravity ACP authorization differs from the run context",
                ));
            }
            Ok((session_id, authorized))
        })
        .await
        .unwrap_or_else(|_| Err(retry("Antigravity ACP session startup timed out")));

        match result {
            Ok((session_id, _)) => Ok(AcpSession::new(
                transport,
                session_id,
                context.generation,
                context.native_approval,
                self.provider_id(),
            )),
            Err(error) => {
                transport.close().await?;
                Err(error)
            }
        }
    }
}

impl Agent for AntigravityAcpAgent {
    fn provider_id(&self) -> ProviderId {
        antigravity_acp_provider_id()
    }

    fn discover(&self) -> BoxFuture<'_, Result<Availability, AgentError>> {
        Box::pin(async {
            let (mut transport, cwd) = self.launch(None)?;
            let mut result = timeout(self.timeout, async {
                let (session_id, availability, _) = self.handshake(&mut transport, &cwd).await?;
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
            .unwrap_or_else(|_| Err(retry("Antigravity ACP discovery timed out")));
            transport.close().await?;
            if let Ok(availability) = result.as_mut()
                && availability.limits.is_none()
            {
                availability.limits = self.probe_agy_usage_limits().await;
            }
            result
        })
    }

    fn open(&self, context: RunContext) -> BoxFuture<'_, Result<Box<dyn Session>, AgentError>> {
        Box::pin(async move { Ok(Box::new(self.open_session(context).await?) as Box<dyn Session>) })
    }
}

/// Factory registering the Antigravity ACP adapter in `AdapterRegistry`.
#[derive(Debug, Default, Clone, Copy)]
pub struct AntigravityAcpAgentFactory;

impl AgentFactory for AntigravityAcpAgentFactory {
    fn provider_id(&self) -> ProviderId {
        antigravity_acp_provider_id()
    }

    fn declared_capabilities(&self) -> ProviderCapabilities {
        antigravity_acp_capabilities()
    }

    fn native_security(&self) -> symphony_core::NativeSecurity {
        use symphony_core::SecurityControl::Advisory;
        symphony_core::NativeSecurity {
            workspace: Advisory(
                "Task worktree with agy --sandbox and native default permission mode",
            ),
            network: Advisory("agy controls tool network access"),
            credentials: Advisory(
                "API-key environment overrides are stripped. agy handles access to credential files",
            ),
            destructive_commands: Advisory("Native ACP permission requests go to the operator"),
            branch_protection: Advisory(
                "Antigravity shell tools have host filesystem access to shared Git refs",
            ),
            limitations: "agy owns sandbox and permission coverage. Symphony has no per-command rules or credential path controls for agy.",
            ..Default::default()
        }
    }

    fn validate_static_policy(&self, config: &ProviderConfig) -> Result<(), AgentError> {
        if config.account_class != AccountClass::OAuth {
            return Err(AgentError::Authentication {
                message: format!(
                    "antigravity-acp requires `oauth` account_class, got `{}`",
                    config.account_class
                ),
            });
        }
        if config.approval_policy != symphony_core::ApprovalPolicy::OnRequest {
            return Err(denied(format!(
                "antigravity-acp approval_policy `{}` must be on-request",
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
        let mut agent = AntigravityAcpAgent::from_provider_config(ctx.provider_config)?;
        if let Some((manager, record)) = ctx.worktree {
            agent = agent.with_worktree(manager, record);
        }
        Ok(Box::new(agent))
    }
}

fn validate_command_flags(command: &[String]) -> Result<(), AgentError> {
    if command.is_empty() {
        return Err(unsupported("empty Antigravity ACP command"));
    }
    for arg in &command[1..] {
        if arg.starts_with("--sandbox=") && arg != "--sandbox=true" {
            return Err(denied(
                "Antigravity ACP requires --sandbox or --sandbox=true".to_owned(),
            ));
        }
        for forbidden in FORBIDDEN_FLAGS {
            if arg == forbidden || arg.starts_with(&format!("{forbidden}=")) {
                return Err(denied(format!(
                    "forbidden Antigravity ACP flag `{arg}` weakens confinement"
                )));
            }
        }
    }
    Ok(())
}

fn has_flag(args: &[String], flag: &str) -> bool {
    args.iter()
        .any(|arg| arg == flag || arg.starts_with(&format!("{flag}=")))
}

fn observe_account(meta: &Value) -> AccountObservation {
    let ag = &meta["antigravity"];
    if let Some(raw) = ag.get("accountClass").and_then(Value::as_str) {
        return match raw {
            "oauth" => AccountObservation::Observed(AccountClass::OAuth),
            "subscription" => AccountObservation::Observed(AccountClass::Subscription),
            "api_key" => AccountObservation::Observed(AccountClass::ApiKey),
            other => AccountObservation::Observed(AccountClass::Unknown(other.to_owned())),
        };
    }
    if ag.get("tier").is_some_and(Value::is_object) {
        return AccountObservation::Observed(AccountClass::OAuth);
    }
    AccountObservation::Unavailable {
        reason: "session/new did not return _meta.antigravity.tier account evidence".to_owned(),
    }
}

fn current_mode_id(
    modes: Option<&super::wire::ModesInfo>,
    config_options: &[ConfigOption],
) -> Option<String> {
    config_option_value(config_options, "mode")
        .or_else(|| modes.and_then(|m| m.current_mode_id.clone()))
}

fn has_config_option(options: &[ConfigOption], id: &str) -> bool {
    options.iter().any(|opt| opt.id == id)
}

fn config_option_value(options: &[ConfigOption], id: &str) -> Option<String> {
    options
        .iter()
        .find(|opt| opt.id == id)
        .and_then(|opt| opt.current_value.clone())
}

fn parse_effort(raw: &str) -> Option<ReasoningEffort> {
    serde_json::from_value(json!(raw)).ok()
}

fn extract_models(
    config_options: &[ConfigOption],
    models_info: Option<&super::wire::ModelsInfo>,
) -> Vec<ModelCapability> {
    let available: Vec<&str> = models_info
        .map(|info| {
            info.available_models
                .iter()
                .map(|m| m.model_id.as_str())
                .collect()
        })
        .unwrap_or_default();

    let mut by_id: BTreeMap<ModelId, Vec<ReasoningEffort>> = BTreeMap::new();

    if let Some(model_opt) = config_options.iter().find(|opt| opt.id == "model") {
        for choice in &model_opt.options {
            let Some(model_id) = ModelId::new(choice.value.as_str()) else {
                continue;
            };
            let entry = by_id.entry(model_id).or_default();
            let prefix = format!("{}-", choice.value);
            for avail in &available {
                if let Some(suffix) = avail.strip_prefix(&prefix)
                    && let Some(effort) = parse_effort(suffix)
                    && !entry.contains(&effort)
                {
                    entry.push(effort);
                }
            }
            // If current model matches and thought_level options exist, include those too.
            if model_opt.current_value.as_deref() == Some(choice.value.as_str())
                && let Some(thought_opt) =
                    config_options.iter().find(|opt| opt.id == "thought_level")
            {
                for level in &thought_opt.options {
                    if let Some(effort) = parse_effort(&level.value)
                        && !entry.contains(&effort)
                    {
                        entry.push(effort);
                    }
                }
            }
        }
    } else {
        for avail in &available {
            if let Some(model_id) = ModelId::new(*avail) {
                by_id.entry(model_id).or_default();
            }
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
            .ok_or_else(|| unsupported("empty Antigravity ACP command"))?,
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
            use std::os::unix::fs::PermissionsExt;
            candidate.to_str().is_some()
                && candidate.metadata().is_ok_and(|metadata| {
                    metadata.is_file() && metadata.permissions().mode() & 0o111 != 0
                })
        })
        .ok_or_else(|| unsupported("configured Antigravity ACP executable is unavailable"))
}

fn local_io(error: io::Error) -> AgentError {
    retry(format!("private Antigravity ACP setup failed: {error}"))
}

fn is_real_agy_command(executable: &Path, command: &[String]) -> bool {
    let matches_agy = |path: &Path| {
        path.file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name == "agy" || name == "agy.exe")
    };
    let configured_ok = command
        .first()
        .is_some_and(|arg0| matches_agy(Path::new(arg0)));
    configured_ok && matches_agy(executable)
}

/// Pure parser for `agy usage --json` output into an advisory `ProviderLimitSnapshot`.
///
/// Supports both the live nested `command.data.groups[].buckets[]` / `command.data.buckets[]`
/// snake_case payload (`display_name`, `bucket_id`, `window`, `remaining_fraction`, `reset_time`,
/// `disabled`) and the flat camelCase shape (`buckets`, `groups`, `displayName`, `bucketId`,
/// `remainingFraction`, `resetTime`). Extracts only non-PII quota window fields and returns
/// `None` on empty, malformed, or window-less payloads so callers preserve `unknown` instead of
/// fabricating 0%.
pub fn parse_agy_usage_json(
    raw: &str,
    observed_at: DateTime<Utc>,
) -> Option<ProviderLimitSnapshot> {
    let value: Value = serde_json::from_str(raw.trim()).ok()?;
    let data = value
        .get("command")
        .and_then(|command| command.get("data"))
        .or_else(|| value.get("data"))
        .unwrap_or(&value);

    let mut windows = Vec::new();
    if let Some(buckets) = data.get("buckets").and_then(Value::as_array) {
        for entry in buckets {
            if let Some(obj) = entry.as_object()
                && let Some(window) = parse_agy_usage_window(obj, None)
            {
                windows.push(window);
            }
        }
    }
    if let Some(groups) = data.get("groups").and_then(Value::as_array) {
        for group in groups {
            let Some(group_obj) = group.as_object() else {
                continue;
            };
            if let Some(buckets) = group_obj.get("buckets").and_then(Value::as_array) {
                let group_name = non_empty_str_field(
                    group_obj,
                    &[
                        "displayName",
                        "display_name",
                        "groupId",
                        "group_id",
                        "name",
                        "id",
                    ],
                );
                for entry in buckets {
                    if let Some(obj) = entry.as_object()
                        && let Some(window) = parse_agy_usage_window(obj, group_name)
                    {
                        windows.push(window);
                    }
                }
            } else if let Some(window) = parse_agy_usage_window(group_obj, None) {
                windows.push(window);
            }
        }
    }
    if windows.is_empty() {
        return None;
    }
    let plan_type = data
        .as_object()
        .and_then(|obj| non_empty_str_field(obj, &["planType", "plan_type", "plan"]))
        .or_else(|| {
            value
                .as_object()
                .and_then(|obj| non_empty_str_field(obj, &["planType", "plan_type", "plan"]))
        })
        .map(ToOwned::to_owned);
    Some(ProviderLimitSnapshot {
        windows,
        plan_type,
        advisory: true,
        source: "antigravity/agy-usage".to_owned(),
        observed_at,
    })
}

fn non_empty_str_field<'a>(
    obj: &'a serde_json::Map<String, Value>,
    keys: &[&str],
) -> Option<&'a str> {
    keys.iter()
        .find_map(|key| obj.get(*key).and_then(Value::as_str))
        .map(str::trim)
        .filter(|value| !value.is_empty())
}

fn parse_agy_usage_window(
    obj: &serde_json::Map<String, Value>,
    group_name: Option<&str>,
) -> Option<ProviderLimitWindow> {
    let direct_name = non_empty_str_field(
        obj,
        &[
            "displayName",
            "display_name",
            "bucketId",
            "bucket_id",
            "name",
            "id",
        ],
    );
    let window_label = non_empty_str_field(obj, &["window"]);
    let name = match (direct_name, group_name, window_label) {
        (Some(name), _, _) => name.to_owned(),
        (None, Some(group), Some(window)) => format!("{group} ({window})"),
        (None, _, Some(window)) => window.to_owned(),
        (None, Some(group), None) => group.to_owned(),
        (None, None, None) => return None,
    };
    let used_percent = obj
        .get("remainingFraction")
        .or_else(|| obj.get("remaining_fraction"))
        .and_then(Value::as_f64)
        .filter(|fraction| fraction.is_finite())
        .map(|remaining| ((1.0 - remaining) * 100.0).clamp(0.0, 100.0));
    let resets_at = obj
        .get("resetTime")
        .or_else(|| obj.get("reset_time"))
        .and_then(|reset| {
            reset
                .as_str()
                .and_then(|raw| DateTime::parse_from_rfc3339(raw).ok())
                .map(|dt| dt.with_timezone(&Utc))
                .or_else(|| {
                    reset
                        .as_i64()
                        .and_then(|secs| DateTime::from_timestamp(secs, 0))
                })
        });
    let status = non_empty_str_field(obj, &["status"])
        .map(ToOwned::to_owned)
        .or_else(|| {
            obj.get("disabled")
                .and_then(Value::as_bool)
                .map(|disabled| {
                    if disabled {
                        "disabled".to_owned()
                    } else {
                        "allowed".to_owned()
                    }
                })
        });
    if used_percent.is_none() && resets_at.is_none() && status.is_none() {
        return None;
    }
    let window_duration_mins = obj
        .get("windowDurationMins")
        .or_else(|| obj.get("window_duration_mins"))
        .and_then(Value::as_u64)
        .or_else(|| window_label.and_then(parse_window_duration_mins));
    Some(ProviderLimitWindow {
        name,
        used_percent,
        window_duration_mins,
        resets_at,
        status,
    })
}

fn parse_window_duration_mins(raw: &str) -> Option<u64> {
    let normalized = raw.trim().to_ascii_lowercase();
    match normalized.as_str() {
        "weekly" | "1w" | "7d" => Some(10_080),
        "daily" | "1d" | "24h" => Some(1_440),
        _ => {
            let (digits, unit) = normalized.split_at(normalized.len().checked_sub(1)?);
            let value = digits.parse::<u64>().ok().filter(|&v| v > 0)?;
            match unit {
                "m" => Some(value),
                "h" => value.checked_mul(60),
                "d" => value.checked_mul(1_440),
                "w" => value.checked_mul(10_080),
                _ => None,
            }
        }
    }
}
