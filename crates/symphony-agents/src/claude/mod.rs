//! Claude Code's native stream-json adapter.

mod process;
mod session;

use std::{
    env, fs,
    io::Read,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    time::Duration,
};

use serde_json::{Value, json};
use symphony_core::{
    AccountClass, AccountObservation, AdapterBuildContext, Agent, AgentError, AgentFactory,
    ApprovalPolicy, Availability, BoxFuture, CapabilityStatus, ModelCapability, ModelId,
    NativeApproval, NativeSecurity, ProfileObservation, ProviderCapabilities, ProviderConfig,
    ProviderId, ReasoningEffort, RunContext, SandboxProbe, Session, WorktreeManager,
    WorktreeRecord, trusted_minimal_env, verify_native_sandbox,
};
use tempfile::TempDir;
use tokio::{process::Command, time::timeout};

use self::{process::Process, session::ClaudeSession};

const ISOLATION_REASON: &str = "Claude Code exposes sandbox status at initialize, but has no verified zero-turn invocation that executes Symphony's canary through the native tool sandbox";
const STARTUP_TIMEOUT: Duration = Duration::from_secs(20);

pub struct ClaudeAgentFactory;

impl AgentFactory for ClaudeAgentFactory {
    fn provider_id(&self) -> ProviderId {
        ProviderId::new("claude").expect("valid provider ID")
    }

    fn declared_capabilities(&self) -> ProviderCapabilities {
        use CapabilityStatus::Supported;
        let unattended = || CapabilityStatus::Unsupported {
            reason: "the unattended Claude Code session denies interactive requests".into(),
        };
        ProviderCapabilities {
            discovery: Supported,
            auth: Supported,
            model: Supported,
            effort: Supported,
            session_start: Supported,
            continuation: Supported,
            resume: Supported,
            streamed_output: Supported,
            tools: Supported,
            input_requests: unattended(),
            approval_requests: unattended(),
            usage: Supported,
            rate_limits: Supported,
            cancellation: Supported,
            teardown: Supported,
            live_messaging: CapabilityStatus::Unsupported {
                reason: "only controller-started turns are supported".into(),
            },
            read_only_sandbox: CapabilityStatus::Unknown {
                reason: ISOLATION_REASON.into(),
            },
        }
    }

    fn validate_static_policy(&self, config: &ProviderConfig) -> Result<(), AgentError> {
        if config.account_class != AccountClass::Subscription {
            return Err(authentication());
        }
        if config.approval_policy != ApprovalPolicy::Never {
            return Err(denied("Claude Code requires approval_policy: never"));
        }
        if config.command.len() != 1 {
            return Err(unsupported(
                "Claude Code command must contain only the executable",
            ));
        }
        Ok(())
    }

    fn validate_runtime(&self, config: &ProviderConfig) -> Result<(), AgentError> {
        executable(config).map(|_| ())
    }

    fn build(&self, ctx: AdapterBuildContext) -> Result<Box<dyn Agent>, AgentError> {
        Ok(Box::new(ClaudeAgent::new(ctx)?))
    }
}

enum SessionTarget<'a> {
    New(&'a str),
    Resume(&'a str),
}

struct ClaudeAgent {
    config: ProviderConfig,
    executable: PathBuf,
    worktree: Option<(WorktreeManager, WorktreeRecord)>,
    timeout: Duration,
}

impl ClaudeAgent {
    fn new(ctx: AdapterBuildContext) -> Result<Self, AgentError> {
        ClaudeAgentFactory.validate_static_policy(&ctx.provider_config)?;
        Ok(Self {
            executable: executable(&ctx.provider_config)?,
            config: ctx.provider_config,
            worktree: ctx.worktree,
            timeout: STARTUP_TIMEOUT,
        })
    }

    fn launch(
        &self,
        record: Option<&WorktreeRecord>,
        session: Option<SessionTarget<'_>>,
    ) -> Result<Process, AgentError> {
        let scratch = TempDir::new()
            .map_err(|_| transient("could not create Claude Code scratch directory"))?;
        let cwd = record.map_or(scratch.path(), |record| record.worktree_path.as_path());
        let deny_write = record
            .map(|record| vec![record.git_common_dir.as_path()])
            .unwrap_or_default();
        let worker_tmp = scratch.path().join("worker-tmp");
        fs::create_dir(&worker_tmp)
            .map_err(|_| transient("could not create Claude Code worker temp directory"))?;
        let settings_path = scratch.path().join("settings.json");
        let settings = json!({
            "disableAllHooks": true,
            "permissions": {"defaultMode": "dontAsk", "deny": ["WebFetch", "WebSearch", "Agent"]},
            "sandbox": {
                "enabled": true,
                "failIfUnavailable": true,
                "autoAllowBashIfSandboxed": true,
                "allowUnsandboxedCommands": false,
                "excludedCommands": [],
                "filesystem": {"disabled": false, "allowWrite": [], "denyWrite": deny_write},
                "network": {"allowedDomains": [], "allowLocalBinding": false,
                            "allowAllUnixSockets": false, "allowUnixSockets": []}
            }
        });
        fs::write(&settings_path, settings.to_string())
            .map_err(|_| transient("could not write Claude Code settings"))?;

        let home = env::var_os("HOME").ok_or_else(authentication)?;
        let user = env::var_os("USER").ok_or_else(authentication)?;
        let mut command = Command::new(&self.executable);
        command
            .current_dir(cwd)
            .env_clear()
            .envs(trusted_minimal_env(Some(Path::new(&home)), None))
            .env("USER", user)
            .env("CLAUDE_CODE_TMPDIR", worker_tmp)
            .env("DISABLE_TELEMETRY", "1")
            .env("DISABLE_AUTOUPDATER", "1")
            .args([
                "-p",
                "--input-format",
                "stream-json",
                "--output-format",
                "stream-json",
                "--verbose",
                "--safe-mode",
                "--setting-sources",
                "",
                "--strict-mcp-config",
                "--permission-mode",
                "dontAsk",
                "--permission-prompts",
                "none",
                "--settings",
            ])
            .arg(settings_path)
            .args(["--model", self.config.model.as_str(), "--json-schema"])
            .arg(
                json!({
                    "type": "object",
                    "properties": {
                        "status": {"type": "string", "enum": ["continue", "ready_for_review", "blocked"]},
                        "summary": {"type": "string", "minLength": 1, "maxLength": 4096}
                    },
                    "required": ["status", "summary"],
                    "additionalProperties": false
                })
                .to_string(),
            );
        if let Some(effort) = self.config.effort {
            command.args(["--effort", effort.as_str()]);
        }
        match session {
            Some(SessionTarget::New(id)) => {
                command.args(["--session-id", id]);
            }
            Some(SessionTarget::Resume(id)) => {
                command.args(["--resume", id]);
            }
            None => {}
        }
        Process::spawn(command, scratch)
    }

    async fn initialize(&self, process: &mut Process) -> Result<Availability, AgentError> {
        process
            .send(control("init", json!({"subtype": "initialize"})))
            .await?;
        let init = control_reply(process, "init").await?;
        let account = &init["account"];
        if account["subscriptionType"]
            .as_str()
            .is_none_or(str::is_empty)
            || !matches!(account["apiProvider"].as_str(), Some("firstParty"))
        {
            return Err(authentication());
        }
        if init["sandbox_enabled"] != true || init["current_permission_mode"] != "dontAsk" {
            return Err(denied(
                "Claude Code did not confirm sandbox enabled and dontAsk",
            ));
        }
        let models = models(&init)?;
        let selected = models
            .iter()
            .find(|model| model.id == self.config.model)
            .ok_or_else(|| {
                unsupported("configured Claude Code model is absent from initialize catalog")
            })?;
        if self
            .config
            .effort
            .is_some_and(|effort| !selected.supported_efforts.contains(&effort))
        {
            return Err(unsupported(
                "configured Claude Code effort is absent from the model catalog",
            ));
        }
        Ok(Availability {
            provider: self.provider_id(),
            account: AccountObservation::Observed(AccountClass::Subscription),
            models: Some(models),
            effective_profile: ProfileObservation::Unavailable {
                reason: ISOLATION_REASON.into(),
            },
            app_server_capability: CapabilityStatus::Unsupported {
                reason: "Claude Code uses stream-json".into(),
            },
            capabilities: ClaudeAgentFactory.declared_capabilities(),
            rate_limit_reset_at: None,
        })
    }

    async fn open_protocol(
        &self,
        context: RunContext,
        resume: Option<&str>,
    ) -> Result<Box<dyn Session>, AgentError> {
        let (manager, record) = self
            .worktree
            .as_ref()
            .ok_or_else(|| denied("no registered worktree bound to Claude Code"))?;
        manager
            .revalidate_worktree(record)
            .map_err(|err| denied(err.to_string()))?;
        let execution = &context.execution;
        if context.worktree_path != record.worktree_path
            || context.task_id != record.task_id
            || context.base_commit.as_deref() != Some(&record.base_commit)
            || execution.provider != self.provider_id()
            || execution.model != self.config.model
            || execution.effort != self.config.effort
            || execution.profile != self.config.profile
            || execution.account_class != self.config.account_class
            || execution.approval_policy != self.config.approval_policy
            || context.read_only
            || !self.config.authorized
        {
            return Err(denied(
                "Claude Code run context differs from the authorized worktree or settings",
            ));
        }

        let id = match resume {
            Some(id) if valid_session_id(id) => id.to_owned(),
            Some(_) => return Err(unsupported("Claude Code resume requires a session UUID")),
            None => new_session_id()?,
        };
        let target = if resume.is_some() {
            SessionTarget::Resume(&id)
        } else {
            SessionTarget::New(&id)
        };
        let mut process = self.launch(Some(record), Some(target))?;
        let started = timeout(self.timeout, self.initialize(&mut process))
            .await
            .unwrap_or_else(|_| Err(transient("Claude Code session startup timed out")));
        match started {
            Ok(_) => Ok(Box::new(ClaudeSession::new(
                process,
                id,
                context.generation,
                self.timeout,
            ))),
            Err(err) => {
                process.close(true).await?;
                Err(err)
            }
        }
    }
}

impl Agent for ClaudeAgent {
    fn provider_id(&self) -> ProviderId {
        ClaudeAgentFactory.provider_id()
    }

    fn native_security(&self) -> NativeSecurity {
        NativeSecurity {
            approval: Some(NativeApproval {
                mechanism: "Claude Code dontAsk and permission-prompts none",
                policy: ApprovalPolicy::Never,
            }),
            isolation_mechanism: "Claude Code native tool sandbox",
            isolation: CapabilityStatus::Unknown {
                reason: ISOLATION_REASON.into(),
            },
        }
    }

    fn sandbox_probe_command(
        &self,
        _probe: SandboxProbe<'_>,
    ) -> Result<std::process::Command, AgentError> {
        Err(unsupported(ISOLATION_REASON))
    }

    fn discover(&self) -> BoxFuture<'_, Result<Availability, AgentError>> {
        Box::pin(async {
            let mut process = self.launch(None, None)?;
            let result = timeout(self.timeout, self.initialize(&mut process))
                .await
                .unwrap_or_else(|_| Err(transient("Claude Code discovery timed out")));
            process.close(true).await?;
            result
        })
    }

    fn open(&self, context: RunContext) -> BoxFuture<'_, Result<Box<dyn Session>, AgentError>> {
        Box::pin(async move {
            verify_native_sandbox(
                self,
                &self.config.security_policy(),
                Some(&context.worktree_path),
                context.read_only,
            )
            .await?;
            self.open_protocol(context, None).await
        })
    }
}

fn executable(config: &ProviderConfig) -> Result<PathBuf, AgentError> {
    let path = config
        .command
        .first()
        .filter(|value| !value.is_empty())
        .map(Path::new)
        .ok_or_else(|| unsupported("empty Claude Code command"))?;
    let candidates: Vec<_> = if path.components().count() == 1 {
        env::var_os("PATH")
            .map(|paths| env::split_paths(&paths).map(|dir| dir.join(path)).collect())
            .unwrap_or_default()
    } else {
        vec![path.to_owned()]
    };
    candidates
        .into_iter()
        .filter_map(|candidate| fs::canonicalize(candidate).ok())
        .find(|path| {
            path.metadata()
                .is_ok_and(|meta| meta.is_file() && meta.permissions().mode() & 0o111 != 0)
        })
        .ok_or_else(|| unsupported("configured Claude Code executable is unavailable"))
}

fn models(init: &Value) -> Result<Vec<ModelCapability>, AgentError> {
    let entries = init["models"]
        .as_array()
        .ok_or_else(|| protocol("missing Claude Code model catalog"))?;
    let mut models = Vec::new();
    for entry in entries {
        let supported_efforts: Vec<ReasoningEffort> = entry["supportedEffortLevels"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|level| serde_json::from_value(level.clone()).ok())
            .collect();
        for key in ["value", "resolvedModel"] {
            if let Some(id) = entry[key].as_str().and_then(ModelId::new)
                && !models.iter().any(|model: &ModelCapability| model.id == id)
            {
                models.push(ModelCapability {
                    id,
                    supported_efforts: supported_efforts.clone(),
                });
            }
        }
    }
    Ok(models)
}

fn valid_session_id(value: &str) -> bool {
    value.len() == 36
        && value.bytes().enumerate().all(|(index, byte)| match index {
            8 | 13 | 18 | 23 => byte == b'-',
            _ => byte.is_ascii_hexdigit(),
        })
}

fn new_session_id() -> Result<String, AgentError> {
    let mut bytes = [0; 16];
    fs::File::open("/dev/urandom")
        .and_then(|mut source| source.read_exact(&mut bytes))
        .map_err(|_| transient("could not generate a Claude Code session UUID"))?;
    // RFC 9562 UUIDv4 layout.
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    let hex = format!("{:032x}", u128::from_be_bytes(bytes));
    Ok(format!(
        "{}-{}-{}-{}-{}",
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..]
    ))
}

fn control(id: &str, payload: Value) -> Value {
    json!({"type": "control_request", "request_id": id, "request": payload})
}

async fn control_reply(process: &mut Process, id: &str) -> Result<Value, AgentError> {
    loop {
        let frame = process.read().await?;
        let response = &frame["response"];
        if frame["type"] == "control_response" && response["request_id"] == id {
            return if response["subtype"] == "success" {
                Ok(response["response"].clone())
            } else {
                Err(session::classify(
                    response["error"].as_str().unwrap_or_default(),
                ))
            };
        }
        if let Some(error) = session::rate_limit(&frame) {
            return Err(error);
        }
    }
}

fn transient(message: impl Into<String>) -> AgentError {
    AgentError::Transient {
        message: message.into(),
    }
}
fn denied(message: impl Into<String>) -> AgentError {
    AgentError::PermissionDenied {
        message: message.into(),
    }
}
fn unsupported(message: impl Into<String>) -> AgentError {
    AgentError::Unsupported {
        message: message.into(),
    }
}
fn protocol(message: impl Into<String>) -> AgentError {
    AgentError::ProtocolMismatch {
        message: message.into(),
    }
}
fn authentication() -> AgentError {
    AgentError::Authentication {
        message: "Claude Code requires a first-party Claude subscription login".into(),
    }
}

#[cfg(test)]
#[path = "../../tests/support/claude_contract.rs"]
mod tests;
