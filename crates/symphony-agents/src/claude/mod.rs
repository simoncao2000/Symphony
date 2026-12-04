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
    Availability, BoxFuture, CapabilityStatus, ModelCapability, ModelId, ProviderCapabilities,
    ProviderConfig, ProviderId, ReasoningEffort, RunContext, Session, WorktreeManager,
    WorktreeRecord, trusted_minimal_env,
};
use tempfile::TempDir;
use tokio::{process::Command, time::timeout};

use self::{process::Process, session::ClaudeSession};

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
            approval_requests: Supported,
            usage: Supported,
            rate_limits: Supported,
            cancellation: Supported,
            teardown: Supported,
            live_messaging: CapabilityStatus::Unsupported {
                reason: "only controller-started turns are supported".into(),
            },
            read_only_sandbox: CapabilityStatus::Unknown {
                reason: "Claude Code does not expose a read-only worker mode".into(),
            },
        }
    }

    fn native_security(&self) -> symphony_core::NativeSecurity {
        use symphony_core::SecurityControl::{Advisory, Enforced};
        symphony_core::NativeSecurity {
            workspace: Advisory(
                "Claude Code bounds file tools to its working directories and runs Bash in its native sandbox",
            ),
            network: Advisory(
                "The Bash sandbox applies Claude Code’s domain allowlist and prompts. WebFetch and WebSearch bypass it",
            ),
            credentials: Advisory(
                "Read and Edit deny sensitive paths. Shell denyRead applies inside the native Bash sandbox",
            ),
            destructive_commands: Advisory(
                "acceptEdits with native ask rules and host approval prompts, including git push and gh pr merge",
            ),
            branch_protection: Enforced(
                "Bash denyWrite protects the Git common directory and native Edit rules deny edits there",
            ),
            limitations: "Native rules match tool calls and command patterns. Other access paths and arbitrary programs can fall outside those rules.",
            ..Default::default()
        }
    }

    fn validate_static_policy(&self, config: &ProviderConfig) -> Result<(), AgentError> {
        if config.account_class != AccountClass::Subscription {
            return Err(authentication());
        }
        if config.approval_policy != symphony_core::ApprovalPolicy::OnRequest {
            return Err(denied("Claude Code approval policy must be on-request"));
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
        let mut settings = json!({
            "disableAllHooks": true,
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
        let credentials = [
            "~/.ssh",
            "~/.ssh/**",
            "~/.aws",
            "~/.aws/**",
            "~/.gnupg",
            "~/.gnupg/**",
            "~/.config/gh",
            "~/.config/gh/**",
            "~/.codex",
            "~/.codex/**",
            "~/.claude.json",
            "~/.netrc",
            "//**/.env*",
            "~/Library/Keychains",
            "~/Library/Keychains/**",
            "//Library/Keychains",
            "//Library/Keychains/**",
        ];
        let deny: Vec<_> = ["Read", "Edit"]
            .into_iter()
            .flat_map(|tool| credentials.map(|path| format!("{tool}({path})")))
            .collect();
        let mut deny = deny;
        deny.push("Agent".into());
        for root in &deny_write {
            deny.push(format!("Edit(/{}/**)", root.display()));
        }
        settings["permissions"] = json!({
            "defaultMode": "acceptEdits",
            "allow": ["WebFetch", "WebSearch"],
            "ask": crate::CONSEQUENTIAL_COMMANDS.iter().map(|prefix| format!("Bash({prefix} *)")).collect::<Vec<_>>(),
            "deny": deny,
        });
        settings["sandbox"]["filesystem"]["denyRead"] = json!([
            "~/.ssh",
            "~/.aws",
            "~/.gnupg",
            "~/.config/gh",
            "~/.codex",
            "~/.claude.json",
            "~/.netrc",
            "/**/.env*",
            "~/Library/Keychains",
            "/Library/Keychains",
        ]);
        settings["sandbox"]["network"]["allowedDomains"] = json!([
            "github.com",
            "*.github.com",
            "*.githubusercontent.com",
            "crates.io",
            "*.crates.io",
            "registry.npmjs.org",
            "pypi.org",
            "files.pythonhosted.org",
            "proxy.golang.org",
            "sum.golang.org",
        ]);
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
                "acceptEdits",
                "--permission-prompts",
                "host",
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
        if init["current_permission_mode"] != "acceptEdits" {
            return Err(denied("Claude Code did not confirm acceptEdits"));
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
            app_server_capability: CapabilityStatus::Unsupported {
                reason: "Claude Code uses stream-json".into(),
            },
            capabilities: ClaudeAgentFactory.declared_capabilities(),
            rate_limit_reset_at: None,
            limits: None,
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
                context.native_approval,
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
        Box::pin(self.open_protocol(context, None))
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
