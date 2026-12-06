//! Private Codex App Server sessions for the Phase 1 worker.

mod session;
mod stdio;
mod wire;

use std::{
    collections::HashSet,
    env, fs, io,
    path::{Path, PathBuf},
    time::Duration,
};

use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::{Value, json};
use symphony_core::{
    agent::{
        AdapterBuildContext, Agent, AgentError, AgentFactory, RunContext, Session, SessionEvent,
        UsageCoverage,
    },
    interaction::ExecutionMode,
    journal::{Journal, JournalError},
    policy::{
        AccountClass, AccountObservation, AuthorizationError, AuthorizedExecution, Availability,
        CapabilityStatus, ModelCapability, ModelId, ProviderCapabilities, ProviderId,
        REQUIRED_PROFILE_NAME, authorize_provider_evidence,
    },
    tracker::BoxFuture,
    workflow::{ProviderConfig, WorkflowConfig},
    worktree::{WorktreeManager, WorktreeRecord, trusted_minimal_env},
};
use tempfile::TempDir;
use tokio::{process::Command, time::timeout};

use self::{
    session::CodexSession,
    stdio::{Notice, Stdio},
    wire::{RateLimits, ThreadNotice, ThreadReply, decode, protocol, retry},
};

const STARTUP_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_MODEL_PAGES: usize = 32;
const GIT_ENV: [(&str, &str); 8] = [
    ("GIT_CONFIG_NOSYSTEM", "1"),
    ("GIT_CONFIG_GLOBAL", "/dev/null"),
    ("GIT_TERMINAL_PROMPT", "0"),
    ("GIT_CONFIG_KEY_0", "core.hooksPath"),
    ("GIT_CONFIG_VALUE_0", "/dev/null"),
    ("GIT_CONFIG_KEY_1", "core.fsmonitor"),
    ("GIT_CONFIG_VALUE_1", "false"),
    ("PATH", "/usr/bin:/bin"),
];

/// One configured Codex provider. A discovery-only adapter can be bound to one
/// Milestone C worktree record before opening a session.
pub struct CodexAgent {
    provider_config: ProviderConfig,
    executable: PathBuf,
    auth_file: Option<PathBuf>,
    worktree: Option<(WorktreeManager, WorktreeRecord)>,
    timeout: Duration,
}

impl CodexAgent {
    /// Resolve the operator-configured executable against the controller PATH.
    /// An optional operator-authorized Codex auth file is copied into private,
    /// ephemeral storage. The child receives no ambient credentials.
    pub fn new(config: WorkflowConfig, auth_file: Option<PathBuf>) -> Result<Self, AgentError> {
        let provider_config = config
            .codex()
            .cloned()
            .ok_or_else(|| unsupported("workflow does not configure provider `codex`"))?;
        Self::from_provider_config(provider_config, auth_file)
    }

    pub fn from_provider_config(
        provider_config: ProviderConfig,
        auth_file: Option<PathBuf>,
    ) -> Result<Self, AgentError> {
        let executable = resolve_command(provider_config.command.first().map(String::as_str))?;
        Ok(Self {
            provider_config,
            executable,
            auth_file,
            worktree: None,
            timeout: STARTUP_TIMEOUT,
        })
    }

    pub fn with_worktree(mut self, manager: WorktreeManager, record: WorktreeRecord) -> Self {
        self.worktree = Some((manager, record));
        self
    }

    /// Set the startup and individual RPC deadline. Turn inactivity is owned by the worker.
    pub fn with_rpc_timeout(mut self, duration: Duration) -> Self {
        self.timeout = duration;
        self
    }

    fn launch(
        &self,
        worktree: Option<&WorktreeRecord>,
        writable_worktree: bool,
    ) -> Result<(Stdio, LaunchPolicy), AgentError> {
        let root = TempDir::new().map_err(local_io)?;
        let private = fs::canonicalize(root.path()).map_err(local_io)?;
        let home = private.join("home");
        let codex_home = home.join(".codex");
        let tmp = private.join("tmp");
        let empty = private.join("work");
        fs::create_dir(&home)
            .and_then(|()| fs::create_dir(&tmp))
            .and_then(|()| fs::create_dir(&empty))
            .map_err(local_io)?;
        let cwd = worktree.map_or(empty, |record| record.worktree_path.clone());
        let mut worktree_tmp_guard = if writable_worktree && let Some(record) = worktree {
            let wt_tmp = record.worktree_path.join(".symphony-tmp");
            match fs::symlink_metadata(&wt_tmp) {
                Ok(meta) if meta.file_type().is_symlink() => {
                    return Err(denied("worktree temp directory must not be a symlink"));
                }
                Ok(meta) if !meta.is_dir() => {
                    return Err(denied("worktree temp path is not a directory"));
                }
                Ok(_) => {}
                Err(err) if err.kind() == io::ErrorKind::NotFound => {
                    fs::create_dir(&wt_tmp).map_err(local_io)?;
                }
                Err(err) => return Err(local_io(err)),
            }
            let guard = WorktreeTmpGuard(Some(wt_tmp));
            #[cfg(unix)]
            if let Some(path) = &guard.0 {
                use std::os::unix::fs::PermissionsExt;
                fs::set_permissions(path, fs::Permissions::from_mode(0o700)).map_err(local_io)?;
            }
            guard
        } else {
            WorktreeTmpGuard(None)
        };
        let git_exclude = if worktree_tmp_guard.0.is_some() {
            let exclude_path = private.join("git-exclude");
            fs::write(&exclude_path, "/.symphony-tmp/\n").map_err(local_io)?;
            Some(exclude_path)
        } else {
            None
        };
        fs::create_dir(&codex_home).map_err(local_io)?;
        let rules = codex_home.join("rules");
        fs::create_dir(&rules).map_err(local_io)?;
        let mut text = String::new();
        for prefix in crate::CONSEQUENTIAL_COMMANDS {
            let pattern: Vec<&str> = prefix.split_ascii_whitespace().collect();
            text.push_str(&format!(
                "prefix_rule(pattern={pattern:?}, decision=\"prompt\")\n"
            ));
        }
        fs::write(rules.join("symphony.rules"), text).map_err(local_io)?;
        use std::{io::Write, os::unix::fs::OpenOptionsExt};
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(codex_home.join("config.toml"))
            .map_err(local_io)?;
        writeln!(
            file,
            r#"approval_policy = "on-request"
allow_login_shell = false

[features]
plugins = false
apps = false
remote_plugin = false
tool_suggest = false

[mcp_servers]

[shell_environment_policy]
inherit = "none"

[shell_environment_policy.set]"#
        )
        .map_err(local_io)?;
        for (key, value) in GIT_ENV {
            writeln!(file, "{key} = \"{value}\"").map_err(local_io)?;
        }
        if let (Some(wt_tmp), Some(exclude_path)) = (&worktree_tmp_guard.0, &git_exclude) {
            let wt_tmp_toml = toml_basic_string(wt_tmp)?;
            let exclude_toml = toml_basic_string(exclude_path)?;
            writeln!(file, "GIT_CONFIG_COUNT = \"3\"").map_err(local_io)?;
            writeln!(file, "GIT_CONFIG_KEY_2 = \"core.excludesFile\"").map_err(local_io)?;
            writeln!(file, "GIT_CONFIG_VALUE_2 = {exclude_toml}").map_err(local_io)?;
            writeln!(file, "TMPDIR = {wt_tmp_toml}").map_err(local_io)?;
            writeln!(file, "TEMP = {wt_tmp_toml}").map_err(local_io)?;
            writeln!(file, "TMP = {wt_tmp_toml}").map_err(local_io)?;
        } else {
            writeln!(file, "GIT_CONFIG_COUNT = \"2\"").map_err(local_io)?;
        }
        if let Some(path) = &self.auth_file {
            copy_auth(path, &codex_home.join("auth.json"))?;
        }
        let mut command = Command::new(&self.executable);
        command
            .args(&self.provider_config.command[1..])
            .current_dir(&cwd)
            .env_clear()
            .envs(trusted_minimal_env(Some(&home), Some(&codex_home)))
            .env("TMPDIR", tmp);
        let policy = LaunchPolicy { cwd, codex_home };
        let stdio = Stdio::spawn(command, root, worktree_tmp_guard.0.clone(), self.timeout)?;
        worktree_tmp_guard.disarm();
        Ok((stdio, policy))
    }

    async fn handshake(
        &self,
        stdio: &mut Stdio,
        policy: &LaunchPolicy,
    ) -> Result<(Availability, AuthorizedExecution), AgentError> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Initialize {
            codex_home: PathBuf,
        }

        let init: Initialize = decode(
            stdio
                .call(
                    "initialize",
                    json!({
                        "clientInfo": {"name": "symphony", "version": env!("CARGO_PKG_VERSION")}
                    }),
                )
                .await?,
            "initialize",
        )?;
        if init.codex_home != policy.codex_home {
            return Err(denied("App Server did not use the private Codex home"));
        }
        stdio.initialized().await?;

        let account = stdio
            .call("account/read", json!({"refreshToken": false}))
            .await?;
        let account = match account["account"]["type"].as_str() {
            Some("chatgpt") => AccountObservation::Observed(AccountClass::ChatGpt),
            Some("apiKey") => AccountObservation::Observed(AccountClass::ApiKey),
            Some(other) => AccountObservation::Observed(AccountClass::Unknown(other.into())),
            None => AccountObservation::Unavailable {
                reason: "no authenticated account".into(),
            },
        };

        let models = models(stdio).await?;
        let codex_id = ProviderId::codex();
        let mut availability = Availability {
            provider: codex_id.clone(),
            account,
            models: Some(models),
            app_server_capability: CapabilityStatus::Supported,
            capabilities: ProviderCapabilities::codex_observed(),
            rate_limit_reset_at: None,
            limits: None,
        };
        let authorized = authorize_provider_evidence(
            &codex_id,
            &self.provider_config,
            ExecutionMode::Auto,
            &availability,
        )
        .map_err(authorization)?;
        match stdio.call("account/rateLimits/read", Value::Null).await {
            Ok(value) => {
                let now = Utc::now();
                let limits: RateLimits = decode(value, "account/rateLimits/read")?;
                let snapshot = limits.to_limit_snapshot("codex/account/rateLimits/read", now);
                availability.limits = snapshot.clone();
                let (limited, reset_at) = limits.active(now);
                if limited {
                    availability.rate_limit_reset_at = reset_at.map(|reset| reset.to_rfc3339());
                    if let Err(err) = authorize_provider_evidence(
                        &codex_id,
                        &self.provider_config,
                        ExecutionMode::Auto,
                        &availability,
                    ) {
                        let mut mapped = authorization(err);
                        if let AgentError::RateLimited {
                            limits: ref mut err_limits,
                            ..
                        } = mapped
                        {
                            *err_limits = snapshot.map(Box::new);
                        }
                        return Err(mapped);
                    }
                    return Err(AgentError::RateLimited {
                        reset_at,
                        message: "Codex account limit reached".into(),
                        limits: snapshot.map(Box::new),
                    });
                }
            }
            Err(AgentError::Unsupported { message }) => {
                availability.capabilities.rate_limits =
                    CapabilityStatus::Unsupported { reason: message };
            }
            Err(error) => return Err(error),
        }
        if stdio.denied_during_discovery() {
            return Err(denied(
                "Codex requested operator interaction during discovery",
            ));
        }
        Ok((availability, authorized))
    }

    async fn open_session(&self, context: RunContext) -> Result<CodexSession, AgentError> {
        let (manager, record) = self
            .worktree
            .as_ref()
            .ok_or_else(|| denied("no registered worktree bound to Codex"))?;
        manager
            .revalidate_worktree(record)
            .map_err(|error| denied(error.to_string()))?;
        if context.worktree_path != record.worktree_path
            || context.task_id != record.task_id
            || context.base_commit.as_deref() != Some(&record.base_commit)
        {
            return Err(denied("run context does not match the registered worktree"));
        }
        let (mut stdio, policy) = self.launch(Some(record), !context.read_only)?;
        let result = timeout(self.timeout, async {
            let (_, authorized) = self.handshake(&mut stdio, &policy).await?;
            if authorized != context.execution {
                return Err(denied(
                    "fresh Codex authorization differs from the run context",
                ));
            }
            let effort = authorized
                .effort
                .ok_or_else(|| unsupported("Codex requires an explicit reasoning effort"))?;
            let approval = authorized.approval_policy.to_string();
            let mut thread_start_params = json!({
                "cwd": policy.cwd, "ephemeral": true, "approvalPolicy": approval, "approvalsReviewer": "user",
                "model": authorized.model, "modelProvider": "openai",
                "config": {"model_reasoning_effort": effort}
            });
            if context.read_only {
                thread_start_params["sandbox"] = json!("read-only");
            } else {
                thread_start_params["sandbox"] = json!("workspace-write");
                thread_start_params["config"]["sandbox_workspace_write"] = json!({
                    "network_access": true,
                    "exclude_tmpdir_env_var": true,
                    "exclude_slash_tmp": true,
                });
            }
            let reply: ThreadReply = decode(
                stdio.call("thread/start", thread_start_params).await?,
                "thread/start",
            )?;
            let sandbox_ok = if context.read_only {
                reply.sandbox.get("type").and_then(|v| v.as_str()) == Some("readOnly")
                    && reply.sandbox.get("networkAccess") == Some(&json!(false))
            } else {
                reply.sandbox
                    == json!({"type": "workspaceWrite", "writableRoots": [],
                    "networkAccess": true, "excludeTmpdirEnvVar": true, "excludeSlashTmp": true})
            };
            if reply.cwd != policy.cwd
                || reply.thread.cwd != policy.cwd
                || !reply.thread.ephemeral
                || reply.approval_policy != approval
                || reply.model != authorized.model.as_str()
                || reply.model_provider != "openai"
                || reply.reasoning_effort != effort.as_str()
                || !sandbox_ok
            {
                return Err(denied(
                    "thread/start did not confirm the authorized thread configuration",
                ));
            }
            loop {
                match stdio.next().await? {
                    Notice::Notification { method, params } if method == "thread/started" => {
                        let notice: ThreadNotice = decode(params, &method)?;
                        if reply.thread.id.is_empty()
                            || notice.thread.id != reply.thread.id
                            || notice.thread.cwd != policy.cwd
                            || !notice.thread.ephemeral
                        {
                            return Err(protocol("thread/started does not match thread/start"));
                        }
                        return Ok(reply.thread.id);
                    }
                    Notice::Denied { method, .. } => return Err(denied(method)),
                    Notice::Notification { .. } => {}
                }
            }
        })
        .await
        .unwrap_or_else(|_| Err(retry("App Server session startup timed out")));
        match result {
            Ok(thread_id) => {
                stdio.set_native_approval(context.native_approval);
                let turn_worktree = (!context.read_only).then_some(context.worktree_path);
                Ok(CodexSession::new(
                    stdio,
                    thread_id,
                    context.generation,
                    context.execution,
                    turn_worktree,
                ))
            }
            Err(error) => {
                stdio.close().await?;
                Err(error)
            }
        }
    }
}

impl Agent for CodexAgent {
    fn provider_id(&self) -> ProviderId {
        ProviderId::codex()
    }

    fn discover(&self) -> BoxFuture<'_, Result<Availability, AgentError>> {
        Box::pin(async {
            let (mut stdio, policy) = self.launch(None, false)?;
            let result = timeout(self.timeout, self.handshake(&mut stdio, &policy))
                .await
                .unwrap_or_else(|_| Err(retry("App Server discovery timed out")));
            stdio.close().await?;
            result.map(|(availability, _)| availability)
        })
    }

    fn open(&self, context: RunContext) -> BoxFuture<'_, Result<Box<dyn Session>, AgentError>> {
        Box::pin(async move { Ok(Box::new(self.open_session(context).await?) as Box<dyn Session>) })
    }
}

/// Factory registering the native Codex App Server adapter in `AdapterRegistry`.
#[derive(Debug, Default, Clone, Copy)]
pub struct CodexAgentFactory;

impl AgentFactory for CodexAgentFactory {
    fn provider_id(&self) -> ProviderId {
        ProviderId::codex()
    }

    fn declared_capabilities(&self) -> ProviderCapabilities {
        ProviderCapabilities::codex_observed()
    }

    fn native_security(&self) -> symphony_core::NativeSecurity {
        use symphony_core::SecurityControl::{Advisory, Enforced};
        symphony_core::NativeSecurity {
            workspace: Enforced(
                "Codex OS workspace-write sandbox limits ordinary writes to the task worktree",
            ),
            network: Advisory("Network allowed, unrestricted"),
            credentials: Advisory(
                "Private Codex home and stripped child environment. Workspace-write allows host reads",
            ),
            destructive_commands: Advisory(
                "App Server on-request and native prefix rules, including git push and gh pr merge",
            ),
            branch_protection: Enforced(
                "Workspace-write blocks ordinary writes to shared Git refs outside the task worktree",
            ),
            limitations: "Workspace-write allows host reads. Native prefix rules cover recognized commands. An approved escalation may run outside the sandbox.",
            ..Default::default()
        }
    }

    fn validate_static_policy(&self, config: &ProviderConfig) -> Result<(), AgentError> {
        if config.account_class != AccountClass::ChatGpt {
            return Err(AgentError::Authentication {
                message: format!(
                    "codex requires `chatgpt` account_class, got `{}`",
                    config.account_class
                ),
            });
        }
        if config.effort.is_none() {
            return Err(unsupported("codex requires an explicit reasoning effort"));
        }
        if config.profile.as_str() != REQUIRED_PROFILE_NAME {
            return Err(denied(format!(
                "codex profile `{}` does not match required profile `{REQUIRED_PROFILE_NAME}`",
                config.profile
            )));
        }
        if config.approval_policy != symphony_core::ApprovalPolicy::OnRequest {
            return Err(denied(format!(
                "codex approval_policy `{}` must be on-request",
                config.approval_policy
            )));
        }
        Ok(())
    }

    fn validate_runtime(&self, config: &ProviderConfig) -> Result<(), AgentError> {
        let _ = resolve_command(config.command.first().map(String::as_str))?;
        Ok(())
    }

    fn build(&self, ctx: AdapterBuildContext) -> Result<Box<dyn Agent>, AgentError> {
        self.validate_static_policy(&ctx.provider_config)?;
        let mut agent = CodexAgent::from_provider_config(ctx.provider_config, ctx.auth_file)?;
        if let Some((manager, record)) = ctx.worktree {
            agent = agent.with_worktree(manager, record);
        }
        Ok(Box::new(agent))
    }
}

struct LaunchPolicy {
    cwd: PathBuf,
    codex_home: PathBuf,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Page<T> {
    data: Vec<T>,
    next_cursor: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Model {
    model: ModelId,
    supported_reasoning_efforts: Vec<Effort>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Effort {
    reasoning_effort: String,
}

async fn models(stdio: &mut Stdio) -> Result<Vec<ModelCapability>, AgentError> {
    let mut cursor = None;
    let mut visited = HashSet::new();
    let mut models = Vec::new();
    for _ in 0..MAX_MODEL_PAGES {
        let page: Page<Model> = decode(
            stdio
                .call("model/list", json!({"cursor": cursor, "limit": 25}))
                .await?,
            "model/list",
        )?;
        models.extend(page.data.into_iter().map(|model| {
            ModelCapability {
                id: model.model,
                supported_efforts: model
                    .supported_reasoning_efforts
                    .into_iter()
                    .filter_map(|effort| {
                        serde_json::from_value(json!(effort.reasoning_effort)).ok()
                    })
                    .collect(),
            }
        }));
        let Some(next) = page.next_cursor else {
            return Ok(models);
        };
        if !visited.insert(next.clone()) {
            break;
        }
        cursor = Some(next);
    }
    Err(protocol(
        "model/list exceeded bounded pagination or repeated a cursor",
    ))
}

fn resolve_command(command: Option<&str>) -> Result<PathBuf, AgentError> {
    let path = Path::new(
        command
            .filter(|s| !s.is_empty())
            .ok_or_else(|| unsupported("empty Codex command"))?,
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
        .ok_or_else(|| unsupported("configured Codex executable is unavailable"))
}

fn copy_auth(source: &Path, target: &Path) -> Result<(), AgentError> {
    use std::{
        io::{Read, Write},
        os::unix::fs::{OpenOptionsExt, PermissionsExt},
    };
    const MAX_AUTH_BYTES: u64 = 256 * 1024;
    let read = || -> io::Result<()> {
        let metadata = fs::symlink_metadata(source)?;
        if !metadata.is_file()
            || metadata.permissions().mode() & 0o077 != 0
            || metadata.len() > MAX_AUTH_BYTES
        {
            return Err(io::Error::other(
                "auth file must be private, regular and bounded",
            ));
        }
        let file = fs::File::open(source)?;
        let mut contents = Vec::new();
        file.take(MAX_AUTH_BYTES + 1).read_to_end(&mut contents)?;
        if contents.len() as u64 > MAX_AUTH_BYTES {
            return Err(io::Error::other("auth file exceeds size limit"));
        }
        fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(target)?
            .write_all(&contents)
    };
    read().map_err(|error| AgentError::Authentication {
        message: format!("cannot load authorized Codex auth file: {error}"),
    })
}

struct WorktreeTmpGuard(Option<PathBuf>);

impl WorktreeTmpGuard {
    fn disarm(&mut self) {
        self.0 = None;
    }
}

impl Drop for WorktreeTmpGuard {
    fn drop(&mut self) {
        if let Some(path) = self.0.take()
            && fs::symlink_metadata(&path)
                .is_ok_and(|meta| meta.is_dir() && !meta.file_type().is_symlink())
        {
            let _ = fs::remove_dir_all(&path);
        }
    }
}

fn toml_basic_string(path: &Path) -> Result<String, AgentError> {
    let text = path
        .to_str()
        .ok_or_else(|| denied("worktree path is not valid UTF-8"))?;
    let encoded = serde_json::to_string(text)
        .map_err(|err| retry(format!("TOML path encode failed: {err}")))?;
    // TOML v1.0 forbids unescaped DEL (U+007F) in basic strings.
    Ok(encoded.replace('\x7f', "\\u007f"))
}

fn local_io(error: io::Error) -> AgentError {
    retry(format!("private Codex home setup failed: {error}"))
}

fn unsupported(message: impl ToString) -> AgentError {
    AgentError::Unsupported {
        message: message.to_string(),
    }
}

fn denied(message: impl Into<String>) -> AgentError {
    AgentError::PermissionDenied {
        message: message.into(),
    }
}

fn authorization(error: AuthorizationError) -> AgentError {
    let message = error.to_string();
    match error {
        AuthorizationError::AccountUnavailable { .. }
        | AuthorizationError::UnauthorizedAccountClass { .. } => {
            AgentError::Authentication { message }
        }
        AuthorizationError::RateLimited { reset_at } => AgentError::RateLimited {
            reset_at: DateTime::parse_from_rfc3339(&reset_at)
                .ok()
                .map(|time| time.to_utc()),
            message,
            limits: None,
        },
        AuthorizationError::ApprovalPolicyMismatch { .. } => denied(message),
        _ => unsupported(message),
    }
}

/// Persist cumulative usage through the same journal hook used by the scheduler.
/// Callers can use the returned coverage to apply the advisory task budget.
pub async fn record_usage(
    journal: &Journal,
    context: &RunContext,
    event: &SessionEvent,
    now: DateTime<Utc>,
) -> Result<Option<UsageCoverage>, JournalError> {
    let SessionEvent::UsageUpdated {
        thread_id,
        snapshot,
    } = event
    else {
        return Ok(None);
    };
    journal
        .record_thread_usage(
            &context.tracker_id,
            &context.task_id,
            thread_id,
            *snapshot,
            now,
        )
        .await
        .map(Some)
}
