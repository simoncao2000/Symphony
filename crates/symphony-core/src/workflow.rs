use std::collections::BTreeMap;
use std::fmt;
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::domain::{Attempt, Issue, WorkflowDigest};
use crate::interaction::{ConsequentialAction, ExecutionMode, InteractionConfig};
use crate::policy::{
    AccountClass, ApprovalPolicy, ModelId, ProfileName, REQUIRED_PROFILE_NAME, ReasoningEffort,
};
use crate::prompt::{PromptError, PromptTemplate};

/// Maximum workflow file size in bytes (256 KiB).
pub const MAX_WORKFLOW_BYTES: usize = 256 * 1024;

/// Maximum YAML front matter size in bytes (64 KiB).
pub const MAX_FRONT_MATTER_BYTES: usize = 64 * 1024;

/// Default timeout for workspace lifecycle hooks in milliseconds (60 seconds).
pub const DEFAULT_HOOK_TIMEOUT_MS: u64 = 60_000;

#[derive(Debug, Error)]
pub enum WorkflowError {
    #[error("failed to read workflow file `{path}`: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },

    #[error("workflow file exceeds maximum size of {max_bytes} bytes (got {actual_bytes} bytes)")]
    FileTooLarge {
        max_bytes: usize,
        actual_bytes: usize,
    },

    #[error("workflow file is not valid UTF-8: {0}")]
    InvalidUtf8(#[from] std::str::Utf8Error),

    #[error("workflow file must start with YAML front matter delimited by `---`")]
    MissingFrontMatter,

    #[error("unterminated YAML front matter (missing closing `---` delimiter)")]
    UnterminatedFrontMatter,

    #[error(
        "YAML front matter exceeds maximum size of {max_bytes} bytes (got {actual_bytes} bytes)"
    )]
    FrontMatterTooLarge {
        max_bytes: usize,
        actual_bytes: usize,
    },

    #[error("YAML front matter parse error: {0}")]
    YamlParse(String),

    #[error("invalid configuration for field `{field}`: {reason}")]
    InvalidField { field: String, reason: String },

    #[error("ambiguous repository base `{value}` for field `workspace.base_ref`: {reason}")]
    AmbiguousBaseRef { value: String, reason: String },

    #[error("prompt template validation failed: {0}")]
    Prompt(#[from] PromptError),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TrackerKind {
    Local,
}

impl fmt::Display for TrackerKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Local => f.write_str("local"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrackerConfig {
    pub kind: TrackerKind,
    pub required_labels: Vec<String>,
}

/// Unambiguous Git base reference: either a fully qualified ref (`refs/heads/...`,
/// `refs/tags/...`, `refs/remotes/...`) or a full 40-character lowercase hex commit SHA.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum BaseRef {
    QualifiedRef(String),
    CommitSha(String),
}

impl BaseRef {
    pub fn parse(raw: &str) -> Result<Self, WorkflowError> {
        let value = raw.trim();
        if value.is_empty() {
            return Err(WorkflowError::AmbiguousBaseRef {
                value: raw.to_owned(),
                reason: "base_ref must not be empty".to_owned(),
            });
        }
        if contains_env_var_reference(value) {
            return Err(WorkflowError::InvalidField {
                field: "workspace.base_ref".to_owned(),
                reason: "environment variable references are not supported in Phase 1".to_owned(),
            });
        }

        if is_full_commit_sha(value) {
            return Ok(Self::CommitSha(value.to_owned()));
        }

        if is_valid_qualified_ref(value) {
            return Ok(Self::QualifiedRef(value.to_owned()));
        }

        Err(WorkflowError::AmbiguousBaseRef {
            value: raw.to_owned(),
            reason: "use a fully qualified Git ref (refs/heads/..., refs/tags/..., refs/remotes/...) or a full 40-character lowercase hex commit SHA".to_owned(),
        })
    }

    pub fn as_str(&self) -> &str {
        match self {
            Self::QualifiedRef(s) | Self::CommitSha(s) => s,
        }
    }
}

impl fmt::Display for BaseRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceConfig {
    pub root: PathBuf,
    pub base_ref: BaseRef,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PollingConfig {
    pub interval_seconds: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentLimitsConfig {
    pub max_concurrent_agents: u32,
    pub max_concurrent_agents_by_state: BTreeMap<String, u32>,
    pub max_turns: u32,
    pub max_task_turns: u32,
    pub max_failure_retries: u32,
    pub retry_base_backoff_seconds: u64,
    pub retry_max_backoff_seconds: u64,
    pub inactivity_timeout_seconds: u64,
    pub task_timeout_seconds: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CodexConfig {
    pub command: Vec<String>,
    pub account_class: AccountClass,
    pub model: ModelId,
    pub effort: ReasoningEffort,
    pub profile: ProfileName,
    pub approval_policy: ApprovalPolicy,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerificationCommand {
    pub argv: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerificationConfig {
    pub commands: Vec<VerificationCommand>,
    pub timeout_seconds: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HooksConfig {
    pub after_create: Option<String>,
    pub before_run: Option<String>,
    pub after_run: Option<String>,
    pub before_remove: Option<String>,
    pub timeout_ms: u64,
}

impl Default for HooksConfig {
    fn default() -> Self {
        Self {
            after_create: None,
            before_run: None,
            after_run: None,
            before_remove: None,
            timeout_ms: DEFAULT_HOOK_TIMEOUT_MS,
        }
    }
}

impl HooksConfig {
    pub fn has_any_hook(&self) -> bool {
        self.after_create.is_some()
            || self.before_run.is_some()
            || self.after_run.is_some()
            || self.before_remove.is_some()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowConfig {
    pub tracker: TrackerConfig,
    pub workspace: WorkspaceConfig,
    pub hooks: HooksConfig,
    pub polling: PollingConfig,
    pub agent: AgentLimitsConfig,
    pub codex: CodexConfig,
    pub verification: VerificationConfig,
    #[serde(default)]
    pub interaction: InteractionConfig,
}

/// Parsed, strictly validated Symphony workflow with its effective file byte digest.
#[derive(Debug, Clone)]
pub struct Workflow {
    pub config: WorkflowConfig,
    pub prompt_template: PromptTemplate,
    pub digest: WorkflowDigest,
    pub source_path: Option<PathBuf>,
}

impl Workflow {
    /// Loads a workflow from disk, hashing the exact raw file bytes before parsing.
    pub fn load(path: impl AsRef<Path>) -> Result<Self, WorkflowError> {
        let path = path.as_ref();
        let mut bytes = Vec::new();
        fs::File::open(path)
            .and_then(|file| {
                file.take((MAX_WORKFLOW_BYTES + 1) as u64)
                    .read_to_end(&mut bytes)
            })
            .map_err(|source| WorkflowError::Io {
                path: path.to_path_buf(),
                source,
            })?;
        Self::parse_bytes(&bytes, Some(path.to_path_buf()))
    }

    /// Parses a workflow from an in-memory string (digest computed over UTF-8 bytes).
    pub fn parse_str(content: &str) -> Result<Self, WorkflowError> {
        Self::parse_bytes(content.as_bytes(), None)
    }

    /// Parses a workflow from exact raw bytes and computes the SHA-256 effective digest.
    pub fn parse_bytes(bytes: &[u8], source_path: Option<PathBuf>) -> Result<Self, WorkflowError> {
        if bytes.len() > MAX_WORKFLOW_BYTES {
            return Err(WorkflowError::FileTooLarge {
                max_bytes: MAX_WORKFLOW_BYTES,
                actual_bytes: bytes.len(),
            });
        }

        let digest = WorkflowDigest::from_bytes(bytes);
        let text = std::str::from_utf8(bytes)?;
        let (front_matter, body) = split_front_matter(text)?;

        if front_matter.len() > MAX_FRONT_MATTER_BYTES {
            return Err(WorkflowError::FrontMatterTooLarge {
                max_bytes: MAX_FRONT_MATTER_BYTES,
                actual_bytes: front_matter.len(),
            });
        }

        let options = bounded_yaml_options();
        let raw: RawWorkflowConfig = serde_saphyr::from_str_with_options(front_matter, options)
            .map_err(|err| WorkflowError::YamlParse(err.to_string()))?;

        let config = validate_raw_config(raw)?;
        let prompt_template = PromptTemplate::parse(body)?;

        Ok(Self {
            config,
            prompt_template,
            digest,
            source_path,
        })
    }

    /// Renders the workflow prompt for the given domain `issue` and `attempt`.
    pub fn render_prompt(&self, issue: &Issue, attempt: Attempt) -> Result<String, PromptError> {
        self.prompt_template.render(issue, attempt)
    }
}

fn bounded_yaml_options() -> serde_saphyr::Options {
    let mut budget = serde_saphyr::Budget::default();
    budget.max_reader_input_bytes = Some(MAX_FRONT_MATTER_BYTES);
    budget.max_events = 4_096;
    budget.max_aliases = 32;
    budget.max_total_scalar_bytes = MAX_FRONT_MATTER_BYTES;
    budget.max_depth = 16;
    budget.max_documents = 1;
    budget.max_nodes = 1_024;
    budget.max_anchors = 32;
    budget.max_merge_keys = 0;
    budget.enforce_alias_anchor_ratio = true;

    let mut options = serde_saphyr::Options::default();
    options.duplicate_keys = serde_saphyr::DuplicateKeyPolicy::Error;
    options.budget = Some(budget);
    options
}

fn split_front_matter(text: &str) -> Result<(&str, &str), WorkflowError> {
    let text = text.strip_prefix('\u{feff}').unwrap_or(text);
    let mut lines = text.split_inclusive('\n');

    let Some(first_line) = lines.next() else {
        return Err(WorkflowError::MissingFrontMatter);
    };
    if first_line.trim_end_matches(['\r', '\n']) != "---" {
        return Err(WorkflowError::MissingFrontMatter);
    }

    let yaml_start = first_line.len();
    let mut offset = yaml_start;
    for line in lines {
        if line.trim_end_matches(['\r', '\n']) == "---" {
            let yaml = &text[yaml_start..offset];
            let body = &text[offset + line.len()..];
            return Ok((yaml, body));
        }
        offset += line.len();
    }

    Err(WorkflowError::UnterminatedFrontMatter)
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawWorkflowConfig {
    tracker: RawTrackerConfig,
    workspace: RawWorkspaceConfig,
    #[serde(default)]
    hooks: RawHooksConfig,
    #[serde(default)]
    polling: RawPollingConfig,
    #[serde(default)]
    agent: RawAgentLimitsConfig,
    codex: RawCodexConfig,
    verification: RawVerificationConfig,
    #[serde(default)]
    interaction: RawInteractionConfig,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawInteractionConfig {
    mode: Option<ExecutionMode>,
    consequential_actions: Option<Vec<ConsequentialAction>>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawHooksConfig {
    after_create: Option<String>,
    before_run: Option<String>,
    after_run: Option<String>,
    before_remove: Option<String>,
    timeout_ms: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawTrackerConfig {
    kind: String,
    #[serde(default)]
    required_labels: Vec<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawWorkspaceConfig {
    root: String,
    base_ref: String,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawPollingConfig {
    interval_seconds: Option<u64>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawAgentLimitsConfig {
    max_concurrent_agents: Option<u32>,
    #[serde(default)]
    max_concurrent_agents_by_state: BTreeMap<String, u32>,
    max_turns: Option<u32>,
    max_task_turns: Option<u32>,
    max_failure_retries: Option<u32>,
    retry_base_backoff_seconds: Option<u64>,
    retry_max_backoff_seconds: Option<u64>,
    inactivity_timeout_seconds: Option<u64>,
    task_timeout_seconds: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawCodexConfig {
    #[serde(default)]
    command: Option<Vec<String>>,
    #[serde(default)]
    account_class: Option<AccountClass>,
    model: Option<String>,
    effort: Option<ReasoningEffort>,
    profile: Option<String>,
    #[serde(default)]
    approval_policy: Option<ApprovalPolicy>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawVerificationConfig {
    commands: Vec<Vec<String>>,
    timeout_seconds: Option<u64>,
}

fn validate_raw_config(raw: RawWorkflowConfig) -> Result<WorkflowConfig, WorkflowError> {
    let tracker_kind = match raw.tracker.kind.trim() {
        "local" => TrackerKind::Local,
        other => {
            return Err(WorkflowError::InvalidField {
                field: "tracker.kind".to_owned(),
                reason: format!("unsupported tracker adapter `{other}`; Phase 1 supports `local`"),
            });
        }
    };

    let mut required_labels = Vec::with_capacity(raw.tracker.required_labels.len());
    for label in raw.tracker.required_labels {
        let trimmed = label.trim();
        if trimmed.is_empty() {
            return Err(WorkflowError::InvalidField {
                field: "tracker.required_labels".to_owned(),
                reason: "labels must not be empty".to_owned(),
            });
        }
        required_labels.push(trimmed.to_owned());
    }

    let root_raw = raw.workspace.root.trim();
    if root_raw.is_empty() || root_raw.contains('\0') {
        return Err(WorkflowError::InvalidField {
            field: "workspace.root".to_owned(),
            reason: "workspace root must be non-empty and contain no NUL".to_owned(),
        });
    }
    if contains_env_var_reference(root_raw) {
        return Err(WorkflowError::InvalidField {
            field: "workspace.root".to_owned(),
            reason: "environment variable references are not supported in Phase 1".to_owned(),
        });
    }

    let base_ref = BaseRef::parse(&raw.workspace.base_ref)?;

    let hooks = validate_raw_hooks(raw.hooks)?;

    let interval_seconds = raw.polling.interval_seconds.unwrap_or(30);
    if interval_seconds == 0 {
        return Err(WorkflowError::InvalidField {
            field: "polling.interval_seconds".to_owned(),
            reason: "must be at least 1 second".to_owned(),
        });
    }

    let max_concurrent_agents = raw.agent.max_concurrent_agents.unwrap_or(1);
    if max_concurrent_agents == 0 {
        return Err(WorkflowError::InvalidField {
            field: "agent.max_concurrent_agents".to_owned(),
            reason: "must be at least 1".to_owned(),
        });
    }

    let mut max_concurrent_agents_by_state = BTreeMap::new();
    for (state, limit) in raw.agent.max_concurrent_agents_by_state {
        if state.trim().is_empty() {
            return Err(WorkflowError::InvalidField {
                field: "agent.max_concurrent_agents_by_state".to_owned(),
                reason: "state name must not be empty".to_owned(),
            });
        }
        if limit == 0 {
            return Err(WorkflowError::InvalidField {
                field: format!("agent.max_concurrent_agents_by_state.{state}"),
                reason: "per-state concurrency limit must be at least 1".to_owned(),
            });
        }
        max_concurrent_agents_by_state.insert(state, limit);
    }

    let max_turns = raw.agent.max_turns.unwrap_or(20);
    if max_turns == 0 {
        return Err(WorkflowError::InvalidField {
            field: "agent.max_turns".to_owned(),
            reason: "must be at least 1".to_owned(),
        });
    }

    let max_task_turns = raw.agent.max_task_turns.unwrap_or(20);
    if max_task_turns == 0 {
        return Err(WorkflowError::InvalidField {
            field: "agent.max_task_turns".to_owned(),
            reason: "must be at least 1".to_owned(),
        });
    }

    let max_failure_retries = raw.agent.max_failure_retries.unwrap_or(3);
    let retry_base_backoff_seconds = raw.agent.retry_base_backoff_seconds.unwrap_or(10);
    if retry_base_backoff_seconds == 0 {
        return Err(WorkflowError::InvalidField {
            field: "agent.retry_base_backoff_seconds".to_owned(),
            reason: "must be at least 1 second".to_owned(),
        });
    }
    let retry_max_backoff_seconds = raw.agent.retry_max_backoff_seconds.unwrap_or(300);
    if retry_max_backoff_seconds < retry_base_backoff_seconds {
        return Err(WorkflowError::InvalidField {
            field: "agent.retry_max_backoff_seconds".to_owned(),
            reason: "must be greater than or equal to agent.retry_base_backoff_seconds".to_owned(),
        });
    }

    let inactivity_timeout_seconds = raw.agent.inactivity_timeout_seconds.unwrap_or(300);
    if inactivity_timeout_seconds == 0 {
        return Err(WorkflowError::InvalidField {
            field: "agent.inactivity_timeout_seconds".to_owned(),
            reason: "must be at least 1 second".to_owned(),
        });
    }

    let task_timeout_seconds = raw.agent.task_timeout_seconds.unwrap_or(3600);
    if task_timeout_seconds == 0 {
        return Err(WorkflowError::InvalidField {
            field: "agent.task_timeout_seconds".to_owned(),
            reason: "must be at least 1 second".to_owned(),
        });
    }

    let codex_command = match raw.codex.command {
        Some(argv) => {
            if argv.is_empty() || argv[0].trim().is_empty() {
                return Err(WorkflowError::InvalidField {
                    field: "codex.command".to_owned(),
                    reason: "command argv must be a non-empty array with a non-empty executable"
                        .to_owned(),
                });
            }
            for arg in &argv {
                if arg.contains('\0') {
                    return Err(WorkflowError::InvalidField {
                        field: "codex.command".to_owned(),
                        reason: "command arguments must contain no NUL".to_owned(),
                    });
                }
                if contains_env_var_reference(arg) {
                    return Err(WorkflowError::InvalidField {
                        field: "codex.command".to_owned(),
                        reason: "environment variable references are not supported in Phase 1"
                            .to_owned(),
                    });
                }
            }
            argv
        }
        None => vec![
            "codex".to_owned(),
            "app-server".to_owned(),
            "--listen".to_owned(),
            "stdio://".to_owned(),
        ],
    };

    let account_class = raw.codex.account_class.unwrap_or(AccountClass::ChatGpt);
    if account_class != AccountClass::ChatGpt {
        return Err(WorkflowError::InvalidField {
            field: "codex.account_class".to_owned(),
            reason: format!(
                "unsupported account class `{account_class}`; Phase 1 requires `chatgpt`"
            ),
        });
    }

    let model = raw
        .codex
        .model
        .as_deref()
        .and_then(ModelId::new)
        .ok_or_else(|| WorkflowError::InvalidField {
            field: "codex.model".to_owned(),
            reason: "an explicit operator-controlled model is required".to_owned(),
        })?;

    let effort = raw
        .codex
        .effort
        .ok_or_else(|| WorkflowError::InvalidField {
            field: "codex.effort".to_owned(),
            reason: "an explicit reasoning effort is required".to_owned(),
        })?;

    let profile = raw
        .codex
        .profile
        .as_deref()
        .and_then(ProfileName::new)
        .ok_or_else(|| WorkflowError::InvalidField {
            field: "codex.profile".to_owned(),
            reason: format!("named confinement profile `{REQUIRED_PROFILE_NAME}` is required"),
        })?;

    if profile.as_str() != REQUIRED_PROFILE_NAME {
        return Err(WorkflowError::InvalidField {
            field: "codex.profile".to_owned(),
            reason: format!(
                "unsupported profile `{profile}`; Phase 1 pins named profile `{REQUIRED_PROFILE_NAME}`"
            ),
        });
    }

    let approval_policy = raw.codex.approval_policy.unwrap_or(ApprovalPolicy::Never);
    if approval_policy != ApprovalPolicy::Never {
        return Err(WorkflowError::InvalidField {
            field: "codex.approval_policy".to_owned(),
            reason: format!(
                "unsupported approval policy `{approval_policy}`; Phase 1 requires `never`"
            ),
        });
    }

    if raw.verification.commands.is_empty() {
        return Err(WorkflowError::InvalidField {
            field: "verification.commands".to_owned(),
            reason: "at least one verification command argv array is required".to_owned(),
        });
    }

    let mut verification_commands = Vec::with_capacity(raw.verification.commands.len());
    for (idx, argv) in raw.verification.commands.into_iter().enumerate() {
        if argv.is_empty() || argv[0].trim().is_empty() {
            return Err(WorkflowError::InvalidField {
                field: format!("verification.commands[{idx}]"),
                reason: "verification command must be a non-empty argv array".to_owned(),
            });
        }
        for arg in &argv {
            if arg.contains('\0') {
                return Err(WorkflowError::InvalidField {
                    field: format!("verification.commands[{idx}]"),
                    reason: "command arguments must contain no NUL".to_owned(),
                });
            }
            if contains_env_var_reference(arg) {
                return Err(WorkflowError::InvalidField {
                    field: format!("verification.commands[{idx}]"),
                    reason: "environment variable references are not supported in Phase 1"
                        .to_owned(),
                });
            }
        }
        verification_commands.push(VerificationCommand { argv });
    }

    let verification_timeout_seconds = raw.verification.timeout_seconds.unwrap_or(300);
    if verification_timeout_seconds == 0 {
        return Err(WorkflowError::InvalidField {
            field: "verification.timeout_seconds".to_owned(),
            reason: "must be at least 1 second".to_owned(),
        });
    }

    let consequential_actions = raw
        .interaction
        .consequential_actions
        .unwrap_or_else(ConsequentialAction::default_supervised_actions);
    if consequential_actions.contains(&ConsequentialAction::Command) {
        return Err(WorkflowError::InvalidField {
            field: "interaction.consequential_actions".to_owned(),
            reason: "`command` approval gate is unsupported while `codex.approval_policy` is pinned to `never`; supported actions are `edit` and `delete`".to_owned(),
        });
    }

    Ok(WorkflowConfig {
        tracker: TrackerConfig {
            kind: tracker_kind,
            required_labels,
        },
        workspace: WorkspaceConfig {
            root: PathBuf::from(root_raw),
            base_ref,
        },
        hooks,
        polling: PollingConfig { interval_seconds },
        agent: AgentLimitsConfig {
            max_concurrent_agents,
            max_concurrent_agents_by_state,
            max_turns,
            max_task_turns,
            max_failure_retries,
            retry_base_backoff_seconds,
            retry_max_backoff_seconds,
            inactivity_timeout_seconds,
            task_timeout_seconds,
        },
        codex: CodexConfig {
            command: codex_command,
            account_class,
            model,
            effort,
            profile,
            approval_policy,
        },
        verification: VerificationConfig {
            commands: verification_commands,
            timeout_seconds: verification_timeout_seconds,
        },
        interaction: InteractionConfig {
            mode: raw.interaction.mode,
            consequential_actions,
        },
    })
}

fn validate_raw_hooks(raw: RawHooksConfig) -> Result<HooksConfig, WorkflowError> {
    let timeout_ms = raw.timeout_ms.unwrap_or(DEFAULT_HOOK_TIMEOUT_MS);
    if timeout_ms == 0 {
        return Err(WorkflowError::InvalidField {
            field: "hooks.timeout_ms".to_owned(),
            reason: "must be at least 1 millisecond".to_owned(),
        });
    }
    let after_create = validate_hook_script("hooks.after_create", raw.after_create)?;
    let before_run = validate_hook_script("hooks.before_run", raw.before_run)?;
    let after_run = validate_hook_script("hooks.after_run", raw.after_run)?;
    let before_remove = validate_hook_script("hooks.before_remove", raw.before_remove)?;

    Ok(HooksConfig {
        after_create,
        before_run,
        after_run,
        before_remove,
        timeout_ms,
    })
}

fn validate_hook_script(
    field: &str,
    script: Option<String>,
) -> Result<Option<String>, WorkflowError> {
    let Some(raw) = script else {
        return Ok(None);
    };
    if raw.contains('\0') {
        return Err(WorkflowError::InvalidField {
            field: field.to_owned(),
            reason: "hook script must contain no NUL bytes".to_owned(),
        });
    }
    if raw.trim().is_empty() {
        return Err(WorkflowError::InvalidField {
            field: field.to_owned(),
            reason: "hook script must not be empty or whitespace-only".to_owned(),
        });
    }
    Ok(Some(raw))
}

fn contains_env_var_reference(value: &str) -> bool {
    let bytes = value.as_bytes();
    for i in 0..bytes.len() {
        if bytes[i] == b'$' && i + 1 < bytes.len() {
            let next = bytes[i + 1];
            if next == b'{' || next.is_ascii_alphabetic() || next == b'_' {
                return true;
            }
        }
    }
    false
}

fn is_full_commit_sha(value: &str) -> bool {
    value.len() == 40
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn is_valid_qualified_ref(value: &str) -> bool {
    const PREFIXES: &[&str] = &["refs/heads/", "refs/tags/", "refs/remotes/"];
    let Some(suffix) = PREFIXES.iter().find_map(|p| value.strip_prefix(p)) else {
        return false;
    };
    if suffix.is_empty()
        || suffix.starts_with('/')
        || suffix.ends_with('/')
        || suffix.ends_with('.')
        || suffix
            .split('/')
            .any(|part| part.starts_with('.') || part.ends_with(".lock"))
        || value.contains("..")
        || value.contains("//")
        || value.contains("@{")
        || value.contains('\\')
    {
        return false;
    }
    !value.chars().any(|c| {
        c.is_whitespace() || c.is_control() || matches!(c, '~' | '^' | ':' | '?' | '*' | '[')
    })
}
