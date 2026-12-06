use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::domain::{Attempt, Issue, WorkflowDigest};
use crate::interaction::{ConsequentialAction, ExecutionMode, InteractionConfig};
use crate::policy::{
    AccountClass, ApprovalPolicy, FailureClass, ModelId, ProfileName, ProviderId, QuotaGroupId,
    REQUIRED_PROFILE_NAME, ReasoningEffort, TaskCategory,
};
use crate::prompt::{PromptDependency, PromptError, PromptTemplate};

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
    Jira,
}

impl fmt::Display for TrackerKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Local => f.write_str("local"),
            Self::Jira => f.write_str("jira"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TrackerConfig {
    pub kind: TrackerKind,
    pub required_labels: Vec<String>,
    /// Opaque adapter-specific configuration passed through to `symphony-trackers`.
    /// `symphony-core` never parses adapter-specific schemas or eligibility rules.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub settings: BTreeMap<String, serde_json::Value>,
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
    /// Worktree root. Empty when WORKFLOW.md omits `workspace.root`; the host then fills its
    /// per-project default with [`Workflow::with_default_workspace_root`] before use.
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
    #[serde(default)]
    pub advisory_token_budget: Option<u64>,
}

/// Per-provider execution and authorization configuration (Phase 4A).
///
/// Legacy top-level `codex:` workflows populate `providers["codex"]` using this exact type.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProviderConfig {
    pub command: Vec<String>,
    pub account_class: AccountClass,
    pub model: ModelId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<ReasoningEffort>,
    pub profile: ProfileName,
    pub approval_policy: ApprovalPolicy,
    /// Whether the project authorizes dispatching work to this provider.
    #[serde(default)]
    pub authorized: bool,
    /// Optional per-provider concurrent worker cap (independent of other providers).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrent_agents: Option<u32>,
    /// Optional explicit allowlist of operating modes for this provider (`None` = all modes
    /// supported by the adapter's capability report).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_modes: Option<Vec<ExecutionMode>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quota_group: Option<QuotaGroupId>,
}

impl ProviderConfig {
    pub fn allows_mode(&self, mode: ExecutionMode) -> bool {
        match &self.allowed_modes {
            None => true,
            Some(modes) => modes.contains(&mode),
        }
    }
}

/// Project-level explicit routing configuration (`routing:` in `WORKFLOW.md`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoutingConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_provider: Option<ProviderId>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub categories: BTreeMap<TaskCategory, ProviderId>,
    #[serde(default, skip_serializing_if = "FallbackPolicyConfig::is_empty")]
    pub fallback: FallbackPolicyConfig,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub category_fallbacks: BTreeMap<TaskCategory, FallbackPolicyConfig>,
}

impl RoutingConfig {
    pub fn fallback_for(&self, category: Option<&TaskCategory>) -> &FallbackPolicyConfig {
        category
            .and_then(|category| self.category_fallbacks.get(category))
            .unwrap_or(&self.fallback)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct FallbackPolicyConfig {
    pub alternatives: Vec<ProviderId>,
    pub on_failures: Vec<FailureClass>,
}

impl FallbackPolicyConfig {
    fn is_empty(&self) -> bool {
        self.alternatives.is_empty() && self.on_failures.is_empty()
    }

    pub fn permits(&self, failure: FailureClass) -> bool {
        !self.alternatives.is_empty() && self.on_failures.contains(&failure)
    }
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

impl VerificationConfig {
    /// Deterministic SHA-256 hex digest of the ordered verification command argv list.
    pub fn commands_digest(&self) -> String {
        let argvs: Vec<&[String]> = self
            .commands
            .iter()
            .map(|cmd| cmd.argv.as_slice())
            .collect();
        let bytes =
            serde_json::to_vec(&argvs).expect("Vec<&[String]> serialization to JSON is infallible");
        WorkflowDigest::from_bytes(&bytes).as_str().to_owned()
    }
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

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WorkflowConfig {
    pub tracker: TrackerConfig,
    pub workspace: WorkspaceConfig,
    pub hooks: HooksConfig,
    pub polling: PollingConfig,
    pub agent: AgentLimitsConfig,
    pub providers: BTreeMap<ProviderId, ProviderConfig>,
    #[serde(default)]
    pub routing: RoutingConfig,
    #[serde(default)]
    legacy_codex_default: bool,
    pub verification: VerificationConfig,
    #[serde(default)]
    pub interaction: InteractionConfig,
}

impl WorkflowConfig {
    pub fn provider(&self, id: &ProviderId) -> Option<&ProviderConfig> {
        self.providers.get(id)
    }

    pub fn provider_mut(&mut self, id: &ProviderId) -> Option<&mut ProviderConfig> {
        self.providers.get_mut(id)
    }

    /// Returns the configured Codex provider entry, if present.
    pub fn codex(&self) -> Option<&ProviderConfig> {
        self.providers.get(&ProviderId::codex())
    }

    /// Returns a mutable reference to the configured Codex provider entry, if present.
    pub fn codex_mut(&mut self) -> Option<&mut ProviderConfig> {
        self.providers.get_mut(&ProviderId::codex())
    }

    /// Returns `true` when this workflow uses only the implicit Phase 1 Codex route
    /// (a top-level `codex` block with no explicit `routing.default_provider`).
    pub fn uses_legacy_codex_default(&self) -> bool {
        self.legacy_codex_default && self.routing.default_provider.is_none()
    }

    /// Returns the project default provider (explicit `routing.default_provider` or implicit
    /// legacy `codex` when the top-level block supplies the default).
    pub fn effective_default_provider(&self) -> Option<ProviderId> {
        if let Some(default) = &self.routing.default_provider {
            Some(default.clone())
        } else if self.uses_legacy_codex_default() {
            Some(ProviderId::codex())
        } else {
            None
        }
    }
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

    /// Fills an omitted `workspace.root` with `default_root`; an explicit root is kept.
    #[must_use]
    pub fn with_default_workspace_root(mut self, default_root: &Path) -> Self {
        if self.config.workspace.root.as_os_str().is_empty() {
            self.config.workspace.root = default_root.to_path_buf();
        }
        self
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

    /// Renders the workflow prompt with direct-dependency handoff summaries exposed as
    /// the Liquid `dependencies` collection.
    pub fn render_prompt_with_dependencies(
        &self,
        issue: &Issue,
        attempt: Attempt,
        dependencies: &[PromptDependency],
    ) -> Result<String, PromptError> {
        self.prompt_template
            .render_with_dependencies(issue, attempt, dependencies)
    }
}

/// Worker cap when `agent.max_concurrent_agents` is omitted: one worker per four logical
/// CPUs, at least 1 and at most 2. An 8-core 16 GB M1 gets 2; each worker runs a provider
/// process plus verification, so a higher cap needs an explicit setting.
pub fn default_max_concurrent_agents() -> u32 {
    let cpus = std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get);
    u32::try_from(cpus / 4).unwrap_or(u32::MAX).clamp(1, 2)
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
    #[serde(default)]
    codex: Option<RawProviderConfig>,
    #[serde(default)]
    providers: BTreeMap<String, RawProviderConfig>,
    #[serde(default)]
    routing: RawRoutingConfig,
    verification: RawVerificationConfig,
    #[serde(default)]
    interaction: RawInteractionConfig,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawRoutingConfig {
    #[serde(alias = "default")]
    default_provider: Option<String>,
    #[serde(default)]
    categories: BTreeMap<String, String>,
    #[serde(default)]
    fallback: FallbackPolicyConfig,
    #[serde(default)]
    category_fallbacks: BTreeMap<TaskCategory, FallbackPolicyConfig>,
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
struct RawTrackerConfig {
    kind: String,
    #[serde(default)]
    required_labels: Vec<String>,
    #[serde(flatten)]
    settings: BTreeMap<String, serde_json::Value>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawWorkspaceConfig {
    #[serde(default)]
    root: Option<String>,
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
    advisory_token_budget: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawProviderConfig {
    #[serde(default)]
    command: Option<Vec<String>>,
    #[serde(default)]
    account_class: Option<AccountClass>,
    model: Option<String>,
    effort: Option<ReasoningEffort>,
    profile: Option<String>,
    #[serde(default)]
    approval_policy: Option<ApprovalPolicy>,
    #[serde(default)]
    authorized: Option<bool>,
    #[serde(default)]
    max_concurrent_agents: Option<u32>,
    #[serde(default)]
    allowed_modes: Option<Vec<ExecutionMode>>,
    quota_group: Option<QuotaGroupId>,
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
        "jira" => TrackerKind::Jira,
        other => {
            return Err(WorkflowError::InvalidField {
                field: "tracker.kind".to_owned(),
                reason: format!(
                    "unsupported tracker adapter `{other}`; supported adapters are `local` and `jira`"
                ),
            });
        }
    };

    if tracker_kind == TrackerKind::Local
        && let Some(unknown_key) = raw.tracker.settings.keys().next()
    {
        return Err(WorkflowError::InvalidField {
            field: format!("tracker.{unknown_key}"),
            reason: "unknown field for `local` tracker".to_owned(),
        });
    }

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

    let root_raw = raw.workspace.root.as_deref().map_or("", str::trim);
    if raw.workspace.root.is_some() && (root_raw.is_empty() || root_raw.contains('\0')) {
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

    // Omitted limits are generous so unattended plan steps do not exhaust a small budget.
    let max_concurrent_agents = raw
        .agent
        .max_concurrent_agents
        .unwrap_or_else(default_max_concurrent_agents);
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

    let max_turns = raw.agent.max_turns.unwrap_or(100);
    if max_turns == 0 {
        return Err(WorkflowError::InvalidField {
            field: "agent.max_turns".to_owned(),
            reason: "must be at least 1".to_owned(),
        });
    }

    let max_task_turns = raw.agent.max_task_turns.unwrap_or(100);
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

    let inactivity_timeout_seconds = raw.agent.inactivity_timeout_seconds.unwrap_or(900);
    if inactivity_timeout_seconds == 0 {
        return Err(WorkflowError::InvalidField {
            field: "agent.inactivity_timeout_seconds".to_owned(),
            reason: "must be at least 1 second".to_owned(),
        });
    }

    let task_timeout_seconds = raw.agent.task_timeout_seconds.unwrap_or(14_400);
    if task_timeout_seconds == 0 {
        return Err(WorkflowError::InvalidField {
            field: "agent.task_timeout_seconds".to_owned(),
            reason: "must be at least 1 second".to_owned(),
        });
    }

    let mut providers = BTreeMap::new();
    let legacy_codex_default = raw.codex.is_some();
    if let Some(raw_codex) = raw.codex {
        let codex_id = ProviderId::codex();
        let cfg = validate_provider_config(&codex_id, "codex", raw_codex)?;
        providers.insert(codex_id, cfg);
    }

    for (raw_key, raw_provider) in raw.providers {
        let normalized_key = raw_key.trim().to_ascii_lowercase();
        if raw_key != normalized_key {
            return Err(WorkflowError::InvalidField {
                field: format!("providers.{raw_key}"),
                reason: format!(
                    "malformed provider id `{raw_key}`; expected canonical lowercase `[a-z0-9][a-z0-9_-]*`"
                ),
            });
        }
        let provider_id = ProviderId::new(&raw_key).ok_or_else(|| WorkflowError::InvalidField {
            field: format!("providers.{raw_key}"),
            reason: format!(
                "malformed provider id `{raw_key}`; expected lowercase ASCII `[a-z0-9][a-z0-9_-]*`"
            ),
        })?;
        if providers.contains_key(&provider_id) {
            return Err(WorkflowError::InvalidField {
                field: format!("providers.{provider_id}"),
                reason: format!(
                    "duplicate provider configuration for `{provider_id}`; configure either top-level `codex` or `providers.{provider_id}`, not both"
                ),
            });
        }
        let prefix = format!("providers.{provider_id}");
        let cfg = validate_provider_config(&provider_id, &prefix, raw_provider)?;
        providers.insert(provider_id, cfg);
    }

    if providers.is_empty() {
        return Err(WorkflowError::InvalidField {
            field: "providers".to_owned(),
            reason: "at least one provider must be configured under `codex` or `providers`"
                .to_owned(),
        });
    }

    let routing = validate_raw_routing(raw.routing, &providers)?;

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

    if raw.agent.advisory_token_budget == Some(0) {
        return Err(WorkflowError::InvalidField {
            field: "agent.advisory_token_budget".to_owned(),
            reason: "must be at least 1 token".to_owned(),
        });
    }

    let consequential_actions = raw
        .interaction
        .consequential_actions
        .unwrap_or_else(ConsequentialAction::default_supervised_actions);
    Ok(WorkflowConfig {
        tracker: TrackerConfig {
            kind: tracker_kind,
            required_labels,
            settings: raw.tracker.settings,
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
            advisory_token_budget: raw.agent.advisory_token_budget,
        },
        providers,
        routing,
        legacy_codex_default,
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

fn validate_provider_config(
    provider_id: &ProviderId,
    field_prefix: &str,
    raw: RawProviderConfig,
) -> Result<ProviderConfig, WorkflowError> {
    let is_codex = provider_id.is_codex();

    let command = match raw.command {
        Some(argv) => {
            validate_command_argv(&format!("{field_prefix}.command"), &argv)?;
            argv
        }
        None if is_codex => vec![
            "codex".to_owned(),
            "app-server".to_owned(),
            "--listen".to_owned(),
            "stdio://".to_owned(),
        ],
        None => {
            return Err(WorkflowError::InvalidField {
                field: format!("{field_prefix}.command"),
                reason: "command argv array is required for non-Codex providers".to_owned(),
            });
        }
    };

    let account_class = if is_codex {
        let class = raw.account_class.unwrap_or(AccountClass::ChatGpt);
        if class != AccountClass::ChatGpt {
            return Err(WorkflowError::InvalidField {
                field: format!("{field_prefix}.account_class"),
                reason: format!("unsupported account class `{class}`; Phase 1 requires `chatgpt`"),
            });
        }
        class
    } else {
        let class = raw
            .account_class
            .ok_or_else(|| WorkflowError::InvalidField {
                field: format!("{field_prefix}.account_class"),
                reason: "an explicit operator-authorized account_class is required".to_owned(),
            })?;
        if !class.is_known() {
            return Err(WorkflowError::InvalidField {
                field: format!("{field_prefix}.account_class"),
                reason: format!(
                    "unknown account class `{class}`; expected one of chatgpt, api_key, subscription, oauth, local, free"
                ),
            });
        }
        class
    };

    let model =
        raw.model
            .as_deref()
            .and_then(ModelId::new)
            .ok_or_else(|| WorkflowError::InvalidField {
                field: format!("{field_prefix}.model"),
                reason: "an explicit operator-controlled model is required".to_owned(),
            })?;

    let effort = if is_codex {
        let eff = raw.effort.ok_or_else(|| WorkflowError::InvalidField {
            field: format!("{field_prefix}.effort"),
            reason: "an explicit reasoning effort is required".to_owned(),
        })?;
        Some(eff)
    } else {
        raw.effort
    };

    let profile = if is_codex {
        let profile = raw
            .profile
            .as_deref()
            .and_then(ProfileName::new)
            .ok_or_else(|| WorkflowError::InvalidField {
                field: format!("{field_prefix}.profile"),
                reason: format!("named confinement profile `{REQUIRED_PROFILE_NAME}` is required"),
            })?;
        if profile.as_str() != REQUIRED_PROFILE_NAME {
            return Err(WorkflowError::InvalidField {
                field: format!("{field_prefix}.profile"),
                reason: format!(
                    "unsupported profile `{profile}`; Phase 1 pins named profile `{REQUIRED_PROFILE_NAME}`"
                ),
            });
        }
        profile
    } else {
        match raw.profile {
            Some(raw_profile) => {
                ProfileName::new(raw_profile).ok_or_else(|| WorkflowError::InvalidField {
                    field: format!("{field_prefix}.profile"),
                    reason: "profile name must not be empty".to_owned(),
                })?
            }
            None => ProfileName::required(),
        }
    };

    let approval_policy = raw.approval_policy.unwrap_or(ApprovalPolicy::OnRequest);
    if approval_policy != ApprovalPolicy::OnRequest {
        return Err(WorkflowError::InvalidField {
            field: format!("{field_prefix}.approval_policy"),
            reason: format!(
                "unsupported approval policy `{approval_policy}`; expected `on-request`"
            ),
        });
    }

    if let Some(0) = raw.max_concurrent_agents {
        return Err(WorkflowError::InvalidField {
            field: format!("{field_prefix}.max_concurrent_agents"),
            reason: "per-provider concurrency limit must be at least 1".to_owned(),
        });
    }

    let allowed_modes = match raw.allowed_modes {
        None => None,
        Some(modes) => {
            if modes.is_empty() {
                return Err(WorkflowError::InvalidField {
                    field: format!("{field_prefix}.allowed_modes"),
                    reason: "allowed_modes must not be empty when specified".to_owned(),
                });
            }
            let mut deduped = Vec::new();
            for m in modes {
                if !deduped.contains(&m) {
                    deduped.push(m);
                }
            }
            Some(deduped)
        }
    };

    Ok(ProviderConfig {
        command,
        account_class,
        model,
        effort,
        profile,
        approval_policy,
        authorized: raw.authorized.unwrap_or(field_prefix == "codex"),
        max_concurrent_agents: raw.max_concurrent_agents,
        allowed_modes,
        quota_group: raw.quota_group,
    })
}

fn validate_command_argv(field: &str, argv: &[String]) -> Result<(), WorkflowError> {
    if argv.is_empty() || argv[0].trim().is_empty() {
        return Err(WorkflowError::InvalidField {
            field: field.to_owned(),
            reason: "command argv must be a non-empty array with a non-empty executable".to_owned(),
        });
    }
    for arg in argv {
        if arg.contains('\0') {
            return Err(WorkflowError::InvalidField {
                field: field.to_owned(),
                reason: "command arguments must contain no NUL".to_owned(),
            });
        }
        if contains_env_var_reference(arg) {
            return Err(WorkflowError::InvalidField {
                field: field.to_owned(),
                reason: "environment variable references are not supported in Phase 1".to_owned(),
            });
        }
    }
    Ok(())
}

fn validate_raw_routing(
    raw: RawRoutingConfig,
    providers: &BTreeMap<ProviderId, ProviderConfig>,
) -> Result<RoutingConfig, WorkflowError> {
    let default_provider = match raw.default_provider {
        None => None,
        Some(raw_default) => {
            let trimmed = raw_default.trim();
            if trimmed != raw_default {
                return Err(WorkflowError::InvalidField {
                    field: "routing.default_provider".to_owned(),
                    reason: format!(
                        "malformed provider id `{raw_default}`; must not have leading or trailing whitespace"
                    ),
                });
            }
            let id = ProviderId::new(trimmed).ok_or_else(|| WorkflowError::InvalidField {
                field: "routing.default_provider".to_owned(),
                reason: format!(
                    "malformed provider id `{raw_default}`; expected lowercase ASCII `[a-z0-9][a-z0-9_-]*`"
                ),
            })?;
            if !providers.contains_key(&id) {
                return Err(WorkflowError::InvalidField {
                    field: "routing.default_provider".to_owned(),
                    reason: format!(
                        "unknown provider `{id}`; configure it under `providers` (or `codex`)"
                    ),
                });
            }
            Some(id)
        }
    };

    let mut categories = BTreeMap::new();
    let mut seen_folded = BTreeSet::new();
    for (raw_category, raw_provider) in raw.categories {
        let folded = raw_category.trim().to_ascii_lowercase();
        if !seen_folded.insert(folded.clone()) {
            return Err(WorkflowError::InvalidField {
                field: format!("routing.categories.{raw_category}"),
                reason: format!("duplicate category route `{folded}`"),
            });
        }
        if raw_category != folded {
            return Err(WorkflowError::InvalidField {
                field: format!("routing.categories.{raw_category}"),
                reason: format!(
                    "malformed category route `{raw_category}`; expected canonical lowercase `[a-z0-9][a-z0-9._-]*`"
                ),
            });
        }
        let category = TaskCategory::new(&raw_category).ok_or_else(|| {
            WorkflowError::InvalidField {
                field: format!("routing.categories.{raw_category}"),
                reason: format!(
                    "malformed category route `{raw_category}`; expected lowercase ASCII `[a-z0-9][a-z0-9._-]*`"
                ),
            }
        })?;

        let provider_trimmed = raw_provider.trim();
        if provider_trimmed != raw_provider {
            return Err(WorkflowError::InvalidField {
                field: format!("routing.categories.{category}"),
                reason: format!(
                    "malformed provider id `{raw_provider}`; must not have leading or trailing whitespace"
                ),
            });
        }
        let provider_id =
            ProviderId::new(provider_trimmed).ok_or_else(|| WorkflowError::InvalidField {
                field: format!("routing.categories.{category}"),
                reason: format!(
                    "malformed provider id `{raw_provider}`; expected lowercase ASCII `[a-z0-9][a-z0-9_-]*`"
                ),
            })?;
        if !providers.contains_key(&provider_id) {
            return Err(WorkflowError::InvalidField {
                field: format!("routing.categories.{category}"),
                reason: format!(
                    "unknown provider `{provider_id}`; configure it under `providers` (or `codex`)"
                ),
            });
        }
        categories.insert(category, provider_id);
    }

    validate_fallback_policy("routing.fallback", &raw.fallback, providers)?;
    for (category, policy) in &raw.category_fallbacks {
        validate_fallback_policy(
            &format!("routing.category_fallbacks.{category}"),
            policy,
            providers,
        )?;
    }

    Ok(RoutingConfig {
        default_provider,
        categories,
        fallback: raw.fallback,
        category_fallbacks: raw.category_fallbacks,
    })
}

fn validate_fallback_policy(
    field: &str,
    policy: &FallbackPolicyConfig,
    providers: &BTreeMap<ProviderId, ProviderConfig>,
) -> Result<(), WorkflowError> {
    let mut seen = BTreeSet::new();
    for alternative in &policy.alternatives {
        let reason = if !seen.insert(alternative) {
            format!("duplicate fallback provider `{alternative}`")
        } else if !providers.contains_key(alternative) {
            format!("unknown provider `{alternative}`; configure it under `providers` (or `codex`)")
        } else {
            continue;
        };
        return Err(WorkflowError::InvalidField {
            field: format!("{field}.alternatives"),
            reason,
        });
    }
    Ok(())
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
