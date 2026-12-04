use std::fmt;
use std::str::FromStr;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::interaction::ExecutionMode;
use crate::workflow::{ProviderConfig, WorkflowConfig};

/// Pinned Phase 1 operator-owned confinement profile name.
pub const REQUIRED_PROFILE_NAME: &str = "symphony-worktree";

/// Canonical provider identifier for the Phase 1 Codex App Server adapter.
pub const CODEX_PROVIDER_ID: &str = "codex";

const MAX_IDENTIFIER_LEN: usize = 64;

/// Validated lowercase provider identity (e.g. `codex`, `claude-code`, `antigravity-acp`, `opencode`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct ProviderId(String);

impl ProviderId {
    pub fn new(value: impl Into<String>) -> Option<Self> {
        let value = value.into();
        if is_valid_slug(&value) {
            Some(Self(value))
        } else {
            None
        }
    }

    pub fn codex() -> Self {
        Self(CODEX_PROVIDER_ID.to_owned())
    }

    pub fn is_codex(&self) -> bool {
        self.0 == CODEX_PROVIDER_ID
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ProviderId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl TryFrom<String> for ProviderId {
    type Error = String;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        value.parse()
    }
}

impl FromStr for ProviderId {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::new(s).ok_or_else(|| {
            format!(
                "invalid provider id `{s}`; expected lowercase ASCII `[a-z0-9][a-z0-9_-]*` (max {MAX_IDENTIFIER_LEN} chars)"
            )
        })
    }
}

/// Operator-defined identity for providers that share a rate limit.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct QuotaGroupId(String);

impl QuotaGroupId {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for QuotaGroupId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl TryFrom<String> for QuotaGroupId {
    type Error = String;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        value.parse()
    }
}

impl FromStr for QuotaGroupId {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        if is_valid_slug(value) {
            Ok(Self(value.to_owned()))
        } else {
            Err(format!(
                "invalid quota group `{value}`; expected lowercase ASCII `[a-z0-9][a-z0-9_-]*` (max {MAX_IDENTIFIER_LEN} chars)"
            ))
        }
    }
}

/// A failure the operator can explicitly permit as a fallback trigger.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureClass {
    Transient,
    RateLimited,
    Authentication,
    Unsupported,
    Permanent,
}

impl fmt::Display for FailureClass {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Transient => "transient",
            Self::RateLimited => "rate_limited",
            Self::Authentication => "authentication",
            Self::Unsupported => "unsupported",
            Self::Permanent => "permanent",
        })
    }
}

/// Validated lowercase task routing category (e.g. `backend`, `docs`, `review`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct TaskCategory(String);

impl TaskCategory {
    pub fn new(value: impl Into<String>) -> Option<Self> {
        let value = value.into();
        if is_valid_category(&value) {
            Some(Self(value))
        } else {
            None
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for TaskCategory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl TryFrom<String> for TaskCategory {
    type Error = String;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        value.parse()
    }
}

impl FromStr for TaskCategory {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::new(s).ok_or_else(|| {
            format!(
                "invalid task category `{s}`; expected lowercase ASCII `[a-z0-9][a-z0-9._-]*` (max {MAX_IDENTIFIER_LEN} chars)"
            )
        })
    }
}

fn is_valid_slug(value: &str) -> bool {
    if value.is_empty() || value.len() > MAX_IDENTIFIER_LEN {
        return false;
    }
    let bytes = value.as_bytes();
    if !(bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit()) {
        return false;
    }
    bytes
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'_'))
}

fn is_valid_category(value: &str) -> bool {
    if value.is_empty() || value.len() > MAX_IDENTIFIER_LEN || value.contains("..") {
        return false;
    }
    let bytes = value.as_bytes();
    if !(bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit()) {
        return false;
    }
    bytes
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'_' | b'.'))
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum AccountClass {
    #[serde(rename = "chatgpt")]
    ChatGpt,
    #[serde(rename = "api_key", alias = "api-key")]
    ApiKey,
    #[serde(rename = "subscription")]
    Subscription,
    #[serde(rename = "oauth")]
    OAuth,
    #[serde(rename = "local")]
    Local,
    #[serde(rename = "free")]
    Free,
    #[serde(untagged)]
    Unknown(String),
}

impl AccountClass {
    pub const fn is_known(&self) -> bool {
        !matches!(self, Self::Unknown(_))
    }
}

impl fmt::Display for AccountClass {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ChatGpt => f.write_str("chatgpt"),
            Self::ApiKey => f.write_str("api_key"),
            Self::Subscription => f.write_str("subscription"),
            Self::OAuth => f.write_str("oauth"),
            Self::Local => f.write_str("local"),
            Self::Free => f.write_str("free"),
            Self::Unknown(other) => write!(f, "unknown({other})"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum AccountObservation {
    Observed(AccountClass),
    Unavailable { reason: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ModelId(String);

impl ModelId {
    pub fn new(value: impl Into<String>) -> Option<Self> {
        let value = value.into();
        if value.is_empty()
            || value
                .chars()
                .any(|character| character.is_whitespace() || character.is_control())
        {
            None
        } else {
            Some(Self(value))
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ModelId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ReasoningEffort {
    None,
    Low,
    Medium,
    High,
    XHigh,
    Max,
    Ultra,
}

impl ReasoningEffort {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Low => "low",
            Self::Medium => "medium",
            Self::High => "high",
            Self::XHigh => "xhigh",
            Self::Max => "max",
            Self::Ultra => "ultra",
        }
    }
}

impl fmt::Display for ReasoningEffort {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelCapability {
    pub id: ModelId,
    pub supported_efforts: Vec<ReasoningEffort>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ProfileName(String);

impl ProfileName {
    pub fn new(value: impl Into<String>) -> Option<Self> {
        let value = value.into();
        if value.trim().is_empty() {
            None
        } else {
            Some(Self(value))
        }
    }

    pub fn required() -> Self {
        Self(REQUIRED_PROFILE_NAME.to_owned())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ProfileName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ApprovalPolicy {
    Never,
    OnRequest,
    Untrusted,
    OnFailure,
    #[serde(untagged)]
    Other(String),
}

impl fmt::Display for ApprovalPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Never => f.write_str("never"),
            Self::OnRequest => f.write_str("on-request"),
            Self::Untrusted => f.write_str("untrusted"),
            Self::OnFailure => f.write_str("on-failure"),
            Self::Other(other) => f.write_str(other),
        }
    }
}

/// Who applies a configured control. These declarations do not attest to runtime enforcement.
#[derive(Debug, serde::Serialize)]
#[serde(tag = "level", content = "detail", rename_all = "snake_case")]
pub enum SecurityControl {
    Enforced(&'static str),
    Advisory(&'static str),
}

#[derive(Debug, serde::Serialize)]
pub struct NativeSecurity {
    pub workspace: SecurityControl,
    pub network: SecurityControl,
    pub credentials: SecurityControl,
    pub destructive_commands: SecurityControl,
    pub controller_branch_actions: SecurityControl,
    pub branch_protection: SecurityControl,
    pub limitations: &'static str,
}

impl Default for NativeSecurity {
    fn default() -> Self {
        Self {
            workspace: SecurityControl::Advisory("Task worktree is the working directory"),
            network: SecurityControl::Advisory("No network restriction declared"),
            credentials: SecurityControl::Advisory("No credential protection declared"),
            destructive_commands: SecurityControl::Advisory(
                "No native approval restrictions declared",
            ),
            controller_branch_actions: SecurityControl::Enforced(
                "Symphony stops at HumanReview and performs no merges or pushes",
            ),
            branch_protection: SecurityControl::Advisory(
                "No agent-side shared Git ref protection declared",
            ),
            limitations: "Native tool controls are provider-specific.",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum CapabilityStatus {
    Supported,
    Unsupported { reason: String },
    Unknown { reason: String },
}

impl CapabilityStatus {
    pub const fn is_supported(&self) -> bool {
        matches!(self, Self::Supported)
    }

    pub fn reason(&self) -> Option<&str> {
        match self {
            Self::Supported => None,
            Self::Unsupported { reason } | Self::Unknown { reason } => Some(reason.as_str()),
        }
    }

    pub fn unknown_unreported() -> Self {
        Self::Unknown {
            reason: "capability not reported by adapter".to_owned(),
        }
    }
}

/// Explicit per-provider capability report.
///
/// Defaults every capability to `CapabilityStatus::Unknown` so support is NEVER inferred.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProviderCapabilities {
    pub discovery: CapabilityStatus,
    pub auth: CapabilityStatus,
    pub model: CapabilityStatus,
    pub effort: CapabilityStatus,
    pub session_start: CapabilityStatus,
    pub continuation: CapabilityStatus,
    pub resume: CapabilityStatus,
    pub streamed_output: CapabilityStatus,
    pub tools: CapabilityStatus,
    pub input_requests: CapabilityStatus,
    pub approval_requests: CapabilityStatus,
    pub usage: CapabilityStatus,
    pub rate_limits: CapabilityStatus,
    pub cancellation: CapabilityStatus,
    pub teardown: CapabilityStatus,
    #[serde(default = "CapabilityStatus::unknown_unreported")]
    pub live_messaging: CapabilityStatus,
    #[serde(default = "CapabilityStatus::unknown_unreported")]
    pub read_only_sandbox: CapabilityStatus,
}

impl Default for ProviderCapabilities {
    fn default() -> Self {
        Self {
            discovery: CapabilityStatus::unknown_unreported(),
            auth: CapabilityStatus::unknown_unreported(),
            model: CapabilityStatus::unknown_unreported(),
            effort: CapabilityStatus::unknown_unreported(),
            session_start: CapabilityStatus::unknown_unreported(),
            continuation: CapabilityStatus::unknown_unreported(),
            resume: CapabilityStatus::unknown_unreported(),
            streamed_output: CapabilityStatus::unknown_unreported(),
            tools: CapabilityStatus::unknown_unreported(),
            input_requests: CapabilityStatus::unknown_unreported(),
            approval_requests: CapabilityStatus::unknown_unreported(),
            usage: CapabilityStatus::unknown_unreported(),
            rate_limits: CapabilityStatus::unknown_unreported(),
            cancellation: CapabilityStatus::unknown_unreported(),
            teardown: CapabilityStatus::unknown_unreported(),
            live_messaging: CapabilityStatus::unknown_unreported(),
            read_only_sandbox: CapabilityStatus::unknown_unreported(),
        }
    }
}

impl ProviderCapabilities {
    /// Observed capability profile for the native Codex App Server adapter.
    pub fn codex_observed() -> Self {
        Self {
            discovery: CapabilityStatus::Supported,
            auth: CapabilityStatus::Supported,
            model: CapabilityStatus::Supported,
            effort: CapabilityStatus::Supported,
            session_start: CapabilityStatus::Supported,
            continuation: CapabilityStatus::Supported,
            resume: CapabilityStatus::Unsupported {
                reason: "Codex App Server uses ephemeral per-attempt threads; cross-session resume is not enabled".to_owned(),
            },
            streamed_output: CapabilityStatus::Supported,
            tools: CapabilityStatus::Supported,
            input_requests: CapabilityStatus::Supported,
            approval_requests: CapabilityStatus::Supported,
            usage: CapabilityStatus::Supported,
            rate_limits: CapabilityStatus::Supported,
            cancellation: CapabilityStatus::Supported,
            teardown: CapabilityStatus::Supported,
            live_messaging: CapabilityStatus::Unsupported {
                reason: "Codex App Server session does not support live human-to-session messaging".to_owned(),
            },
            read_only_sandbox: CapabilityStatus::Supported,
        }
    }

    /// Returns all named capabilities and their statuses for validation and diagnostics.
    pub fn all_entries(&self) -> [(&'static str, &CapabilityStatus); 17] {
        [
            ("discovery", &self.discovery),
            ("auth", &self.auth),
            ("model", &self.model),
            ("effort", &self.effort),
            ("session_start", &self.session_start),
            ("continuation", &self.continuation),
            ("resume", &self.resume),
            ("streamed_output", &self.streamed_output),
            ("tools", &self.tools),
            ("input_requests", &self.input_requests),
            ("approval_requests", &self.approval_requests),
            ("usage", &self.usage),
            ("rate_limits", &self.rate_limits),
            ("cancellation", &self.cancellation),
            ("teardown", &self.teardown),
            ("live_messaging", &self.live_messaging),
            ("read_only_sandbox", &self.read_only_sandbox),
        ]
    }

    /// Checks all mandatory capabilities required to dispatch a task in `mode`.
    /// Never infers support: both `Unsupported` and `Unknown` fail closed.
    pub fn missing_required_for_mode(
        &self,
        mode: ExecutionMode,
        requires_effort: bool,
    ) -> Vec<(&'static str, String)> {
        let mut required: Vec<(&'static str, &CapabilityStatus)> = vec![
            ("discovery", &self.discovery),
            ("auth", &self.auth),
            ("model", &self.model),
            ("session_start", &self.session_start),
            ("cancellation", &self.cancellation),
            ("teardown", &self.teardown),
        ];
        if requires_effort {
            required.push(("effort", &self.effort));
        }
        if matches!(mode, ExecutionMode::Supervised | ExecutionMode::Learn) {
            required.push(("read_only_sandbox", &self.read_only_sandbox));
        }

        let mut missing = Vec::new();
        for (name, status) in required {
            match status {
                CapabilityStatus::Supported => {}
                CapabilityStatus::Unsupported { reason } => {
                    missing.push((name, format!("unsupported: {reason}")));
                }
                CapabilityStatus::Unknown { reason } => {
                    missing.push((name, format!("unknown: {reason}")));
                }
            }
        }
        missing
    }
}

/// A provider-reported quota window. Absent fields are unknown.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProviderLimitWindow {
    pub name: String,
    pub used_percent: Option<f64>,
    pub window_duration_mins: Option<u64>,
    pub resets_at: Option<DateTime<Utc>>,
    pub status: Option<String>,
}

/// An advisory observation without account identifiers or credentials.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProviderLimitSnapshot {
    pub windows: Vec<ProviderLimitWindow>,
    pub plan_type: Option<String>,
    pub advisory: bool,
    pub source: String,
    pub observed_at: DateTime<Utc>,
}

impl ProviderLimitSnapshot {
    pub fn new(
        source: &str,
        observed_at: DateTime<Utc>,
        windows: Vec<ProviderLimitWindow>,
    ) -> Self {
        Self {
            windows,
            plan_type: None,
            advisory: true,
            source: source.to_owned(),
            observed_at,
        }
    }
}

/// Provider discovery snapshot evaluated against `WorkflowConfig` / `ProviderConfig`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Availability {
    #[serde(default = "ProviderId::codex")]
    pub provider: ProviderId,
    pub account: AccountObservation,
    /// `None` means the model catalog could not be retrieved (fail closed).
    pub models: Option<Vec<ModelCapability>>,
    pub app_server_capability: CapabilityStatus,
    #[serde(default)]
    pub capabilities: ProviderCapabilities,
    pub rate_limit_reset_at: Option<String>,
    #[serde(default)]
    pub limits: Option<ProviderLimitSnapshot>,
}

/// Proof-carrying authorization output produced by `authorize_discovery` /
/// `authorize_provider_discovery`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthorizedExecution {
    #[serde(default = "ProviderId::codex")]
    pub provider: ProviderId,
    pub account_class: AccountClass,
    pub model: ModelId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<ReasoningEffort>,
    pub profile: ProfileName,
    pub approval_policy: ApprovalPolicy,
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum AuthorizationError {
    #[error("provider `{provider}` is not authorized for this project: {reason}")]
    ProviderNotAuthorized {
        provider: ProviderId,
        reason: String,
    },

    #[error("discovery returned provider `{actual}` instead of requested `{expected}`")]
    ProviderMismatch {
        expected: ProviderId,
        actual: ProviderId,
    },

    #[error(
        "provider `{provider}` does not support operating mode `{mode}`: missing capabilities ({})",
        missing.join("; ")
    )]
    MissingRequiredCapabilities {
        provider: ProviderId,
        mode: ExecutionMode,
        missing: Vec<String>,
    },

    #[error("provider `{provider}` is not authorized for operating mode `{mode}`")]
    ModeNotAuthorized {
        provider: ProviderId,
        mode: ExecutionMode,
    },

    #[error("provider `{provider}` requires an explicit reasoning effort")]
    MissingRequiredEffort { provider: ProviderId },

    #[error("provider account evidence is unavailable (fail closed): {reason}")]
    AccountUnavailable { reason: String },

    #[error("unauthorized account class `{actual}`; operator configuration requires `{expected}`")]
    UnauthorizedAccountClass {
        expected: AccountClass,
        actual: AccountClass,
    },

    #[error("provider model catalog is unavailable (fail closed)")]
    ModelCatalogUnavailable,

    #[error("configured model `{configured_model}` is not visible or allowlisted by provider")]
    ModelNotVisible { configured_model: ModelId },

    #[error(
        "configured reasoning effort `{configured_effort}` is not supported by model `{model}`"
    )]
    UnsupportedReasoningEffort {
        model: ModelId,
        configured_effort: ReasoningEffort,
        supported_efforts: Vec<ReasoningEffort>,
    },

    #[error("configured approval policy `{actual}` differs from required `{expected}`")]
    ApprovalPolicyMismatch {
        expected: ApprovalPolicy,
        actual: ApprovalPolicy,
    },

    #[error("required app-server capability is not supported: {reason}")]
    CapabilityNotSupported { reason: String },

    #[error("provider account is currently rate-limited until `{reset_at}`")]
    RateLimited { reset_at: String },
}

/// Pure discovery authorization policy for the Phase 1 Codex route.
///
/// Requires an authorized account, visible model, compatible effort, and required capabilities.
pub fn authorize_discovery(
    config: &WorkflowConfig,
    availability: &Availability,
) -> Result<AuthorizedExecution, AuthorizationError> {
    let codex_id = ProviderId::codex();
    let codex =
        config
            .provider(&codex_id)
            .ok_or_else(|| AuthorizationError::ProviderNotAuthorized {
                provider: codex_id.clone(),
                reason: "provider `codex` is not configured in workflow".to_owned(),
            })?;
    authorize_provider_discovery(&codex_id, codex, ExecutionMode::Auto, availability)
}

/// Pure provider-neutral discovery authorization policy evaluated against a specific
/// configured provider, operating mode, and observed `Availability`.
pub fn authorize_provider_discovery(
    provider_id: &ProviderId,
    provider_config: &ProviderConfig,
    mode: ExecutionMode,
    availability: &Availability,
) -> Result<AuthorizedExecution, AuthorizationError> {
    if !provider_config.allows_mode(mode) {
        return Err(AuthorizationError::ModeNotAuthorized {
            provider: provider_id.clone(),
            mode,
        });
    }
    authorize_execution(provider_id, provider_config, mode, availability)
}

/// Rechecks Codex discovery independently of the workflow mode allowlist.
pub fn authorize_provider_evidence(
    provider_id: &ProviderId,
    provider_config: &ProviderConfig,
    mode: ExecutionMode,
    availability: &Availability,
) -> Result<AuthorizedExecution, AuthorizationError> {
    authorize_execution(provider_id, provider_config, mode, availability)
}

fn authorize_execution(
    provider_id: &ProviderId,
    provider_config: &ProviderConfig,
    mode: ExecutionMode,
    availability: &Availability,
) -> Result<AuthorizedExecution, AuthorizationError> {
    if !provider_config.authorized {
        return Err(AuthorizationError::ProviderNotAuthorized {
            provider: provider_id.clone(),
            reason: "provider is marked `authorized: false` in workflow configuration".to_owned(),
        });
    }

    if availability.provider != *provider_id {
        return Err(AuthorizationError::ProviderMismatch {
            expected: provider_id.clone(),
            actual: availability.provider.clone(),
        });
    }

    if let Some(reset_at) = &availability.rate_limit_reset_at {
        return Err(AuthorizationError::RateLimited {
            reset_at: reset_at.clone(),
        });
    }

    if provider_id.is_codex() {
        match &availability.app_server_capability {
            CapabilityStatus::Supported => {}
            CapabilityStatus::Unsupported { reason } | CapabilityStatus::Unknown { reason } => {
                return Err(AuthorizationError::CapabilityNotSupported {
                    reason: reason.clone(),
                });
            }
        }
    }

    let missing_caps = availability
        .capabilities
        .missing_required_for_mode(mode, provider_config.effort.is_some());
    if !missing_caps.is_empty() {
        return Err(AuthorizationError::MissingRequiredCapabilities {
            provider: provider_id.clone(),
            mode,
            missing: missing_caps
                .into_iter()
                .map(|(name, detail)| format!("{name}: {detail}"))
                .collect(),
        });
    }

    let account_class = match &availability.account {
        AccountObservation::Observed(class) => {
            let codex_mismatch = provider_id.is_codex() && *class != AccountClass::ChatGpt;
            if codex_mismatch || !class.is_known() || *class != provider_config.account_class {
                return Err(AuthorizationError::UnauthorizedAccountClass {
                    expected: provider_config.account_class.clone(),
                    actual: class.clone(),
                });
            }
            class.clone()
        }
        AccountObservation::Unavailable { reason } => {
            return Err(AuthorizationError::AccountUnavailable {
                reason: reason.clone(),
            });
        }
    };

    let models = availability
        .models
        .as_ref()
        .ok_or(AuthorizationError::ModelCatalogUnavailable)?;

    let model_cap = models
        .iter()
        .find(|candidate| candidate.id == provider_config.model)
        .ok_or_else(|| AuthorizationError::ModelNotVisible {
            configured_model: provider_config.model.clone(),
        })?;

    if provider_id.is_codex() && provider_config.effort.is_none() {
        return Err(AuthorizationError::MissingRequiredEffort {
            provider: provider_id.clone(),
        });
    }

    if let Some(configured_effort) = provider_config.effort
        && !model_cap.supported_efforts.contains(&configured_effort)
    {
        return Err(AuthorizationError::UnsupportedReasoningEffort {
            model: provider_config.model.clone(),
            configured_effort,
            supported_efforts: model_cap.supported_efforts.clone(),
        });
    }

    if provider_config.approval_policy != ApprovalPolicy::OnRequest {
        return Err(AuthorizationError::ApprovalPolicyMismatch {
            expected: ApprovalPolicy::OnRequest,
            actual: provider_config.approval_policy.clone(),
        });
    }

    Ok(AuthorizedExecution {
        provider: provider_id.clone(),
        account_class,
        model: provider_config.model.clone(),
        effort: provider_config.effort,
        profile: provider_config.profile.clone(),
        approval_policy: provider_config.approval_policy.clone(),
    })
}
