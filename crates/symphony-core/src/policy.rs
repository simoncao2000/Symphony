use std::fmt;

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::workflow::WorkflowConfig;

/// Pinned Phase 1 operator-owned confinement profile name.
pub const REQUIRED_PROFILE_NAME: &str = "symphony-worktree";

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum AccountClass {
    #[serde(rename = "chatgpt")]
    ChatGpt,
    #[serde(rename = "api_key", alias = "api-key")]
    ApiKey,
    #[serde(untagged)]
    Unknown(String),
}

impl fmt::Display for AccountClass {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ChatGpt => f.write_str("chatgpt"),
            Self::ApiKey => f.write_str("api_key"),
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

/// Observed effective confinement guarantees reported for the active profile.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProfileConfinement {
    pub profile_name: ProfileName,
    pub approval_policy: ApprovalPolicy,
    pub worktree_write_only: bool,
    pub restricted_reads: bool,
    pub network_disabled: bool,
    pub git_metadata_read_only: bool,
    pub local_sockets_denied: bool,
    pub integration_and_shell_isolation: bool,
    pub git_hooks_disabled: bool,
}

impl ProfileConfinement {
    pub fn required_symphony_worktree() -> Self {
        Self {
            profile_name: ProfileName::required(),
            approval_policy: ApprovalPolicy::Never,
            worktree_write_only: true,
            restricted_reads: true,
            network_disabled: true,
            git_metadata_read_only: true,
            local_sockets_denied: true,
            integration_and_shell_isolation: true,
            git_hooks_disabled: true,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ProfileObservation {
    Effective(ProfileConfinement),
    Broader {
        profile_name: Option<String>,
        reason: String,
    },
    Unsupported {
        reason: String,
    },
    Unavailable {
        reason: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum CapabilityStatus {
    Supported,
    Unsupported { reason: String },
    Unknown { reason: String },
}

/// Provider discovery snapshot evaluated against `WorkflowConfig`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Availability {
    pub account: AccountObservation,
    /// `None` means the model catalog could not be retrieved (fail closed).
    pub models: Option<Vec<ModelCapability>>,
    pub effective_profile: ProfileObservation,
    pub app_server_capability: CapabilityStatus,
    pub rate_limit_reset_at: Option<String>,
}

/// Proof-carrying authorization output produced by `authorize_discovery`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthorizedExecution {
    pub account_class: AccountClass,
    pub model: ModelId,
    pub effort: ReasoningEffort,
    pub profile: ProfileName,
    pub approval_policy: ApprovalPolicy,
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum AuthorizationError {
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

    #[error("effective confinement profile evidence is unavailable (fail closed): {reason}")]
    ProfileUnavailable { reason: String },

    #[error("required confinement profile is unsupported on this host/provider: {reason}")]
    ProfileUnsupported { reason: String },

    #[error("observed profile `{}` is broader than authorized confinement: {reason}", profile.as_deref().unwrap_or("<unnamed>"))]
    ProfileBroader {
        profile: Option<String>,
        reason: String,
    },

    #[error("observed profile `{actual}` does not match pinned profile `{expected}`")]
    ProfileMismatch {
        expected: ProfileName,
        actual: ProfileName,
    },

    #[error("observed approval policy `{actual}` is broader than required `{expected}`")]
    ApprovalPolicyMismatch {
        expected: ApprovalPolicy,
        actual: ApprovalPolicy,
    },

    #[error("observed profile `{profile}` is missing required confinement controls: {}", missing_controls.join(", "))]
    ProfileConfinementIncomplete {
        profile: ProfileName,
        missing_controls: Vec<&'static str>,
    },

    #[error("required app-server capability is not supported: {reason}")]
    CapabilityNotSupported { reason: String },

    #[error("provider account is currently rate-limited until `{reset_at}`")]
    RateLimited { reset_at: String },
}

/// Pure discovery authorization policy callable by B/C/D and CLI preflight fixtures.
///
/// Fails closed whenever account class, model visibility, reasoning effort, effective
/// confinement profile, or required capabilities are missing, broader, or unsupported.
pub fn authorize_discovery(
    config: &WorkflowConfig,
    availability: &Availability,
) -> Result<AuthorizedExecution, AuthorizationError> {
    if let Some(reset_at) = &availability.rate_limit_reset_at {
        return Err(AuthorizationError::RateLimited {
            reset_at: reset_at.clone(),
        });
    }

    match &availability.app_server_capability {
        CapabilityStatus::Supported => {}
        CapabilityStatus::Unsupported { reason } | CapabilityStatus::Unknown { reason } => {
            return Err(AuthorizationError::CapabilityNotSupported {
                reason: reason.clone(),
            });
        }
    }

    let account_class = match &availability.account {
        AccountObservation::Observed(class) => {
            if *class != AccountClass::ChatGpt || *class != config.codex.account_class {
                return Err(AuthorizationError::UnauthorizedAccountClass {
                    expected: config.codex.account_class.clone(),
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
        .find(|candidate| candidate.id == config.codex.model)
        .ok_or_else(|| AuthorizationError::ModelNotVisible {
            configured_model: config.codex.model.clone(),
        })?;

    if !model_cap.supported_efforts.contains(&config.codex.effort) {
        return Err(AuthorizationError::UnsupportedReasoningEffort {
            model: config.codex.model.clone(),
            configured_effort: config.codex.effort,
            supported_efforts: model_cap.supported_efforts.clone(),
        });
    }

    let effective = match &availability.effective_profile {
        ProfileObservation::Effective(confinement) => confinement,
        ProfileObservation::Broader {
            profile_name,
            reason,
        } => {
            return Err(AuthorizationError::ProfileBroader {
                profile: profile_name.clone(),
                reason: reason.clone(),
            });
        }
        ProfileObservation::Unsupported { reason } => {
            return Err(AuthorizationError::ProfileUnsupported {
                reason: reason.clone(),
            });
        }
        ProfileObservation::Unavailable { reason } => {
            return Err(AuthorizationError::ProfileUnavailable {
                reason: reason.clone(),
            });
        }
    };

    if effective.profile_name != config.codex.profile
        || effective.profile_name.as_str() != REQUIRED_PROFILE_NAME
    {
        return Err(AuthorizationError::ProfileMismatch {
            expected: config.codex.profile.clone(),
            actual: effective.profile_name.clone(),
        });
    }

    if effective.approval_policy != config.codex.approval_policy
        || effective.approval_policy != ApprovalPolicy::Never
    {
        return Err(AuthorizationError::ApprovalPolicyMismatch {
            expected: config.codex.approval_policy.clone(),
            actual: effective.approval_policy.clone(),
        });
    }

    let mut missing_controls = Vec::new();
    if !effective.worktree_write_only {
        missing_controls.push("worktree_write_only");
    }
    if !effective.restricted_reads {
        missing_controls.push("restricted_reads");
    }
    if !effective.network_disabled {
        missing_controls.push("network_disabled");
    }
    if !effective.git_metadata_read_only {
        missing_controls.push("git_metadata_read_only");
    }
    if !effective.local_sockets_denied {
        missing_controls.push("local_sockets_denied");
    }
    if !effective.integration_and_shell_isolation {
        missing_controls.push("integration_and_shell_isolation");
    }
    if !effective.git_hooks_disabled {
        missing_controls.push("git_hooks_disabled");
    }
    if !missing_controls.is_empty() {
        return Err(AuthorizationError::ProfileConfinementIncomplete {
            profile: effective.profile_name.clone(),
            missing_controls,
        });
    }

    Ok(AuthorizedExecution {
        account_class,
        model: config.codex.model.clone(),
        effort: config.codex.effort,
        profile: config.codex.profile.clone(),
        approval_policy: config.codex.approval_policy.clone(),
    })
}
