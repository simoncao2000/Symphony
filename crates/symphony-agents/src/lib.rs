#![forbid(unsafe_code)]

//! Agent adapters for Symphony.

pub mod acp;
pub mod claude;
pub mod codex;
pub mod opencode;

pub use acp::{
    ANTIGRAVITY_ACP_PROVIDER_ID, AntigravityAcpAgent, AntigravityAcpAgentFactory,
    antigravity_acp_capabilities, antigravity_acp_provider_id, parse_agy_usage_json,
};
pub use codex::{CodexAgent, CodexAgentFactory};
pub use opencode::{
    OPENCODE_PROVIDER_ID, OpenCodeAgent, OpenCodeAgentFactory, opencode_capabilities,
    opencode_provider_id,
};
pub use symphony_core::policy::{
    AccountClass, AccountObservation, ApprovalPolicy, AuthorizationError, AuthorizedExecution,
    Availability, CODEX_PROVIDER_ID, CapabilityStatus, ModelCapability, ModelId, ProfileName,
    ProviderCapabilities, ProviderId, REQUIRED_PROFILE_NAME, ReasoningEffort, TaskCategory,
    authorize_discovery, authorize_provider_discovery,
};

/// Returns the operator-owned confinement profile name required by the Codex adapter in Phase 1.
pub const fn phase1_required_profile() -> &'static str {
    REQUIRED_PROFILE_NAME
}

/// Native tool policies prompt on these common destructive and system command prefixes.
const CONSEQUENTIAL_COMMANDS: &[&str] = &[
    "rm",
    "git push",
    "gh pr merge",
    "git reset --hard",
    "git clean",
    "sudo",
    "doas",
    "brew install",
    "brew uninstall",
    "npm install -g",
    "npm i -g",
    "pnpm add -g",
    "yarn global",
    "apt",
    "chown",
    "launchctl",
    "systemctl",
];
