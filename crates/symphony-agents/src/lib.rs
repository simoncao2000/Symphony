#![forbid(unsafe_code)]

//! Agent adapters for Symphony.

pub mod codex;

pub use symphony_core::policy::{
    AccountClass, AccountObservation, ApprovalPolicy, AuthorizationError, AuthorizedExecution,
    Availability, CapabilityStatus, ModelCapability, ModelId, ProfileConfinement, ProfileName,
    ProfileObservation, REQUIRED_PROFILE_NAME, ReasoningEffort, authorize_discovery,
};

/// Returns the operator-owned confinement profile name required by the Codex adapter in Phase 1.
pub const fn phase1_required_profile() -> &'static str {
    REQUIRED_PROFILE_NAME
}
