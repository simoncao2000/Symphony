//! Agent Client Protocol (ACP) transport and provider adapters.
//!
//! [`transport`], [`wire`], and [`session`] implement generic ACP v1 JSON-RPC 2.0 over stdio.
//! [`antigravity`] layers Antigravity CLI (`agy acp`) configuration, model/effort mapping,
//! and security posture on top.

pub mod antigravity;
pub mod session;
pub mod transport;
pub mod wire;

pub use antigravity::{
    ANTIGRAVITY_ACP_PROVIDER_ID, AntigravityAcpAgent, AntigravityAcpAgentFactory,
    antigravity_acp_capabilities, antigravity_acp_provider_id, parse_agy_usage_json,
};
