use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::DateTime;
use symphony_agents::claude::ClaudeAgentFactory;
use symphony_agents::{AntigravityAcpAgentFactory, CodexAgentFactory, OpenCodeAgentFactory};
use symphony_core::{
    AdapterBuildContext, AdapterRegistry, AgentError, AuthorizationError, BoxFuture, ExecutionMode,
    ProviderConfig, ProviderId, RouteCheckOutcome, RouteIneligibleKind, RoutePrecheck,
    WorkflowConfig, authorize_provider_discovery, verify_native_sandbox,
};

use crate::logging::redact_and_bound;

pub fn production_registry() -> AdapterRegistry {
    let mut registry = AdapterRegistry::new();
    registry
        .register(Arc::new(CodexAgentFactory))
        .expect("Codex is registered once");
    registry
        .register(Arc::new(AntigravityAcpAgentFactory))
        .expect("Antigravity ACP is registered once");
    registry
        .register(Arc::new(ClaudeAgentFactory))
        .expect("Claude Code is registered once");
    registry
        .register(Arc::new(OpenCodeAgentFactory))
        .expect("OpenCode is registered once");
    registry
}

#[derive(Clone)]
pub struct RegistryRoutePrecheck {
    registry: AdapterRegistry,
    codex_auth_file: Option<PathBuf>,
    discovery_locks: Arc<Mutex<HashMap<ProviderId, Arc<tokio::sync::Mutex<()>>>>>,
}

impl RegistryRoutePrecheck {
    pub fn new(registry: AdapterRegistry, codex_auth_file: Option<PathBuf>) -> Self {
        Self {
            registry,
            codex_auth_file,
            discovery_locks: Arc::default(),
        }
    }

    pub fn build_agent(
        &self,
        mut context: AdapterBuildContext,
    ) -> Result<Box<dyn symphony_core::Agent>, AgentError> {
        if context.provider_id.is_codex() {
            context.auth_file.clone_from(&self.codex_auth_file);
        }
        self.registry.build_agent(context)
    }
}

impl RoutePrecheck for RegistryRoutePrecheck {
    fn check_route<'a>(
        &'a self,
        _workflow: &'a WorkflowConfig,
        provider: &'a ProviderId,
        config: &'a ProviderConfig,
        mode: ExecutionMode,
    ) -> BoxFuture<'a, RouteCheckOutcome> {
        Box::pin(async move {
            if !config.authorized {
                return rejected(
                    RouteIneligibleKind::Unauthorized,
                    "provider is unauthorized",
                );
            }
            if !config.allows_mode(mode) {
                return rejected(RouteIneligibleKind::ModeUnsupported, "mode is unauthorized");
            }
            // Dispatch and reload share discovery for each provider independently.
            let lock = self
                .discovery_locks
                .lock()
                .expect("discovery lock registry poisoned")
                .entry(provider.clone())
                .or_default()
                .clone();
            let _discovery = lock.lock().await;
            if let Err(error) = self.registry.validate_runtime(provider, config) {
                return match error {
                    AgentError::Unsupported { .. } | AgentError::Permanent { .. } => {
                        rejected(RouteIneligibleKind::Unavailable, error)
                    }
                    _ => agent_rejection(error),
                };
            }
            let agent = match self.build_agent(AdapterBuildContext {
                provider_id: provider.clone(),
                provider_config: config.clone(),
                auth_file: None,
                worktree: None,
            }) {
                Ok(agent) => agent,
                Err(error) => return agent_rejection(error),
            };
            let confinement = if provider.is_codex() {
                None
            } else {
                match verify_native_sandbox(&*agent, &config.security_policy(), None, false).await {
                    Ok(evidence) => Some(evidence),
                    Err(error) => return agent_rejection(error),
                }
            };
            let availability =
                match tokio::time::timeout(Duration::from_secs(35), agent.discover()).await {
                    Ok(Ok(availability)) => availability,
                    Ok(Err(error)) => return agent_rejection(error),
                    Err(_) => {
                        return agent_rejection(AgentError::TeardownUnconfirmed {
                            message: "provider discovery exceeded its teardown deadline".to_owned(),
                        });
                    }
                };
            match authorize_provider_discovery(
                provider,
                config,
                mode,
                &availability,
                confinement.as_ref(),
            ) {
                Ok(execution) => RouteCheckOutcome::Eligible {
                    execution: Some(execution),
                },
                Err(error) => match error {
                    AuthorizationError::ModelCatalogUnavailable
                    | AuthorizationError::ModelNotVisible { .. }
                    | AuthorizationError::UnsupportedReasoningEffort { .. }
                    | AuthorizationError::MissingRequiredEffort { .. }
                    | AuthorizationError::MissingRequiredCapabilities { .. }
                    | AuthorizationError::CapabilityNotSupported { .. } => {
                        rejected(RouteIneligibleKind::MissingCapability, error)
                    }
                    _ => agent_rejection(map_authorization_error(error)),
                },
            }
        })
    }
}

fn rejected(kind: RouteIneligibleKind, error: impl std::fmt::Display) -> RouteCheckOutcome {
    RouteCheckOutcome::Ineligible {
        kind,
        reason: redact_and_bound(&error.to_string(), 1024),
        rate_limit_reset_at: None,
        suspend_provider: false,
    }
}

fn agent_rejection(error: AgentError) -> RouteCheckOutcome {
    if matches!(error, AgentError::Transient { .. }) {
        return RouteCheckOutcome::Transient {
            reason: redact_and_bound(&error.to_string(), 1024),
        };
    }
    let (kind, rate_limit_reset_at, suspend_provider) = match &error {
        AgentError::Authentication { .. } => {
            (RouteIneligibleKind::AuthenticationFailed, None, true)
        }
        AgentError::PermissionDenied { .. } => {
            (RouteIneligibleKind::ConfinementFailed, None, false)
        }
        AgentError::RateLimited { reset_at, .. } => {
            (RouteIneligibleKind::RateLimited, *reset_at, false)
        }
        AgentError::ProtocolMismatch { .. } | AgentError::TeardownUnconfirmed { .. } => {
            (RouteIneligibleKind::Unavailable, None, true)
        }
        _ => (RouteIneligibleKind::Unavailable, None, false),
    };
    RouteCheckOutcome::Ineligible {
        kind,
        reason: redact_and_bound(&error.to_string(), 1024),
        rate_limit_reset_at,
        suspend_provider,
    }
}

fn map_authorization_error(error: AuthorizationError) -> AgentError {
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
        },
        AuthorizationError::ProfileUnavailable { .. }
        | AuthorizationError::ProfileUnsupported { .. }
        | AuthorizationError::ProfileBroader { .. }
        | AuthorizationError::ProfileMismatch { .. }
        | AuthorizationError::ApprovalPolicyMismatch { .. }
        | AuthorizationError::ProfileConfinementIncomplete { .. } => {
            AgentError::PermissionDenied { message }
        }
        AuthorizationError::ProviderMismatch { .. } => AgentError::ProtocolMismatch { message },
        _ => AgentError::Unsupported { message },
    }
}
