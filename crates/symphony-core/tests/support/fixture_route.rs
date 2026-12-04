use symphony_core::{
    BoxFuture, ExecutionMode, ProviderConfig, ProviderId, RouteCheckOutcome, RoutePrecheck,
    WorkflowConfig,
};

pub struct FixturePrecheck;

impl RoutePrecheck for FixturePrecheck {
    fn check_route<'a>(
        &'a self,
        _workflow: &'a WorkflowConfig,
        _provider: &'a ProviderId,
        _config: &'a ProviderConfig,
        _mode: ExecutionMode,
    ) -> BoxFuture<'a, RouteCheckOutcome> {
        Box::pin(async {
            RouteCheckOutcome::Eligible {
                execution: None,
                limits: None,
            }
        })
    }
}
