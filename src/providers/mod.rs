pub mod claude;

#[derive(Clone, Debug)]
pub enum PreparedState {
    Claude(std::sync::Arc<claude::PreparedState>),
}

pub enum ProviderExecutor {
    Claude(claude::ClaudeProvider),
}

impl ProviderExecutor {
    pub async fn prepare(
        &self,
        request: crate::core::ExecutionRequest,
        credential: std::sync::Arc<crate::core::CredentialSnapshot>,
        context: std::sync::Arc<crate::core::RequestContext>,
        cancel: tokio_util::sync::CancellationToken,
    ) -> Result<crate::core::PreparedExecution, crate::core::ExecutionError> {
        match self {
            Self::Claude(provider) => provider.prepare(request, credential, context, cancel).await,
        }
    }

    pub async fn execute(
        &self,
        request: crate::core::PreparedExecution,
        credential: std::sync::Arc<crate::core::CredentialSnapshot>,
        context: std::sync::Arc<crate::core::RequestContext>,
        cancel: tokio_util::sync::CancellationToken,
    ) -> Result<crate::core::ExecutionResponse, crate::core::ExecutionError> {
        match self {
            Self::Claude(provider) => provider.execute(request, credential, context, cancel).await,
        }
    }
}
