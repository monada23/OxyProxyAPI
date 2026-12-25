pub mod antigravity;
pub mod claude;
pub mod codex;
pub mod copilot;
pub mod devin;
pub mod gemini;
pub mod kimi;
pub mod meta;
pub mod openai;
mod request_summary;
pub mod xai;

use std::sync::Arc;

#[derive(Clone, Debug)]
pub enum PreparedState {
    Antigravity(Arc<antigravity::PreparedState>),
    Claude(Arc<claude::PreparedState>),
    Codex(Arc<codex::PreparedState>),
    Copilot(Arc<copilot::PreparedState>),
    Devin(Arc<devin::PreparedState>),
    Gemini(Arc<gemini::continuation::Tracker>),
    Meta(Arc<meta::PreparedState>),
    OpenAi(Arc<openai::PreparedState>),
    Xai(Arc<xai::PreparedState>),
}
pub enum ProviderExecutor {
    Antigravity(antigravity::AntigravityProvider),
    Claude(claude::ClaudeProvider),
    Codex(codex::CodexProvider),
    Copilot(copilot::CopilotProvider),
    Devin(devin::DevinProvider),
    Gemini(gemini::GeminiProvider),
    Kimi(kimi::KimiProvider),
    Meta(meta::MetaProvider),
    OpenAi(openai::OpenAiCompatProvider),
    Xai(Arc<xai::XaiProvider>),
}

type CoreResult<T> = Result<T, crate::core::ExecutionError>;

impl ProviderExecutor {
    pub async fn prepare(
        &self,
        request: crate::core::ExecutionRequest,
        credential: Arc<crate::core::CredentialSnapshot>,
        context: Arc<crate::core::RequestContext>,
        cancel: tokio_util::sync::CancellationToken,
    ) -> CoreResult<crate::core::PreparedExecution> {
        match self {
            Self::Antigravity(p) => p.prepare(request, credential, context, cancel).await,
            Self::Claude(p) => p.prepare(request, credential, context, cancel).await,
            Self::Codex(p) => p.prepare(request, credential, context, cancel).await,
            Self::Copilot(p) => p.prepare(request, credential, context, cancel).await,
            Self::Devin(p) => p.prepare(request, credential, context, cancel).await,
            Self::Gemini(p) => p.prepare(request, credential, context, cancel).await,
            Self::Kimi(p) => p.prepare(request, credential, context, cancel).await,
            Self::Meta(p) => p.prepare(request, credential, context, cancel).await,
            Self::OpenAi(p) => p.prepare(request, credential, context, cancel).await,
            Self::Xai(p) => p.prepare(request, credential, context, cancel).await,
        }
    }
    pub async fn execute(
        &self,
        request: crate::core::PreparedExecution,
        credential: Arc<crate::core::CredentialSnapshot>,
        context: Arc<crate::core::RequestContext>,
        cancel: tokio_util::sync::CancellationToken,
    ) -> CoreResult<crate::core::ExecutionResponse> {
        match self {
            Self::Antigravity(p) => p.execute(request, credential, context, cancel).await,
            Self::Claude(p) => p.execute(request, credential, context, cancel).await,
            Self::Codex(p) => p.execute(request, credential, context, cancel).await,
            Self::Copilot(p) => p.execute(request, credential, context, cancel).await,
            Self::Devin(p) => p.execute(request, credential, context, cancel).await,
            Self::Gemini(p) => p.execute(request, credential, context, cancel).await,
            Self::Kimi(p) => p.execute(request, credential, context, cancel).await,
            Self::Meta(p) => p.execute(request, credential, context, cancel).await,
            Self::OpenAi(p) => p.execute(request, credential, context, cancel).await,
            Self::Xai(p) => p.execute(request, credential, context, cancel).await,
        }
    }
    pub async fn refresh(
        &self,
        credential: Arc<crate::core::CredentialSnapshot>,
        cancel: tokio_util::sync::CancellationToken,
    ) -> CoreResult<Arc<crate::core::CredentialSnapshot>> {
        match self {
            Self::Antigravity(p) => p.refresh(credential, cancel).await,
            Self::Claude(p) => p.refresh(credential, cancel).await,
            Self::Codex(p) => p.refresh(credential, cancel).await,
            Self::Copilot(p) => p.refresh(credential, cancel).await,
            Self::Devin(p) => p.refresh(credential, cancel).await.map(Arc::new),
            Self::Gemini(p) => p.refresh(credential, cancel).await,
            Self::Kimi(p) => p.refresh(credential, cancel).await,
            Self::Meta(p) => p.refresh(credential, cancel).await.map(Arc::new),
            Self::OpenAi(p) => p.refresh(credential, cancel).await,
            Self::Xai(p) => p.refresh(credential, cancel).await.map(Arc::new),
        }
    }
    pub async fn http_request(
        &self,
        request: crate::core::PreparedRequest,
        credential: Arc<crate::core::CredentialSnapshot>,
        cancel: tokio_util::sync::CancellationToken,
    ) -> CoreResult<crate::core::ExecutionResponse> {
        match self {
            Self::Antigravity(p) => p.http_request(request, credential, cancel).await,
            Self::Claude(p) => p.http_request(request, credential, cancel).await,
            Self::Codex(p) => p.http_request(request, credential, cancel).await,
            Self::Copilot(p) => p.http_request(request, credential, cancel).await,
            Self::Devin(p) => p.http_request(request, credential, cancel).await,
            Self::Gemini(p) => p.http_request(request, credential, cancel).await,
            Self::Kimi(p) => p.http_request(request, credential, cancel).await,
            Self::Meta(p) => p.http_request(request, credential, cancel).await,
            Self::OpenAi(p) => p.http_request(request, credential, cancel).await,
            Self::Xai(p) => p.http_request(request, credential, cancel).await,
        }
    }
}
