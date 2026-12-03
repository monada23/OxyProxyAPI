mod auth;
mod routes;

pub use auth::{ManagementAuth, ManagementAuthConfig};
pub use routes::{LegacyState, routes};

use axum::body::Body;
use http::{Request, Response};
use std::{future::Future, pin::Pin};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LegacyOperation {
    GetOAuthCallback, PostOAuthCallback, GetOAuthCallbackV8, PostOAuthCallbackV8,
    GetLatestVersion, ListPlugins, ListPluginStore, InstallPluginFromStore, DeletePlugin, PatchPluginEnabled,
    GetPluginConfig, PutPluginConfig, PatchPluginConfig, GetPluginQuota, FetchPluginQuota, ResetPluginQuota,
    GetDebug, PutDebug, GetLoggingToFile, PutLoggingToFile, GetLogsMaxTotalSizeMB, PutLogsMaxTotalSizeMB,
    GetErrorLogsMaxFiles, PutErrorLogsMaxFiles, GetUsageStatisticsEnabled, PutUsageStatisticsEnabled,
    GetProxyURL, PutProxyURL, DeleteProxyURL, APICall, GetSwitchProject, PutSwitchProject,
    GetSwitchPreviewModel, PutSwitchPreviewModel, ResetQuota, GetQuotaProviders, FetchCredentialQuota,
    ResetCredentialQuota, GetAPIKeys, PutAPIKeys, PatchAPIKeys, DeleteAPIKeys, GetAPIKeyUsage, GetUsageQueue,
    GetGeminiKeys, PutGeminiKeys, PatchGeminiKey, DeleteGeminiKey, GetInteractionsKeys, PutInteractionsKeys,
    PatchInteractionsKey, DeleteInteractionsKey, GetLogs, DeleteLogs, GetRequestErrorLogs,
    DownloadRequestErrorLog, GetRequestLogByID, GetRequestLog, PutRequestLog, GetWebsocketAuth,
    PutWebsocketAuth, GetRequestRetry, PutRequestRetry, GetMaxRetryCredentials, PutMaxRetryCredentials,
    GetMaxRetryInterval, PutMaxRetryInterval, GetForceModelPrefix, PutForceModelPrefix, GetRoutingStrategy,
    PutRoutingStrategy, GetClaudeKeys, PutClaudeKeys, PatchClaudeKey, DeleteClaudeKey, GetCodexKeys,
    PutCodexKeys, PatchCodexKey, DeleteCodexKey, GetXAIKeys, PutXAIKeys, PatchXAIKey, DeleteXAIKey,
    GetMetaKeys, PutMetaKeys, PatchMetaKey, DeleteMetaKey, GetOpenAICompat, PutOpenAICompat,
    PatchOpenAICompat, DeleteOpenAICompat, GetVertexCompatKeys, PutVertexCompatKeys, PatchVertexCompatKey,
    DeleteVertexCompatKey, GetOAuthExcludedModels, PutOAuthExcludedModels, PatchOAuthExcludedModels,
    DeleteOAuthExcludedModels, GetOAuthModelAlias, PutOAuthModelAlias, PatchOAuthModelAlias,
    DeleteOAuthModelAlias, GetOAuthRequestScopedErrors, PutOAuthRequestScopedErrors,
    PatchOAuthRequestScopedErrors, DeleteOAuthRequestScopedErrors, ListAuthFiles, GetAuthFileModels,
    GetStaticModelDefinitions, DownloadAuthFile, UploadAuthFile, DeleteAuthFile, PatchAuthFileStatus,
    PatchAuthFileFields, RefreshAuthFiles, ImportVertexCredential, RequestAnthropicToken,
    RequestCodexToken, RequestAntigravityToken, RequestKimiToken, RequestKimiAIToken, RequestXAIToken,
    RequestDevinToken, RequestMetaToken, GetAuthStatus, CancelAuthSession, GetServerID,
    DeleteSessionAffinity, RefreshModelDefinitions, GetInFlightRequests, UploadAuthFileV8,
    DeleteAuthFileV8, VerifyAuthFileV8, ImportOAuthV8, StartOAuthV8, StartSIWCBind,
    GetSIWCStatus, ResetModelDefinitions,
}

pub trait LegacyOperations: Send + Sync {
    fn execute(&self, operation: LegacyOperation, request: Request<Body>) -> Pin<Box<dyn Future<Output = Response<Body>> + Send + '_>>;
    fn config_changed(&self, snapshot: crate::config::ConfigSnapshot) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + '_>>;
}
