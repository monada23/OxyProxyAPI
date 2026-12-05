//! Legacy management credential and OAuth adapters for the selected application authority.
mod files;
mod sessions;
use super::LegacyOperation;
use crate::{
    core::CredentialSnapshot,
    runtime::{
        assembly::Application,
        credentials::{Credentials, validate_file_name},
        oauth::OAuthManager,
    },
};
use axum::{
    body::{Body, to_bytes},
    http::{Request, Response, StatusCode, header},
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    path::Path,
    sync::{Arc, Mutex},
};
use tokio::sync::Mutex as AsyncMutex;
use tokio_util::sync::CancellationToken;

#[derive(Clone)]
pub struct AuthOperations {
    application: Arc<Application>,
    oauth: Arc<OAuthManager>,
    sessions: Arc<Mutex<BTreeMap<String, Arc<sessions::Session>>>>,
    mutation: Arc<AsyncMutex<()>>,
}
impl AuthOperations {
    pub fn new(application: Arc<Application>) -> Self {
        Self {
            oauth: Arc::new(OAuthManager::new(application.transport.clone())),
            application,
            sessions: Arc::default(),
            mutation: Arc::default(),
        }
    }
    pub async fn handle(
        &self,
        operation: LegacyOperation,
        request: Request<Body>,
    ) -> Result<Response<Body>, Request<Body>> {
        use LegacyOperation::*;
        if !matches!(
            operation,
            ListAuthFiles
                | GetAPIKeyUsage
                | ResetQuota
                | GetAuthFileModels
                | DownloadAuthFile
                | UploadAuthFile
                | DeleteAuthFile
                | PatchAuthFileStatus
                | PatchAuthFileFields
                | RefreshAuthFiles
                | ImportVertexCredential
                | RequestAnthropicToken
                | RequestCodexToken
                | RequestAntigravityToken
                | RequestKimiToken
                | RequestKimiAIToken
                | RequestXAIToken
                | RequestDevinToken
                | RequestMetaToken
                | GetAuthStatus
                | CancelAuthSession
                | GetOAuthCallback
                | PostOAuthCallback
                | GetOAuthCallbackV8
                | PostOAuthCallbackV8
                | UploadAuthFileV8
                | DeleteAuthFileV8
                | VerifyAuthFileV8
                | ImportOAuthV8
                | StartOAuthV8
                | StartSIWCBind
                | GetSIWCStatus
        ) {
            return Err(request);
        }
        if self.unavailable() {
            return Ok(empty(StatusCode::NOT_FOUND));
        }
        let result = match operation {
            ListAuthFiles => self.list(&request),
            GetAPIKeyUsage => self.api_key_usage(),
            ResetQuota => self.reset_quota(request).await,
            GetAuthFileModels => self.models(&request),
            DownloadAuthFile => self.download(&request),
            UploadAuthFile | UploadAuthFileV8 => {
                self.upload(operation == UploadAuthFileV8, request).await
            }
            DeleteAuthFile | DeleteAuthFileV8 => self.delete(request).await,
            PatchAuthFileStatus | PatchAuthFileFields => {
                self.patch(operation == PatchAuthFileStatus, request).await
            }
            RefreshAuthFiles => self.refresh(request).await,
            VerifyAuthFileV8 => self.verify(request).await,
            ImportVertexCredential => self.import_vertex(request).await,
            ImportOAuthV8 => {
                let provider = query(&request).get("provider").cloned().unwrap_or_default();
                match provider.trim().to_ascii_lowercase().as_str() {
                    "" => error(StatusCode::BAD_REQUEST, "provider is required"),
                    "vertex" => self.import_vertex(request).await,
                    _ => error(StatusCode::NOT_FOUND, "provider_not_found"),
                }
            }
            RequestAnthropicToken => self.start_oauth(Some("claude"), request).await,
            RequestCodexToken => self.start_oauth(Some("codex"), request).await,
            RequestAntigravityToken => self.start_oauth(Some("antigravity"), request).await,
            RequestDevinToken => self.start_oauth(Some("devin"), request).await,
            RequestKimiToken => self.start_oauth(Some("kimi"), request).await,
            RequestKimiAIToken => self.start_oauth(Some("kimi-ai"), request).await,
            RequestXAIToken => self.start_oauth(Some("xai"), request).await,
            RequestMetaToken => self.start_oauth(Some("meta"), request).await,
            StartOAuthV8 => self.start_oauth(None, request).await,
            StartSIWCBind => self.start_siwc(request).await,
            GetSIWCStatus => self.siwc_status(&request),
            GetAuthStatus => self.auth_status(request).await,
            CancelAuthSession => self.cancel_session(request).await,
            GetOAuthCallback | PostOAuthCallback => self.oauth_callback(request, false).await,
            GetOAuthCallbackV8 | PostOAuthCallbackV8 => self.oauth_callback(request, true).await,
            _ => unreachable!(),
        };
        Ok(result)
    }
    fn unavailable(&self) -> bool {
        self.application.home.is_some()
            || self.application.current_home().is_some()
            || self.application.credentials.is_none()
    }
    fn credentials(&self) -> &Credentials {
        self.application
            .credentials
            .as_deref()
            .expect("availability checked")
    }
    fn lookup(&self, name: &str, index: &str) -> Option<Arc<CredentialSnapshot>> {
        self.application
            .scheduler
            .credentials()
            .into_iter()
            .find(|auth| {
                (name.is_empty() || auth.id.as_ref() == name || auth.file_name.as_ref() == name)
                    && (index.is_empty() || auth.auth_index.as_ref() == index)
            })
    }
    /// Mount on the source public callback paths with availability gating only.
    pub async fn public_callback(&self, mut request: Request<Body>) -> Response<Body> {
        let path = request.uri().path().to_owned();
        let devin = matches!(path.as_str(), "/callback" | "/devin/callback");
        let callback_provider = match path.as_str() {
            "/anthropic/callback" => Some("claude"),
            "/codex/callback" => Some("codex"),
            "/antigravity/callback" => Some("antigravity"),
            _ => None,
        };
        let mut response = async {
            if self.unavailable() {
                return empty(StatusCode::NOT_FOUND);
            }
            if let Some(provider) = if devin { Some("devin") } else { callback_provider } {
                let mut parameters = BTreeMap::new();
                for (key, value) in url::form_urlencoded::parse(
                    request.uri().query().unwrap_or("").as_bytes(),
                ) {
                    parameters.entry(key.into_owned()).or_insert(value.into_owned());
                }
                let code = parameters.get("code").map(|value| value.trim()).unwrap_or("");
                let state = parameters.get("state").map(|value| value.trim()).unwrap_or("");
                let rejection = parameters.get("error").map(String::as_str).unwrap_or("");
                let rejection = if devin { rejection.trim() } else { rejection };
                let rejection = if rejection.is_empty() {
                    parameters.get("error_description").map(String::as_str).unwrap_or("")
                } else {
                    rejection
                }.trim();
                if devin && code.is_empty() && rejection.is_empty() {
                    return error(StatusCode::BAD_REQUEST, "code or error is required");
                }
                let query = url::form_urlencoded::Serializer::new(String::new())
                    .extend_pairs([
                        ("provider", provider),
                        ("code", code),
                        ("state", state),
                        ("error", rejection),
                    ])
                    .finish();
                *request.uri_mut() = format!("{path}?{query}").parse().expect("encoded callback URI");
            }
            let response = self.oauth_callback(request, false).await;
            if devin && !response.status().is_success() {
                return error(StatusCode::BAD_REQUEST, "invalid or expired OAuth callback");
            }
            if path == "/codex/callback"
                && response
                    .extensions()
                    .get::<sessions::SiwcCallbackRequiresV8>()
                    .is_some()
            {
                return response;
            }
            Response::builder().status(StatusCode::OK).header(header::CONTENT_TYPE,"text/html; charset=utf-8").body(Body::from("<html><head><meta charset=\"utf-8\"><title>Authentication successful</title><script>setTimeout(function(){window.close();},5000);</script></head><body><h1>Authentication successful!</h1><p>You can close this window.</p><p>This window will close automatically in 5 seconds.</p></body></html>")).expect("static response")
        }.await;
        if devin {
            response.headers_mut().insert(header::CACHE_CONTROL, header::HeaderValue::from_static("no-store"));
        }
        response
    }
}
fn query(request: &Request<Body>) -> BTreeMap<String, String> {
    url::form_urlencoded::parse(request.uri().query().unwrap_or("").as_bytes())
        .into_owned()
        .collect()
}
fn safe_name(name: &str) -> bool {
    !name.is_empty()
        && !name.contains(['/', '\\'])
        && validate_file_name(name).is_ok()
        && Path::new(name).components().count() == 1
}
fn json_response(status: StatusCode, value: Value) -> Response<Body> {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(serde_json::to_vec(&value).expect("JSON value")))
        .expect("valid response")
}
fn error(status: StatusCode, message: &str) -> Response<Body> {
    json_response(status, json!({"error":message}))
}
fn empty(status: StatusCode) -> Response<Body> {
    Response::builder()
        .status(status)
        .body(Body::empty())
        .expect("valid response")
}
async fn json_body(request: Request<Body>) -> Result<Value, Response<Body>> {
    let bytes = to_bytes(request.into_body(), usize::MAX)
        .await
        .map_err(|failure| {
            error(
                if crate::runtime::http::body_limit::is_too_large(&failure) {
                    StatusCode::PAYLOAD_TOO_LARGE
                } else {
                    StatusCode::BAD_REQUEST
                },
                "invalid request body",
            )
        })?;
    if bytes.iter().all(u8::is_ascii_whitespace) {
        return Ok(json!({}));
    }
    serde_json::from_slice::<Value>(&bytes)
        .ok()
        .filter(Value::is_object)
        .ok_or_else(|| error(StatusCode::BAD_REQUEST, "invalid request body"))
}
fn attr<'a>(auth: &'a CredentialSnapshot, key: &str) -> &'a str {
    auth.attributes.get(key).map(String::as_str).unwrap_or("")
}
fn meta<'a>(auth: &'a CredentialSnapshot, key: &str) -> &'a str {
    auth.metadata.get(key).and_then(Value::as_str).unwrap_or("")
}
