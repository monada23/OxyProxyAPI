pub mod codex_device;
pub mod device;
mod devin;
pub mod forwarder;
pub mod providers;
use super::{Result, RuntimeError};
use crate::transport::{ProxyConfig, Transport, TransportProfile};
use base64::Engine;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio_util::sync::CancellationToken;

#[derive(Clone)]
pub struct OAuthSpec {
    pub provider: String,
    pub authorization_url: String,
    pub token_url: String,
    pub client_id: String,
    pub client_secret: Option<String>,
    pub scopes: Vec<String>,
    pub extra_authorize: Vec<(String, String)>,
    pub extra_token: Vec<(String, String)>,
    pub profile: TransportProfile,
}
#[derive(Clone, Serialize, Deserialize)]
pub struct OAuthStatus {
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub credential: Option<Value>,
}
struct Flow {
    spec: OAuthSpec,
    redirect: String,
    verifier: String,
    expires: tokio::time::Instant,
    status: OAuthStatus,
    cancel: CancellationToken,
}
pub struct OAuthManager {
    flows: Mutex<HashMap<String, Flow>>,
    transport: Arc<Transport>,
}
fn random() -> Result<String> {
    let mut bytes = [0; 32];
    getrandom::fill(&mut bytes).map_err(|error| RuntimeError::Storage(error.to_string()))?;
    Ok(base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes))
}
impl OAuthManager {
    pub fn new(transport: Arc<Transport>) -> Self {
        Self {
            flows: Mutex::new(HashMap::new()),
            transport,
        }
    }
    pub fn begin(&self, spec: OAuthSpec, redirect: String) -> Result<(String, String)> {
        let state = random()?;
        let mut entropy = vec![0; if spec.provider == "devin" { 64 } else { 96 }];
        getrandom::fill(&mut entropy).map_err(|error| RuntimeError::Storage(error.to_string()))?;
        let verifier = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(entropy);
        let challenge = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(Sha256::digest(verifier.as_bytes()));
        let mut url = url::Url::parse(&spec.authorization_url)
            .map_err(|error| RuntimeError::Invalid(error.to_string()))?;
        {
            let mut query = url.query_pairs_mut();
            if spec.provider == "devin" {
                if !redirect.is_empty() {
                    query.append_pair("redirect_uri", &redirect);
                }
                query.append_pair("state", &state);
                for (key, value) in &spec.extra_authorize {
                    query.append_pair(key, value);
                }
                query
                    .append_pair("code_challenge", &challenge)
                    .append_pair("code_challenge_method", "S256");
                if redirect.is_empty() {
                    query.append_pair("cli_pkce_marker", "1");
                }
            } else {
                query
                    .append_pair("response_type", "code")
                    .append_pair("client_id", &spec.client_id)
                    .append_pair("redirect_uri", &redirect)
                    .append_pair("scope", &spec.scopes.join(" "))
                    .append_pair("state", &state)
                    .append_pair("code_challenge", &challenge)
                    .append_pair("code_challenge_method", "S256");
                for (key, value) in &spec.extra_authorize {
                    query.append_pair(key, value);
                }
            }
        }
        let now = tokio::time::Instant::now();
        let mut flows = self
            .flows
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        flows.retain(|_, flow| {
            if flow.expires <= now {
                flow.cancel.cancel();
                false
            } else {
                true
            }
        });
        flows.insert(
            state.clone(),
            Flow {
                spec,
                redirect,
                verifier,
                expires: now + Duration::from_secs(600),
                status: OAuthStatus {
                    status: "wait".into(),
                    error: None,
                    credential: None,
                },
                cancel: CancellationToken::new(),
            },
        );
        Ok((state, url.into()))
    }
    pub fn status(&self, state: &str) -> Result<OAuthStatus> {
        let flows = self
            .flows
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let flow = flows
            .get(state)
            .filter(|flow| flow.expires > tokio::time::Instant::now())
            .ok_or_else(|| RuntimeError::Invalid("OAuth state not found or expired".into()))?;
        let mut status = flow.status.clone();
        status.credential = None;
        Ok(status)
    }
    pub async fn callback(
        &self,
        state: &str,
        code: &str,
        rejection: Option<&str>,
        proxy: ProxyConfig,
    ) -> Result<Value> {
        let mut parameters =
            BTreeMap::from([("state".into(), state.into()), ("code".into(), code.into())]);
        if let Some(error) = rejection {
            parameters.insert("error".into(), error.into());
        }
        self.callback_parameters(state, &parameters, proxy).await
    }
    pub fn cancel(&self, state: &str) {
        if let Some(flow) = self
            .flows
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .remove(state)
        {
            flow.cancel.cancel();
        }
    }
    pub fn close(&self) {
        for (_, flow) in self
            .flows
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .drain()
        {
            flow.cancel.cancel();
        }
    }
}
