use super::{
    Flow, OAuthManager, OAuthSpec, OAuthStatus,
    device::DeviceAuthorization,
    providers::{CODEX_CLIENT_ID, codex_credential},
    random,
};
use crate::{
    runtime::{Result, RuntimeError},
    transport::{ProxyConfig, TransportProfile},
};
use http::{HeaderMap, StatusCode};
use serde_json::{Value, json};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

#[derive(Clone)]
pub struct CodexDeviceEndpoints {
    pub user_code: String,
    pub poll: String,
    pub exchange: String,
}
impl Default for CodexDeviceEndpoints {
    fn default() -> Self {
        Self {
            user_code: "https://auth.openai.com/api/accounts/deviceauth/usercode".into(),
            poll: "https://auth.openai.com/api/accounts/deviceauth/token".into(),
            exchange: "https://auth.openai.com/oauth/token".into(),
        }
    }
}
impl OAuthManager {
    pub async fn start_codex_device(
        &self,
        endpoints: Option<&CodexDeviceEndpoints>,
        proxy: ProxyConfig,
        cancel: &CancellationToken,
    ) -> Result<DeviceAuthorization> {
        let default = CodexDeviceEndpoints::default();
        let endpoints = endpoints.unwrap_or(&default);
        let (status, value) = self
            .device_json(
                &endpoints.user_code,
                HeaderMap::new(),
                &json!({"client_id":CODEX_CLIENT_ID}),
                proxy,
                cancel,
            )
            .await?;
        if !status.is_success() {
            return Err(RuntimeError::Storage(format!(
                "codex device code request returned {status}"
            )));
        }
        let code = value["user_code"]
            .as_str()
            .filter(|code| !code.trim().is_empty())
            .or_else(|| value["usercode"].as_str())
            .unwrap_or_default()
            .trim()
            .to_owned();
        let id = value["device_auth_id"]
            .as_str()
            .unwrap_or_default()
            .trim()
            .to_owned();
        if id.is_empty() || code.is_empty() {
            return Err(RuntimeError::Invalid(
                "codex device flow did not return required fields".into(),
            ));
        }
        let interval = value["interval"]
            .as_u64()
            .or_else(|| {
                value["interval"]
                    .as_str()
                    .and_then(|text| text.trim().parse().ok())
            })
            .filter(|interval| *interval > 0)
            .unwrap_or(5);
        let state = random()?;
        let spec = OAuthSpec {
            provider: "codex".into(),
            authorization_url: endpoints.user_code.clone(),
            token_url: endpoints.exchange.clone(),
            client_id: CODEX_CLIENT_ID.into(),
            client_secret: None,
            scopes: Vec::new(),
            extra_authorize: Vec::new(),
            extra_token: Vec::new(),
            profile: TransportProfile::Standard,
        };
        self.flows
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .insert(
                state.clone(),
                Flow {
                    spec,
                    redirect: "https://auth.openai.com/deviceauth/callback".into(),
                    verifier: String::new(),
                    expires: tokio::time::Instant::now() + Duration::from_secs(900),
                    status: OAuthStatus {
                        status: "wait".into(),
                        error: None,
                        credential: None,
                    },
                    cancel: cancel.child_token(),
                },
            );
        Ok(DeviceAuthorization {
            state,
            user_code: code,
            verification_uri: "https://auth.openai.com/codex/device".into(),
            verification_uri_complete: String::new(),
            expires_in: 900,
            interval,
            device_code: id,
            token_endpoint: endpoints.poll.clone(),
            headers: HeaderMap::new(),
            client_id: CODEX_CLIENT_ID.into(),
            provider: "codex".into(),
            device_id: String::new(),
        })
    }
    pub(super) async fn poll_codex_device(
        &self,
        device: DeviceAuthorization,
        proxy: ProxyConfig,
    ) -> Result<Value> {
        let (spec, redirect, cancel, deadline) = {
            let mut flows = self
                .flows
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            let flow = flows
                .get_mut(&device.state)
                .filter(|flow| flow.status.status == "wait")
                .ok_or_else(|| {
                    RuntimeError::Invalid("device flow missing or already consumed".into())
                })?;
            flow.status.status = "exchanging".into();
            (
                flow.spec.clone(),
                flow.redirect.clone(),
                flow.cancel.clone(),
                flow.expires,
            )
        };
        let result=async {loop {
            if tokio::time::Instant::now()>=deadline {return Err(RuntimeError::Invalid("codex device authentication timed out after 15 minutes".into()));}
            let(status,value)=self.device_json(&device.token_endpoint,HeaderMap::new(),&json!({"device_auth_id":device.device_code,"user_code":device.user_code}),proxy.clone(),&cancel).await?;
            if status.is_success(){
                let code=value["authorization_code"].as_str().unwrap_or_default().trim();let verifier=value["code_verifier"].as_str().unwrap_or_default().trim();let challenge=value["code_challenge"].as_str().unwrap_or_default().trim();
                if code.is_empty()||verifier.is_empty()||challenge.is_empty(){return Err(RuntimeError::Invalid("codex device flow token response missing required fields".into()));}
                let token=self.exchange_login(&spec,&redirect,verifier,&device.state,code,None,proxy.clone(),&cancel).await?;
                return codex_credential(token);
            }
            if !matches!(status,StatusCode::FORBIDDEN|StatusCode::NOT_FOUND){return Err(RuntimeError::Storage(format!("codex device token polling returned {status}")));}
            let next=tokio::time::Instant::now().checked_add(Duration::from_secs(device.interval)).unwrap_or(deadline).min(deadline);
            tokio::select!{_=cancel.cancelled()=>return Err(RuntimeError::Invalid("codex device authentication cancelled".into())),_=tokio::time::sleep_until(next)=>{}}
        }}.await;
        if let Some(flow) = self
            .flows
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .get_mut(&device.state)
        {
            flow.status = match &result {
                Ok(value) => OAuthStatus {
                    status: "ok".into(),
                    error: None,
                    credential: Some(value.clone()),
                },
                Err(_) => OAuthStatus {
                    status: "error".into(),
                    error: Some("codex device authorization failed".into()),
                    credential: None,
                },
            };
        }
        result
    }
}
