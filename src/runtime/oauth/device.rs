use super::{Flow, OAuthManager, OAuthSpec, OAuthStatus, random};
use crate::{
    runtime::{Result, RuntimeError},
    transport::{ConnectionPool, ProxyConfig, TransportProfile, TransportRequest},
};
use bytes::Bytes;
use http::{HeaderMap, HeaderValue, Method, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{collections::BTreeMap, time::Duration};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DeviceAuthorization {
    pub state: String,
    pub user_code: String,
    pub verification_uri: String,
    pub verification_uri_complete: String,
    pub expires_in: u64,
    pub interval: u64,
    #[serde(skip)]
    pub(crate) device_code: String,
    #[serde(skip)]
    pub(crate) token_endpoint: String,
    #[serde(skip)]
    pub(crate) headers: HeaderMap,
    #[serde(skip)]
    pub(crate) client_id: String,
    #[serde(skip)]
    pub(crate) provider: String,
    #[serde(skip)]
    pub(crate) device_id: String,
}
impl OAuthManager {
    pub(super) async fn device_http(
        &self,
        method: Method,
        url: &str,
        mut headers: HeaderMap,
        form: Option<&BTreeMap<String, String>>,
        proxy: ProxyConfig,
        cancel: &CancellationToken,
    ) -> Result<(StatusCode, Value)> {
        let body = if let Some(form) = form {
            headers.insert(
                http::header::CONTENT_TYPE,
                HeaderValue::from_static("application/x-www-form-urlencoded"),
            );
            Bytes::from(
                url::form_urlencoded::Serializer::new(String::new())
                    .extend_pairs(form)
                    .finish(),
            )
        } else {
            Bytes::new()
        };
        self.device_request(method, url, headers, body, proxy, cancel)
            .await
    }
    pub(super) async fn device_json(
        &self,
        url: &str,
        headers: HeaderMap,
        value: &Value,
        proxy: ProxyConfig,
        cancel: &CancellationToken,
    ) -> Result<(StatusCode, Value)> {
        let mut headers = headers;
        headers.insert(
            http::header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        self.device_request(
            Method::POST,
            url,
            headers,
            Bytes::from(serde_json::to_vec(value)?),
            proxy,
            cancel,
        )
        .await
    }
    async fn device_request(
        &self,
        method: Method,
        url: &str,
        mut headers: HeaderMap,
        body: Bytes,
        proxy: ProxyConfig,
        cancel: &CancellationToken,
    ) -> Result<(StatusCode, Value)> {
        headers.insert(
            http::header::ACCEPT,
            HeaderValue::from_static("application/json"),
        );
        let operation = async {
            let response = self
                .transport
                .send(TransportRequest {
                    method,
                    uri: url
                        .parse()
                        .map_err(|_| RuntimeError::Invalid("invalid OAuth endpoint".into()))?,
                    headers,
                    body,
                    ordered_headers: Vec::new(),
                    profile: TransportProfile::Standard,
                    proxy,
                    tls: None,
                    pool: ConnectionPool::Disabled,
                    timeout: Some(Duration::from_secs(30)),
                })
                .await
                .map_err(|_| {
                    RuntimeError::Storage("device authorization transport failed".into())
                })?;
            let body = axum::body::to_bytes(response.body, 1024 * 1024)
                .await
                .map_err(|_| {
                    RuntimeError::Storage("device authorization response truncated".into())
                })?;
            Ok((response.status, serde_json::from_slice(&body)?))
        };
        tokio::select! {_=cancel.cancelled()=>Err(RuntimeError::Invalid("device authorization cancelled".into())),result=operation=>result}
    }
    pub async fn start_device(
        &self,
        provider: &str,
        proxy: ProxyConfig,
        cancel: &CancellationToken,
    ) -> Result<DeviceAuthorization> {
        let provider = provider.trim().to_lowercase();
        if provider == "codex" {
            return self.start_codex_device(None, proxy, cancel).await;
        }
        let device_id = uuid::Uuid::new_v4().to_string();
        let mut headers = HeaderMap::new();
        let (device_endpoint, token_endpoint, client_id, scope): (String, String, String, String) =
            match provider.as_str() {
                "kimi" | "kimi-ai" => {
                    let host = if provider == "kimi-ai" {
                        "https://auth.kimi.ai"
                    } else {
                        "https://auth.kimi.com"
                    };
                    for (key, value) in [
                        ("x-msh-platform", "CLIProxyAPI".into()),
                        ("x-msh-version", env!("CARGO_PKG_VERSION").into()),
                        (
                            "x-msh-device-name",
                            std::env::var("HOSTNAME").unwrap_or_else(|_| "unknown".into()),
                        ),
                        (
                            "x-msh-device-model",
                            format!("{} {}", std::env::consts::OS, std::env::consts::ARCH),
                        ),
                        ("x-msh-device-id", device_id.clone()),
                    ] {
                        headers.insert(
                            http::header::HeaderName::from_static(key),
                            HeaderValue::from_str(&value).map_err(|_| {
                                RuntimeError::Invalid("invalid device identity".into())
                            })?,
                        );
                    }
                    (
                        format!("{host}/api/oauth/device_authorization"),
                        format!("{host}/api/oauth/token"),
                        "17e5f671-d194-4dfb-9706-5516cb48c098".into(),
                        String::new(),
                    )
                }
                "copilot" => {
                    headers.insert(
                        http::header::USER_AGENT,
                        HeaderValue::from_static("copilot/1.0.117"),
                    );
                    (
                        "https://github.com/login/device/code".into(),
                        "https://github.com/login/oauth/access_token".into(),
                        "Iv1.b507a08c87ecfe98".into(),
                        "read:user".into(),
                    )
                }
                "meta" => {
                    headers.insert(
                        http::header::USER_AGENT,
                        HeaderValue::from_static("muse-code/1.0.2"),
                    );
                    (
                        "https://auth.meta.com/oidc/device/authorization/".into(),
                        "https://auth.meta.com/oidc/device/token/".into(),
                        "1031625952748946".into(),
                        String::new(),
                    )
                }
                "xai" => {
                    let (status, discovery) = self
                        .device_http(
                            Method::GET,
                            "https://auth.x.ai/.well-known/openid-configuration",
                            HeaderMap::new(),
                            None,
                            proxy.clone(),
                            cancel,
                        )
                        .await?;
                    if !status.is_success() {
                        return Err(RuntimeError::Storage("xAI discovery failed".into()));
                    }
                    let endpoint = |field: &str| -> Result<String> {
                        let raw = discovery[field].as_str().ok_or_else(|| {
                            RuntimeError::Invalid(format!("xAI discovery missing {field}"))
                        })?;
                        let url = url::Url::parse(raw).map_err(|_| {
                            RuntimeError::Invalid("invalid xAI OAuth endpoint".into())
                        })?;
                        let host = url.host_str().unwrap_or_default();
                        if url.scheme() != "https" || !(host == "x.ai" || host.ends_with(".x.ai")) {
                            return Err(RuntimeError::Invalid(
                                "untrusted xAI OAuth endpoint".into(),
                            ));
                        }
                        Ok(raw.into())
                    };
                    (
                        endpoint("device_authorization_endpoint")?,
                        endpoint("token_endpoint")?,
                        "b1a00492-073a-47ea-816f-4c329264a828".into(),
                        "openid profile email offline_access grok-cli:access api:access".into(),
                    )
                }
                _ => {
                    return Err(RuntimeError::Invalid(
                        "provider does not use RFC8628 device authorization".into(),
                    ));
                }
            };
        let mut form = BTreeMap::from([("client_id".into(), client_id.clone())]);
        if !scope.is_empty() {
            form.insert("scope".into(), scope);
        }
        let (status, value) = self
            .device_http(
                Method::POST,
                &device_endpoint,
                headers.clone(),
                Some(&form),
                proxy,
                cancel,
            )
            .await?;
        if !status.is_success() {
            return Err(RuntimeError::Storage(format!(
                "device authorization returned {status}"
            )));
        }
        let text = |name: &str| value[name].as_str().unwrap_or_default().to_owned();
        let code = text("device_code");
        let user_code = text("user_code");
        let verification_uri = text("verification_uri");
        let verification_uri_complete = text("verification_uri_complete");
        let expires_in = value["expires_in"].as_u64().unwrap_or(900);
        let interval = value["interval"].as_u64().unwrap_or(5).max(1);
        if code.is_empty()
            || user_code.is_empty()
            || (verification_uri.is_empty() && verification_uri_complete.is_empty())
            || expires_in == 0
        {
            return Err(RuntimeError::Invalid(
                "device authorization response incomplete".into(),
            ));
        }
        if provider == "copilot"
            && (verification_uri != "https://github.com/login/device"
                || expires_in > 3600
                || interval > 3600)
        {
            return Err(RuntimeError::Invalid(
                "invalid GitHub device authorization response".into(),
            ));
        }
        let state = random()?;
        let spec = OAuthSpec {
            provider: provider.clone(),
            authorization_url: device_endpoint,
            token_url: token_endpoint.clone(),
            client_id: client_id.clone(),
            client_secret: None,
            scopes: Vec::new(),
            extra_authorize: Vec::new(),
            extra_token: Vec::new(),
            profile: TransportProfile::Standard,
        };
        let expires = tokio::time::Instant::now()
            .checked_add(Duration::from_secs(expires_in.min(if provider == "xai" {
                1800
            } else {
                900
            })))
            .ok_or_else(|| {
                RuntimeError::Invalid("device authorization expiry out of range".into())
            })?;
        self.flows
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .insert(
                state.clone(),
                Flow {
                    spec,
                    redirect: String::new(),
                    verifier: String::new(),
                    expires,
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
            user_code,
            verification_uri,
            verification_uri_complete,
            expires_in,
            interval,
            device_code: code,
            token_endpoint,
            headers,
            client_id,
            provider,
            device_id,
        })
    }
    pub async fn poll_device(
        &self,
        device: DeviceAuthorization,
        proxy: ProxyConfig,
    ) -> Result<Value> {
        if device.provider == "codex" {
            return self.poll_codex_device(device, proxy).await;
        }
        let (cancel, deadline) = {
            let mut flows = self
                .flows
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            let flow = flows
                .get_mut(&device.state)
                .filter(|flow| {
                    flow.status.status == "wait" && flow.expires > tokio::time::Instant::now()
                })
                .ok_or_else(|| {
                    RuntimeError::Invalid(
                        "device flow missing, expired, or already consumed".into(),
                    )
                })?;
            flow.status.status = "exchanging".into();
            (flow.cancel.clone(), flow.expires)
        };
        let mut interval = Duration::from_secs(device.interval.min(device.expires_in));
        let mut first = device.provider == "xai";
        let result=async{loop{if !first{tokio::select!{_=cancel.cancelled()=>return Err(RuntimeError::Invalid("device authorization cancelled".into())),_=tokio::time::sleep_until((tokio::time::Instant::now()+interval).min(deadline))=>{}}}first=false;if tokio::time::Instant::now()>=deadline{return Err(RuntimeError::Invalid("device authorization expired".into()));}
            let form=BTreeMap::from([("grant_type".into(),"urn:ietf:params:oauth:grant-type:device_code".into()),("device_code".into(),device.device_code.clone()),("client_id".into(),device.client_id.clone())]);
            let reply=self.device_http(Method::POST,&device.token_endpoint,device.headers.clone(),Some(&form),proxy.clone(),&cancel).await;
            let(status,mut value)=match reply{Ok(reply)=>reply,Err(error)if device.provider=="meta"||device.provider=="kimi"||device.provider=="kimi-ai"=>{tracing::warn!(%error,"device poll transport failed");continue;},Err(error)=>return Err(error)};
            if status.is_success()&&value["access_token"].as_str().is_some_and(|token|!token.is_empty()){
                value["type"]=Value::String(device.provider.clone());value["last_refresh"]=Value::String(chrono::Utc::now().to_rfc3339());if let Some(seconds)=value["expires_in"].as_i64(){let expiry=chrono::Duration::try_seconds(seconds).and_then(|duration|chrono::Utc::now().checked_add_signed(duration)).ok_or_else(||RuntimeError::Invalid("invalid OAuth expiry".into()))?;value["expired"]=Value::String(expiry.to_rfc3339());}
                match device.provider.as_str(){"kimi"|"kimi-ai"=>{let domain=if device.provider=="kimi-ai"{"kimi.ai"}else{"kimi.com"};value["domain"]=Value::String(domain.into());value["base_url"]=Value::String(format!("https://api.{domain}/coding"));value["device_id"]=Value::String(device.device_id.clone());},"xai"=>{value["base_url"]=Value::String("https://api.x.ai/v1".into());value["token_endpoint"]=Value::String(device.token_endpoint.clone());},"copilot"=>{value=self.finish_copilot(value,proxy.clone(),&cancel).await?;},"meta"=>{value=self.finish_meta(value,proxy.clone(),&cancel,None).await?;},_=>{}}return Ok(value);
            }
            match value["error"].as_str().unwrap_or_default(){"authorization_pending"=>{},"slow_down"=>interval+=Duration::from_secs(5),"access_denied"=>return Err(RuntimeError::Invalid("device authorization denied".into())),"expired_token"=>return Err(RuntimeError::Invalid("device authorization expired".into())),_=>return Err(RuntimeError::Storage(format!("device authorization polling returned {status}")))}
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
                    error: Some("device authorization failed".into()),
                    credential: None,
                },
            };
        }
        result
    }
    async fn finish_copilot(
        &self,
        mut value: Value,
        proxy: ProxyConfig,
        cancel: &CancellationToken,
    ) -> Result<Value> {
        let token = value["access_token"].as_str().unwrap_or_default();
        let mut headers = HeaderMap::new();
        headers.insert(
            http::header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {token}"))
                .map_err(|_| RuntimeError::Invalid("invalid OAuth token".into()))?,
        );
        let (status, account) = self
            .device_http(
                Method::GET,
                "https://api.github.com/user",
                headers.clone(),
                None,
                proxy.clone(),
                cancel,
            )
            .await?;
        if !status.is_success() || account["id"].as_i64().unwrap_or_default() <= 0 {
            return Err(RuntimeError::Invalid("GitHub account lookup failed".into()));
        }
        let (status, copilot) = self
            .device_http(
                Method::GET,
                "https://api.github.com/copilot_internal/v2/token",
                headers,
                None,
                proxy,
                cancel,
            )
            .await?;
        if !status.is_success() || copilot["token"].as_str().unwrap_or_default().is_empty() {
            return Err(RuntimeError::Invalid(
                "Copilot token exchange failed".into(),
            ));
        }
        let base = copilot["endpoints"]["api"]
            .as_str()
            .unwrap_or("https://api.individual.githubcopilot.com");
        let url = url::Url::parse(base)
            .map_err(|_| RuntimeError::Invalid("invalid Copilot API endpoint".into()))?;
        if url.scheme() != "https"
            || url.port().is_some()
            || !url.username().is_empty()
            || url.query().is_some()
            || !matches!(
                url.host_str(),
                Some(
                    "api.githubcopilot.com"
                        | "api.individual.githubcopilot.com"
                        | "api.business.githubcopilot.com"
                        | "api.enterprise.githubcopilot.com"
                )
            )
        {
            return Err(RuntimeError::Invalid(
                "untrusted Copilot API endpoint".into(),
            ));
        }
        value["github_token"] = value["access_token"].clone();
        value["access_token"] = copilot["token"].clone();
        value["expires_at"] = copilot["expires_at"].clone();
        value["base_url"] = Value::String(base.into());
        value["login"] = account["login"].clone();
        value["account_id"] = account["id"].clone();
        Ok(value)
    }
    async fn finish_meta(
        &self,
        mut value: Value,
        proxy: ProxyConfig,
        cancel: &CancellationToken,
        mint_endpoint: Option<&str>,
    ) -> Result<Value> {
        let token = value["access_token"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        let mut headers = HeaderMap::new();
        headers.insert(
            http::header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {token}"))
                .map_err(|_| RuntimeError::Invalid("invalid Meta token".into()))?,
        );
        headers.insert(
            http::header::USER_AGENT,
            HeaderValue::from_static("muse-code/1.0.2"),
        );
        let endpoint = mint_endpoint
            .map(str::to_owned)
            .or_else(|| {
                std::env::var("META_MINT_URL")
                    .ok()
                    .filter(|value| !value.trim().is_empty())
            })
            .unwrap_or_else(|| "https://api.meta.ai/muse-code/key".into());
        let expiry =
            if let Some(seconds) = value["expires_in"].as_i64().filter(|seconds| *seconds > 0) {
                chrono::Duration::try_seconds(seconds)
                    .and_then(|duration| chrono::Utc::now().checked_add_signed(duration))
                    .ok_or_else(|| RuntimeError::Invalid("invalid Meta DCA expiry".into()))?
                    .timestamp()
            } else {
                value["expires_at"].as_i64().unwrap_or_default()
            };
        value["dca_token"] = json!(token);
        value["dca_expires_at"] = json!(expiry);
        value["dca_expired"] = json!(
            chrono::DateTime::from_timestamp(expiry, 0)
                .filter(|_| expiry > 0)
                .map(|time| time.to_rfc3339())
                .unwrap_or_default()
        );
        value["expired"] = value["dca_expired"].clone();
        value["base_url"] = json!("https://api.meta.ai/v1");
        value["auth_kind"] = json!("oauth");
        value
            .as_object_mut()
            .expect("OAuth response object")
            .remove("expires_at");
        match self
            .device_json(
                &endpoint,
                headers,
                &json!({"dca_token":token}),
                proxy,
                cancel,
            )
            .await
        {
            Ok((status, minted))
                if status.is_success()
                    && minted["api_key"]
                        .as_str()
                        .is_some_and(|key| !key.trim().is_empty()) =>
            {
                value["access_token"] = minted["api_key"].clone();
                value["api_key"] = minted["api_key"].clone();
                value["expired"] = json!("");
                if let Some(base) = minted["base_url"]
                    .as_str()
                    .filter(|base| !base.trim().is_empty())
                {
                    value["base_url"] = json!(base);
                }
                value["email"] = minted["user_email"].clone();
                value["name"] = minted["user_full_name"].clone();
            }
            _ if cancel.is_cancelled() => {
                return Err(RuntimeError::Invalid(
                    "device authorization cancelled".into(),
                ));
            }
            _ => tracing::warn!("Meta key mint unavailable; retaining DCA credential"),
        }
        Ok(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn meta_mint_json_and_distinct_dca_expiry() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/mint", listener.local_addr().unwrap());
        let app=axum::Router::new().route("/mint",axum::routing::post(|headers:HeaderMap,axum::Json(body):axum::Json<Value>|async move{
            assert_eq!(headers[http::header::CONTENT_TYPE],"application/json");assert_eq!(headers[http::header::AUTHORIZATION],"Bearer dca:device");assert_eq!(body,json!({"dca_token":"dca:device"}));
            axum::Json(json!({"api_key":"minted-key","base_url":"https://api.meta.ai/v1","user_email":"fixture@example.invalid","user_full_name":"Fixture"}))
        }));
        let stop = CancellationToken::new();
        let stopped = stop.clone();
        let server = tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(stopped.cancelled_owned())
                .await
                .unwrap();
        });
        let transport = std::sync::Arc::new(
            crate::transport::Transport::new(crate::transport::TransportConfig::default()).unwrap(),
        );
        let manager = OAuthManager::new(transport);
        let value=manager.finish_meta(json!({"type":"meta","access_token":"dca:device","expires_in":3600,"expired":"old"}),ProxyConfig::Direct,&CancellationToken::new(),Some(&endpoint)).await.unwrap();
        assert_eq!(value["access_token"], "minted-key");
        assert_eq!(value["dca_token"], "dca:device");
        assert_eq!(value["expired"], "");
        assert!(value["dca_expires_at"].as_i64().unwrap() > chrono::Utc::now().timestamp());
        assert!(!value["dca_expired"].as_str().unwrap().is_empty());
        assert!(value.get("expires_at").is_none());
        stop.cancel();
        server.await.unwrap();
    }
}
