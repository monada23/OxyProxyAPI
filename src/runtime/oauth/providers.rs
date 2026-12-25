use super::{OAuthManager, OAuthSpec, OAuthStatus, random};
use crate::{
    core::CredentialSnapshot,
    runtime::{
        Result, RuntimeError,
        credentials::{Credentials, validate_file_name},
        secure_options,
    },
    transport::{ConnectionPool, ProxyConfig, TransportProfile, TransportRequest},
};
use base64::Engine;
use bytes::Bytes;
use chrono::Utc;
use http::{HeaderMap, HeaderValue, Method};
use serde::Serialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, io::Read, sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

pub const CODEX_CLIENT_ID: &str = "app_EMoamEEZ73f0CkXaXp7hrann";
pub const SIWC_DYNAMIC_CLIENT_ID: &str = "dynamic_agent_client";

impl OAuthSpec {
    pub fn provider(provider: &str, config: &Value) -> Result<(Self, String)> {
        let mut spec = Self {
            provider: provider.into(),
            authorization_url: String::new(),
            token_url: String::new(),
            client_id: String::new(),
            client_secret: None,
            scopes: Vec::new(),
            extra_authorize: Vec::new(),
            extra_token: Vec::new(),
            profile: TransportProfile::Standard,
        };
        let redirect = match provider {
            "codex" => {
                spec.authorization_url = "https://auth.openai.com/oauth/authorize".into();
                spec.token_url = "https://auth.openai.com/oauth/token".into();
                spec.client_id = CODEX_CLIENT_ID.into();
                spec.scopes = "openid email profile offline_access"
                    .split_whitespace()
                    .map(str::to_owned)
                    .collect();
                spec.extra_authorize = vec![
                    ("prompt".into(), "login".into()),
                    ("id_token_add_organizations".into(), "true".into()),
                    ("codex_cli_simplified_flow".into(), "true".into()),
                ];
                "http://localhost:1455/auth/callback"
            }
            "claude" => {
                spec.authorization_url = "https://claude.ai/oauth/authorize".into();
                spec.token_url = "https://platform.claude.com/v1/oauth/token".into();
                spec.client_id = "9d1c250a-e61b-44d9-88ed-5944d1962f5e".into();
                let scope=config["claude-code-oauth-scopes"].as_str().filter(|scope|!scope.trim().is_empty()).unwrap_or("org:create_api_key user:profile user:inference user:sessions:claude_code user:mcp_servers user:file_upload");
                spec.scopes = scope.split_whitespace().map(str::to_owned).collect();
                spec.extra_authorize.push(("code".into(), "true".into()));
                spec.profile = TransportProfile::ClaudeOAuth;
                "http://localhost:54545/callback"
            }
            "antigravity" => {
                spec.authorization_url = "https://accounts.google.com/o/oauth2/v2/auth".into();
                spec.token_url = "https://oauth2.googleapis.com/token".into();
                spec.client_id =
                    "1071006060591-tmhssin2h21lcre235vtolojh4g403ep.apps.googleusercontent.com"
                        .into();
                spec.client_secret = Some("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".into());
                spec.scopes = [
                    "https://www.googleapis.com/auth/cloud-platform",
                    "https://www.googleapis.com/auth/userinfo.email",
                    "https://www.googleapis.com/auth/userinfo.profile",
                    "https://www.googleapis.com/auth/aicode",
                    "https://www.googleapis.com/auth/cclog",
                    "https://www.googleapis.com/auth/experimentsandconfigs",
                ]
                .map(str::to_owned)
                .into();
                spec.extra_authorize = vec![
                    ("access_type".into(), "offline".into()),
                    ("prompt".into(), "consent".into()),
                ];
                "http://localhost:51121/oauth-callback"
            }
            "devin" => {
                spec.authorization_url = "https://app.devin.ai/auth/cli/continue".into();
                spec.token_url = "https://api.devin.ai/auth/cli/token".into();
                spec.extra_authorize
                    .push(("prompt".into(), "select_account".into()));
                "http://127.0.0.1:0/callback"
            }
            _ => {
                return Err(RuntimeError::Invalid(
                    "provider does not use PKCE browser authorization".into(),
                ));
            }
        };
        Ok((spec, redirect.into()))
    }
}

pub(super) fn jwt_claims(token: &str) -> Result<Value> {
    let mut parts = token.split('.');
    let payload = parts.next().and_then(|_| parts.next());
    if parts.next().is_none() || parts.next().is_some() {
        return Err(RuntimeError::Invalid("invalid OAuth ID token".into()));
    }
    let payload = payload.ok_or_else(|| RuntimeError::Invalid("invalid OAuth ID token".into()))?;
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload)
        .or_else(|_| base64::engine::general_purpose::URL_SAFE.decode(payload))
        .map_err(|_| RuntimeError::Invalid("invalid OAuth ID token".into()))?;
    let value: Value = serde_json::from_slice(&bytes)?;
    if !value.is_object() {
        return Err(RuntimeError::Invalid(
            "invalid OAuth ID token claims".into(),
        ));
    }
    Ok(value)
}
fn expires(value: &Value) -> Result<i64> {
    let raw = value
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| value.to_string());
    let seconds = raw
        .trim()
        .parse::<f64>()
        .map_err(|_| RuntimeError::Invalid("invalid OAuth expires_in".into()))?;
    if !seconds.is_finite() || seconds <= 0.0 || seconds.fract() != 0.0 || seconds > 9_223_372_036.0
    {
        return Err(RuntimeError::Invalid("invalid OAuth expires_in".into()));
    }
    Ok(seconds as i64)
}
pub(super) fn codex_credential(mut value: Value) -> Result<Value> {
    if !value.is_object() {
        return Err(RuntimeError::Invalid(
            "OAuth token response must be an object".into(),
        ));
    }
    let claims = value["id_token"]
        .as_str()
        .and_then(|token| jwt_claims(token).ok())
        .unwrap_or(Value::Null);
    let auth = &claims["https://api.openai.com/auth"];
    value["type"] = json!("codex");
    value["account_id"] = auth
        .get("chatgpt_account_id")
        .cloned()
        .unwrap_or_else(|| json!(""));
    value["email"] = claims.get("email").cloned().unwrap_or_else(|| json!(""));
    value["plan_type"] = auth
        .get("chatgpt_plan_type")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|plan| !plan.is_empty())
        .map_or_else(|| json!("free"), |plan| json!(plan));
    if value.get("expires_in").is_some() {
        let seconds = expires(&value["expires_in"])?;
        value["expired"] = json!((Utc::now() + chrono::Duration::seconds(seconds)).to_rfc3339());
    }
    value["last_refresh"] = json!(Utc::now().to_rfc3339());
    Ok(value)
}
fn siwc_credential(mut value: Value, client_id: &str, device_id: &str) -> Result<Value> {
    for field in ["access_token", "refresh_token", "id_token", "scope"] {
        if !value[field]
            .as_str()
            .is_some_and(|text| !text.trim().is_empty())
        {
            return Err(RuntimeError::Invalid(format!(
                "OpenAI OAuth token response has invalid {field}"
            )));
        }
    }
    let scopes: Vec<_> = value["scope"]
        .as_str()
        .unwrap()
        .split_whitespace()
        .map(str::to_owned)
        .collect();
    if !scopes
        .iter()
        .any(|scope| scope == "chatgpt.tokens.use.direct")
    {
        return Err(RuntimeError::Invalid(
            "OpenAI OAuth grant did not include chatgpt.tokens.use.direct".into(),
        ));
    }
    let seconds = expires(&value["expires_in"])?;
    let now = Utc::now();
    value["expired"] = json!(
        (now + chrono::Duration::seconds(if seconds > 180 {
            seconds - 180
        } else {
            seconds
        }))
        .to_rfc3339()
    );
    value["expires_at"] = json!((now + chrono::Duration::seconds(seconds)).to_rfc3339());
    value["last_refresh"] = json!(now.to_rfc3339());
    value["client_id"] = json!(client_id);
    value["device_id"] = json!(device_id);
    value["scopes"] = json!(scopes);
    value.as_object_mut().unwrap().remove("expires_in");
    Ok(value)
}

impl OAuthManager {
    pub fn begin_provider(
        &self,
        provider: &str,
        config: &Value,
        redirect: Option<String>,
    ) -> Result<(String, String)> {
        let (spec, default) = OAuthSpec::provider(provider, config)?;
        self.begin(spec, redirect.unwrap_or(default))
    }
    pub fn begin_siwc(
        &self,
        device_id: &str,
        issued_client_id: Option<&str>,
        redirect: Option<String>,
    ) -> Result<(String, String)> {
        let device = uuid::Uuid::parse_str(device_id.trim()).map_err(|_| {
            RuntimeError::Invalid("Sign in with ChatGPT requires a valid device UUID".into())
        })?;
        if device_id.trim().len() != 36 {
            return Err(RuntimeError::Invalid(
                "Sign in with ChatGPT requires a valid device UUID".into(),
            ));
        }
        let issued = issued_client_id
            .map(str::trim)
            .filter(|value| !value.is_empty());
        if issued == Some(SIWC_DYNAMIC_CLIENT_ID) {
            return Err(RuntimeError::Invalid(
                "SIWC reauthorization requires the saved issued client ID".into(),
            ));
        }
        let mut extra = vec![
            ("ext_agent_host_id".into(), format!("urn:uuid:{device}")),
            ("resource".into(), "https://api.openai.com/v1".into()),
            ("nonce".into(), random()?),
        ];
        if issued.is_none() {
            extra.push(("agent_name_hint".into(), "CLIProxyAPI".into()));
        }
        self.begin(
            OAuthSpec {
                provider: "codex-siwc".into(),
                authorization_url: "https://auth.openai.com/api/accounts/authorize".into(),
                token_url: "https://auth.openai.com/api/accounts/oauth/token".into(),
                client_id: issued.unwrap_or(SIWC_DYNAMIC_CLIENT_ID).into(),
                client_secret: None,
                scopes:
                    "openid profile email offline_access resource.invoke chatgpt.tokens.use.direct"
                        .split_whitespace()
                        .map(str::to_owned)
                        .collect(),
                extra_authorize: extra,
                extra_token: vec![("resource".into(), "https://api.openai.com/v1".into())],
                profile: TransportProfile::Standard,
            },
            redirect.unwrap_or_else(|| "http://127.0.0.1:1455/auth/callback".into()),
        )
    }
    pub async fn callback_parameters(
        &self,
        state: &str,
        parameters: &BTreeMap<String, String>,
        proxy: ProxyConfig,
    ) -> Result<Value> {
        let (spec, redirect, verifier, cancel, deadline) = {
            let mut flows = self
                .flows
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            let flow = flows
                .get_mut(state)
                .filter(|flow| {
                    flow.expires > tokio::time::Instant::now() && flow.status.status == "wait"
                })
                .ok_or_else(|| {
                    RuntimeError::Invalid("OAuth state not found or already consumed".into())
                })?;
            if parameters.get("state").map(String::as_str) != Some(state) {
                return Err(RuntimeError::Invalid("OAuth state mismatch".into()));
            }
            if parameters
                .get("error")
                .is_some_and(|error| !error.is_empty())
            {
                flow.status = OAuthStatus {
                    status: "error".into(),
                    error: Some("OAuth authorization rejected".into()),
                    credential: None,
                };
                return Err(RuntimeError::Invalid("OAuth authorization rejected".into()));
            }
            if !parameters
                .get("code")
                .is_some_and(|code| !code.trim().is_empty())
            {
                return Err(RuntimeError::Invalid(
                    "authorization code is required".into(),
                ));
            }
            flow.status.status = "exchanging".into();
            (
                flow.spec.clone(),
                flow.redirect.clone(),
                flow.verifier.clone(),
                flow.cancel.clone(),
                flow.expires,
            )
        };
        let code = parameters["code"].as_str();
        let issued = parameters.get("client_id").map(String::as_str);
        let operation = self.exchange_login(
            &spec, &redirect, &verifier, state, code, issued, proxy, &cancel,
        );
        let result = tokio::select! {_=cancel.cancelled()=>Err(RuntimeError::Invalid("OAuth flow cancelled".into())),_=tokio::time::sleep_until(deadline)=>{cancel.cancel();Err(RuntimeError::Invalid("OAuth flow expired".into()))},result=operation=>result};
        if let Some(flow) = self
            .flows
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .get_mut(state)
        {
            flow.status = match &result {
                Ok(value) => OAuthStatus {
                    status: "ok".into(),
                    error: None,
                    credential: Some(value.clone()),
                },
                Err(_) => OAuthStatus {
                    status: "error".into(),
                    error: Some("OAuth token exchange failed".into()),
                    credential: None,
                },
            };
        }
        result
    }
    pub(super) async fn exchange_login(
        &self,
        spec: &OAuthSpec,
        redirect: &str,
        verifier: &str,
        state: &str,
        code: &str,
        issued_client: Option<&str>,
        proxy: ProxyConfig,
        cancel: &CancellationToken,
    ) -> Result<Value> {
        let mut headers = HeaderMap::new();
        headers.insert(
            http::header::ACCEPT,
            HeaderValue::from_static("application/json"),
        );
        let client = if spec.provider == "codex-siwc" {
            issued_client
                .map(str::trim)
                .filter(|value| !value.is_empty() && *value != SIWC_DYNAMIC_CLIENT_ID)
                .ok_or_else(|| {
                    RuntimeError::Invalid(
                        "OpenAI OAuth registration callback did not contain an issued client ID"
                            .into(),
                    )
                })?
        } else {
            spec.client_id.as_str()
        };
        let body = match spec.provider.as_str() {
            "claude" => {
                #[derive(Serialize)]
                struct Exchange<'a> {
                    grant_type: &'a str,
                    code: &'a str,
                    redirect_uri: &'a str,
                    client_id: &'a str,
                    code_verifier: &'a str,
                    state: &'a str,
                }
                let (code, fragment) = code.split_once('#').unwrap_or((code, ""));
                headers.insert(
                    http::header::CONTENT_TYPE,
                    HeaderValue::from_static("application/json"),
                );
                headers.insert(
                    http::header::ACCEPT,
                    HeaderValue::from_static("application/json, text/plain, */*"),
                );
                headers.insert(
                    http::header::USER_AGENT,
                    HeaderValue::from_static("axios/1.15.2"),
                );
                headers.insert(
                    http::header::ACCEPT_ENCODING,
                    HeaderValue::from_static("gzip, compress, deflate, br"),
                );
                headers.insert(http::header::CONNECTION, HeaderValue::from_static("close"));
                Bytes::from(serde_json::to_vec(&Exchange {
                    grant_type: "authorization_code",
                    code,
                    redirect_uri: redirect,
                    client_id: client,
                    code_verifier: verifier,
                    state: if fragment.is_empty() { state } else { fragment },
                })?)
            }
            "devin" => {
                headers.insert(
                    http::header::CONTENT_TYPE,
                    HeaderValue::from_static("application/json"),
                );
                Bytes::from(serde_json::to_vec(
                    &json!({"code":code.trim(),"code_verifier":verifier.trim()}),
                )?)
            }
            _ => {
                headers.insert(
                    http::header::CONTENT_TYPE,
                    HeaderValue::from_static("application/x-www-form-urlencoded"),
                );
                let mut form = url::form_urlencoded::Serializer::new(String::new());
                form.append_pair("grant_type", "authorization_code")
                    .append_pair("code", code)
                    .append_pair("client_id", client)
                    .append_pair("redirect_uri", redirect)
                    .append_pair("code_verifier", verifier);
                if let Some(secret) = &spec.client_secret {
                    form.append_pair("client_secret", secret);
                }
                for (key, value) in &spec.extra_token {
                    form.append_pair(key, value);
                }
                Bytes::from(form.finish())
            }
        };
        let request = TransportRequest {
            method: Method::POST,
            uri: spec
                .token_url
                .parse()
                .map_err(|_| RuntimeError::Invalid("invalid OAuth endpoint".into()))?,
            headers,
            body,
            ordered_headers: Vec::new(),
            profile: spec.profile,
            proxy: proxy.clone(),
            tls: None,
            pool: ConnectionPool::Disabled,
            timeout: Some(Duration::from_secs(35)),
        };
        let response = tokio::select! {_=cancel.cancelled()=>return Err(RuntimeError::Invalid("OAuth flow cancelled".into())),response=self.transport.send(request)=>response.map_err(|_|RuntimeError::Storage("OAuth token exchange transport failed".into()))?};
        if !response.status.is_success() {
            return Err(RuntimeError::Storage(format!(
                "OAuth token exchange returned {}",
                response.status
            )));
        }
        let bytes = axum::body::to_bytes(response.body, 1024 * 1024)
            .await
            .map_err(|_| RuntimeError::Storage("OAuth token response truncated".into()))?;
        let mut decoded = Vec::new();
        let raw = if bytes.starts_with(&[0x1f, 0x8b]) {
            flate2::read::GzDecoder::new(bytes.as_ref())
                .take(1024 * 1024 + 1)
                .read_to_end(&mut decoded)?;
            if decoded.len() > 1024 * 1024 {
                return Err(RuntimeError::Invalid(
                    "OAuth token response too large".into(),
                ));
            }
            decoded.as_slice()
        } else {
            bytes.as_ref()
        };
        let mut value: Value = serde_json::from_slice(raw)?;
        if !value.is_object() {
            return Err(RuntimeError::Invalid(
                "OAuth token response must be an object".into(),
            ));
        }
        if spec.provider != "devin"
            && !value["access_token"]
                .as_str()
                .is_some_and(|token| !token.trim().is_empty())
        {
            return Err(RuntimeError::Invalid(
                "OAuth token response missing access token".into(),
            ));
        }
        match spec.provider.as_str() {
            "codex" => codex_credential(value),
            "codex-siwc" => {
                let device = spec
                    .extra_authorize
                    .iter()
                    .find(|(key, _)| key == "ext_agent_host_id")
                    .map(|(_, value)| value.trim_start_matches("urn:uuid:"))
                    .unwrap_or_default();
                siwc_credential(value, client, device)
            }
            "claude" => {
                value["type"] = json!("claude");
                value["email"] = value["account"]["email_address"].clone();
                value["account_uuid"] = value["account"]["uuid"].clone();
                for (field, path) in [
                    ("organization_uuid", "uuid"),
                    ("organization_name", "name"),
                    ("organization_type", "organization_type"),
                    ("rate_limit_tier", "rate_limit_tier"),
                ] {
                    value[field] = value["organization"][path].clone();
                }
                let mut bytes = [0; 32];
                getrandom::fill(&mut bytes)
                    .map_err(|error| RuntimeError::Storage(error.to_string()))?;
                value["claude_device_ids"] = json!([format!("{:x}", Sha256::digest(bytes))]);
                self.finish_browser_credential(spec, value, proxy, cancel)
                    .await
            }
            "devin" => {
                let raw = value["token"]
                    .as_str()
                    .filter(|token| !token.trim().is_empty())
                    .ok_or_else(|| {
                        RuntimeError::Invalid("response did not contain a valid Devin token".into())
                    })?
                    .trim()
                    .to_owned();
                self.devin_credential(&raw, proxy, cancel).await
            }
            _ => {
                self.finish_browser_credential(spec, value, proxy, cancel)
                    .await
            }
        }
    }
    async fn finish_browser_credential(
        &self,
        spec: &OAuthSpec,
        mut value: Value,
        proxy: ProxyConfig,
        cancel: &CancellationToken,
    ) -> Result<Value> {
        value["type"] = json!(spec.provider);
        value["last_refresh"] = json!(Utc::now().to_rfc3339());
        if value.get("expires_in").is_some() {
            let seconds = expires(&value["expires_in"])?;
            value["expired"] =
                json!((Utc::now() + chrono::Duration::seconds(seconds)).to_rfc3339());
        }
        let token = value["access_token"].as_str().unwrap_or_default();
        let mut headers = HeaderMap::new();
        headers.insert(
            http::header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {token}"))
                .map_err(|_| RuntimeError::Invalid("invalid OAuth token".into()))?,
        );
        if spec.provider == "antigravity" {
            let (status, profile) = self
                .device_http(
                    Method::GET,
                    "https://www.googleapis.com/oauth2/v2/userinfo?alt=json",
                    headers,
                    None,
                    proxy,
                    cancel,
                )
                .await?;
            if !status.is_success() {
                return Err(RuntimeError::Invalid("Google account lookup failed".into()));
            }
            value["email"] = profile["email"].clone();
        } else if spec.provider == "claude" {
            for endpoint in [
                "https://api.anthropic.com/api/oauth/profile",
                "https://api.anthropic.com/api/oauth/claude_cli/roles",
            ] {
                if let Ok((status, profile)) = self
                    .device_http(
                        Method::GET,
                        endpoint,
                        headers.clone(),
                        None,
                        proxy.clone(),
                        cancel,
                    )
                    .await
                {
                    if status.is_success() && endpoint.ends_with("/profile") {
                        value["profile_resolved"] = json!(true);
                        for (field, path) in [("account_uuid", "uuid"), ("email", "email")] {
                            if profile["account"][path]
                                .as_str()
                                .is_some_and(|value| !value.trim().is_empty())
                            {
                                value[field] = profile["account"][path].clone();
                            }
                        }
                        for (field, path) in [
                            ("organization_uuid", "uuid"),
                            ("organization_name", "name"),
                            ("organization_type", "organization_type"),
                            ("rate_limit_tier", "rate_limit_tier"),
                        ] {
                            value[field] = profile["organization"][path].clone();
                        }
                    }
                }
            }
        }
        Ok(value)
    }
}

impl Credentials {
    pub async fn bind_siwc(&self, target: &str, siwc: &Value) -> Result<Arc<CredentialSnapshot>> {
        let _directory = self.directory_gate.read().await;
        let root = self.directory().canonicalize()?;
        let path = std::path::Path::new(target);
        let path = if path.is_absolute() {
            path.to_path_buf()
        } else {
            if path.components().count() != 1 {
                return Err(RuntimeError::Invalid(
                    "siwc-bind: expected an absolute path or bare filename".into(),
                ));
            }
            root.join(path)
        }
        .canonicalize()?;
        let relative = path.strip_prefix(&root).map_err(|_| {
            RuntimeError::Invalid("siwc-bind: credential file must belong to auth-dir".into())
        })?;
        let name = relative
            .to_str()
            .ok_or_else(|| RuntimeError::Invalid("invalid credential file name".into()))?;
        validate_file_name(name)?;
        let lock = secure_options()
            .create(true)
            .read(true)
            .write(true)
            .open(path.with_extension("json.lock"))?;
        let lock = tokio::task::spawn_blocking(move || {
            lock.lock()?;
            Ok::<_, std::io::Error>(lock)
        })
        .await??;
        let mut disk: Value = serde_json::from_slice(&std::fs::read(&path)?)?;
        if disk["type"].as_str() != Some("codex")
            || ["access_token", "refresh_token"].iter().any(|field| {
                !disk[*field]
                    .as_str()
                    .is_some_and(|token| !token.trim().is_empty())
            })
        {
            return Err(RuntimeError::Invalid(
                "siwc-bind: credential must be a complete Codex credential".into(),
            ));
        }
        for field in ["access_token", "refresh_token", "client_id"] {
            if !siwc[field]
                .as_str()
                .is_some_and(|value| !value.trim().is_empty())
            {
                return Err(RuntimeError::Invalid(
                    "siwc-bind: incomplete SIWC credential".into(),
                ));
            }
        }
        disk["use_siwc"] = json!(true);
        disk["siwc"] = siwc.clone();
        self.save_authoritative_locked(name, &disk).await?;
        self.scan()?;
        drop(lock);
        self.snapshot()
            .iter()
            .find(|auth| auth.id.as_ref() == name)
            .cloned()
            .ok_or(RuntimeError::StaleCredential)
    }
    pub async fn save_login(
        &self,
        mut value: Value,
        proxy: Option<&str>,
    ) -> Result<Arc<CredentialSnapshot>> {
        let provider = value["type"]
            .as_str()
            .ok_or_else(|| RuntimeError::Invalid("credential type is missing".into()))?
            .to_owned();
        if let Some(proxy) = proxy.filter(|proxy| !proxy.trim().is_empty()) {
            value["proxy_url"] = json!(proxy.trim());
        }
        let email = value["email"].as_str().unwrap_or_default().trim();
        let name = if provider == "codex" {
            if email.is_empty() {
                return Err(RuntimeError::Invalid(
                    "codex token storage missing account information".into(),
                ));
            }
            let plan = value["plan_type"]
                .as_str()
                .unwrap_or("free")
                .split(|character: char| !character.is_alphanumeric())
                .filter(|part| !part.is_empty())
                .map(str::to_lowercase)
                .collect::<Vec<_>>()
                .join("-");
            let account = value["account_id"].as_str().unwrap_or_default().trim();
            let hash = if account.is_empty() {
                String::new()
            } else {
                format!("{:x}", Sha256::digest(account.as_bytes()))[..8].to_owned()
            };
            format!(
                "codex-{}{}{}{}.json",
                if hash.is_empty() {
                    String::new()
                } else {
                    format!("{hash}-")
                },
                email,
                if plan.is_empty() { "" } else { "-" },
                plan
            )
        } else if provider == "devin" {
            let token = value["session_token"].as_str().unwrap_or_default();
            let identity = value["user_name"]
                .as_str()
                .filter(|name| !name.is_empty())
                .or_else(|| value["user_id"].as_str().filter(|id| !id.is_empty()));
            let identifier = identity.map(str::to_owned).unwrap_or_else(|| {
                format!(
                    "user-{}",
                    &format!("{:x}", Sha256::digest(token.as_bytes()))[..16]
                )
            });
            let safe = identifier.len() <= 160
                && identifier.bytes().all(|byte| {
                    byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'@')
                });
            let identifier = if safe {
                identifier
            } else {
                format!(
                    "user-{}",
                    &format!("{:x}", Sha256::digest(identifier.as_bytes()))[..16]
                )
            };
            format!("devin-{identifier}.json")
        } else {
            let identity = if email.is_empty() {
                value["login"]
                    .as_str()
                    .or_else(|| value["user_id"].as_str())
                    .unwrap_or_default()
            } else {
                email
            };
            if identity.is_empty() {
                format!("{provider}-{}.json", uuid::Uuid::new_v4())
            } else {
                format!("{provider}-{identity}.json")
            }
        };
        self.save_authoritative(&name, &value).await?;
        self.snapshot()
            .iter()
            .find(|auth| auth.file_name.as_ref() == name)
            .cloned()
            .ok_or(RuntimeError::StaleCredential)
    }
}
