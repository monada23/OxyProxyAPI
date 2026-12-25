#[path = "aicode.rs"]
pub(super) mod aicode;
use super::*;
use sha2::{Digest, Sha256};

const CLIENT_ID: &str = "1071006060591-tmhssin2h21lcre235vtolojh4g403ep.apps.googleusercontent.com";
const CLIENT_SECRET: &str = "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";
const AICODE_SCOPE: &str = "https://www.googleapis.com/auth/aicode";

impl AntigravityProvider {
    pub async fn refresh(
        &self,
        credential: Arc<CredentialSnapshot>,
        cancel: CancellationToken,
    ) -> Result<Arc<CredentialSnapshot>, ExecutionError> {
        if let Some(home) = &self.home {
            return home.refresh_credential(credential, &cancel).await;
        }
        self.require_local_authority()?;
        if let Some(credentials) = &self.credentials {
            return credentials
                .refresh_candidate(credential, |current| async move {
                    self.refresh_local(current, cancel)
                        .await
                        .map(|updated| (*updated).clone())
                        .map_err(|e| crate::runtime::RuntimeError::Invalid(e.message.into()))
                })
                .await
                .map_err(|e| failure(StatusCode::BAD_GATEWAY, e.to_string()));
        }
        self.refresh_local(credential, cancel).await
    }
    async fn refresh_local(
        &self,
        credential: Arc<CredentialSnapshot>,
        cancel: CancellationToken,
    ) -> Result<Arc<CredentialSnapshot>, ExecutionError> {
        let grant = exchange(&self.transport, &self.config, &credential, false, cancel).await?;
        let mut next = (*credential).clone();
        next.metadata
            .insert("access_token".into(), grant["access_token"].clone());
        if let Some(token) = grant
            .get("refresh_token")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
        {
            next.metadata.insert("refresh_token".into(), json!(token));
        }
        let expires = grant["expires_in"].as_i64().unwrap_or_default().min(3600);
        next.metadata.insert("expires_in".into(), json!(expires));
        next.metadata.insert(
            "timestamp".into(),
            json!(chrono::Utc::now().timestamp_millis()),
        );
        next.metadata.insert(
            "expired".into(),
            json!((chrono::Utc::now() + chrono::Duration::seconds(expires)).to_rfc3339()),
        );
        next.credential_version = next.credential_version.saturating_add(1);
        Ok(Arc::new(next))
    }
    pub(super) async fn access_credential(
        &self,
        credential: Arc<CredentialSnapshot>,
        cancel: CancellationToken,
    ) -> Result<Arc<CredentialSnapshot>, ExecutionError> {
        let stale = token(&credential).is_empty()
            || credential
                .metadata
                .get("expired")
                .and_then(Value::as_str)
                .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
                .is_some_and(|until| until.timestamp() <= chrono::Utc::now().timestamp() + 300);
        if !stale {
            self.maybe_refresh_credits(credential.clone(), &cancel)
                .await;
            return Ok(credential);
        }
        let credential = self.refresh(credential, cancel.clone()).await?;
        self.maybe_refresh_credits(credential.clone(), &cancel)
            .await;
        Ok(credential)
    }
    pub(super) async fn aicode_token(
        &self,
        credential: &CredentialSnapshot,
        cancel: &CancellationToken,
    ) -> Result<String, ExecutionError> {
        aicode_token(
            &self.transport,
            &self.config,
            self.home.as_deref(),
            &self.aicode_tokens,
            credential,
            cancel,
        )
        .await
    }

    pub(super) fn aicode_probe_token(
        &self,
        credential: Arc<CredentialSnapshot>,
        cancel: CancellationToken,
    ) -> impl Future<Output = Result<String, ExecutionError>> + Send + 'static + use<> {
        let transport = self.transport.clone();
        let config = self.config.clone();
        let home = self.home.clone();
        let tokens = self.aicode_tokens.clone();
        // A detached probe must not retain Credits, whose drop cancels its lifetime.
        async move {
            aicode_token(
                &transport,
                &config,
                home.as_deref(),
                &tokens,
                &credential,
                &cancel,
            )
            .await
        }
    }
    pub(super) async fn project(
        &self,
        credential: &CredentialSnapshot,
        allow_discovery: bool,
        cancel: &CancellationToken,
    ) -> Result<(String, String), ExecutionError> {
        let project = meta(credential, "project_id").trim();
        if !project.is_empty() {
            return Ok((project.into(), meta(credential, "paid_tier").into()));
        }
        if !allow_discovery {
            return Err(failure(
                StatusCode::UNAUTHORIZED,
                "antigravity: missing project_id",
            ));
        }
        let key = (credential.id.clone(), credential.credential_version);
        if let Some(value) = self
            .projects
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&key)
            .cloned()
        {
            return Ok(value);
        }
        let base = base_url(credential);
        let load = |project: &str| json!({"metadata":{"ideType":"ANTIGRAVITY"},"mode":"FULL_ELIGIBILITY_CHECK","cloudaicompanionProject":project});
        let mut response = self
            .control(
                credential,
                &format!("{base}/v1internal:loadCodeAssist"),
                Method::POST,
                load(""),
                cancel,
            )
            .await?;
        let mut project = project_from(&response);
        let mut tier = response
            .pointer("/paidTier/id")
            .or_else(|| response.pointer("/paid_tier/id"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        if project.is_empty() {
            let tier = response
                .get("allowedTiers")
                .and_then(Value::as_array)
                .and_then(|tiers| {
                    tiers
                        .iter()
                        .find(|t| t["isDefault"] == true)
                        .or_else(|| tiers.first())
                })
                .and_then(|t| t["id"].as_str())
                .unwrap_or("free-tier");
            response = self
                .control(
                    credential,
                    &format!("{base}/v1internal:onboardUser"),
                    Method::POST,
                    json!({"tierId":tier,"metadata":{"ideType":"ANTIGRAVITY"}}),
                    cancel,
                )
                .await?;
            for _ in 0..30 {
                if response["done"] == true {
                    break;
                }
                let name = response["name"].as_str().ok_or_else(|| {
                    failure(
                        StatusCode::BAD_GATEWAY,
                        "antigravity: onboarding omitted operation name",
                    )
                })?;
                if !name.starts_with("operations/")
                    || name.contains("..")
                    || name.contains(['?', '#'])
                {
                    return Err(failure(
                        StatusCode::BAD_GATEWAY,
                        "antigravity: invalid onboarding operation name",
                    ));
                }
                let endpoint = format!("{base}/v1internal/{name}");
                tokio::select! {_ = cancel.cancelled()=>return Err(cancelled()),_ = tokio::time::sleep(Duration::from_secs(1))=>{}}
                response = self
                    .control(credential, &endpoint, Method::GET, Value::Null, cancel)
                    .await?;
            }
            if response["done"] != true {
                return Err(failure(
                    StatusCode::GATEWAY_TIMEOUT,
                    "antigravity: onboarding did not complete",
                ));
            }
            project = project_from(&response["response"]);
        } else if tier.is_empty() {
            match self
                .control(
                    credential,
                    &format!("{base}/v1internal:loadCodeAssist"),
                    Method::POST,
                    load(&project),
                    cancel,
                )
                .await
            {
                Ok(value) => {
                    tier = value
                        .pointer("/paidTier/id")
                        .or_else(|| value.pointer("/paid_tier/id"))
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_owned()
                }
                Err(error)
                    if matches!(
                        error.status,
                        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN
                    ) =>
                {
                    return Err(error);
                }
                Err(_) if cancel.is_cancelled() => return Err(cancelled()),
                Err(_) => {}
            }
        }
        if project.is_empty() {
            return Err(failure(
                StatusCode::BAD_GATEWAY,
                "antigravity: project discovery returned no project",
            ));
        }
        let mut cache = self.projects.lock().unwrap_or_else(|p| p.into_inner());
        if cache.len() >= 8192 {
            cache.clear();
        }
        cache.insert(key, (project.clone(), tier.clone()));
        Ok((project, tier))
    }
    pub(super) async fn control(
        &self,
        credential: &CredentialSnapshot,
        endpoint: &str,
        method: Method,
        value: Value,
        cancel: &CancellationToken,
    ) -> Result<Value, ExecutionError> {
        let request = PreparedRequest {
            method,
            url: url::Url::parse(endpoint)
                .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?,
            headers: {
                let mut headers = auth_headers(token(credential))?;
                headers.insert(
                    http::header::USER_AGENT,
                    HeaderValue::from_str(user_agent(credential))
                        .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?,
                );
                headers
            },
            body: if value.is_null() {
                Bytes::new()
            } else {
                codec::encode(&value)
            },
            proxy_override: None,
        };
        let response = self.send(&request, credential, cancel).await?;
        let status = response.status;
        let headers = response.headers;
        let bytes = bounded(response.body, cancel, 1 << 20).await?;
        self.apply_tos_pause(status, &bytes, cancel).await;
        if !status.is_success() {
            return Err(upstream_error(status, headers, bytes));
        }
        let value: Value = serde_json::from_slice(&bytes)
            .map_err(|e| failure(StatusCode::BAD_GATEWAY, e.to_string()))?;
        if let Some(error) = rpc_error(&value, &headers) {
            self.apply_tos_pause(error.status, &error.body, cancel)
                .await;
            return Err(error);
        }
        Ok(value)
    }
}
fn project_from(value: &Value) -> String {
    value
        .get("cloudaicompanionProject")
        .or_else(|| value.get("cloudaicompanion_project"))
        .and_then(|v| v.as_str().or_else(|| v["id"].as_str()))
        .unwrap_or("")
        .trim()
        .to_owned()
}

async fn exchange(
    transport: &Transport,
    config: &Value,
    credential: &CredentialSnapshot,
    aicode: bool,
    cancel: CancellationToken,
) -> Result<Value, ExecutionError> {
    let refresh = meta(credential, "refresh_token");
    if refresh.is_empty() {
        return Err(failure(
            StatusCode::UNAUTHORIZED,
            "antigravity: missing refresh token",
        ));
    }
    let body = {
        let mut form = url::form_urlencoded::Serializer::new(String::new());
        form.append_pair("client_id", CLIENT_ID)
            .append_pair("client_secret", CLIENT_SECRET)
            .append_pair("grant_type", "refresh_token")
            .append_pair("refresh_token", refresh);
        if aicode {
            form.append_pair("scope", AICODE_SCOPE);
        }
        Bytes::from(form.finish())
    };
    let request = PreparedRequest {
        method: Method::POST,
        url: url::Url::parse("https://oauth2.googleapis.com/token").expect("static OAuth URL"),
        headers: HeaderMap::from_iter([(
            http::header::CONTENT_TYPE,
            HeaderValue::from_static("application/x-www-form-urlencoded"),
        )]),
        body,
        proxy_override: None,
    };
    let mut wire = request_transport(&request, credential, config);
    wire.tls = Some(crate::transport::TlsConfig {
        alpn: Some(Arc::from([])),
        ..Default::default()
    });
    wire.pool = crate::transport::ConnectionPool::Disabled;
    let response = tokio::select! { biased;
        _ = cancel.cancelled() => return Err(cancelled()),
        response = transport.send(wire) => response.map_err(|e| failure(StatusCode::BAD_GATEWAY, e.to_string()))?,
    };
    let status = response.status;
    let headers = response.headers;
    let body = bounded(response.body, &cancel, 1 << 20).await?;
    if !status.is_success() {
        let value: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
        let message = match value.get("error").and_then(Value::as_str).unwrap_or("") {
            "invalid_scope" if aicode => "antigravity: credential missing auth/aicode scope",
            "invalid_grant" => "antigravity token refresh: invalid_grant",
            "invalid_client" => "antigravity token refresh: invalid_client",
            "access_denied" => "antigravity token refresh: access_denied",
            _ => "antigravity token refresh failed",
        };
        if aicode && aicode::classify(status, &body) == aicode::Kind::Scope {
            return Err(failure(
                status,
                "antigravity: credential missing auth/aicode scope",
            ));
        }
        let mut error = failure(status, message);
        error.headers = headers;
        return Err(error);
    }
    let value: Value = serde_json::from_slice(&body).map_err(|_| {
        failure(
            StatusCode::BAD_GATEWAY,
            "antigravity token refresh returned malformed JSON",
        )
    })?;
    if value["access_token"]
        .as_str()
        .is_none_or(|s| s.trim().is_empty())
        || value["expires_in"].as_i64().is_none_or(|n| n <= 0)
    {
        return Err(failure(
            StatusCode::BAD_GATEWAY,
            "antigravity token refresh returned an invalid grant",
        ));
    }
    if aicode && value["scope"].as_str() != Some(AICODE_SCOPE) {
        return Err(failure(
            StatusCode::FORBIDDEN,
            "antigravity: credential missing auth/aicode scope",
        ));
    }
    Ok(value)
}

async fn aicode_token(
    transport: &Transport,
    config: &Value,
    home: Option<&crate::home::HomeClient>,
    tokens: &Mutex<HashMap<String, (Instant, String)>>,
    credential: &CredentialSnapshot,
    cancel: &CancellationToken,
) -> Result<String, ExecutionError> {
    let key = aicode::cache_key(credential);
    if key.is_empty() {
        return Err(failure(
            StatusCode::UNAUTHORIZED,
            "antigravity aicode-token missing credential binding",
        ));
    }
    if let Some(token) = aicode::cached_token(&key, tokens)? {
        return Ok(token);
    }
    let guard = aicode::begin_exchange(&key)?;
    let requested = Instant::now();
    let grant = if let Some(home) = home {
        let digest = format!("{:x}", Sha256::digest(token(credential).trim().as_bytes()));
        home.aicode_token(
            &credential.auth_index,
            meta(credential, "grant_scope"),
            &digest,
            None,
            cancel,
        )
        .await
        .map_err(|e| failure(StatusCode::SERVICE_UNAVAILABLE, e.to_string()))
    } else {
        if config.pointer("/home/enabled").and_then(Value::as_bool) == Some(true) {
            return Err(failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "Home refresh authority is unavailable",
            ));
        }
        exchange(transport, config, credential, true, cancel.clone()).await
    };
    let grant = match grant {
        Ok(grant) => grant,
        Err(mut error) => {
            if !cancel.is_cancelled()
                && (aicode::classify(error.status, &error.body) == aicode::Kind::Scope
                    || error.message.as_ref()
                        == "antigravity: credential missing auth/aicode scope")
            {
                aicode::mark_scope(credential, tokens);
                error.request_scoped = true;
            }
            return Err(error);
        }
    };
    let token = grant["access_token"]
        .as_str()
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| failure(StatusCode::BAD_GATEWAY, "antigravity: empty aicode token"))?
        .to_owned();
    let expires = grant["expires_in"]
        .as_u64()
        .filter(|n| *n > 0)
        .ok_or_else(|| {
            failure(
                StatusCode::BAD_GATEWAY,
                "antigravity: invalid aicode expiry",
            )
        })?
        .min(24 * 3600);
    if cancel.is_cancelled() {
        return Err(cancelled());
    }
    guard.commit(tokens, token, requested + Duration::from_secs(expires))
}
