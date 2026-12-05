use super::*;
use http::{HeaderName, HeaderValue};

pub(super) const DEFAULT_BASE: &str = "https://api.meta.ai/v1";
const CLIENT_BUILD: &str = "dec7d7497fecdad135ec5835a8161dbc92e55b58";

pub(super) fn user_agent() -> String {
    let os = if std::env::consts::OS == "macos" {
        "macos"
    } else {
        std::env::consts::OS
    };
    let arch = match std::env::consts::ARCH {
        "aarch64" => "aarch64",
        "x86_64" => "x86_64",
        arch => arch,
    };
    format!("muse-build/1.4.14 (non-interactive; {os}-{arch}; build {CLIENT_BUILD})")
}
fn config_key(credential: &CredentialSnapshot) -> bool {
    credential
        .attributes
        .get("source")
        .is_some_and(|s| s.starts_with("config:"))
        || credential.metadata.get("auth_kind").and_then(Value::as_str) == Some("api_key")
        || credential
            .attributes
            .get("auth_kind")
            .is_some_and(|s| s == "api_key")
}
pub(super) fn creds(credential: &CredentialSnapshot) -> (String, String) {
    let attr = |key: &str| {
        credential
            .attributes
            .get(key)
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
    };
    let meta = |key: &str| {
        credential
            .metadata
            .get(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
    };
    let base = attr("base_url")
        .filter(|s| *s != DEFAULT_BASE)
        .or_else(|| meta("base_url"))
        .or_else(|| meta("api_base_url"))
        .or_else(|| attr("base_url"))
        .unwrap_or(DEFAULT_BASE);
    let token = [
        attr("api_key"),
        attr("access_token"),
        meta("api_key"),
        meta("access_token"),
    ]
    .into_iter()
    .flatten()
    .find(|s| !s.starts_with("dca:"))
    .unwrap_or("");
    (base.into(), token.into())
}
pub(super) fn dca(credential: &CredentialSnapshot) -> String {
    if config_key(credential) {
        return String::new();
    }
    for key in ["dca_token", "access_token"] {
        if let Some(token) = credential
            .attributes
            .get(key)
            .map(|s| s.trim())
            .filter(|s| !s.is_empty() && (key == "dca_token" || s.starts_with("dca:")))
        {
            return token.into();
        }
    }
    for key in ["dca_token", "access_token"] {
        if let Some(token) = credential
            .metadata
            .get(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty() && (key == "dca_token" || s.starts_with("dca:")))
        {
            return token.into();
        }
    }
    String::new()
}
pub(super) fn authorize(headers: &mut HeaderMap, token: &str) -> Result<(), ExecutionError> {
    headers.remove(http::header::AUTHORIZATION);
    if !token.trim().is_empty() {
        headers.insert(
            http::header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {token}"))
                .map_err(|e| error(StatusCode::BAD_REQUEST, e.to_string()))?,
        );
    }
    Ok(())
}
pub(super) fn identity(headers: &mut HeaderMap) -> Result<(), ExecutionError> {
    headers.insert(
        http::header::USER_AGENT,
        HeaderValue::from_str(&user_agent())
            .map_err(|e| error(StatusCode::BAD_REQUEST, e.to_string()))?,
    );
    headers.insert("x-client-id", HeaderValue::from_static("tbh:exec"));
    if headers
        .get("x-tbh-session-id")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|s| !s.trim().is_empty())
    {
        return Ok(());
    }
    let session = HeaderValue::from_str(&uuid::Uuid::now_v7().to_string())
        .map_err(|e| error(StatusCode::BAD_REQUEST, e.to_string()))?;
    for name in [
        "x-tbh-session-id",
        "x-meta-ai-gateway-session-id",
        "x-tbh-thread-id",
        "x-tbh-root-session-id",
    ] {
        headers.insert(name, session.clone());
    }
    headers.insert("x-tbh-agent-role", HeaderValue::from_static("main"));
    Ok(())
}
pub(super) fn custom_headers(
    headers: &mut HeaderMap,
    credential: &CredentialSnapshot,
    client: Option<&HeaderMap>,
    session: Option<&str>,
) -> Result<(), ExecutionError> {
    for (key, value) in &credential.attributes {
        let Some(name) = key
            .strip_prefix("header:")
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        let mut value = value.trim().to_owned();
        if value.is_empty() {
            continue;
        }
        let name = HeaderName::from_bytes(name.as_bytes())
            .map_err(|e| error(StatusCode::BAD_REQUEST, e.to_string()))?;
        if value.to_ascii_uppercase().contains("$CPA-SESSION-ID") {
            let Some(session) = session.filter(|s| !s.is_empty()) else {
                continue;
            };
            let template = value;
            let uppercase = template.to_ascii_uppercase();
            let mut cursor = 0;
            value = String::with_capacity(template.len());
            while let Some(index) = uppercase[cursor..].find("$CPA-SESSION-ID") {
                let start = cursor + index;
                value.push_str(&template[cursor..start]);
                value.push_str(session);
                cursor = start + 15;
            }
            value.push_str(&template[cursor..]);
        } else if let Some(source) = value.strip_prefix('$') {
            let Some(resolved) = client
                .and_then(|h| h.get(source.trim()))
                .filter(|v| !v.is_empty())
            else {
                continue;
            };
            value = resolved
                .to_str()
                .map_err(|e| error(StatusCode::BAD_REQUEST, e.to_string()))?
                .to_owned();
        }
        headers.insert(
            name,
            HeaderValue::from_str(&value)
                .map_err(|e| error(StatusCode::BAD_REQUEST, e.to_string()))?,
        );
    }
    Ok(())
}
pub(super) fn api_headers(
    headers: &mut HeaderMap,
    credential: &CredentialSnapshot,
    token: &str,
    stream: bool,
    model: &str,
    client: Option<&HeaderMap>,
    session: Option<&str>,
) -> Result<(), ExecutionError> {
    headers.insert(
        http::header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    authorize(headers, token)?;
    identity(headers)?;
    if thinking::parse_suffix(model)
        .model
        .trim()
        .to_lowercase()
        .ends_with("-contributor")
    {
        headers.insert("x-tbh-contributor-mode", HeaderValue::from_static("1"));
    }
    headers.insert(
        http::header::ACCEPT,
        HeaderValue::from_static(if stream {
            "text/event-stream"
        } else {
            "application/json"
        }),
    );
    if stream {
        headers.insert(
            http::header::CACHE_CONTROL,
            HeaderValue::from_static("no-cache"),
        );
    }
    custom_headers(headers, credential, client, session)
}

impl MetaProvider {
    pub fn should_prepare_request_auth(&self, credential: &CredentialSnapshot) -> bool {
        !config_key(credential) && creds(credential).1.is_empty() && !dca(credential).is_empty()
    }
    pub async fn prepare_request_auth(
        &self,
        credential: Arc<CredentialSnapshot>,
        cancel: CancellationToken,
    ) -> Result<CredentialSnapshot, ExecutionError> {
        if !self.should_prepare_request_auth(&credential) {
            return Ok((*credential).clone());
        }
        self.refresh(credential, cancel).await
    }
    pub(super) async fn ensure_auth(
        &self,
        credential: Arc<CredentialSnapshot>,
        cancel: CancellationToken,
    ) -> Result<Arc<CredentialSnapshot>, ExecutionError> {
        if !creds(&credential).1.is_empty() {
            return Ok(credential);
        }
        if dca(&credential).is_empty() {
            return Err(error(
                StatusCode::UNAUTHORIZED,
                if config_key(&credential) {
                    "meta executor: meta-api-key requires a valid API key (DCA tokens require OAuth storage)"
                } else {
                    "meta executor: missing API key or access token"
                },
            ));
        }
        if let Some(store) = &self.credentials {
            if !credential.file_name.is_empty() {
                let current = store
                    .refresh_candidate(credential, |original| async move {
                        self.refresh(original, cancel)
                            .await
                            .map_err(|e| crate::runtime::RuntimeError::Invalid(e.to_string()))
                    })
                    .await
                    .map_err(|e| error(StatusCode::UNAUTHORIZED, e.to_string()))?;
                return Ok(current);
            }
        }
        self.refresh(credential, cancel).await.map(Arc::new)
    }
    pub async fn refresh(
        &self,
        credential: Arc<CredentialSnapshot>,
        cancel: CancellationToken,
    ) -> Result<CredentialSnapshot, ExecutionError> {
        if let Some(home) = &self.home {
            return home
                .refresh_credential(credential, &cancel)
                .await
                .map(|c| (*c).clone());
        }
        let token = dca(&credential);
        if token.is_empty() {
            if !creds(&credential).1.is_empty() {
                return Ok((*credential).clone());
            }
            return Err(error(
                StatusCode::UNAUTHORIZED,
                "meta executor: missing API key or DCA token",
            ));
        }
        let gate = self
            .refresh_gates
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(token.clone())
            .or_default()
            .clone();
        let mut guard = tokio::select! {biased; _=cancel.cancelled()=>return Err(cancelled()),guard=gate.lock()=>guard};
        if let Some(result) = guard.as_ref() {
            return result
                .clone()
                .map(|minted| apply_minted(&credential, &token, &minted))
                .map_err(|err| ExecutionError {
                    status: err.status,
                    message: err.message.clone(),
                    body: err.body.clone(),
                    headers: err.headers.clone(),
                    retry_after: err.retry_after,
                    request_scoped: err.request_scoped,
                    credential_scoped: err.credential_scoped,
                    stream_truncated: err.stream_truncated,
                    transient_rate_limit: err.transient_rate_limit,
                    accepted: err.accepted,
                    replay: err.replay,
                });
        }
        let endpoint = std::env::var("META_MINT_URL")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "https://api.meta.ai/muse-code/key".into());
        let result = self.mint(&credential, &token, &cancel, &endpoint).await;
        *guard = Some(result.as_ref().map(Clone::clone).map_err(|err| {
            Arc::new(ExecutionError {
                status: err.status,
                message: err.message.clone(),
                body: err.body.clone(),
                headers: err.headers.clone(),
                retry_after: err.retry_after,
                request_scoped: err.request_scoped,
                credential_scoped: err.credential_scoped,
                stream_truncated: err.stream_truncated,
                transient_rate_limit: err.transient_rate_limit,
                accepted: err.accepted,
                replay: err.replay,
            })
        }));
        self.refresh_gates
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&token);
        result.map(|minted| apply_minted(&credential, &token, &minted))
    }
    async fn mint(
        &self,
        credential: &CredentialSnapshot,
        token: &str,
        cancel: &CancellationToken,
        endpoint: &str,
    ) -> Result<Value, ExecutionError> {
        let mut headers = HeaderMap::new();
        authorize(&mut headers, &token)?;
        headers.insert(
            http::header::USER_AGENT,
            HeaderValue::from_static("muse-code/1.0.2"),
        );
        headers.insert(
            http::header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        headers.insert(
            http::header::ACCEPT,
            HeaderValue::from_static("application/json"),
        );
        let request = PreparedRequest {
            method: Method::POST,
            url: endpoint
                .parse()
                .map_err(|e: url::ParseError| error(StatusCode::BAD_REQUEST, e.to_string()))?,
            headers,
            body: Bytes::from(json!({"dca_token":token}).to_string()),
            proxy_override: None,
        };
        let outbound = crate::transport::request_from_prepared(
            &request,
            TransportProfile::Standard,
            self.proxy(None, &credential),
            ConnectionPool::Shared,
            vec![],
        );
        let response = tokio::select! {biased; _=cancel.cancelled()=>return Err(cancelled()),r=self.transport.send(outbound)=>r.map_err(|e|error(StatusCode::BAD_GATEWAY,format!("meta executor: mint API key failed: {e}")))?};
        let body = collect(response.body, &cancel).await?;
        if !response.status.is_success() {
            return Err(upstream_error(response.status, response.headers, body));
        }
        let minted: Value = serde_json::from_slice(&body).map_err(|e| {
            error(
                StatusCode::BAD_GATEWAY,
                format!("meta executor: mint API key failed: {e}"),
            )
        })?;
        for field in [
            "api_key",
            "base_url",
            "user_email",
            "user_full_name",
            "subs_tier_name",
            "subs_tier_id",
        ] {
            if minted
                .get(field)
                .is_some_and(|v| !v.is_null() && !v.is_string())
            {
                return Err(error(
                    StatusCode::BAD_GATEWAY,
                    format!("meta executor: mint API key failed: {field} must be a string"),
                ));
            }
        }
        for field in [
            "is_subs_active",
            "has_payment_method",
            "require_payment",
            "can_subscribe",
        ] {
            if minted
                .get(field)
                .is_some_and(|v| !v.is_null() && !v.is_boolean())
            {
                return Err(error(
                    StatusCode::BAD_GATEWAY,
                    format!("meta executor: mint API key failed: {field} must be a boolean"),
                ));
            }
        }
        minted["api_key"]
            .as_str()
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| {
                error(
                    StatusCode::BAD_GATEWAY,
                    "meta executor: mint API key returned empty key",
                )
            })?;
        Ok(minted)
    }
}

fn apply_minted(
    credential: &CredentialSnapshot,
    token: &str,
    minted: &Value,
) -> CredentialSnapshot {
    let mut candidate = credential.clone();
    let base = minted["base_url"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| creds(credential).0);
    let key = minted["api_key"].as_str().unwrap_or_default();
    for (name, value) in [
        ("base_url", base.as_str()),
        ("api_key", key),
        ("access_token", key),
    ] {
        candidate.attributes.insert(name.into(), value.into());
        candidate.metadata.insert(name.into(), json!(value));
    }
    candidate.metadata.insert("dca_token".into(), json!(token));
    candidate.metadata.remove("expired");
    for (from, to) in [("user_email", "email"), ("user_full_name", "name")] {
        if minted[from].as_str().is_some_and(|s| !s.is_empty()) {
            candidate.metadata.insert(to.into(), minted[from].clone());
        }
    }
    for name in ["subs_tier_name", "subs_tier_id"] {
        if minted[name].as_str().is_some_and(|s| !s.is_empty()) {
            candidate.metadata.insert(name.into(), minted[name].clone());
        } else {
            candidate.metadata.remove(name);
        }
    }
    for name in ["is_subs_active", "has_payment_method"] {
        candidate
            .metadata
            .insert(name.into(), json!(minted[name].as_bool().unwrap_or(false)));
    }
    candidate.metadata.insert("type".into(), json!("meta"));
    candidate.metadata.insert(
        "last_refresh".into(),
        json!(chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true)),
    );
    candidate
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn pinned_go_credential_precedence() {
        let oracle: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/compat/meta/auth.json"
        ))
        .unwrap();
        let provider = MetaProvider::new(
            Arc::new(Transport::new(Default::default()).unwrap()),
            None,
            Arc::new(json!({})),
            Arc::new(Catalogs::embedded().unwrap()),
            None,
        );
        for case in oracle["credentials"].as_array().unwrap() {
            let credential = CredentialSnapshot {
                provider: Arc::from("meta"),
                attributes: serde_json::from_value(
                    case["attributes"]
                        .as_object()
                        .map(|_| case["attributes"].clone())
                        .unwrap_or(json!({})),
                )
                .unwrap(),
                metadata: serde_json::from_value(
                    case["metadata"]
                        .as_object()
                        .map(|_| case["metadata"].clone())
                        .unwrap_or(json!({})),
                )
                .unwrap(),
                ..Default::default()
            };
            let (base, token) = creds(&credential);
            assert_eq!(json!(base), case["base_url"]);
            assert_eq!(json!(token), case["token"]);
            assert_eq!(json!(dca(&credential)), case["dca"]);
            assert_eq!(
                json!(provider.should_prepare_request_auth(&credential)),
                case["should_prepare"]
            );
        }
    }
    #[tokio::test]
    async fn pinned_go_strict_mint_preserves_separate_expiry_and_clears_stale_subscription() {
        let oracle: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/compat/meta/auth.json"
        ))
        .unwrap();
        let expected = oracle.clone();
        let app = axum::Router::new().route(
            "/mint",
            axum::routing::post(
                move |headers: HeaderMap, axum::Json(body): axum::Json<Value>| {
                    let expected = expected.clone();
                    async move {
                        assert_eq!(body, expected["mint_body"]);
                        for name in ["authorization", "user-agent", "content-type", "accept"] {
                            let key = match name {
                                "authorization" => "Authorization",
                                "user-agent" => "User-Agent",
                                "content-type" => "Content-Type",
                                _ => "Accept",
                            };
                            assert_eq!(
                                headers[name].to_str().unwrap(),
                                expected["mint_headers"][key][0].as_str().unwrap()
                            );
                        }
                        axum::Json(expected["mint_response"].clone())
                    }
                },
            ),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/mint", listener.local_addr().unwrap());
        let stop = CancellationToken::new();
        let stopped = stop.clone();
        let server = tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(stopped.cancelled_owned())
                .await
                .unwrap();
        });
        let provider = MetaProvider::new(
            Arc::new(Transport::new(Default::default()).unwrap()),
            None,
            Arc::new(json!({})),
            Arc::new(Catalogs::embedded().unwrap()),
            None,
        );
        let credential=CredentialSnapshot{provider:Arc::from("meta"),proxy_url:Arc::from("direct"),metadata:serde_json::from_value(json!({"type":"meta","dca_token":"dca:device","dca_expires_at":4102444800_i64,"dca_expired":"2100-01-01T00:00:00Z","expired":"old","subs_tier_id":"stale","subs_tier_name":"stale","unknown":"preserve"})).unwrap(),..Default::default()};
        let minted = provider
            .mint(
                &credential,
                "dca:device",
                &CancellationToken::new(),
                &endpoint,
            )
            .await
            .unwrap();
        let mut candidate = apply_minted(&credential, "dca:device", &minted);
        candidate.metadata.remove("last_refresh");
        assert_eq!(json!(candidate.metadata), oracle["refreshed_metadata"]);
        assert_eq!(credential.metadata["expired"], "old");
        stop.cancel();
        server.await.unwrap();
        let other = CredentialSnapshot {
            metadata: BTreeMap::from([
                ("email".into(), json!("other@example.test")),
                ("name".into(), json!("other")),
                ("base_url".into(), json!("https://other.example/v1")),
            ]),
            ..Default::default()
        };
        let shared = json!({"api_key":"shared"});
        let first = apply_minted(&credential, "same-dca", &shared);
        let second = apply_minted(&other, "same-dca", &shared);
        assert_eq!(second.metadata["email"], "other@example.test");
        assert_eq!(second.metadata["name"], "other");
        assert_eq!(second.metadata["base_url"], "https://other.example/v1");
        assert_ne!(first.metadata.get("email"), second.metadata.get("email"));
    }
}
