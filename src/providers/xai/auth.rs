use super::*;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde_json::json;
#[derive(Default)]
pub(super) struct RefreshState {
    generation: u64,
    token: String,
    refreshed: Option<CredentialSnapshot>,
}
impl XaiProvider {
    pub async fn refresh(
        &self,
        credential: Arc<CredentialSnapshot>,
        cancel: CancellationToken,
    ) -> Result<CredentialSnapshot, ExecutionError> {
        if let Some(home) = self.home.as_ref() {
            return home
                .refresh_credential(credential, &cancel)
                .await
                .map(|c| (*c).clone());
        }
        let refresh = prepare::value(&credential, "refresh_token");
        if refresh.is_empty() {
            return Ok((*credential).clone());
        }
        let gate = self
            .refreshes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(credential.id.clone())
            .or_default()
            .clone();
        let mut gate =
            tokio::select! {_=cancel.cancelled()=>return Err(cancelled()),guard=gate.lock()=>guard};
        if gate.generation == credential.generation && gate.token == refresh {
            if let Some(refreshed) = gate.refreshed.as_ref() {
                return Ok(refreshed.clone());
            }
        }
        let mut endpoint = prepare::value(&credential, "token_endpoint").to_owned();
        if endpoint.is_empty() {
            let discovery = self
                .auth_json(
                    Method::GET,
                    "https://auth.x.ai/.well-known/openid-configuration",
                    Bytes::new(),
                    &credential,
                    &cancel,
                )
                .await?;
            let token = discovery
                .get("token_endpoint")
                .and_then(Value::as_str)
                .unwrap_or("");
            let device = discovery
                .get("device_authorization_endpoint")
                .and_then(Value::as_str)
                .unwrap_or("");
            validate_endpoint(device)?;
            validate_endpoint(token)?;
            endpoint = token.trim().to_owned();
        }
        let body = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("grant_type", "refresh_token")
            .append_pair("client_id", "b1a00492-073a-47ea-816f-4c329264a828")
            .append_pair("refresh_token", refresh)
            .finish();
        // A dispatched exchange can rotate the grant even after its caller disconnects.
        let cancel = CancellationToken::new();
        let token = self
            .auth_json(
                Method::POST,
                &endpoint,
                Bytes::from(body),
                &credential,
                &cancel,
            )
            .await?;
        let access = token
            .get("access_token")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                error(
                    StatusCode::BAD_GATEWAY,
                    "xai token response missing access_token",
                )
            })?;
        let mut result = (*credential).clone();
        result.metadata.insert("type".into(), json!("xai"));
        result.metadata.insert("auth_kind".into(), json!("oauth"));
        result.metadata.insert("access_token".into(), json!(access));
        for key in ["refresh_token", "id_token", "token_type"] {
            if let Some(value) = token
                .get(key)
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                result.metadata.insert(key.into(), json!(value));
            }
        }
        let now = chrono::Utc::now();
        if let Some(seconds) = token
            .get("expires_in")
            .and_then(Value::as_i64)
            .filter(|&n| n > 0)
        {
            let expiry = chrono::TimeDelta::try_seconds(seconds)
                .and_then(|delta| now.checked_add_signed(delta))
                .ok_or_else(|| error(StatusCode::BAD_GATEWAY, "xai token expiry overflow"))?;
            result.metadata.insert("expires_in".into(), json!(seconds));
            result.metadata.insert(
                "expired".into(),
                json!(expiry.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)),
            );
        }
        if let Some(claims) = token
            .get("id_token")
            .and_then(Value::as_str)
            .and_then(|s| s.split('.').nth(1))
            .and_then(|s| URL_SAFE_NO_PAD.decode(s.trim_end_matches('=')).ok())
            .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
        {
            for key in ["email", "sub"] {
                if let Some(value) = claims
                    .get(key)
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    result.metadata.insert(key.into(), json!(value));
                }
            }
        }
        if !prepare::value(&credential, "token_endpoint").is_empty() {
            result
                .metadata
                .insert("token_endpoint".into(), json!(endpoint));
        }
        if result
            .metadata
            .get("base_url")
            .and_then(Value::as_str)
            .is_none_or(|s| s.trim().is_empty())
        {
            result
                .metadata
                .insert("base_url".into(), json!(DEFAULT_API_BASE));
        }
        result.metadata.insert(
            "last_refresh".into(),
            json!(now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)),
        );
        result.attributes.insert("auth_kind".into(), "oauth".into());
        if result
            .attributes
            .get("base_url")
            .is_none_or(|s| s.trim().is_empty())
        {
            result
                .attributes
                .insert("base_url".into(), DEFAULT_API_BASE.into());
        }
        gate.generation = credential.generation;
        gate.token = refresh.to_owned();
        gate.refreshed = Some(result.clone());
        Ok(result)
    }
    async fn auth_json(
        &self,
        method: Method,
        url: &str,
        body: Bytes,
        credential: &CredentialSnapshot,
        cancel: &CancellationToken,
    ) -> Result<Value, ExecutionError> {
        let mut headers = HeaderMap::new();
        headers.insert(
            http::header::ACCEPT,
            HeaderValue::from_static("application/json"),
        );
        if method == Method::POST {
            headers.insert(
                http::header::CONTENT_TYPE,
                HeaderValue::from_static("application/x-www-form-urlencoded"),
            );
        }
        let mut request = PreparedRequest {
            method,
            url: url::Url::parse(url).map_err(|e| error(StatusCode::BAD_REQUEST, e.to_string()))?,
            headers,
            body,
            proxy_override: None,
        };
        let config = self
            .config
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if credential.proxy_url.is_empty() {
            request.proxy_override = config
                .get("proxy-url")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(Arc::from);
        }
        let mut request = crate::transport::request_from_prepared(
            &request,
            TransportProfile::Standard,
            proxy(&request, credential),
            ConnectionPool::for_credential(credential),
            vec![],
        );
        request.timeout = Some(Duration::from_secs(30));
        let response = tokio::select! {_=cancel.cancelled()=>return Err(cancelled()),r=self.transport.send(request)=>r.map_err(|e|error(StatusCode::BAD_GATEWAY,e.to_string()))?};
        let status = response.status;
        let headers = response.headers;
        let bytes = collect(response.body, cancel).await?;
        if status != StatusCode::OK {
            return Err(response::status_error(status, headers, bytes, false));
        }
        serde_json::from_slice(&bytes).map_err(|e| error(StatusCode::BAD_GATEWAY, e.to_string()))
    }
}
fn validate_endpoint(raw: &str) -> Result<(), ExecutionError> {
    let parsed = url::Url::parse(raw.trim()).map_err(|_| {
        error(
            StatusCode::BAD_GATEWAY,
            "invalid xAI OAuth discovery endpoint",
        )
    })?;
    let host = parsed.host_str().unwrap_or("").to_ascii_lowercase();
    if parsed.scheme() != "https" || !(host == "x.ai" || host.ends_with(".x.ai")) {
        return Err(error(
            StatusCode::BAD_GATEWAY,
            "xAI OAuth discovery endpoint must use HTTPS on x.ai",
        ));
    }
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn discovery_rejects_foreign_endpoints() {
        assert!(validate_endpoint("https://auth.x.ai/token").is_ok());
        assert!(validate_endpoint("https://x.ai.evil.test/token").is_err());
        assert!(validate_endpoint("http://auth.x.ai/token").is_err());
    }
}
