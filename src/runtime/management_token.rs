//! Management-only token projection and request transport from management/api_tools.go.
use super::{Result, RuntimeError, assembly::Application};
use crate::{
    core::CredentialSnapshot,
    transport::{ConnectionPool, ProxyConfig, TransportProfile, TransportRequest},
};
use axum::body::to_bytes;
use bytes::Bytes;
use http::{HeaderMap, HeaderValue, Method, StatusCode};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;
use url::Url;

fn error(message: impl std::fmt::Display) -> RuntimeError {
    RuntimeError::Invalid(message.to_string())
}
fn meta<'a>(auth: &'a CredentialSnapshot, key: &str) -> &'a str {
    auth.metadata
        .get(key)
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
}
fn attr<'a>(auth: &'a CredentialSnapshot, key: &str) -> &'a str {
    auth.attributes
        .get(key)
        .map(String::as_str)
        .unwrap_or("")
        .trim()
}
pub fn token(auth: &CredentialSnapshot) -> String {
    for key in ["accessToken", "access_token"] {
        let value = meta(auth, key);
        if !value.is_empty() {
            return value.into();
        }
    }
    if let Some(token) = auth.metadata.get("token").and_then(Value::as_object) {
        for key in ["access_token", "accessToken"] {
            if let Some(value) = token
                .get(key)
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|value| !value.is_empty())
            {
                return value.into();
            }
        }
    }
    for key in ["token", "id_token", "api_key", "session_token", "cookie"] {
        let value = meta(auth, key);
        if !value.is_empty() {
            return value.into();
        }
    }
    for key in ["api_key", "session_token"] {
        let value = attr(auth, key);
        if !value.is_empty() {
            return value.into();
        }
    }
    String::new()
}
fn specialized_token(auth: &CredentialSnapshot) -> String {
    let values = if auth.provider.eq_ignore_ascii_case("meta") {
        [
            meta(auth, "api_key"),
            meta(auth, "access_token"),
            attr(auth, "api_key"),
            attr(auth, "access_token"),
        ]
    } else {
        [
            attr(auth, "api_key"),
            meta(auth, "api_key"),
            meta(auth, "access_token"),
            meta(auth, "accessToken"),
        ]
    };
    values
        .into_iter()
        .find(|value| {
            !value.is_empty()
                && (!auth.provider.eq_ignore_ascii_case("meta") || !value.starts_with("dca:"))
        })
        .unwrap_or("")
        .into()
}
fn number(value: Option<&Value>) -> i64 {
    value
        .and_then(|value| {
            value
                .as_i64()
                .or_else(|| value.as_str().and_then(|value| value.trim().parse().ok()))
                .or_else(|| value.as_f64().map(|value| value as i64))
        })
        .unwrap_or(0)
}
fn unix_expiry(raw: i64) -> Option<chrono::DateTime<chrono::Utc>> {
    if raw <= 0 {
        // Go's zero time is year 1, not the Unix epoch.
        chrono::DateTime::from_timestamp(-62_135_596_800, 0)
    } else if raw > 1_000_000_000_000 {
        chrono::DateTime::from_timestamp_millis(raw)
    } else {
        chrono::DateTime::from_timestamp(raw, 0)
    }
}
fn parse_expiry(value: &Value) -> Option<chrono::DateTime<chrono::Utc>> {
    if let Some(value) = value.as_str() {
        let value = value.trim();
        if let Ok(date) = chrono::DateTime::parse_from_rfc3339(value) {
            return Some(date.with_timezone(&chrono::Utc));
        }
        for format in ["%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M"] {
            if let Ok(date) = chrono::NaiveDateTime::parse_from_str(value, format) {
                return Some(date.and_utc());
            }
        }
        return value.parse().ok().and_then(unix_expiry);
    }
    value
        .as_i64()
        .or_else(|| value.as_f64().map(|value| value as i64))
        .and_then(unix_expiry)
}
fn metadata_expiry<'a>(
    get: &dyn Fn(&str) -> Option<&'a Value>,
) -> Option<chrono::DateTime<chrono::Utc>> {
    for key in [
        "expired",
        "expire",
        "expires_at",
        "expiresAt",
        "expiry",
        "expires",
    ] {
        if let Some(expiry) = get(key).and_then(parse_expiry) {
            return Some(expiry);
        }
    }
    if let Some(seconds) = ["expires_in", "expiresIn"]
        .into_iter()
        .map(|key| number(get(key)))
        .find(|seconds| *seconds > 0)
    {
        for key in ["timestamp", "issued_at", "issuedAt"] {
            if let Some(base) = get(key).and_then(parse_expiry)
                && base.timestamp() != -62_135_596_800
            {
                return chrono::Duration::try_seconds(seconds)
                    .and_then(|duration| base.checked_add_signed(duration));
            }
        }
    }
    for key in ["token", "Token"] {
        if let Some(nested) = get(key).and_then(Value::as_object)
            && let Some(expiry) = metadata_expiry(&|key| nested.get(key))
        {
            return Some(expiry);
        }
    }
    None
}
fn expiry(auth: &CredentialSnapshot, access_token: &str) -> Option<chrono::DateTime<chrono::Utc>> {
    if auth.provider.eq_ignore_ascii_case("antigravity") {
        if let Ok(value) = chrono::DateTime::parse_from_rfc3339(meta(auth, "expired")) {
            return Some(value.with_timezone(&chrono::Utc));
        }
        let seconds = number(auth.metadata.get("expires_in"));
        let timestamp = number(auth.metadata.get("timestamp"));
        return (seconds > 0 && timestamp > 0)
            .then(|| {
                chrono::DateTime::from_timestamp_millis(timestamp).and_then(|base| {
                    chrono::Duration::try_seconds(seconds)
                        .and_then(|duration| base.checked_add_signed(duration))
                })
            })
            .flatten();
    }

    let jwt = if meta(auth, "access_token").is_empty() {
        access_token
    } else {
        meta(auth, "access_token")
    };
    if let Some(value) = jwt
        .split_once('.')
        .and_then(|(_, rest)| rest.split_once('.'))
        .filter(|(_, signature)| !signature.contains('.'))
        .map(|(payload, _)| payload)
    {
        use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
        if let Some(value) = URL_SAFE_NO_PAD
            .decode(value.trim_end_matches('='))
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
            .map(|value| number(value.get("exp")))
            .filter(|value| *value > 0)
            .and_then(unix_expiry)
        {
            return Some(value);
        }
    }
    if let Some(expiry) = metadata_expiry(&|key| auth.metadata.get(key)) {
        return Some(expiry);
    }
    let seconds = number(auth.metadata.get("expires_in"));
    if seconds > 0 {
        let base = chrono::DateTime::parse_from_rfc3339(meta(auth, "last_refresh"))
            .ok()
            .map(|date| date.with_timezone(&chrono::Utc));
        if let Some(base) = base {
            return base.checked_add_signed(chrono::Duration::seconds(seconds));
        }
    }
    None
}
pub fn proxy(
    application: &Application,
    auth: Option<&CredentialSnapshot>,
    override_url: &str,
) -> ProxyConfig {
    if !override_url.trim().is_empty() {
        return parse_proxy(override_url).unwrap_or(ProxyConfig::Direct);
    }
    let config = application.config.read().unwrap_or_else(|e| e.into_inner());
    let configured = auth
        .map(|auth| config_proxy(&config.value, auth))
        .unwrap_or_default();
    for value in [
        auth.map(|auth| auth.proxy_url.as_ref()).unwrap_or(""),
        configured.as_str(),
        config.value["proxy-url"].as_str().unwrap_or(""),
    ] {
        if let Some(proxy) = parse_proxy(value) {
            return proxy;
        }
    }
    ProxyConfig::Direct
}
pub fn parse_proxy(value: &str) -> Option<ProxyConfig> {
    let value = value.trim();
    if value.is_empty() {
        return None;
    }
    if value.eq_ignore_ascii_case("direct") || value.eq_ignore_ascii_case("none") {
        return Some(ProxyConfig::Direct);
    }
    let url = Url::parse(value).ok()?;
    (matches!(url.scheme(), "http" | "https" | "socks5" | "socks5h") && url.host_str().is_some())
        .then(|| ProxyConfig::Explicit(Arc::from(value)))
}
fn config_proxy(config: &Value, auth: &CredentialSnapshot) -> String {
    let key = attr(auth, "api_key");
    let base = attr(auth, "base_url");
    if !attr(auth, "compat_name").is_empty()
        || auth.provider.eq_ignore_ascii_case("openai-compatibility")
    {
        for item in config["openai-compatibility"]
            .as_array()
            .into_iter()
            .flatten()
        {
            if item["disabled"] == true {
                continue;
            }
            if [
                attr(auth, "compat_name"),
                attr(auth, "provider_key"),
                auth.provider.as_ref(),
            ]
            .iter()
            .any(|name| {
                !name.is_empty()
                    && name.eq_ignore_ascii_case(item["name"].as_str().unwrap_or("").trim())
            }) {
                return item["api-key-entries"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .find(|entry| {
                        entry["api-key"]
                            .as_str()
                            .unwrap_or("")
                            .trim()
                            .eq_ignore_ascii_case(key)
                    })
                    .and_then(|entry| entry["proxy-url"].as_str())
                    .unwrap_or("")
                    .trim()
                    .into();
            }
        }
        return String::new();
    }
    let family = match auth.provider.as_ref() {
        "gemini" => "gemini-api-key",
        "gemini-interactions" => "interactions-api-key",
        "claude" => "claude-api-key",
        "codex" => "codex-api-key",
        "xai" => "xai-api-key",
        "meta" => "meta-api-key",
        _ => return String::new(),
    };
    let items = config[family].as_array().into_iter().flatten();
    let found = items
        .clone()
        .find(|item| {
            let item_key = item["api-key"].as_str().unwrap_or("").trim();
            let item_base = item["base-url"].as_str().unwrap_or("").trim();
            if !key.is_empty() && !base.is_empty() {
                item_key.eq_ignore_ascii_case(key) && item_base.eq_ignore_ascii_case(base)
            } else if !key.is_empty() {
                item_key.eq_ignore_ascii_case(key)
                    && (item_base.is_empty() || item_base.eq_ignore_ascii_case(base))
            } else {
                !base.is_empty() && item_base.eq_ignore_ascii_case(base)
            }
        })
        .or_else(|| {
            (!key.is_empty())
                .then(|| {
                    items.clone().find(|item| {
                        item["api-key"]
                            .as_str()
                            .unwrap_or("")
                            .trim()
                            .eq_ignore_ascii_case(key)
                    })
                })
                .flatten()
        });
    found
        .and_then(|item| item["proxy-url"].as_str())
        .unwrap_or("")
        .trim()
        .into()
}

pub struct ManagementResponse {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Bytes,
}
#[derive(Debug, thiserror::Error)]
pub enum ManagementRequestError {
    #[error(transparent)]
    Request(#[from] RuntimeError),
    #[error(transparent)]
    ResponseBody(axum::Error),
}
pub async fn send(
    application: &Application,
    auth: Option<&CredentialSnapshot>,
    override_url: &str,
    mut method: Method,
    mut url: Url,
    mut headers: HeaderMap,
    mut body: Bytes,
    cancel: &CancellationToken,
) -> std::result::Result<ManagementResponse, ManagementRequestError> {
    let selected_proxy = proxy(application, auth, override_url);
    let request = async {
        for redirects in 0..=10 {
            let request = TransportRequest {
                method: method.clone(),
                uri: url.as_str().parse().map_err(error)?,
                headers: headers.clone(),
                ordered_headers: Vec::new(),
                body: body.clone(),
                profile: TransportProfile::Standard,
                proxy: selected_proxy.clone(),
                tls: None,
                pool: ConnectionPool::Shared,
                timeout: Some(Duration::from_secs(60)),
            };
            let response = tokio::select! {_=cancel.cancelled()=>return Err(error("request cancelled").into()),response=application.transport.send(request)=>response.map_err(error)?};
            let status = response.status;
            if matches!(status.as_u16(), 301 | 302 | 303 | 307 | 308) {
                if let Some(location) = response
                    .headers
                    .get("location")
                    .and_then(|value| value.to_str().ok())
                {
                    if redirects == 10 {
                        return Err(error("stopped after 10 redirects").into());
                    }
                    let next = url.join(location).map_err(error)?;
                    if url.host_str() != next.host_str()
                        && !next.host_str().is_some_and(|host| {
                            host.ends_with(&format!(".{}", url.host_str().unwrap_or("")))
                        })
                    {
                        for key in ["authorization", "www-authenticate", "cookie", "cookie2"] {
                            headers.remove(key);
                        }
                    }
                    if matches!(status.as_u16(), 301 | 302 | 303)
                        && method != Method::GET
                        && method != Method::HEAD
                    {
                        method = Method::GET;
                        body = Bytes::new();
                        headers.remove("content-length");
                    }
                    url = next;
                    continue;
                }
            }
            let headers = response.headers;
            let body = tokio::select! {_=cancel.cancelled()=>return Err(error("request cancelled").into()),body=to_bytes(response.body,usize::MAX)=>body.map_err(ManagementRequestError::ResponseBody)?};
            return Ok(ManagementResponse {
                status,
                headers,
                body,
            });
        }
        unreachable!()
    };
    tokio::time::timeout(Duration::from_secs(60), request)
        .await
        .map_err(error)?
}

fn rebase_refresh(
    original: &CredentialSnapshot,
    refreshed: &CredentialSnapshot,
    current: &CredentialSnapshot,
) -> Option<CredentialSnapshot> {
    use super::credentials::same_grant;

    if current.registration_epoch != original.registration_epoch
        || (!same_grant(original, current) && !same_grant(refreshed, current))
        || refreshed.id != original.id
        || refreshed.provider != original.provider
    {
        return None;
    }
    let mut updated = current.clone();
    for (key, value) in &refreshed.metadata {
        if original.metadata.get(key) != Some(value)
            && current.metadata.get(key) == original.metadata.get(key)
        {
            updated.metadata.insert(key.clone(), value.clone());
        }
    }
    for (key, value) in &original.metadata {
        if !refreshed.metadata.contains_key(key) && current.metadata.get(key) == Some(value) {
            updated.metadata.remove(key);
        }
    }
    for (key, value) in &refreshed.attributes {
        if original.attributes.get(key) != Some(value)
            && current.attributes.get(key) == original.attributes.get(key)
        {
            updated.attributes.insert(key.clone(), value.clone());
        }
    }
    for (key, value) in &original.attributes {
        if !refreshed.attributes.contains_key(key) && current.attributes.get(key) == Some(value) {
            updated.attributes.remove(key);
        }
    }
    Some(updated)
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn credential() -> CredentialSnapshot {
        CredentialSnapshot {
            id: Arc::from("credential"),
            provider: Arc::from("antigravity"),
            registration_epoch: 1,
            credential_version: 2,
            generation: 3,
            auth_index: Arc::from(""),
            prefix: Arc::from(""),
            label: Arc::from(""),
            file_name: Arc::from(""),
            status: Arc::from(""),
            disabled: false,
            unavailable: false,
            proxy_url: Arc::from(""),
            proxy_connection_pool: None,
            attributes: BTreeMap::new(),
            metadata: BTreeMap::from([
                ("access_token".into(), json!("old-access")),
                ("refresh_token".into(), json!("old-refresh")),
            ]),
            models: vec![Arc::from("old-model")].into(),
            priority: 0,
            weight: 1,
            capacity: 1,
            ..Default::default()
        }
    }

    #[test]
    fn refresh_rebases_over_model_publication_but_rejects_replaced_grant() {
        let original = credential();
        let mut refreshed = original.clone();
        refreshed
            .metadata
            .insert("access_token".into(), json!("new-access"));
        refreshed
            .metadata
            .insert("refresh_token".into(), json!("new-refresh"));

        let mut current = original.clone();
        current.generation += 1;
        current.models = vec![Arc::from("new-model")].into();
        let rebased = rebase_refresh(&original, &refreshed, &current).unwrap();
        assert_eq!(rebased.models.as_ref(), [Arc::<str>::from("new-model")]);
        assert_eq!(rebased.generation, current.generation);
        assert_eq!(meta(&rebased, "access_token"), "new-access");
        assert_eq!(meta(&rebased, "refresh_token"), "new-refresh");

        let mut published = refreshed.clone();
        published.generation += 1;
        published.models = vec![Arc::from("published-model")].into();
        let rebased = rebase_refresh(&original, &refreshed, &published).unwrap();
        assert_eq!(
            rebased.models.as_ref(),
            [Arc::<str>::from("published-model")]
        );
        assert_eq!(meta(&rebased, "access_token"), "new-access");
        assert_eq!(meta(&rebased, "refresh_token"), "new-refresh");

        current
            .metadata
            .insert("refresh_token".into(), json!("replacement-grant"));
        assert!(rebase_refresh(&original, &refreshed, &current).is_none());
    }
}

pub async fn resolve(
    application: &Application,
    original: Arc<CredentialSnapshot>,
    override_url: &str,
    cancel: &CancellationToken,
) -> Result<String> {
    if application.home.is_some() || application.current_home().is_some() {
        return Err(error("local management disabled in Home mode"));
    }
    let provider = original.provider.trim().to_lowercase();
    if !matches!(provider.as_str(), "antigravity" | "meta" | "xai") {
        return Ok(token(&original));
    }
    let current = if provider == "antigravity" {
        token(&original)
    } else {
        specialized_token(&original)
    };
    let needs_refresh = if provider == "meta" {
        current.is_empty()
    } else {
        current.is_empty()
            || if provider == "antigravity" {
                expiry(&original, &current).is_none_or(|expiry| {
                    expiry <= chrono::Utc::now() + chrono::Duration::seconds(30)
                })
            } else {
                expiry(&original, &current).is_some_and(|expiry| {
                    expiry <= chrono::Utc::now() + chrono::Duration::seconds(300)
                })
            }
    };
    if !needs_refresh {
        return Ok(current);
    }
    if provider == "xai" && meta(&original, "refresh_token").is_empty() {
        return Ok(current);
    }
    let gate = application
        .scheduler
        .refresh_gate(&original.id)
        .ok_or(RuntimeError::StaleCredential)?;
    let _guard = tokio::select! {_=cancel.cancelled()=>return Err(error("request cancelled")),guard=gate.lock()=>guard};
    let latest = application
        .scheduler
        .credential(&original.id)
        .ok_or(RuntimeError::StaleCredential)?;
    if latest.registration_epoch != original.registration_epoch {
        return Err(RuntimeError::StaleCredential);
    }
    if latest.credential_version != original.credential_version {
        return Ok(if provider == "antigravity" {
            token(&latest)
        } else {
            specialized_token(&latest)
        });
    }
    let refresh = |auth: Arc<CredentialSnapshot>| async move {
        if provider == "meta" {
            let mut temporary = (*auth).clone();
            temporary.proxy_url = Arc::from(match proxy(application, Some(&auth), override_url) {
                ProxyConfig::Explicit(value) => value.to_string(),
                _ => "direct".into(),
            });
            let config = application
                .config
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .value
                .clone();
            let provider = crate::providers::meta::MetaProvider::new(
                application.transport.clone(),
                None,
                Arc::new(config),
                application.catalogs.clone(),
                None,
            );
            if !provider.should_prepare_request_auth(&temporary) {
                return Ok((*auth).clone());
            }
            let mut refreshed = provider
                .prepare_request_auth(Arc::new(temporary), cancel.clone())
                .await
                .map_err(|failure| {
                    application
                        .coordinator
                        .record_renewal_failure(&auth, &failure);
                    error(super::credentials::sanitize_renewal_error(&auth, failure))
                })?;
            refreshed.proxy_url = auth.proxy_url.clone();
            return Ok(refreshed);
        }
        if provider == "xai" {
            let mut temporary = (*auth).clone();
            temporary.proxy_url = Arc::from(match proxy(application, Some(&auth), override_url) {
                ProxyConfig::Explicit(value) => value.to_string(),
                _ => "direct".into(),
            });
            let config = application
                .config
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .value
                .clone();
            let provider = crate::providers::xai::XaiProvider::new(
                application.transport.clone(),
                Arc::new(config),
                application.catalogs.clone(),
                None,
            );
            let mut refreshed = provider
                .refresh(Arc::new(temporary), cancel.clone())
                .await
                .map_err(|failure| {
                    application
                        .coordinator
                        .record_renewal_failure(&auth, &failure);
                    error(super::credentials::sanitize_renewal_error(&auth, failure))
                })?;
            refreshed.proxy_url = auth.proxy_url.clone();
            return Ok(refreshed);
        }
        if meta(&auth, "refresh_token").is_empty() {
            return Err(error("antigravity refresh token missing"));
        }
        let body = {
            let mut form = url::form_urlencoded::Serializer::new(String::new());
            form.append_pair("grant_type", "refresh_token")
                .append_pair("refresh_token", meta(&auth, "refresh_token"));
            form.append_pair(
                "client_id",
                "1071006060591-tmhssin2h21lcre235vtolojh4g403ep.apps.googleusercontent.com",
            )
            .append_pair("client_secret", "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");
            form.finish()
        };
        let endpoint = "https://oauth2.googleapis.com/token";
        let headers = HeaderMap::from_iter([(
            http::header::CONTENT_TYPE,
            HeaderValue::from_static("application/x-www-form-urlencoded"),
        )]);
        let response = send(
            application,
            Some(&auth),
            override_url,
            Method::POST,
            Url::parse(&endpoint).map_err(error)?,
            headers,
            Bytes::from(body),
            cancel,
        )
        .await
        .map_err(error)?;
        if !response.status.is_success() {
            if let Some(code) = super::credentials::terminal_renewal_code(
                &auth.provider,
                response.status.as_u16(),
                &String::from_utf8_lossy(&response.body),
            ) {
                let failure = crate::core::ExecutionError {
                    status: response.status,
                    message: code.into(),
                    body: Bytes::new(),
                    headers: HeaderMap::new(),
                    retry_after: None,
                    request_scoped: false,
                    credential_scoped: true,
                    stream_truncated: false,
                    transient_rate_limit: false,
                    accepted: false,
                    replay: Default::default(),
                    home_request_retry: None,
                    home_scheduler_rejected: false,
                };
                application
                    .coordinator
                    .record_renewal_failure(&auth, &failure);
            }
            return Err(error(format!(
                "{provider} oauth token refresh failed: status {}",
                response.status
            )));
        }
        let grant: Value = serde_json::from_slice(&response.body)?;
        let access = grant["access_token"].as_str().unwrap_or("").trim();
        if access.is_empty() {
            return Err(error(format!(
                "{provider} oauth token refresh returned empty access_token"
            )));
        }
        let mut next = (*auth).clone();
        let now = chrono::Utc::now();
        next.metadata.insert("type".into(), json!(provider));
        next.metadata.insert("access_token".into(), json!(access));
        for key in ["refresh_token", "id_token", "token_type"] {
            if let Some(value) = grant[key]
                .as_str()
                .map(str::trim)
                .filter(|value| !value.is_empty())
            {
                next.metadata.insert(key.into(), json!(value));
            }
        }
        if let Some(seconds) = grant["expires_in"].as_i64().filter(|seconds| *seconds > 0) {
            let expiry = chrono::Duration::try_seconds(seconds)
                .and_then(|duration| now.checked_add_signed(duration))
                .ok_or_else(|| error("token expiry overflow"))?;
            next.metadata.insert("expires_in".into(), json!(seconds));
            next.metadata.insert(
                "expired".into(),
                json!(expiry.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)),
            );
            if provider == "antigravity" {
                next.metadata
                    .insert("timestamp".into(), json!(now.timestamp_millis()));
            }
        }
        Ok(next)
    };
    let refreshed = if !latest.file_name.is_empty() {
        application
            .credentials
            .as_ref()
            .ok_or_else(|| error("credential persistence unavailable"))?
            .refresh_candidate(latest.clone(), refresh)
            .await?
    } else {
        Arc::new(refresh(latest.clone()).await?)
    };
    let mut refreshed = (*refreshed).clone();
    let outcome = refreshed.refresh_outcome.take();
    let current = application
        .scheduler
        .credential(&latest.id)
        .ok_or(RuntimeError::StaleCredential)?;
    let mut rebased =
        rebase_refresh(&latest, &refreshed, &current).ok_or(RuntimeError::StaleCredential)?;
    super::credentials::apply_refresh_lifecycle(&current, &mut rebased, outcome);
    let refreshed = application
        .scheduler
        .adopt_refresh(&current, Arc::new(rebased))
        .map_err(error)?;
    Ok(if refreshed.provider.eq_ignore_ascii_case("antigravity") {
        token(&refreshed)
    } else {
        specialized_token(&refreshed)
    })
}
