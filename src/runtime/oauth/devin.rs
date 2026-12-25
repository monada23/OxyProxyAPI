use super::OAuthManager;
use crate::{
    providers::devin::{STATUS_PATH, build_status_request, parse_status_response},
    runtime::{Result, RuntimeError},
    transport::{ConnectionPool, ProxyConfig, TransportProfile, TransportRequest},
};
use bytes::Bytes;
use chrono::Utc;
use http::{HeaderMap, HeaderValue, Method};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

impl OAuthManager {
    // Shared by CLI manual-token login and CLI/management authorization-code exchange.
    pub(crate) async fn devin_credential(
        &self,
        raw: &str,
        proxy: ProxyConfig,
        cancel: &CancellationToken,
    ) -> Result<Value> {
        let raw = raw.trim();
        if raw.is_empty() {
            return Err(RuntimeError::Invalid(
                "Devin session token is required".into(),
            ));
        }
        let token = if raw.starts_with("eyJ") {
            format!("devin-session-token${raw}")
        } else {
            raw.to_owned()
        };
        let mut value = json!({
            "type": "devin", "api_key": token, "session_token": token,
            "raw_token": raw, "auth_kind": "oauth",
            "base_url": "https://server.codeium.com", "last_refresh": Utc::now().to_rfc3339(),
            "user_name": "", "user_id": "", "org_id": ""
        });
        let mut headers = HeaderMap::new();
        if let Ok(authorization) = HeaderValue::from_str(&format!("Bearer {token}")) {
            headers.insert(http::header::AUTHORIZATION, authorization);
            if let Ok((status, profile)) = self
                .device_http(
                    Method::GET,
                    "https://api.devin.ai/v3/self",
                    headers,
                    None,
                    proxy.clone(),
                    cancel,
                )
                .await
            {
                if status == http::StatusCode::OK {
                    for name in ["user_name", "user_id", "org_id"] {
                        if let Some(text) = profile[name].as_str().filter(|text| !text.is_empty()) {
                            value[name] = json!(text);
                        }
                    }
                }
            }
        }
        let status = self.devin_login_status(&token, proxy, cancel).await;
        let mut signals = serde_json::Map::new();
        if let Ok(status) = status {
            for name in ["user_name", "user_id", "org_id", "email", "plan"] {
                if value[name].as_str().is_none_or(str::is_empty) {
                    if let Some(text) = status[name].as_str().filter(|text| !text.is_empty()) {
                        value[name] = json!(text);
                    }
                }
            }
            if let Some(plan) = value["plan"].as_str() {
                signals.insert("plan".into(), json!(plan));
            }
            for name in [
                "daily_quota_remaining_percent",
                "weekly_quota_remaining_percent",
            ] {
                signals.insert(
                    name.into(),
                    json!(format!("{}%", status[name].as_i64().unwrap_or(0))),
                );
            }
            for name in [
                "daily_quota_reset_at",
                "weekly_quota_reset_at",
                "plan_start",
                "plan_end",
            ] {
                if let Some(time) = status[name].as_str() {
                    signals.insert(name.into(), json!(time));
                }
            }
        }
        if cancel.is_cancelled() {
            return Err(RuntimeError::Invalid("OAuth flow cancelled".into()));
        }
        let identifier = value["user_name"]
            .as_str()
            .filter(|name| !name.is_empty())
            .or_else(|| value["user_id"].as_str().filter(|id| !id.is_empty()))
            .map(str::to_owned)
            .unwrap_or_else(|| {
                format!(
                    "user-{}",
                    &format!("{:x}", Sha256::digest(token.as_bytes()))[..16]
                )
            });
        value["label"] = json!(if let Some(email) = value["email"].as_str() {
            format!("Devin ({identifier} - {email})")
        } else {
            format!("Devin ({identifier})")
        });
        value["quota_signals"] = Value::Object(signals);
        value["quota_observed_at"] = json!(Utc::now().to_rfc3339());
        Ok(value)
    }

    async fn devin_login_status(
        &self,
        token: &str,
        proxy: ProxyConfig,
        cancel: &CancellationToken,
    ) -> Result<Value> {
        let mut headers = HeaderMap::new();
        headers.insert(
            http::header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Basic {token}-{token}"))
                .map_err(|_| RuntimeError::Invalid("invalid Devin token".into()))?,
        );
        headers.insert("connect-protocol-version", HeaderValue::from_static("1"));
        headers.insert(
            http::header::CONTENT_TYPE,
            HeaderValue::from_static("application/proto"),
        );
        headers.insert(http::header::ACCEPT, HeaderValue::from_static("*/*"));
        headers.insert(http::header::USER_AGENT, HeaderValue::from_static(""));
        let request = TransportRequest {
            method: Method::POST,
            uri: format!("https://server.codeium.com{STATUS_PATH}")
                .parse()
                .expect("static Devin status URL"),
            headers,
            body: Bytes::from(build_status_request(token, "")),
            ordered_headers: Vec::new(),
            profile: TransportProfile::Standard,
            proxy,
            tls: None,
            pool: ConnectionPool::Disabled,
            timeout: Some(Duration::from_secs(30)),
        };
        let operation = async {
            let response = self
                .transport
                .send(request)
                .await
                .map_err(|_| RuntimeError::Storage("Devin status transport failed".into()))?;
            if response.status != http::StatusCode::OK {
                return Err(RuntimeError::Storage("Devin status lookup failed".into()));
            }
            let bytes = axum::body::to_bytes(response.body, 4 * 1024 * 1024)
                .await
                .map_err(|_| RuntimeError::Storage("Devin status response truncated".into()))?;
            parse_status_response(&bytes).map_err(RuntimeError::Invalid)
        };
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(RuntimeError::Invalid("OAuth flow cancelled".into())),
            result = operation => result,
        }
    }
}
