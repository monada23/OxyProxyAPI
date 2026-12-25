use super::*;
use serde_json::{Value, json};

impl ManagementClient {
    pub async fn json_resource(
        &self,
        method: Method,
        v8: &str,
        v0: &str,
        body: Option<Value>,
    ) -> Result<Value> {
        let bytes = body
            .map(|value| serde_json::to_vec(&value))
            .transpose()?
            .map(Bytes::from)
            .unwrap_or_default();
        let (_, bytes) = self
            .resource(method, v8, v0, bytes, HeaderMap::new())
            .await?;
        if bytes.is_empty() {
            Ok(Value::Null)
        } else {
            Ok(serde_json::from_slice(&bytes)?)
        }
    }
    pub async fn config_document(&self) -> Result<Value> {
        self.json_resource(
            Method::GET,
            "/v8/management/config",
            "/v0/management/config",
            None,
        )
        .await
    }
    pub async fn set_config_field(&self, path: &str, value: Value) -> Result<()> {
        let modern = self.supports_v8().await?;
        let route = if modern {
            format!("/v8/management/config/{}", config_path(path))
        } else {
            format!("/v0/management/{path}")
        };
        let body = if modern {
            value.clone()
        } else {
            json!({"value": value.clone()})
        };
        let (mut status, _, mut bytes) = self
            .request(
                Method::PUT,
                &route,
                Bytes::from(serde_json::to_vec(&body)?),
                HeaderMap::new(),
            )
            .await?;
        if modern
            && matches!(
                status,
                StatusCode::NOT_FOUND
                    | StatusCode::METHOD_NOT_ALLOWED
                    | StatusCode::NOT_IMPLEMENTED
            )
        {
            (status, _, bytes) = self
                .request(
                    Method::PUT,
                    &format!("/v0/management/{path}"),
                    Bytes::from(serde_json::to_vec(&json!({"value":value}))?),
                    HeaderMap::new(),
                )
                .await?;
        }
        if !status.is_success() {
            return Err(RuntimeError::Storage(format!(
                "{status}: {}",
                String::from_utf8_lossy(&bytes)
            )));
        }
        Ok(())
    }
    pub async fn mutate_key(
        &self,
        index: Option<usize>,
        expected: Option<&str>,
        value: Option<&str>,
    ) -> Result<()> {
        let (status, root_headers, bytes) = self
            .request(
                Method::GET,
                "/v8/management/config",
                Bytes::new(),
                HeaderMap::new(),
            )
            .await?;
        if matches!(
            status,
            StatusCode::NOT_FOUND | StatusCode::METHOD_NOT_ALLOWED | StatusCode::NOT_IMPLEMENTED
        ) {
            let (method, path, body) = match (index, value) {
                (None, Some(value)) => (
                    Method::PATCH,
                    "/v0/management/api-keys".to_owned(),
                    Some(json!({"old":null,"new":value})),
                ),
                (Some(index), Some(value)) => (
                    Method::PATCH,
                    "/v0/management/api-keys".to_owned(),
                    Some(json!({"index":index,"value":value})),
                ),
                (Some(index), None) => (
                    Method::DELETE,
                    format!("/v0/management/api-keys?index={index}"),
                    None,
                ),
                _ => return Err(RuntimeError::Invalid("key value required".into())),
            };
            self.json_resource(method, &path, &path, body).await?;
            return Ok(());
        }
        if !status.is_success() {
            return Err(RuntimeError::Storage(format!(
                "{status}: {}",
                String::from_utf8_lossy(&bytes)
            )));
        }
        let doc: Value = serde_json::from_slice(&bytes)?;
        let mut keys: Vec<String> = match doc.pointer("/access/api-keys") {
            None | Some(Value::Null) => Vec::new(),
            Some(keys) => serde_json::from_value(keys.clone())?,
        };
        if let Some(index) = index {
            let key = keys
                .get(index)
                .ok_or_else(|| RuntimeError::Invalid("key index out of range; refresh".into()))?;
            if expected.is_some_and(|expected| key != expected) {
                return Err(RuntimeError::Invalid(
                    "api-keys changed since selection; refresh".into(),
                ));
            }
            if let Some(value) = value {
                keys[index] = value.into();
            } else {
                keys.remove(index);
            }
        } else if let Some(value) = value {
            keys.push(value.into());
        }
        let etag = root_headers.get(http::header::ETAG).ok_or_else(|| {
            RuntimeError::Storage("cannot modify api-keys without config ETag".into())
        })?;
        let mut headers = HeaderMap::new();
        headers.insert(http::header::IF_MATCH, etag.clone());
        let (status, _, bytes) = self
            .request(
                Method::PUT,
                "/v8/management/config/access/api-keys",
                Bytes::from(serde_json::to_vec(&keys)?),
                headers,
            )
            .await?;
        if matches!(
            status,
            StatusCode::METHOD_NOT_ALLOWED | StatusCode::NOT_IMPLEMENTED
        ) {
            return self.mutate_key_v0(index, value).await;
        }
        if !status.is_success() {
            return Err(RuntimeError::Storage(format!(
                "{status}: {}",
                String::from_utf8_lossy(&bytes)
            )));
        }
        Ok(())
    }
    async fn mutate_key_v0(&self, index: Option<usize>, value: Option<&str>) -> Result<()> {
        let (method, path, body) = match (index, value) {
            (None, Some(value)) => (
                Method::PATCH,
                "/v0/management/api-keys".to_owned(),
                Some(json!({"old":null,"new":value})),
            ),
            (Some(index), Some(value)) => (
                Method::PATCH,
                "/v0/management/api-keys".to_owned(),
                Some(json!({"index":index,"value":value})),
            ),
            (Some(index), None) => (
                Method::DELETE,
                format!("/v0/management/api-keys?index={index}"),
                None,
            ),
            _ => return Err(RuntimeError::Invalid("key value required".into())),
        };
        let bytes = body
            .map(|value| serde_json::to_vec(&value))
            .transpose()?
            .map(Bytes::from)
            .unwrap_or_default();
        let (status, _, bytes) = self.request(method, &path, bytes, HeaderMap::new()).await?;
        if !status.is_success() {
            return Err(RuntimeError::Storage(format!(
                "{status}: {}",
                String::from_utf8_lossy(&bytes)
            )));
        }
        Ok(())
    }
    pub async fn credential_fields(&self, name: &str, key: &str, value: Value) -> Result<()> {
        let mut body = json!({"name":name});
        body[key] = value;
        self.json_resource(
            Method::PATCH,
            "/v8/management/credentials/fields",
            "/v0/management/auth-files/fields",
            Some(body),
        )
        .await?;
        Ok(())
    }
}

pub(super) fn config_path(path: &str) -> &str {
    match path {
        "port" => "server/port",
        "host" => "server/host",
        "debug" => "observability/logs/debug",
        "logging-to-file" => "observability/logs/logging-to-file",
        "logs-max-total-size-mb" => "observability/logs/logs-max-total-size-mb",
        "error-logs-max-files" => "observability/logs/error-logs-max-files",
        "request-log" => "observability/logs/request-log",
        "usage-statistics-enabled" => "observability/usage/usage-statistics-enabled",
        "proxy-url" => "requests/proxy-url",
        "request-retry" => "routing/retry/request-retry",
        "max-retry-interval" => "routing/retry/max-retry-interval",
        "force-model-prefix" => "routing/force-model-prefix",
        "ws-auth" => "oauth/providers/aistudio/ws-auth",
        _ => path,
    }
}

pub(super) fn config_value(doc: &Value, path: &str, modern: bool) -> Value {
    let path = if modern { config_path(path) } else { path };
    doc.pointer(&format!("/{path}"))
        .cloned()
        .filter(|v| !v.is_null())
        .unwrap_or_else(|| match path {
            "oauth/providers/aistudio/ws-auth" | "ws-auth" => json!(true),
            "observability/logs/error-logs-max-files" | "error-logs-max-files" => json!(10),
            _ => Value::Null,
        })
}

pub(super) fn flatten_provider_keys(provider: &str, value: &Value) -> Vec<Value> {
    let Some(groups) = value.as_array() else {
        return Vec::new();
    };
    if provider == "openai-compatibility" {
        return groups.iter().filter(|v| v.is_object()).cloned().collect();
    }
    let mut out = Vec::new();
    for group in groups {
        if let Some(keys) = group.get("keys").and_then(Value::as_array) {
            for key in keys {
                if !key.is_object() {
                    continue;
                }
                let mut key = key.clone();
                for field in ["prefix", "base-url", "proxy-url"] {
                    if key.get(field).is_none_or(Value::is_null) {
                        if let Some(value) = group.get(field).filter(|v| !v.is_null()) {
                            key[field] = value.clone();
                        }
                    }
                }
                out.push(key);
            }
        } else if let Some(key) = group
            .get("api-key")
            .and_then(Value::as_str)
            .filter(|key| !key.is_empty())
        {
            out.push(json!({"api-key":key}));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn provider_display_preserves_null_inheritance_and_explicit_empty_groups() {
        let keys = flatten_provider_keys(
            "codex",
            &json!([
                {"prefix":"group","base-url":"https://group","proxy-url":"socks5h://group","keys":[{"api-key":"k","prefix":null,"base-url":"","proxy-url":null}]},
                {"api-key":"legacy","ignored":"field"},
                {"keys":[],"api-key":"must-not-be-used"}
            ]),
        );
        assert_eq!(keys,json!([{"api-key":"k","prefix":"group","base-url":"","proxy-url":"socks5h://group"},{"api-key":"legacy"}]).as_array().unwrap().clone());
        assert_eq!(config_value(&json!({}), "ws-auth", true), json!(true));
        assert_eq!(
            config_value(&json!({}), "error-logs-max-files", true),
            json!(10)
        );
    }
    #[tokio::test]
    async fn resource_retries_unsupported_v8_operation_on_v0_only() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorded = seen.clone();
        let app = axum::Router::new().fallback(move |request: axum::extract::Request| {
            let recorded = recorded.clone();
            async move {
                let path = request.uri().path().to_owned();
                recorded.lock().unwrap().push(path.clone());
                if path == "/v8/management/config" {
                    (StatusCode::OK, "{}")
                } else if path == "/v8/management/credentials" {
                    (StatusCode::NOT_IMPLEMENTED, "unsupported")
                } else {
                    (StatusCode::OK, r#"{"files":[]}"#)
                }
            }
        });
        let stop = CancellationToken::new();
        let stopped = stop.clone();
        let peer = tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(stopped.cancelled_owned())
                .await
                .unwrap();
        });
        let client = ManagementClient::new(
            format!("http://{address}"),
            String::new(),
            Arc::new(Transport::new(Default::default()).unwrap()),
        );
        assert_eq!(
            client
                .json_resource(
                    Method::GET,
                    "/v8/management/credentials",
                    "/v0/management/auth-files",
                    None
                )
                .await
                .unwrap(),
            json!({"files":[]})
        );
        assert_eq!(
            *seen.lock().unwrap(),
            [
                "/v8/management/config",
                "/v8/management/credentials",
                "/v0/management/auth-files"
            ]
        );
        stop.cancel();
        peer.await.unwrap();
    }
    #[tokio::test]
    async fn key_mutation_uses_root_snapshot_etag_and_refuses_shifted_selection() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorded = seen.clone();
        let app = axum::Router::new().fallback(move |request: axum::extract::Request| {
            let recorded = recorded.clone();
            async move {
                let method = request.method().clone();
                let path = request.uri().path().to_owned();
                let headers = request.headers().clone();
                let bytes = axum::body::to_bytes(request.into_body(), 4096)
                    .await
                    .unwrap();
                recorded
                    .lock()
                    .unwrap()
                    .push((method.clone(), path.clone(), headers, bytes));
                let mut response = axum::response::Response::new(axum::body::Body::from(
                    if method == Method::GET {
                        r#"{"access":{"api-keys":["old","other"]}}"#
                    } else {
                        "{}"
                    },
                ));
                response.headers_mut().insert(
                    http::header::ETAG,
                    HeaderValue::from_static("\"version-1\""),
                );
                response
            }
        });
        let stop = CancellationToken::new();
        let stopped = stop.clone();
        let peer = tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(stopped.cancelled_owned())
                .await
                .unwrap();
        });
        let client = ManagementClient::new(
            format!("http://{address}"),
            "fixture".into(),
            Arc::new(Transport::new(Default::default()).unwrap()),
        );
        assert!(
            client
                .mutate_key(Some(0), Some("shifted"), Some("new"))
                .await
                .is_err()
        );
        client
            .mutate_key(Some(0), Some("old"), Some("new"))
            .await
            .unwrap();
        {
            let requests = seen.lock().unwrap();
            assert_eq!(requests.len(), 3);
            assert_eq!(requests[2].0, Method::PUT);
            assert_eq!(requests[2].1, "/v8/management/config/access/api-keys");
            assert_eq!(requests[2].2[http::header::IF_MATCH], "\"version-1\"");
            assert_eq!(
                serde_json::from_slice::<Value>(&requests[2].3).unwrap(),
                json!(["new", "other"])
            );
        }
        stop.cancel();
        peer.await.unwrap();
    }
}
