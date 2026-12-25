use super::*;
use crate::transport::WebSocketUpgrade;
use http::{HeaderValue, Method};

impl CodexProvider {
    pub(crate) fn prepare_realtime(
        &self,
        request: &ExecutionRequest,
        credential: &CredentialSnapshot,
        websocket: bool,
        call_id: Option<&str>,
        hangup: bool,
    ) -> Result<PreparedExecution, ExecutionError> {
        let custom = credential
            .attributes
            .get("base_url")
            .filter(|url| !url.is_empty());
        let base = custom
            .map(String::as_str)
            .unwrap_or(if websocket || hangup {
                "https://api.openai.com/v1"
            } else {
                "https://chatgpt.com/backend-api/codex"
            });
        let suffix = match (call_id, hangup, websocket) {
            (Some(id), true, _) => format!("/realtime/calls/{id}/hangup"),
            (Some(id), false, true) if request.path.as_ref() == "/v1/realtime" => {
                format!("/realtime?intent=quicksilver&call_id={id}")
            }
            (Some(id), false, true) if request.path.starts_with("/v1/live/") => {
                format!("/live/{id}")
            }
            (Some(id), false, _) => format!("/realtime/calls/{id}"),
            (None, _, true) => "/realtime".into(),
            _ => "/realtime/calls?intent=quicksilver&architecture=avas".into(),
        };
        let mut url =
            url::Url::parse(&format!("{}{suffix}", base.trim_end_matches('/'))).map_err(|_| {
                request_error(StatusCode::BAD_REQUEST, "invalid Codex realtime base URL")
            })?;
        if websocket && call_id.is_none() {
            let model = request
                .metadata
                .get("realtime_requested_model")
                .and_then(Value::as_str)
                .unwrap_or(&request.model);
            url.query_pairs_mut().append_pair("model", model);
        }
        if websocket {
            let scheme = if matches!(url.scheme(), "https" | "wss") {
                "wss"
            } else {
                "ws"
            };
            url.set_scheme(scheme)
                .map_err(|_| request_error(StatusCode::BAD_REQUEST, "invalid realtime scheme"))?;
        }
        let mut headers = HeaderMap::new();
        for name in [
            "openai-alpha",
            "x-session-id",
            "session-id",
            "thread-id",
            "originator",
            "openai-safety-identifier",
            "openai-organization",
            "openai-project",
            "x-oai-attestation",
            "content-type",
            "sec-websocket-protocol",
        ] {
            for value in request.headers.get_all(name) {
                headers.append(name, value.clone());
            }
        }
        if websocket && call_id.is_none() {
            headers.remove("openai-alpha");
            if !headers.contains_key("originator") {
                headers.insert("originator", HeaderValue::from_static("Codex Desktop"));
            }
        }
        if let Some(account) = credential
            .metadata
            .get("account_id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        {
            headers.insert(
                "chatgpt-account-id",
                HeaderValue::from_str(account).map_err(|_| {
                    request_error(StatusCode::BAD_REQUEST, "invalid account header")
                })?,
            );
        }
        // Live uses the original OAuth token, including for SIWC accounts.
        auth::authorize(&mut headers, auth::active_token(credential, false))?;
        auth::custom_headers(&mut headers, credential, Some(&request.headers))?;
        headers.remove(http::header::CONTENT_ENCODING);
        let tier = serde_json::from_slice::<Value>(&request.payload)
            .ok()
            .and_then(|value| {
                value
                    .get("service_tier")
                    .or_else(|| value.pointer("/response/service_tier"))
                    .and_then(Value::as_str)
                    .map(Arc::from)
            })
            .unwrap_or_else(|| Arc::from(""));
        Ok(PreparedExecution {
            request: PreparedRequest {
                method: if websocket { Method::GET } else { Method::POST },
                url,
                headers,
                body: if websocket {
                    Bytes::new()
                } else {
                    request.payload.clone()
                },
                proxy_override: request.proxy_override.clone(),
            },
            upstream_model: request.model.clone(),
            service_tier: tier,
            operation: Arc::from("realtime"),
            source_format: request.source_format.clone(),
            target_format: Arc::from("codex"),
            stream: true,
            original_payload: request.original_payload.clone(),
            translated_payload: request.payload.clone(),
            observation: None,
            state: None,
            metadata: request.metadata.clone(),
        })
    }

    pub(crate) async fn realtime_socket(
        &self,
        prepared: &PreparedExecution,
        credential: &CredentialSnapshot,
        cancel: CancellationToken,
    ) -> Result<WebSocketUpgrade, ExecutionError> {
        let request = crate::transport::request_from_prepared(
            &prepared.request,
            TransportProfile::Standard,
            proxy(&prepared.request, credential, &self.config),
            ConnectionPool::Disabled,
            vec![],
        );
        self.transport
            .websocket(request, cancel)
            .await
            .map_err(transport_error)
    }

    pub(crate) async fn realtime_http(
        &self,
        prepared: &PreparedExecution,
        credential: &CredentialSnapshot,
        cancel: CancellationToken,
    ) -> Result<ExecutionResponse, ExecutionError> {
        let request = crate::transport::request_from_prepared(
            &prepared.request,
            TransportProfile::Standard,
            proxy(&prepared.request, credential, &self.config),
            ConnectionPool::Disabled,
            vec![],
        );
        let response = tokio::select! { biased; _ = cancel.cancelled() => return Err(cancelled()), result = self.transport.send(request) => result.map_err(transport_error)? };
        Ok(ExecutionResponse {
            status: response.status,
            headers: response.headers,
            body: streaming::cancel_body(response.body, cancel),
            incomplete: false,
            metadata: BTreeMap::new(),
        })
    }

    pub(crate) async fn realtime_media(
        &self,
        credential: &CredentialSnapshot,
        config: crate::runtime::realtime::media::MediaConfig,
    ) -> crate::runtime::Result<Arc<crate::runtime::realtime::media::MediaSession>> {
        let request = PreparedRequest {
            method: Method::POST,
            url: url::Url::parse("https://chatgpt.com").unwrap(),
            headers: HeaderMap::new(),
            body: Bytes::new(),
            proxy_override: None,
        };
        crate::runtime::realtime::media::MediaSession::new_with_proxy(
            config,
            self.transport.clone(),
            proxy(&request, credential, &self.config),
        )
        .await
    }
}
