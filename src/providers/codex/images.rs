use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use futures_util::stream;
use http::{HeaderValue, header};
use serde_json::json;

pub(super) async fn prepare(
    provider: &CodexProvider,
    mut request: ExecutionRequest,
    credential: Arc<CredentialSnapshot>,
    context: Arc<RequestContext>,
    cancel: CancellationToken,
) -> Result<PreparedExecution, ExecutionError> {
    request.payload = crate::providers::openai::compaction::expand(&request.payload, true)?;
    if !request.original_payload.is_empty() {
        request.original_payload =
            crate::providers::openai::compaction::expand(&request.original_payload, true)?;
    }
    // Images always use the original Codex credential, even for SIWC-enabled accounts.
    let token = auth::active_token(&credential, false);
    if auth::use_siwc(&credential) && token.is_empty() {
        return Err(request_error(
            StatusCode::UNAUTHORIZED,
            "codex executor: original OAuth access_token is required for Codex client requests",
        ));
    }
    let endpoint = if request.path.ends_with("/images/edits") {
        "/images/edits"
    } else {
        "/images/generations"
    };
    let base = auth::base_url(&credential, false);
    if endpoint == "/images/edits" && serde_json::from_slice::<Value>(&request.payload).is_err() {
        let ct = request
            .headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        let boundary = multer::parse_boundary(ct)
            .map_err(|e| request_error(StatusCode::BAD_REQUEST, e.to_string()))?;
        let bytes = request.payload.clone();
        let input = stream::once(async move { Ok::<_, std::io::Error>(bytes) });
        let mut multipart = multer::Multipart::new(input, boundary);
        let mut body = json!({});
        let mut images = Vec::new();
        let mut bracket_images = Vec::new();
        while let Some(field) = multipart
            .next_field()
            .await
            .map_err(|e| request_error(StatusCode::BAD_REQUEST, e.to_string()))?
        {
            if cancel.is_cancelled() {
                return Err(cancelled());
            }
            let name = field.name().unwrap_or("").to_owned();
            let file = field.file_name().is_some();
            let mime = field
                .content_type()
                .map(ToString::to_string)
                .unwrap_or_else(|| "application/octet-stream".into());
            let bytes = field
                .bytes()
                .await
                .map_err(|e| request_error(StatusCode::BAD_REQUEST, e.to_string()))?;
            if file {
                let data = format!("data:{mime};base64,{}", STANDARD.encode(&bytes));
                match name.as_str() {
                    "image" => images.push(json!({"image_url":data})),
                    "image[]" => bracket_images.push(json!({"image_url":data})),
                    "mask" => body["mask"] = json!({"image_url":data}),
                    _ => {}
                }
            } else if !matches!(name.as_str(), "model" | "stream" | "") {
                let text = String::from_utf8_lossy(&bytes).trim().to_owned();
                let value =
                    if matches!(name.as_str(), "n" | "output_compression" | "partial_images") {
                        text.parse::<i64>()
                            .map_or_else(|_| json!(text), |n| json!(n))
                    } else {
                        json!(text)
                    };
                let path = match name.as_str() {
                    "mask[file_id]" => "/mask/file_id".to_owned(),
                    "mask[image_url]" => "/mask/image_url".to_owned(),
                    _ => format!("/{name}"),
                };
                if path.starts_with("/mask/") {
                    if !body["mask"].is_object() {
                        body["mask"] = json!({});
                    }
                    body["mask"][path.rsplit('/').next().unwrap()] = value;
                } else if let Some(existing) = body.get_mut(&name) {
                    if let Some(array) = existing.as_array_mut() {
                        array.push(value);
                    } else {
                        *existing = json!([existing.clone(), value]);
                    }
                } else {
                    body[&name] = value;
                }
            }
        }
        let files = if bracket_images.is_empty() {
            images
        } else {
            bracket_images
        };
        if !files.is_empty() {
            if !body["images"].is_array() {
                body["images"] = json!([]);
            }
            body["images"].as_array_mut().unwrap().extend(files);
        }
        request.payload = Bytes::from(body.to_string());
    }
    // Direct image calls never inherit the downstream User-Agent.
    let mut prepared = crate::providers::openai::media::prepare(
        request.clone(),
        credential.clone(),
        context.clone(),
        &format!("{}{endpoint}", base.trim_end_matches('/')),
        token,
        &cancel,
    )
    .await?;
    crate::providers::openai::media::apply_payload(
        &mut prepared,
        &provider.config,
        &provider.catalogs,
        &credential,
        &context,
        &request.source_format,
        &request.path,
        &request.headers,
        &cancel,
    )
    .await?;
    let headers = &mut prepared.request.headers;
    headers.insert(
        header::USER_AGENT,
        HeaderValue::from_static(CODEX_USER_AGENT),
    );
    headers.insert(header::CONNECTION, HeaderValue::from_static("Keep-Alive"));
    headers.insert(
        header::ACCEPT_ENCODING,
        HeaderValue::from_static("gzip, deflate, br, zstd"),
    );
    headers.insert(
        header::ACCEPT,
        HeaderValue::from_static(if request.stream {
            "text/event-stream"
        } else {
            "application/json"
        }),
    );
    if !auth::is_api_key(&credential) {
        headers.insert("originator", HeaderValue::from_static("codex-tui"));
        if let Some(account) = credential
            .metadata
            .get("account_id")
            .and_then(Value::as_str)
        {
            headers.insert(
                "chatgpt-account-id",
                HeaderValue::from_str(account)
                    .map_err(|e| request_error(StatusCode::BAD_REQUEST, e.to_string()))?,
            );
        }
        headers.insert(
            "x-codex-routing-hint",
            HeaderValue::from_str(&format!("model={}", prepared.upstream_model))
                .map_err(|e| request_error(StatusCode::BAD_REQUEST, e.to_string()))?,
        );
    }
    auth::custom_headers(headers, &credential, Some(&request.headers))?;
    prepared.state = Some(crate::providers::PreparedState::Codex(Arc::new(
        PreparedState {
            http_request: prepared.request.clone(),
            http_uncompressed_request: None,
            websocket_request: None,
            http_payload: prepared.translated_payload.clone(),
            session_runtime: None,
            context: context.clone(),
            instruction_turn: Default::default(),
            reasoning_scope: None,
            model_level_cooling: false,
            bootstrap_buffering: false,
            bootstrap_timeout: Duration::ZERO,
            visible_commentary: false,
            compaction: false,
            compaction_stream: false,
        },
    )));
    Ok(prepared)
}

pub(super) async fn response(
    prepared: PreparedExecution,
    response: crate::transport::TransportResponse,
    cancel: CancellationToken,
    capture: Option<crate::logging::AttemptCapture>,
    context: Arc<RequestContext>,
) -> Result<ExecutionResponse, ExecutionError> {
    if let Some(observer) = &prepared.observation {
        observer.mark_accepted();
    }
    if prepared.stream {
        let seed = Arc::new(crate::providers::openai::PreparedState {
            native_format: "openai".into(),
            response_format: prepared.source_format.clone(),
            model: prepared.upstream_model.clone(),
            context,
            media: true,
            local_count: false,
            compaction: false,
            kimi_replay: None,
            delegated_claude: None,
        });
        return crate::providers::openai::streaming::response(
            prepared, seed, response, cancel, capture,
        );
    }
    let bytes = collect(response.body, &cancel).await?;
    if let Some(capture) = capture {
        let _ = capture.append_response_chunk(&bytes);
    }
    if let Some(observer) = &prepared.observation {
        if let Ok(value) = serde_json::from_slice(&bytes) {
            let request =
                serde_json::from_slice(&prepared.translated_payload).unwrap_or(Value::Null);
            if let Some(detail) = crate::usage::parse_openai_image(&value, &request) {
                observer.replace_primary_detail(detail);
            }
        }
        observer.mark_terminal();
    }
    Ok(ExecutionResponse {
        status: response.status,
        headers: response.headers,
        body: Body::from(bytes),
        incomplete: false,
        metadata: BTreeMap::new(),
    })
}
