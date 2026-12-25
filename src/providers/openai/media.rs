use super::*;
use futures_util::stream;
#[derive(Debug)]
struct Part {
    headers: HeaderMap,
    name: String,
    filename: Option<String>,
    bytes: Bytes,
}
async fn parts(
    body: Bytes,
    content_type: &str,
    cancel: &CancellationToken,
) -> Result<Vec<Part>, ExecutionError> {
    let boundary = multer::parse_boundary(content_type)
        .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?;
    let input = stream::once(async move { Ok::<Bytes, std::io::Error>(body) });
    let mut multipart = multer::Multipart::new(input, boundary);
    let mut parts = Vec::new();
    loop {
        let field = tokio::select! {_ = cancel.cancelled()=>return Err(failure(StatusCode::REQUEST_TIMEOUT,"request cancelled")),field=multipart.next_field()=>field.map_err(|e|failure(StatusCode::BAD_REQUEST,format!("read multipart form failed: {e}")))?};
        let Some(field) = field else {
            break;
        };
        let headers = field.headers().clone();
        let name = field.name().unwrap_or("").to_owned();
        let filename = field.file_name().map(str::to_owned);
        let bytes = tokio::select! {_ = cancel.cancelled()=>return Err(failure(StatusCode::REQUEST_TIMEOUT,"request cancelled")),bytes=field.bytes()=>bytes.map_err(|e|failure(StatusCode::BAD_REQUEST,e.to_string()))?};
        parts.push(Part {
            headers,
            name,
            filename,
            bytes,
        });
    }
    Ok(parts)
}
fn serialize_parts(parts: Vec<Part>) -> Result<(Bytes, String), ExecutionError> {
    let boundary = format!("oxy{}", uuid::Uuid::new_v4().simple());
    let size = parts.iter().map(|p| p.bytes.len()).sum::<usize>();
    let mut out = Vec::with_capacity(size + parts.len() * 160);
    for part in parts {
        out.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
        let mut headers = part.headers;
        let name = part.name.replace('\\', "\\\\").replace('"', "\\\"");
        let disposition = if let Some(filename) = &part.filename {
            let filename = filename.replace('\\', "\\\\").replace('"', "\\\"");
            format!("form-data; name=\"{name}\"; filename=\"{filename}\"")
        } else {
            format!("form-data; name=\"{name}\"")
        };
        insert_header(&mut headers, header::CONTENT_DISPOSITION, &disposition)?;
        if part.filename.is_some() && !headers.contains_key(header::CONTENT_TYPE) {
            headers.insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/octet-stream"),
            );
        }
        for (name, value) in headers.iter() {
            let name = if name == header::CONTENT_DISPOSITION {
                "Content-Disposition"
            } else if name == header::CONTENT_TYPE {
                "Content-Type"
            } else {
                name.as_str()
            };
            out.extend_from_slice(name.as_bytes());
            out.extend_from_slice(b": ");
            out.extend_from_slice(value.as_bytes());
            out.extend_from_slice(b"\r\n");
        }
        out.extend_from_slice(b"\r\n");
        out.extend_from_slice(&part.bytes);
        out.extend_from_slice(b"\r\n");
    }
    out.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());
    Ok((
        Bytes::from(out),
        format!("multipart/form-data; boundary={boundary}"),
    ))
}
pub(crate) async fn prepare(
    request: ExecutionRequest,
    credential: Arc<CredentialSnapshot>,
    context: Arc<RequestContext>,
    endpoint: &str,
    bearer: &str,
    cancel: &CancellationToken,
) -> Result<PreparedExecution, ExecutionError> {
    let model = thinking::parse_suffix(&request.model).model.to_owned();
    let content_type = request
        .headers
        .get(header::CONTENT_TYPE)
        .and_then(|h| h.to_str().ok())
        .unwrap_or("application/json");
    let (mut body, mut content_type) = (request.payload.clone(), content_type.to_owned());
    if let Ok(mut value) = serde_json::from_slice::<Value>(&body) {
        if let Some(object) = value.as_object_mut() {
            object.insert("model".into(), json!(model));
            if request.stream {
                object.insert("stream".into(), json!(true));
            } else {
                object.remove("stream");
            }
            body = Bytes::from(value.to_string());
            content_type = "application/json".into();
        }
    } else if content_type.to_ascii_lowercase().starts_with("multipart/") {
        let mut parsed = parts(body, &content_type, cancel).await?;
        parsed.retain(|p| p.filename.is_some() || !matches!(p.name.as_str(), "model" | "stream"));
        let mut prefixed = vec![Part {
            headers: HeaderMap::new(),
            name: "model".into(),
            filename: None,
            bytes: Bytes::copy_from_slice(model.as_bytes()),
        }];
        if request.stream {
            prefixed.push(Part {
                headers: HeaderMap::new(),
                name: "stream".into(),
                filename: None,
                bytes: Bytes::from_static(b"true"),
            });
        }
        prefixed.extend(parsed);
        (body, content_type) = serialize_parts(prefixed)?;
    }
    let mut headers = HeaderMap::new();
    insert_header(&mut headers, header::CONTENT_TYPE, &content_type)?;
    if !bearer.is_empty() {
        insert_header(
            &mut headers,
            header::AUTHORIZATION,
            &format!("Bearer {bearer}"),
        )?;
    }
    headers.insert(
        header::USER_AGENT,
        request
            .headers
            .get(header::USER_AGENT)
            .cloned()
            .unwrap_or(HeaderValue::from_static("cli-proxy-openai-compat")),
    );
    if request.stream {
        headers.insert(
            header::ACCEPT,
            HeaderValue::from_static("text/event-stream"),
        );
    }
    custom_headers(
        &mut headers,
        &credential,
        &request.headers,
        context.session_id.as_deref(),
    )?;
    let mut url =
        url::Url::parse(endpoint).map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?;
    if !request.query.is_empty() {
        url.query_pairs_mut().extend_pairs(&request.query);
    }
    let state = PreparedState {
        native_format: Arc::from("openai"),
        response_format: request.response_format.clone(),
        model: request.model.clone(),
        context,
        media: true,
        local_count: false,
        compaction: false,
        kimi_replay: None,
        delegated_claude: None,
    };
    Ok(PreparedExecution {
        request: PreparedRequest {
            method: request.method,
            url,
            headers,
            body: body.clone(),
            proxy_override: request.proxy_override,
        },
        upstream_model: Arc::from(model),
        service_tier: Arc::from(""),
        operation: request.operation,
        source_format: request.response_format,
        target_format: Arc::from("openai"),
        stream: request.stream,
        original_payload: if request.original_payload.is_empty() {
            request.payload
        } else {
            request.original_payload
        },
        translated_payload: body,
        state: Some(crate::providers::PreparedState::OpenAi(Arc::new(state))),
        observation: None,
        metadata: BTreeMap::new(),
    })
}

pub(super) async fn image_observation_request(
    request: &PreparedRequest,
    cancel: &CancellationToken,
) -> Result<Value, ExecutionError> {
    if let Ok(value) = serde_json::from_slice(&request.body) {
        return Ok(value);
    }
    let content_type = request
        .headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("");
    if !content_type.to_ascii_lowercase().starts_with("multipart/") {
        return Ok(Value::Null);
    }
    let boundary = multer::parse_boundary(content_type)
        .map_err(|error| failure(StatusCode::BAD_REQUEST, error.to_string()))?;
    let body = request.body.clone();
    let input = stream::once(async move { Ok::<Bytes, std::io::Error>(body) });
    let mut multipart = multer::Multipart::new(input, boundary);
    let mut value = serde_json::Map::new();
    while let Some(field) = tokio::select! {
        _ = cancel.cancelled() => return Err(failure(StatusCode::REQUEST_TIMEOUT, "request cancelled")),
        field = multipart.next_field() => field.map_err(|error| failure(StatusCode::BAD_REQUEST, error.to_string()))?,
    } {
        let name = field.name().unwrap_or("");
        if field.file_name().is_some()
            || !matches!(
                name,
                "n" | "size"
                    | "resolution"
                    | "image_size"
                    | "aspect_ratio"
                    | "quality"
                    | "background"
                    | "output_format"
                    | "response_format"
                    | "input_fidelity"
                    | "mime_type"
            )
        {
            continue;
        }
        let name = name.to_owned();
        let bytes = tokio::select! {
            _ = cancel.cancelled() => return Err(failure(StatusCode::REQUEST_TIMEOUT, "request cancelled")),
            bytes = field.bytes() => bytes.map_err(|error| failure(StatusCode::BAD_REQUEST, error.to_string()))?,
        };
        let text = String::from_utf8_lossy(&bytes);
        let value_field = if name == "n" {
            text.trim()
                .parse::<u64>()
                .map(Value::from)
                .unwrap_or(Value::Null)
        } else {
            Value::String(text.into_owned())
        };
        value.insert(name, value_field);
    }
    Ok(Value::Object(value))
}
pub(crate) async fn apply_payload(
    prepared: &mut PreparedExecution,
    config: &Value,
    catalogs: &Catalogs,
    credential: &CredentialSnapshot,
    context: &RequestContext,
    source: &str,
    path: &str,
    headers: &HeaderMap,
    cancel: &CancellationToken,
) -> Result<(), ExecutionError> {
    let ct = prepared
        .request
        .headers
        .get(header::CONTENT_TYPE)
        .and_then(|h| h.to_str().ok())
        .unwrap_or("")
        .to_owned();
    let (mut body, multipart) = view(prepared.request.body.clone(), &ct, cancel).await?;
    let baseline_ct = headers
        .get(header::CONTENT_TYPE)
        .and_then(|h| h.to_str().ok())
        .unwrap_or("");
    let (baseline, _) = view(prepared.original_payload.clone(), baseline_ct, cancel).await?;
    let before = body.clone();
    payload::apply(
        &mut body,
        PayloadInput {
            config,
            model: &prepared.upstream_model,
            requested_model: &context.requested_model,
            source_model_ids: &[],
            protocol: "openai",
            source_protocol: source,
            target_executor: &credential.provider,
            root: "",
            original: Some(&baseline),
            request_path: path,
            headers,
            credential: Some(credential),
            catalogs,
            tracked_paths: &[],
        },
    );
    if body == before {
        return Ok(());
    }
    if !multipart {
        return freeze_json(prepared, body);
    }
    use base64::{Engine, engine::general_purpose::STANDARD};
    let object = body
        .as_object()
        .ok_or_else(|| failure(StatusCode::BAD_REQUEST, "media payload must be an object"))?;
    let mut rewritten = Vec::new();
    for (name, value) in object {
        let values = value
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or_else(|| std::slice::from_ref(value));
        for value in values {
            let mut part = Part {
                headers: HeaderMap::new(),
                name: name.clone(),
                filename: None,
                bytes: Bytes::new(),
            };
            if value.is_object() && value.get("filename").is_some() {
                part.filename = Some(value["filename"].as_str().unwrap_or("").to_owned());
                insert_header(
                    &mut part.headers,
                    header::CONTENT_TYPE,
                    value["content_type"].as_str().unwrap_or(""),
                )?;
                part.bytes = Bytes::from(
                    STANDARD
                        .decode(value["data"].as_str().unwrap_or(""))
                        .map_err(|e| {
                            failure(
                                StatusCode::BAD_REQUEST,
                                format!("multipart payload {name}: {e}"),
                            )
                        })?,
                );
            } else {
                part.bytes = Bytes::from(value.as_str().map_or_else(
                    || {
                        if value.is_null() {
                            String::new()
                        } else {
                            value.to_string()
                        }
                    },
                    str::to_owned,
                ));
            }
            rewritten.push(part);
        }
    }
    prepared.upstream_model = Arc::from(body["model"].as_str().unwrap_or(&prepared.upstream_model));
    prepared.service_tier = Arc::from(body["service_tier"].as_str().unwrap_or(""));
    let (body, ct) = serialize_parts(rewritten)?;
    prepared.request.body = body.clone();
    prepared.translated_payload = body;
    insert_header(&mut prepared.request.headers, header::CONTENT_TYPE, &ct)?;
    Ok(())
}

async fn view(
    body: Bytes,
    content_type: &str,
    cancel: &CancellationToken,
) -> Result<(Value, bool), ExecutionError> {
    if let Ok(value) = serde_json::from_slice(&body) {
        return Ok((value, false));
    }
    if !content_type
        .to_ascii_lowercase()
        .starts_with("multipart/form-data")
    {
        return Ok((Value::Null, false));
    }
    use base64::{Engine, engine::general_purpose::STANDARD};
    let mut value = json!({});
    for part in parts(body, content_type, cancel).await? {
        let entry = if let Some(filename) = part.filename.filter(|s| !s.is_empty()) {
            json!({"filename":filename,"content_type":part.headers.get(header::CONTENT_TYPE).and_then(|v| v.to_str().ok()).unwrap_or(""),"data":STANDARD.encode(&part.bytes)})
        } else {
            json!(String::from_utf8_lossy(&part.bytes))
        };
        if let Some(previous) = value.get_mut(&part.name) {
            if let Some(values) = previous.as_array_mut() {
                values.push(entry);
            } else {
                *previous = json!([previous.clone(), entry]);
            }
        } else {
            value[&part.name] = entry;
        }
    }
    Ok((value, true))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn image_observation_reads_multipart_settings_without_file_contents() {
        let body = Bytes::from_static(b"--image\r\nContent-Disposition: form-data; name=\"n\"\r\n\r\n2\r\n--image\r\nContent-Disposition: form-data; name=\"size\"\r\n\r\n1024x1024\r\n--image\r\nContent-Disposition: form-data; name=\"quality\"\r\n\r\nhigh\r\n--image\r\nContent-Disposition: form-data; name=\"image\"; filename=\"input.png\"\r\nContent-Type: image/png\r\n\r\nopaque-image-bytes\r\n--image--\r\n");
        let request = PreparedRequest {
            method: Method::POST,
            url: url::Url::parse("http://localhost/v1/images/edits").unwrap(),
            headers: HeaderMap::from_iter([(
                header::CONTENT_TYPE,
                HeaderValue::from_static("multipart/form-data; boundary=image"),
            )]),
            body,
            proxy_override: None,
        };
        assert_eq!(
            image_observation_request(&request, &CancellationToken::new())
                .await
                .unwrap(),
            json!({"n":2,"size":"1024x1024","quality":"high"})
        );
    }
}
