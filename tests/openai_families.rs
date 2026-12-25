use axum::{Router, routing::post};
use bytes::Bytes;
use http::{HeaderMap, Method, StatusCode};
use http_body_util::BodyExt;
use oxyproxy_api::{
    core::{CredentialSnapshot, ExecutionObservation, ExecutionRequest, RequestContext},
    providers::openai::OpenAiCompatProvider,
    registry::catalog::Catalogs,
    translate::openai,
    transport::{Transport, TransportConfig},
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc};
use tokio_util::sync::CancellationToken;
fn context(source: &str) -> Arc<RequestContext> {
    Arc::new(RequestContext {
        request_id: uuid::Uuid::nil(),
        trace_id: Arc::from(""),
        access: Default::default(),
        client_metadata: Default::default(),
        scope: Default::default(),
        requested_model: Arc::from("m"),
        route: Arc::from("/v1/chat/completions"),
        source_format: Arc::from(source),
        target_format: Arc::from("openai"),
        session_id: None,
        parent_session_id: None,
        execution_session_id: None,
        caller_scope: Arc::from(""),
        client_key_hash: None,
        http_log: None,
        plugin_nested_execution: None,
        antigravity_credits: false,
        request_capture: None,
        translation_hooks: None,
    })
}
fn request(source: &str, payload: Bytes, stream: bool) -> ExecutionRequest {
    ExecutionRequest {
        model: Arc::from("m"),
        payload: payload.clone(),
        original_payload: payload,
        source_format: Arc::from(source),
        response_format: Arc::from(source),
        stream,
        operation: Arc::from("generate"),
        method: Method::POST,
        path: Arc::from("/v1/chat/completions"),
        headers: HeaderMap::new(),
        query: Vec::new(),
        metadata: BTreeMap::new(),
        proxy_override: Some(Arc::from("direct")),
    }
}
fn normalize_event(frame: &str) -> Value {
    if openai::event_data(frame.as_bytes()).trim_ascii() == b"[DONE]" {
        return json!("[DONE]");
    }
    let mut value: Value = serde_json::from_slice(&openai::event_data(frame.as_bytes()))
        .unwrap_or_else(|error| panic!("invalid event {frame:?}: {error}"));
    if let Some(interaction) = value.get_mut("interaction") {
        if let Some(o) = interaction.as_object_mut() {
            o.remove("created");
            o.remove("updated");
        }
    }
    value
}
#[test]
fn pinned_go_translation_requests_nonstream_counts_and_streams() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/openai/translation.json")).unwrap();
    assert_eq!(fixture["revision"], oxyproxy_api::core::UPSTREAM_REVISION);
    for case in fixture["cases"].as_array().unwrap() {
        let source = case["source"].as_str().unwrap();
        let context = context(source);
        let input = Bytes::from(case["input"].to_string());
        let result = openai::translate_request(source, "m", input.clone(), true, &context, None);
        if let Some(error) = case["error"].as_str() {
            assert_eq!(
                result.err().expect("translation error").message.as_ref(),
                error
            );
            continue;
        }
        let translated = result.unwrap().body;
        assert_eq!(
            serde_json::from_slice::<Value>(&translated).unwrap(),
            case["request"],
            "request {source}: {}",
            case["input"]
        );
        let result = openai::translate_nonstream(
            source,
            "m",
            input.clone(),
            translated.clone(),
            Bytes::from(case["response_input"].to_string()),
            &context,
            None,
        )
        .unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&result).unwrap(),
            case["response"],
            "response {source}"
        );
        let raw = Bytes::from(
            json!({"usage":{"prompt_tokens":17,"completion_tokens":0,"total_tokens":17}})
                .to_string(),
        );
        let count = openai::translate_count(source, 17, raw);
        assert_eq!(
            serde_json::from_slice::<Value>(&count).unwrap(),
            case["count"],
            "count {source}"
        );
        if let Some(frames) = case["frames"].as_array() {
            let mut state = openai::ResponseState::new("m", input.clone());
            let mut actual = Vec::new();
            for frame in frames {
                actual.extend(
                    openai::translate_response(
                        source,
                        "m",
                        input.clone(),
                        translated.clone(),
                        Bytes::from(frame.as_str().unwrap().to_owned()),
                        &mut state,
                        &context,
                        None,
                    )
                    .unwrap(),
                );
            }
            let actual: Vec<_> = actual
                .iter()
                .filter_map(|f| {
                    let data = openai::event_data(f);
                    if source != "interactions" && data.trim_ascii() == b"[DONE]" {
                        None
                    } else {
                        Some(normalize_event(std::str::from_utf8(f).unwrap()))
                    }
                })
                .collect();
            let expected: Vec<_> = case["chunks"]
                .as_array()
                .unwrap()
                .iter()
                .map(|s| normalize_event(s.as_str().unwrap()))
                .collect();
            assert_eq!(actual, expected, "stream {source}");
        }
    }
}
#[tokio::test]
async fn native_loopback_wire_usage_and_frozen_prepare() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/openai/wire.json")).unwrap();
    for case in fixture.as_array().unwrap() {
        let case = case.clone();
        let stream = case["stream"].as_bool().unwrap();
        let translation: Value =
            serde_json::from_str(include_str!("fixtures/compat/openai/translation.json")).unwrap();
        let response = if stream {
            translation["cases"][0]["frames"]
                .as_array()
                .unwrap()
                .iter()
                .map(|s| format!("{}\n\n", s.as_str().unwrap()))
                .collect::<String>()
        } else {
            translation["cases"][0]["response_input"].to_string()
        };
        let (tx, rx) = tokio::sync::oneshot::channel();
        let tx = Arc::new(std::sync::Mutex::new(Some(tx)));
        let app = Router::new().route(
            "/v1/chat/completions",
            post(move |headers: HeaderMap, body: Bytes| {
                let tx = tx.clone();
                let response = response.clone();
                async move {
                    tx.lock()
                        .unwrap()
                        .take()
                        .unwrap()
                        .send((headers, body))
                        .unwrap();
                    (
                        StatusCode::OK,
                        [(
                            "content-type",
                            if stream {
                                "text/event-stream"
                            } else {
                                "application/json"
                            },
                        )],
                        response,
                    )
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let transport = Arc::new(Transport::new(TransportConfig::default()).unwrap());
        let provider = OpenAiCompatProvider::new(
            Arc::from("named"),
            transport,
            None,
            Arc::new(json!({})),
            Arc::new(Catalogs::embedded().unwrap()),
            None,
        );
        let auth = Arc::new(CredentialSnapshot {
            id: Arc::from("fixed"),
            provider: Arc::from("named"),
            attributes: BTreeMap::from([
                ("base_url".into(), format!("http://{addr}/v1")),
                ("api_key".into(), "key".into()),
                ("header:X-Custom".into(), "static".into()),
            ]),
            ..Default::default()
        });
        let input = Bytes::from(case["input"].to_string());
        let mut prepared = provider
            .prepare(
                request("openai", input, stream),
                auth.clone(),
                context("openai"),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let frozen = prepared.request.body.clone();
        let observation = ExecutionObservation::default();
        prepared.observation = Some(observation.clone());
        let response = provider
            .execute(prepared, auth, context("openai"), CancellationToken::new())
            .await
            .unwrap();
        let bytes = response.body.collect().await.unwrap().to_bytes();
        let (headers, body) = rx.await.unwrap();
        assert_eq!(body, frozen);
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap(),
            case["request"]
        );
        assert_eq!(
            headers["authorization"].to_str().unwrap(),
            case["authorization"].as_str().unwrap()
        );
        assert_eq!(
            headers["user-agent"].to_str().unwrap(),
            case["user_agent"].as_str().unwrap()
        );
        assert_eq!(headers["x-custom"].to_str().unwrap(), "static");
        assert!(!bytes.is_empty());
        let observed = observation.take();
        assert!(observed.accepted);
        assert!(observed.terminal);
        assert!(observed.primary_detail.is_some());
        server.abort();
    }
}

#[tokio::test]
async fn native_prepare_empty_hooks_match_absent_hooks_and_fallback() {
    use oxyproxy_api::plugin::TranslationHooks;

    let transport = Arc::new(Transport::new(TransportConfig::default()).unwrap());
    let catalogs = Arc::new(Catalogs::embedded().unwrap());
    let auth = Arc::new(CredentialSnapshot {
        provider: Arc::from("named"),
        attributes: BTreeMap::from([("base_url".into(), "https://example.com/v1".into())]),
        ..Default::default()
    });
    let config = json!({
        "openai-compatibility": [{
            "name": "named", "support-prompt-cache-key": true,
            "models": [{"name": "m", "use-max-completion-tokens": true}]
        }],
        "payload": {"default": [{
            "models": [{"name": "m", "protocol": "openai"}],
            "params": {"model": "wrong-default", "temperature": 0.25, "new_default": "applied"}
        }]}
    });
    for (input, model, stream, defaults) in [
        (
            json!({"model":"alias","messages":[],"max_tokens":32,"prompt_cache_key":" explicit "}),
            "m",
            false,
            true,
        ),
        (
            json!({"model":"alias","messages":[],"max_tokens":32,"prompt_cache_key":" explicit "}),
            "m",
            false,
            false,
        ),
        (
            json!({"messages":[],"prompt_cache_key":"   "}),
            "m",
            false,
            false,
        ),
        (json!({"messages":[],"temperature":null}), "m", false, true),
        (json!({"model":null,"messages":[]}), "m", false, true),
        (
            json!({"model":"alias","messages":[],"reasoning_effort":"low"}),
            "m(high)",
            false,
            false,
        ),
        (
            json!({"messages":[],"reasoning_effort":"low"}),
            "m",
            false,
            false,
        ),
        (
            json!({"messages":[],"stream":true,"stream_options":null}),
            "m",
            true,
            false,
        ),
        (
            json!({"messages":[],"reasoning_effort":"none","include_reasoning":false}),
            "m(high)",
            false,
            false,
        ),
        (
            json!({"messages":[],"reasoning_effort":"low","reasoning":{"exclude":true},"include_reasoning":true}),
            "m(high)",
            false,
            false,
        ),
        (
            json!({"model":"alias","messages":[],"stream":true,"stream_options":null}),
            "m",
            true,
            true,
        ),
        (Value::Null, "m", false, false),
    ] {
        let provider = OpenAiCompatProvider::new(
            Arc::from("named"),
            transport.clone(),
            None,
            Arc::new(if defaults {
                config.clone()
            } else {
                json!({"openai-compatibility": config["openai-compatibility"]})
            }),
            catalogs.clone(),
            None,
        );
        let original = Bytes::from(input.to_string());
        let mut expected = input.clone();
        if expected.is_object() {
            expected["model"] = json!("m");
        }
        if defaults {
            if input.get("temperature").is_none() {
                expected["temperature"] = json!(0.25);
            }
            expected["new_default"] = json!("applied");
        }
        if let Some(tokens) = expected
            .as_object_mut()
            .and_then(|body| body.remove("max_tokens"))
        {
            expected["max_completion_tokens"] = tokens;
        }
        if let Some(key) = input["prompt_cache_key"]
            .as_str()
            .filter(|key| !key.trim().is_empty())
        {
            expected["prompt_cache_key"] = json!(key.trim());
        }
        if model == "m(high)" {
            expected["reasoning_effort"] = json!("high");
        }
        if input.pointer("/reasoning/exclude") == Some(&json!(true)) {
            expected["include_reasoning"] = json!(false);
        }
        if stream {
            expected["stream_options"] = json!({"include_usage":true});
        }
        let mut wire = None;
        for mode in 0..4 {
            let mut ctx = context("openai");
            if mode != 0 {
                Arc::make_mut(&mut ctx).translation_hooks =
                    Some(Arc::new(TranslationHooks::new(Arc::from([]))));
            }
            let mut req = request("openai", original.clone(), stream);
            req.model = Arc::from(model);
            if mode == 2 {
                req.original_payload = Bytes::from(format!(" {input}"));
            } else if mode == 3 {
                req.original_payload = Bytes::new();
            }
            let effective_original = if req.original_payload.is_empty() {
                original.clone()
            } else {
                req.original_payload.clone()
            };
            let prepared = provider
                .prepare(req, auth.clone(), ctx, CancellationToken::new())
                .await
                .unwrap();
            assert_eq!(
                serde_json::from_slice::<Value>(&prepared.request.body).unwrap(),
                expected
            );
            assert_eq!(prepared.original_payload, effective_original);
            assert_eq!(prepared.translated_payload, prepared.request.body);
            assert_eq!(prepared.upstream_model.as_ref(), "m");
            if let Some(wire) = &wire {
                assert_eq!(&prepared.request.body, wire);
            } else {
                wire = Some(prepared.request.body);
            }
        }
    }
}

#[test]
fn retry_hints_preserve_explicit_zero_and_tpm_fallback() {
    let mut headers = HeaderMap::new();
    headers.insert("retry-after", "0".parse().unwrap());
    let e = oxyproxy_api::providers::openai::upstream_error(
        StatusCode::TOO_MANY_REQUESTS,
        headers,
        Bytes::from_static(br#"{"error":{"code":"TPMRateLimitExceeded"}}"#),
        std::time::SystemTime::UNIX_EPOCH,
    );
    assert_eq!(e.retry_after, Some(std::time::Duration::ZERO));
    let e = oxyproxy_api::providers::openai::upstream_error(
        StatusCode::TOO_MANY_REQUESTS,
        HeaderMap::new(),
        Bytes::from_static(br#"{"error":{"code":"TPMRateLimitExceeded"}}"#),
        std::time::SystemTime::UNIX_EPOCH,
    );
    assert_eq!(e.retry_after, Some(std::time::Duration::from_secs(60)));
}

fn normalize_compaction(value: &mut Value) {
    match value {
        Value::Array(values) => values.iter_mut().for_each(normalize_compaction),
        Value::Object(values) => {
            for (key, value) in values {
                if matches!(key.as_str(), "created_at" | "completed_at") {
                    *value = json!(0);
                } else if key == "id"
                    && value.as_str().is_some_and(|s| {
                        s.starts_with("resp_ag_compact_") || s.starts_with("cmp_ag_compact_")
                    })
                {
                    *value = json!("<random-id>");
                } else if key == "encrypted_content"
                    && value
                        .as_str()
                        .is_some_and(|s| s.starts_with("cpa-ag-compact-v1:"))
                {
                    let summary = oxyproxy_api::providers::claude::compaction::unseal(
                        value.as_str().unwrap(),
                    )
                    .unwrap();
                    *value = json!(format!("<capsule:{summary}>"));
                } else {
                    normalize_compaction(value);
                }
            }
        }
        _ => {}
    }
}

#[tokio::test]
async fn pinned_go_compaction_capsules_trigger_stream_and_binary_multipart() {
    use base64::{Engine, engine::general_purpose::STANDARD};
    use futures_util::stream;
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/openai/native.json")).unwrap();
    assert_eq!(fixture["revision"], oxyproxy_api::core::UPSTREAM_REVISION);
    for case in fixture["cases"].as_array().unwrap() {
        let media = case["name"] == "multipart";
        let stream = case["stream"].as_bool().unwrap_or(false);
        let upstream = if case["name"] == "native_compact" {
            case["response"].to_string()
        } else if media {
            json!({"data":[{"b64_json":"AA=="}]}).to_string()
        } else {
            case["upstream"].to_string()
        };
        let (tx, rx) = tokio::sync::oneshot::channel();
        let tx = Arc::new(std::sync::Mutex::new(Some(tx)));
        let app = Router::new().fallback(move |uri: http::Uri, headers: HeaderMap, body: Bytes| {
            let tx = tx.clone();
            let upstream = upstream.clone();
            async move {
                tx.lock()
                    .unwrap()
                    .take()
                    .unwrap()
                    .send((uri, headers, body))
                    .unwrap();
                ([("content-type", "application/json")], upstream)
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let config = if case["override"] == true {
            json!({"payload":{"override":[{"models":[{"name":"m","protocol":"openai"}],"params":{"tag":["changed","again"],"image.data":"AP8=","image.filename":"edited.png"}}]}})
        } else {
            json!({})
        };
        let provider = OpenAiCompatProvider::new(
            Arc::from("named"),
            Arc::new(Transport::new(TransportConfig::default()).unwrap()),
            None,
            Arc::new(config),
            Arc::new(Catalogs::embedded().unwrap()),
            None,
        );
        let auth = Arc::new(CredentialSnapshot {
            id: Arc::from("fixed"),
            provider: Arc::from("named"),
            attributes: BTreeMap::from([
                ("base_url".into(), format!("http://{addr}/v1")),
                ("api_key".into(), "key".into()),
            ]),
            ..Default::default()
        });
        let input = if media {
            Bytes::from(
                STANDARD
                    .decode(case["input_base64"].as_str().unwrap())
                    .unwrap(),
            )
        } else {
            Bytes::from(case["input"].to_string())
        };
        let source = if media {
            "openai-image"
        } else {
            "openai-response"
        };
        let mut req = request(source, input, stream);
        if media {
            req.operation = Arc::from("images");
            req.path = Arc::from("/v1/images/generations");
            req.headers.insert(
                "content-type",
                case["content_type"].as_str().unwrap().parse().unwrap(),
            );
        } else {
            req.path = Arc::from(if case["alt"] == "responses/compact" {
                "/v1/responses/compact"
            } else {
                "/v1/responses"
            });
            if let Some(original) = case["original"].as_str().filter(|s| !s.is_empty()) {
                req.original_payload = Bytes::copy_from_slice(original.as_bytes());
            }
        }
        let prepared = provider
            .prepare(req, auth.clone(), context(source), CancellationToken::new())
            .await;
        if let Some(error) = case["error"].as_str() {
            assert_eq!(prepared.unwrap_err().message.as_ref(), error);
            server.abort();
            continue;
        }
        let prepared = prepared.unwrap();
        if !media {
            assert_eq!(
                serde_json::from_slice::<Value>(&prepared.request.body).unwrap(),
                case["request"],
                "{}",
                case["name"]
            );
        }
        let observation = ExecutionObservation::default();
        let mut prepared = prepared;
        prepared.observation = Some(observation.clone());
        let response = provider
            .execute(prepared, auth, context(source), CancellationToken::new())
            .await
            .unwrap();
        let body = response.body.collect().await.unwrap().to_bytes();
        let (uri, headers, wire) = rx.await.unwrap();
        if media {
            let boundary =
                multer::parse_boundary(headers["content-type"].to_str().unwrap()).unwrap();
            let mut multipart = multer::Multipart::new(
                stream::once(async move { Ok::<Bytes, std::io::Error>(wire) }),
                boundary,
            );
            let mut actual = Vec::new();
            while let Some(part) = multipart.next_field().await.unwrap() {
                let name = part.name().unwrap_or("").to_owned();
                let filename = part.file_name().unwrap_or("").to_owned();
                let ct = part
                    .headers()
                    .get("content-type")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .to_owned();
                let data = part.bytes().await.unwrap();
                actual.push(json!({"name":name,"filename":filename,"content_type":ct,"data":STANDARD.encode(data)}));
            }
            let mut expected = case["parts"].as_array().unwrap().clone();
            actual.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
            expected.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
            assert_eq!(actual, expected, "multipart override {}", case["override"]);
        } else {
            assert_eq!(uri.path(), case["path"].as_str().unwrap());
            if stream {
                let mut decoder = openai::SseDecoder::default();
                let actual: Vec<_> = decoder
                    .push(&body)
                    .into_iter()
                    .map(|frame| {
                        let mut value =
                            serde_json::from_slice(&openai::event_data(&frame)).unwrap();
                        normalize_compaction(&mut value);
                        value
                    })
                    .collect();
                assert_eq!(actual, case["events"].as_array().unwrap().clone());
            } else {
                let mut actual = serde_json::from_slice(&body).unwrap();
                normalize_compaction(&mut actual);
                assert_eq!(actual, case["response"], "{}", case["name"]);
            }
            assert!(observation.take().terminal);
        }
        server.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_first_plugin_hooks_match_go_registry_and_keep_original_payload() {
    use base64::{Engine, engine::general_purpose::STANDARD};
    use oxyproxy_api::plugin::{NativePlugin, TranslationHooks, adapters::PluginAdapter};
    use std::process::Command;
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/openai/hooks.json")).unwrap();
    let directory = tempfile::tempdir().unwrap();
    let library = directory.path().join(if cfg!(target_os = "macos") {
        "hooks.dylib"
    } else if cfg!(windows) {
        "hooks.dll"
    } else {
        "hooks.so"
    });
    let compiled = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
        .args(if cfg!(target_os = "macos") {
            &["-dynamiclib", "-fPIC"][..]
        } else {
            &["-shared", "-fPIC"][..]
        })
        .arg("tests/fixtures/compat/openai/native_hooks.c")
        .arg("-o")
        .arg(&library)
        .output()
        .unwrap();
    assert!(
        compiled.status.success(),
        "{}",
        String::from_utf8_lossy(&compiled.stderr)
    );
    for case in fixture["cases"].as_array().unwrap() {
        let observed = Arc::new(std::sync::Mutex::new(Vec::<(String, Value)>::new()));
        let records = observed.clone();
        let native = NativePlugin::load(
            "openai-native-hooks",
            &library,
            Arc::new(move |_context, method, body| {
                records
                    .lock()
                    .unwrap()
                    .push((method.to_owned(), serde_json::from_slice(body).unwrap()));
                Ok(b"{}".to_vec())
            }),
        )
        .unwrap();
        let adapter = PluginAdapter::register(native.clone(), CancellationToken::new(), b"{}")
            .await
            .unwrap();
        let source = case["source"].as_str().unwrap();
        let mut ctx = context(source);
        Arc::make_mut(&mut ctx).translation_hooks =
            Some(Arc::new(TranslationHooks::new(Arc::from([adapter]))));
        let upstream = case["upstream"].to_string();
        let app = Router::new().route(
            "/v1/chat/completions",
            post(move || {
                let upstream = upstream.clone();
                async move { ([("content-type", "application/json")], upstream) }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let provider = OpenAiCompatProvider::new(
            Arc::from("named"),
            Arc::new(Transport::new(TransportConfig::default()).unwrap()),
            None,
            Arc::new(json!({})),
            Arc::new(Catalogs::embedded().unwrap()),
            None,
        );
        let auth = Arc::new(CredentialSnapshot {
            id: Arc::from("fixed"),
            provider: Arc::from("named"),
            attributes: BTreeMap::from([("base_url".into(), format!("http://{addr}/v1"))]),
            ..Default::default()
        });
        let original = Bytes::from(case["input"].to_string());
        let prepared = provider
            .prepare(
                request(source, original.clone(), false),
                auth.clone(),
                ctx.clone(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert_eq!(prepared.original_payload, original);
        assert_eq!(
            serde_json::from_slice::<Value>(&prepared.request.body).unwrap(),
            case["request"]
        );
        let translated = prepared.translated_payload.clone();
        let response = provider
            .execute(
                prepared,
                auth.clone(),
                ctx.clone(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&response.body.collect().await.unwrap().to_bytes())
                .unwrap(),
            case["response"]
        );
        let calls = observed.lock().unwrap();
        assert_eq!(
            calls
                .iter()
                .map(|(method, _)| json!(method))
                .collect::<Vec<_>>(),
            case["calls"].as_array().unwrap().clone()
        );
        let normalized = calls
            .iter()
            .filter(|(method, _)| method == "request.normalize")
            .map(|(_, value)| {
                serde_json::from_slice::<Value>(
                    &STANDARD.decode(value["Body"].as_str().unwrap()).unwrap(),
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        assert_eq!(
            normalized,
            case["normalized_requests"].as_array().unwrap().clone()
        );
        for (_, value) in calls
            .iter()
            .filter(|(method, _)| method.starts_with("response."))
        {
            assert_eq!(
                STANDARD
                    .decode(value["OriginalRequest"].as_str().unwrap())
                    .unwrap(),
                original
            );
            assert_eq!(
                STANDARD
                    .decode(value["TranslatedRequest"].as_str().unwrap())
                    .unwrap(),
                translated
            );
        }
        drop(calls);
        if source == "claude" {
            for mode in ["normalizer", "skip-origin", "translator-only"] {
                let mut adapter =
                    PluginAdapter::register(native.clone(), CancellationToken::new(), b"{}")
                        .await
                        .unwrap();
                if mode == "translator-only" {
                    Arc::get_mut(&mut adapter)
                        .unwrap()
                        .registration
                        .capabilities
                        .as_object_mut()
                        .unwrap()
                        .remove("request_normalizer");
                }
                let hooks = TranslationHooks::new(Arc::from([adapter]));
                let hooks = if mode == "skip-origin" {
                    hooks.except("openai-native-hooks")
                } else {
                    hooks
                };
                let mut ctx = context("openai");
                Arc::make_mut(&mut ctx).translation_hooks = Some(Arc::new(hooks));
                let input = Bytes::from_static(b"{\"model\":\"alias\",\"messages\":[]}");
                let mut selected = request("openai", input.clone(), false);
                selected.model = Arc::from("selected");
                observed.lock().unwrap().clear();
                let prepared = provider
                    .prepare(selected, auth.clone(), ctx, CancellationToken::new())
                    .await
                    .unwrap();
                let expected = json!({"model":"selected","messages":[]});
                assert_eq!(
                    serde_json::from_slice::<Value>(&prepared.request.body).unwrap(),
                    expected
                );
                assert_eq!(prepared.original_payload, input);
                let calls = observed.lock().unwrap();
                if mode == "normalizer" {
                    assert_eq!(calls.len(), 1);
                    assert_eq!(calls[0].0, "request.normalize");
                    assert_eq!(
                        serde_json::from_slice::<Value>(
                            &STANDARD
                                .decode(calls[0].1["Body"].as_str().unwrap())
                                .unwrap()
                        )
                        .unwrap(),
                        expected
                    );
                } else {
                    assert!(calls.is_empty());
                }
            }
        }
        if source == "unavailable" {
            let mut selected = request(source, original.clone(), false);
            selected.model = Arc::from("selected");
            let prepared = provider
                .prepare(selected, auth, ctx, CancellationToken::new())
                .await
                .unwrap();
            let mut expected = case["request"].clone();
            expected["model"] = json!("selected");
            assert_eq!(
                serde_json::from_slice::<Value>(&prepared.request.body).unwrap(),
                expected
            );
            assert_eq!(prepared.upstream_model.as_ref(), "selected");
            assert_eq!(prepared.original_payload, original);
        }
        server.abort();
        native.shutdown();
    }
}

#[tokio::test]
async fn pinned_go_compact_reasoning_envelopes_and_request_edges() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/openai/edges.json")).unwrap();
    assert_eq!(fixture["revision"], oxyproxy_api::core::UPSTREAM_REVISION);
    let provider = OpenAiCompatProvider::new(
        Arc::from("named"),
        Arc::new(Transport::new(TransportConfig::default()).unwrap()),
        None,
        Arc::new(json!({})),
        Arc::new(Catalogs::embedded().unwrap()),
        None,
    );
    for case in fixture["reasoning"].as_array().unwrap() {
        let model = case["model"].as_str().unwrap();
        // The alias case must use the client model family when the upstream alias hides it.
        for alias in [false, true] {
            let mut req = request(
                "openai-response",
                Bytes::from(fixture["input"].to_string()),
                false,
            );
            req.path = Arc::from("/v1/responses/compact");
            req.model = Arc::from(if alias { "upstream-alias" } else { model });
            let mut ctx = (*context("openai-response")).clone();
            ctx.requested_model = Arc::from(model);
            let auth = Arc::new(CredentialSnapshot {
                id: Arc::from("fixed"),
                provider: Arc::from("named"),
                attributes: BTreeMap::from([(
                    "base_url".into(),
                    case["base_url"].as_str().unwrap().into(),
                )]),
                ..Default::default()
            });
            let prepared = provider
                .prepare(req, auth, Arc::new(ctx), CancellationToken::new())
                .await
                .unwrap();
            let expected = case[if alias { "alias_request" } else { "request" }].clone();
            assert_eq!(
                serde_json::from_slice::<Value>(&prepared.request.body).unwrap(),
                expected,
                "{} alias={alias}",
                case["name"]
            );
            assert_eq!(prepared.target_format.as_ref(), "openai-response");
            assert_eq!(prepared.source_format.as_ref(), "openai-response");
        }
    }
    for case in fixture["translations"].as_array().unwrap() {
        let translated = openai::translate_request(
            "openai-response",
            "m",
            Bytes::from(case["input"].to_string()),
            true,
            &context("openai-response"),
            None,
        );
        if let Some(error) = case["error"].as_str() {
            assert_eq!(
                translated
                    .err()
                    .expect("translation error")
                    .message
                    .as_ref(),
                error
            );
            continue;
        }
        let translated = translated.unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&translated.body).unwrap(),
            case["request"]
        );
    }
}

#[tokio::test]
async fn pinned_go_responses_tool_declarations_choices_and_compact_fallbacks() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/openai/tools.json")).unwrap();
    assert_eq!(fixture["revision"], oxyproxy_api::core::UPSTREAM_REVISION);
    for case in fixture["translations"].as_array().unwrap() {
        let translated = openai::translate_request(
            "openai-response",
            "m",
            Bytes::from(case["input"].to_string()),
            true,
            &context("openai-response"),
            None,
        )
        .unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&translated.body).unwrap(),
            case["request"],
            "{}",
            case["input"]
        );
    }
    for case in fixture["responses"].as_array().unwrap() {
        let translated = oxyproxy_api::providers::openai::translate_request_with_hooks(
            "interactions",
            "openai-response",
            case["model"].as_str().unwrap(),
            Bytes::from(case["input"].to_string()),
            case["stream"].as_bool().unwrap(),
            false,
            &context("interactions"),
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&translated).unwrap(),
            case["request"],
            "{}",
            case["input"]
        );
    }
    let provider = OpenAiCompatProvider::new(
        Arc::from("named"),
        Arc::new(Transport::new(TransportConfig::default()).unwrap()),
        None,
        Arc::new(
            json!({"payload":{"default":[{"models":[{"name":"m","protocol":"openai-response"}],"params":{"baseline_only":"default","new_default":"applied"}}]}}),
        ),
        Arc::new(Catalogs::embedded().unwrap()),
        None,
    );
    let auth = Arc::new(CredentialSnapshot {
        id: Arc::from("fixed"),
        provider: Arc::from("named"),
        attributes: BTreeMap::from([("base_url".into(), "https://example.com/v1".into())]),
        ..Default::default()
    });
    // Only Interactions has a native request pair targeting Responses; other
    // sources retain their shape rather than using the distinct Codex pair.
    for case in fixture["compact"].as_array().unwrap() {
        let source = case["source"].as_str().unwrap();
        let original = Bytes::from(case["original"].to_string());
        let mut req = request(source, Bytes::from(case["input"].to_string()), false);
        req.original_payload = original.clone();
        req.path = Arc::from("/v1/responses/compact");
        let prepared = provider
            .prepare(req, auth.clone(), context(source), CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(prepared.original_payload, original);
        assert_eq!(prepared.source_format.as_ref(), source);
        assert_eq!(prepared.target_format.as_ref(), "openai-response");
        assert_eq!(prepared.request.url.path(), "/v1/responses/compact");
        assert_eq!(
            serde_json::from_slice::<Value>(&prepared.request.body).unwrap(),
            case["request"],
            "compact {source}"
        );
    }
}

#[tokio::test]
async fn pinned_go_responses_reverse_tool_lifecycles_and_native_consumers() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/openai/response_tools.json")).unwrap();
    assert_eq!(fixture["revision"], oxyproxy_api::core::UPSTREAM_REVISION);
    for case in fixture["cases"].as_array().unwrap() {
        let name = case["name"].as_str().unwrap();
        for source in ["openai-response", "openai-responses"] {
            let ctx = context(source);
            let input = Bytes::from(case["input"].to_string());
            let translated =
                openai::translate_request(source, "m", input.clone(), true, &ctx, None)
                    .unwrap()
                    .body;
            assert_eq!(
                serde_json::from_slice::<Value>(&translated).unwrap(),
                case["request"],
                "request {name} ({source})"
            );
            if case.get("response_input").is_some() {
                let output = openai::translate_nonstream(
                    source,
                    "m",
                    input.clone(),
                    translated.clone(),
                    Bytes::from(case["response_input"].to_string()),
                    &ctx,
                    None,
                )
                .unwrap();
                assert_eq!(
                    serde_json::from_slice::<Value>(&output).unwrap(),
                    case["response"],
                    "nonstream {name} ({source})"
                );
            }
            let mut state = openai::ResponseState::new("m", input.clone());
            let mut actual = Vec::new();
            for frame in case["frames"].as_array().unwrap() {
                let events = openai::translate_response(
                    source,
                    "m",
                    input.clone(),
                    translated.clone(),
                    Bytes::from(frame.as_str().unwrap().to_owned()),
                    &mut state,
                    &ctx,
                    None,
                )
                .unwrap();
                actual.extend(
                    events
                        .iter()
                        .map(|event| normalize_event(std::str::from_utf8(event).unwrap())),
                );
            }
            assert_eq!(json!(actual), case["events"], "stream {name} ({source})");
        }
    }
    // Exercise prepare/transport/body translation, not just the converter entry points.
    for case in fixture["cases"].as_array().unwrap().iter().filter(|case| {
        matches!(
            case["name"].as_str().unwrap(),
            "shell"
                | "shell_collision"
                | "search"
                | "search_collision"
                | "search_discovered"
                | "namespace_local"
                | "namespace_alias"
                | "namespace_alias_collisions"
                | "namespace_qualification"
                | "custom_raw_input"
                | "multi_choice"
                | "delayed_identity"
                | "shell_with_text"
                | "fragmented_json_escape"
        )
    }) {
        for stream in [false, true] {
            if !stream && case.get("response_input").is_none() {
                continue;
            }
            let upstream = if stream {
                case["frames"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|frame| format!("{}\n\n", frame.as_str().unwrap()))
                    .collect::<String>()
            } else {
                case["response_input"].to_string()
            };
            let app = Router::new().route(
                "/v1/chat/completions",
                post(move || {
                    let upstream = upstream.clone();
                    async move {
                        (
                            [(
                                "content-type",
                                if stream {
                                    "text/event-stream"
                                } else {
                                    "application/json"
                                },
                            )],
                            upstream,
                        )
                    }
                }),
            );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            let provider = OpenAiCompatProvider::new(
                Arc::from("named"),
                Arc::new(Transport::new(TransportConfig::default()).unwrap()),
                None,
                Arc::new(json!({})),
                Arc::new(Catalogs::embedded().unwrap()),
                None,
            );
            let auth = Arc::new(CredentialSnapshot {
                id: Arc::from("fixed"),
                provider: Arc::from("named"),
                attributes: BTreeMap::from([("base_url".into(), format!("http://{addr}/v1"))]),
                ..Default::default()
            });
            let ctx = context("openai-response");
            let prepared = provider
                .prepare(
                    request(
                        "openai-response",
                        Bytes::from(case["input"].to_string()),
                        stream,
                    ),
                    auth.clone(),
                    ctx.clone(),
                    CancellationToken::new(),
                )
                .await
                .unwrap();
            assert_eq!(prepared.target_format.as_ref(), "openai");
            let response = provider
                .execute(prepared, auth, ctx, CancellationToken::new())
                .await
                .unwrap();
            assert_eq!(response.status, StatusCode::OK);
            let body = response.body.collect().await.unwrap().to_bytes();
            if stream {
                let mut decoder = openai::SseDecoder::default();
                let events: Vec<_> = decoder
                    .push(&body)
                    .into_iter()
                    .map(|frame| normalize_event(std::str::from_utf8(&frame).unwrap()))
                    .collect();
                assert_eq!(
                    json!(events),
                    case["events"],
                    "native stream {}",
                    case["name"]
                );
            } else {
                assert_eq!(
                    serde_json::from_slice::<Value>(&body).unwrap(),
                    case["response"],
                    "native nonstream {}",
                    case["name"]
                );
            }
            server.abort();
        }
    }
}
#[tokio::test]
async fn pinned_go_responses_reverse_interactions_lifecycle() {
    let fixture: Value = serde_json::from_str(include_str!(
        "fixtures/compat/openai/interactions_responses.json"
    ))
    .unwrap();
    assert_eq!(fixture["revision"], oxyproxy_api::core::UPSTREAM_REVISION);
    let input = Bytes::from(fixture["input"].to_string());
    for case in fixture["requests"].as_array().unwrap() {
        let got = oxyproxy_api::providers::openai::translate_request_with_hooks(
            "interactions",
            "openai-response",
            "m",
            input.clone(),
            case["stream"].as_bool().unwrap(),
            false,
            &context("interactions"),
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&got).unwrap(),
            case["request"]
        );
    }
    let got = oxyproxy_api::translate::codex::openai_responses::translate_interactions_nonstream(
        "m",
        Bytes::from(fixture["response_input"].to_string()),
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&got).unwrap(),
        fixture["nonstream"]
    );
    let mut state =
        oxyproxy_api::translate::codex::openai_responses::InteractionsResponseState::default();
    let mut events = Vec::new();
    let started = chrono::Utc::now().timestamp();
    for frame in fixture["frames"].as_array().unwrap() {
        for event in
            oxyproxy_api::translate::codex::openai_responses::translate_interactions_response(
                "m",
                Bytes::copy_from_slice(frame.as_str().unwrap().as_bytes()),
                &mut state,
            )
        {
            let raw = std::str::from_utf8(&event).unwrap();
            if raw.starts_with("event: interaction.completed\n") {
                let completed: Value =
                    serde_json::from_slice(&openai::event_data(raw.as_bytes())).unwrap();
                let created = completed["interaction"]["created"].as_str().unwrap();
                let updated = completed["interaction"]["updated"].as_str().unwrap();
                let timestamp = chrono::DateTime::parse_from_rfc3339(created).unwrap();
                assert_eq!(created, updated);
                assert_eq!(timestamp.offset().local_minus_utc(), 0);
                assert_eq!(timestamp.timestamp_subsec_nanos(), 0);
                assert!(
                    (started..=chrono::Utc::now().timestamp()).contains(&timestamp.timestamp())
                );
            }
            events.push(normalize_event(raw));
        }
    }
    let expected: Vec<_> = fixture["events"]
        .as_array()
        .unwrap()
        .iter()
        .map(|event| normalize_event(&event.to_string()))
        .collect();
    assert_eq!(json!(events), json!(expected));
    let count = openai::translate_count(
        "interactions",
        13,
        Bytes::from(fixture["count_input"].to_string()),
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&count).unwrap(),
        fixture["count"]
    );
}

#[tokio::test]
async fn compatible_chat_eof_retains_native_and_any_choice_completion_policies() {
    for response_format in ["openai", "claude"] {
        let mut choices =
            vec![json!({"index":0,"delta":{"content":"partial"},"finish_reason":null})];
        if response_format == "claude" {
            choices.push(json!({"index":1,"delta":{},"finish_reason":"stop"}));
        }
        let chunk = json!({"id":"chatcmpl-compat","object":"chat.completion.chunk","model":"m","choices":choices});
        let raw = format!("data: {chunk}\n\n");
        let app = Router::new().route(
            "/v1/chat/completions",
            post(move || {
                let raw = raw.clone();
                async move { ([("content-type", "text/event-stream")], raw) }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let provider = OpenAiCompatProvider::new(
            Arc::from("named"),
            Arc::new(Transport::new(TransportConfig::default()).unwrap()),
            None,
            Arc::new(json!({})),
            Arc::new(Catalogs::embedded().unwrap()),
            None,
        );
        let auth = Arc::new(CredentialSnapshot {
            id: Arc::from("compat-eof"),
            provider: Arc::from("named"),
            attributes: BTreeMap::from([("base_url".into(), format!("http://{addr}/v1"))]),
            ..Default::default()
        });
        let ctx = context("openai");
        let mut req = request(
            "openai",
            Bytes::from_static(br#"{"messages":[{"role":"user","content":"hi"}]}"#),
            true,
        );
        req.response_format = Arc::from(response_format);
        let prepared = provider
            .prepare(req, auth.clone(), ctx.clone(), CancellationToken::new())
            .await
            .unwrap();
        let response = provider
            .execute(prepared, auth, ctx, CancellationToken::new())
            .await
            .unwrap();
        let body = response.body.collect().await.unwrap().to_bytes();
        let body = std::str::from_utf8(&body).unwrap();
        assert!(body.contains("partial"));
        assert!(body.contains(if response_format == "claude" {
            "event: message_stop"
        } else {
            "data: [DONE]"
        }));
        server.abort();
    }
}
