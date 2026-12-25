use axum::{
    body::{Body, to_bytes},
    middleware,
};
use http::{HeaderMap, HeaderValue, Request, StatusCode};
use oxyproxy_api::{
    core::{CredentialId, ScopeSnapshot},
    http::{
        common,
        public::{
            basic_routes,
            completions::{completions_request, completions_response, completions_stream_chunk},
            sse::{SseDecoder, event_data},
        },
    },
    registry::{ModelInfo, ModelRegistry, model_projection},
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashSet},
    sync::Arc,
    time::{Duration, Instant},
};
use tower::ServiceExt;

#[tokio::test]
async fn public_basics_match_go_oracle() {
    let fixtures: Value =
        serde_json::from_str(include_str!("fixtures/compat/public-basics.json")).unwrap();
    let app = basic_routes().layer(middleware::from_fn(common::cors));
    for fixture in fixtures.as_array().unwrap() {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(fixture["method"].as_str().unwrap())
                    .uri(fixture["path"].as_str().unwrap())
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status().as_u16() as u64, fixture["status"]);
        for (name, values) in fixture["headers"].as_object().unwrap() {
            let actual: Vec<_> = response
                .headers()
                .get_all(name)
                .iter()
                .map(|v| v.to_str().unwrap())
                .collect();
            let expected: Vec<_> = values
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_str().unwrap())
                .collect();
            assert_eq!(actual, expected, "{name}");
        }
        let body = to_bytes(response.into_body(), 4096).await.unwrap();
        if fixture["method"] == "HEAD" {
            assert!(body.is_empty());
        } else {
            assert_eq!(
                serde_json::from_slice::<Value>(&body).unwrap(),
                serde_json::from_str::<Value>(fixture["body"].as_str().unwrap()).unwrap()
            );
        }
    }
}

#[test]
fn completions_match_go_oracle() {
    let fixtures: Value =
        serde_json::from_str(include_str!("fixtures/compat/completions.json")).unwrap();
    for fixture in fixtures["requests"].as_array().unwrap() {
        assert_eq!(completions_request(&fixture["input"]), fixture["output"]);
    }
    for fixture in fixtures["responses"].as_array().unwrap() {
        assert_eq!(completions_response(&fixture["input"]), fixture["output"]);
    }
    for fixture in fixtures["streams"].as_array().unwrap() {
        assert_eq!(
            completions_stream_chunk(&fixture["input"]),
            if fixture["output"].is_null() {
                None
            } else {
                Some(fixture["output"].clone())
            }
        );
    }
}

#[test]
fn stream_frames_preserve_partial_writes_and_multiline_data() {
    let mut decoder = SseDecoder::default();
    let input =
        b"event: response.output_text.delta\r\ndata: first\r\ndata: second\r\n\r\ndata: [DONE]\n\n";
    let mut frames = Vec::new();
    for part in input.chunks(3) {
        decoder.push(part);
        while let Some(frame) = decoder.next_frame() {
            frames.push(frame);
        }
    }
    assert_eq!(event_data(&frames[0]), b"first\nsecond");
    assert_eq!(event_data(&frames[1]), b"[DONE]");
    assert_eq!(frames.concat(), input);
}

#[test]
fn proxy_response_filters_connection_scoped_and_preserves_multivalue_headers() {
    let mut headers = HeaderMap::new();
    for (name, value) in [
        ("connection", "x-upstream-secret"),
        ("x-upstream-secret", "hidden"),
        ("set-cookie", "token=hidden"),
        ("x-litellm-key", "hidden"),
        ("x-cpa-trace-id", "external"),
        ("retry-after", "0"),
        ("x-request-id", "one"),
        ("x-request-id", "two"),
    ] {
        headers.append(name, HeaderValue::from_static(value));
    }
    let filtered = common::filtered_upstream_headers(&headers);
    assert_eq!(filtered.len(), 3);
    assert_eq!(filtered["retry-after"], "0");
    assert_eq!(
        filtered
            .get_all("x-request-id")
            .iter()
            .map(|v| v.to_str().unwrap())
            .collect::<Vec<_>>(),
        ["one", "two"]
    );
    assert_eq!(
        common::error_body(StatusCode::TOO_MANY_REQUESTS, "slow down", false),
        json!({"error":{"message":"slow down","type":"rate_limit_error","code":"rate_limit_exceeded"}})
    );
}

#[test]
fn scoped_catalog_tracks_quota_recovery_and_registration_epochs() {
    let registry = ModelRegistry::default();
    let model = Arc::new(ModelInfo {
        id: Arc::from("model-m"),
        created: 123,
        owned_by: Arc::from("upstream"),
        metadata: BTreeMap::from([
            ("display_name".to_owned(), json!("Model M")),
            ("context_length".to_owned(), json!(100)),
        ]),
        ..Default::default()
    });
    let c1: CredentialId = Arc::from("credential-1");
    let c2: CredentialId = Arc::from("credential-2");
    let epoch = registry.register(
        c1.clone(),
        Arc::from("provider-1"),
        Arc::from([model.clone()]),
    );
    registry.register(
        c2.clone(),
        Arc::from("provider-2"),
        Arc::from([Arc::new(ModelInfo {
            metadata: BTreeMap::from([
                ("context_length".to_owned(), json!(200)),
                ("supports_web_search".to_owned(), json!(true)),
            ]),
            ..(*model).clone()
        })]),
    );
    let scope = ScopeSnapshot {
        providers: Some(Arc::new(HashSet::from([Arc::from("provider-1")]))),
        credentials: Some(Arc::new(HashSet::from([c1.clone(), c2.clone()]))),
    };
    let now = Instant::now();
    registry.suspend(
        c1.clone(),
        Arc::from("model-m"),
        Arc::from("quota"),
        Some(now + Duration::from_secs(30)),
    );
    let models = registry.available(&scope, now);
    assert_eq!(
        models.iter().map(|m| m.id.as_ref()).collect::<Vec<_>>(),
        ["model-m"]
    );
    assert_eq!(
        model_projection(&models[0], "claude")["display_name"],
        "Model M"
    );
    assert_eq!(
        model_projection(&models[0], "claude")["max_input_tokens"],
        100
    );
    assert_eq!(models[0].metadata.get("supports_web_search"), None);
    registry.unregister(&c2);
    let models = registry.available(&scope, now);
    assert_eq!(
        model_projection(&models[0], "claude")["max_input_tokens"],
        100
    );
    assert_eq!(models[0].metadata.get("supports_web_search"), None);
    let global = registry.available(&ScopeSnapshot::default(), now);
    assert_eq!(
        model_projection(&global[0], "claude")["max_input_tokens"],
        200
    );
    registry.suspend(
        c1.clone(),
        Arc::from("model-m"),
        Arc::from("disabled"),
        Some(now + Duration::from_secs(10)),
    );
    assert_eq!(
        registry
            .available(&scope, now + Duration::from_secs(11))
            .len(),
        1
    );
    registry.unregister(&c1);
    let fresh_epoch = registry.register(
        c1.clone(),
        Arc::from("provider-1"),
        Arc::from([Arc::new(ModelInfo {
            id: Arc::from("model-n"),
            ..Default::default()
        })]),
    );
    assert!(fresh_epoch > epoch);
    assert!(!registry.replace_fenced(&c1, epoch, Arc::from([])));
    assert_eq!(registry.available(&scope, now)[0].id.as_ref(), "model-n");
}

#[test]
fn protocol_errors_preserve_provider_details_and_compaction_signals() {
    use oxyproxy_api::http::public::errors::{claude_error, gemini_error};
    assert_eq!(
        gemini_error(
            StatusCode::BAD_GATEWAY,
            r#"[{"error":{"code":429,"message":"capacity","details":[{"retryDelay":"2s"}]}}]"#
        ),
        json!({"error":{"code":429,"message":"capacity","status":"RESOURCE_EXHAUSTED","details":[{"retryDelay":"2s"}]}})
    );
    assert_eq!(
        claude_error(
            StatusCode::BAD_REQUEST,
            r#"{"error":{"type":"invalid_request_error","message":"input token count (123) exceeds the maximum allowed"}}"#,
            None,
            false
        )["error"]["message"],
        "prompt is too long: input token count (123) exceeds the maximum allowed"
    );
    assert_eq!(
        claude_error(StatusCode::TOO_MANY_REQUESTS, "capacity", Some(65), false)["error"]["message"],
        "capacity (reset after 1m5s)"
    );
}

#[test]
fn protocol_catalogs_roundtrip_unicode_aliases_and_model_details() {
    use oxyproxy_api::http::public::models::{
        claude_catalog, gemini_catalog, resolve_claude_model, select_model_detail,
    };
    let catalog = claude_catalog(
        vec![
            json!({"id":"model-猫","display_name":"A"}),
            json!({"id":"claude-test","display_name":"B"}),
        ],
        false,
    );
    let id = catalog["data"][0]["id"].as_str().unwrap();
    assert_eq!(
        resolve_claude_model(&format!("{id}(high)")),
        "model-猫(high)"
    );
    assert_eq!(
        select_model_detail(&catalog, id).unwrap()["display_name"],
        "A"
    );
    assert_eq!(
        select_model_detail(&json!({"data":{}}), "missing")
            .unwrap_err()
            .0,
        StatusCode::BAD_GATEWAY
    );
    assert_eq!(
        select_model_detail(&json!({"models":"invalid"}), "missing")
            .unwrap_err()
            .0,
        StatusCode::BAD_GATEWAY
    );
    assert_eq!(catalog["first_id"], id);
    let gemini = gemini_catalog(vec![json!({"name":"model-m"})]);
    assert_eq!(
        gemini["models"][0],
        json!({"name":"models/model-m","displayName":"model-m","description":"model-m","supportedGenerationMethods":["generateContent"]})
    );
}

#[test]
fn catalog_aggregation_and_lookup_match_go_oracle() {
    use oxyproxy_api::registry::catalog::{Catalogs, parse_devin};
    let fixtures: Value =
        serde_json::from_str(include_str!("fixtures/compat/catalog.json")).unwrap();
    for fixture in fixtures["devin"].as_array().unwrap() {
        let models = parse_devin(&serde_json::to_vec(&fixture["input"]).unwrap()).unwrap();
        assert_eq!(serde_json::to_value(models).unwrap(), fixture["output"]);
    }
    let catalogs = Catalogs::embedded().unwrap();
    for fixture in fixtures["lookups"].as_array().unwrap() {
        let model = catalogs.lookup_in(
            fixture["id"].as_str().unwrap(),
            fixture["channel"].as_str().unwrap(),
        );
        assert_eq!(serde_json::to_value(model).unwrap(), fixture["output"]);
    }
    let before = catalogs.codex_snapshot();
    assert!(!catalogs.publish_codex(&before.0).unwrap());
    assert_eq!(catalogs.codex_snapshot().1, before.1);
    let mut general: Value =
        serde_json::from_slice(include_bytes!("../src/registry/models/models.json")).unwrap();
    general["gemini"][0]["display_name"] = Value::from("Updated Gemini");
    assert_eq!(
        catalogs
            .publish_general(&serde_json::to_vec(&general).unwrap())
            .unwrap(),
        ["gemini", "gemini-interactions"]
    );
    assert_eq!(
        catalogs.models("gemini")[0].metadata["display_name"],
        "Updated Gemini"
    );
}

#[test]
fn thinking_suffixes_and_capability_normalization_match_go_oracle() {
    use oxyproxy_api::translate::common::thinking::{
        ThinkingConfig, parse_suffix, suffix_config, validate,
    };
    let fixtures: Value =
        serde_json::from_str(include_str!("fixtures/compat/thinking-core.json")).unwrap();
    for fixture in fixtures["suffixes"].as_array().unwrap() {
        let suffix = parse_suffix(fixture["input"].as_str().unwrap());
        assert_eq!(suffix.model, fixture["model"].as_str().unwrap());
        assert_eq!(
            suffix.value.is_some(),
            fixture["has_suffix"].as_bool().unwrap()
        );
        assert_eq!(
            suffix.value.unwrap_or(""),
            fixture["suffix"].as_str().unwrap()
        );
        assert_eq!(
            serde_json::to_value(suffix_config(suffix.value.unwrap_or(""))).unwrap(),
            fixture["config"]
        );
    }
    for fixture in fixtures["validation"].as_array().unwrap() {
        let mut model: ModelInfo = serde_json::from_value(fixture["model"].clone()).unwrap();
        model.user_defined = fixture["user_defined"].as_bool().unwrap();
        let config: ThinkingConfig = serde_json::from_value(fixture["config"].clone()).unwrap();
        let result = validate(
            config,
            Some(&model),
            fixture["from"].as_str().unwrap(),
            fixture["to"].as_str().unwrap(),
            fixture["from_suffix"].as_bool().unwrap(),
        )
        .unwrap();
        assert_eq!(serde_json::to_value(result).unwrap(), fixture["output"]);
    }
    use oxyproxy_api::translate::common::thinking_fields::{
        collapse_updates, extract, extract_for_usage,
    };
    for fixture in fixtures["fields"].as_array().unwrap() {
        let format = fixture["format"].as_str().unwrap();
        assert_eq!(
            serde_json::to_value(extract(&fixture["input"], format)).unwrap(),
            fixture["config"]
        );
        assert_eq!(
            serde_json::to_value(extract_for_usage(&fixture["input"], format)).unwrap(),
            fixture["usage"]
        );
        let mut collapsed = fixture["input"].clone();
        collapse_updates(&mut collapsed, false);
        assert_eq!(collapsed, fixture["collapsed"]);
    }
    use oxyproxy_api::translate::common::summary::{
        SummaryConfig, apply as apply_summary, extract as extract_summary,
    };
    for fixture in fixtures["summaries"].as_array().unwrap() {
        let format = fixture["format"].as_str().unwrap();
        assert_eq!(
            serde_json::to_value(extract_summary(&fixture["input"], format, false)).unwrap(),
            fixture["extract"]
        );
        assert_eq!(
            serde_json::to_value(extract_summary(&fixture["input"], format, true)).unwrap(),
            fixture["explicit"]
        );
        let config: SummaryConfig = serde_json::from_value(fixture["config"].clone()).unwrap();
        let mut body = fixture["input"].clone();
        apply_summary(&mut body, format, "", None, &config);
        assert_eq!(body, fixture["output"]);
    }
}

#[test]
fn provider_thinking_mutations_match_go_oracle() {
    use oxyproxy_api::translate::common::{thinking::ThinkingConfig, thinking_apply};
    let fixtures: Value =
        serde_json::from_str(include_str!("fixtures/compat/thinking-apply.json")).unwrap();
    for fixture in fixtures.as_array().unwrap() {
        let mut model: ModelInfo = serde_json::from_value(fixture["model"].clone()).unwrap();
        model.user_defined = fixture["user_defined"].as_bool().unwrap();
        let config: ThinkingConfig = serde_json::from_value(fixture["config"].clone()).unwrap();
        let mut body = fixture["input"].clone();
        thinking_apply::apply(
            &mut body,
            fixture["provider"].as_str().unwrap(),
            &config,
            &model,
        );
        assert_eq!(
            body, fixture["output"],
            "provider={} model={} config={:?}",
            fixture["provider"], model.id, config
        );
    }
}

#[test]
fn thinking_pipeline_preserves_source_intent_and_native_timeline() {
    use oxyproxy_api::translate::common::{
        summary,
        thinking_pipeline::{self, ThinkingInput},
    };
    let fixtures: Value =
        serde_json::from_str(include_str!("fixtures/compat/thinking-pipeline.json")).unwrap();
    for fixture in fixtures.as_array().unwrap() {
        let mut model: ModelInfo = serde_json::from_value(fixture["model_info"].clone()).unwrap();
        model.user_defined = fixture["user_defined"].as_bool().unwrap();
        model.support_configuration_update = fixture["supports_updates"].as_bool().unwrap();
        let from = fixture["from"].as_str().unwrap();
        let to = fixture["to"].as_str().unwrap();
        let mut body = fixture["input"].clone();
        thinking_pipeline::apply(
            &mut body,
            ThinkingInput {
                model: fixture["model"].as_str().unwrap(),
                source_format: from,
                target_format: to,
                provider: to,
                model_info: Some(&model),
                source: Some(&fixture["source"]),
                summary: summary::translated(&fixture["source"], from, to),
                configuration_updates_changed: false,
            },
        )
        .unwrap();
        assert_eq!(
            body, fixture["output"],
            "model={} from={from} to={to}",
            model.id
        );
    }
}

#[test]
fn execution_observation_replaces_running_usage_and_retains_children() {
    use oxyproxy_api::core::ExecutionObservation;
    let observer = ExecutionObservation::default();
    let stream = observer.clone();
    stream.mark_accepted();
    stream.replace_primary_detail(json!({"input_tokens": 10}));
    stream.replace_primary_detail(json!({"input_tokens": 20}));
    let child = stream.publish_additional(
        "image-model".into(),
        "".into(),
        "images".into(),
        json!({"image_count": 1}),
    );
    let snapshot = observer.take();
    assert!(snapshot.accepted);
    assert_eq!(snapshot.terminal, false);
    assert_eq!(snapshot.primary_detail, Some(json!({"input_tokens": 20})));
    assert_eq!(snapshot.additional[0].execution_id, child);
    assert_eq!(snapshot.additional[0].detail, json!({"image_count": 1}));
    stream.mark_terminal();
    assert!(observer.take().terminal);
}

#[tokio::test]
async fn independent_inference_phases_retain_their_own_terminal_usage() {
    use oxyproxy_api::core::ExecutionObservation;
    let observer = ExecutionObservation::default();
    let draft = observer
        .begin_phase("draft-model".into(), "".into(), "generate".into())
        .await
        .unwrap();
    draft.observation.mark_accepted();
    draft
        .observation
        .replace_primary_detail(json!({"input_tokens": 10}));
    draft.observation.mark_terminal();
    let revision = observer
        .begin_phase(
            "revision-model".into(),
            "priority".into(),
            "generate".into(),
        )
        .await
        .unwrap();
    revision.observation.mark_accepted();
    revision
        .observation
        .replace_primary_detail(json!({"input_tokens": 20}));
    revision
        .observation
        .replace_primary_detail(json!({"input_tokens": 30}));
    revision.observation.mark_terminal();
    observer.select_primary(&revision).unwrap();
    let snapshot = observer.take();
    assert_eq!(snapshot.primary_phase, Some(revision.execution_id));
    let details: Vec<_> = snapshot
        .phases
        .into_iter()
        .map(|phase| {
            let usage = phase.observation.take();
            assert!(usage.accepted && usage.terminal);
            (phase.model.to_string(), usage.primary_detail.unwrap())
        })
        .collect();
    assert_eq!(
        details,
        vec![
            ("draft-model".into(), json!({"input_tokens": 10})),
            ("revision-model".into(), json!({"input_tokens": 30})),
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn execution_timing_retains_first_wire_byte_and_first_token_event() {
    use oxyproxy_api::core::ExecutionObservation;
    use std::time::Duration;
    let observer = ExecutionObservation::default();
    tokio::time::advance(Duration::from_millis(3)).await;
    observer.observe_first_byte();
    tokio::time::advance(Duration::from_millis(7)).await;
    observer.observe_token_event();
    tokio::time::advance(Duration::from_millis(20)).await;
    observer.observe_first_byte();
    observer.observe_token_event();
    let usage = observer.take();
    assert_eq!(usage.first_byte, Some(Duration::from_millis(3)));
    assert_eq!(usage.first_token_event, Some(Duration::from_millis(10)));
}

#[test]
fn payload_rules_match_go_oracle() {
    use oxyproxy_api::translate::common::payload::{self, PayloadInput};
    let fixtures: Value =
        serde_json::from_str(include_str!("fixtures/compat/payload.json")).unwrap();
    let catalogs = oxyproxy_api::registry::catalog::Catalogs::embedded().unwrap();
    for fixture in fixtures.as_array().unwrap() {
        let mut body = fixture["input"].clone();
        let mut headers = http::HeaderMap::new();
        for (name, values) in fixture["headers"].as_object().unwrap() {
            for value in values.as_array().unwrap() {
                headers.append(
                    http::header::HeaderName::from_bytes(name.as_bytes()).unwrap(),
                    value.as_str().unwrap().parse().unwrap(),
                );
            }
        }
        let changes = payload::apply(
            &mut body,
            PayloadInput {
                config: &fixture["config"],
                model: "model",
                requested_model: "alias(high)",
                source_model_ids: &[],
                protocol: fixture["protocol"].as_str().unwrap(),
                source_protocol: fixture["source_protocol"].as_str().unwrap(),
                target_executor: fixture["executor"].as_str().unwrap(),
                root: fixture["root"].as_str().unwrap(),
                original: fixture.get("original"),
                request_path: "/v1/chat/completions",
                headers: &headers,
                credential: None,
                catalogs: &catalogs,
                tracked_paths: &["tools", "tool_choice", "max_tokens", "messages"],
            },
        );
        assert_eq!(body, fixture["output"], "{}", fixture["name"]);
        let touched: std::collections::HashSet<String> = fixture["touched"]
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect();
        assert_eq!(
            changes.touched, touched,
            "{} tracked paths",
            fixture["name"]
        );
    }
}

#[test]
fn responses_framing_matches_go_at_each_chunk_boundary() {
    use oxyproxy_api::http::public::responses::ResponsesFramer;
    fn frames(bytes: &[u8]) -> Vec<(Vec<String>, Option<Value>)> {
        let mut decoder = SseDecoder::default();
        decoder.push(bytes);
        let mut result = Vec::new();
        while let Some(frame) = decoder.next_frame() {
            let fields = String::from_utf8_lossy(&frame)
                .lines()
                .filter(|line| !line.trim().is_empty() && !line.trim_start().starts_with("data:"))
                .map(str::to_owned)
                .collect();
            let data = event_data(&frame);
            result.push((
                fields,
                if data.is_empty() {
                    None
                } else {
                    Some(serde_json::from_slice(&data).unwrap_or_else(|_| {
                        Value::from(String::from_utf8_lossy(&data).into_owned())
                    }))
                },
            ));
        }
        if let Some(trailing) = decoder.finish() {
            assert!(
                trailing.iter().all(u8::is_ascii_whitespace),
                "unterminated emitted frame: {trailing:?}"
            );
        }
        result
    }
    let fixtures: Value =
        serde_json::from_str(include_str!("fixtures/compat/responses-framing.json")).unwrap();
    for fixture in fixtures.as_array().unwrap() {
        let mut framer = ResponsesFramer::new(fixture["codex"].as_bool().unwrap());
        let mut entire = Vec::new();
        for (index, chunk) in fixture["chunks"].as_array().unwrap().iter().enumerate() {
            let output = framer.push(chunk.as_str().unwrap().as_bytes()).concat();
            entire.extend_from_slice(&output);
            assert_eq!(
                frames(&output),
                frames(fixture["outputs"][index].as_str().unwrap().as_bytes()),
                "{} codex={} chunk={index}",
                fixture["name"],
                fixture["codex"]
            );
        }
        let flushed = framer.flush().concat();
        entire.extend_from_slice(&flushed);
        assert_eq!(
            frames(&flushed),
            frames(fixture["flush"].as_str().unwrap().as_bytes()),
            "{} flush",
            fixture["name"]
        );
        assert_eq!(
            framer.last_event,
            fixture["last_event"].as_str().unwrap(),
            "{} last",
            fixture["name"]
        );
        assert_eq!(
            framer.terminal_event,
            fixture["terminal_event"].as_str().unwrap(),
            "{} terminal",
            fixture["name"]
        );
        assert_eq!(
            framer.data_frames as u64,
            fixture["data_frames"].as_u64().unwrap(),
            "{} count",
            fixture["name"]
        );
        assert_eq!(
            framer
                .terminal_error
                .as_ref()
                .map(|error| u64::from(error.status.as_u16())),
            fixture.get("error_status").and_then(Value::as_u64),
            "{} status",
            fixture["name"]
        );
        if let Some(error) = &framer.terminal_error {
            let expected: Value =
                serde_json::from_str(fixture["error_text"].as_str().unwrap()).unwrap();
            let actual: Value = serde_json::from_str(&error.message).unwrap();
            assert_eq!(actual, expected, "{} safe error", fixture["name"]);
        }
        entire.extend_from_slice(&framer.finish(None).concat());
        assert_eq!(
            frames(&entire),
            frames(fixture["finished"].as_str().unwrap().as_bytes()),
            "{} final framing",
            fixture["name"]
        );
    }
}
