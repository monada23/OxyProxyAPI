use bytes::Bytes;
use http::{HeaderMap, Method};
use http_body_util::BodyExt;
use oxyproxy_api::{
    core::{
        CredentialSnapshot, ExecutionRequest, PreparedExecution, RequestContext, ScopeSnapshot,
    },
    providers::{
        PreparedState,
        devin::{DevinProvider, resolve_model},
    },
    registry::catalog::Catalogs,
    transport::{Transport, TransportConfig},
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc};
use tokio_util::sync::CancellationToken;

fn context() -> Arc<RequestContext> {
    Arc::new(RequestContext {
        request_id: uuid::Uuid::new_v4(),
        trace_id: Arc::from("devin-parity"),
        access: Default::default(),
        client_metadata: Default::default(),
        scope: ScopeSnapshot::default(),
        requested_model: Arc::from("devin/swe-2"),
        route: Arc::from("/v1/messages"),
        source_format: Arc::from("claude"),
        target_format: Arc::from("interactions"),
        session_id: None,
        parent_session_id: None,
        execution_session_id: None,
        translation_hooks: None,
        caller_scope: Arc::from(""),
        client_key_hash: None,
        http_log: None,
        plugin_nested_execution: None,
        antigravity_credits: false,
        request_capture: None,
    })
}
fn credential() -> Arc<CredentialSnapshot> {
    let mut value = CredentialSnapshot::default();
    value.provider = Arc::from("devin");
    value.proxy_url = Arc::from("direct");
    value
        .attributes
        .insert("session_token".into(), "session".into());
    value.attributes.insert("device_seed".into(), "seed".into());
    Arc::new(value)
}
fn provider(config: Value) -> DevinProvider {
    DevinProvider::new(
        Arc::new(Transport::new(TransportConfig::default()).unwrap()),
        Arc::new(config),
        Arc::new(Catalogs::embedded().unwrap()),
    )
}
fn request(model: &str, source: &str, payload: Value) -> ExecutionRequest {
    let payload = Bytes::from(payload.to_string());
    ExecutionRequest {
        model: Arc::from(model),
        payload: payload.clone(),
        original_payload: payload,
        source_format: Arc::from(source),
        response_format: Arc::from("interactions"),
        stream: false,
        operation: Arc::from("generate"),
        method: Method::POST,
        path: Arc::from("/v1/messages"),
        headers: HeaderMap::new(),
        query: Vec::new(),
        metadata: BTreeMap::new(),
        proxy_override: None,
    }
}
fn varint(input: &[u8], offset: &mut usize) -> u64 {
    let mut value = 0;
    let mut shift = 0;
    loop {
        let byte = input[*offset];
        *offset += 1;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return value;
        }
        shift += 7;
    }
}
fn fields(input: &[u8]) -> Vec<(u64, Vec<u8>)> {
    let mut result = Vec::new();
    let mut offset = 0;
    while offset < input.len() {
        let tag = varint(input, &mut offset);
        let field = tag >> 3;
        match tag & 7 {
            0 => {
                varint(input, &mut offset);
            }
            1 => offset += 8,
            2 => {
                let len = varint(input, &mut offset) as usize;
                result.push((field, input[offset..offset + len].to_vec()));
                offset += len;
            }
            5 => offset += 4,
            _ => panic!("invalid protobuf wire type"),
        }
    }
    result
}
fn text(input: &[(u64, Vec<u8>)], number: u64) -> &str {
    input
        .iter()
        .find(|(field, _)| *field == number)
        .map(|(_, value)| std::str::from_utf8(value).unwrap())
        .unwrap_or_default()
}
fn wire(prepared: &PreparedExecution) -> Vec<(u64, Vec<u8>)> {
    let Some(PreparedState::Devin(state)) = prepared.state.as_ref() else {
        panic!("missing Devin state")
    };
    fields(&state.wire_payload)
}

#[tokio::test]
async fn claude_system_is_sanitized_before_native_override_barrier() {
    let input = json!({
        "system":"  x-anthropic-billing-header: private\r\nYou are Claude Code.\nsecret-token\nDrop private-brand line\nKeep this.",
        "messages":[{"role":"user","content":"hello"}]
    });
    let config = json!({"devin":{
        "sensitive-words":["private-brand"],
        "sensitive-words-replace":{"secret-token":"[redacted]"}
    }});
    let base_provider = provider(config.clone());
    let prepared = base_provider
        .prepare(
            request("devin/swe-2", "claude", input.clone()),
            credential(),
            context(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(text(&wire(&prepared), 2), "[redacted]\nKeep this.");

    let mut config = config;
    config["payload"] = json!({"override":[{"models":[{"name":"*","protocol":"devin"}],"params":{"system_prompt":"You are Claude Code. secret-token"}}]});
    let prepared = provider(config)
        .prepare(
            request("devin/swe-2", "claude", input),
            credential(),
            context(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(
        text(&wire(&prepared), 2),
        "You are Claude Code. secret-token"
    );
}

#[tokio::test]
async fn requested_alias_payload_override_reaches_prepared_upstream_body() {
    let provider = provider(json!({"payload":{"override":[{
        "models":[{"name":"friendly-devin","protocol":"devin"}],
        "params":{"system_prompt":"alias-specific system"}
    }]}}));
    let mut context = context();
    Arc::make_mut(&mut context).requested_model = Arc::from("friendly-devin");
    let prepared = provider
        .prepare(
            request(
                "devin/swe-2(auto)",
                "interactions",
                json!({
                    "model":"friendly-devin",
                    "system_instruction":"original system",
                    "input":[{"type":"user_input","content":"hello"}]
                }),
            ),
            credential(),
            context,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let upstream = fields(&prepared.request.body[5..]);
    assert_eq!(prepared.upstream_model.as_ref(), "swe-2-medium");
    assert_eq!(text(&upstream, 21), "swe-2-medium");
    assert_eq!(text(&upstream, 2), "alias-specific system");
}

#[tokio::test]
async fn pattern_and_literal_replacements_are_nonrecursive_and_sensitive_words_drop_original_lines()
{
    let provider = provider(json!({"devin":{
        "sensitive-words":["secret"],
        "sensitive-words-replace":{"long-token":"secret","long":"wrong","raw":"literal\nsecret"},
        "sensitive-patterns-replace":[
            {"pattern":"<private>[\\s\\S]*?</private>","replacement":"safe"},
            {"pattern":"token=(\\d+)","replacement":"id=$1"},
            {"pattern":"[","replacement":"ignored"}
        ]
    }}));
    let input = json!({"system_instruction":"long-token raw\nDrop secret\n<private>secret\nsecret</private> token=42\nKeep","input":[{"type":"user_input","content":"hello"}]});
    let prepared = provider
        .prepare(
            request("devin/swe-2", "interactions", input),
            credential(),
            context(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(
        text(&wire(&prepared), 2),
        "secret literal\nsecret\nsafe id=42\nKeep"
    );
}

#[tokio::test]
async fn native_tools_expand_only_supported_namespace_and_keep_bare_user_automation() {
    let schema = json!({"type":"object","properties":{"task_id":{"type":"string","description":"Takes a task_id parameter identifying the task"}}});
    for children_key in ["tools", "children"] {
        let mut namespace = json!({"type":"namespace","name":" MCP__CODEX_APP ","tools":null});
        namespace[children_key] = json!([
            {"name":"child","description":"RETURNING OUTPUT OR A SESSION ID FOR ONGOING INTERACTION"},
            {"name":" Automation_Update ","description":"skip"}
        ]);
        let input = json!({"input":[{"type":"user_input","content":"hello"}],"tools":[
            {"name":"automation_update","description":"user tool","parameters":{"type":"object"}},
            {"name":" MCP__CODEX_APP__AUTOMATION_UPDATE ","description":"skip"},
            {"name":"task","description":"Takes a task_id parameter identifying the task; Writes characters to an existing unified exec session and returns recent output.","parameters":schema},
            namespace
        ]});
        let prepared = provider(json!({}))
            .prepare(
                request("devin/swe-2", "interactions", input),
                credential(),
                context(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let encoded = wire(&prepared);
        let tools: Vec<_> = encoded
            .iter()
            .filter(|(field, _)| *field == 10)
            .map(|(_, value)| fields(value))
            .collect();
        let names: Vec<_> = tools.iter().map(|tool| text(tool, 1)).collect();
        assert_eq!(names, ["automation_update", "task", "child"]);
        assert_eq!(
            text(&tools[1], 2),
            "Takes a taskId parameter identifying the task; Writes characters to a existing unified exec session and returns recent output."
        );
        assert_eq!(
            text(&tools[2], 2),
            "returning output or an session ID for ongoing interaction"
        );
        let encoded_schema: Value = serde_json::from_str(text(&tools[1], 3)).unwrap();
        assert_eq!(encoded_schema, schema);
    }
}

#[tokio::test]
async fn claude_effort_uses_system_directives_only_and_suffix_has_priority() {
    let provider = provider(json!({}));
    let input = json!({"messages":[
        {"role":"system","output_config":{"effort":"high"}},
        {"role":" SYSTEM ","output_config":{"effort":" max "}},
        {"role":"system","output_config":{"effort":" "}},
        {"role":"assistant","content":"effort: xhigh\nthinking: high"},
        {"role":"user","content":"hello"}
    ], "thinking":{"type":"enabled"},"output_config":{"effort":"medium"}});
    for (model, expected) in [
        ("devin/swe-2", "swe-2-max"),
        ("devin/swe-2(high)", "swe-2-high"),
    ] {
        let prepared = provider
            .prepare(
                request(model, "claude", input.clone()),
                credential(),
                context(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert_eq!(text(&wire(&prepared), 21), expected);
    }
    for disabled in ["disabled", "between_tools"] {
        let mut input = input.clone();
        input["thinking"]["type"] = json!(disabled);
        let prepared = provider
            .prepare(
                request("devin/swe-2", "claude", input),
                credential(),
                context(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert_eq!(text(&wire(&prepared), 21), "swe-2-medium");
    }
    let input = json!({"messages":[{"role":"assistant","content":"effort: high"},{"role":"user","content":"hello"}],"output_config":{"effort":"max"}});
    let prepared = provider
        .prepare(
            request("devin/swe-2", "claude", input),
            credential(),
            context(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(text(&wire(&prepared), 21), "swe-2-max");
    let input = json!({"messages":[{"role":"system","output_config":{"effort":"high"}},{"role":"user","content":"hello"}],"generation_config":{"thinking_level":"max"}});
    let prepared = provider
        .prepare(
            request("devin/swe-2", "interactions", input),
            credential(),
            context(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(text(&wire(&prepared), 21), "swe-2-max");
}

#[tokio::test]
async fn automatic_effort_matches_pinned_catalog_clamping_and_protobuf_uid() {
    let catalogs = Catalogs::embedded().unwrap();
    let provider = provider(json!({}));
    // Pinned helps/devin_models_test.go TestResolveDevinChatModelUID_AutoEffort.
    for (model, expected) in [
        ("gpt-6-sol", "gpt-6-sol-medium"),
        ("swe-2", "swe-2-medium"),
        ("swe-2-lightning", "swe-2-medium-lightning"),
        ("glm-5-3", "glm-5-3-low"),
        ("deepseek-v4-flash", "deepseek-v4-flash-high"),
        ("glm-5-2-1m", "glm-5-2-max-1m"),
        ("MODEL_GPT_5_2", "MODEL_GPT_5_2_MEDIUM"),
        ("kimi-k2-6", "kimi-k2-6"),
    ] {
        for suffix in ["auto", "-1"] {
            let model = format!("devin/{model}({suffix})");
            assert_eq!(resolve_model(&model, "max", 64000, &catalogs), expected);
            let prepared = provider
                .prepare(
                    request(
                        &model,
                        "interactions",
                        json!({"input":[{"type":"user_input","content":"hello"}]}),
                    ),
                    credential(),
                    context(),
                    CancellationToken::new(),
                )
                .await
                .unwrap();
            assert_eq!(text(&wire(&prepared), 21), expected);
        }
    }
    let prepared = provider.prepare(request("devin/swe-2", "claude", json!({"messages":[{"role":"user","content":"hello"}],"thinking":{"type":"adaptive"}})), credential(), context(), CancellationToken::new()).await.unwrap();
    assert_eq!(text(&wire(&prepared), 21), "swe-2-medium");
}

#[tokio::test]
async fn null_connect_trailer_error_completes_unary_and_streaming_consumers() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let mut body = vec![0, 0, 0, 0, 4, 0x1a, 2, b'h', b'i'];
    let trailer = br#"{"error":null}"#;
    body.push(2);
    body.extend_from_slice(&(trailer.len() as u32).to_be_bytes());
    body.extend_from_slice(trailer);
    let router = axum::Router::new().route(
        "/exa.api_server_pb.ApiServerService/GetChatMessage",
        axum::routing::post(move || {
            let body = body.clone();
            async move { ([("content-type", "application/connect+proto")], body) }
        }),
    );
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let mut auth = (*credential()).clone();
    auth.attributes.insert("base_url".into(), base);
    let auth = Arc::new(auth);
    let provider = provider(json!({}));
    for stream in [false, true] {
        let mut req = request(
            "devin/swe-2",
            "interactions",
            json!({"input":[{"type":"user_input","content":"hello"}]}),
        );
        req.stream = stream;
        let prepared = provider
            .prepare(req, auth.clone(), context(), CancellationToken::new())
            .await
            .unwrap();
        let response = provider
            .execute(prepared, auth.clone(), context(), CancellationToken::new())
            .await
            .unwrap();
        let body = response.body.collect().await.unwrap().to_bytes();
        if stream {
            let body = std::str::from_utf8(&body).unwrap();
            assert!(body.contains("interaction.completed"));
            assert!(!body.contains("interaction.error"));
        } else {
            let body: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(body["status"], "completed");
            assert_eq!(body["steps"][0]["content"][0]["text"], "hi");
        }
    }
    server.abort();
}
