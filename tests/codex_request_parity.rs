use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use bytes::Bytes;
use oxyproxy_api::{
    core::{
        CredentialSnapshot, ExecutionRequest, PreparedExecution, RequestContext, ScopeSnapshot,
    },
    providers::codex::{CodexProvider, request_from_value},
    registry::catalog::Catalogs,
    transport::{Transport, TransportConfig},
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc};
use tokio_util::sync::CancellationToken;

const BASE: &str = "https://example.invalid/v1";
fn context() -> Arc<RequestContext> {
    Arc::new(RequestContext {
        request_id: uuid::Uuid::new_v4(),
        trace_id: "request-parity".into(),
        access: Default::default(),
        client_metadata: Default::default(),
        scope: ScopeSnapshot::default(),
        requested_model: "selected-alias".into(),
        route: "/v1/responses".into(),
        source_format: "openai-response".into(),
        target_format: "codex".into(),
        session_id: None,
        parent_session_id: None,
        execution_session_id: None,
        translation_hooks: None,
        caller_scope: "request-parity-caller".into(),
        client_key_hash: None,
        request_capture: None,
        http_log: None,
        plugin_nested_execution: None,
        antigravity_credits: false,
    })
}
fn credential() -> Arc<CredentialSnapshot> {
    Arc::new(CredentialSnapshot {
        id: "request-parity-credential".into(),
        provider: "codex".into(),
        attributes: BTreeMap::from([
            ("api_key".into(), "local-fixture".into()),
            ("base_url".into(), BASE.into()),
            ("websockets".into(), "true".into()),
        ]),
        ..Default::default()
    })
}
fn provider(compat: bool) -> CodexProvider {
    CodexProvider::new(
        Arc::new(Transport::new(TransportConfig::default()).unwrap()),
        None,
        None,
        Arc::new(
            json!({"disable-image-generation":true,"codex-api-key":[{"api-key":"local-fixture","base-url":BASE,"models":[{"name":"gpt-5.4","alias":"selected-alias","is-compat":compat}]}]}),
        ),
        Arc::new(Catalogs::embedded().unwrap()),
        None,
    )
}
fn request(body: Value) -> ExecutionRequest {
    request_from_value(
        "gpt-5.4",
        Bytes::from(body.to_string()),
        "openai-response".into(),
        "openai-response".into(),
        false,
    )
}
async fn prepared(
    compat: bool,
    req: ExecutionRequest,
    ctx: Arc<RequestContext>,
) -> PreparedExecution {
    provider(compat)
        .prepare(req, credential(), ctx, CancellationToken::new())
        .await
        .unwrap()
}
fn body(prepared: &PreparedExecution) -> Value {
    serde_json::from_slice(&prepared.translated_payload).unwrap()
}
fn signature() -> String {
    let mut raw = [0u8; 73];
    raw[0] = 0x80;
    URL_SAFE_NO_PAD.encode(raw)
}

#[tokio::test]
async fn native_reasoning_is_sanitized_on_http_ws_compact_and_count() {
    let signature = signature();
    for boundary in ["http", "ws", "compact", "count"] {
        let mut req = request(json!({"input":[
            {"type":"reasoning","id":"reasoning-id","content":[{"type":"reasoning_text","text":"portable summary"}],"encrypted_content":"not-a-native-signature"},
            {"type":"reasoning","encrypted_content":format!("gpt#{signature}.Router7")},
            {"type":"message","role":"user","content":"hello"}
        ]}));
        let mut ctx = (*context()).clone();
        match boundary {
            "ws" => ctx.target_format = "codex-websocket".into(),
            "compact" => req.path = "/v1/responses/compact".into(),
            "count" => req.operation = "count_tokens".into(),
            _ => {}
        }
        let result = prepared(false, req, Arc::new(ctx)).await;
        let out = body(&result);
        assert_eq!(out["input"][0]["content"], json!([]), "{boundary}");
        assert_eq!(
            out["input"][0]["summary"][0]["text"], "portable summary",
            "{boundary}"
        );
        assert!(
            out["input"][0].get("encrypted_content").is_none(),
            "{boundary}"
        );
        assert!(out["input"][0].get("id").is_none(), "{boundary}");
        assert_eq!(
            out["input"][1]["encrypted_content"], signature,
            "{boundary}"
        );
    }
}

#[tokio::test]
async fn selected_compat_policy_preserves_foreign_reasoning_without_weakening_native() {
    for compat in [false, true] {
        let result = prepared(compat, request(json!({"input":[{"type":"reasoning","content":[{"type":"reasoning_text","text":"third-party"}],"encrypted_content":"opaque-third-party"}]})), context()).await;
        let out = body(&result);
        if compat {
            assert_eq!(out["input"][0]["encrypted_content"], "opaque-third-party");
            assert_eq!(out["input"][0]["content"][0]["text"], "third-party");
        } else {
            assert!(out["input"][0].get("encrypted_content").is_none());
            assert_eq!(out["input"][0]["content"], json!([]));
        }
    }
}

#[tokio::test]
async fn lite_strips_search_history_but_standard_declares_tool() {
    for lite in [false, true] {
        let mut req = request(
            json!({"input":[{"type":"web_search_call","id":"old-search"},{"type":"message","role":"user","content":"hello"}]}),
        );
        if lite {
            req.headers.insert(
                "x-openai-internal-codex-responses-lite",
                "true".parse().unwrap(),
            );
        }
        let result = prepared(false, req, context()).await;
        let out = body(&result);
        assert_eq!(
            out["input"]
                .as_array()
                .unwrap()
                .iter()
                .any(|item| item["type"] == "web_search_call"),
            !lite
        );
        assert_eq!(
            out["tools"]
                .as_array()
                .is_some_and(|tools| tools.iter().any(|tool| tool["type"] == "web_search")),
            !lite
        );
    }
}

#[tokio::test]
async fn namespace_custom_schema_sanitization_includes_compact_and_preserves_data_literals() {
    for compact in [false, true] {
        let mut req = request(
            json!({"input":"hello","tools":[{"type":"namespace","name":"ns","tools":[{"type":"custom","name":"tool","parameters":{"type":"object","properties":{
                "nested":{"type":"array","uniqueItems":true,"items":{"type":"integer","maximum":18446744073709551615u64,"minimum":-9223372036854775808i64}},
                "pattern":{"type":"string","pattern":"\\p{Letter}+"},
                "valid":{"type":"string","pattern":"\\u0041"},
                "literal":{"const":{"uniqueItems":true,"maximum":18446744073709551615u64}},
                "choice":{"oneOf":[{"const":0},{"const":1},{"const":2},{"const":3},{"const":4},{"const":5},{"const":6},{"const":7}]}
            }}}]}]}),
        );
        if compact {
            req.path = "/v1/responses/compact".into();
        }
        let result = prepared(false, req, context()).await;
        let out = body(&result);
        let properties = &out["tools"][0]["tools"][0]["parameters"]["properties"];
        assert!(properties["nested"].get("uniqueItems").is_none());
        assert!(properties["nested"]["items"].get("maximum").is_none());
        assert_eq!(properties["nested"]["items"]["minimum"], json!(i64::MIN));
        assert!(properties["pattern"].get("pattern").is_none());
        assert_eq!(properties["valid"]["pattern"], "\\u0041");
        assert_eq!(properties["literal"]["const"]["uniqueItems"], true);
        assert_eq!(
            properties["choice"]["enum"],
            json!([0, 1, 2, 3, 4, 5, 6, 7])
        );
        assert!(properties["choice"].get("oneOf").is_none());
    }
}

#[tokio::test]
async fn final_effort_metadata_follows_last_configuration_update() {
    let result = prepared(false, request(json!({"reasoning":{"effort":"low"},"input":[{"type":"configuration_update","reasoning":{"effort":"medium"}},{"type":"message","role":"user","content":"hello"},{"type":"configuration_update","reasoning":{"effort":"high"}}]})), context()).await;
    assert_eq!(result.metadata["reasoning_effort"], "high");
}

#[tokio::test]
async fn portable_capsule_expands_on_native_and_compat_boundaries() {
    let capsule_response = oxyproxy_api::providers::openai::compaction::response("gpt-5.4", &Bytes::from(json!({"status":"completed","output":[{"type":"message","content":[{"type":"output_text","text":"saved context"}]}]}).to_string()), false).unwrap();
    let capsule: Value = serde_json::from_slice(&capsule_response).unwrap();
    for compat in [false, true] {
        for boundary in ["http", "ws", "compact", "count"] {
            let mut req = request(
                json!({"input":[capsule["output"][0].clone(),{"type":"message","role":"user","content":"continue"}]}),
            );
            let mut ctx = (*context()).clone();
            match boundary {
                "ws" => ctx.target_format = "codex-websocket".into(),
                "compact" => req.path = "/v1/responses/compact".into(),
                "count" => req.operation = "count_tokens".into(),
                _ => {}
            }
            let result = prepared(compat, req, Arc::new(ctx)).await;
            assert_eq!(
                body(&result)["input"][0]["content"][0]["text"],
                "Context summary from previous turns:\nsaved context"
            );
        }
    }
}

#[tokio::test]
async fn compatible_trigger_uses_summary_http_request_and_rejects_incremental_source() {
    let input = json!({"input":[{"type":"message","role":"user","content":"conversation"},{"type":"compaction_trigger"}]});
    for streaming in [false, true] {
        let mut req = request(input.clone());
        req.stream = streaming;
        let mut ctx = (*context()).clone();
        ctx.target_format = "codex-websocket".into();
        let result = prepared(true, req, Arc::new(ctx)).await;
        assert!(!result.stream);
        assert_eq!(result.request.url.scheme(), "https");
        assert!(
            !body(&result)["input"]
                .as_array()
                .unwrap()
                .iter()
                .any(|item| item["type"] == "compaction_trigger")
        );
    }
    let mut invalid = input;
    invalid["previous_response_id"] = json!("prior-upstream");
    let error = provider(true)
        .prepare(
            request(invalid),
            credential(),
            context(),
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(error.status, http::StatusCode::BAD_REQUEST);
}
