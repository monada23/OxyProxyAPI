use bytes::Bytes;
use http::{HeaderMap, Method};
use oxyproxy_api::{
    core::{CredentialSnapshot, ExecutionRequest, RequestContext, ScopeSnapshot},
    providers::gemini::GeminiProvider,
    registry::catalog::Catalogs,
    transport::{Transport, TransportConfig},
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc};
use tokio_util::sync::CancellationToken;

fn context(source: &str, caller: &str, session: Option<&str>) -> Arc<RequestContext> {
    Arc::new(RequestContext {
        request_id: uuid::Uuid::new_v4(),
        trace_id: "google-execution-parity".into(),
        access: Default::default(),
        client_metadata: Default::default(),
        scope: ScopeSnapshot::default(),
        requested_model: "antigravity-gemini-3-pro".into(),
        route: "/v1/interactions".into(),
        source_format: source.into(),
        target_format: "interactions".into(),
        session_id: session.map(Into::into),
        parent_session_id: None,
        execution_session_id: None,
        translation_hooks: None,
        caller_scope: caller.into(),
        client_key_hash: None,
        request_capture: None,
        http_log: None,
        plugin_nested_execution: None,
        antigravity_credits: false,
    })
}

fn request(source: &str, value: Value) -> ExecutionRequest {
    let payload = Bytes::from(value.to_string());
    ExecutionRequest {
        model: "antigravity-gemini-3-pro".into(),
        payload: payload.clone(),
        original_payload: payload,
        source_format: source.into(),
        response_format: source.into(),
        stream: false,
        operation: "generate".into(),
        method: Method::POST,
        path: "/v1/interactions".into(),
        headers: HeaderMap::new(),
        query: vec![],
        metadata: BTreeMap::new(),
        proxy_override: Some("direct".into()),
    }
}

fn credential(id: &str, base: &str) -> Arc<CredentialSnapshot> {
    Arc::new(CredentialSnapshot {
        id: id.into(),
        provider: "gemini-interactions".into(),
        attributes: BTreeMap::from([
            ("api_key".into(), "loopback-key".into()),
            ("base_url".into(), base.into()),
        ]),
        ..Default::default()
    })
}

fn provider() -> GeminiProvider {
    GeminiProvider::new(
        Arc::new(Transport::new(TransportConfig::default()).unwrap()),
        Arc::new(json!({})),
        Arc::new(Catalogs::embedded().unwrap()),
        None,
    )
}

#[tokio::test]
async fn explicit_alt_is_query_encoded_for_gemini_vertex_and_aistudio() {
    for provider_name in ["gemini", "vertex", "aistudio"] {
        let mut req = request(
            "gemini",
            json!({"contents":[{"role":"user","parts":[{"text":"hi"}]}]}),
        );
        req.model = "gemini-2.5-flash".into();
        req.metadata
            .insert("alt".into(), json!("json; note=\"quoted & value\""));
        let mut upstream = (*credential(provider_name, "http://127.0.0.1:1")).clone();
        upstream.provider = provider_name.into();
        if provider_name == "vertex" {
            upstream
                .metadata
                .insert("project_id".into(), json!("project"));
        }
        let prepared = provider()
            .prepare(
                req,
                Arc::new(upstream),
                context("gemini", "caller", None),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert!(
            prepared
                .request
                .url
                .query_pairs()
                .any(|(key, value)| key == "$alt" && value == "json; note=\"quoted & value\"")
        );
    }
}

#[tokio::test]
async fn completed_tool_rounds_restore_only_matching_caller_credential_and_call_sets() {
    use axum::{
        Router,
        body::{Body, to_bytes},
        routing::post,
    };
    use oxyproxy_api::core::ExecutionObservation;
    let reply = json!({"id":"interaction-1","environment_id":"environment-1","status":"requires_action",
        "steps":[{"type":"function_call","id":"call-a","name":"lookup","arguments":{}}],
        "usage":{"input_tokens":3,"output_tokens":2,"total_tokens":5}});
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let app = Router::new().route(
        "/v1beta/interactions",
        post(move |body: Bytes| {
            let reply = reply.clone();
            async move {
                let body: Value = serde_json::from_slice(&body).unwrap();
                if body["stream"] == true {
                    Body::from(format!(
                        "event: interaction.completed\ndata: {}\n\n",
                        json!({"event_type":"interaction.completed","interaction":reply})
                    ))
                } else {
                    Body::from(reply.to_string())
                }
            }
        }),
    );
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let provider = provider();
    let credential = credential("credential-a", &base);
    for streaming in [false, true] {
        let session = uuid::Uuid::new_v4().to_string();
        let context = context("interactions", "caller-a", Some(&session));
        let mut initial = request(
            "interactions",
            json!({"input":[{"type":"user_input","content":[{"type":"text","text":"lookup"}]}],"stream":streaming}),
        );
        initial.stream = streaming;
        let observation = ExecutionObservation::default();
        let mut prepared = provider
            .prepare(
                initial,
                credential.clone(),
                context.clone(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        prepared.observation = Some(observation.clone());
        let response = provider
            .execute(
                prepared,
                credential.clone(),
                context.clone(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        to_bytes(response.body, usize::MAX).await.unwrap();
        let observed = observation.take();
        assert!(observed.terminal);
        assert_eq!(observed.primary_detail.unwrap()["total_tokens"], 5);
        let suffix =
            json!({"input":[{"type":"function_result","call_id":"call-a","output":"found"}]});
        for (caller, credential_id, call, explicit, expected) in [
            (
                "caller-a",
                "credential-a",
                "call-a",
                None,
                Some("interaction-1"),
            ),
            ("caller-b", "credential-a", "call-a", None, None),
            ("caller-a", "credential-b", "call-a", None, None),
            ("caller-a", "credential-a", "call-b", None, None),
            ("caller-a", "credential-a", "call-a", Some(""), Some("")),
        ] {
            let mut body = suffix.clone();
            body["input"][0]["call_id"] = json!(call);
            if let Some(explicit) = explicit {
                body["previous_interaction_id"] = json!(explicit);
            }
            let mut upstream = (*credential).clone();
            upstream.id = credential_id.into();
            let prepared = provider
                .prepare(
                    request("interactions", body),
                    Arc::new(upstream),
                    context_for_followup(caller, &session),
                    CancellationToken::new(),
                )
                .await
                .unwrap();
            let outgoing: Value = serde_json::from_slice(&prepared.request.body).unwrap();
            assert_eq!(outgoing["previous_interaction_id"].as_str(), expected);
            if expected == Some("interaction-1") {
                assert_eq!(outgoing["environment_id"], "environment-1");
            }
        }
    }
    server.abort();
}

fn context_for_followup(caller: &str, session: &str) -> Arc<RequestContext> {
    context("interactions", caller, Some(session))
}

#[tokio::test]
async fn agent_envelopes_and_vertex_tool_wire_ids_follow_native_protocol() {
    let provider = provider();
    for streaming in [false, true] {
        let mut req = request(
            "interactions",
            json!({"agent":"research-agent","input":"research","stream":streaming}),
        );
        req.stream = streaming;
        let prepared = provider
            .prepare(
                req,
                credential("agent", "http://127.0.0.1:1"),
                context("interactions", "caller", None),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let outgoing: Value = serde_json::from_slice(&prepared.request.body).unwrap();
        assert_eq!(outgoing["agent"], "research-agent");
        assert!(outgoing.get("model").is_none());
    }
    let mut upstream = (*credential("vertex", "http://127.0.0.1:1")).clone();
    upstream.provider = "vertex".into();
    let body = json!({"messages":[{"role":"user","content":"lookup"},
        {"role":"assistant","tool_calls":[{"id":"call-a","type":"function","function":{"name":"lookup","arguments":"{\"id\":\"opaque\"}"}}]},
        {"role":"tool","tool_call_id":"call-a","content":"result"}]});
    let mut req = request("openai", body);
    req.model = "gemini-2.5-flash".into();
    let prepared = provider
        .prepare(
            req,
            Arc::new(upstream),
            context("openai", "caller", None),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let outgoing: Value = serde_json::from_slice(&prepared.request.body).unwrap();
    let parts: Vec<_> = outgoing["contents"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|turn| turn["parts"].as_array().unwrap())
        .collect();
    let call = parts
        .iter()
        .find_map(|part| part.get("functionCall"))
        .unwrap();
    assert!(call.get("id").is_none());
    assert_eq!(call["args"]["id"], "opaque");
    assert!(
        parts
            .iter()
            .find_map(|part| part.get("functionResponse"))
            .unwrap()
            .get("id")
            .is_none()
    );
}
