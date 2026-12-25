use super::*;
use http_body_util::BodyExt;
use std::{
    collections::VecDeque,
    sync::atomic::{AtomicI64, Ordering},
};

const NOW: i64 = 1_700_000_000;

struct NativeMock {
    replies: VecDeque<(&'static str, StatusCode, Value)>,
    requests: Vec<PreparedRequest>,
}
struct Harness {
    provider: CopilotProvider,
    continuation: Arc<ContinuationState>,
    auth: Arc<CredentialSnapshot>,
    clock: Arc<AtomicI64>,
    native: Arc<Mutex<NativeMock>>,
}
impl Harness {
    fn new() -> Self {
        let clock = Arc::new(AtomicI64::new(NOW));
        let native = Arc::new(Mutex::new(NativeMock {
            replies: VecDeque::new(),
            requests: Vec::new(),
        }));
        let continuation: Arc<ContinuationState> = Arc::default();
        let mut provider = CopilotProvider::new_with_continuation_state(
            Arc::new(Transport::new(Default::default()).unwrap()),
            None,
            Arc::new(json!({})),
            Arc::new(Catalogs::embedded().unwrap()),
            None,
            continuation.clone(),
        )
        .with_clock({
            let clock = clock.clone();
            Arc::new(move || clock.load(Ordering::SeqCst))
        });
        provider
            .catalogs
            .publish_general(
                &serde_json::to_vec(&json!({"copilot":[
                    {"id":"gpt-4.1"},
                    {"id":"claude-opus-5"},
                    {"id":"claude-sonnet-5"},
                    {"id":"gpt-5.1-codex"}
                ]}))
                .unwrap(),
            )
            .unwrap();
        provider.http_mock = Some({
            let native = native.clone();
            Arc::new(move |request| {
                let mut native = native.lock().unwrap();
                let (path, status, body) = native
                    .replies
                    .pop_front()
                    .expect("unexpected outbound request");
                assert_eq!(request.url.path(), path);
                native.requests.push(request.clone());
                Ok(TransportResponse {
                    status,
                    headers: HeaderMap::new(),
                    body: Body::from(body.to_string()),
                })
            })
        });
        let auth = Arc::new(CredentialSnapshot {
            id: Arc::from("account-a"),
            provider: Arc::from("copilot"),
            metadata: BTreeMap::from([
                ("access_token".into(), json!("test-token")),
                (
                    "base_url".into(),
                    json!("https://api.individual.githubcopilot.com"),
                ),
            ]),
            ..Default::default()
        });
        let h = Self {
            provider,
            continuation,
            auth,
            clock,
            native,
        };
        h.install(&h.auth);
        h
    }
    fn replace_provider(&mut self) {
        let mut provider = CopilotProvider::new_with_continuation_state(
            self.provider.transport.clone(),
            self.provider.credentials.clone(),
            Arc::new(json!({"payload":{"default":[]}})),
            self.provider.catalogs.clone(),
            self.provider.home.clone(),
            self.continuation.clone(),
        )
        .with_clock(self.provider.clock.clone());
        provider.http_mock = self.provider.http_mock.clone();
        self.provider = provider;
        self.auth = Arc::new((*self.auth).clone());
        self.install(&self.auth);
    }
    fn home() -> Self {
        let mut h = Self::new();
        let catalog = h
            .provider
            .account_catalog(&h.auth, "copilot/fusion-high")
            .unwrap();
        Arc::make_mut(&mut h.auth).metadata.insert(
            "copilot_catalog".into(),
            json!({
                "auth_id": "account-a",
                "base_url": "https://api.individual.githubcopilot.com",
                "expires_at": NOW + 7200,
                "models": catalog.models,
                "fusion": {"tiers": catalog.tiers, "expires_at": NOW + 7200}
            }),
        );
        h.provider.home = Some(crate::home::HomeClient::new(
            crate::home::HomeConfig::new("127.0.0.1:1".into()),
            Arc::new(Transport::new(Default::default()).unwrap()),
        ));
        h
    }
    fn install(&self, auth: &CredentialSnapshot) {
        let mut catalog = Catalog::parse(
            &json!({"data":[
                {"id":"gpt-4.1","supported_endpoints":[catalog::CHAT]},
                {"id":"claude-opus-5","supported_endpoints":[catalog::CHAT]},
                {"id":"claude-sonnet-5","supported_endpoints":[catalog::MESSAGES]},
                {"id":"gpt-5.1-codex","supported_endpoints":[catalog::RESPONSES]}
            ]}),
            self.clock.load(Ordering::SeqCst),
        )
        .unwrap();
        catalog.tiers = vec![
            "balance".into(),
            "hydrafusion".into(),
            "hydrafusion-max".into(),
        ];
        catalog.auto_expires_at = catalog.expires_at;
        catalog.aliases.insert(
            "hydrafusion".into(),
            vec!["friendly-high".into(), "literal-high(high)".into()],
        );
        self.provider.install_catalog(auth, catalog);
    }
    fn reply(&self, path: &'static str, status: StatusCode, body: Value) {
        self.native
            .lock()
            .unwrap()
            .replies
            .push_back((path, status, body));
    }
    fn select(&self, model: &str, token: &str) {
        self.reply(
            "/model/fusion",
            StatusCode::OK,
            json!({
                "fusion_mode":"hydrafusion","plan_version":"2","fusion_pattern":"solo",
                "session":{"token":token,"expires_at":self.clock.load(Ordering::SeqCst)+120},
                "steps":[{"role":"generation","model_id":model}]
            }),
        );
    }
    async fn prepare(
        &self,
        source: &str,
        body: Value,
        auth: Arc<CredentialSnapshot>,
        context: Arc<RequestContext>,
    ) -> PreparedExecution {
        self.provider
            .prepare(
                request(source, body),
                auth,
                context,
                CancellationToken::new(),
            )
            .await
            .unwrap()
    }
    async fn deliver(
        &self,
        prepared: PreparedExecution,
        auth: Arc<CredentialSnapshot>,
        context: Arc<RequestContext>,
    ) -> Value {
        let response = self
            .provider
            .execute(prepared, auth, context, CancellationToken::new())
            .await
            .unwrap();
        serde_json::from_slice(&response.body.collect().await.unwrap().to_bytes()).unwrap()
    }
    fn done(&self) {
        assert!(
            self.native.lock().unwrap().replies.is_empty(),
            "unused native replies"
        );
    }
}
fn context(source: &str) -> Arc<RequestContext> {
    Arc::new(RequestContext {
        request_id: Uuid::new_v4(),
        trace_id: Arc::from("auto-regression"),
        access: Default::default(),
        client_metadata: Default::default(),
        scope: Default::default(),
        requested_model: Arc::from("copilot/fusion-high"),
        route: Arc::from("/v1/chat/completions"),
        source_format: Arc::from(source),
        target_format: Arc::from(""),
        session_id: Some(Arc::from("conversation")),
        execution_session_id: None,
        parent_session_id: None,
        translation_hooks: None,
        caller_scope: Arc::from("caller"),
        client_key_hash: None,
        http_log: None,
        plugin_nested_execution: None,
        antigravity_credits: false,
        request_capture: None,
    })
}
fn request(source: &str, body: Value) -> ExecutionRequest {
    let payload = Bytes::from(body.to_string());
    ExecutionRequest {
        model: Arc::from("copilot/fusion-high"),
        payload: payload.clone(),
        original_payload: payload,
        source_format: Arc::from(source),
        response_format: Arc::from(source),
        stream: false,
        operation: Arc::from("generate"),
        method: Method::POST,
        path: Arc::from("/v1/chat/completions"),
        headers: HeaderMap::new(),
        query: Vec::new(),
        metadata: BTreeMap::new(),
        proxy_override: None,
    }
}
fn state(prepared: &PreparedExecution) -> Arc<PreparedState> {
    match prepared.state.as_ref().unwrap() {
        crate::providers::PreparedState::Copilot(state) => state.clone(),
        _ => panic!("not a Copilot request"),
    }
}
fn prompt(text: &str) -> Value {
    json!({"messages":[{"role":"user","content":text}]})
}
fn tool_reply() -> Value {
    json!({"id":"chat","object":"chat.completion","choices":[{"index":0,"finish_reason":"tool_calls",
        "message":{"role":"assistant","content":null,"tool_calls":[{"id":"duplicate","type":"function","function":{"name":"lookup","arguments":"{}"}}]}}],
        "usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}})
}

#[tokio::test]
async fn fusion_publishes_reviewer_first_and_delivered_phase_last() {
    let reply = |content: &str, tokens: u64| {
        json!({
            "choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":content}}],
            "usage":{"prompt_tokens":tokens,"completion_tokens":1,"total_tokens":tokens+1}
        })
    };
    let review = (Some(20), false, None);
    let draft = (Some(10), true, None);
    for (revision, delivered, expected) in [
        (None, "draft", vec![review, draft]),
        (
            Some(StatusCode::OK),
            "revision",
            vec![review, (Some(10), false, None), (Some(30), true, None)],
        ),
        (
            Some(StatusCode::BAD_GATEWAY),
            "draft",
            vec![review, (None, false, Some(StatusCode::BAD_GATEWAY)), draft],
        ),
    ] {
        let h = Harness::new();
        let ctx = context("openai");
        h.reply(
            "/model/fusion",
            StatusCode::OK,
            json!({
                "fusion_mode":"hydrafusion","plan_version":"2","fusion_pattern":"critique",
                "session":{"token":"fusion-token","expires_at":NOW+120},
                "steps":[
                    {"role":"draft","model_id":"gpt-4.1"},
                    {"role":"critic","model_id":"gpt-4.1"},
                    {"role":"revision","model_id":"gpt-4.1"}
                ]
            }),
        );
        let mut prepared = h
            .prepare("openai", prompt("check"), h.auth.clone(), ctx.clone())
            .await;
        let observation = crate::core::ExecutionObservation::default();
        prepared.observation = Some(observation.clone());
        h.reply(catalog::CHAT, StatusCode::OK, reply("draft", 10));
        let verdict = if revision.is_some() {
            json!({"assessment":"revise","feedback":"Correct it","defect":{"target":"draft","evidence":"missing step"}})
        } else {
            json!({"assessment":"approve","feedback":"Correct","defect":null})
        };
        h.reply(
            catalog::CHAT,
            StatusCode::OK,
            reply(&verdict.to_string(), 20),
        );
        if let Some(status) = revision {
            let body = if status.is_success() {
                reply("revision", 30)
            } else {
                json!({"error":{"message":"revision failed"}})
            };
            h.reply(catalog::CHAT, status, body);
        }
        let response = h.deliver(prepared, h.auth.clone(), ctx).await;
        assert_eq!(response["choices"][0]["message"]["content"], delivered);
        let observed = observation.take();
        let phases: Vec<_> = observed
            .phases
            .iter()
            .map(|phase| {
                let usage = phase.observation.take();
                (
                    usage
                        .primary_detail
                        .and_then(|detail| detail["input_tokens"].as_u64()),
                    Some(phase.execution_id) == observed.primary_phase,
                    usage.failure.map(|error| error.status),
                )
            })
            .collect();
        assert_eq!(phases, expected);
        h.done();
    }
}

#[tokio::test]
async fn home_auto_and_fusion_usage_qualifies_physical_model_without_changing_outbound() {
    for home in [false, true] {
        for model in [
            "copilot/fusion-standard",
            "copilot/fusion-standard(high)",
            "copilot/fusion-high",
            "copilot/fusion-high(high)",
        ] {
            let h = if home {
                Harness::home()
            } else {
                Harness::new()
            };
            let mut req = request("openai", prompt("hello"));
            req.model = Arc::from(model);
            let mut ctx = (*context("openai")).clone();
            ctx.requested_model = Arc::from("client-alias(high)");
            let ctx = Arc::new(ctx);
            if model.starts_with("copilot/fusion-standard") {
                h.reply(
                    "/auto",
                    StatusCode::OK,
                    json!({
                        "session_token":"auto-token", "expires_at":NOW+120,
                        "selected_model":{"id":"gpt-4.1","supported_endpoints":[catalog::CHAT]}
                    }),
                );
            } else {
                h.select("gpt-4.1", "fusion-token");
            }
            let route = h
                .provider
                .plan_auto(
                    &mut req,
                    h.auth.clone(),
                    &ctx,
                    catalog::tier(crate::translate::common::thinking::parse_suffix(model).model),
                    &CancellationToken::new(),
                    true,
                )
                .await
                .unwrap();
            let plan = h.provider.auto.request_plan(ctx.request_id).unwrap();
            let mut prepared = h
                .provider
                .prepare_route(
                    req,
                    h.auth.clone(),
                    ctx.clone(),
                    CancellationToken::new(),
                    route,
                    Some(plan),
                )
                .await
                .unwrap();
            assert_eq!(prepared.upstream_model.as_ref(), "gpt-4.1");
            assert_eq!(
                serde_json::from_slice::<Value>(&prepared.request.body).unwrap()["model"],
                "gpt-4.1"
            );
            if home {
                assert_eq!(prepared.metadata["usage_model"], "copilot/gpt-4.1");
                assert_eq!(
                    prepared.metadata["home_result_model"],
                    crate::translate::common::thinking::parse_suffix(model).model
                );
            } else {
                assert_eq!(prepared.metadata["usage_model"], "gpt-4.1");
                assert!(!prepared.metadata.contains_key("home_result_model"));
            }
            let observation = crate::core::ExecutionObservation::default();
            prepared.observation = Some(observation.clone());
            h.reply(catalog::CHAT, StatusCode::OK, json!({
                "id":"reply","choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":"hello"}}],
                "usage":{"prompt_tokens":2,"completion_tokens":1,"total_tokens":3}
            }));
            h.deliver(prepared, h.auth.clone(), ctx).await;
            let observed = observation.take();
            assert_eq!(observed.phases.len(), 1);
            assert_eq!(
                observed.phases[0].model.as_ref(),
                if home { "copilot/gpt-4.1" } else { "gpt-4.1" }
            );
            h.done();
        }
    }
}

#[tokio::test]
async fn ordinary_usage_preserves_executor_model_and_strips_only_thinking_suffix() {
    for home in [false, true] {
        for model in ["copilot/gpt-4.1", "copilot/gpt-4.1(high)", "gpt-4.1(high)"] {
            let h = if home {
                Harness::home()
            } else {
                Harness::new()
            };
            let mut req = request("openai", prompt("hello"));
            req.model = Arc::from(model);
            req.metadata.insert("usage_model".into(), json!("stale"));
            req.metadata
                .insert("home_result_model".into(), json!("stale"));
            let mut ctx = (*context("openai")).clone();
            ctx.requested_model = Arc::from("client-alias(high)");
            let ctx = Arc::new(ctx);
            let route = h
                .provider
                .resolve_route(
                    &h.auth,
                    crate::translate::common::thinking::parse_suffix(model).model,
                )
                .unwrap();
            let prepared = h
                .provider
                .prepare_route(
                    req,
                    h.auth.clone(),
                    ctx.clone(),
                    CancellationToken::new(),
                    route,
                    None,
                )
                .await
                .unwrap();
            assert_eq!(
                prepared.metadata["usage_model"],
                crate::translate::common::thinking::parse_suffix(model).model
            );
            assert!(!prepared.metadata.contains_key("home_result_model"));
            assert_eq!(prepared.upstream_model.as_ref(), "gpt-4.1");
            assert_eq!(
                serde_json::from_slice::<Value>(&prepared.request.body).unwrap()["model"],
                "gpt-4.1"
            );
            h.reply(catalog::CHAT, StatusCode::OK, json!({
                "id":"reply","choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":"hello"}}],
                "usage":{"prompt_tokens":2,"completion_tokens":1,"total_tokens":3}
            }));
            let response = h.deliver(prepared, h.auth.clone(), ctx).await;
            assert_eq!(response["choices"][0]["message"]["content"], "hello");
            h.done();
        }
    }
}

#[tokio::test]
async fn provider_replacement_preserves_ordinary_and_fusion_tool_turns() {
    for model in ["copilot/gpt-4.1", "copilot/fusion-high"] {
        let mut h = Harness::new();
        let ctx = context("openai");
        let mut first = request("openai", prompt("search"));
        first.model = Arc::from(model);
        if model == "copilot/fusion-high" {
            h.select("gpt-4.1", "original-token");
        }
        let prepared = h
            .provider
            .prepare(first, h.auth.clone(), ctx.clone(), CancellationToken::new())
            .await
            .unwrap();
        let parent = state(&prepared);
        h.reply(catalog::CHAT, StatusCode::OK, tool_reply());
        h.deliver(prepared, h.auth.clone(), ctx).await;

        h.replace_provider();
        let ctx = context("openai");
        let mut next = request(
            "openai",
            json!({"messages":[
                {"role":"user","content":"search"},
                tool_reply()["choices"][0]["message"],
                {"role":"tool","tool_call_id":"duplicate","content":"found"}
            ]}),
        );
        next.model = Arc::from(model);
        let isolated = CopilotProvider::new(
            h.provider.transport.clone(),
            None,
            h.provider.config.clone(),
            h.provider.catalogs.clone(),
            None,
        );
        if parent.plan.is_some() {
            assert_eq!(h.provider.continuation_auth(&next, &ctx), h.auth.id);
            assert!(isolated.continuation_auth(&next, &ctx).is_empty());
        }
        let prepared = h
            .provider
            .prepare(next, h.auth.clone(), ctx.clone(), CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(state(&prepared).turn, parent.turn);
        if parent.plan.is_some() {
            assert_eq!(
                prepared.request.headers["copilot-session-token"],
                "original-token"
            );
        }
        h.reply(catalog::CHAT, StatusCode::OK, json!({"id":"final","object":"chat.completion","choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":"found it"}}]}));
        let response = h.deliver(prepared, h.auth.clone(), ctx).await;
        assert_eq!(response["choices"][0]["message"]["content"], "found it");
        h.done();
    }
}

#[tokio::test]
async fn provider_replacement_preserves_response_history_and_account_pinning() {
    let mut h = Harness::new();
    h.select("gpt-5.1-codex", "response-token");
    let ctx = context("openai-response");
    let prepared = h
        .prepare(
            "openai-response",
            json!({"input":"first"}),
            h.auth.clone(),
            ctx.clone(),
        )
        .await;
    h.reply(catalog::RESPONSES, StatusCode::OK, json!({"id":"saved-response","object":"response","status":"completed",
        "output":[{"type":"message","role":"assistant","id":"saved-item","content":[{"type":"output_text","text":"saved answer","annotations":[]}]}],
        "usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}));
    h.deliver(prepared, h.auth.clone(), ctx).await;

    for body in [
        json!({"previous_response_id":"saved-response","input":"next"}),
        json!({"input":[{"type":"item_reference","id":"saved-item"},{"role":"user","content":"next"}]}),
    ] {
        h.replace_provider();
        let ctx = context("openai-response");
        let next = request("openai-response", body);
        let isolated = CopilotProvider::new(
            h.provider.transport.clone(),
            None,
            h.provider.config.clone(),
            h.provider.catalogs.clone(),
            None,
        );
        assert_eq!(h.provider.continuation_auth(&next, &ctx), h.auth.id);
        assert!(isolated.continuation_auth(&next, &ctx).is_empty());
        h.select("gpt-5.1-codex", "next-token");
        let prepared = h
            .provider
            .prepare(next, h.auth.clone(), ctx.clone(), CancellationToken::new())
            .await
            .unwrap();
        let wire: Value = serde_json::from_slice(&prepared.request.body).unwrap();
        assert!(wire.get("previous_response_id").is_none());
        assert!(wire["input"].as_array().unwrap().iter().any(|item| {
            item["content"]
                .as_array()
                .is_some_and(|content| content.iter().any(|part| part["text"] == "saved answer"))
        }));
        h.reply(catalog::RESPONSES, StatusCode::OK, json!({"id":"next-response","object":"response","status":"completed",
            "output":[{"type":"message","role":"assistant","id":"next-item","content":[{"type":"output_text","text":"continued","annotations":[]}]}],
            "usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}));
        let response = h.deliver(prepared, h.auth.clone(), ctx).await;
        assert_eq!(response["output"][0]["content"][0]["text"], "continued");
        h.done();
    }
}

#[tokio::test]
async fn home_route_rejections_mark_actual_candidate_for_failure_feedback() {
    for home in [false, true] {
        for (model, path) in [
            ("copilot/fusion-standard(high)", "/auto"),
            ("copilot/fusion-high(high)", "/model/fusion"),
        ] {
            for status in [
                StatusCode::UNAUTHORIZED,
                StatusCode::PAYMENT_REQUIRED,
                StatusCode::FORBIDDEN,
                StatusCode::TOO_MANY_REQUESTS,
            ] {
                let h = if home {
                    Harness::home()
                } else {
                    Harness::new()
                };
                let body =
                    json!({"error":{"message":"route rejected","code":"credential_rejected"}});
                h.reply(path, status, body.clone());
                let mut req = request("openai", prompt("hello"));
                req.model = Arc::from(model);
                let error = h
                    .provider
                    .plan_request_route(
                        &mut req,
                        h.auth.clone(),
                        context("openai"),
                        CancellationToken::new(),
                    )
                    .await
                    .unwrap_err();
                assert_eq!(error.status, status);
                assert_eq!(serde_json::from_slice::<Value>(&error.body).unwrap(), body);
                assert_eq!(
                    req.metadata
                        .get("copilot.route_selection_failed")
                        .and_then(Value::as_bool),
                    home.then_some(true)
                );
                if home {
                    assert_eq!(
                        req.metadata["home_result_model"],
                        crate::translate::common::thinking::parse_suffix(model).model
                    );
                } else {
                    assert!(!req.metadata.contains_key("home_result_model"));
                }
                assert!(!req.metadata.contains_key("usage_model"));
                assert!(!req.metadata.contains_key("copilot.route"));
                assert_eq!(h.native.lock().unwrap().requests.len(), 1);
                h.done();
            }
        }
    }
}

#[tokio::test]
async fn usage_effort_follows_translated_outbound_request() {
    let h = Harness::new();
    let mut catalog = Catalog::parse(&json!({"data":[{"id":"gpt-5.1-codex","supported_endpoints":[catalog::RESPONSES],"capabilities":{"supports":{"reasoning_effort":["low","medium","high"]}}}]}), NOW).unwrap();
    catalog.tiers = vec!["hydrafusion".into()];
    catalog.auto_expires_at = catalog.expires_at;
    h.provider.install_catalog(&h.auth, catalog);
    for effort in ["low", "high"] {
        let context = context("openai");
        let mut body = prompt(effort);
        body["reasoning_effort"] = json!(effort);
        h.select("gpt-5.1-codex", effort);
        let mut prepared = h
            .prepare("openai", body, h.auth.clone(), context.clone())
            .await;
        let observation = crate::core::ExecutionObservation::default();
        prepared.observation = Some(observation.clone());
        h.reply(catalog::RESPONSES, StatusCode::OK, json!({"id":effort,"object":"response","status":"completed","output":[],"usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}));
        h.deliver(prepared, h.auth.clone(), context).await;
        let wire: Value =
            serde_json::from_slice(&h.native.lock().unwrap().requests.last().unwrap().body)
                .unwrap();
        assert_eq!(
            observation.take().phases[0]
                .observation
                .take()
                .reasoning_effort
                .as_deref(),
            wire.pointer("/reasoning/effort").and_then(Value::as_str)
        );
        assert_eq!(wire["reasoning"]["effort"], effort);
    }
    h.done();
}

#[tokio::test]
async fn parallel_duplicate_calls_follow_history_and_reject_unmatched_ambiguity() {
    let h = Harness::new();
    let mut parents = Vec::new();
    for (user, model, token) in [
        ("branch-a", "gpt-4.1", "token-a"),
        ("branch-b", "claude-opus-5", "token-b"),
    ] {
        h.select(model, token);
        let context = context("openai");
        let prepared = h
            .prepare("openai", prompt(user), h.auth.clone(), context.clone())
            .await;
        parents.push(state(&prepared));
        h.reply(catalog::CHAT, StatusCode::OK, tool_reply());
        h.deliver(prepared, h.auth.clone(), context).await;
    }
    for i in [1, 0] {
        let body = json!({"messages":[
            {"role":"user","content":if i == 0 {"branch-a"} else {"branch-b"}},
            tool_reply()["choices"][0]["message"],
            {"role":"tool","tool_call_id":"duplicate","content":"found"}
        ]});
        assert_eq!(
            h.provider
                .continuation_auth(&request("openai", body.clone()), &context("openai")),
            h.auth.id
        );
        for alias in ["friendly-high", "FRIENDLY-HIGH(high)", "literal-high(high)"] {
            let mut continuation = request("openai", body.clone());
            continuation.model = Arc::from(alias);
            assert_eq!(
                h.provider
                    .continuation_auth(&continuation, &context("openai")),
                h.auth.id
            );
        }
        let prepared = h
            .prepare("openai", body, h.auth.clone(), context("openai"))
            .await;
        assert_eq!(state(&prepared).turn, parents[i].turn);
        assert_eq!(
            prepared.request.headers["copilot-session-token"],
            if i == 0 { "token-a" } else { "token-b" }
        );
    }
    let unknown = request(
        "openai",
        json!({"messages":[{"role":"tool","tool_call_id":"duplicate","content":"found"}]}),
    );
    assert!(
        h.provider
            .continuation_auth(&unknown, &context("openai"))
            .is_empty()
    );
    let error = h
        .provider
        .prepare(
            unknown,
            h.auth.clone(),
            context("openai"),
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(error.status, StatusCode::BAD_REQUEST);
    assert!(error.request_scoped);
    h.done();
}

#[tokio::test]
async fn response_and_item_ids_pin_accounts_and_keep_historical_items_unambiguous() {
    let h = Harness::new();
    let mut other = (*h.auth).clone();
    other.id = Arc::from("account-b");
    let other = Arc::new(other);
    h.install(&other);
    h.select("gpt-5.1-codex", "response-token");
    let ctx = context("openai-response");
    let first = h
        .prepare(
            "openai-response",
            json!({"input":"first"}),
            h.auth.clone(),
            ctx.clone(),
        )
        .await;
    h.reply(catalog::RESPONSES, StatusCode::OK, json!({"id":"response-1","object":"response","status":"completed",
        "output":[{"type":"message","role":"assistant","id":"item-1","content":[{"type":"output_text","text":"answer one","annotations":[]}]}],
        "usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}));
    h.deliver(first, h.auth.clone(), ctx).await;
    for continuation in [
        json!({"previous_response_id":"response-1","input":"second"}),
        json!({"input":[{"type":"item_reference","id":"item-1"},{"role":"user","content":"second"}]}),
    ] {
        assert_eq!(
            h.provider.continuation_auth(
                &request("openai-response", continuation.clone()),
                &context("openai-response")
            ),
            h.auth.id
        );
        for alias in ["friendly-high", "friendly-high(high)", "literal-high(high)"] {
            let mut request = request("openai-response", continuation.clone());
            request.model = Arc::from(alias);
            assert_eq!(
                h.provider
                    .continuation_auth(&request, &context("openai-response")),
                h.auth.id
            );
        }
        let wrong = h
            .provider
            .prepare(
                request("openai-response", continuation),
                other.clone(),
                context("openai-response"),
                CancellationToken::new(),
            )
            .await
            .unwrap_err();
        assert_eq!(wrong.status, StatusCode::BAD_REQUEST);
    }
    h.select("gpt-5.1-codex", "response-two-token");
    let ctx = context("openai-response");
    let second = h
        .prepare(
            "openai-response",
            json!({"previous_response_id":"response-1","input":"second"}),
            h.auth.clone(),
            ctx.clone(),
        )
        .await;
    let second_wire: Value = serde_json::from_slice(&second.request.body).unwrap();
    assert!(second_wire.get("previous_response_id").is_none());
    assert!(
        second_wire["input"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["id"] == "item-1")
    );
    h.reply(catalog::RESPONSES, StatusCode::OK, json!({"id":"response-2","object":"response","status":"completed",
        "output":[{"type":"message","role":"assistant","id":"item-2","content":[{"type":"output_text","text":"answer two","annotations":[]}]}],
        "usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}));
    h.deliver(second, h.auth.clone(), ctx).await;
    h.select("gpt-5.1-codex", "response-three-token");
    let third_body = json!({"input":[{"type":"item_reference","id":"item-1"},{"role":"user","content":"third"}]});
    assert_eq!(
        h.provider.continuation_auth(
            &request("openai-response", third_body.clone()),
            &context("openai-response")
        ),
        h.auth.id
    );
    let third = h
        .prepare(
            "openai-response",
            third_body.clone(),
            h.auth.clone(),
            context("openai-response"),
        )
        .await;
    assert!(
        state(&third)
            .fusion_input
            .to_string()
            .contains("answer one")
    );
    for (caller, session) in [
        ("another-caller", "conversation"),
        ("caller", "another-session"),
    ] {
        let mut isolated = (*context("openai-response")).clone();
        isolated.caller_scope = Arc::from(caller);
        isolated.session_id = Some(Arc::from(session));
        assert!(
            h.provider
                .continuation_auth(&request("openai-response", third_body.clone()), &isolated)
                .is_empty()
        );
        let error = h
            .provider
            .prepare(
                request("openai-response", third_body.clone()),
                h.auth.clone(),
                Arc::new(isolated),
                CancellationToken::new(),
            )
            .await
            .unwrap_err();
        assert_eq!(error.status, StatusCode::BAD_REQUEST);
    }
    // Returning an already issued opaque ID from a distinct turn is ambiguous, not last-writer-wins.
    let third_plan = state(&third).plan.clone().unwrap();
    h.provider.auto.observe_delivery(&third_plan, "openai-response", &json!({"id":"response-1","output":[{"id":"item-1","type":"message","role":"assistant","content":[]}]}));
    assert!(
        h.provider
            .continuation_auth(
                &request("openai-response", third_body),
                &context("openai-response")
            )
            .is_empty()
    );
    assert!(
        h.provider
            .continuation_auth(
                &request(
                    "openai-response",
                    json!({"previous_response_id":"response-1","input":"next"})
                ),
                &context("openai-response")
            )
            .is_empty()
    );
    h.done();
}

#[tokio::test]
async fn standalone_ids_are_new_turns_but_history_and_explicit_idempotency_deduplicate() {
    let h = Harness::new();
    let mut turns = Vec::new();
    for (time, token) in [(NOW, "one"), (NOW, "two"), (NOW + 121, "three")] {
        h.clock.store(time, Ordering::SeqCst);
        h.select("gpt-4.1", token);
        let prepared = h
            .prepare(
                "openai",
                prompt("same prompt"),
                h.auth.clone(),
                context("openai"),
            )
            .await;
        turns.push(state(&prepared).turn.interaction);
        assert_eq!(prepared.request.headers["copilot-session-token"], token);
    }
    assert_ne!(turns[0], turns[1]);
    assert_ne!(turns[1], turns[2]);
    let mut idem = request("openai", prompt("idempotent"));
    idem.headers.insert(
        "idempotency-key",
        http::HeaderValue::from_static("explicit"),
    );
    h.select("gpt-4.1", "idempotent");
    let first = h
        .provider
        .prepare(
            idem.clone(),
            h.auth.clone(),
            context("openai"),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let second = h
        .provider
        .prepare(
            idem,
            h.auth.clone(),
            context("openai"),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(state(&first).turn, state(&second).turn);
    let transcript = json!({"messages":[{"role":"user","content":"history"},{"role":"assistant","content":"reply"},{"role":"user","content":"next"}]});
    h.select("gpt-4.1", "transcript");
    let first = h
        .prepare(
            "openai",
            transcript.clone(),
            h.auth.clone(),
            context("openai"),
        )
        .await;
    let second = h
        .prepare("openai", transcript, h.auth.clone(), context("openai"))
        .await;
    assert_eq!(state(&first).turn, state(&second).turn);
    h.done();
}

#[tokio::test]
async fn preparation_replans_changed_after_auth_body_session_and_parent() {
    let h = Harness::new();
    let mut before = request("openai", prompt("before interception"));
    let before_context = context("openai");
    h.select("gpt-4.1", "old-preview");
    h.provider
        .plan_request_route(
            &mut before,
            h.auth.clone(),
            before_context.clone(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let preview = h
        .provider
        .auto
        .request_plan(before_context.request_id)
        .unwrap();
    before.payload = Bytes::from(prompt("after interception").to_string());
    let mut after_context = (*before_context).clone();
    after_context.session_id = Some(Arc::from("after-auth-session"));
    let after_context = Arc::new(after_context);
    h.select("claude-opus-5", "new-preview");
    let prepared = h
        .provider
        .prepare(
            before,
            h.auth.clone(),
            after_context.clone(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let after = state(&prepared);
    assert_ne!(preview.turn.scope, after.turn.scope);
    assert_ne!(preview.turn.interaction, after.turn.interaction);
    assert_eq!(
        prepared.request.headers["copilot-session-token"],
        "new-preview"
    );
    h.reply(catalog::CHAT, StatusCode::OK, tool_reply());
    h.deliver(prepared, h.auth.clone(), after_context.clone())
        .await;
    let tool = request(
        "openai",
        json!({"messages":[{"role":"user","content":"after interception"},tool_reply()["choices"][0]["message"],{"role":"tool","tool_call_id":"duplicate","content":"ok"}]}),
    );
    assert_eq!(
        h.provider.continuation_auth(&tool, &after_context),
        h.auth.id
    );
    assert!(
        h.provider
            .continuation_auth(&tool, &before_context)
            .is_empty()
    );
    let routed: Vec<Value> = h
        .native
        .lock()
        .unwrap()
        .requests
        .iter()
        .filter(|r| r.url.path() == "/model/fusion")
        .map(|r| serde_json::from_slice(&r.body).unwrap())
        .collect();
    assert_eq!(routed[0]["prompt"], "before interception");
    assert_eq!(routed[1]["prompt"], "after interception");

    let mut pending = request("openai", prompt("pending turn"));
    let pending_context = context("openai");
    h.select("gpt-4.1", "pending");
    h.provider
        .plan_request_route(
            &mut pending,
            h.auth.clone(),
            pending_context.clone(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let original = h
        .provider
        .auto
        .request_plan(pending_context.request_id)
        .unwrap();
    h.select("gpt-4.1", "interleaved");
    h.prepare(
        "openai",
        prompt("committed in between"),
        h.auth.clone(),
        context("openai"),
    )
    .await;
    h.select("claude-opus-5", "replanned-parent");
    let replanned = h
        .provider
        .prepare(
            pending,
            h.auth.clone(),
            pending_context,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_ne!(
        state(&replanned).turn.interaction,
        original.turn.interaction
    );
    assert_eq!(
        replanned.request.headers["copilot-session-token"],
        "replanned-parent"
    );
    h.done();
}

#[tokio::test]
async fn model_switch_cleans_only_old_private_history_across_client_protocols() {
    let cases = [
        (
            "openai",
            prompt("first"),
            json!({"messages":[
            {"role":"user","content":"first"},
            {"role":"assistant","content":"public","reasoning_text":"PRIVATE","reasoning_content":"PRIVATE","reasoning_opaque":"PRIVATE","reasoning_signature":"PRIVATE","signature":"PRIVATE","encrypted_content":"PRIVATE","tool_calls":[{"id":"call","type":"function","function":{"name":"lookup","arguments":"{}"},"extra_content":{"google":{"thought_signature":"PRIVATE"}}}]},
            {"role":"tool","tool_call_id":"call","content":"found"}, {"role":"user","content":"second"}]}),
        ),
        (
            "claude",
            prompt("first"),
            json!({"messages":[
            {"role":"user","content":"first"}, {"role":"assistant","content":[{"type":"thinking","thinking":"PRIVATE","signature":"PRIVATE"},{"type":"redacted_thinking","data":"PRIVATE"},{"type":"text","text":"public"},{"type":"tool_use","id":"call","name":"lookup","input":{}}]},
            {"role":"user","content":[{"type":"tool_result","tool_use_id":"call","content":"found"}]}, {"role":"user","content":"second"}]}),
        ),
        (
            "gemini",
            json!({"contents":[{"role":"user","parts":[{"text":"first"}]}]}),
            json!({"contents":[
            {"role":"user","parts":[{"text":"first"}]}, {"role":"model","parts":[{"thought":true,"text":"PRIVATE"},{"text":"public","thoughtSignature":"PRIVATE"},{"functionCall":{"id":"call","name":"lookup","args":{},"thought_signature":"PRIVATE"}}]},
            {"role":"user","parts":[{"functionResponse":{"id":"call","name":"lookup","response":{"text":"found"}}}]}, {"role":"user","parts":[{"text":"second"}]}]}),
        ),
        (
            "openai-response",
            json!({"input":"first"}),
            json!({"input":[
            {"role":"user","content":"first"}, {"type":"reasoning","id":"private-reasoning","encrypted_content":"PRIVATE"},
            {"type":"message","role":"assistant","id":"old-item","content":[{"type":"output_text","text":"public"}]},
            {"type":"function_call","id":"old-call-item","call_id":"call","name":"lookup","arguments":"{}"},
            {"type":"function_call_output","call_id":"call","output":"found"}, {"role":"user","content":"second"}]}),
        ),
    ];
    for (source, initial, history) in cases {
        let h = Harness::new();
        h.select("gpt-4.1", "old-route");
        h.prepare(source, initial, h.auth.clone(), context(source))
            .await;
        h.select("claude-sonnet-5", "new-route");
        let prepared = h
            .prepare(source, history, h.auth.clone(), context(source))
            .await;
        let source_history = state(&prepared).fusion_input.to_string();
        assert!(
            !source_history.contains("PRIVATE"),
            "{source}: {source_history}"
        );
        assert!(source_history.contains("public"));
        assert!(source_history.contains("call"));
        assert!(source_history.contains("found"));
        assert!(source_history.contains("second"));
        assert!(
            !String::from_utf8_lossy(&prepared.request.body).contains("PRIVATE"),
            "{source}"
        );
        if source == "openai-response" {
            assert!(!source_history.contains("old-item"));
            assert!(!source_history.contains("old-call-item"));
            assert!(!source_history.contains("private-reasoning"));
        }
        h.done();
    }
}

#[tokio::test]
async fn expired_tool_and_idempotent_turns_can_be_counted_without_network() {
    let h = Harness::new();
    h.select("gpt-4.1", "expired-soon");
    let ctx = context("openai");
    let prepared = h
        .prepare("openai", prompt("first"), h.auth.clone(), ctx.clone())
        .await;
    let original = state(&prepared);
    h.reply(catalog::CHAT, StatusCode::OK, tool_reply());
    h.deliver(prepared, h.auth.clone(), ctx).await;
    h.clock.store(NOW + 121, Ordering::SeqCst);
    let mut count = request(
        "openai",
        json!({"messages":[{"role":"user","content":"first"},tool_reply()["choices"][0]["message"],{"role":"tool","tool_call_id":"duplicate","content":"found"}]}),
    );
    count.operation = Arc::from("count_tokens");
    let count_context = context("openai");
    let prepared = h
        .provider
        .prepare(
            count,
            h.auth.clone(),
            count_context.clone(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(state(&prepared).turn, original.turn);
    let response = h
        .provider
        .execute(
            prepared,
            h.auth.clone(),
            count_context,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(response.headers["x-cpa-token-count"], "estimated");
    assert!(!response.body.collect().await.unwrap().to_bytes().is_empty());
    // The cached inference/idempotency expiry must not run before the count-only path either.
    let mut cached = request("openai", prompt("cached user"));
    cached.headers.insert(
        "idempotency-key",
        http::HeaderValue::from_static("count-cache"),
    );
    h.select("gpt-4.1", "cached-user");
    h.provider
        .prepare(
            cached.clone(),
            h.auth.clone(),
            context("openai"),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    h.clock.store(NOW + 242, Ordering::SeqCst);
    cached.operation = Arc::from("count_tokens");
    h.provider
        .prepare(
            cached,
            h.auth.clone(),
            context("openai"),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(h.native.lock().unwrap().requests.len(), 3);
    h.done();
}

#[tokio::test]
async fn next_phases_have_fresh_native_and_replay_ids_with_one_session() {
    let h = Harness::new();
    h.select("gpt-4.1", "phase-token");
    let prepared = h
        .prepare("openai", prompt("task"), h.auth.clone(), context("openai"))
        .await;
    let original = state(&prepared).plan.clone().unwrap();
    let mut draft = (*original).clone();
    let mut selection = (*draft.selection).clone();
    selection.pattern = "cascade".into();
    selection.steps = ["draft", "escalation", "repair"]
        .into_iter()
        .map(|role| Step {
            role: role.into(),
            ..selection.steps[0].clone()
        })
        .collect();
    draft.selection = Arc::new(selection);
    let final_plan = draft.next(2, "handoff".into(), 0);
    assert_eq!(draft.turn.session, final_plan.turn.session);
    assert_ne!(draft.turn.interaction, final_plan.turn.interaction);
    assert_ne!(draft.turn.task, final_plan.turn.task);
    assert_ne!(draft.replay, final_plan.replay);
    assert!(Arc::ptr_eq(&draft.tools, &final_plan.tools));
    let ctx = context("openai");
    let mut draft = h
        .provider
        .prepare_route(
            request("openai", prompt("task")),
            h.auth.clone(),
            ctx.clone(),
            CancellationToken::new(),
            draft.step().route.clone(),
            Some(Arc::new(draft)),
        )
        .await
        .unwrap();
    let mut final_request = h
        .provider
        .prepare_route(
            request("openai", prompt("task")),
            h.auth.clone(),
            ctx.clone(),
            CancellationToken::new(),
            final_plan.step().route.clone(),
            Some(final_plan),
        )
        .await
        .unwrap();
    assert_eq!(
        draft.request.headers["x-client-session-id"],
        final_request.request.headers["x-client-session-id"]
    );
    assert_ne!(
        draft.request.headers["x-interaction-id"],
        final_request.request.headers["x-interaction-id"]
    );
    assert_ne!(
        draft.request.headers["x-agent-task-id"],
        final_request.request.headers["x-agent-task-id"]
    );
    assert_ne!(state(&draft).replay.seed, state(&final_request).replay.seed);
    // Send both phases through the native executor, without invoking cascade orchestration again.
    for prepared in [&mut draft, &mut final_request] {
        let mut native_state = (*state(prepared)).clone();
        native_state.plan = None;
        prepared.state = Some(crate::providers::PreparedState::Copilot(Arc::new(
            native_state,
        )));
    }
    for prepared in [draft, final_request] {
        h.reply(catalog::CHAT, StatusCode::OK, json!({"id":"phase","choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":"done"}}]}));
        h.deliver(prepared, h.auth.clone(), ctx.clone()).await;
    }
    h.done();
}

#[tokio::test]
async fn auto_http_failures_stop_the_request_except_permitted_discovery_retries() {
    for status in [
        StatusCode::INTERNAL_SERVER_ERROR,
        StatusCode::SERVICE_UNAVAILABLE,
        StatusCode::UNAUTHORIZED,
        StatusCode::PAYMENT_REQUIRED,
        StatusCode::FORBIDDEN,
        StatusCode::TOO_MANY_REQUESTS,
    ] {
        let h = Harness::new();
        let mut request = request("openai", prompt("route me"));
        request.model = Arc::from("copilot/fusion-standard");
        let attempts = if status == StatusCode::SERVICE_UNAVAILABLE {
            2
        } else {
            1
        };
        for _ in 0..attempts {
            h.reply("/auto", status, json!({"error":"routing failure"}));
        }
        let ctx = context("openai");
        let error = h
            .provider
            .plan_request_route(
                &mut request,
                h.auth.clone(),
                ctx.clone(),
                CancellationToken::new(),
            )
            .await
            .unwrap_err();
        assert_eq!(error.status, status);
        assert_eq!(
            error.request_scoped,
            !matches!(status.as_u16(), 401 | 402 | 403 | 429)
        );
        assert!(!error.credential_scoped);
        assert_eq!(h.native.lock().unwrap().requests.len(), attempts);
        assert!(h.provider.auto.request_plan(ctx.request_id).is_none());
        h.done();
    }
    let h = Harness::new();
    h.reply(
        "/auto",
        StatusCode::SERVICE_UNAVAILABLE,
        json!({"error":"retry selection"}),
    );
    h.reply("/auto", StatusCode::OK, json!({"selected_model":{"id":"gpt-4.1","supported_endpoints":[catalog::CHAT]},"session_token":"recovered","expires_at":NOW+120}));
    let mut request = request("openai", prompt("route me"));
    request.model = Arc::from("copilot/fusion-standard");
    let prepared = h
        .provider
        .prepare(
            request,
            h.auth.clone(),
            context("openai"),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(
        prepared.request.headers["copilot-session-token"],
        "recovered"
    );
    assert_eq!(h.native.lock().unwrap().requests.len(), 2);
    h.done();
}

#[tokio::test]
async fn preparation_replans_a_changed_prompt_even_in_the_same_session() {
    let h = Harness::new();
    let ctx = context("openai");
    let mut intercepted = request("openai", prompt("old body"));
    h.select("gpt-4.1", "old-body-plan");
    h.provider
        .plan_request_route(
            &mut intercepted,
            h.auth.clone(),
            ctx.clone(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    intercepted.payload = Bytes::from(prompt("new body").to_string());
    h.select("claude-sonnet-5", "new-body-plan");
    let prepared = h
        .provider
        .prepare(intercepted, h.auth.clone(), ctx, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(prepared.request.url.path(), catalog::MESSAGES);
    assert_eq!(
        prepared.request.headers["copilot-session-token"],
        "new-body-plan"
    );
    assert_eq!(prepared.metadata["copilot.route"]["format"], "claude");
    h.done();
}

#[tokio::test]
async fn chat_to_chat_switch_preserves_google_tool_signatures_not_private_reasoning() {
    for (source, first, history) in [
        (
            "openai",
            prompt("first"),
            json!({"messages":[{"role":"user","content":"first"},
            {"role":"assistant","content":"visible","reasoning_opaque":"PRIVATE","tool_calls":[{"id":"call","type":"function","function":{"name":"lookup","arguments":"{}"},"extra_content":{"google":{"thought_signature":"GOOGLE-TOOL"}}}]},
            {"role":"tool","tool_call_id":"call","content":"found"},{"role":"user","content":"second"}]}),
        ),
        (
            "gemini",
            json!({"contents":[{"role":"user","parts":[{"text":"first"}]}]}),
            json!({"contents":[{"role":"user","parts":[{"text":"first"}]},
            {"role":"model","parts":[{"text":"PRIVATE","thought":true},{"functionCall":{"id":"call","name":"lookup","args":{}},"thoughtSignature":"GOOGLE-TOOL"}]},
            {"role":"user","parts":[{"functionResponse":{"id":"call","name":"lookup","response":{"text":"found"}}}]},{"role":"user","parts":[{"text":"second"}]}]}),
        ),
    ] {
        let h = Harness::new();
        h.select("gpt-4.1", "first-route");
        h.prepare(source, first, h.auth.clone(), context(source))
            .await;
        h.select("claude-opus-5", "second-route");
        let prepared = h
            .prepare(source, history, h.auth.clone(), context(source))
            .await;
        let retained = state(&prepared).fusion_input.to_string();
        assert!(!retained.contains("PRIVATE"));
        assert!(retained.contains("GOOGLE-TOOL"));
        assert!(retained.contains("call"));
        h.done();
    }
}

#[tokio::test]
async fn invalid_auto_selections_retry_only_the_router_and_remain_request_scoped() {
    let h = Harness::new();
    for _ in 0..2 {
        h.reply("/auto", StatusCode::OK, json!({"selected_model":null}));
    }
    let mut request = request("openai", prompt("route me"));
    request.model = Arc::from("copilot/fusion-standard");
    let error = h
        .provider
        .plan_request_route(
            &mut request,
            h.auth.clone(),
            context("openai"),
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(error.status, StatusCode::BAD_GATEWAY);
    assert!(error.request_scoped);
    assert_eq!(h.native.lock().unwrap().requests.len(), 2);
    h.done();
}

#[tokio::test]
async fn responses_route_switch_cleans_stored_and_inline_prefix_before_the_latest_user() {
    let h = Harness::new();
    h.select("gpt-5.1-codex", "responses-route");
    let ctx = context("openai-response");
    let first = h
        .prepare(
            "openai-response",
            json!({"input":"first"}),
            h.auth.clone(),
            ctx.clone(),
        )
        .await;
    h.reply(catalog::RESPONSES, StatusCode::OK, json!({"id":"stored-response","object":"response","status":"completed","output":[
        {"type":"reasoning","id":"stored-reasoning","encrypted_content":"PRIVATE-STORED"},
        {"type":"message","id":"stored-message","role":"assistant","content":[{"type":"output_text","text":"visible"}]},
        {"type":"function_call","id":"stored-call-item","call_id":"call","name":"lookup","arguments":"{}"}
    ]}));
    h.deliver(first, h.auth.clone(), ctx).await;
    h.select("claude-sonnet-5", "messages-route");
    let next = h
        .prepare(
            "openai-response",
            json!({"previous_response_id":"stored-response","input":[
                {"type":"function_call_output","call_id":"call","output":"found"},
                {"type":"reasoning","id":"inline-reasoning","encrypted_content":"PRIVATE-INLINE"},
                {"role":"user","content":"second"}
            ]}),
            h.auth.clone(),
            context("openai-response"),
        )
        .await;
    let next_state = state(&next);
    let history = &next_state.fusion_input;
    assert!(history.get("previous_response_id").is_none());
    let history = history.to_string();
    for private in [
        "PRIVATE-",
        "stored-reasoning",
        "inline-reasoning",
        "stored-message",
        "stored-call-item",
    ] {
        assert!(!history.contains(private), "{history}");
    }
    for public in ["visible", "call", "found", "second"] {
        assert!(history.contains(public));
    }
    h.done();
}

#[tokio::test]
async fn home_fusion_aliases_and_older_dispatch_names_recover_delivered_tool_turns() {
    for published in [true, false] {
        let mut h = Harness::new();
        let catalog = h
            .provider
            .account_catalog(&h.auth, "copilot/fusion-high")
            .unwrap();
        let mut auth = (*h.auth).clone();
        auth.metadata.insert("copilot_catalog".into(), json!({
            "auth_id":auth.id,
            "base_url":"https://api.individual.githubcopilot.com",
            "expires_at":NOW+7200,
            "models":catalog.models,
            "fusion":{
                "tiers":["hydrafusion"],"expires_at":NOW+7200,
                "aliases":if published { json!({"hydrafusion":["friendly-high","other-high"]}) } else { json!({}) }
            }
        }));
        let auth = Arc::new(auth);
        h.provider.home = Some(crate::home::HomeClient::new(
            crate::home::HomeConfig::new("127.0.0.1:1".into()),
            Arc::new(Transport::new(Default::default()).unwrap()),
        ));
        let mut ctx = (*context("openai")).clone();
        ctx.requested_model = Arc::from("friendly-high(high)");
        ctx.caller_scope = Arc::from(crate::scheduler::caller_scope(
            "15:home-client-key10:google-key7:api-key",
        ));
        let ctx = Arc::new(ctx);
        h.select("gpt-4.1", "home-token");
        let mut first_request = request("openai", prompt("home search"));
        let route = h
            .provider
            .plan_auto(
                &mut first_request,
                auth.clone(),
                &ctx,
                "hydrafusion",
                &CancellationToken::new(),
                true,
            )
            .await
            .unwrap();
        let plan = h.provider.auto.request_plan(ctx.request_id).unwrap();
        let prepared = h
            .provider
            .prepare_route(
                first_request,
                auth.clone(),
                ctx.clone(),
                CancellationToken::new(),
                route,
                Some(plan.clone()),
            )
            .await
            .unwrap();
        h.reply(catalog::CHAT, StatusCode::OK, tool_reply());
        h.deliver(prepared, auth.clone(), ctx.clone()).await;
        let body = json!({"messages":[
            {"role":"user","content":"home search"},
            tool_reply()["choices"][0]["message"],
            {"role":"tool","tool_call_id":"duplicate","content":"found"}
        ]});
        for alias in if published {
            vec!["friendly-high", "other-high(high)"]
        } else {
            vec!["friendly-high"]
        } {
            let mut continuation = request("openai", body.clone());
            continuation.model = Arc::from(alias);
            assert_eq!(h.provider.continuation_auth(&continuation, &ctx), auth.id);
        }
        let mut next_ctx = (*ctx).clone();
        next_ctx.request_id = Uuid::new_v4();
        let mut next = request("openai", body);
        let route = h
            .provider
            .plan_auto(
                &mut next,
                auth.clone(),
                &next_ctx,
                "hydrafusion",
                &CancellationToken::new(),
                true,
            )
            .await
            .unwrap();
        let continued = h.provider.auto.request_plan(next_ctx.request_id).unwrap();
        assert_eq!(continued.turn, plan.turn);
        let next_ctx = Arc::new(next_ctx);
        let prepared = h
            .provider
            .prepare_route(
                next,
                auth.clone(),
                next_ctx.clone(),
                CancellationToken::new(),
                route,
                Some(continued),
            )
            .await
            .unwrap();
        assert_eq!(
            prepared.request.headers["copilot-session-token"],
            "home-token"
        );
        h.reply(catalog::CHAT, StatusCode::OK, json!({"id":"final","object":"chat.completion","choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":"found it"}}]}));
        let response = h.deliver(prepared, auth.clone(), next_ctx).await;
        assert_eq!(response["choices"][0]["message"]["content"], "found it");
        h.done();

        use crate::home::{
            HomeClient, HomeConfig,
            release::ReleaseFlusher,
            resp::{Connection, Frame},
        };
        use tokio::io::AsyncWriteExt;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let stop = CancellationToken::new();
        let stopped = stop.clone();
        let home_auth = auth.clone();
        let peer = tokio::spawn(async move {
            let mut connections = tokio::task::JoinSet::new();
            loop {
                let socket = tokio::select! { _ = stopped.cancelled() => break, socket = listener.accept() => socket.unwrap().0 };
                let auth = home_auth.clone();
                connections.spawn(async move {
                    let mut connection = Connection::new(socket);
                    while let Ok(Frame::Array(Some(args))) = connection.receive().await {
                        let args: Vec<_> = args.into_iter().map(|arg| arg.bytes().unwrap().unwrap()).collect();
                        let body = match args[0].as_ref() {
                            b"PING" => { connection.stream.write_all(b"+PONG\r\n").await.unwrap(); continue; }
                            b"SUBSCRIBE" => { connection.stream.write_all(b"*3\r\n$9\r\nsubscribe\r\n$6\r\nconfig\r\n:1\r\n").await.unwrap(); continue; }
                            b"GET" if args[1] == "config" => b"port: 0\n".to_vec(),
                            b"GET" => {
                                let request: Value = serde_json::from_slice(&args[1]).unwrap();
                                assert_eq!(request["type"], "refresh");
                                json!({"auth":*auth,"auth_index":auth.id}).to_string().into_bytes()
                            }
                            b"RPOP" => {
                                let request: Value = serde_json::from_slice(&args[1]).unwrap();
                                if published {
                                    assert_eq!(request["headers"]["authorization"], "Bearer home-client-key, second-bearer");
                                    assert_eq!(request["headers"]["x-goog-api-key"], "google-key, second-google");
                                    assert_eq!(request["headers"]["x-api-key"], "api-key, second-api");
                                } else {
                                    assert_eq!(request["headers"]["Authorization"], "Bearer home-client-key");
                                    assert_eq!(request["headers"]["X-Goog-Api-Key"], "inherited-key");
                                    assert_eq!(request["headers"]["X-Api-Key"], "api-key");
                                }
                                assert_eq!(request["pinned_auth_id"], auth.id.as_ref());
                                json!({"model":"copilot/fusion-high","auth":*auth,"auth_index":auth.id}).to_string().into_bytes()
                            }
                            b"LPUSH" => { connection.stream.write_all(b":1\r\n").await.unwrap(); continue; }
                            _ => panic!("unexpected Home command"),
                        };
                        let mut wire = format!("${}\r\n", body.len()).into_bytes();
                        wire.extend_from_slice(&body);
                        wire.extend_from_slice(b"\r\n");
                        connection.stream.write_all(&wire).await.unwrap();
                    }
                });
            }
            connections.abort_all();
            while connections.join_next().await.is_some() {}
        });
        let mut config = HomeConfig::new(address);
        config.cluster_discovery = false;
        let client = HomeClient::new(
            config,
            Arc::new(Transport::new(Default::default()).unwrap()),
        );
        let subscribed = client.clone();
        let subscribing = stop.clone();
        let (ready, receive) = tokio::sync::oneshot::channel();
        let subscription = tokio::spawn(async move {
            subscribed
                .run_subscription(
                    subscribing,
                    |_| async { Ok(()) },
                    || {
                        let _ = ready.send(());
                    },
                )
                .await
                .unwrap();
        });
        receive.await.unwrap();
        h.provider.home = Some(client.clone());
        let coordinator = crate::core::coordinator::Coordinator::new(
            Arc::new(crate::config::Config::parse_yaml(b"home:\n  enabled: true\n").unwrap()),
            Arc::new(crate::scheduler::Scheduler::new(Default::default())),
            Arc::new(crate::registry::ModelRegistry::default()),
            Arc::new(crate::runtime::RuntimeTasks::default()),
        );
        let flusher = ReleaseFlusher::new(
            client.clone(),
            Duration::from_secs(60),
            Duration::from_secs(60),
        );
        coordinator.set_home(client.clone(), flusher);
        coordinator.register_executor(
            "copilot".into(),
            Arc::new(crate::providers::ProviderExecutor::Copilot(h.provider)),
        );
        let mut next = request(
            "openai",
            json!({"messages":[
                {"role":"user","content":"home search"}, tool_reply()["choices"][0]["message"],
                {"role":"tool","tool_call_id":"duplicate","content":"found"}
            ]}),
        );
        next.model = Arc::from("friendly-high");
        if published {
            for (name, first, second) in [
                ("authorization", "Bearer home-client-key", "second-bearer"),
                ("x-goog-api-key", "google-key", "second-google"),
                ("x-api-key", "api-key", "second-api"),
            ] {
                next.headers
                    .append(name, http::HeaderValue::from_str(first).unwrap());
                next.headers
                    .append(name, http::HeaderValue::from_str(second).unwrap());
            }
        } else {
            next.metadata.insert(
                "home_dispatch_headers".into(),
                json!({"Authorization":"Bearer home-client-key", "X-Goog-Api-Key":"inherited-key", "X-Api-Key":"api-key"}),
            );
        }
        next.metadata
            .insert("canonical_session_id".into(), json!(ctx.session_id));
        let mut next_ctx = (*ctx).clone();
        next_ctx.request_id = Uuid::new_v4();
        if published {
            next_ctx.caller_scope = Arc::from("");
        }
        let response = tokio::time::timeout(
            Duration::from_secs(3),
            coordinator.execute(next, Arc::new(next_ctx), CancellationToken::new()),
        )
        .await
        .unwrap()
        .unwrap();
        let body = response.body.collect().await.unwrap().to_bytes();
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap()["choices"][0]["message"]["content"],
            "found it"
        );
        coordinator.tasks.join().await.unwrap();
        coordinator.clear_home();
        coordinator.tasks.shutdown().await.unwrap();
        stop.cancel();
        subscription.await.unwrap();
        client.close();
        peer.await.unwrap();
    }
}

#[tokio::test]
async fn home_route_rejections_publish_failed_usage_before_completing_the_grant() {
    use crate::{
        core::usage_publication::{PublishFuture, UsagePublisher},
        home::{
            release::ReleaseFlusher,
            resp::{Connection, Frame},
        },
        plugin::services::UsageRecord,
    };
    use tokio::{
        io::AsyncWriteExt,
        sync::{mpsc, oneshot},
    };

    struct BeforeGrantCompletion {
        releases: Arc<ReleaseFlusher>,
        records: Mutex<Vec<Value>>,
    }
    impl UsagePublisher for BeforeGrantCompletion {
        fn statistics_enabled(&self) -> bool {
            false
        }
        fn publish<'a>(&'a self, record: UsageRecord, _: CancellationToken) -> PublishFuture<'a> {
            Box::pin(async move {
                assert!(
                    self.releases.idle(),
                    "planning feedback must precede grant completion"
                );
                self.records
                    .lock()
                    .unwrap()
                    .push(crate::runtime::usage_publication::queue_record(&record));
            })
        }
    }

    for (model, requested_model) in [
        ("copilot/fusion-standard(high)", "client-alias(high)"),
        ("copilot/fusion-high(high)", "client-alias"),
    ] {
        for status in [
            StatusCode::UNAUTHORIZED,
            StatusCode::PAYMENT_REQUIRED,
            StatusCode::FORBIDDEN,
            StatusCode::TOO_MANY_REQUESTS,
        ] {
            let mut h = Harness::home();
            let route = crate::translate::common::thinking::parse_suffix(model).model;
            let body = json!({"error":{"message":"route rejected","code":"credential_rejected"}});
            Arc::make_mut(&mut h.auth).metadata.insert(
                "request_scoped_errors".into(),
                json!([{"status":status.as_u16(),"match":["route rejected"],"action":"stop"}]),
            );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap().to_string();
            let (usage_send, mut usage_frames) = mpsc::unbounded_channel::<Value>();
            let (release_send, mut releases) =
                mpsc::unbounded_channel::<crate::home::release::ReleaseFrame>();
            let stop = CancellationToken::new();
            let peer_stop = stop.clone();
            let auth = h.auth.clone();
            let peer = tokio::spawn(async move {
                let mut connections = tokio::task::JoinSet::new();
                loop {
                    let socket = tokio::select! { _ = peer_stop.cancelled() => break, socket = listener.accept() => socket.unwrap().0 };
                    let auth = auth.clone();
                    let usage_send = usage_send.clone();
                    let release_send = release_send.clone();
                    connections.spawn(async move {
                        let mut connection = Connection::new(socket);
                        while let Ok(Frame::Array(Some(args))) = connection.receive().await {
                            let args: Vec<_> = args.into_iter().map(|arg| arg.bytes().unwrap().unwrap()).collect();
                            let body = match args[0].as_ref() {
                                b"PING" => { connection.stream.write_all(b"+PONG\r\n").await.unwrap(); continue; }
                                b"SUBSCRIBE" => { connection.stream.write_all(b"*3\r\n$9\r\nsubscribe\r\n$6\r\nconfig\r\n:1\r\n").await.unwrap(); continue; }
                                b"GET" if args[1] == "config" => b"port: 0\n".to_vec(),
                                b"GET" => json!({"auth":*auth,"auth_index":auth.id}).to_string().into_bytes(),
                                b"RPOP" => json!({
                                    "selection_id":"rejected-route", "user_api_key":"home-user-key",
                                    "model":model, "auth":*auth, "auth_index":auth.id, "request_retry":0,
                                    "concurrency":{"accounted":true,"credential_id":auth.id,"model":route}
                                }).to_string().into_bytes(),
                                b"LPUSH" if args[1] == "usage" => {
                                    usage_send.send(serde_json::from_slice(&args[2]).unwrap()).unwrap();
                                    connection.stream.write_all(b":1\r\n").await.unwrap(); continue;
                                }
                                b"LPUSH" if args[1] == "concurrency-release" => {
                                    release_send.send(serde_json::from_slice(&args[2]).unwrap()).unwrap();
                                    connection.stream.write_all(b":1\r\n").await.unwrap(); continue;
                                }
                                _ => panic!("unexpected Home command {args:?}"),
                            };
                            let mut wire = format!("${}\r\n", body.len()).into_bytes();
                            wire.extend_from_slice(&body);
                            wire.extend_from_slice(b"\r\n");
                            connection.stream.write_all(&wire).await.unwrap();
                        }
                    });
                }
                connections.abort_all();
                while connections.join_next().await.is_some() {}
            });
            let mut config = crate::home::HomeConfig::new(address);
            config.cluster_discovery = false;
            let client = crate::home::HomeClient::new(
                config,
                Arc::new(Transport::new(Default::default()).unwrap()),
            );
            let subscribing = client.clone();
            let subscription_stop = stop.clone();
            let (ready, ready_rx) = oneshot::channel();
            let subscription = tokio::spawn(async move {
                subscribing
                    .run_subscription(
                        subscription_stop,
                        |_| async { Ok(()) },
                        || {
                            let _ = ready.send(());
                        },
                    )
                    .await
                    .unwrap();
            });
            ready_rx.await.unwrap();
            h.provider.home = Some(client.clone());
            h.reply(
                if model.starts_with("copilot/fusion-standard") {
                    "/auto"
                } else {
                    "/model/fusion"
                },
                status,
                body.clone(),
            );
            let coordinator = crate::core::coordinator::Coordinator::new(
                Arc::new(
                    crate::config::Config::parse_yaml(
                        b"home:\n  enabled: true\nusage-statistics-enabled: false\n",
                    )
                    .unwrap(),
                ),
                Arc::new(crate::scheduler::Scheduler::new(Default::default())),
                Arc::new(crate::registry::ModelRegistry::default()),
                Arc::new(crate::runtime::RuntimeTasks::default()),
            );
            let flusher = ReleaseFlusher::new(
                client.clone(),
                Duration::from_secs(60),
                Duration::from_secs(60),
            );
            let publisher = Arc::new(BeforeGrantCompletion {
                releases: flusher.clone(),
                records: Mutex::new(Vec::new()),
            });
            coordinator.set_home(client.clone(), flusher.clone());
            coordinator.set_usage_publisher(Some(publisher.clone()));
            coordinator.register_executor(
                "copilot".into(),
                Arc::new(crate::providers::ProviderExecutor::Copilot(h.provider)),
            );
            let mut payload = prompt("hello");
            payload["service_tier"] = json!("priority");
            payload["reasoning_effort"] = json!("high");
            let mut req = request("openai", payload);
            req.model = Arc::from(model);
            let mut ctx = (*context("openai")).clone();
            ctx.requested_model = Arc::from(requested_model);
            let error = tokio::time::timeout(
                Duration::from_secs(3),
                coordinator.execute(req, Arc::new(ctx), CancellationToken::new()),
            )
            .await
            .unwrap()
            .err()
            .expect("route must be rejected");
            assert_eq!(error.status, status);
            assert_eq!(serde_json::from_slice::<Value>(&error.body).unwrap(), body);
            let usage = tokio::time::timeout(Duration::from_secs(3), usage_frames.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(usage["failed"], true);
            assert_eq!(usage["model"], route);
            assert_eq!(usage["home_selection"]["result_model"], route);
            assert_eq!(usage["selection_id"], "rejected-route");
            assert_eq!(usage["executor_type"], "CopilotExecutor");
            assert_eq!(usage["api_key"], "home-user-key");
            assert_eq!(usage["service_tier"], "priority");
            assert_eq!(usage["reasoning_effort"], "high");
            assert!(usage.get("effective_service_tier").is_none());
            assert_eq!(usage["fail"]["status_code"], status.as_u16());
            assert_eq!(
                serde_json::from_str::<Value>(usage["fail"]["body"].as_str().unwrap()).unwrap(),
                body
            );
            assert_eq!(*publisher.records.lock().unwrap(), vec![usage]);
            assert!(
                !flusher.idle(),
                "one failed attempt must release its accounted grant"
            );
            assert!(!flusher.flush_once(&CancellationToken::new()).await);
            let release = releases.recv().await.unwrap();
            assert_eq!(release.credential_id, h.auth.id.as_ref());
            assert_eq!(release.model, route);
            assert_eq!(release.release_seq, 1);
            assert!(!flusher.flush_once(&CancellationToken::new()).await);
            assert!(flusher.idle());
            assert!(releases.try_recv().is_err());
            assert!(usage_frames.try_recv().is_err());
            assert_eq!(h.native.lock().unwrap().requests.len(), 1);
            coordinator.clear_home();
            coordinator.tasks.shutdown().await.unwrap();
            stop.cancel();
            subscription.await.unwrap();
            client.close();
            peer.await.unwrap();
        }
    }
}
