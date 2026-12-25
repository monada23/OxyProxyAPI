use super::*;
use std::collections::BTreeMap;

const MAX_BYTES: usize = 8 << 20;
const MAX_BLOCKS: usize = 512;
const TTL: Duration = Duration::from_secs(3600);

fn content_valid(content: &Value) -> bool {
    content
        .as_array()
        .is_some_and(|a| !a.is_empty() && a.len() <= MAX_BLOCKS)
        && content.to_string().len() <= MAX_BYTES
}
fn envelope(content: Option<Value>) -> Bytes {
    let mut value = json!({"generation":uuid::Uuid::new_v4().to_string()});
    if let Some(content) = content {
        value["content"] = content;
    } else {
        value["deleted"] = json!(true);
    }
    Bytes::from(value.to_string())
}
fn decode(raw: &[u8]) -> Option<Option<Value>> {
    if raw.len() > MAX_BYTES + 1024 {
        return None;
    }
    let value: Value = serde_json::from_slice(raw).ok()?;
    if value.is_array() {
        return content_valid(&value).then_some(Some(value));
    }
    if value["generation"]
        .as_str()
        .is_none_or(|s| s.trim().is_empty())
    {
        return None;
    }
    if value["deleted"] == true {
        return Some(None);
    }
    content_valid(&value["content"]).then(|| Some(value["content"].clone()))
}
fn text(value: &Value) -> &str {
    value.as_str().unwrap_or("").trim()
}
fn header<'a>(headers: &'a HeaderMap, name: &str) -> &'a str {
    headers
        .get_all(name)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .map(str::trim)
        .find(|s| !s.is_empty())
        .unwrap_or("")
}
fn turn_key(value: &str) -> Option<String> {
    let value: Value = serde_json::from_str(value).ok()?;
    for (field, prefix) in [
        ("prompt_cache_key", "prompt-cache:"),
        ("window_id", "window:"),
    ] {
        if !text(&value[field]).is_empty() {
            return Some(format!("{prefix}{}", text(&value[field])));
        }
    }
    None
}
fn source_session(request: &ExecutionRequest, context: &RequestContext) -> Option<String> {
    let body: Value = serde_json::from_slice(&request.payload).ok()?;
    let mut session = header(&request.headers, "x-claude-code-session-id").to_owned();
    if session.is_empty() {
        let user = body["metadata"]["user_id"].as_str().unwrap_or("");
        if let Some((_, suffix)) = user.rsplit_once("_session_") {
            if !suffix.is_empty()
                && suffix
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b) || b == b'-')
            {
                session = suffix.into();
            }
        }
        if session.is_empty() && user.starts_with('{') {
            if let Ok(value) = serde_json::from_str::<Value>(user) {
                session = text(&value["session_id"]).into();
            }
        }
    }
    if !session.is_empty() {
        let agent = header(&request.headers, "x-claude-code-agent-id");
        return Some(format!(
            "claude:{session}:agent:{}",
            if agent.is_empty() { "main" } else { agent }
        ));
    }
    if let Some(session) = context
        .execution_session_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Some(format!("execution:{session}"));
    }
    if let Some(session) = request
        .metadata
        .get("execution_session_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Some(format!("execution:{session}"));
    }
    if !text(&body["prompt_cache_key"]).is_empty() {
        return Some(format!("prompt-cache:{}", text(&body["prompt_cache_key"])));
    }
    if !text(&body["client_metadata"]["x-codex-window-id"]).is_empty() {
        return Some(format!(
            "window:{}",
            text(&body["client_metadata"]["x-codex-window-id"])
        ));
    }
    if let Some(key) = turn_key(text(&body["client_metadata"]["x-codex-turn-metadata"])) {
        return Some(key);
    }
    if let Some(key) = turn_key(header(&request.headers, "x-codex-turn-metadata")) {
        return Some(key);
    }
    for (name, prefix) in [
        ("x-codex-window-id", "window:"),
        ("session_id", "session-id:"),
        ("session-id", "session-id:"),
        ("conversation_id", "conversation_id:"),
    ] {
        let value = header(&request.headers, name);
        if !value.is_empty() {
            return Some(format!("{prefix}{value}"));
        }
    }
    None
}
pub(super) fn key(request: &ExecutionRequest, context: &RequestContext) -> Option<String> {
    let mut session = source_session(request, context)?;
    if !session.starts_with("execution:") {
        let hash = context.client_key_hash?;
        let caller = hash[..8]
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>();
        session = format!("caller:{caller}:{session}");
    }
    let model = normalize_model(thinking::parse_suffix(&request.model).model);
    let family = match model.as_str() {
        "k3" | "k3-256k" => "k3",
        "k3.1-pro" | "k3.1-pro-highspeed" => "k3.1-pro",
        _ => &model,
    };
    Some(format!(
        "cpa:kimi:thinking-replay:{:x}:{:x}",
        Sha256::digest(family.as_bytes()),
        Sha256::digest(session.as_bytes())
    ))
}
fn without_thinking(value: &Value) -> Option<Vec<&Value>> {
    let mut tool = false;
    let mut parts = Vec::new();
    for part in value.as_array()? {
        match text(&part["type"]) {
            "thinking" | "redacted_thinking" => continue,
            "tool_use" => {
                if text(&part["id"]).is_empty() {
                    return None;
                }
                tool = true;
            }
            _ => {}
        }
        parts.push(part);
    }
    tool.then_some(parts)
}
fn restore_content(body: &mut Value, cached: &Value) -> bool {
    let Some(cached_parts) = without_thinking(cached) else {
        return false;
    };
    let Some(messages) = body["messages"].as_array_mut() else {
        return false;
    };
    for message in messages.iter_mut().rev() {
        if !text(&message["role"]).eq_ignore_ascii_case("assistant") {
            continue;
        }
        let content = &message["content"];
        if content == cached {
            return false;
        }
        if content.as_array().is_some_and(|parts| {
            parts
                .iter()
                .any(|p| matches!(text(&p["type"]), "thinking" | "redacted_thinking"))
        }) {
            continue;
        }
        if without_thinking(content).as_ref() == Some(&cached_parts) {
            message["content"] = cached.clone();
            return true;
        }
    }
    false
}
pub(super) async fn restore(
    state: &ClaudeState,
    request: &mut ExecutionRequest,
    context: &RequestContext,
    cancel: &CancellationToken,
) -> Option<ReplaySnapshot> {
    let key = key(request, context)?;
    let result = async {
        for _ in 0..4 {
            let previous = if let Some(raw) = state.get(&key, cancel).await? {
                raw
            } else {
                let raw = envelope(None);
                if !state.cas(&key, None, raw.clone(), TTL, cancel).await? {
                    continue;
                }
                raw
            };
            let Some(content) = decode(&previous) else {
                tracing::warn!("invalid Kimi thinking replay value");
                return Ok(None);
            };
            if let Err(error) = state.expire(&key, TTL, cancel).await {
                tracing::warn!(%error, "Kimi thinking replay TTL refresh failed");
            }
            let mut applied = false;
            if let Some(cached) = content {
                if let Ok(mut body) = serde_json::from_slice::<Value>(&request.payload) {
                    applied = restore_content(&mut body, &cached);
                    if applied {
                        request.payload = Bytes::from(body.to_string());
                    }
                }
            }
            return Ok(Some(ReplaySnapshot {
                key,
                previous: Some(previous),
                applied,
            }));
        }
        tracing::warn!("could not reserve absent Kimi thinking replay state");
        Ok(None)
    }
    .await;
    match result {
        Ok(snapshot) => snapshot,
        Err(error) => {
            let error: ExecutionError = error;
            tracing::warn!(%error, "Kimi thinking replay cache read failed");
            None
        }
    }
}
pub(super) async fn cache(
    state: &ClaudeState,
    replay: &ReplaySnapshot,
    content: Value,
    cancel: &CancellationToken,
) {
    let replayable = content.as_array().is_some_and(|p| {
        p.iter()
            .any(|p| text(&p["type"]) == "thinking" && !text(&p["signature"]).is_empty())
            && p.iter()
                .any(|p| text(&p["type"]) == "tool_use" && !text(&p["id"]).is_empty())
    });
    // Oversized completed content leaves the prior generation intact, as in the source cache.
    if replayable && !content_valid(&content) {
        return;
    }
    let raw = envelope(replayable.then_some(content));
    if let Err(error) = state
        .cas(&replay.key, replay.previous.clone(), raw, TTL, cancel)
        .await
    {
        tracing::warn!(%error, "Kimi thinking replay cache replace failed");
    }
}

#[derive(Default)]
struct Accumulator {
    blocks: BTreeMap<i64, Block>,
    observed: bool,
    complete: bool,
    upstream_error: bool,
    abandoned: bool,
    bytes: usize,
}
struct Block {
    value: Value,
    arguments: Option<String>,
    initialized: [bool; 3],
    finished: bool,
}
impl Accumulator {
    fn abandon(&mut self) {
        self.abandoned = true;
        self.blocks.clear();
        self.bytes = 0;
    }
    fn observe(&mut self, value: Value) {
        match value["type"].as_str() {
            Some("message_start") => self.observed = true,
            Some("message_stop") => self.complete = true,
            Some("error") => {
                self.upstream_error = true;
                self.abandon();
            }
            Some("content_block_start") if !self.abandoned => {
                let index = value["index"].as_i64().unwrap_or(0);
                let block = &value["content_block"];
                self.bytes += block.to_string().len();
                if !block.is_object()
                    || self.blocks.len() >= MAX_BLOCKS
                    || self.blocks.contains_key(&index)
                    || self.bytes > MAX_BYTES
                {
                    self.abandon();
                    return;
                }
                self.blocks.insert(
                    index,
                    Block {
                        value: block.clone(),
                        arguments: None,
                        initialized: [false; 3],
                        finished: false,
                    },
                );
            }
            Some("content_block_delta") if !self.abandoned => {
                let index = value["index"].as_i64().unwrap_or(0);
                let Some(block) = self.blocks.get_mut(&index) else {
                    self.abandon();
                    return;
                };
                let delta = &value["delta"];
                let field = match text(&delta["type"]) {
                    "text_delta" => "text",
                    "thinking_delta" => "thinking",
                    "signature_delta" => "signature",
                    "input_json_delta" => "partial_json",
                    _ => {
                        self.abandon();
                        return;
                    }
                };
                if let Some(index) = ["text", "thinking", "signature"]
                    .iter()
                    .position(|candidate| *candidate == field)
                {
                    if !block.initialized[index] {
                        self.bytes += block.value[field].as_str().unwrap_or("").len();
                        block.initialized[index] = true;
                    }
                }
                let suffix = delta[field].as_str().unwrap_or("");
                self.bytes += suffix.len();
                if self.bytes > MAX_BYTES {
                    self.abandon();
                    return;
                }
                if field == "partial_json" {
                    block.arguments.get_or_insert_default().push_str(suffix);
                } else {
                    let mut s = block.value[field].as_str().unwrap_or("").to_owned();
                    s.push_str(suffix);
                    block.value[field] = json!(s);
                }
            }
            Some("content_block_stop") if !self.abandoned => {
                let index = value["index"].as_i64().unwrap_or(0);
                let Some(block) = self.blocks.get_mut(&index) else {
                    self.abandon();
                    return;
                };
                if let Some(arguments) = &block.arguments {
                    let Ok(input) = serde_json::from_str::<Value>(arguments) else {
                        self.abandon();
                        return;
                    };
                    block.value["input"] = input;
                }
                block.finished = true;
            }
            _ => {}
        }
    }
    fn content(&mut self) -> Option<Value> {
        if !self.observed
            || !self.complete
            || self.abandoned
            || self.upstream_error
            || self.blocks.values().any(|b| !b.finished)
        {
            return None;
        }
        let content = json!(
            std::mem::take(&mut self.blocks)
                .into_values()
                .map(|b| b.value)
                .collect::<Vec<_>>()
        );
        (content.to_string().len() <= MAX_BYTES).then_some(content)
    }
}
pub(super) fn body(
    body: Body,
    store: ClaudeState,
    replay: ReplaySnapshot,
    cancel: CancellationToken,
) -> Body {
    struct State {
        body: axum::body::BodyDataStream,
        decoder: crate::translate::openai::SseDecoder,
        accumulator: Accumulator,
        failed: bool,
        store: ClaudeState,
        replay: ReplaySnapshot,
        cancel: CancellationToken,
    }
    let state = State {
        body: body.into_data_stream(),
        decoder: Default::default(),
        accumulator: Default::default(),
        failed: false,
        store,
        replay,
        cancel,
    };
    Body::from_stream(stream::unfold(state, |mut state| async move {
        let chunk = tokio::select! { _ = state.cancel.cancelled() => return None, chunk = state.body.next() => chunk };
        let Some(chunk) = chunk else {
            if let Some(frame) = state.decoder.finish() {
                let payload = crate::translate::openai::event_data(&frame);
                if !payload.trim_ascii().is_empty() && payload.trim_ascii() != b"[DONE]" {
                    match serde_json::from_slice(&payload) {
                        Ok(value) => state.accumulator.observe(value),
                        Err(_) => state.accumulator.abandon(),
                    }
                }
            }
            if !state.failed {
                if let Some(content) = state.accumulator.content() {
                    cache(&state.store, &state.replay, content, &state.cancel).await;
                } else if state.accumulator.upstream_error && state.replay.applied {
                    cache(&state.store, &state.replay, json!([]), &state.cancel).await;
                }
            }
            return None;
        };
        match &chunk {
            Ok(bytes) => {
                for frame in state.decoder.push(bytes) {
                    let payload = crate::translate::openai::event_data(&frame);
                    if payload.trim_ascii().is_empty() || payload.trim_ascii() == b"[DONE]" {
                        continue;
                    }
                    match serde_json::from_slice(&payload) {
                        Ok(value) => state.accumulator.observe(value),
                        Err(_) => state.accumulator.abandon(),
                    }
                }
            }
            Err(_) => state.failed = true,
        }
        Some((chunk, state))
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn source_session_keys_match_pinned_go_namespace() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/compat/kimi/replay.json"
        ))
        .unwrap();
        for case in fixture["sessions"].as_array().unwrap() {
            let payload = Bytes::from(case["input"].to_string());
            let mut request = ExecutionRequest {
                model: Arc::from("kimi-k3-256k"),
                payload: payload.clone(),
                original_payload: payload,
                source_format: Arc::from("claude"),
                response_format: Arc::from("claude"),
                stream: false,
                operation: Arc::from("generate"),
                method: Method::POST,
                path: Arc::from("/v1/messages"),
                headers: HeaderMap::new(),
                query: vec![],
                metadata: BTreeMap::new(),
                proxy_override: None,
            };
            if let Some(headers) = case["headers"].as_object() {
                for (name, value) in headers {
                    request.headers.insert(
                        http::HeaderName::from_bytes(name.as_bytes()).unwrap(),
                        value.as_str().unwrap().parse().unwrap(),
                    );
                }
            }
            let caller = case["caller"].as_str().unwrap();
            let execution = case["execution"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(Arc::from);
            let context = RequestContext {
                request_id: uuid::Uuid::nil(),
                trace_id: Arc::from(""),
                access: Default::default(),
                client_metadata: Default::default(),
                scope: Default::default(),
                requested_model: Arc::from("kimi-k3-256k"),
                route: Arc::from("/v1/messages"),
                source_format: Arc::from("claude"),
                target_format: Arc::from("claude"),
                session_id: None,
                parent_session_id: None,
                execution_session_id: execution,
                translation_hooks: None,
                caller_scope: Arc::from(""),
                client_key_hash: (!caller.is_empty())
                    .then(|| Sha256::digest(caller.as_bytes()).into()),
                http_log: None,
                plugin_nested_execution: None,
                antigravity_credits: false,
                request_capture: None,
            };
            assert_eq!(
                key(&request, &context).unwrap_or_default(),
                case["key"].as_str().unwrap(),
                "{}",
                case["name"]
            );
        }
    }
    #[test]
    fn generation_envelopes_and_content_bounds() {
        let content = json!([{"type":"thinking","signature":"s"},{"type":"tool_use","id":"c"}]);
        assert_eq!(
            decode(&envelope(Some(content.clone()))),
            Some(Some(content))
        );
        assert_eq!(decode(&envelope(None)), Some(None));
        assert_eq!(decode(br#"{"generation":"","deleted":true}"#), None);
        assert!(!content_valid(&json!(vec![json!({}); 513])));
        assert!(!content_valid(&json!(["x".repeat(MAX_BYTES)])));
    }
    #[test]
    fn restore_requires_tool_identity_and_preserves_complete_content() {
        let cached = json!([{"type":"thinking","thinking":"secret","signature":"s"},{"type":"text","text":"hello"},{"type":"tool_use","id":"c","name":"f","input":{"x":1}},{"type":"vendor","extra":true}]);
        let mut body = json!({"messages":[{"role":"assistant","content":cached.as_array().unwrap()[1..].to_vec()}]});
        assert!(restore_content(&mut body, &cached));
        assert_eq!(body["messages"][0]["content"], cached);
        assert!(!restore_content(&mut body, &cached));
        assert!(without_thinking(&json!([{"type":"text","text":"hello"}])).is_none());
    }
    #[test]
    fn stream_never_invents_arguments_or_accepts_unfinished_blocks() {
        let mut a = Accumulator::default();
        for event in [
            json!({"type":"message_start"}),
            json!({"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"c","input":{}}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{"}}),
            json!({"type":"content_block_stop","index":0}),
            json!({"type":"message_stop"}),
        ] {
            a.observe(event);
        }
        assert!(a.content().is_none());
    }
    #[tokio::test]
    async fn native_envelope_cas_fences_delete_replace_and_aba() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/compat/kimi/replay.json"
        ))
        .unwrap();
        let directory = tempfile::tempdir().unwrap();
        let state = ClaudeState::Local(Arc::new(
            crate::runtime::kv::BoltStore::open(&directory.path().join("kv.db")).unwrap(),
        ));
        let cancel = CancellationToken::new();
        let key = "cpa:kimi:thinking-replay:generations";
        let reserved = envelope(None);
        assert!(
            state
                .cas(key, None, reserved.clone(), TTL, &cancel)
                .await
                .unwrap()
        );
        let snapshot = ReplaySnapshot {
            key: key.into(),
            previous: Some(reserved.clone()),
            applied: false,
        };
        cache(&state, &snapshot, fixture["content"].clone(), &cancel).await;
        let latest = state.get(key, &cancel).await.unwrap().unwrap();
        assert_ne!(latest, reserved);
        cache(&state, &snapshot, json!([]), &cancel).await;
        assert_eq!(state.get(key, &cancel).await.unwrap().unwrap(), latest);
        let snapshot = ReplaySnapshot {
            key: key.into(),
            previous: Some(latest),
            applied: false,
        };
        cache(&state, &snapshot, json!([]), &cancel).await;
        let deleted = state.get(key, &cancel).await.unwrap().unwrap();
        assert_eq!(decode(&deleted), Some(None));
        cache(&state, &snapshot, fixture["content"].clone(), &cancel).await;
        assert_eq!(state.get(key, &cancel).await.unwrap().unwrap(), deleted);
    }
}

#[cfg(test)]
mod stream_cache_tests {
    use super::*;
    use http_body_util::BodyExt;

    #[tokio::test]
    async fn cache_writes_require_complete_content_and_error_clears_require_applied_replay() {
        let content = json!([
            {"type":"thinking","thinking":"seed","signature":"signed"},
            {"type":"tool_use","id":"call_1","name":"f","input":{"seed":true}}
        ]);
        let complete = [
            json!({"type":"message_start"}),
            json!({"type":"content_block_start","index":1,"content_block":{"type":"tool_use","id":"call_2","name":"f","input":{},"vendor":true}}),
            json!({"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"{\"value\":"}}),
            json!({"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"9007199254740993}"}}),
            json!({"type":"content_block_stop","index":1}),
            json!({"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":"pre","signature":"sig"}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"fix"}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"nature"}}),
            json!({"type":"content_block_stop","index":0}),
            json!({"type":"message_stop"}),
        ].iter().map(|event| format!("data: {event}\n\n")).collect::<String>();
        let explicit_error = "data: {\"type\":\"error\",\"error\":{\"message\":\"rejected\"}}\n\n";
        for (name, raw, transport_error, applied, expected) in [
            ("complete", complete.clone(), false, true, "replaced"),
            (
                "final_frame_without_blank",
                complete.trim_end().to_owned(),
                false,
                true,
                "replaced",
            ),
            (
                "incomplete",
                complete.replace("data: {\"type\":\"message_stop\"}\n\n", ""),
                false,
                true,
                "unchanged",
            ),
            (
                "applied_error",
                explicit_error.into(),
                false,
                true,
                "deleted",
            ),
            (
                "unapplied_error",
                explicit_error.into(),
                false,
                false,
                "unchanged",
            ),
            (
                "transport_error_after_error",
                explicit_error.into(),
                true,
                true,
                "unchanged",
            ),
            (
                "malformed",
                "data: {\n\ndata: {\"type\":\"message_stop\"}\n\n".into(),
                false,
                true,
                "unchanged",
            ),
            (
                "completed_without_tools",
                "data: {\"type\":\"message_start\"}\n\ndata: {\"type\":\"message_stop\"}\n\n"
                    .into(),
                false,
                false,
                "deleted",
            ),
        ] {
            let directory = tempfile::tempdir().unwrap();
            let state = ClaudeState::Local(Arc::new(
                crate::runtime::kv::BoltStore::open(&directory.path().join("kv.db")).unwrap(),
            ));
            let cancel = CancellationToken::new();
            let previous = envelope(Some(content.clone()));
            state
                .set(name, previous.clone(), TTL, false, &cancel)
                .await
                .unwrap();
            let replay = ReplaySnapshot {
                key: name.into(),
                previous: Some(previous.clone()),
                applied,
            };
            let mut chunks = raw
                .as_bytes()
                .chunks(7)
                .map(|chunk| Ok(Bytes::copy_from_slice(chunk)))
                .collect::<Vec<_>>();
            if transport_error {
                chunks.push(Err(std::io::Error::other("upstream disconnected")));
            }
            let wrapped = body(
                Body::from_stream(stream::iter(chunks)),
                state.clone(),
                replay,
                cancel.clone(),
            );
            assert_eq!(wrapped.collect().await.is_err(), transport_error, "{name}");
            let actual = state.get(name, &cancel).await.unwrap().unwrap();
            match expected {
                "unchanged" => assert_eq!(actual, previous, "{name}"),
                "deleted" => assert_eq!(decode(&actual), Some(None), "{name}"),
                "replaced" => {
                    assert_ne!(actual, previous, "{name}");
                    assert_eq!(
                        decode(&actual),
                        Some(Some(json!([
                            {"type":"thinking","thinking":"prefix","signature":"signature"},
                            {"type":"tool_use","id":"call_2","name":"f","input":{"value":9007199254740993u64},"vendor":true}
                        ]))),
                        "{name}"
                    );
                }
                _ => unreachable!(),
            }
        }
    }

    #[test]
    fn initial_delta_text_counts_toward_source_reconstruction_bound() {
        let mut accumulator = Accumulator::default();
        accumulator.observe(json!({"type":"message_start"}));
        accumulator.observe(json!({"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":"x".repeat(MAX_BYTES / 2),"signature":"s"}}));
        accumulator.observe(json!({"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":""}}));
        accumulator.observe(json!({"type":"content_block_stop","index":0}));
        accumulator.observe(json!({"type":"message_stop"}));
        assert!(accumulator.content().is_none());
    }
}
