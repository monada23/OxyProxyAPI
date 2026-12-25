use super::{array, copy, encode, error, first, kind, text};
use crate::{
    core::{ExecutionError, RequestContext},
    registry::ModelInfo,
};
use bytes::{Bytes, BytesMut};
use serde_json::{Value, json};
use std::collections::BTreeMap;

#[derive(Default, Debug)]
pub struct SseDecoder {
    buffer: BytesMut,
}
impl SseDecoder {
    pub fn push(&mut self, bytes: &[u8]) -> Vec<Bytes> {
        self.buffer.extend_from_slice(bytes);
        let mut out = Vec::new();
        loop {
            let lf = self
                .buffer
                .windows(2)
                .position(|w| w == b"\n\n")
                .map(|p| (p, 2));
            let crlf = self
                .buffer
                .windows(4)
                .position(|w| w == b"\r\n\r\n")
                .map(|p| (p, 4));
            let next = match (lf, crlf) {
                (Some(a), Some(b)) => Some(if a.0 < b.0 { a } else { b }),
                (a, b) => a.or(b),
            };
            let Some((pos, len)) = next else {
                break;
            };
            out.push(self.buffer.split_to(pos + len).freeze());
        }
        out
    }
    pub fn finish(&mut self) -> Option<Bytes> {
        if self.buffer.is_empty() {
            None
        } else {
            Some(self.buffer.split().freeze())
        }
    }
}
pub fn event_data(frame: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut found = false;
    for line in frame.split(|b| *b == b'\n') {
        let line = line.trim_ascii();
        if let Some(data) = line.strip_prefix(b"data:") {
            if found {
                out.push(b'\n');
            }
            out.extend_from_slice(data.strip_prefix(b" ").unwrap_or(data));
            found = true;
        }
    }
    if found { out } else { frame.to_vec() }
}
fn event(name: &str, value: &Value) -> Bytes {
    Bytes::from(format!("event: {name}\ndata: {value}\n\n"))
}
fn data(value: &Value) -> Bytes {
    Bytes::from(format!("data: {value}\n\n"))
}
fn number(v: &Value) -> i64 {
    v.as_i64().unwrap_or(0)
}
fn reasoning_texts(v: &Value) -> Vec<String> {
    if let Some(s) = v.as_str() {
        return if s.is_empty() {
            Vec::new()
        } else {
            vec![s.into()]
        };
    }
    if let Some(a) = v.as_array() {
        return a.iter().flat_map(reasoning_texts).collect();
    }
    for key in ["text", "thinking", "content"] {
        if let Some(s) = v[key].as_str().filter(|s| !s.is_empty()) {
            return vec![s.into()];
        }
    }
    Vec::new()
}
fn object_reasoning(v: &Value) -> Vec<String> {
    let mut out = reasoning_texts(&v["reasoning_content"]);
    if out.is_empty() {
        out = reasoning_texts(&v["reasoning"]);
    }
    out
}
fn content_segments(v: &Value) -> Vec<(bool, String)> {
    if let Some(s) = v.as_str() {
        return vec![(false, s.into())];
    }
    let mut out = Vec::new();
    for p in array(v) {
        if let Some(s) = p.as_str() {
            out.push((false, s.into()));
            continue;
        }
        match kind(p) {
            "thinking" | "reasoning" => {
                for s in reasoning_texts(p) {
                    out.push((true, s));
                }
            }
            "text" | "output_text" | "input_text" | "" => {
                if let Some(s) = p["text"].as_str() {
                    out.push((false, s.into()));
                }
            }
            _ => {}
        }
    }
    out
}
fn object_arguments(raw: &str) -> Value {
    serde_json::from_str::<Value>(raw)
        .ok()
        .filter(Value::is_object)
        .unwrap_or_else(|| json!({}))
}
fn claude_id(id: &str) -> String {
    id.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '_' | '-') {
                c
            } else {
                '_'
            }
        })
        .collect()
}
fn claude_finish(reason: &str, tools: bool) -> &'static str {
    match reason {
        "length" => "max_tokens",
        "content_filter" => "end_turn",
        _ if tools => "tool_use",
        _ => "end_turn",
    }
}
fn gemini_finish(reason: &str) -> &'static str {
    match reason {
        "length" => "MAX_TOKENS",
        "content_filter" => "SAFETY",
        _ => "STOP",
    }
}
fn claude_usage(u: &Value) -> Value {
    let cached = number(&u["prompt_tokens_details"]["cached_tokens"]);
    let write = number(first(
        &u["prompt_tokens_details"],
        &["cache_write_tokens", "cache_creation_tokens"],
    ));
    let mut result = json!({"input_tokens":number(&u["prompt_tokens"]).saturating_sub(cached.max(0)).saturating_sub(write.max(0)).max(0),"output_tokens":number(&u["completion_tokens"])});
    if cached > 0 {
        result["cache_read_input_tokens"] = json!(cached);
    }
    if write > 0 {
        result["cache_creation_input_tokens"] = json!(write);
    }
    result
}
fn responses_usage(u: &Value) -> Value {
    if !["prompt_tokens", "completion_tokens", "total_tokens"]
        .iter()
        .any(|k| u.get(*k).is_some())
    {
        return u.clone();
    }
    let mut out = json!({"input_tokens":number(&u["prompt_tokens"]),"output_tokens":number(&u["completion_tokens"]),"total_tokens":number(&u["total_tokens"])});
    if let Some(cached) = u.pointer("/prompt_tokens_details/cached_tokens") {
        out["input_tokens_details"] = json!({"cached_tokens":cached});
    }
    if let Some(reasoning) = u
        .pointer("/output_tokens_details/reasoning_tokens")
        .or_else(|| u.pointer("/completion_tokens_details/reasoning_tokens"))
    {
        out["output_tokens_details"] = json!({"reasoning_tokens":reasoning});
    }
    out
}
fn gemini_usage(u: &Value) -> Value {
    let mut out = json!({});
    for (from, to) in [
        ("prompt_tokens", "promptTokenCount"),
        ("completion_tokens", "candidatesTokenCount"),
        ("total_tokens", "totalTokenCount"),
    ] {
        copy(u, &mut out, from, to);
    }
    if out.get("totalTokenCount").is_none()
        && (out.get("promptTokenCount").is_some() || out.get("candidatesTokenCount").is_some())
    {
        out["totalTokenCount"] =
            json!(number(&out["promptTokenCount"]) + number(&out["candidatesTokenCount"]));
    }
    if let Some(v) = u
        .pointer("/completion_tokens_details/reasoning_tokens")
        .or_else(|| u.pointer("/output_tokens_details/reasoning_tokens"))
        .filter(|v| number(v) > 0)
    {
        out["thoughtsTokenCount"] = v.clone();
    }
    if let Some(v) = u
        .pointer("/prompt_tokens_details/cached_tokens")
        .or_else(|| u.pointer("/input_tokens_details/cached_tokens"))
        .filter(|v| number(v) > 0)
    {
        out["cachedContentTokenCount"] = v.clone();
    }
    out
}
fn interactions_usage(u: &Value) -> Value {
    let mut out = json!({});
    for (from, to, total) in [
        ("prompt_tokens", "input_tokens", "total_input_tokens"),
        ("completion_tokens", "output_tokens", "total_output_tokens"),
        ("total_tokens", "total_tokens", "total_tokens"),
    ] {
        if let Some(v) = u.get(from) {
            out[to] = v.clone();
            out[total] = v.clone();
        }
    }
    for (path, to, total) in [
        (
            "/prompt_tokens_details/cached_tokens",
            "cached_tokens",
            "total_cached_tokens",
        ),
        (
            "/completion_tokens_details/reasoning_tokens",
            "reasoning_tokens",
            "total_thought_tokens",
        ),
    ] {
        if let Some(v) = u.pointer(path) {
            out[to] = v.clone();
            out[total] = v.clone();
        }
    }
    out
}
fn echo(request: &Value, out: &mut Value) {
    for key in [
        "instructions",
        "max_output_tokens",
        "model",
        "parallel_tool_calls",
        "previous_response_id",
        "prompt_cache_key",
        "reasoning",
        "service_tier",
        "store",
        "temperature",
        "text",
        "tool_choice",
        "tools",
        "top_logprobs",
        "top_p",
        "truncation",
        "user",
        "metadata",
        "safety_identifier",
    ] {
        copy(request, out, key, key);
    }
    if out.get("max_output_tokens").is_none() {
        copy(request, out, "max_tokens", "max_output_tokens");
    }
}
struct ResponseTools {
    by_chat: BTreeMap<String, super::request::ToolDeclaration>,
    by_raw: BTreeMap<String, String>,
    by_local: BTreeMap<String, String>,
}
impl ResponseTools {
    fn new(original: &Value) -> Self {
        let mut index = Self {
            by_chat: BTreeMap::new(),
            by_raw: BTreeMap::new(),
            by_local: BTreeMap::new(),
        };
        for d in super::request::declarations(original) {
            index
                .by_raw
                .entry(super::request::qualified_tool_name(&d.namespace, &d.name))
                .or_insert_with(|| d.chat_name.clone());
            index
                .by_local
                .entry(d.name.clone())
                .and_modify(|name| name.clear())
                .or_insert_with(|| d.chat_name.clone());
            index.by_chat.insert(d.chat_name.clone(), d);
        }
        index
    }
    fn canonical_name(&self, name: &str) -> String {
        if self.by_chat.contains_key(name) {
            return name.to_owned();
        }
        if let Some(name) = self.by_raw.get(name) {
            return name.clone();
        }
        if let Some(name) = self.by_local.get(name).filter(|s| !s.is_empty()) {
            return name.clone();
        }
        let candidate = super::request::cap_tool_name(name);
        if !self.by_chat.contains_key(&candidate) {
            return candidate;
        }
        for suffix in 1.. {
            let variant = super::request::cap_tool_name(&format!("{candidate}_{suffix}"));
            if !self.by_chat.contains_key(&variant) {
                return variant;
            }
        }
        unreachable!()
    }
    fn single_custom_name(&self) -> Option<&str> {
        let d = self.by_chat.values().next()?;
        (self.by_chat.len() == 1 && d.custom).then_some(d.chat_name.as_str())
    }
}
const INVALID_SHELL_ACTION: &str =
    "invalid shell action: expected nonempty commands strings and optional positive integer limits";
fn shell_failure(id: &str) -> Value {
    json!({"id":id,"object":"response","status":"failed","error":{"type":"server_error","code":"invalid_tool_arguments","message":INVALID_SHELL_ACTION,"param":null}})
}
fn response_tool(
    tools: &ResponseTools,
    name: &str,
    args: &str,
    id: &str,
    status: &str,
) -> Result<Value, ()> {
    let canonical = tools.canonical_name(name);
    let declaration = tools.by_chat.get(&canonical);
    let (name, namespace, custom, ty) =
        declaration.map_or((canonical.trim(), "", false, ""), |d| {
            (
                d.name.as_str(),
                d.namespace.as_str(),
                d.custom,
                kind(&d.tool).trim(),
            )
        });
    if ty == "shell" {
        let action = if status == "in_progress" {
            json!({"commands":[]})
        } else {
            let action: Value = serde_json::from_str(args).map_err(|_| ())?;
            let object = action.as_object().ok_or(())?;
            let commands = action["commands"].as_array().ok_or(())?;
            if commands.is_empty()
                || commands
                    .iter()
                    .any(|c| c.as_str().is_none_or(|s| s.trim().is_empty()))
                || object.iter().any(|(key, value)| match key.as_str() {
                    "commands" => false,
                    "timeout_ms" | "max_output_length" => {
                        !value.is_null()
                            && value.as_f64().is_none_or(|n| n <= 0.0 || n.fract() != 0.0)
                    }
                    _ => true,
                })
            {
                return Err(());
            }
            action
        };
        return Ok(
            json!({"id":format!("sh_{id}"),"type":"shell_call","status":status,"call_id":id,"action":action}),
        );
    }
    if ty == "tool_search" {
        let args = serde_json::from_str::<Value>(args)
            .ok()
            .filter(Value::is_object);
        let status = if status == "completed" && args.is_none() {
            "incomplete"
        } else {
            status
        };
        return Ok(
            json!({"id":format!("tsc_{id}"),"type":"tool_search_call","status":status,"execution":"client","call_id":id,"arguments":args.unwrap_or_else(|| json!({}))}),
        );
    }
    let mut item = if custom && name.trim() != "apply_patch" {
        let parsed =
            serde_json::from_str::<BTreeMap<String, &serde_json::value::RawValue>>(args).ok();
        let input = parsed.as_ref().and_then(|v| v.get("input"));
        let input = input.map_or_else(
            || args.to_owned(),
            |raw| {
                serde_json::from_str::<String>(raw.get()).unwrap_or_else(|_| raw.get().to_owned())
            },
        );
        json!({"id":format!("ctc_{id}"),"type":"custom_tool_call","status":status,"input":input,"call_id":id,"name":name})
    } else {
        json!({"id":format!("fc_{id}"),"type":"function_call","status":status,"arguments":args,"call_id":id,"name":name})
    };
    if !namespace.is_empty() {
        item["namespace"] = json!(namespace);
    }
    Ok(item)
}
fn translate_nonstream_inner(
    source: &str,
    _model: &str,
    original: Bytes,
    translated: Bytes,
    body: Bytes,
    _context: &RequestContext,
    _info: Option<&ModelInfo>,
) -> Result<Bytes, ExecutionError> {
    if !matches!(
        source,
        "claude" | "gemini" | "interactions" | "openai-response" | "openai-responses"
    ) {
        return Ok(body);
    }
    let root: Value = serde_json::from_slice(&body).map_err(|e| error(e.to_string()))?;
    let original: Value = serde_json::from_slice(&original).unwrap_or(Value::Null);
    let request: Value = serde_json::from_slice(&translated).unwrap_or(Value::Null);
    let output = match source {
        "claude" => {
            let choice = &root["choices"][0];
            let m = &choice["message"];
            let mut content = Vec::new();
            for s in object_reasoning(m) {
                if !s.trim().is_empty() {
                    content.push(json!({"type":"thinking","thinking":s}));
                }
            }
            for (thought, s) in content_segments(&m["content"]) {
                if !s.is_empty() {
                    content.push(if thought {
                        json!({"type":"thinking","thinking":s})
                    } else {
                        json!({"type":"text","text":s})
                    });
                }
            }
            for call in array(&m["tool_calls"]) {
                content.push(json!({"type":"tool_use","id":claude_id(text(&call["id"])),"name":text(&call["function"]["name"]),"input":object_arguments(text(&call["function"]["arguments"]))}));
            }
            json!({"id":text(&root["id"]),"type":"message","role":"assistant","model":text(&root["model"]),"content":content,"stop_reason":claude_finish(text(&choice["finish_reason"]),!array(&m["tool_calls"]).is_empty()),"stop_sequence":null,"usage":claude_usage(&root["usage"])})
        }
        "gemini" => {
            let mut candidates = Vec::new();
            for (i, c) in array(&root["choices"]).iter().enumerate() {
                let m = &c["message"];
                let mut parts = Vec::new();
                for s in object_reasoning(m) {
                    if !s.is_empty() {
                        parts.push(json!({"thought":true,"text":s}));
                    }
                }
                for (thought, s) in content_segments(&m["content"]) {
                    if !s.is_empty() {
                        parts.push(if thought {
                            json!({"thought":true,"text":s})
                        } else {
                            json!({"text":s})
                        });
                    }
                }
                for call in array(&m["tool_calls"]) {
                    if call["type"] != "function" {
                        continue;
                    }
                    let mut p = json!({"functionCall":{"name":text(&call["function"]["name"]),"args":object_arguments(text(&call["function"]["arguments"]))}});
                    if !text(&call["id"]).is_empty() {
                        p["functionCall"]["id"] = call["id"].clone();
                    }
                    if let Some(sig) = call.pointer("/extra_content/google/thought_signature") {
                        p["thoughtSignature"] = sig.clone();
                    }
                    parts.push(p);
                }
                let mut c_out = json!({"content":{"parts":parts,"role":"model"},"index":c["index"].as_i64().unwrap_or(i as i64)});
                if let Some(reason) = c["finish_reason"].as_str().filter(|s| !s.is_empty()) {
                    c_out["finishReason"] = json!(gemini_finish(reason));
                }
                candidates.push(c_out);
            }
            if candidates.is_empty() {
                candidates.push(json!({"content":{"parts":[],"role":"model"},"index":0}));
            }
            let mut out = json!({"candidates":candidates});
            copy(&root, &mut out, "model", "model");
            if root["usage"].is_object() {
                out["usageMetadata"] = gemini_usage(&root["usage"]);
            }
            out
        }
        "interactions" => {
            let mut steps = Vec::new();
            let mut reason = None;
            for c in array(&root["choices"]) {
                let m = &c["message"];
                for s in reasoning_texts(&m["reasoning_content"]) {
                    steps.push(json!({"type":"thought","content":[{"type":"text","text":s}]}));
                }
                if let Some(s) = m["content"].as_str().filter(|s| !s.is_empty()) {
                    steps.push(json!({"type":"model_output","content":[{"type":"text","text":s}]}));
                }
                for t in array(&m["tool_calls"]) {
                    let mut step = json!({"type":"function_call","name":text(&t["function"]["name"]),"arguments":object_arguments(text(&t["function"]["arguments"]))});
                    if !text(&t["id"]).is_empty() {
                        step["id"] = t["id"].clone();
                    }
                    steps.push(step);
                }
                if c.get("finish_reason").is_some() {
                    reason = Some(c["finish_reason"].clone());
                }
            }
            let mut out = json!({"id":root["id"].as_str().filter(|s|!s.is_empty()).map_or_else(||format!("interaction_{}",uuid::Uuid::new_v4()),str::to_owned),"status":"completed","object":"interaction","model":_model,"steps":steps});
            if let Some(r) = reason {
                out["finish_reason"] = r;
            }
            if root.get("usage").is_some() {
                out["usage"] = interactions_usage(&root["usage"]);
            }
            out
        }
        _ => {
            let response_tools = ResponseTools::new(if original.is_null() {
                &request
            } else {
                &original
            });
            let id = root["id"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map_or_else(|| format!("resp_{}", uuid::Uuid::new_v4()), str::to_owned);
            let reason = text(&root["choices"][0]["finish_reason"]);
            let incomplete = matches!(reason, "length" | "content_filter");
            let status = if incomplete {
                "incomplete"
            } else {
                "completed"
            };
            let mut out = json!({"id":id,"object":"response","created_at":root["created"].as_i64().filter(|v|*v!=0).unwrap_or_else(||chrono::Utc::now().timestamp()),"status":status,"background":false,"error":null,"incomplete_details":if incomplete{json!({"reason":if reason=="length"{"max_output_tokens"}else{"content_filter"}})}else{Value::Null}});
            echo(&request, &mut out);
            if out.get("model").is_none() {
                copy(&root, &mut out, "model", "model");
            }
            let mut items = Vec::new();
            for (i, c) in array(&root["choices"]).iter().enumerate() {
                let m = &c["message"];
                let mut rc = object_reasoning(m).join("");
                let segments = content_segments(&m["content"]);
                if rc.is_empty() {
                    rc = segments
                        .iter()
                        .filter(|(t, _)| *t)
                        .map(|(_, s)| s.as_str())
                        .collect();
                }
                let index = number(&c["index"]);
                if !rc.is_empty() || i == 0 && request.get("reasoning").is_some() {
                    let rid = id.strip_prefix("resp_").unwrap_or(&id);
                    items.push(json!({"id":if i==0{format!("rs_{rid}")}else{format!("rs_{rid}_{index}")},"type":"reasoning","encrypted_content":"","summary":if rc.is_empty(){json!([])}else{json!([{"type":"summary_text","text":rc}])}}));
                }
                let visible = segments
                    .iter()
                    .filter(|(t, _)| !*t)
                    .map(|(_, s)| s.as_str())
                    .collect::<String>();
                if !visible.is_empty() {
                    items.push(json!({"id":format!("msg_{id}_{index}"),"type":"message","status":status,"content":[{"type":"output_text","annotations":[],"logprobs":[],"text":visible}],"role":"assistant"}));
                }
                for (ti, t) in array(&m["tool_calls"]).iter().enumerate() {
                    let call_id = t["id"]
                        .as_str()
                        .filter(|s| !s.is_empty())
                        .map_or_else(|| format!("call_{id}_{index}_{ti}"), str::to_owned);
                    match response_tool(
                        &response_tools,
                        text(&t["function"]["name"]),
                        text(&t["function"]["arguments"]),
                        &call_id,
                        status,
                    ) {
                        Ok(item) => items.push(item),
                        Err(()) => return Ok(encode(&shell_failure(&id))),
                    }
                }
            }
            if !items.is_empty() {
                out["output"] = json!(items);
            }
            if let Some(u) = root.get("usage") {
                out["usage"] = responses_usage(u);
            }
            out
        }
    };
    Ok(encode(&output))
}

#[derive(Clone, Debug, Default)]
struct Tool {
    id: String,
    name: String,
    args: String,
    signature: String,
    block: Option<usize>,
    output: Option<usize>,
    started: bool,
    done: bool,
    sent: usize,
}
pub struct ResponseState {
    pub model: String,
    pub id: String,
    created: i64,
    pub terminal: bool,
    pub finish_reason: String,
    pub usage: Value,
    original: Bytes,
    started: bool,
    estimate_claude_input_tokens: bool,
    done: bool,
    next: usize,
    block: Option<(usize, bool)>,
    open_tool: Option<usize>,
    tools: BTreeMap<usize, Tool>,
    response_tools: BTreeMap<(i64, i64), Tool>,
    tool_index: ResponseTools,
    interleaved: Vec<(bool, String)>,
    seq: u64,
    response_items: BTreeMap<usize, Value>,
    message: Option<(usize, String)>,
    reasoning: Option<(usize, String)>,
    interaction: Option<(usize, String, String)>,
    interaction_completed: bool,
    patch_bridge: Option<crate::providers::meta::patch::Bridge>,
}

pub fn translate_nonstream(
    source: &str,
    model: &str,
    original: Bytes,
    translated: Bytes,
    body: Bytes,
    context: &RequestContext,
    info: Option<&ModelInfo>,
) -> Result<Bytes, ExecutionError> {
    let out = translate_nonstream_inner(
        source,
        model,
        original.clone(),
        translated,
        body,
        context,
        info,
    )?;
    if !matches!(source, "openai-response" | "openai-responses") {
        return Ok(out);
    }
    let mut request: Value = serde_json::from_slice(&original).unwrap_or(Value::Null);
    let names = crate::providers::meta::patch::normalize_request(
        &mut request,
        &serde_json::from_slice(&original).unwrap_or(Value::Null),
    )?;
    if names.is_empty() {
        return Ok(out);
    }
    let mut bridge = crate::providers::meta::patch::Bridge::for_request(&names, &original);
    let value: Value = serde_json::from_slice(&out).map_err(|e| error(e.to_string()))?;
    let events = bridge.transform(json!({"type":"response.completed","response":value}))?;
    bridge.finish()?;
    Ok(encode(
        events
            .last()
            .and_then(|e| e.get("response"))
            .unwrap_or(&Value::Null),
    ))
}
impl ResponseState {
    pub fn with_claude_input_tokens(mut self) -> Self {
        self.estimate_claude_input_tokens = true;
        self
    }
    pub fn finish_patch_stream(&mut self) -> Result<(), ExecutionError> {
        if let Some(bridge) = &mut self.patch_bridge {
            bridge.finish_stream()?;
        }
        Ok(())
    }
    pub fn patch_failure_event(&mut self) -> Option<Bytes> {
        let value = self.patch_bridge.as_mut()?.failure_event()?;
        Some(event("response.failed", &value))
    }
    pub fn new(model: &str, original: Bytes) -> Self {
        let mut request: Value = serde_json::from_slice(&original).unwrap_or(Value::Null);
        let names = crate::providers::meta::patch::normalize_request(
            &mut request,
            &serde_json::from_slice(&original).unwrap_or(Value::Null),
        )
        .unwrap_or_default();
        let patch_bridge = (!names.is_empty())
            .then(|| crate::providers::meta::patch::Bridge::for_request(&names, &original));
        Self {
            model: model.into(),
            id: String::new(),
            created: 0,
            terminal: false,
            finish_reason: String::new(),
            usage: Value::Null,
            tool_index: ResponseTools::new(&request),
            response_tools: BTreeMap::new(),
            original,
            started: false,
            estimate_claude_input_tokens: false,
            done: false,
            next: 0,
            block: None,
            open_tool: None,
            tools: BTreeMap::new(),
            interleaved: Vec::new(),
            seq: 0,
            response_items: BTreeMap::new(),
            message: None,
            reasoning: None,
            interaction: None,
            interaction_completed: false,
            patch_bridge,
        }
    }
    fn response_event(&mut self, name: &str, mut value: Value) -> Bytes {
        self.seq += 1;
        value["type"] = json!(name);
        value["sequence_number"] = json!(self.seq);
        event(name, &value)
    }
    fn close_block(&mut self, out: &mut Vec<Bytes>) {
        if let Some((index, _)) = self.block.take() {
            out.push(event(
                "content_block_stop",
                &json!({"type":"content_block_stop","index":index}),
            ));
        }
    }
    fn claude_text(&mut self, thought: bool, s: &str, out: &mut Vec<Bytes>) {
        if s.is_empty() {
            return;
        }
        if self.open_tool.is_some() {
            if let Some((ty, last)) = self.interleaved.last_mut().filter(|(ty, _)| *ty == thought) {
                let _ = ty;
                last.push_str(s);
            } else if !thought || !s.trim().is_empty() {
                self.interleaved.push((thought, s.into()));
            }
            return;
        }
        if self.block.is_none_or(|(_, ty)| ty != thought) {
            if thought && s.trim().is_empty() {
                return;
            }
            self.close_block(out);
            let index = self.next;
            self.next += 1;
            self.block = Some((index, thought));
            out.push(event("content_block_start",&json!({"type":"content_block_start","index":index,"content_block":if thought{json!({"type":"thinking","thinking":""})}else{json!({"type":"text","text":""})}})));
        }
        let index = self.block.unwrap().0;
        out.push(event("content_block_delta",&json!({"type":"content_block_delta","index":index,"delta":if thought{json!({"type":"thinking_delta","thinking":s})}else{json!({"type":"text_delta","text":s})}})));
    }
    fn claude_tool_start(&mut self, key: usize, out: &mut Vec<Bytes>) {
        self.close_block(out);
        let tool = self.tools.get_mut(&key).unwrap();
        let index = self.next;
        self.next += 1;
        tool.block = Some(index);
        tool.started = true;
        self.open_tool = Some(key);
        out.push(event("content_block_start",&json!({"type":"content_block_start","index":index,"content_block":{"type":"tool_use","id":claude_id(&tool.id),"name":tool.name,"input":{}}})));
    }
    fn claude_finalize(&mut self, out: &mut Vec<Bytes>) {
        self.close_block(out);
        let mut keys: Vec<_> = self.tools.keys().copied().collect();
        if let Some(open) = self.open_tool {
            keys.retain(|k| *k != open);
            keys.insert(0, open);
        }
        for key in keys {
            if self.tools[&key].done {
                continue;
            }
            if !self.tools[&key].started {
                let t = self.tools.get_mut(&key).unwrap();
                if t.id.is_empty() && t.name.is_empty() && t.args.is_empty() {
                    continue;
                }
                if t.name.is_empty() {
                    t.name = format!("tool_{key}");
                }
                self.claude_tool_start(key, out);
            }
            let t = self.tools.get_mut(&key).unwrap();
            let index = t.block.unwrap();
            if !t.args.is_empty() {
                out.push(event("content_block_delta",&json!({"type":"content_block_delta","index":index,"delta":{"type":"input_json_delta","partial_json":t.args}})));
            }
            out.push(event(
                "content_block_stop",
                &json!({"type":"content_block_stop","index":index}),
            ));
            t.done = true;
            self.open_tool = None;
        }
        for (thought, s) in std::mem::take(&mut self.interleaved) {
            self.claude_text(thought, &s, out);
            self.close_block(out);
        }
    }
    fn claude_end(&mut self, out: &mut Vec<Bytes>) {
        if self.done {
            return;
        }
        self.claude_finalize(out);
        let valid_tools = !self.tools.is_empty()
            && self.tools.values().all(|t| {
                t.args.trim().is_empty() || serde_json::from_str::<Value>(&t.args).is_ok()
            });
        let stop =
            if !self.tools.is_empty() && !valid_tools && self.finish_reason != "content_filter" {
                "max_tokens"
            } else {
                claude_finish(&self.finish_reason, valid_tools)
            };
        out.push(event("message_delta",&json!({"type":"message_delta","delta":{"stop_reason":stop,"stop_sequence":null},"usage":claude_usage(&self.usage)})));
        out.push(event("message_stop", &json!({"type":"message_stop"})));
        self.done = true;
    }
}
impl Default for ResponseState {
    fn default() -> Self {
        Self::new("", Bytes::new())
    }
}
pub fn translate_response(
    source: &str,
    model: &str,
    original: Bytes,
    translated: Bytes,
    frame: Bytes,
    state: &mut ResponseState,
    context: &RequestContext,
    info: Option<&ModelInfo>,
) -> Result<Vec<Bytes>, ExecutionError> {
    let done = event_data(&frame).trim_ascii() == b"[DONE]";
    let chunks = translate_response_inner(
        source, model, original, translated, frame, state, context, info,
    )?;
    if !matches!(source, "openai-response" | "openai-responses") {
        return Ok(chunks);
    }
    let Some(bridge) = &mut state.patch_bridge else {
        return Ok(chunks);
    };
    let mut out = Vec::new();
    for chunk in chunks {
        let value =
            serde_json::from_slice(&event_data(&chunk)).map_err(|e| error(e.to_string()))?;
        for value in bridge.transform(value)? {
            out.push(event(value["type"].as_str().unwrap_or("message"), &value));
        }
    }
    if done {
        bridge.finish_stream()?;
    }
    Ok(out)
}
fn translate_response_inner(
    source: &str,
    _model: &str,
    _original: Bytes,
    _translated: Bytes,
    frame: Bytes,
    state: &mut ResponseState,
    _context: &RequestContext,
    _info: Option<&ModelInfo>,
) -> Result<Vec<Bytes>, ExecutionError> {
    if state.done {
        return Ok(Vec::new());
    }
    let payload = event_data(&frame);
    let payload = payload.trim_ascii();
    let done = payload == b"[DONE]";
    if source == "openai"
        || !matches!(
            source,
            "claude" | "gemini" | "interactions" | "openai-response" | "openai-responses"
        )
    {
        if done {
            state.terminal = true;
            state.done = true;
            return Ok(vec![Bytes::from_static(b"data: [DONE]\n\n")]);
        }
        return Ok(vec![Bytes::from(format!(
            "data: {}\n\n",
            String::from_utf8_lossy(payload)
        ))]);
    }
    if done {
        state.terminal = true;
        return match source {
            "claude" => {
                let mut out = Vec::new();
                state.claude_end(&mut out);
                Ok(out)
            }
            "gemini" => {
                state.done = true;
                Ok(Vec::new())
            }
            "interactions" => Ok(interaction_end(state, _model)),
            _ => Ok(responses_end(state)),
        };
    }
    let root: Value = match serde_json::from_slice(payload) {
        Ok(v) => v,
        Err(_) => return Ok(Vec::new()),
    };
    if matches!(source, "openai-response" | "openai-responses")
        && (!root["choices"].is_array()
            || root["object"]
                .as_str()
                .is_some_and(|s| !s.is_empty() && s != "chat.completion.chunk"))
    {
        return Ok(Vec::new());
    }
    if state.created == 0 {
        state.created = number(&root["created"]);
    }
    if state.id.is_empty() {
        state.id = root["id"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map_or_else(|| format!("resp_{}", uuid::Uuid::new_v4()), str::to_owned);
    }
    if let Some(model) = root["model"].as_str().filter(|s| !s.is_empty()) {
        state.model = model.into();
    }
    if let Some(u) = root.get("usage").filter(|u| !u.is_null()) {
        state.usage = u.clone();
    }
    match source {
        "claude" => claude_stream(&root, state),
        "gemini" => gemini_stream(&root, state),
        "interactions" => Ok(interactions_stream(&root, state, _model)),
        _ => Ok(responses_stream(&root, state)),
    }
}
fn claude_stream(root: &Value, state: &mut ResponseState) -> Result<Vec<Bytes>, ExecutionError> {
    let mut out = Vec::new();
    if let Some(delta) = root.pointer("/choices/0/delta") {
        if !state.started {
            let input_tokens = if state.estimate_claude_input_tokens {
                match crate::providers::meta::tokens::count_claude_input(&state.original) {
                    Ok(count) => count,
                    Err(error) => {
                        tracing::warn!(%error, "failed to estimate Claude input tokens");
                        0
                    }
                }
            } else {
                0
            };
            out.push(event("message_start",&json!({"type":"message_start","message":{"id":state.id,"type":"message","role":"assistant","model":state.model,"content":[],"stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":input_tokens,"output_tokens":0}}})));
            state.started = true;
        }
        for s in object_reasoning(delta) {
            state.claude_text(true, &s, &mut out);
        }
        for (thought, s) in content_segments(&delta["content"]) {
            state.claude_text(thought, &s, &mut out);
        }
        for (pos, tc) in array(&delta["tool_calls"]).iter().enumerate() {
            let mut key = tc["index"].as_u64().map_or(pos, |n| n as usize);
            let id = text(&tc["id"]);
            if tc.get("index").is_none()
                && state
                    .tools
                    .get(&key)
                    .is_some_and(|t| !t.id.is_empty() && !id.is_empty() && t.id != id)
            {
                key = state.tools.keys().next_back().map_or(0, |k| k + 1);
            }
            let tool = state.tools.entry(key).or_default();
            if !tool.started {
                if !id.is_empty() {
                    tool.id = id.into();
                }
                if let Some(name) = tc["function"]["name"].as_str().filter(|s| !s.is_empty()) {
                    tool.name = name.into();
                }
            }
            if let Some(args) = tc["function"]["arguments"].as_str() {
                tool.args.push_str(args);
            }
            if state.open_tool.is_none()
                && !tool.started
                && !tool.id.is_empty()
                && !tool.name.is_empty()
            {
                state.claude_tool_start(key, &mut out);
            }
        }
    }
    if let Some(reason) = root
        .pointer("/choices/0/finish_reason")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        state.finish_reason = reason.into();
        state.terminal = true;
        state.claude_finalize(&mut out);
    }
    if root["usage"].is_object()
        && array(&root["choices"]).is_empty()
        && !state.finish_reason.is_empty()
    {
        state.claude_end(&mut out);
    }
    Ok(out)
}
fn gemini_stream(root: &Value, state: &mut ResponseState) -> Result<Vec<Bytes>, ExecutionError> {
    let mut out = Vec::new();
    if array(&root["choices"]).is_empty() {
        if root["usage"].is_object() {
            let mut v = json!({"candidates":[],"usageMetadata":gemini_usage(&root["usage"])});
            copy(root, &mut v, "model", "model");
            out.push(data(&v));
        }
        return Ok(out);
    }
    for choice in array(&root["choices"]) {
        let delta = &choice["delta"];
        let mut base = json!({"candidates":[{"content":{"parts":[],"role":"model"},"index":0}]});
        copy(root, &mut base, "model", "model");
        let segments = object_reasoning(delta)
            .into_iter()
            .map(|s| (true, s))
            .chain(content_segments(&delta["content"]));
        let mut emitted = false;
        for (thought, s) in segments {
            if s.is_empty() {
                continue;
            }
            let mut v = base.clone();
            v["candidates"][0]["content"]["parts"] = if thought {
                json!([{"thought":true,"text":s}])
            } else {
                json!([{"text":s}])
            };
            out.push(data(&v));
            emitted = true;
        }
        for tc in array(&delta["tool_calls"]) {
            if tc["type"]
                .as_str()
                .is_some_and(|s| !s.is_empty() && s != "function")
            {
                continue;
            }
            let key = number(&tc["index"]) as usize;
            let tool = state.tools.entry(key).or_default();
            if !text(&tc["id"]).is_empty() {
                tool.id = text(&tc["id"]).into();
            }
            if !text(&tc["function"]["name"]).is_empty() {
                tool.name = text(&tc["function"]["name"]).into();
            }
            tool.args.push_str(text(&tc["function"]["arguments"]));
            if let Some(sig) = tc
                .pointer("/extra_content/google/thought_signature")
                .and_then(Value::as_str)
            {
                tool.signature = sig.into();
            }
        }
        if let Some(reason) = choice["finish_reason"].as_str().filter(|s| !s.is_empty()) {
            state.finish_reason = reason.into();
            state.terminal = true;
            base["candidates"][0]["finishReason"] = json!(gemini_finish(reason));
            let parts: Vec<_> = std::mem::take(&mut state.tools)
                .into_values()
                .map(|t| {
                    let mut p =
                        json!({"functionCall":{"name":t.name,"args":object_arguments(&t.args)}});
                    if !t.id.is_empty() {
                        p["functionCall"]["id"] = json!(t.id);
                    }
                    if !t.signature.is_empty() {
                        p["thoughtSignature"] = json!(t.signature);
                    }
                    p
                })
                .collect();
            base["candidates"][0]["content"]["parts"] = json!(parts);
            if root["usage"].is_object() {
                base["usageMetadata"] = gemini_usage(&root["usage"]);
            }
            out.push(data(&base));
        } else if root["usage"].is_object() {
            base["usageMetadata"] = gemini_usage(&root["usage"]);
            out.push(data(&base));
        } else if !state.started
            && delta.get("role").is_some()
            && !emitted
            && array(&delta["tool_calls"]).is_empty()
        {
            out.push(data(&base));
        }
    }
    state.started = true;
    Ok(out)
}
fn interaction_stop(state: &mut ResponseState, out: &mut Vec<Bytes>) {
    if let Some((index, _, _)) = state.interaction.take() {
        out.push(event(
            "step.stop",
            &json!({"index":index,"event_type":"step.stop"}),
        ));
    }
}
fn interaction_start(
    state: &mut ResponseState,
    out: &mut Vec<Bytes>,
    model: &str,
    ty: &str,
    id: &str,
    name: &str,
) {
    if !state.started {
        out.push(event("interaction.created",&json!({"interaction":{"id":state.id,"status":"in_progress","object":"interaction","model":model},"event_type":"interaction.created"})));
        out.push(event("interaction.status_update",&json!({"interaction_id":state.id,"status":"in_progress","event_type":"interaction.status_update"})));
        state.started = true;
    }
    if state
        .interaction
        .as_ref()
        .is_some_and(|(_, t, i)| t == ty && (ty != "function_call" || i == id))
    {
        return;
    }
    interaction_stop(state, out);
    let index = state.next;
    state.next += 1;
    state.interaction = Some((index, ty.into(), id.into()));
    let mut step = json!({"type":ty});
    if ty == "function_call" {
        step["id"] = json!(id);
        step["name"] = json!(name);
        step["arguments"] = json!({});
    }
    out.push(event(
        "step.start",
        &json!({"index":index,"step":step,"event_type":"step.start"}),
    ));
}
fn interaction_end(state: &mut ResponseState, model: &str) -> Vec<Bytes> {
    let mut out = Vec::new();
    interaction_stop(state, &mut out);
    if !state.interaction_completed {
        interaction_start(state, &mut out, model, "", "", "");
        state.interaction = None;
        out.retain(|frame| !frame.starts_with(b"event: step.start"));
        let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        out.push(event("interaction.completed",&json!({"interaction":{"id":state.id,"status":"completed","usage":interactions_usage(&state.usage),"created":now,"updated":now,"service_tier":"standard","object":"interaction","model":model},"event_type":"interaction.completed"})));
        state.interaction_completed = true;
    }
    out.push(Bytes::from_static(b"event: done\ndata: [DONE]\n\n"));
    state.done = true;
    out
}
fn interactions_stream(root: &Value, state: &mut ResponseState, model: &str) -> Vec<Bytes> {
    let mut out = Vec::new();
    for c in array(&root["choices"]) {
        let d = &c["delta"];
        for s in reasoning_texts(&d["reasoning_content"]) {
            interaction_start(state, &mut out, model, "thought", "", "");
            let index = state.interaction.as_ref().unwrap().0;
            out.push(event("step.delta",&json!({"index":index,"delta":{"content":{"text":s,"type":"text"},"type":"thought_summary"},"event_type":"step.delta"})));
        }
        if let Some(s) = d["content"].as_str().filter(|s| !s.is_empty()) {
            interaction_start(state, &mut out, model, "model_output", "", "");
            let index = state.interaction.as_ref().unwrap().0;
            out.push(event(
                "step.delta",
                &json!({"index":index,"delta":{"text":s,"type":"text"},"event_type":"step.delta"}),
            ));
        }
        for tc in array(&d["tool_calls"]) {
            let key = number(&tc["index"]) as usize;
            let t = state.tools.entry(key).or_default();
            if !text(&tc["id"]).is_empty() {
                t.id = text(&tc["id"]).into();
            }
            if !text(&tc["function"]["name"]).is_empty() {
                t.name = text(&tc["function"]["name"]).into();
            }
            let id = if t.id.is_empty() {
                format!("call_{key}")
            } else {
                t.id.clone()
            };
            let name = t.name.clone();
            interaction_start(state, &mut out, model, "function_call", &id, &name);
            if let Some(args) = tc["function"]["arguments"]
                .as_str()
                .filter(|s| !s.is_empty())
            {
                let index = state.interaction.as_ref().unwrap().0;
                out.push(event("step.delta",&json!({"index":index,"delta":{"arguments":args,"type":"arguments_delta"},"event_type":"step.delta"})));
            }
        }
        if let Some(reason) = c["finish_reason"].as_str().filter(|s| !s.is_empty()) {
            state.finish_reason = reason.into();
            state.terminal = true;
            interaction_stop(state, &mut out);
        }
    }
    if root["usage"].is_object() && array(&root["choices"]).is_empty() {
        let mut end = interaction_end(state, model);
        end.retain(|f| !f.starts_with(b"event: done"));
        state.done = false;
        out.extend(end);
    }
    out
}
fn responses_close_message(state: &mut ResponseState, out: &mut Vec<Bytes>) {
    if let Some((index, contents)) = state.message.take() {
        let item_id = format!("msg_{}_0", state.id);
        out.push(state.response_event("response.output_text.done",json!({"item_id":item_id,"output_index":index,"content_index":0,"text":contents,"logprobs":[]})));
        let part = json!({"type":"output_text","annotations":[],"logprobs":[],"text":contents});
        out.push(state.response_event(
            "response.content_part.done",
            json!({"item_id":item_id,"output_index":index,"content_index":0,"part":part}),
        ));
        let item = json!({"id":item_id,"type":"message","status":if matches!(state.finish_reason.as_str(),"length"|"content_filter"){"incomplete"}else{"completed"},"content":[part],"role":"assistant"});
        state.response_items.insert(index, item.clone());
        out.push(state.response_event(
            "response.output_item.done",
            json!({"output_index":index,"item":item}),
        ));
    }
}
fn responses_close_reasoning(state: &mut ResponseState, out: &mut Vec<Bytes>) {
    if let Some((index, s)) = state.reasoning.take() {
        let id = format!(
            "rs_{}_0",
            state.id.strip_prefix("resp_").unwrap_or(&state.id)
        );
        out.push(state.response_event(
            "response.reasoning_summary_text.done",
            json!({"item_id":id,"output_index":index,"summary_index":0,"text":s}),
        ));
        let part = json!({"type":"summary_text","text":s});
        out.push(state.response_event(
            "response.reasoning_summary_part.done",
            json!({"item_id":id,"output_index":index,"summary_index":0,"part":part}),
        ));
        let item = json!({"id":id,"type":"reasoning","summary":[part]});
        state.response_items.insert(index, item.clone());
        let mut wire_item = item;
        wire_item["encrypted_content"] = json!("");
        out.push(state.response_event(
            "response.output_item.done",
            json!({"output_index":index,"item":wire_item}),
        ));
    }
}
fn responses_tool_events(
    state: &mut ResponseState,
    out: &mut Vec<Bytes>,
    key: (i64, i64),
    finish: bool,
) {
    let t = state.response_tools.get_mut(&key).unwrap();
    if t.done || (!t.started && !finish && (t.id.is_empty() || t.name.is_empty())) {
        return;
    }
    if finish
        && state.finish_reason.is_empty()
        && (t.args.is_empty() || serde_json::from_str::<Value>(&t.args).is_err())
    {
        return;
    }
    if t.id.is_empty() {
        t.id = format!("call_{}_{}_{}", state.id, key.0, key.1);
    }
    if t.name.is_empty() {
        t.name = state
            .tool_index
            .single_custom_name()
            .unwrap_or("")
            .to_owned();
    }
    let index = t.output.unwrap();
    let id = t.id.clone();
    let name = t.name.clone();
    let started = t.started;
    let delta = t.args[t.sent..].to_owned();
    let full = t.args.clone();
    t.sent = t.args.len();
    t.started = true;
    let placeholder = response_tool(&state.tool_index, &name, "", &id, "in_progress").unwrap();
    let ty = kind(&placeholder);
    let custom = ty == "custom_tool_call";
    let bridged = matches!(ty, "shell_call" | "tool_search_call");
    let item_id = text(&placeholder["id"]).to_owned();
    if !started {
        out.push(state.response_event(
            "response.output_item.added",
            json!({"output_index":index,"item":placeholder}),
        ));
    }
    if !custom && !bridged && !delta.is_empty() {
        out.push(state.response_event(
            "response.function_call_arguments.delta",
            json!({"item_id":item_id,"output_index":index,"delta":delta}),
        ));
    }
    if !finish {
        return;
    }
    let status = if matches!(state.finish_reason.as_str(), "length" | "content_filter") {
        "incomplete"
    } else {
        "completed"
    };
    let args = if full.is_empty()
        && matches!(state.finish_reason.as_str(), "tool_calls" | "stop")
        && !bridged
    {
        "{}"
    } else {
        &full
    };
    let item = match response_tool(&state.tool_index, &name, args, &id, status) {
        Ok(item) => item,
        Err(()) => {
            let failure = shell_failure(&state.id);
            out.push(state.response_event("response.failed", json!({"response":failure})));
            state.done = true;
            state.terminal = true;
            return;
        }
    };
    if !bridged {
        let (field, event) = if custom {
            ("input", "response.custom_tool_call_input.done")
        } else {
            ("arguments", "response.function_call_arguments.done")
        };
        let mut done = json!({"item_id":item_id,"output_index":index});
        done[field] = item[field].clone();
        out.push(state.response_event(event, done));
    }
    // The upstream completed snapshot retains raw arguments, even when the done event supplies {}.
    state.response_items.insert(
        index,
        response_tool(&state.tool_index, &name, &full, &id, status).unwrap(),
    );
    state.response_tools.get_mut(&key).unwrap().done = true;
    out.push(state.response_event(
        "response.output_item.done",
        json!({"output_index":index,"item":item}),
    ));
}
fn responses_finish_tools(state: &mut ResponseState, out: &mut Vec<Bytes>) {
    let mut keys: Vec<_> = state.response_tools.keys().copied().collect();
    keys.sort_by_key(|key| state.response_tools[key].output);
    for key in keys {
        responses_tool_events(state, out, key, true);
        if state.done {
            break;
        }
    }
}
fn responses_end(state: &mut ResponseState) -> Vec<Bytes> {
    if state.done || !state.started {
        return Vec::new();
    }
    let mut out = Vec::new();
    responses_close_reasoning(state, &mut out);
    responses_close_message(state, &mut out);
    responses_finish_tools(state, &mut out);
    if state.done || state.response_tools.values().any(|t| t.started && !t.done) {
        return out;
    }
    let inc = matches!(state.finish_reason.as_str(), "length" | "content_filter");
    let ty = if inc {
        "response.incomplete"
    } else {
        "response.completed"
    };
    let mut response = json!({"id":state.id,"object":"response","created_at":state.created,"status":if inc{"incomplete"}else{"completed"},"background":false,"error":null});
    let original: Value = serde_json::from_slice(&state.original).unwrap_or(Value::Null);
    echo(&original, &mut response);
    if !state.response_items.is_empty() {
        response["output"] = json!(state.response_items.values().collect::<Vec<_>>());
    }
    if inc {
        response["incomplete_details"] = json!({"reason":if state.finish_reason=="length"{"max_output_tokens"}else{"content_filter"}});
    }
    if !state.usage.is_null() {
        let mut usage = responses_usage(&state.usage);
        if usage.get("input_tokens_details").is_none() {
            usage["input_tokens_details"] = json!({"cached_tokens":0});
        }
        if number(&usage["total_tokens"]) == 0 {
            usage["total_tokens"] =
                json!(number(&usage["input_tokens"]) + number(&usage["output_tokens"]));
        }
        response["usage"] = usage;
    }
    out.push(state.response_event(ty, json!({"response":response})));
    state.done = true;
    out
}
fn responses_stream(root: &Value, state: &mut ResponseState) -> Vec<Bytes> {
    let mut out = Vec::new();
    if !state.started {
        state.started = true;
        let mut response = json!({"id":state.id,"object":"response","created_at":number(&root["created"]),"status":"in_progress","background":false,"error":null,"output":[],"model":state.model});
        out.push(state.response_event("response.created", json!({"response":response})));
        response.as_object_mut().unwrap().remove("background");
        response.as_object_mut().unwrap().remove("error");
        out.push(state.response_event("response.in_progress", json!({"response":response})));
    }
    for c in array(&root["choices"]) {
        let d = &c["delta"];
        let segments = object_reasoning(d)
            .into_iter()
            .map(|s| (true, s))
            .chain(content_segments(&d["content"]));
        for (thought, s) in segments {
            if s.is_empty() {
                continue;
            }
            if thought {
                responses_close_message(state, &mut out);
                if state.reasoning.is_none() {
                    let index = state.next;
                    state.next += 1;
                    state.reasoning = Some((index, String::new()));
                    let id = format!(
                        "rs_{}_0",
                        state.id.strip_prefix("resp_").unwrap_or(&state.id)
                    );
                    out.push(state.response_event("response.output_item.added",json!({"output_index":index,"item":{"id":id,"type":"reasoning","status":"in_progress","summary":[]}})));
                    out.push(state.response_event("response.reasoning_summary_part.added",json!({"item_id":id,"output_index":index,"summary_index":0,"part":{"type":"summary_text","text":""}})));
                }
                let (index, full) = state.reasoning.as_mut().unwrap();
                full.push_str(&s);
                let index = *index;
                let id = format!(
                    "rs_{}_0",
                    state.id.strip_prefix("resp_").unwrap_or(&state.id)
                );
                out.push(state.response_event(
                    "response.reasoning_summary_text.delta",
                    json!({"item_id":id,"output_index":index,"summary_index":0,"delta":s}),
                ));
            } else {
                responses_close_reasoning(state, &mut out);
                if state.message.is_none() {
                    let index = state.next;
                    state.next += 1;
                    state.message = Some((index, String::new()));
                    let id = format!("msg_{}_0", state.id);
                    out.push(state.response_event("response.output_item.added",json!({"output_index":index,"item":{"id":id,"type":"message","status":"in_progress","role":"assistant","content":[]}})));
                    out.push(state.response_event("response.content_part.added",json!({"item_id":id,"output_index":index,"content_index":0,"part":{"type":"output_text","text":"","annotations":[],"logprobs":[]}})));
                }
                let (index, full) = state.message.as_mut().unwrap();
                full.push_str(&s);
                let index = *index;
                let id = format!("msg_{}_0", state.id);
                out.push(state.response_event("response.output_text.delta",json!({"item_id":id,"output_index":index,"content_index":0,"delta":s,"logprobs":[]})));
            }
        }
        for tc in array(&d["tool_calls"]) {
            responses_close_reasoning(state, &mut out);
            responses_close_message(state, &mut out);
            let key = (number(&c["index"]), number(&tc["index"]));
            let name = state
                .tool_index
                .canonical_name(text(&tc["function"]["name"]));
            let t = state.response_tools.entry(key).or_insert_with(|| {
                let index = state.next;
                state.next += 1;
                Tool {
                    output: Some(index),
                    ..Default::default()
                }
            });
            if t.id.is_empty() && !text(&tc["id"]).is_empty() {
                t.id = text(&tc["id"]).into();
            }
            if !t.started && !text(&tc["function"]["name"]).is_empty() {
                t.name = name;
            }
            t.args.push_str(text(&tc["function"]["arguments"]));
            responses_tool_events(state, &mut out, key, false);
        }
        if let Some(reason) = c["finish_reason"].as_str().filter(|s| !s.is_empty()) {
            state.finish_reason = reason.into();
            state.terminal = true;
            responses_close_reasoning(state, &mut out);
            responses_close_message(state, &mut out);
            responses_finish_tools(state, &mut out);
            if state.done {
                return out;
            }
        }
    }
    out
}
