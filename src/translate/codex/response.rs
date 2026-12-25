use super::{Pair, util::*};
use bytes::Bytes;
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashSet};
#[derive(Clone, Debug, Default)]
pub struct StreamState {
    pub response_id: String,
    pub model: String,
    pub created: i64,
    pub terminal: bool,
    pub output_index: i64,
    pub item_ids: BTreeMap<String, i64>,
    pub items: BTreeMap<String, Value>,
    pub text_started: bool,
    service_tier: String,
    text_seen: HashSet<String>,
    tool_arguments: HashSet<String>,
    blocks: BTreeMap<String, (usize, String)>,
    next_block: usize,
    tool_count: usize,
    images: BTreeMap<String, String>,
    pub pair: Option<Pair>,
    pub visible_commentary: bool,
    commentary_items: HashSet<String>,
    commentary_text: BTreeMap<String, String>,
    completed_messages: HashSet<String>,
}
fn bytes(v: &Value) -> Bytes {
    serde_json::to_vec(v).unwrap_or_default().into()
}
fn event(name: &str, v: &Value) -> Bytes {
    format!(
        "event: {name}\ndata: {}\n\n",
        serde_json::to_string(v).unwrap_or_default()
    )
    .into()
}
fn data(v: &Value) -> Bytes {
    format!("data: {}", serde_json::to_string(v).unwrap_or_default()).into()
}
fn key(v: &Value) -> String {
    v.get("item_id")
        .or_else(|| v.pointer("/item/id"))
        .and_then(Value::as_str)
        .map(str::to_owned)
        .unwrap_or_else(|| {
            format!(
                "#{}",
                v.get("output_index").and_then(Value::as_i64).unwrap_or(0)
            )
        })
}
fn terminal(ty: &str) -> bool {
    matches!(
        ty,
        "response.completed" | "response.done" | "response.incomplete" | "response.failed"
    )
}
fn response<'a>(v: &'a Value) -> &'a Value {
    v.get("response").unwrap_or(v)
}
fn finish(v: &Value, tools: bool) -> (String, String) {
    if s(field(v, "type")) == "response.incomplete"
        || s(field(response(v), "status")) == "incomplete"
    {
        let reason = s(response(v)
            .pointer("/incomplete_details/reason")
            .unwrap_or(&Value::Null));
        (
            match reason {
                "max_tokens" | "max_output_tokens" => "length",
                "content_filter" => "content_filter",
                _ => "stop",
            }
            .into(),
            reason.into(),
        )
    } else {
        let reason = if tools { "tool_calls" } else { "stop" };
        (reason.into(), reason.into())
    }
}
fn restore_name(original: &Value, name: &str) -> String {
    let mut names = Vec::new();
    for tool in arr(field(original, "tools")) {
        let f = tool
            .get("function")
            .or_else(|| tool.get("custom"))
            .unwrap_or(tool);
        names.push(s(field(f, "name")).to_owned())
    }
    let names = short_names(names);
    names
        .into_iter()
        .find_map(|(original, short)| (short == name).then_some(original))
        .unwrap_or_else(|| name.to_owned())
}
fn chat_usage(r: &Value) -> Option<Value> {
    let usage = r.get("usage")?;
    if !usage.is_object() {
        return None;
    }
    let mut out = json!({});
    for (from, to) in [
        ("output_tokens", "completion_tokens"),
        ("total_tokens", "total_tokens"),
        ("input_tokens", "prompt_tokens"),
    ] {
        copy(usage, &mut out, from, to)
    }
    if let Some(v) = usage.pointer("/input_tokens_details/cached_tokens") {
        out["prompt_tokens_details"] = json!({"cached_tokens":v})
    }
    if let Some(v) = usage
        .pointer("/input_tokens_details/cache_creation_tokens")
        .or_else(|| usage.get("cache_creation_input_tokens"))
    {
        if out.get("prompt_tokens_details").is_none() {
            out["prompt_tokens_details"] = json!({})
        }
        out["prompt_tokens_details"]["cache_creation_tokens"] = v.clone()
    }
    if let Some(v) = usage.pointer("/output_tokens_details/reasoning_tokens") {
        out["completion_tokens_details"] = json!({"reasoning_tokens":v})
    }
    Some(out)
}
fn claude_usage(r: &Value) -> Value {
    let usage = field(r, "usage");
    let input = field(usage, "input_tokens").as_i64().unwrap_or(0);
    let cached = usage
        .pointer("/input_tokens_details/cached_tokens")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let mut out = json!({"input_tokens":(input-cached).max(0),"output_tokens":field(usage,"output_tokens").as_i64().unwrap_or(0)});
    if cached > 0 {
        out["cache_read_input_tokens"] = json!(cached)
    }
    if let Some(v) = usage.pointer("/output_tokens_details/reasoning_tokens") {
        out["output_tokens_details"] = json!({"thinking_tokens":v})
    }
    out
}
fn gemini_usage(r: &Value) -> Value {
    let mut out = json!({"trafficType":"PROVISIONED_THROUGHPUT"});
    if let Some(usage) = r.get("usage") {
        for (from, to) in [
            ("input_tokens", "promptTokenCount"),
            ("output_tokens", "candidatesTokenCount"),
            ("total_tokens", "totalTokenCount"),
        ] {
            copy(usage, &mut out, from, to)
        }
    }
    out
}
fn error_value(v: &Value) -> Value {
    let source = response(v)
        .get("error")
        .or_else(|| v.get("error"))
        .unwrap_or(v);
    let message = source
        .get("message")
        .and_then(Value::as_str)
        .unwrap_or("Upstream response failed");
    let mut out = json!({"error":{"message":message,"type":source.get("type").and_then(Value::as_str).filter(|s|!s.is_empty()).unwrap_or("server_error"),"param":null,"code":source.get("code").cloned().unwrap_or(Value::Null)}});
    if let Some(param) = source.get("param") {
        out["error"]["param"] = param.clone()
    }
    out
}
pub fn translate_response(
    pair: Pair,
    model: &str,
    original: Bytes,
    translated: Bytes,
    raw: Bytes,
    state: &mut StreamState,
) -> Vec<Bytes> {
    let payload = super::event_data(&raw);
    let Ok(mut v) = serde_json::from_slice::<Value>(&payload).or_else(|error| {
        if let Some(raw) = raw.strip_prefix(b"data:") {
            serde_json::from_slice::<Value>(raw.trim_ascii())
        } else {
            Err(error)
        }
    }) else {
        return Vec::new();
    };
    if s(field(&v, "type")) == "response.done" {
        v["type"] = json!("response.completed");
    }
    let ty = s(field(&v, "type")).to_owned();
    if pair == Pair::OpenAiResponses {
        if matches!(ty.as_str(), "response.created" | "response.in_progress")
            && v.pointer("/response/model").is_none()
        {
            let original = serde_json::from_slice::<Value>(&original).unwrap_or(Value::Null);
            let translated = serde_json::from_slice::<Value>(&translated).unwrap_or(Value::Null);
            let name = original
                .get("model")
                .or_else(|| translated.get("model"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .unwrap_or(model);
            if !name.is_empty() {
                v["response"]["model"] = json!(name);
                return vec![if raw.starts_with(b"data:") {
                    data(&v)
                } else {
                    bytes(&v)
                }];
            }
        }
        return vec![raw];
    }
    if ty == "response.created" {
        state.response_id = s(field(response(&v), "id")).to_owned();
        state.model = s(field(response(&v), "model")).to_owned();
        state.created = field(response(&v), "created_at").as_i64().unwrap_or(0)
    }
    if state.model.is_empty() {
        state.model = model.to_owned()
    }
    if let Some(tier) = response(&v)
        .get("service_tier")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        state.service_tier = tier.to_owned()
    }
    if state.terminal {
        return Vec::new();
    }
    let original = serde_json::from_slice::<Value>(&original).unwrap_or(Value::Null);
    let out = match pair {
        Pair::OpenAiChat => chat(&v, state, &original),
        Pair::Claude => claude(&v, state, &original),
        Pair::Gemini => gemini(&v, state, &original),
        Pair::Interactions => interactions(&v, state, &original),
        Pair::OpenAiResponses => unreachable!(),
    };
    if terminal(&ty) {
        state.terminal = true
    }
    out
}
fn chat(v: &Value, state: &mut StreamState, original: &Value) -> Vec<Bytes> {
    let ty = s(field(v, "type"));
    if ty == "response.created" {
        return vec![];
    }
    if matches!(ty, "response.failed" | "error") {
        return vec![bytes(&error_value(v))];
    }
    let mut chunk = json!({"id":state.response_id,"object":"chat.completion.chunk","created":state.created,"model":v.get("model").and_then(Value::as_str).unwrap_or(&state.model),"choices":[{"index":0,"delta":{},"finish_reason":null,"native_finish_reason":null}]});
    if !state.service_tier.is_empty() {
        chunk["service_tier"] = json!(state.service_tier)
    }
    if let Some(usage) = chat_usage(response(v)) {
        chunk["usage"] = usage
    }
    let delta = &mut chunk["choices"][0]["delta"];
    match ty {
        "response.output_text.delta" | "response.refusal.delta" => {
            delta["role"] = json!("assistant");
            delta["content"] = field(v, "delta").clone();
            if !s(field(v, "delta")).is_empty() {
                state.text_seen.insert(key(v));
            }
        }
        "response.reasoning_summary_text.delta" | "response.reasoning_text.delta" => {
            delta["role"] = json!("assistant");
            delta["reasoning_content"] = field(v, "delta").clone();
        }
        "response.reasoning_summary_text.done" | "response.reasoning_text.done" => {
            delta["role"] = json!("assistant");
            delta["reasoning_content"] = json!("\n\n");
        }
        "response.output_item.added" => {
            let item = field(v, "item");
            if !matches!(s(field(item, "type")), "function_call" | "custom_tool_call") {
                return vec![];
            }
            let index = state.tool_count;
            state.tool_count += 1;
            state.item_ids.insert(key(v), index as i64);
            delta["role"] = json!("assistant");
            delta["tool_calls"] = json!([{"index":index,"id":field(item,"call_id"),"type":"function","function":{"name":restore_name(original,s(field(item,"name"))),"arguments":""}}]);
        }
        "response.function_call_arguments.delta" | "response.custom_tool_call_input.delta" => {
            let k = key(v);
            let Some(index) = state.item_ids.get(&k) else {
                return vec![];
            };
            if s(field(v, "delta")).is_empty() {
                return vec![];
            }
            state.tool_arguments.insert(k);
            delta["tool_calls"] =
                json!([{"index":index,"function":{"arguments":field(v,"delta")}}]);
        }
        "response.function_call_arguments.done" | "response.custom_tool_call_input.done" => {
            let k = key(v);
            if !state.tool_arguments.insert(k.clone()) {
                return vec![];
            }
            let Some(index) = state.item_ids.get(&k) else {
                return vec![];
            };
            let arguments = v
                .get("arguments")
                .or_else(|| v.get("input"))
                .unwrap_or(&Value::Null);
            if s(arguments).is_empty() {
                return vec![];
            }
            delta["tool_calls"] = json!([{"index":index,"function":{"arguments":arguments}}]);
        }
        "response.output_item.done" => {
            let item = field(v, "item");
            let k = key(v);
            match s(field(item, "type")) {
                "message" => {
                    if state.text_seen.contains(&k) {
                        return vec![];
                    }
                    let content = message_text(item);
                    if content.is_empty() {
                        return vec![];
                    }
                    delta["role"] = json!("assistant");
                    delta["content"] = json!(content);
                }
                "function_call" | "custom_tool_call" => {
                    let arguments = item
                        .get("arguments")
                        .or_else(|| item.get("input"))
                        .cloned()
                        .unwrap_or(json!(""));
                    if let Some(index) = state.item_ids.get(&k) {
                        if !state.tool_arguments.insert(k.clone()) {
                            return vec![];
                        }
                        delta["tool_calls"] =
                            json!([{"index":index,"function":{"arguments":arguments}}]);
                    } else {
                        let index = state.tool_count;
                        state.tool_count += 1;
                        state.item_ids.insert(k.clone(), index as i64);
                        state.tool_arguments.insert(k);
                        delta["role"] = json!("assistant");
                        delta["tool_calls"] = json!([{"index":index,"id":field(item,"call_id"),"type":"function","function":{"name":restore_name(original,s(field(item,"name"))),"arguments":arguments}}]);
                    }
                }
                "image_generation_call" => {
                    let result = s(field(item, "result"));
                    if result.is_empty() || state.images.get(&k).is_some_and(|v| v == result) {
                        return vec![];
                    }
                    state.images.insert(k, result.to_owned());
                    delta["role"] = json!("assistant");
                    delta["images"] = json!([image_url(item, result)]);
                }
                _ => return vec![],
            }
        }
        "response.image_generation_call.partial_image" => {
            let result = s(field(v, "partial_image_b64"));
            let k = key(v);
            if result.is_empty() || state.images.get(&k).is_some_and(|v| v == result) {
                return vec![];
            }
            state.images.insert(k, result.to_owned());
            delta["role"] = json!("assistant");
            delta["images"] = json!([image_url(v, result)]);
        }
        "response.completed" | "response.incomplete" => {
            let (reason, native) = finish(v, state.tool_count > 0);
            chunk["choices"][0]["finish_reason"] = json!(reason);
            chunk["choices"][0]["native_finish_reason"] = json!(native);
        }
        _ => return vec![],
    }
    vec![bytes(&chunk)]
}
fn message_text(item: &Value) -> String {
    arr(field(item, "content"))
        .iter()
        .filter_map(|p| match s(field(p, "type")) {
            "output_text" => Some(s(field(p, "text"))),
            "refusal" => Some(
                p.get("refusal")
                    .and_then(Value::as_str)
                    .filter(|text| !text.is_empty())
                    .unwrap_or_else(|| s(field(p, "text"))),
            ),
            _ => None,
        })
        .collect::<String>()
}
fn image_url(item: &Value, result: &str) -> Value {
    let mime = match s(field(item, "output_format")) {
        "jpeg" | "jpg" => "image/jpeg",
        "webp" => "image/webp",
        _ => "image/png",
    };
    json!({"index":0,"type":"image_url","image_url":{"url":format!("data:{mime};base64,{result}")}})
}
fn block_key(v: &Value) -> String {
    format!(
        "{}:{}",
        key(v),
        v.get("content_index").and_then(Value::as_i64).unwrap_or(0)
    )
}
fn start_block(
    state: &mut StreamState,
    key: String,
    kind: &str,
    block: Value,
    out: &mut Vec<Bytes>,
) -> usize {
    if let Some((index, _)) = state.blocks.get(&key) {
        return *index;
    }
    let index = state.next_block;
    state.next_block += 1;
    state.blocks.insert(key, (index, kind.to_owned()));
    out.push(event(
        "content_block_start",
        &json!({"type":"content_block_start","index":index,"content_block":block}),
    ));
    index
}
const COMMENTARY_SIGNATURE: &str = "cli-proxy-api:codex-commentary";

fn close_claude_block(state: &mut StreamState, block: &str, out: &mut Vec<Bytes>) {
    let Some((index, kind)) = state.blocks.remove(block) else {
        return;
    };
    if kind == "commentary" {
        out.push(event("content_block_delta", &json!({"type":"content_block_delta","index":index,"delta":{"type":"signature_delta","signature":COMMENTARY_SIGNATURE}})));
    }
    out.push(event(
        "content_block_stop",
        &json!({"type":"content_block_stop","index":index}),
    ));
    if let Some(text) = state
        .commentary_text
        .remove(block)
        .filter(|text| !text.is_empty())
    {
        let index = state.next_block;
        state.next_block += 1;
        out.push(event("content_block_start", &json!({"type":"content_block_start","index":index,"content_block":{"type":"text","text":""}})));
        out.push(event("content_block_delta", &json!({"type":"content_block_delta","index":index,"delta":{"type":"text_delta","text":text}})));
        out.push(event(
            "content_block_stop",
            &json!({"type":"content_block_stop","index":index}),
        ));
    }
}

fn claude_text(v: &Value, text: &str, state: &mut StreamState, out: &mut Vec<Bytes>) {
    let commentary = state.commentary_items.contains(&key(v));
    let block = block_key(v);
    let (kind, initial, delta) = if commentary {
        (
            "commentary",
            json!({"type":"thinking","thinking":""}),
            json!({"type":"thinking_delta","thinking":text}),
        )
    } else {
        (
            "text",
            json!({"type":"text","text":""}),
            json!({"type":"text_delta","text":text}),
        )
    };
    let index = start_block(state, block.clone(), kind, initial, out);
    if !text.is_empty() {
        out.push(event(
            "content_block_delta",
            &json!({"type":"content_block_delta","index":index,"delta":delta}),
        ));
        state.text_seen.insert(key(v));
        if commentary && state.visible_commentary {
            state
                .commentary_text
                .entry(block)
                .or_default()
                .push_str(text);
        }
    }
}

fn claude(v: &Value, state: &mut StreamState, original: &Value) -> Vec<Bytes> {
    let ty = s(field(v, "type"));
    let mut out = Vec::new();
    match ty {
        "response.created" => out.push(event("message_start", &json!({"type":"message_start","message":{"id":state.response_id,"type":"message","role":"assistant","model":state.model,"stop_sequence":null,"usage":{"input_tokens":0,"output_tokens":0},"content":[],"stop_reason":null}}))),
        "response.content_part.added" => {
            if matches!(s(field(field(v, "part"), "type")), "output_text" | "refusal") {
                claude_text(v, "", state, &mut out);
            }
        }
        "response.reasoning_summary_part.added" => {
            start_block(state, key(v), "thinking", json!({"type":"thinking","thinking":""}), &mut out);
        }
        "response.output_text.delta" | "response.refusal.delta" => {
            claude_text(v, s(field(v, "delta")), state, &mut out);
        }
        "response.reasoning_summary_text.delta" | "response.reasoning_text.delta" => {
            let index = start_block(state, key(v), "thinking", json!({"type":"thinking","thinking":""}), &mut out);
            out.push(event("content_block_delta", &json!({"type":"content_block_delta","index":index,"delta":{"type":"thinking_delta","thinking":field(v,"delta")}})));
        }
        "response.content_part.done" => close_claude_block(state, &block_key(v), &mut out),
        "response.output_item.added" => {
            let item = field(v, "item");
            match s(field(item, "type")) {
                "message" => {
                    if s(field(item, "phase")) == "commentary" {
                        state.commentary_items.insert(key(v));
                    }
                }
                "function_call" | "custom_tool_call" => {
                    state.tool_count += 1;
                    let index = start_block(state, key(v), "tool_use", json!({"type":"tool_use","id":field(item,"call_id"),"name":restore_name(original,s(field(item,"name"))),"input":{}}), &mut out);
                    out.push(event("content_block_delta", &json!({"type":"content_block_delta","index":index,"delta":{"type":"input_json_delta","partial_json":""}})));
                }
                _ => {}
            }
        }
        "response.function_call_arguments.delta" | "response.custom_tool_call_input.delta" => {
            let k = key(v);
            if let Some((index, _)) = state.blocks.get(&k) {
                out.push(event("content_block_delta", &json!({"type":"content_block_delta","index":index,"delta":{"type":"input_json_delta","partial_json":field(v,"delta")}})));
                state.tool_arguments.insert(k);
            }
        }
        "response.output_item.done" => {
            let item = field(v, "item");
            let k = key(v);
            match s(field(item, "type")) {
                "message" if state.completed_messages.insert(k.clone()) => {
                    if s(field(item, "phase")) == "commentary" {
                        state.commentary_items.insert(k.clone());
                    }
                    if !state.text_seen.contains(&k) {
                        let text = message_text(item);
                        if !text.is_empty() {
                            claude_text(v, &text, state, &mut out);
                        }
                    }
                    let prefix = format!("{k}:");
                    let blocks: Vec<_> = state.blocks.keys().filter(|block| block.starts_with(&prefix)).cloned().collect();
                    for block in blocks {
                        close_claude_block(state, &block, &mut out);
                    }
                }
                "function_call" | "custom_tool_call" => {
                    if !state.blocks.contains_key(&k) {
                        state.tool_count += 1;
                    }
                    let index = start_block(state, k.clone(), "tool_use", json!({"type":"tool_use","id":field(item,"call_id"),"name":restore_name(original,s(field(item,"name"))),"input":{}}), &mut out);
                    if !state.tool_arguments.contains(&k) {
                        out.push(event("content_block_delta", &json!({"type":"content_block_delta","index":index,"delta":{"type":"input_json_delta","partial_json":item.get("arguments").or_else(||item.get("input")).cloned().unwrap_or(json!("{}"))}})));
                    }
                    close_claude_block(state, &k, &mut out);
                }
                "reasoning" => {
                    if let Some(signature) = item.get("encrypted_content").and_then(Value::as_str).filter(|s| !s.is_empty()) {
                        let index = start_block(state, k.clone(), "thinking", json!({"type":"thinking","thinking":""}), &mut out);
                        out.push(event("content_block_delta", &json!({"type":"content_block_delta","index":index,"delta":{"type":"signature_delta","signature":signature}})));
                    }
                    close_claude_block(state, &k, &mut out);
                }
                _ => {}
            }
        }
        "response.completed" | "response.done" | "response.incomplete" => {
            let blocks: Vec<_> = state.blocks.keys().cloned().collect();
            for block in blocks {
                close_claude_block(state, &block, &mut out);
            }
            let reason = if ty == "response.incomplete" { "max_tokens" } else if state.tool_count > 0 { "tool_use" } else { "end_turn" };
            let mut combined = event("message_delta", &json!({"type":"message_delta","delta":{"stop_reason":reason,"stop_sequence":null},"usage":claude_usage(response(v))})).to_vec();
            combined.extend_from_slice(&event("message_stop", &json!({"type":"message_stop"})));
            out.push(combined.into());
        }
        "response.failed" | "error" => out.push(event("error", &json!({"type":"error","error":{"type":"api_error","message":error_value(v).pointer("/error/message").unwrap_or(&Value::Null)}}))),
        _ => {}
    }
    if out.is_empty()
        && matches!(
            ty,
            "response.output_item.added"
                | "response.output_item.done"
                | "response.output_text.done"
        )
    {
        out.push(Bytes::new());
    }
    out
}
fn gemini_time(created: i64) -> String {
    chrono::DateTime::from_timestamp(created, 0)
        .map(|d| d.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
        .unwrap_or_default()
}
fn gemini(v: &Value, state: &mut StreamState, original: &Value) -> Vec<Bytes> {
    let ty = s(field(v, "type"));
    let mut out = json!({"candidates":[{"content":{"role":"model","parts":[]}}],"usageMetadata":{"trafficType":"PROVISIONED_THROUGHPUT"},"modelVersion":state.model,"createTime":"2025-08-15T02:52:03.884209Z","responseId":state.response_id});
    let mut prefix = Vec::new();
    if let Some(created) = response(v).get("created_at").and_then(Value::as_i64) {
        out["createTime"] = json!(gemini_time(created))
    }
    match ty {
        "response.created" => {}
        "response.output_text.delta" | "response.refusal.delta" => {
            out["candidates"][0]["content"]["parts"] = json!([{"text":field(v,"delta")}])
        }
        "response.reasoning_summary_text.delta" | "response.reasoning_text.delta" => {
            out["candidates"][0]["content"]["parts"] =
                json!([{"text":field(v,"delta"),"thought":true}])
        }
        "response.output_item.done" => {
            state.items.insert(key(v), field(v, "item").clone());
            return vec![];
        }
        "response.completed" | "response.incomplete" => {
            let terminal_items = arr(field(response(v), "output"));
            let fallback: Vec<Value> = state.items.values().cloned().collect();
            let output = if terminal_items.is_empty() {
                fallback.as_slice()
            } else {
                terminal_items
            };
            let mut signatures = Vec::new();
            for item in output {
                match s(field(item, "type")) {
                    "function_call" | "custom_tool_call" => {
                        let mut tool = out.clone();
                        tool["createTime"] = json!("2025-08-15T02:52:03.884209Z");
                        let args = serde_json::from_str::<Value>(s(field(item, "arguments")))
                            .unwrap_or(json!({}));
                        tool["candidates"][0]["content"]["parts"] = json!([{"functionCall":{"name":restore_name(original,s(field(item,"name"))),"args":args,"id":field(item,"call_id")}}]);
                        prefix.push(bytes(&tool));
                    }
                    "reasoning" => {
                        let signature = s(field(item, "encrypted_content"));
                        if !signature.is_empty() {
                            signatures.push(json!({"thought":true,"text":"","thoughtSignature":gemini_signature(signature)}));
                        }
                    }
                    _ => {}
                }
            }
            out["candidates"][0]["content"]["parts"] = json!(signatures);
            out["candidates"][0]["finishReason"] = json!(if ty == "response.incomplete" {
                "MAX_TOKENS"
            } else {
                "STOP"
            });
            out["usageMetadata"] = gemini_usage(response(v));
        }
        "response.failed" | "error" => return vec![bytes(&error_value(v))],
        _ => return vec![],
    }
    prefix.push(bytes(&out));
    prefix
}
fn gemini_signature(signature: &str) -> String {
    use base64::{Engine, engine::general_purpose::STANDARD};
    STANDARD.encode(format!("cpa-codex-gemini-carrier-v1:{signature}"))
}
fn interaction_event(name: &str, mut value: Value) -> Bytes {
    value["event_type"] = json!(name);
    event(name, &value)
}
fn interactions(v: &Value, state: &mut StreamState, original: &Value) -> Vec<Bytes> {
    let ty = s(field(v, "type"));
    let index = v.get("output_index").and_then(Value::as_i64).unwrap_or(0);
    let k = key(v);
    let mut out = Vec::new();
    match ty{
 "response.created"=>{out.push(interaction_event("interaction.created",json!({"interaction":{"id":state.response_id,"status":"in_progress","object":"interaction","model":state.model}})));out.push(interaction_event("interaction.status_update",json!({"interaction_id":state.response_id,"status":"in_progress"})));},
 "response.output_item.added"=>{let item=field(v,"item");let step=match s(field(item,"type")){"message"=>json!({"type":"model_output"}),"reasoning"=>json!({"type":"thought"}),"function_call"|"custom_tool_call"=>json!({"type":"function_call","id":field(item,"call_id"),"call_id":field(item,"call_id"),"name":restore_name(original,s(field(item,"name"))),"arguments":{}}),_=>return vec![]};state.blocks.insert(k,(index as usize,s(field(&step,"type")).to_owned()));out.push(interaction_event("step.start",json!({"index":index,"step":step})));},
 "response.output_text.delta"=>{if !state.blocks.contains_key(&k){state.blocks.insert(k,(index as usize,"model_output".into()));out.push(interaction_event("step.start",json!({"index":index,"step":{"type":"model_output"}})));}out.push(interaction_event("step.delta",json!({"index":index,"delta":{"text":field(v,"delta"),"type":"text"}})));},
 "response.reasoning_summary_text.delta"|"response.reasoning_text.delta"=>out.push(interaction_event("step.delta",json!({"index":index,"delta":{"content":{"text":field(v,"delta"),"type":"text"},"type":"thought_summary"}}))),
 "response.function_call_arguments.delta"=>out.push(interaction_event("step.delta",json!({"index":index,"delta":{"arguments":field(v,"delta"),"type":"arguments_delta"}}))),
 "response.output_item.done"=>{let item=field(v,"item");match s(field(item,"type")){"function_call"|"custom_tool_call"=>out.push(interaction_event("step.delta",json!({"index":index,"delta":{"arguments":item.get("arguments").or_else(||item.get("input")).unwrap_or(&Value::Null),"type":"arguments_delta"}}))),"reasoning"=>{if let Some(signature)=item.get("encrypted_content").and_then(Value::as_str).filter(|s|!s.is_empty()){out.push(interaction_event("step.delta",json!({"index":index,"delta":{"signature":signature,"type":"thought_signature"}})));}},_=>{}}state.blocks.remove(&k);out.push(interaction_event("step.stop",json!({"index":index})));},
 "response.completed"|"response.incomplete"=>{let mut pending:Vec<_>=std::mem::take(&mut state.blocks).into_values().collect();pending.sort_by_key(|(index,_)|*index);for(index,_)in pending{out.push(interaction_event("step.stop",json!({"index":index})));}let r=response(v);let usage=field(r,"usage");let input=field(usage,"input_tokens").as_i64().unwrap_or(0);let cached=usage.pointer("/input_tokens_details/cached_tokens").and_then(Value::as_i64).unwrap_or(0);let output=field(usage,"output_tokens").as_i64().unwrap_or(0);let thinking=usage.pointer("/output_tokens_details/reasoning_tokens").and_then(Value::as_i64).unwrap_or(0);out.push(interaction_event("interaction.completed",json!({"interaction":{"id":state.response_id,"status":if ty=="response.incomplete"{"incomplete"}else{"completed"},"usage":{"total_tokens":field(usage,"total_tokens").as_i64().unwrap_or(0),"total_input_tokens":input,"input_tokens_by_modality":[{"modality":"text","tokens":input}],"total_cached_tokens":cached,"total_output_tokens":output,"total_tool_use_tokens":0,"total_thought_tokens":thinking},"created":gemini_time(state.created),"updated":chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs,true),"service_tier":r.get("service_tier").and_then(Value::as_str).unwrap_or("standard"),"object":"interaction","model":state.model}})));out.push(Bytes::from_static(b"event: done\ndata: [DONE]\n\n"));},"response.failed"|"error"=>out.push(interaction_event("error",error_value(v))),_=>{}}
    out
}
pub fn translate_nonstream(
    pair: Pair,
    model: &str,
    original: Bytes,
    translated: Bytes,
    raw: Bytes,
) -> Bytes {
    translate_nonstream_with_options(pair, model, original, translated, raw, false)
}

pub fn translate_nonstream_with_options(
    pair: Pair,
    model: &str,
    original: Bytes,
    _translated: Bytes,
    raw: Bytes,
    visible_commentary: bool,
) -> Bytes {
    let Ok(mut v) = serde_json::from_slice::<Value>(&raw) else {
        return Bytes::new();
    };
    if s(field(&v, "type")) == "response.done" {
        v["type"] = json!("response.completed");
    }
    let r = response(&v);
    if pair == Pair::OpenAiResponses {
        return if v.get("type").is_none() && r.get("output").is_some()
            || matches!(
                s(field(&v, "type")),
                "response.completed" | "response.incomplete"
            ) {
            bytes(r)
        } else {
            Bytes::new()
        };
    }
    if matches!(s(field(&v, "type")), "response.failed" | "error") {
        return bytes(&error_value(&v));
    }
    let original = serde_json::from_slice::<Value>(&original).unwrap_or(Value::Null);
    let mut text_output = String::new();
    let mut reasoning = String::new();
    let mut calls = Vec::new();
    let mut claude_parts = Vec::new();
    let mut gemini_parts = Vec::new();
    let mut steps = Vec::new();
    let mut images = Vec::new();
    for item in arr(field(r, "output")) {
        match s(field(item, "type")) {
            "message" => {
                let text = message_text(item);
                text_output.push_str(&text);
                for part in arr(field(item, "content")) {
                    let text = match s(field(part, "type")) {
                        "output_text" => s(field(part, "text")),
                        "refusal" => part
                            .get("refusal")
                            .and_then(Value::as_str)
                            .filter(|text| !text.is_empty())
                            .unwrap_or_else(|| s(field(part, "text"))),
                        _ => continue,
                    };
                    if text.is_empty() {
                        continue;
                    }
                    if s(field(item, "phase")) == "commentary" {
                        claude_parts.push(json!({"type":"thinking","thinking":text,"signature":COMMENTARY_SIGNATURE}));
                        if visible_commentary {
                            claude_parts.push(json!({"type":"text","text":text}));
                        }
                    } else {
                        claude_parts.push(json!({"type":"text","text":text}));
                    }
                    gemini_parts.push(json!({"text":text}));
                }
                steps.push(json!({"type":"model_output","content":[{"type":"text","text":text}]}));
            }
            "reasoning" => {
                let summary = arr(field(item, "summary"))
                    .iter()
                    .filter_map(|s| s.get("text").and_then(Value::as_str))
                    .collect::<Vec<_>>()
                    .join("\n");
                reasoning.push_str(&summary);
                let signature = s(field(item, "encrypted_content"));
                if !summary.is_empty() || !signature.is_empty() {
                    let mut p = json!({"type":"thinking","thinking":summary});
                    if !signature.is_empty() {
                        p["signature"] = json!(signature)
                    }
                    claude_parts.push(p);
                    let mut p = json!({"text":summary,"thought":true});
                    if !signature.is_empty() {
                        p["thoughtSignature"] = json!(gemini_signature(signature))
                    }
                    gemini_parts.push(p);
                    steps.push(json!({"type":"thought","signature":signature,"content":[{"type":"text","text":summary}]}));
                }
            }
            "function_call" | "custom_tool_call" => {
                let name = restore_name(&original, s(field(item, "name")));
                let args = item
                    .get("arguments")
                    .or_else(|| item.get("input"))
                    .map(s)
                    .unwrap_or("{}");
                let parsed = serde_json::from_str::<Value>(args).unwrap_or(json!({}));
                calls.push(json!({"id":field(item,"call_id"),"type":"function","function":{"name":name,"arguments":args}}));
                claude_parts.push(json!({"type":"tool_use","id":field(item,"call_id"),"name":name,"input":parsed}));
                gemini_parts.push(
                    json!({"functionCall":{"name":name,"args":parsed,"id":field(item,"call_id")}}),
                );
                steps.push(json!({"type":"function_call","call_id":field(item,"call_id"),"name":name,"arguments":parsed}));
            }
            "image_generation_call" => {
                let result = s(field(item, "result"));
                if !result.is_empty() {
                    images.push(image_url(item, result));
                }
            }
            _ => {}
        }
    }
    let (reason, native) = finish(&v, !calls.is_empty());
    let result = match pair {
        Pair::OpenAiChat => {
            let mut message = json!({"role":"assistant","content":if text_output.is_empty(){Value::Null}else{json!(text_output)},"reasoning_content":if reasoning.is_empty(){Value::Null}else{json!(reasoning)},"tool_calls":if calls.is_empty(){Value::Null}else{json!(calls)}});
            if !images.is_empty() {
                message["images"] = json!(images)
            }
            let created = r
                .get("created_at")
                .map(|value| value.as_i64().unwrap_or(0))
                .unwrap_or_else(|| chrono::Utc::now().timestamp());
            let mut out = json!({"id":field(r,"id"),"object":"chat.completion","created":created,"model":r.get("model").and_then(Value::as_str).unwrap_or(model),"choices":[{"index":0,"message":message,"finish_reason":reason,"native_finish_reason":native}]});
            if let Some(usage) = chat_usage(r) {
                out["usage"] = usage
            }
            if let Some(tier) = r.get("service_tier") {
                out["service_tier"] = tier.clone()
            }
            out
        }
        Pair::Claude => {
            json!({"id":field(r,"id"),"type":"message","role":"assistant","model":r.get("model").and_then(Value::as_str).unwrap_or(model),"content":claude_parts,"stop_reason":if reason=="length"{"max_tokens"}else if !calls.is_empty(){"tool_use"}else{"end_turn"},"stop_sequence":null,"usage":claude_usage(r)})
        }
        Pair::Gemini => {
            json!({"candidates":[{"content":{"role":"model","parts":gemini_parts},"finishReason":if reason=="length"{"MAX_TOKENS"}else{"STOP"}}],"usageMetadata":gemini_usage(r),"modelVersion":r.get("model").and_then(Value::as_str).unwrap_or(model),"createTime":gemini_time(field(r,"created_at").as_i64().unwrap_or(0)),"responseId":field(r,"id")})
        }
        Pair::Interactions => {
            let usage = field(r, "usage");
            let mut u = json!({});
            for (from, to) in [
                ("input_tokens", "input_tokens"),
                ("output_tokens", "output_tokens"),
                ("total_tokens", "total_tokens"),
            ] {
                copy(usage, &mut u, from, to)
            }
            if let Some(v) = usage.pointer("/output_tokens_details/reasoning_tokens") {
                u["reasoning_tokens"] = v.clone()
            }
            if let Some(v) = usage.pointer("/input_tokens_details/cached_tokens") {
                u["cached_tokens"] = v.clone()
            }
            json!({"id":field(r,"id"),"object":"interaction","status":r.get("status").and_then(Value::as_str).unwrap_or("completed"),"model":r.get("model").and_then(Value::as_str).unwrap_or(model),"steps":steps,"usage":u})
        }
        Pair::OpenAiResponses => unreachable!(),
    };
    bytes(&result)
}
