// MIT: Interactions streaming event phases from the pinned CLIProxyAPI translators.
use super::{INTERACTIONS, arr, encode, framed, gemini, response::*, text};
use crate::{
    core::{ExecutionError, RequestContext},
    registry::ModelInfo,
};
use bytes::Bytes;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

#[derive(Default)]
struct Arguments {
    raw: String,
    scanned: usize,
    depth: i64,
    quoted: bool,
    escaped: bool,
    complete: bool,
    invalid: bool,
}
impl Arguments {
    fn push(&mut self, fragment: &str) {
        if self.invalid {
            return;
        }
        self.raw.push_str(fragment);
        for &b in &self.raw.as_bytes()[self.scanned..] {
            if self.complete {
                if !b.is_ascii_whitespace() {
                    self.invalid = true;
                }
                continue;
            }
            if self.quoted {
                if self.escaped {
                    self.escaped = false;
                } else if b == b'\\' {
                    self.escaped = true;
                } else if b == b'"' {
                    self.quoted = false;
                }
                continue;
            }
            match b {
                b'"' => self.quoted = true,
                b'{' => self.depth += 1,
                b'[' => self.depth += 1,
                b'}' | b']' => {
                    self.depth -= 1;
                    if self.depth == 0 {
                        self.complete = true;
                    }
                    if self.depth < 0 {
                        self.invalid = true;
                    }
                }
                _ => {}
            }
        }
        self.scanned = self.raw.len();
    }
}
pub struct ResponseState {
    pub source: Arc<str>,
    pub model: Arc<str>,
    pub terminal: bool,
    pub usage: Value,
    pub id: String,
    steps: BTreeMap<usize, Value>,
    arguments: BTreeMap<usize, Arguments>,
    item_ids: BTreeMap<usize, String>,
    tool_indexes: BTreeMap<usize, usize>,
    emitted_tools: BTreeSet<usize>,
    stopped: BTreeSet<usize>,
    sequence: u64,
    started: bool,
    done: bool,
    failed: bool,
    item_prefix: String,
    environment: Value,
    block: Option<String>,
    block_index: usize,
}
impl ResponseState {
    pub fn new(source: &str, model: &str) -> Self {
        Self {
            source: source.into(),
            model: model.into(),
            terminal: false,
            usage: Value::Null,
            id: String::new(),
            steps: BTreeMap::new(),
            arguments: BTreeMap::new(),
            item_ids: BTreeMap::new(),
            tool_indexes: BTreeMap::new(),
            emitted_tools: BTreeSet::new(),
            stopped: BTreeSet::new(),
            sequence: 0,
            started: false,
            done: false,
            failed: false,
            item_prefix: uuid::Uuid::new_v4().to_string(),
            environment: Value::Null,
            block: None,
            block_index: 0,
        }
    }
    fn event(&mut self, name: &str, mut value: Value) -> Bytes {
        self.sequence += 1;
        value["type"] = json!(name);
        value["sequence_number"] = json!(self.sequence);
        framed(name, &value)
    }
    fn chat(&self, delta: Value, finish: Value) -> Value {
        let mut chunk = json!({"id":self.id,"object":"chat.completion.chunk","created":chrono::Utc::now().timestamp(),"model":self.model,"choices":[{"index":0,"delta":delta,"finish_reason":finish}]});
        if !self.environment.is_null() {
            chunk["environment_id"] = self.environment.clone();
        }
        chunk
    }
    fn start(&mut self, source: &str, out: &mut Vec<Bytes>, response_model: Option<&str>) {
        if self.started {
            return;
        }
        self.started = true;
        match source{
        "openai"=>out.push(encode(&self.chat(json!({"role":"assistant"}),Value::Null))),
        "claude"=>out.push(framed("message_start",&json!({"type":"message_start","message":{"id":self.id,"type":"message","role":"assistant","model":self.model,"content":[],"stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":0,"output_tokens":0}}}))),
        "openai-response"|"openai-responses"|"codex"=>{let mut response=json!({"id":self.id,"object":"response","status":"in_progress","model":response_model.unwrap_or(&self.model),"output":[]});if !self.environment.is_null(){response["environment_id"]=self.environment.clone();}out.push(self.event("response.created",json!({"response":response})));},_=>{}
    }
    }
    fn stop_block(&mut self, out: &mut Vec<Bytes>) {
        if self.block.take().is_some() {
            out.push(framed(
                "content_block_stop",
                &json!({"type":"content_block_stop","index":self.block_index}),
            ));
            self.block_index += 1;
        }
    }
    fn block(&mut self, kind: &str, step: &Value, out: &mut Vec<Bytes>) {
        if self.block.as_deref() == Some(kind) {
            return;
        }
        self.stop_block(out);
        let content = match kind {
            "thinking" => json!({"type":"thinking","thinking":""}),
            "tool_use" => {
                let mut b =
                    json!({"type":"tool_use","id":tool_id(step),"name":step["name"],"input":{}});
                if !signature(step).is_empty() {
                    b["signature"] = json!(signature(step));
                }
                b
            }
            _ => json!({"type":"text","text":""}),
        };
        self.block = Some(kind.into());
        out.push(framed(
            "content_block_start",
            &json!({"type":"content_block_start","index":self.block_index,"content_block":content}),
        ));
    }
    fn block_delta(&self, delta: Value, out: &mut Vec<Bytes>) {
        out.push(framed(
            "content_block_delta",
            &json!({"type":"content_block_delta","index":self.block_index,"delta":delta}),
        ));
    }
    fn completed_item(&self, index: usize) -> Option<Value> {
        let step = self.steps.get(&index)?;
        let id = self.item_ids.get(&index).map(String::as_str).unwrap_or("");
        let mut item = response_item(step)?;
        item["id"] = json!(id);
        item["status"] = json!("completed");
        if step["type"] == "thought" {
            if item.get("encrypted_content").is_none() {
                item["encrypted_content"] = json!("");
            }
            let t = texts(&step["content"]).concat();
            item["summary"] = json!([{"type":"summary_text","text":t}]);
        }
        Some(item)
    }
    fn argument_string(&self, index: usize) -> String {
        self.arguments
            .get(&index)
            .filter(|a| !a.raw.is_empty())
            .map(|a| a.raw.clone())
            .unwrap_or_else(|| "{}".into())
    }
}
pub fn translate_response(
    source: &str,
    model: &str,
    original: Bytes,
    translated: Bytes,
    frame: Bytes,
    state: &mut ResponseState,
    _context: &RequestContext,
    _info: Option<&ModelInfo>,
) -> Result<Vec<Bytes>, ExecutionError> {
    let data = gemini::event_data(&frame);
    if data.is_empty() {
        return Ok(vec![]);
    }
    let sentinel = data == b"[DONE]";
    let value = if sentinel {
        json!({"event_type":"done"})
    } else {
        match serde_json::from_slice::<Value>(data) {
            Ok(v) => v,
            Err(_) => return Ok(vec![]),
        }
    };
    let event = text(&value["event_type"]);
    if source == INTERACTIONS {
        return Ok(if sentinel {
            vec![Bytes::from_static(b"event: done\ndata: [DONE]\n\n")]
        } else {
            vec![framed(event, &value)]
        });
    }
    if state.done || (state.terminal && event != "done") {
        return Ok(vec![]);
    }
    if event == "done" {
        if state.failed {
            return Ok(vec![]);
        }
        state.done = true;
        return Ok(match source {
            "claude" => {
                let mut out = Vec::new();
                state.stop_block(&mut out);
                if !state.terminal {
                    state.start(source, &mut out, None);
                    out.push(framed("message_delta",&json!({"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"input_tokens":0,"output_tokens":0}})));
                }
                out.push(framed("message_stop", &json!({"type":"message_stop"})));
                out
            }
            "openai-response" | "openai-responses" | "codex" => {
                vec![Bytes::from_static(b"data: [DONE]\n\n")]
            }
            _ => vec![],
        });
    }
    let interaction = value.get("interaction").unwrap_or(&value);
    if let Some(id) = interaction
        .get("id")
        .or_else(|| value.get("interaction_id"))
        .and_then(Value::as_str)
        .filter(|v| !v.is_empty())
    {
        state.id = id.into();
    }
    if let Some(model) = interaction
        .get("model")
        .and_then(Value::as_str)
        .filter(|v| !v.is_empty())
    {
        state.model = model.into();
    }
    if let Some(env) = interaction
        .get("environment_id")
        .or_else(|| interaction.pointer("/environment/id"))
    {
        state.environment = env.clone();
    }
    let u = usage(&value);
    if !u.is_null() {
        state.usage = u.clone();
    }
    let index = value["index"].as_u64().unwrap_or(0) as usize;
    let delta = &value["delta"];
    if event == "step.start" {
        let step = value["step"].clone();
        let id = step
            .get("id")
            .or_else(|| step.get("call_id"))
            .and_then(Value::as_str)
            .filter(|v| !v.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| format!("item_{}_{index}", state.item_prefix));
        state.item_ids.insert(index, id);
        state.steps.insert(index, step);
    }
    if event == "step.delta" {
        if let Some(step) = value.get("step").filter(|v| v.is_object()) {
            let stored = state
                .steps
                .entry(index)
                .or_insert_with(|| json!({"type":"function_call"}));
            for (k, v) in step.as_object().unwrap() {
                stored[k] = v.clone();
            }
        }
        match text(&delta["type"]) {
            "thought_signature" => {
                let step = state
                    .steps
                    .entry(index)
                    .or_insert_with(|| json!({"type":"thought"}));
                for key in [
                    "signature",
                    "signature_type",
                    "thought_signature",
                    "thoughtSignature",
                ] {
                    if let Some(v) = delta.get(key) {
                        step[key] = v.clone();
                    }
                }
            }
            "arguments_delta" => {
                let args = state.arguments.entry(index).or_default();
                if args
                    .raw
                    .len()
                    .saturating_add(text(&delta["arguments"]).len())
                    > 50 * 1024 * 1024
                {
                    args.invalid = true;
                } else {
                    args.push(text(&delta["arguments"]));
                }
            }
            _ => {
                let fragment = delta
                    .get("text")
                    .or_else(|| delta.pointer("/content/text"))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let step=state.steps.entry(index).or_insert_with(||json!({"type":if delta["type"]=="thought_summary"{"thought"}else{"model_output"},"content":[]}));
                let mut content = texts(&step["content"]).concat();
                content.push_str(fragment);
                step["content"] = json!([{"type":"text","text":content}]);
            }
        }
    }
    if event == "step.stop" {
        state.stopped.insert(index);
        if let Some(args) = state.arguments.get(&index) {
            if let Some(step) = state.steps.get_mut(&index) {
                step["arguments"] =
                    serde_json::from_str(&args.raw).unwrap_or_else(|_| json!(args.raw));
            }
        }
    }
    let mut out = Vec::new();
    if event == "interaction.created" {
        // Responses creation echoes the client model; completion keeps the upstream model.
        let response_model = if matches!(source, "openai-response" | "openai-responses" | "codex") {
            [original.as_ref(), translated.as_ref()]
                .into_iter()
                .filter_map(|raw| serde_json::from_slice::<Value>(raw).ok())
                .find_map(|request| {
                    [request.get("model"), request.pointer("/request/model")]
                        .into_iter()
                        .flatten()
                        .filter_map(Value::as_str)
                        .find(|model| !model.trim().is_empty())
                        .map(str::to_owned)
                })
        } else {
            None
        };
        state.start(source, &mut out, Some(response_model.as_deref().unwrap_or(model)));
    }
    if matches!(event, "response.failed" | "interaction.failed") {
        state.terminal = true;
        state.failed = true;
        let err = value
            .get("error")
            .or_else(|| interaction.get("error"))
            .unwrap_or(&Value::Null);
        let message = err["message"]
            .as_str()
            .filter(|v| !v.is_empty())
            .unwrap_or("upstream error occurred");
        let mut error = json!({"message":message,"type":err["type"].as_str().filter(|v|!v.is_empty()).unwrap_or("server_error")});
        if let Some(code) = err.get("code") {
            error["code"] = code.clone();
        }
        match source{
            "openai"=>out.push(encode(&json!({"error":error}))),
            "claude"=>{state.stop_block(&mut out);error["type"]=json!(err["type"].as_str().filter(|v|!v.is_empty()).unwrap_or("api_error"));out.push(framed("error",&json!({"type":"error","error":error})));},
            "gemini"=>{let(code,status)=match text(&err["code"]).to_ascii_lowercase().as_str(){"400"|"invalid_argument"=>(400,"INVALID_ARGUMENT"),"401"|"unauthenticated"=>(401,"UNAUTHENTICATED"),"403"|"permission_denied"=>(403,"PERMISSION_DENIED"),"404"|"not_found"=>(404,"NOT_FOUND"),"429"|"resource_exhausted"|"rate_limit_exceeded"=>(429,"RESOURCE_EXHAUSTED"),"499"|"cancelled"|"canceled"=>(499,"CANCELLED"),"503"|"unavailable"=>(503,"UNAVAILABLE"),"504"|"deadline_exceeded"=>(504,"DEADLINE_EXCEEDED"),_=>(500,"INTERNAL")};out.push(encode(&json!({"error":{"code":code,"status":status,"message":message}})));},
            _=>out.push(state.event("response.failed",json!({"response":{"id":state.id,"object":"response","status":"failed","model":state.model,"output":[],"error":error}}))),
        }
        return Ok(out);
    }
    match source {
        "openai" => {
            if matches!(
                event,
                "step.start" | "step.delta" | "interaction.completed" | "finish"
            ) {
                state.start(source, &mut out, None);
            }
            if event == "step.start" && value["step"]["type"] == "function_call" {
                let next = state.tool_indexes.len();
                let i = *state.tool_indexes.entry(index).or_insert(next);
                out.push(encode(&state.chat(json!({"tool_calls":[{"index":i,"id":tool_id(&value["step"]),"type":"function","function":{"name":value["step"]["name"],"arguments":""}}]}),Value::Null)));
            }
            if event == "step.delta" {
                let d = match text(&delta["type"]) {
                    "thought_summary" => {
                        let s = delta
                            .get("text")
                            .or_else(|| delta.pointer("/content/text"))
                            .and_then(Value::as_str)
                            .unwrap_or("");
                        (!s.is_empty()).then(|| json!({"reasoning_content":s}))
                    }
                    "arguments_delta" => {
                        let i = state.tool_indexes.get(&index).copied().unwrap_or(index);
                        Some(
                            json!({"tool_calls":[{"index":i,"function":{"arguments":delta["arguments"]}}]}),
                        )
                    }
                    _ => delta
                        .get("text")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                        .map(|s| json!({"content":s})),
                };
                if let Some(d) = d {
                    out.push(encode(&state.chat(d, Value::Null)));
                }
            }
        }
        "claude" => match event {
            "step.start" => {
                let step = &value["step"];
                let kind = match text(&step["type"]) {
                    "thought" => "thinking",
                    "function_call" => "tool_use",
                    "model_output" | "text" => "text",
                    _ => "",
                };
                state.stop_block(&mut out);
                if !kind.is_empty() {
                    state.start(source, &mut out, None);
                    state.block(kind, step, &mut out);
                    if kind == "tool_use" {
                        let args = args(step);
                        if !args.trim().is_empty() && args.trim() != "{}" {
                            state.block_delta(
                                json!({"type":"input_json_delta","partial_json":args}),
                                &mut out,
                            );
                        }
                    }
                }
            }
            "step.delta" => {
                let (kind, d) = match text(&delta["type"]) {
                    "thought_summary" => (
                        "thinking",
                        json!({"type":"thinking_delta","thinking":delta.get("text").or_else(||delta.pointer("/content/text")).cloned().unwrap_or(json!(""))}),
                    ),
                    "thought_signature" => (
                        "thinking",
                        json!({"type":"signature_delta","signature":signature(delta)}),
                    ),
                    "arguments_delta" => (
                        "tool_use",
                        json!({"type":"input_json_delta","partial_json":delta["arguments"]}),
                    ),
                    _ => ("text", json!({"type":"text_delta","text":delta["text"]})),
                };
                if d.as_object()
                    .unwrap()
                    .iter()
                    .any(|(k, v)| k != "type" && v.as_str().is_some_and(|s| !s.is_empty()))
                    || kind == "tool_use"
                {
                    state.start(source, &mut out, None);
                    let step = state.steps.get(&index).cloned().unwrap_or(Value::Null);
                    state.block(kind, &step, &mut out);
                    state.block_delta(d, &mut out);
                }
            }
            "step.stop" => state.stop_block(&mut out),
            _ => {}
        },
        "gemini" => {
            if event == "step.delta" {
                let part = match text(&delta["type"]) {
                    "thought_summary" => Some(
                        json!({"text":delta.get("text").or_else(||delta.pointer("/content/text")).cloned().unwrap_or(json!("")),"thought":true}),
                    ),
                    "thought_signature" => (!signature(delta).is_empty()).then(
                        || json!({"text":"","thought":true,"thoughtSignature":signature(delta)}),
                    ),
                    "text" => delta
                        .get("text")
                        .or_else(|| delta.pointer("/content/text"))
                        .filter(|v| v.as_str().is_some_and(|s| !s.is_empty()))
                        .map(|v| json!({"text":v})),
                    _ => None,
                };
                if let Some(part) = part {
                    out.push(encode(&gemini_chunk(
                        &state.id,
                        &state.model,
                        vec![part],
                        "",
                        &Value::Null,
                    )));
                }
            }
            if matches!(event, "step.start" | "step.delta" | "step.stop")
                && !state.emitted_tools.contains(&index)
            {
                let step = state.steps.get(&index).cloned().unwrap_or(Value::Null);
                let args = state.arguments.get(&index);
                let complete = args.is_some_and(|a| {
                    a.complete
                        && !a.invalid
                        && serde_json::from_str::<Value>(&a.raw).is_ok_and(|v| v.is_object())
                });
                let snapshot =
                    event == "step.stop" && args.is_none() && step["arguments"].is_object();
                if !text(&step["name"]).trim().is_empty()
                    && step["type"] == "function_call"
                    && (complete || snapshot)
                {
                    let mut step = step;
                    if complete {
                        step["arguments"] = serde_json::from_str(&args.unwrap().raw).unwrap();
                    }
                    state.emitted_tools.insert(index);
                    out.push(encode(&gemini_chunk(
                        &state.id,
                        &state.model,
                        gemini_parts(&step),
                        "",
                        &Value::Null,
                    )));
                }
            }
        }
        "openai-response" | "openai-responses" | "codex" => {
            responses_event(event, index, &value, state, &mut out)?
        }
        _ => {
            return Err(gemini::error(format!(
                "unsupported Interactions response format: {source}"
            )));
        }
    }
    if matches!(event, "interaction.completed" | "finish") {
        state.terminal = true;
        let has_tool = state.steps.values().any(|s| s["type"] == "function_call");
        match source {
            "openai" => {
                let mut chunk = state.chat(
                    json!({}),
                    json!(if finish(interaction) == "stop" && has_tool {
                        "tool_calls"
                    } else {
                        finish(interaction)
                    }),
                );
                if let Some(u) = chat_usage(&state.usage) {
                    chunk["usage"] = u;
                }
                out.push(encode(&chunk));
            }
            "claude" => {
                state.start(source, &mut out, None);
                state.stop_block(&mut out);
                out.push(framed("message_delta",&json!({"type":"message_delta","delta":{"stop_reason":if finish(interaction)=="length"{"max_tokens"}else if has_tool{"tool_use"}else{"end_turn"},"stop_sequence":null},"usage":claude_usage(&state.usage)})));
            }
            "gemini" => out.push(encode(&gemini_chunk(
                &state.id,
                &state.model,
                vec![json!({"text":""})],
                gemini_finish(interaction),
                &state.usage,
            ))),
            _ => {
                let mut response = json!({"id":interaction.get("id").cloned().unwrap_or(json!("")),"object":"response","model":state.model,"status":"completed","output":state.steps.keys().filter_map(|i|state.completed_item(*i)).collect::<Vec<_>>(),"usage":responses_usage(&state.usage)});
                if !state.environment.is_null() {
                    response["environment_id"] = state.environment.clone();
                }
                let event = if finish(interaction) != "stop" {
                    response["status"] = json!("incomplete");
                    response["incomplete_details"] = json!({"reason":if finish(interaction)=="content_filter"{"content_filter"}else{"max_output_tokens"}});
                    "response.incomplete"
                } else {
                    "response.completed"
                };
                out.push(state.event(event, json!({"response":response})));
            }
        }
    }
    // The original request is immutable; restore only client-visible tool identity.
    if matches!(source, "openai-response" | "openai-responses" | "codex") && !original.is_empty() {
        restore_identities(&mut out, &original);
    }
    Ok(out)
}
fn responses_event(
    event: &str,
    index: usize,
    value: &Value,
    state: &mut ResponseState,
    out: &mut Vec<Bytes>,
) -> Result<(), ExecutionError> {
    let step = state.steps.get(&index).cloned().unwrap_or(Value::Null);
    let kind = text(&step["type"]);
    let item_id = state.item_ids.get(&index).cloned().unwrap_or_default();
    match event{
        "step.start"=>match kind{
            "model_output"=>{out.push(state.event("response.output_item.added",json!({"output_index":index,"item":{"id":item_id,"type":"message","role":"assistant","status":"in_progress","content":[]}})));out.push(state.event("response.content_part.added",json!({"item_id":item_id,"output_index":index,"content_index":0,"part":{"type":"output_text","text":""}})));},
            "thought"=>{out.push(state.event("response.output_item.added",json!({"output_index":index,"item":{"id":item_id,"type":"reasoning","status":"in_progress","encrypted_content":"","summary":[]}})));out.push(state.event("response.reasoning_summary_part.added",json!({"item_id":item_id,"output_index":index,"summary_index":0,"part":{"type":"summary_text","text":""}})));},
            "function_call"=>out.push(state.event("response.output_item.added",json!({"output_index":index,"item":{"id":item_id,"type":"function_call","call_id":if tool_id(&step).is_empty(){&item_id}else{tool_id(&step)},"name":step["name"],"arguments":"","status":"in_progress"}}))),_=>{}
        },
        "step.delta"=>{let delta=&value["delta"];match text(&delta["type"]){
            "thought_signature"=>{},
            "thought_summary"=>out.push(state.event("response.reasoning_summary_text.delta",json!({"item_id":item_id,"output_index":index,"summary_index":0,"delta":delta.get("text").or_else(||delta.pointer("/content/text")).cloned().unwrap_or(json!(""))}))),
            "arguments_delta"=>out.push(state.event("response.function_call_arguments.delta",json!({"item_id":item_id,"output_index":index,"delta":delta["arguments"]}))),
            _=>out.push(state.event("response.output_text.delta",json!({"item_id":item_id,"output_index":index,"content_index":0,"delta":delta.get("text").cloned().unwrap_or(json!(""))}))),
        }},
        "step.stop"=>{
            let content=texts(&step["content"]).concat();
            match kind{
                "model_output"=>{out.push(state.event("response.output_text.done",json!({"item_id":item_id,"output_index":index,"content_index":0,"text":content,"logprobs":[]})));out.push(state.event("response.content_part.done",json!({"item_id":item_id,"output_index":index,"content_index":0,"part":{"type":"output_text","text":content}})));},
                "thought"=>{out.push(state.event("response.reasoning_summary_text.done",json!({"item_id":item_id,"output_index":index,"summary_index":0,"text":content})));out.push(state.event("response.reasoning_summary_part.done",json!({"item_id":item_id,"output_index":index,"summary_index":0,"part":{"type":"summary_text","text":content}})));},
                "function_call"=>out.push(state.event("response.function_call_arguments.done",json!({"item_id":item_id,"output_index":index,"arguments":state.argument_string(index)}))),_=>{}
            }
            if let Some(item)=state.completed_item(index){out.push(state.event("response.output_item.done",json!({"output_index":index,"item":item})));}
        },_=>{}
    }
    Ok(())
}
fn restore_identities(frames: &mut [Bytes], original: &[u8]) {
    let Ok(request) = serde_json::from_slice::<Value>(original) else {
        return;
    };
    let mut tools = BTreeMap::new();
    fn collect<'a>(
        values: &'a Value,
        namespace: &'a str,
        out: &mut BTreeMap<String, (&'a str, &'a str, bool)>,
    ) {
        for tool in arr(values) {
            if tool["type"] == "namespace" {
                collect(
                    tool.get("tools")
                        .or_else(|| tool.get("children"))
                        .unwrap_or(&Value::Null),
                    text(&tool["name"]),
                    out,
                );
            } else {
                let name = text(&tool["name"]);
                if !name.is_empty() {
                    let key = if namespace.is_empty() || name.starts_with("mcp__") {
                        name.into()
                    } else {
                        format!("{namespace}__{name}")
                    };
                    out.entry(key)
                        .or_insert((name, namespace, tool["type"] == "custom"));
                }
            }
        }
    }
    collect(&request["tools"], "", &mut tools);
    fn restore(value: &mut Value, tools: &BTreeMap<String, (&str, &str, bool)>) {
        match value {
            Value::Array(a) => {
                for v in a {
                    restore(v, tools)
                }
            }
            Value::Object(o) => {
                for v in o.values_mut() {
                    restore(v, tools);
                }
                if o.get("type").is_some_and(|v| v == "function_call") {
                    if let Some((name, ns, custom)) = o
                        .get("name")
                        .and_then(Value::as_str)
                        .and_then(|name| tools.get(name))
                        .copied()
                    {
                        o.insert("name".into(), json!(name));
                        if !ns.is_empty() {
                            o.insert("namespace".into(), json!(ns));
                        }
                        if custom {
                            o.insert("type".into(), json!("custom_tool_call"));
                            if let Some(args) = o.remove("arguments") {
                                let raw = args.as_str().unwrap_or("{}");
                                let input = serde_json::from_str::<Value>(raw)
                                    .ok()
                                    .and_then(|v| {
                                        v.get("input").and_then(Value::as_str).map(str::to_owned)
                                    })
                                    .unwrap_or_else(|| raw.into());
                                o.insert("input".into(), json!(input));
                            }
                        }
                    }
                }
            }
            _ => {}
        }
    }
    for frame in frames {
        let data = gemini::event_data(frame);
        if let Ok(mut value) = serde_json::from_slice::<Value>(data) {
            restore(&mut value, &tools);
            *frame = framed(text(&value["type"]), &value);
        }
    }
}
