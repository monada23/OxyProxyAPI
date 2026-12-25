use super::{encode, error, response, text, values};
use crate::{
    core::{ExecutionError, RequestContext},
    registry::ModelInfo,
    translate::common::vertex_partial_args::{
        ArgumentCleaner, VertexPartialArgs, is_streaming, will_continue,
    },
};
use bytes::Bytes;
use serde_json::{Value, json};
use std::{collections::HashMap, sync::Arc};

#[derive(Default)]
struct Block {
    kind: String,
    id: String,
    text: String,
    name: String,
    args: Value,
    signature: String,
    arguments: String,
    done_emitted: bool,
    legacy_open: bool,
    legacy_empty: bool,
}

struct StreamingCall {
    block: usize,
    index: usize,
    raw_name: String,
    upstream_id: String,
    assembler: VertexPartialArgs,
    partial: bool,
    object_started: bool,
    object_has_items: bool,
    pending_signatures: Vec<String>,
}
impl StreamingCall {
    fn accepts(&self, call: &Value) -> bool {
        if call.get("args").is_some() && !is_streaming(call) && self.partial {
            return false;
        }
        let id = text(&call["id"]).trim();
        let name = text(&call["name"]).trim();
        if !id.is_empty() && !self.upstream_id.is_empty() && id != self.upstream_id {
            return false;
        }
        if name.is_empty() {
            return true;
        }
        name == self.raw_name
            && ((!id.is_empty() && id == self.upstream_id)
                || (self.partial && self.assembler.can_continue(call)))
    }
}

pub struct ResponseState {
    pub source: Arc<str>,
    pub model: Arc<str>,
    pub terminal: bool,
    pub usage: Value,
    pub(crate) antigravity: bool,
    id: String,
    original: Value,
    started: bool,
    completed: bool,
    stopped: bool,
    created: i64,
    sequence: u64,
    blocks: Vec<Block>,
    active: Option<usize>,
    finish: String,
    translated: Value,
    calls: HashMap<i64, StreamingCall>,
    next_call: HashMap<i64, usize>,
    last_signature_target: String,
    incomplete_call: bool,
    saw_response: bool,
    has_response_id: bool,
    has_model_version: bool,
    pub(crate) claude_web_search_requests: u64,
    pub(crate) claude_web_search_mode: bool,
}
impl ResponseState {
    pub fn new(source: &str, model: &str) -> Self {
        Self {
            source: source.into(),
            model: model.into(),
            terminal: false,
            usage: json!({}),
            antigravity: false,
            id: String::new(),
            original: Value::Null,
            started: false,
            completed: false,
            stopped: false,
            created: 0,
            sequence: 0,
            blocks: Vec::new(),
            active: None,
            finish: String::new(),
            translated: Value::Null,
            calls: HashMap::new(),
            next_call: HashMap::new(),
            last_signature_target: String::new(),
            claude_web_search_requests: 0,
            claude_web_search_mode: false,
            incomplete_call: false,
            saw_response: false,
            has_response_id: false,
            has_model_version: false,
        }
    }
    pub(crate) fn observe(&mut self, root: &Value) {
        if let Some(update) = response::usage(root).as_object() {
            if let Some(usage) = self.usage.as_object_mut() {
                usage.extend(update.clone());
            }
        }
        for candidate in values(&root["candidates"]) {
            if let Some(reason) = candidate
                .get("finishReason")
                .and_then(Value::as_str)
                .filter(|reason| !reason.is_empty())
            {
                self.finish = reason.to_owned();
                self.terminal = reason != "CONTINUATION" || self.source.as_ref() != "gemini";
            }
        }
        if !self.antigravity {
            return;
        }
        self.saw_response |= values(&root["candidates"]).iter().any(|candidate| {
            !text(&candidate["finishReason"]).trim().is_empty()
                || candidate
                    .pointer("/groundingMetadata/groundingChunks")
                    .and_then(Value::as_array)
                    .is_some_and(|chunks| !chunks.is_empty())
                || values(&candidate["content"]["parts"]).iter().any(|part| {
                    !text(&part["text"]).is_empty()
                        || [
                            "functionCall",
                            "function_call",
                            "fileData",
                            "file_data",
                            "executableCode",
                            "executable_code",
                            "codeExecutionResult",
                            "code_execution_result",
                        ]
                        .iter()
                        .any(|key| part.get(key).is_some())
                        || (part["thought"] != true
                            && (!text(&part["inlineData"]["data"]).is_empty()
                                || !text(&part["inline_data"]["data"]).is_empty()))
                })
        }) || response::n(&self.usage, "candidatesTokenCount") > 0
            || response::n(&self.usage, "thoughtsTokenCount") > 0;
        if let Some(id) = root
            .get("responseId")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        {
            self.id = id.into();
            self.has_response_id = true;
        }
        if let Some(model) = root
            .get("modelVersion")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        {
            self.model = model.into();
            self.has_model_version = true;
        }
        if root.get("createTime").is_some()
            && (!self.started
                || !matches!(
                    self.source.as_ref(),
                    "openai-response" | "openai-responses" | "codex"
                ))
        {
            self.created = response::created(root);
        }
    }
    pub(crate) fn reserve_claude_blocks(&mut self, count: usize) -> usize {
        let start = self.blocks.len();
        self.blocks.extend((0..count).map(|_| Block {
            kind: "external".into(),
            ..Default::default()
        }));
        start
    }
    fn carrier(
        &mut self,
        signature: &str,
        direction: Option<&str>,
        target: &str,
        out: &mut Vec<Bytes>,
    ) {
        if signature.is_empty() {
            return;
        }
        let source = self.source.clone();
        if source.as_ref() == "claude" {
            self.close_claude(out);
            let direction = direction.or(if self.antigravity { Some("next") } else { None });
            let signature = if let Some(direction) = direction {
                use base64::{Engine, engine::general_purpose::STANDARD_NO_PAD};
                format!(
                    "cpa-gemini-carrier-v1:{direction}:{target}:{}",
                    STANDARD_NO_PAD.encode(signature.trim())
                )
            } else {
                signature.to_owned()
            };
            let index = self.open("thinking", None, out);
            self.blocks[index].signature = signature.clone();
            out.push(framed("content_block_delta", &json!({"type":"content_block_delta","index":index,"delta":{"type":"signature_delta","signature":signature}})));
            self.close_claude(out);
        } else if matches!(
            source.as_ref(),
            "openai-response" | "openai-responses" | "codex"
        ) {
            use base64::{Engine, engine::general_purpose::STANDARD_NO_PAD};
            self.close_claude(out);
            let index = self.blocks.len();
            let id = format!("rs_{}_detached_before_{index}", self.response_id());
            let signature = format!(
                "cpa-gemini-responses-carrier-v1:{}:{target}:{}",
                direction.unwrap_or("next"),
                STANDARD_NO_PAD.encode(signature.trim())
            );
            self.blocks.push(Block {
                kind: "carrier".into(),
                id,
                signature,
                done_emitted: true,
                ..Default::default()
            });
            let mut item = self.block_item(index, true);
            item["status"] = json!("in_progress");
            out.push(self.event(
                "response.output_item.added",
                json!({"output_index":index,"item":item}),
            ));
            let item = self.block_item(index, true);
            out.push(self.event(
                "response.output_item.done",
                json!({"output_index":index,"item":item}),
            ));
        } else if source.as_ref() == "interactions" {
            let index = self.open("thinking", None, out);
            out.push(interaction(
                "step.delta",
                json!({"index":index,"delta":{"type":"thought_signature","signature":signature}}),
            ));
            self.close_claude(out);
        }
    }
    fn legacy_claude_tool(&mut self, call: &Value, signature: &str, out: &mut Vec<Bytes>) {
        let continuation = text(&call["name"]).is_empty()
            && self.active.is_some_and(|index| {
                self.blocks[index].kind == "tool" && !self.blocks[index].name.is_empty()
            });
        let index = if continuation {
            self.active.unwrap()
        } else {
            self.carrier(signature, Some("next"), "function", out);
            let index = self.open("tool", Some(call), out);
            self.last_signature_target = "function".into();
            index
        };
        if let Some(args) = call.get("args") {
            let mut args = args.clone();
            if let Some(cleaner) = ArgumentCleaner::for_tool(
                &self.blocks[index].name,
                &self.original,
                &self.translated,
            ) {
                cleaner.clean(&mut args);
            }
            let raw = args.to_string();
            if raw == "{}" {
                self.blocks[index].legacy_empty = true;
            } else {
                let body = raw
                    .strip_prefix('{')
                    .and_then(|raw| raw.strip_suffix('}'))
                    .unwrap_or(&raw);
                let delta = format!(
                    "{}{body}",
                    if self.blocks[index].legacy_open {
                        ","
                    } else {
                        "{"
                    }
                );
                self.blocks[index].legacy_open = true;
                out.push(framed("content_block_delta", &json!({"type":"content_block_delta","index":index,"delta":{"type":"input_json_delta","partial_json":delta}})));
            }
        }
    }
    fn response_tool_done(&mut self, index: usize, out: &mut Vec<Bytes>) {
        if self.blocks[index].done_emitted {
            return;
        }
        let block = &self.blocks[index];
        out.push(self.event(
            "response.function_call_arguments.done",
            json!({"item_id":block.id,"output_index":index,"arguments":block.arguments}),
        ));
        let item = self.block_item(index, true);
        out.push(self.event(
            "response.output_item.done",
            json!({"output_index":index,"item":item}),
        ));
        self.blocks[index].done_emitted = true;
    }
    fn tool(
        &mut self,
        candidate: i64,
        call: &Value,
        signature: &str,
        out: &mut Vec<Bytes>,
    ) -> Result<Option<Value>, ExecutionError> {
        if self.antigravity && self.source.as_ref() == "claude" {
            self.legacy_claude_tool(call, signature, out);
            return Ok(None);
        }
        let continuing = self
            .calls
            .get(&candidate)
            .is_some_and(|active| active.accepts(call));
        let mut active = if continuing {
            self.calls.remove(&candidate).unwrap()
        } else {
            if self.calls.remove(&candidate).is_some() {
                self.incomplete_call = true;
                self.active = None;
            }
            if text(&call["name"]).trim().is_empty() {
                return Ok(None);
            }
            self.carrier(signature, None, "function", out);
            let block = self.open("tool", Some(call), out);
            let index = *self.next_call.entry(candidate).or_default();
            *self.next_call.get_mut(&candidate).unwrap() += 1;
            let mut assembler = VertexPartialArgs::default();
            if self.source.as_ref() == "claude" {
                assembler.set_cleaner(ArgumentCleaner::for_tool(
                    &self.blocks[block].name,
                    &self.original,
                    &self.translated,
                ));
            }
            self.blocks[block].arguments.clear();
            self.last_signature_target = "function".into();
            StreamingCall {
                block,
                index,
                raw_name: text(&call["name"]).trim().into(),
                upstream_id: text(&call["id"]).trim().into(),
                assembler,
                partial: is_streaming(call),
                object_started: false,
                object_has_items: false,
                pending_signatures: Vec::new(),
            }
        };
        let (delta, done) = if active.partial {
            active.assembler.push(call).map_err(error)?
        } else if self.antigravity && (active.object_started || will_continue(call)) {
            let raw = call
                .get("args")
                .filter(|v| v.is_object())
                .map(Value::to_string)
                .unwrap_or_else(|| "{}".into());
            let members = raw[1..raw.len() - 1].trim();
            let mut delta = String::new();
            if !active.object_started {
                delta.push('{');
                active.object_started = true;
            }
            if !members.is_empty() {
                if active.object_has_items {
                    delta.push(',');
                }
                delta.push_str(members);
                active.object_has_items = true;
            }
            if !will_continue(call) {
                delta.push('}');
            }
            (delta, !will_continue(call))
        } else {
            let mut args = call.get("args").cloned().unwrap_or_else(|| json!({}));
            if self.source.as_ref() == "claude" {
                if let Some(cleaner) = ArgumentCleaner::for_tool(
                    &self.blocks[active.block].name,
                    &self.original,
                    &self.translated,
                ) {
                    cleaner.clean(&mut args);
                }
            }
            (args.to_string(), true)
        };
        self.blocks[active.block].arguments.push_str(&delta);
        if done {
            self.blocks[active.block].args =
                serde_json::from_str(&self.blocks[active.block].arguments)
                    .map_err(|e| error(format!("invalid completed Vertex arguments: {e}")))?;
        }
        if continuing && !signature.is_empty() {
            active.pending_signatures.push(signature.into());
        }
        let block = &self.blocks[active.block];
        let chat = if self.source.as_ref() == "openai" {
            let mut value = json!({"index":active.index,"function":{"arguments":delta}});
            if !signature.is_empty() && !self.antigravity {
                value["extra_content"] = json!({"google":{"thought_signature":signature}});
            }
            if !continuing {
                value["id"] = json!(block.signature);
                value["type"] = json!("function");
                value["function"]["name"] = json!(block.name);
            }
            Some(value)
        } else {
            if !delta.is_empty() {
                match self.source.as_ref() {
                "claude" => out.push(framed("content_block_delta", &json!({"type":"content_block_delta","index":active.block,"delta":{"type":"input_json_delta","partial_json":delta}}))),
                "openai-response" | "openai-responses" | "codex" => out.push(self.event("response.function_call_arguments.delta", json!({"item_id":block.id,"output_index":active.block,"delta":delta}))),
                "interactions" => out.push(interaction("step.delta", json!({"index":active.block,"delta":{"type":"arguments_delta","arguments":delta}}))),
                _ => {},
            }
            }
            None
        };
        if done {
            if matches!(
                self.source.as_ref(),
                "openai-response" | "openai-responses" | "codex"
            ) {
                self.response_tool_done(active.block, out);
            }
            if self.source.as_ref() == "interactions" {
                let signature = active
                    .pending_signatures
                    .last()
                    .map(String::as_str)
                    .unwrap_or(signature);
                if !signature.is_empty() {
                    out.push(interaction("step.delta", json!({"index":active.block,"delta":{"type":"thought_signature","signature":signature}})));
                }
            }
            if self.active == Some(active.block) {
                self.close_claude(out);
            }
            for signature in active.pending_signatures {
                self.carrier(&signature, Some("previous"), "function", out);
            }
        } else {
            self.calls.insert(candidate, active);
        }
        Ok(chat)
    }
    fn event(&mut self, name: &str, mut value: Value) -> Bytes {
        self.sequence += 1;
        value["type"] = json!(name);
        value["sequence_number"] = json!(self.sequence);
        framed(name, &value)
    }
    fn response_id(&self) -> String {
        format!("resp_{}", self.id)
    }
    fn block_item(&self, index: usize, done: bool) -> Value {
        let block = &self.blocks[index];
        let status = if done { "completed" } else { "in_progress" };
        match block.kind.as_str() {
            "thinking" | "carrier" => {
                let mut value = json!({"id":block.id,"type":"reasoning","status":status,"summary":if done&&!block.text.is_empty(){json!([{"type":"summary_text","text":block.text}])}else{json!([])},"encrypted_content":block.signature});
                if block.kind == "carrier" {
                    value.as_object_mut().unwrap().remove("status");
                }
                value
            }
            "tool" => {
                json!({"id":block.id,"type":"function_call","status":status,"call_id":block.signature,"name":block.name,"arguments":if done{block.arguments.clone()}else{String::new()}})
            }
            "image" => {
                json!({"id":block.id,"type":"image_generation_call","status":status,"result":block.text,"output_format":block.name})
            }
            _ => {
                json!({"id":block.id,"type":"message","status":status,"content":if done{json!([{"type":"output_text","annotations":[],"logprobs":[],"text":block.text}])}else{json!([])},"role":"assistant"})
            }
        }
    }
    fn open(&mut self, kind: &str, call: Option<&Value>, out: &mut Vec<Bytes>) -> usize {
        let reuse = self
            .active
            .filter(|index| self.blocks[*index].kind == kind && kind != "tool" && kind != "image");
        if let Some(index) = reuse {
            return index;
        }
        self.close_claude(out);
        let index = self.blocks.len();
        let mut tool_id = call.map(response::call_id).unwrap_or_default();
        if self.antigravity && self.source.as_ref() == "claude" && kind == "tool" {
            use sha2::{Digest, Sha256};
            if let Some(call) = call.filter(|call| {
                !text(&call["id"]).trim().is_empty() && !text(&call["name"]).trim().is_empty()
            }) {
                let args = call.get("args").map(Value::to_string).unwrap_or_default();
                let digest = Sha256::digest(format!(
                    "{}\0{}\0{}",
                    text(&call["id"]).trim(),
                    text(&call["name"]).trim(),
                    args
                ));
                tool_id = format!(
                    "cpa_gemini_{}",
                    digest[..16]
                        .iter()
                        .map(|byte| format!("{byte:02x}"))
                        .collect::<String>()
                );
            }
        }
        let id = match kind {
            "tool" => format!("fc_{tool_id}"),
            "thinking" => format!("rs_{}_{}", self.response_id(), index),
            "image" => format!("ig_{}_{}", self.response_id(), index),
            _ => format!("msg_{}_{}", self.response_id(), index),
        };
        let mut block = Block {
            kind: kind.into(),
            id,
            ..Default::default()
        };
        if let Some(call) = call {
            block.name = response::restored_name(text(&call["name"]), &self.original);
            block.signature = tool_id;
            block.args = call.get("args").cloned().unwrap_or_else(|| json!({}));
            block.arguments = block.args.to_string();
        }
        self.blocks.push(block);
        self.active = Some(index);
        match self.source.as_ref() {
            "claude" => {
                let block = &self.blocks[index];
                let value = match kind {
                    "thinking" => json!({"type":"thinking","thinking":""}),
                    "tool" => {
                        json!({"type":"tool_use","id":block.signature,"name":block.name,"input":{}})
                    }
                    _ => json!({"type":"text","text":""}),
                };
                out.push(framed(
                    "content_block_start",
                    &json!({"type":"content_block_start","index":index,"content_block":value}),
                ));
            }
            "openai-response" | "openai-responses" | "codex" => {
                let item = self.block_item(index, false);
                out.push(self.event(
                    "response.output_item.added",
                    json!({"output_index":index,"item":item}),
                ));
                if kind == "text" {
                    out.push(self.event("response.content_part.added",json!({"item_id":self.blocks[index].id,"output_index":index,"content_index":0,"part":{"type":"output_text","annotations":[],"logprobs":[],"text":""}})));
                } else if kind == "thinking" {
                    out.push(self.event("response.reasoning_summary_part.added",json!({"item_id":self.blocks[index].id,"output_index":index,"summary_index":0,"part":{"type":"summary_text","text":""}})));
                }
            }
            "interactions" => {
                let mut step = json!({"type":match kind{"thinking"=>"thought","tool"=>"function_call",_=>"model_output"}});
                if kind == "tool" {
                    let block = &self.blocks[index];
                    step["id"] = json!(block.signature);
                    step["call_id"] = json!(block.signature);
                    step["name"] = json!(block.name);
                    step["arguments"] = json!({});
                }
                out.push(interaction(
                    "step.start",
                    json!({"index":index,"step":step}),
                ));
            }
            _ => {}
        }
        index
    }
    fn close_claude(&mut self, out: &mut Vec<Bytes>) {
        if let Some(index) = self.active.take() {
            if self.source.as_ref() == "claude" {
                if self.blocks[index].legacy_open || self.blocks[index].legacy_empty {
                    let args = if self.blocks[index].legacy_open {
                        "}"
                    } else {
                        "{}"
                    };
                    out.push(framed("content_block_delta", &json!({"type":"content_block_delta","index":index,"delta":{"type":"input_json_delta","partial_json":args}})));
                    self.blocks[index].legacy_open = false;
                    self.blocks[index].legacy_empty = false;
                }
                out.push(framed(
                    "content_block_stop",
                    &json!({"type":"content_block_stop","index":index}),
                ));
            } else if self.source.as_ref() == "interactions" {
                out.push(interaction("step.stop", json!({"index":index})));
            }
        }
    }
    fn start(&mut self, root: &Value, out: &mut Vec<Bytes>) {
        if self.started {
            return;
        }
        self.started = true;
        self.id = response::id(root);
        if let Some(model) = root
            .get("modelVersion")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        {
            self.model = model.into();
        }
        self.created = if matches!(
            self.source.as_ref(),
            "openai-response" | "openai-responses" | "codex"
        ) {
            let created = response::created(root);
            if created == 0 {
                chrono::Utc::now().timestamp()
            } else {
                created
            }
        } else if self.antigravity {
            response::created(root)
        } else {
            chrono::Utc::now().timestamp()
        };
        match self.source.as_ref() {
            "claude" => {
                let mut initial_usage = json!({"input_tokens":0,"output_tokens":0});
                if self.antigravity {
                    let usage = response::usage(root);
                    initial_usage = response::claude_usage(usage);
                    if response::n(usage, "candidatesTokenCount") == 0
                        && response::n(usage, "totalTokenCount") > 0
                    {
                        let thoughts = response::n(usage, "thoughtsTokenCount");
                        initial_usage["output_tokens"] = json!(
                            (response::n(usage, "totalTokenCount")
                                - response::n(usage, "promptTokenCount")
                                - thoughts)
                                .max(0)
                                + thoughts
                        );
                    }
                }
                if self.claude_web_search_mode {
                    initial_usage["output_tokens"] = json!(0);
                }
                out.push(framed("message_start",&json!({"type":"message_start","message":{"id":self.id,"type":"message","role":"assistant","content":[],"model":self.model,"stop_reason":null,"stop_sequence":null,"usage":initial_usage}})));
            }
            "openai-response" | "openai-responses" | "codex" => {
                let model = self
                    .original
                    .get("model")
                    .cloned()
                    .unwrap_or(json!(self.model));
                out.push(self.event("response.created",json!({"response":{"id":self.response_id(),"object":"response","created_at":self.created,"status":"in_progress","background":false,"error":null,"output":[],"model":model}})));
                out.push(self.event("response.in_progress",json!({"response":{"id":self.response_id(),"object":"response","created_at":self.created,"status":"in_progress","output":[],"model":model}})));
            }
            "interactions" => {
                out.push(interaction("interaction.created",json!({"interaction":{"id":self.id,"status":"in_progress","object":"interaction","model":self.model}})));
                out.push(interaction(
                    "interaction.status_update",
                    json!({"interaction_id":self.id,"status":"in_progress"}),
                ));
            }
            _ => {}
        }
    }
    fn finish(&mut self, out: &mut Vec<Bytes>) {
        if self.completed || !self.terminal || !self.calls.is_empty() || self.incomplete_call {
            return;
        }
        self.completed = true;
        self.close_claude(out);
        let has_tool = self.blocks.iter().any(|b| b.kind == "tool");
        match self.source.as_ref() {
            "claude" => {
                let mut usage = response::claude_usage(&self.usage);
                if self.claude_web_search_requests > 0 {
                    usage["server_tool_use"] =
                        json!({"web_search_requests":self.claude_web_search_requests});
                }
                out.push(framed("message_delta",&json!({"type":"message_delta","delta":{"stop_reason":response::stop(&self.finish,has_tool),"stop_sequence":null},"usage":usage})));
            }
            "openai-response" | "openai-responses" | "codex" => {
                for index in 0..self.blocks.len() {
                    if self.blocks[index].done_emitted {
                        continue;
                    }
                    let block = &self.blocks[index];
                    let item_id = block.id.clone();
                    let content = block.text.clone();
                    let kind = block.kind.clone();
                    if kind == "tool" {
                        self.response_tool_done(index, out);
                        continue;
                    }
                    if kind == "text" {
                        out.push(self.event("response.output_text.done",json!({"item_id":item_id,"output_index":index,"content_index":0,"text":content,"logprobs":[]})));
                        out.push(self.event("response.content_part.done",json!({"item_id":item_id,"output_index":index,"content_index":0,"part":{"type":"output_text","annotations":[],"logprobs":[],"text":content}})));
                    } else if kind == "thinking" {
                        out.push(self.event("response.reasoning_summary_text.done",json!({"item_id":item_id,"output_index":index,"summary_index":0,"text":content})));
                    }
                    let item = self.block_item(index, true);
                    out.push(self.event(
                        "response.output_item.done",
                        json!({"output_index":index,"item":item}),
                    ));
                    self.blocks[index].done_emitted = true;
                }
                let (status, incomplete) = response::status(&self.finish);
                let mut response = json!({"id":self.response_id(),"object":"response","created_at":self.created,"status":status,"background":false,"error":null,"model":self.model,"output":(0..self.blocks.len()).map(|i|self.block_item(i,true)).collect::<Vec<_>>(),"usage":response::responses_usage(&self.usage)});
                if !incomplete.is_null() {
                    response["incomplete_details"] = incomplete;
                }
                response::echo(&mut response, &self.original);
                let event = if status == "incomplete" {
                    "response.incomplete"
                } else {
                    "response.completed"
                };
                out.push(self.event(event, json!({"response":response})));
            }
            "interactions" => {
                let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
                let usage = json!({"total_tokens":response::n(&self.usage,"totalTokenCount"),"total_input_tokens":response::n(&self.usage,"promptTokenCount"),"input_tokens_by_modality":[{"modality":"text","tokens":response::n(&self.usage,"promptTokenCount")}],"total_cached_tokens":response::n(&self.usage,"cachedContentTokenCount"),"total_output_tokens":response::n(&self.usage,"candidatesTokenCount"),"total_tool_use_tokens":response::n(&self.usage,"toolUsePromptTokenCount"),"total_thought_tokens":response::n(&self.usage,"thoughtsTokenCount")});
                out.push(interaction("interaction.completed",json!({"interaction":{"id":self.id,"status":"completed","usage":usage,"created":now,"updated":now,"service_tier":"standard","object":"interaction","model":self.model}})));
                out.push(Bytes::from_static(b"event: done\ndata: [DONE]\n\n"));
            }
            _ => {}
        }
    }
}

pub fn translate_response(
    source: &str,
    _model: &str,
    original: Bytes,
    translated: Bytes,
    frame: Bytes,
    state: &mut ResponseState,
    _context: &RequestContext,
    _info: Option<&ModelInfo>,
) -> Result<Vec<Bytes>, ExecutionError> {
    let data = super::event_data(&frame);
    let mut out = Vec::new();
    if data == b"[DONE]" {
        if state.antigravity
            && source == "openai"
            && state.saw_response
            && state.finish.is_empty()
            && !state.incomplete_call
        {
            while let Some(candidate) = state.calls.keys().next().copied() {
                if let Some(call) = state.tool(candidate, &json!({}), "", &mut out)? {
                    out.push(encode(&json!({"id":state.id,"object":"chat.completion.chunk","created":state.created,"model":state.model,"choices":[{"index":candidate,"delta":{"role":null,"content":null,"reasoning_content":null,"tool_calls":[call]},"finish_reason":null,"native_finish_reason":null}]})));
                }
            }
        }
        if state.antigravity
            && state.saw_response
            && state.finish.is_empty()
            && state.calls.is_empty()
            && !state.incomplete_call
            && matches!(
                source,
                "gemini" | "openai" | "openai-response" | "openai-responses" | "codex"
            )
        {
            state.finish = "STOP".into();
            state.terminal = true;
            if source == "gemini" {
                state.completed = true;
                let mut chunk = json!({"candidates":[{"content":{"role":"model","parts":[{"text":""}]},"finishReason":"STOP"}]});
                if state.has_response_id {
                    chunk["responseId"] = json!(state.id);
                }
                if state.has_model_version {
                    chunk["modelVersion"] = json!(state.model);
                }
                if state
                    .usage
                    .as_object()
                    .is_some_and(|usage| !usage.is_empty())
                {
                    chunk["usageMetadata"] = state.usage.clone();
                }
                return Ok(vec![encode(&chunk)]);
            }
            if source == "openai" {
                state.completed = true;
                let reason = response::finish(
                    "STOP",
                    state.blocks.iter().any(|block| block.kind == "tool"),
                );
                let mut chunk = json!({"id":state.id,"object":"chat.completion.chunk","created":state.created,"model":state.model,"choices":[{"index":0,"delta":{},"finish_reason":reason,"native_finish_reason":"stop"}]});
                if state
                    .usage
                    .as_object()
                    .is_some_and(|usage| !usage.is_empty())
                {
                    chunk["usage"] = response::chat_usage(&state.usage);
                }
                out.push(encode(&chunk));
                return Ok(out);
            }
        }
        if source == "claude" && state.started && state.calls.is_empty() && !state.incomplete_call {
            state.terminal = true;
            if state.blocks.is_empty() {
                state.open("text", None, &mut out);
            }
        }
        state.finish(&mut out);
        if source == "claude" && !state.stopped && state.completed {
            state.stopped = true;
            out.push(framed("message_stop", &json!({"type":"message_stop"})));
        }
        return Ok(out);
    }
    if data.is_empty() {
        return Ok(out);
    }
    if state.completed {
        return Ok(out);
    }
    let value: Value = serde_json::from_slice(data)
        .map_err(|e| error(format!("invalid Gemini stream event: {e}")))?;
    let root = value
        .get("response")
        .filter(|v| v.is_object())
        .unwrap_or(&value);
    state.observe(root);
    if source == "gemini" {
        return Ok(vec![encode(root)]);
    }
    if source == "antigravity" {
        return Ok(vec![frame]);
    }
    if state.original.is_null() {
        state.original = serde_json::from_slice(&original).unwrap_or(Value::Null);
        state.translated = serde_json::from_slice(&translated).unwrap_or(Value::Null);
    }
    state.start(root, &mut out);
    if source == "openai" {
        for (index, candidate) in values(&root["candidates"]).iter().enumerate() {
            let mut text_out = String::new();
            let mut thinking = String::new();
            let mut calls = Vec::new();
            for part in values(&candidate["content"]["parts"]) {
                if let Some(text) = part.get("text").and_then(Value::as_str) {
                    if part["thought"] == true {
                        thinking.push_str(text);
                    } else {
                        text_out.push_str(text);
                    }
                }
                if let Some(call) = part.get("functionCall") {
                    let candidate_id = candidate
                        .get("index")
                        .and_then(Value::as_i64)
                        .unwrap_or(index as i64);
                    if let Some(call) = state.tool(
                        candidate_id,
                        call,
                        text(&part["thoughtSignature"]),
                        &mut out,
                    )? {
                        calls.push(call);
                    }
                }
            }
            let mut delta = json!({"role":"assistant","content":if text_out.is_empty(){Value::Null}else{json!(text_out)},"reasoning_content":if thinking.is_empty(){Value::Null}else{json!(thinking)},"tool_calls":if calls.is_empty(){Value::Null}else{json!(calls)}});
            if state.antigravity && calls.is_empty() {
                delta.as_object_mut().unwrap().remove("tool_calls");
            }
            if values(&candidate["content"]["parts"]).is_empty() {
                delta = json!({});
            }
            if delta != json!({}) {
                out.push(encode(&json!({"id":state.id,"object":"chat.completion.chunk","created":if state.antigravity {state.created} else {response::created(root)},"model":state.model,"choices":[{"index":candidate.get("index").cloned().unwrap_or(json!(index)),"delta":delta,"finish_reason":null,"native_finish_reason":null}]})));
            }
            if candidate
                .get("finishReason")
                .and_then(Value::as_str)
                .is_some_and(|s| !s.is_empty())
            {
                let reason = response::finish(
                    text(&candidate["finishReason"]),
                    state.blocks.iter().any(|b| b.kind == "tool"),
                );
                let mut chunk = json!({"id":state.id,"object":"chat.completion.chunk","created":response::created(root),"model":state.model,"choices":[{"index":candidate.get("index").cloned().unwrap_or(json!(index)),"delta":{},"finish_reason":reason,"native_finish_reason":text(&candidate["finishReason"]).to_ascii_lowercase()}]});
                if state.usage.as_object().is_some_and(|u| !u.is_empty()) {
                    chunk["usage"] = response::chat_usage(&state.usage);
                }
                out.push(encode(&chunk));
            }
        }
        return Ok(out);
    }
    for (candidate_index, candidate) in values(&root["candidates"]).iter().enumerate() {
        let candidate_id = candidate
            .get("index")
            .and_then(Value::as_i64)
            .unwrap_or(candidate_index as i64);
        for part in values(&candidate["content"]["parts"]) {
            let signature = text(&part["thoughtSignature"]);
            if source == "claude"
                && !signature.is_empty()
                && part.get("functionCall").is_none()
                && part.get("text").is_none_or(|text| text == "")
            {
                if let Some(active) = state.calls.get_mut(&candidate_id) {
                    active.pending_signatures.push(signature.into());
                } else if state.active.is_some_and(|index| {
                    state.blocks[index].kind == "thinking" && !state.blocks[index].text.is_empty()
                }) {
                    let index = state.active.unwrap();
                    out.push(framed("content_block_delta", &json!({"type":"content_block_delta","index":index,"delta":{"type":"signature_delta","signature":signature}})));
                } else {
                    let target = state.last_signature_target.clone();
                    state.carrier(
                        signature,
                        if target.is_empty() {
                            None
                        } else {
                            Some("previous")
                        },
                        &target,
                        &mut out,
                    );
                }
                continue;
            }
            if let Some(fragment) = part.get("text").and_then(Value::as_str) {
                let thinking = part["thought"] == true;
                let kind = if thinking { "thinking" } else { "text" };
                if source == "claude" && !thinking && !signature.is_empty() {
                    state.carrier(signature, None, "text", &mut out);
                }
                let index = state.open(kind, None, &mut out);
                state.blocks[index].text.push_str(fragment);
                if let Some(signature) = part.get("thoughtSignature").and_then(Value::as_str) {
                    state.blocks[index].signature = signature.to_owned();
                }
                match source {
                    "claude" => {
                        out.push(framed("content_block_delta",&json!({"type":"content_block_delta","index":index,"delta":if thinking{json!({"type":"thinking_delta","thinking":fragment})}else{json!({"type":"text_delta","text":fragment})}})));
                        if thinking && let Some(signature) = part.get("thoughtSignature") {
                            out.push(framed("content_block_delta",&json!({"type":"content_block_delta","index":index,"delta":{"type":"signature_delta","signature":signature}})));
                        }
                    }
                    "openai-response" | "openai-responses" | "codex" => {
                        let event = if thinking {
                            "response.reasoning_summary_text.delta"
                        } else {
                            "response.output_text.delta"
                        };
                        let mut delta = json!({"item_id":state.blocks[index].id,"output_index":index,"delta":fragment});
                        if thinking {
                            delta["summary_index"] = json!(0);
                        } else {
                            delta["content_index"] = json!(0);
                            delta["logprobs"] = json!([]);
                        }
                        out.push(state.event(event, delta));
                    }
                    "interactions" => out.push(interaction(
                        "step.delta",
                        json!({"index":index,"delta":{"text":fragment,"type":"text"}}),
                    )),
                    _ => {}
                }
                if !fragment.is_empty() {
                    state.last_signature_target = "text".into();
                }
                if source == "claude" && !thinking && !signature.is_empty() {
                    state.close_claude(&mut out);
                }
            }
            if let Some(call) = part.get("functionCall") {
                state.tool(candidate_id, call, signature, &mut out)?;
            }
            if let Some(inline) = part.get("inlineData") {
                let mime = text(&inline["mimeType"]);
                if mime.starts_with("image/") {
                    let index = state.open("image", None, &mut out);
                    state.blocks[index].text = text(&inline["data"]).to_owned();
                    state.blocks[index].name = mime.trim_start_matches("image/").to_owned();
                }
            }
        }
    }
    if state
        .usage
        .as_object()
        .is_some_and(|usage| !usage.is_empty())
    {
        state.finish(&mut out);
    }
    Ok(out)
}
fn framed(event: &str, value: &Value) -> Bytes {
    Bytes::from(format!("event: {event}\ndata: {value}\n\n"))
}
fn interaction(event: &str, mut value: Value) -> Bytes {
    value["event_type"] = json!(event);
    framed(event, &value)
}
