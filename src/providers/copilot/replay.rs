// Bounded private replay; opaque signatures never cross provider/account/session/model scopes.
use super::state::{Replay, call_digest, json_digest};
use super::*;
use uuid::Uuid;
#[derive(Clone, Debug, Default)]
pub struct Capture {
    pub seed: Uuid,
    pub prefix: Uuid,
    pub wire_prefix: Uuid,
    pub source_prefix: Uuid,
    pub kind: String,
    pub restored: bool,
    pub draft: bool,
    pub claude: bool,
    pub draft_output: Option<Value>,
}
fn hash_json(prefix: Uuid, value: &Value) -> Uuid {
    Uuid::new_v5(&prefix, &serde_json::to_vec(value).unwrap())
}
fn message_projection(
    content: &Value,
    upstream: bool,
) -> Option<(String, String, Vec<Value>, bool)> {
    if !content.is_array() || content.to_string().len() > 128 << 10 {
        return None;
    }
    let mut out = String::new();
    let mut reasoning = String::new();
    let mut calls = Vec::new();
    let mut signed = false;
    for block in array(content) {
        match text(&block["type"]) {
            "thinking" if upstream && !text(&block["signature"]).is_empty() => {
                signed = true;
                reasoning.push_str(text(&block["thinking"]));
            }
            "redacted_thinking" if upstream && !text(&block["data"]).is_empty() => signed = true,
            "text" if block.as_object()?.len() == 2 && block["text"].is_string() => {
                out.push_str(text(&block["text"]))
            }
            "tool_use" if block.as_object()?.len() == 4 && block["input"].is_object() => {
                calls.push(block.clone())
            }
            _ => return None,
        }
    }
    if calls.is_empty() {
        return None;
    }
    Some((out, reasoning, calls, signed))
}
fn message_key(prefix: Uuid, content: &Value, upstream: bool, draft: bool) -> Option<Uuid> {
    let (out, _, calls, _) = message_projection(content, upstream)?;
    let mut key = Uuid::new_v5(&prefix, if draft { b"" } else { out.as_bytes() });
    let mut seen = std::collections::HashSet::new();
    for call in calls {
        let id = text(&call["id"]);
        if !seen.insert(id.to_owned()) {
            return None;
        }
        key = call_digest(key, id, text(&call["name"]), &call["input"].to_string());
        if key == Uuid::nil() {
            return None;
        }
    }
    Some(key)
}
fn response_key(prefix: Uuid, items: &[Value], keep_calls: bool) -> Option<(Uuid, bool)> {
    let mut content = String::new();
    let mut calls = Vec::new();
    let mut private = false;
    for item in items {
        match text(&item["type"]) {
            "reasoning" => private = true,
            "message" => {
                if item["role"] != "assistant" {
                    return None;
                }
                private |= item.get("phase").is_some();
                for part in array(&item["content"]) {
                    if part["type"] != "output_text" {
                        return None;
                    }
                    content.push_str(text(&part["text"]));
                }
            }
            "function_call" | "custom_tool_call" => calls.push(item),
            _ => return None,
        }
    }
    if content.is_empty() && calls.is_empty() {
        return None;
    }
    let mut key = Uuid::new_v5(&prefix, content.as_bytes());
    let mut seen = std::collections::HashSet::new();
    for call in &calls {
        let id = text(&call["call_id"]);
        if !seen.insert(id) {
            return None;
        }
        let args = if call["type"] == "custom_tool_call" {
            key = Uuid::new_v5(&key, b"custom_tool_call");
            serde_json::to_string(call.get("input")?.as_str()?).ok()?
        } else {
            text(&call["arguments"]).into()
        };
        key = call_digest(key, id, text(&call["name"]), &args);
        if key == Uuid::nil() {
            return None;
        }
    }
    Some((key, private || keep_calls && !calls.is_empty()))
}
fn remember(cache: &Mutex<state::Cache<Uuid, Replay>>, key: Uuid, mut entry: Replay) {
    if key == Uuid::nil() {
        return;
    }
    let mut cache = cache.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(old) = cache.get(&key) {
        entry.ambiguous |=
            old.ambiguous || old.value != entry.value || old.wire_key != entry.wire_key;
    }
    cache.insert(key, entry);
}
impl state::Turns {
    pub fn prepare_replay(
        &self,
        auth: &str,
        context: &RequestContext,
        request: &ExecutionRequest,
        route: &Route,
        source: &Value,
        body: &mut Value,
        draft: bool,
        config: &Value,
        input: &mut state::Input,
    ) -> Capture {
        if route.format == "openai" {
            relay_tool_media(body, input);
            unique_ids(
                body,
                request.source_format.as_ref() == "claude" && route.info.id.as_ref() == "kimi-k3",
                input,
            );
        }
        let seed = state::replay_seed(auth, context, request, &route.info.id);
        let mut capture = Capture {
            seed,
            kind: route.format.clone(),
            draft,
            ..Default::default()
        };
        if seed == Uuid::nil() {
            return capture;
        }
        let protected = if route.format == "claude" {
            &["model", "messages", "system"][..]
        } else if route.format == "openai-response" {
            &[
                "model",
                "input",
                "instructions",
                "conversation",
                "previous_response_id",
            ][..]
        } else {
            &["model"][..]
        };
        if may_write(config, protected, route, request, context) {
            return capture;
        }
        match route.format.as_str() {
            "openai" => {
                if let Some(messages) = body["messages"].as_array_mut() {
                    let (prefix, restored) = self.chat_prefix(
                        seed,
                        messages,
                        true,
                        request.source_format.as_ref() == "claude",
                        &input.chat_issued_ids,
                    );
                    capture.prefix = prefix;
                    capture.restored = restored;
                }
            }
            "claude" => {
                if !draft
                    && (request.source_format.as_ref() != "openai"
                        || !matches!(text(&body["thinking"]["type"]), "enabled" | "adaptive"))
                {
                    return capture;
                }
                let source_messages = if request.source_format.as_ref() == "openai" {
                    array(&source["messages"])
                } else {
                    &[]
                };
                let mut source_prefix = seed;
                let mut anchors = Vec::new();
                for (index, msg) in source_messages.iter().enumerate() {
                    if msg["role"] == "assistant" {
                        anchors.push((source_prefix, index));
                    }
                    source_prefix = hash_json(source_prefix, msg);
                }
                let assistant_count = array(&body["messages"])
                    .iter()
                    .filter(|m| m["role"] == "assistant")
                    .count();
                if !source_messages.is_empty() && assistant_count != anchors.len() {
                    return capture;
                }
                let mut prefix = hash_json(seed, &body["system"]);
                let mut next_anchor = 0;
                let mut messages = array(&body["messages"]).to_vec();
                for index in 0..messages.len() {
                    if messages[index]["role"] == "assistant" {
                        let base = if !source_messages.is_empty() {
                            let anchor = anchors[next_anchor];
                            next_anchor += 1;
                            Uuid::new_v5(&prefix, anchor.0.as_bytes())
                        } else {
                            prefix
                        };
                        if let Some(key) =
                            message_key(base, &messages[index]["content"], false, false)
                        {
                            let valid = if source_messages.is_empty() {
                                true
                            } else {
                                let source_index = anchors[next_anchor - 1].1;
                                matches_chat(
                                    &messages[index]["content"],
                                    &source_messages[source_index],
                                    messages.get(index + 1).unwrap_or(&Value::Null),
                                    &source_messages[source_index + 1..],
                                )
                            };
                            if valid {
                                if let Some(entry) = self
                                    .messages
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .get(&key)
                                    .cloned()
                                    .filter(|e| !e.ambiguous && !e.value.is_null())
                                {
                                    let echo = if source_messages.is_empty() {
                                        &Value::Null
                                    } else {
                                        &source_messages[anchors[next_anchor - 1].1]["reasoning_content"]
                                    };
                                    let cached_reasoning = message_projection(&entry.value, true)
                                        .map(|p| p.1)
                                        .unwrap_or_default();
                                    if echo.is_null() || echo.as_str() == Some(&cached_reasoning) {
                                        messages[index]["content"] = entry.value;
                                        capture.restored = true;
                                    }
                                }
                            }
                        }
                    }
                    prefix = hash_json(prefix, &messages[index]);
                }
                if !source_messages.is_empty() {
                    prefix = Uuid::new_v5(&prefix, source_prefix.as_bytes());
                }
                body["messages"] = json!(messages);
                capture.prefix = prefix;
            }
            "openai-response" => {
                if !body["input"].is_array() || !text(&body["previous_response_id"]).is_empty() {
                    return capture;
                }
                let claude = request.source_format.as_ref() == "claude";
                capture.claude = claude;
                if claude && body.get("conversation").is_some() {
                    return capture;
                }
                let mut source_prefix =
                    Uuid::new_v5(&Uuid::NAMESPACE_URL, b"copilot:claude-responses");
                source_prefix = hash_json(source_prefix, &source["system"]);
                let mut anchors = Vec::new();
                for (index, msg) in array(&source["messages"]).iter().enumerate() {
                    if msg["role"] == "assistant" {
                        anchors.push((source_prefix, index));
                    }
                    source_prefix = hash_json(source_prefix, msg);
                }
                let mut prefix = hash_json(seed, &body["instructions"]);
                let items = array(&body["input"]);
                let mut rebuilt = Vec::new();
                let mut index = 0;
                let mut anchor = 0;
                while index < items.len() {
                    let assistant = items[index]["role"] == "assistant"
                        || is_tool(&items[index])
                        || claude && items[index]["type"] == "reasoning";
                    let mut end = index + 1;
                    if assistant {
                        while end < items.len()
                            && (is_tool(&items[end])
                                || claude
                                    && (items[end]["role"] == "assistant"
                                        || items[end]["type"] == "reasoning"))
                        {
                            end += 1;
                        }
                    }
                    let mut group = items[index..end].to_vec();
                    if assistant {
                        let base = if claude {
                            if anchor >= anchors.len() {
                                return Capture::default();
                            }
                            let prefix = Uuid::new_v5(&prefix, anchors[anchor].0.as_bytes());
                            anchor += 1;
                            prefix
                        } else {
                            prefix
                        };
                        if let Some((mut key, _)) = response_key(base, &group, claude) {
                            let mut wire_key = Uuid::nil();
                            if claude {
                                wire_key = key;
                                let source_index = anchors[anchor - 1].1;
                                let content = &source["messages"][source_index]["content"];
                                if content.to_string().len() > 128 << 10
                                    || !response_batch_matches(
                                        &group,
                                        &items[end..],
                                        source["messages"]
                                            .get(source_index + 1)
                                            .unwrap_or(&Value::Null),
                                    )
                                {
                                    key = Uuid::nil();
                                } else {
                                    key = json_digest(base, content);
                                }
                            }
                            if let Some(entry) = self
                                .responses
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .get(&key)
                                .cloned()
                                .filter(|e| {
                                    !e.ambiguous && e.value.is_array() && e.wire_key == wire_key
                                })
                            {
                                group = array(&entry.value).to_vec();
                                capture.restored = true;
                            }
                        }
                    }
                    for item in group {
                        prefix = hash_json(prefix, &item);
                        rebuilt.push(item);
                    }
                    index = end;
                }
                if claude && anchor != anchors.len() {
                    return Capture::default();
                }
                if capture.restored {
                    body["input"] = json!(rebuilt);
                }
                capture.prefix = if claude {
                    Uuid::new_v5(&prefix, source_prefix.as_bytes())
                } else {
                    prefix
                };
            }
            _ => {}
        }
        capture
    }
    pub fn capture_reply(&self, capture: &Capture, native: &Value, visible: &Value) {
        if capture.prefix == Uuid::nil() {
            return;
        }
        match capture.kind.as_str() {
            "openai" => {
                for choice in array(&native["choices"]) {
                    self.remember_chat(capture.prefix, &choice["message"], capture.draft);
                }
            }
            "claude" => {
                let mut content = native["content"].clone();
                if let Some(blocks) = content.as_array_mut() {
                    for block in blocks {
                        if block["type"] == "tool_use" && block["caller"]["type"] == "direct" {
                            block.as_object_mut().unwrap().remove("caller");
                        }
                    }
                }
                if let Some(key) = message_key(capture.prefix, &content, true, capture.draft) {
                    let signed = message_projection(&content, true).is_some_and(|p| p.3);
                    remember(
                        &self.messages,
                        key,
                        Replay {
                            value: if signed || capture.draft {
                                content
                            } else {
                                Value::Null
                            },
                            wire_key: Uuid::nil(),
                            ambiguous: false,
                        },
                    );
                }
            }
            "openai-response" => {
                let output = &native["output"];
                let original = capture
                    .draft_output
                    .as_ref()
                    .map(|reply| &reply["output"])
                    .unwrap_or(output);
                if !output.is_array()
                    || !original.is_array()
                    || output.to_string().len() > 128 << 10
                    || capture.draft_output.is_some() && original.to_string().len() > 128 << 10
                {
                    return;
                }
                if let Some((mut key, mut keep)) =
                    response_key(capture.prefix, array(output), capture.claude)
                {
                    let mut wire_key = Uuid::nil();
                    if capture.claude {
                        let blocks = &visible["content"];
                        if !blocks.is_array() || blocks.to_string().len() > 128 << 10 {
                            return;
                        }
                        wire_key = key;
                        key = json_digest(capture.prefix, blocks);
                        if native["status"] == "incomplete" {
                            keep = false;
                        }
                    }
                    remember(
                        &self.responses,
                        key,
                        Replay {
                            value: if keep || capture.draft {
                                original.clone()
                            } else {
                                Value::Null
                            },
                            wire_key,
                            ambiguous: false,
                        },
                    );
                }
            }
            _ => {}
        }
    }
}
fn is_tool(item: &Value) -> bool {
    matches!(text(&item["type"]), "function_call" | "custom_tool_call")
}
fn response_batch_matches(group: &[Value], tail: &[Value], next: &Value) -> bool {
    let mut ids = std::collections::HashSet::new();
    for item in group {
        if item["type"] == "reasoning" {
            return false;
        }
        if item["type"] == "function_call" {
            let id = text(&item["call_id"]);
            if id.is_empty() || !ids.insert(id) || item.as_object().is_none_or(|m| m.len() != 4) {
                return false;
            }
        }
    }
    if ids.is_empty() {
        return true;
    }
    if next["role"] != "user" {
        return false;
    }
    let mut remaining = ids.clone();
    for part in array(&next["content"]) {
        if part["type"] == "tool_result" && !remaining.remove(text(&part["tool_use_id"])) {
            return false;
        }
    }
    if !remaining.is_empty() {
        return false;
    }
    for item in tail
        .iter()
        .take_while(|i| i["type"] == "function_call_output")
    {
        if !ids.remove(text(&item["call_id"])) {
            return false;
        }
    }
    ids.is_empty()
}
fn matches_chat(content: &Value, message: &Value, result: &Value, tail: &[Value]) -> bool {
    let Some((_, _, calls, _)) = message_projection(content, false) else {
        return false;
    };
    let chat_calls = array(&message["tool_calls"]);
    if calls.len() != chat_calls.len() || result["role"] != "user" {
        return false;
    }
    let mut ids = std::collections::HashSet::new();
    for (block, call) in calls.iter().zip(chat_calls) {
        let id = text(&call["id"]);
        let name = text(&call["function"]["name"]);
        if id.is_empty()
            || !ids.insert(id)
            || block["id"] != id
            || block["name"] != name
            || call_digest(Uuid::nil(), id, name, text(&call["function"]["arguments"]))
                != call_digest(Uuid::nil(), id, name, &block["input"].to_string())
        {
            return false;
        }
    }
    let mut remaining = ids.clone();
    for result in tail.iter().take_while(|r| r["role"] == "tool") {
        if !remaining.remove(text(&result["tool_call_id"])) {
            return false;
        }
    }
    if !remaining.is_empty() {
        return false;
    }
    for result in array(&result["content"]) {
        if result["type"] == "tool_result" && !ids.remove(text(&result["tool_use_id"])) {
            return false;
        }
    }
    ids.is_empty()
}
fn may_write(
    config: &Value,
    fields: &[&str],
    route: &Route,
    request: &ExecutionRequest,
    context: &RequestContext,
) -> bool {
    use crate::translate::common::{payload, thinking};
    let Some(payload) = config.get("payload") else {
        return false;
    };
    let source_ids = [thinking::parse_suffix(&request.model).model];
    let mut models = None;
    let targets = |path: &str| {
        let path = path.trim();
        !path.is_empty()
            && fields.iter().any(|field| {
                path == *field
                    || path
                        .strip_prefix(*field)
                        .is_some_and(|s| s.starts_with('.'))
                    || field.strip_prefix(path).is_some_and(|s| s.starts_with('.'))
            })
    };
    for kind in [
        "default",
        "default-raw",
        "override",
        "override-raw",
        "filter",
        "replace",
    ] {
        for rule in array(&payload[kind]) {
            let writes = match kind {
                "filter" => array(&rule["params"])
                    .iter()
                    .filter_map(Value::as_str)
                    .any(&targets),
                "replace" => array(&rule["target"]["paths"])
                    .iter()
                    .filter_map(Value::as_str)
                    .any(&targets),
                _ => rule["params"]
                    .as_object()
                    .is_some_and(|params| params.keys().any(|path| targets(path))),
            };
            if writes
                && payload::selectors_match(
                    rule,
                    models.get_or_insert_with(|| {
                        payload::model_candidates(
                            &route.info.id,
                            &context.requested_model,
                            &source_ids,
                        )
                    }),
                    &route.format,
                    &request.source_format,
                    &request.headers,
                )
            {
                return true;
            }
        }
    }
    false
}
pub fn relay_tool_media(body: &mut Value, input: &mut state::Input) {
    let Some(messages) = body["messages"].as_array_mut() else {
        return;
    };
    if !messages.iter().any(|message| {
        message["role"] == "tool"
            && array(&message["content"])
                .iter()
                .any(|part| matches!(text(&part["type"]), "image_url" | "file"))
    }) {
        return;
    }
    let mut out = Vec::with_capacity(messages.len());
    let mut relays = Vec::new();
    let mut in_batch = false;
    for mut msg in std::mem::take(messages) {
        if msg["role"] != "tool" {
            in_batch = false;
            out.append(&mut relays);
            out.push(msg);
            continue;
        }
        if !in_batch {
            input.chat_relays.clear();
            in_batch = true;
        }
        if let Some(parts) = msg["content"].as_array_mut() {
            let parts = std::mem::take(parts);
            let mut remaining = Vec::with_capacity(parts.len());
            let mut texts = String::new();
            let mut text_count = 0;
            let mut nontext = false;
            let mut media = false;
            for mut part in parts {
                if matches!(text(&part["type"]), "image_url" | "file") {
                    media = true;
                    let mut content = Vec::new();
                    if part["type"] == "image_url" {
                        content.push(json!({"type":"text","text":if text(&part["description"]).is_empty(){"Here is an image:"}else{text(&part["description"])}}));
                        part.as_object_mut().unwrap().remove("description");
                    }
                    content.push(part);
                    let relay = json!({"role":"user","content":content});
                    input.chat_relays.push(Uuid::new_v5(
                        &Uuid::nil(),
                        &serde_json::to_vec(&relay).unwrap(),
                    ));
                    relays.push(relay);
                } else {
                    if part["type"] == "text" {
                        if text_count > 0 {
                            texts.push('\n');
                        }
                        texts.push_str(text(&part["text"]));
                        text_count += 1;
                    } else {
                        nontext = true;
                    }
                    remaining.push(part);
                }
            }
            if media {
                msg["content"] = if nontext {
                    json!(remaining)
                } else {
                    json!(texts)
                };
            } else {
                msg["content"] = Value::Array(remaining);
            }
        }
        out.push(msg);
    }
    out.append(&mut relays);
    body["messages"] = json!(out);
}
pub fn unique_ids(body: &mut Value, number_by_name: bool, input: &mut state::Input) {
    struct Pair {
        call: (usize, usize),
        result: Option<usize>,
        name: String,
        ordinal: usize,
    }
    let messages = array(&body["messages"]);
    let mut pairs: BTreeMap<String, Vec<Pair>> = BTreeMap::new();
    let mut invalid = std::collections::HashSet::new();
    let mut reserved = std::collections::HashSet::new();
    let mut batch = HashMap::new();
    let mut ordinal = 0;
    for (i, msg) in messages.iter().enumerate() {
        if msg["role"] == "assistant" {
            batch.clear();
            for (j, call) in array(&msg["tool_calls"]).iter().enumerate() {
                let id = text(&call["id"]);
                let current = ordinal;
                ordinal += 1;
                if id.is_empty() {
                    continue;
                }
                if batch.contains_key(id) {
                    invalid.insert(id.to_owned());
                }
                let entries = pairs.entry(id.into()).or_default();
                batch.insert(id.to_owned(), entries.len());
                reserved.insert(id.to_owned());
                entries.push(Pair {
                    call: (i, j),
                    result: None,
                    name: text(&call["function"]["name"]).into(),
                    ordinal: current,
                });
            }
        } else if msg["role"] == "tool" {
            let id = text(&msg["tool_call_id"]);
            reserved.insert(id.to_owned());
            if let Some(index) = batch.get(id).copied() {
                let pair = &mut pairs.get_mut(id).unwrap()[index];
                if pair.result.is_some() {
                    invalid.insert(id.to_owned());
                } else {
                    pair.result = Some(i);
                }
            } else {
                invalid.insert(id.to_owned());
            }
        } else {
            batch.clear();
        }
    }
    for (id, entries) in pairs {
        if invalid.contains(&id)
            || (!number_by_name && entries.len() < 2)
            || entries.iter().any(|p| p.result.is_none())
        {
            continue;
        }
        let mut original_used = false;
        for (index, pair) in entries.into_iter().enumerate() {
            if index == 0 && (!number_by_name || pair.name.is_empty()) {
                original_used = true;
                continue;
            }
            let mut next = if number_by_name && !pair.name.is_empty() {
                format!("{}:{}", pair.name, pair.ordinal)
            } else if let Some((name, "0")) = id.split_once(':') {
                format!("{name}:{index}")
            } else {
                String::new()
            };
            if number_by_name && !original_used && (next == id || reserved.contains(&next)) {
                original_used = true;
                continue;
            }
            let mut salt = 0;
            while next.is_empty() || reserved.contains(&next) {
                next = format!(
                    "call_{}",
                    Uuid::new_v5(
                        &Uuid::NAMESPACE_OID,
                        format!("{id}\0{index}:{salt}").as_bytes()
                    )
                );
                salt += 1;
            }
            reserved.insert(next.clone());
            body["messages"][pair.call.0]["tool_calls"][pair.call.1]["id"] = json!(next);
            body["messages"][pair.result.unwrap()]["tool_call_id"] = json!(next);
            input.chat_issued_ids.insert(next, id.clone());
        }
    }
    if !input.chat_issued_ids.is_empty() {
        input.remember_wire_ids(body);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::PreparedExecution;
    use http_body_util::BodyExt;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    fn fixture(
        model: &str,
        endpoint: &str,
        config: Value,
    ) -> (
        CopilotProvider,
        Arc<CredentialSnapshot>,
        Arc<RequestContext>,
        Route,
    ) {
        let catalogs = Arc::new(Catalogs::embedded().unwrap());
        let provider = CopilotProvider::new(
            Arc::new(Transport::new(Default::default()).unwrap()),
            None,
            Arc::new(config),
            catalogs.clone(),
            None,
        )
        .with_clock(Arc::new(|| 1_700_000_000));
        let auth = Arc::new(CredentialSnapshot {
            id: Arc::from("replay-account"),
            provider: Arc::from("copilot"),
            metadata: BTreeMap::from([
                ("access_token".into(), json!("test")),
                (
                    "base_url".into(),
                    json!("https://api.individual.githubcopilot.com"),
                ),
            ]),
            ..Default::default()
        });
        let context = Arc::new(RequestContext {
            request_id: Uuid::from_u128(1),
            trace_id: Arc::from("replay-test"),
            access: Default::default(),
            client_metadata: Default::default(),
            scope: Default::default(),
            requested_model: Arc::from(model),
            route: Arc::from("/v1/messages"),
            source_format: Arc::from("claude"),
            target_format: Arc::from(""),
            session_id: Some(Arc::from("replay-session")),
            execution_session_id: None,
            parent_session_id: None,
            translation_hooks: None,
            caller_scope: Arc::from("caller"),
            client_key_hash: None,
            http_log: None,
            plugin_nested_execution: None,
            antigravity_credits: false,
            request_capture: None,
        });
        let catalog = Catalog::parse(
            &json!({"data":[{"id":model,"supported_endpoints":[endpoint]}]}),
            1_700_000_000,
        )
        .unwrap();
        let route = catalog.fusion_route(model, &catalogs).unwrap();
        provider.install_catalog(&auth, catalog);
        (provider, auth, context, route)
    }

    fn request(source: &str, model: &str, body: &Value) -> ExecutionRequest {
        let payload = Bytes::from(body.to_string());
        ExecutionRequest {
            model: Arc::from(model),
            payload: payload.clone(),
            original_payload: payload,
            source_format: Arc::from(source),
            response_format: Arc::from(source),
            stream: false,
            operation: Arc::from("generate"),
            method: Method::POST,
            path: Arc::from("/v1/messages"),
            headers: HeaderMap::new(),
            query: Vec::new(),
            metadata: BTreeMap::new(),
            proxy_override: Some(Arc::from("direct")),
        }
    }

    async fn reply(
        provider: &CopilotProvider,
        mut prepared: PreparedExecution,
        auth: Arc<CredentialSnapshot>,
        context: Arc<RequestContext>,
        native: Value,
    ) -> Value {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        prepared.request.url =
            url::Url::parse(&format!("http://{}/native", listener.local_addr().unwrap())).unwrap();
        let expected = prepared.request.body.clone();
        let stream = prepared.stream;
        let peer = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") {
                head.push(socket.read_u8().await.unwrap());
                assert!(head.len() < 65536);
            }
            let head = String::from_utf8(head).unwrap();
            let size: usize = head
                .lines()
                .filter_map(|line| line.split_once(':'))
                .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                .unwrap()
                .1
                .trim()
                .parse()
                .unwrap();
            let mut body = vec![0; size];
            socket.read_exact(&mut body).await.unwrap();
            assert_eq!(body, expected);
            let body = if stream {
                let mut delta = native["choices"][0]["message"].clone();
                for (index, call) in delta["tool_calls"]
                    .as_array_mut()
                    .unwrap()
                    .iter_mut()
                    .enumerate()
                {
                    call["index"] = json!(index);
                }
                format!(
                    "data: {}\n\ndata: [DONE]\n\n",
                    json!({"id":native["id"],"model":native["model"],"choices":[{"index":0,"delta":delta,"finish_reason":"tool_calls"}]})
                )
            } else {
                native.to_string()
            };
            let content_type = if stream {
                "text/event-stream"
            } else {
                "application/json"
            };
            socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nContent-Type: {content_type}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
        });
        let response = provider
            .execute(prepared, auth, context, CancellationToken::new())
            .await
            .unwrap();
        let body = response.body.collect().await.unwrap().to_bytes();
        peer.await.unwrap();
        if stream {
            let mut capture = state::ChatCapture::default();
            let mut messages = Vec::new();
            for line in body.split(|byte| *byte == b'\n') {
                if let Some(data) = line.strip_prefix(b"data:") {
                    if data.trim_ascii() != b"[DONE]" {
                        let event = serde_json::from_slice::<Value>(data).unwrap();
                        messages.extend(capture.observe(&event));
                    }
                }
            }
            assert_eq!(messages.len(), 1);
            json!({"choices":[{"message":messages.remove(0)}]})
        } else {
            serde_json::from_slice(&body).unwrap()
        }
    }

    #[tokio::test]
    async fn claude_kimi_tool_images_preserve_issued_ids_private_history_and_native_turn() {
        let selectors = [
            (json!({"name":"another-model"}), true),
            (json!({"name":"kimi-k3","protocol":"claude"}), true),
            (json!({"name":"kimi-k3","from-protocol":"openai"}), true),
            (
                json!({"name":"kimi-k3","headers":{"x-replay-gate":"different"}}),
                true,
            ),
            (
                json!({"name":"kimi-*","protocol":"openai","from-protocol":"claude","headers":{"x-replay-gate":"allow"},"match":[{"not-present":true}]}),
                false,
            ),
        ];
        for (selector, replay) in selectors {
            for parallel in [false, true] {
                for reminder in [false, true] {
                    let config = json!({"payload":{"override":[{"models":[selector],"params":{"model":"kimi-k3"}}]}});
                    let (provider, auth, context, _) =
                        fixture("kimi-k3", "/chat/completions", config);
                    let mut input = json!({"max_tokens":128,"messages":[{"role":"user","content":"Take a screenshot"}]});
                    let mut initial = request("claude", "kimi-k3", &input);
                    initial
                        .headers
                        .insert("x-replay-gate", http::HeaderValue::from_static("allow"));
                    let first = provider
                        .prepare(
                            initial,
                            auth.clone(),
                            context.clone(),
                            CancellationToken::new(),
                        )
                        .await
                        .unwrap();
                    let headers = first.request.headers.clone();
                    let mut calls = vec![
                        json!({"id":"call_screen","type":"function","function":{"name":"screenshot","arguments":"{}"},"extra_content":{"google":{"thought_signature":"private-signature"}}}),
                    ];
                    if parallel {
                        calls.push(json!({"id":"call_text","type":"function","function":{"name":"screenshot","arguments":"{}"}}));
                    }
                    let visible = reply(&provider, first, auth.clone(), context.clone(), json!({"id":"chat-1","model":"kimi-k3","choices":[{"index":0,"message":{"role":"assistant","content":null,"reasoning_opaque":"private-opaque","tool_calls":calls},"finish_reason":"tool_calls"}]})).await;
                    assert!(!visible.to_string().contains("private-"));
                    let messages = input["messages"].as_array_mut().unwrap();
                    messages.push(json!({"role":"assistant","content":visible["content"]}));
                    if reminder {
                        messages.push(json!({"role":"system","content":"background update"}));
                    }
                    let mut results = Vec::new();
                    if parallel {
                        results.push(json!({"type":"tool_result","tool_use_id":"call_text","content":"text"}));
                    }
                    results.push(json!({"type":"tool_result","tool_use_id":"call_screen","content":[{"type":"image","description":"Screen capture","source":{"type":"base64","media_type":"image/png","data":"aGVsbG8="}}]}));
                    messages.push(json!({"role":"user","content":results}));
                    let mut continuation = request("claude", "kimi-k3", &input);
                    continuation
                        .headers
                        .insert("x-replay-gate", http::HeaderValue::from_static("allow"));
                    let prepared = provider
                        .prepare(
                            continuation.clone(),
                            auth.clone(),
                            context.clone(),
                            CancellationToken::new(),
                        )
                        .await
                        .unwrap();
                    for key in ["x-client-session-id", "x-interaction-id", "x-agent-task-id"] {
                        assert_eq!(prepared.request.headers[key], headers[key]);
                    }
                    assert_eq!(prepared.request.headers["x-initiator"], "agent");
                    assert_eq!(prepared.request.headers["copilot-vision-request"], "true");
                    let body: Value = serde_json::from_slice(&prepared.request.body).unwrap();
                    let messages = array(&body["messages"]);
                    assert_eq!(messages[1]["tool_calls"][0]["id"], "screenshot:0");
                    assert!(messages[1]["content"].is_null());
                    assert_eq!(messages[2]["tool_call_id"], "screenshot:0");
                    assert!(messages[2].get("name").is_none());
                    let relay = if parallel {
                        assert_eq!(messages[1]["tool_calls"][1]["id"], "screenshot:1");
                        assert_eq!(messages[3]["tool_call_id"], "screenshot:1");
                        &messages[4]
                    } else {
                        &messages[3]
                    };
                    assert_eq!(
                        relay,
                        &json!({"role":"user","content":[{"type":"text","text":"Screen capture"},{"type":"image_url","image_url":{"url":"data:image/png;base64,aGVsbG8="}}]})
                    );
                    if reminder {
                        assert_eq!(
                            messages.last().unwrap()["content"],
                            "<system-reminder>\nbackground update\n</system-reminder>"
                        );
                    }
                    assert_eq!(messages[1]["reasoning_opaque"] == "private-opaque", replay);
                    assert_eq!(
                        messages[1]["tool_calls"][0]["extra_content"]["google"]["thought_signature"]
                            == "private-signature",
                        replay
                    );

                    let Some(crate::providers::PreparedState::Copilot(state)) = &prepared.state
                    else {
                        panic!("missing state")
                    };
                    assert_eq!(
                        state.input.wire_calls("openai", &body),
                        Some(if parallel {
                            vec!["call_screen".into(), "call_text".into()]
                        } else {
                            vec!["call_screen".into()]
                        })
                    );
                    let mut changed = body.clone();
                    let relay_index = if parallel { 4 } else { 3 };
                    changed["messages"][relay_index]["content"][0]["text"] =
                        json!("substituted user image");
                    let unrelated = provider.turns.resolve(
                        &auth.id,
                        &state.input,
                        &context,
                        &continuation,
                        "openai",
                        &changed,
                    );
                    assert_ne!(unrelated.interaction, state.turn.interaction);
                    changed = body.clone();
                    changed["messages"][2]["tool_call_id"] = json!("call_screen");
                    assert!(state.input.wire_calls("openai", &changed).is_none());

                    for other in ["caller", "session", "account"] {
                        let mut isolated_context = (*context).clone();
                        let mut isolated_auth = (*auth).clone();
                        match other {
                            "caller" => isolated_context.caller_scope = Arc::from("other-caller"),
                            "session" => {
                                isolated_context.session_id = Some(Arc::from("other-session"))
                            }
                            _ => {
                                isolated_auth.id = Arc::from("other-account");
                                provider.install_catalog(&isolated_auth, Catalog::parse(&json!({"data":[{"id":"kimi-k3","supported_endpoints":["/chat/completions"]}]}),1_700_000_000).unwrap());
                            }
                        }
                        let isolated = provider
                            .prepare(
                                continuation.clone(),
                                Arc::new(isolated_auth),
                                Arc::new(isolated_context),
                                CancellationToken::new(),
                            )
                            .await
                            .unwrap();
                        assert_ne!(
                            isolated.request.headers["x-interaction-id"],
                            headers["x-interaction-id"]
                        );
                        assert!(
                            !String::from_utf8_lossy(&isolated.request.body).contains("private-")
                        );
                    }
                    let final_visible = reply(&provider, prepared, auth.clone(), context.clone(), json!({"id":"chat-2","model":"kimi-k3","choices":[{"index":0,"message":{"role":"assistant","content":"OK"},"finish_reason":"stop"}]})).await;
                    input["messages"]
                        .as_array_mut()
                        .unwrap()
                        .push(json!({"role":"assistant","content":final_visible["content"]}));
                    input["messages"].as_array_mut().unwrap().push(json!({"role":"user","content":[{"type":"image","source":{"type":"base64","media_type":"image/png","data":"aGVsbG8="}}]}));
                    let next = provider
                        .prepare(
                            request("claude", "kimi-k3", &input),
                            auth,
                            context,
                            CancellationToken::new(),
                        )
                        .await
                        .unwrap();
                    assert_eq!(next.request.headers["x-initiator"], "user");
                    assert_eq!(
                        next.request.headers["x-client-session-id"],
                        headers["x-client-session-id"]
                    );
                    assert_ne!(
                        next.request.headers["x-interaction-id"],
                        headers["x-interaction-id"]
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn fusion_draft_projection_replays_native_history_across_batches() {
        for (format, source, endpoint, stream) in [
            ("openai", "openai", "/chat/completions", false),
            ("openai", "openai", "/chat/completions", true),
            ("claude", "claude", "/v1/messages", false),
            ("openai-response", "claude", "/responses", false),
        ] {
            let (provider, auth, context, route) = fixture("claude-opus-5", endpoint, json!({}));
            let mut input =
                json!({"max_tokens":128,"messages":[{"role":"user","content":"Read both values"}]});
            let turn = provider.turns.resolve(
                &auth.id,
                &state::parse_input(&input, source),
                &context,
                &request(source, "claude-opus-5", &input),
                format,
                &input,
            );
            let plan = Arc::new(auto::Plan {
                selection: Arc::new(auto::Selection {
                    pattern: "cascade".into(),
                    steps: vec![auto::Step {
                        role: "draft".into(),
                        route: route.clone(),
                        effort: String::new(),
                    }],
                    session_token: "routing-token".into(),
                    expires_at: 2_000_000_000,
                    scores: None,
                    policy: Default::default(),
                    rl: json!({}),
                }),
                phase: 0,
                turn,
                replay: Uuid::from_u128(2),
                owner: auth.id.clone(),
                owner_scope: Uuid::from_u128(3),
                owner_alias_scopes: Vec::new(),
                credential: state::credential_key(&auth),
                first_user: Uuid::nil(),
                last_user: Uuid::nil(),
                recent: Vec::new(),
                remaining: 0,
                window: 0,
                turns_since_anchor: 0,
                anchor: None,
                tools: Arc::default(),
                handoff: String::new(),
                original_trailing: 0,
                draft_messages: 0,
            });
            let mut identities = None;
            for id in ["a", "b"] {
                let mut next = request(source, "claude-opus-5", &input);
                next.stream = stream;
                let prepared = provider
                    .prepare_route(
                        next,
                        auth.clone(),
                        context.clone(),
                        CancellationToken::new(),
                        route.clone(),
                        Some(plan.clone()),
                    )
                    .await
                    .unwrap();
                let headers: Vec<_> =
                    ["x-client-session-id", "x-interaction-id", "x-agent-task-id"]
                        .into_iter()
                        .map(|key| prepared.request.headers[key].clone())
                        .collect();
                if let Some(identities) = &identities {
                    assert_eq!(&headers, identities);
                } else {
                    identities = Some(headers);
                }
                let native = match format {
                    "openai" => {
                        json!({"id":format!("chat-{id}"),"model":"claude-opus-5","choices":[{"index":0,"message":{"role":"assistant","content":format!("draft-{id}"),"reasoning_opaque":format!("opaque-{id}"),"tool_calls":[{"id":id,"type":"function","function":{"name":"lookup","arguments":"{}"},"extra_content":{"google":{"thought_signature":format!("signature-{id}")}}}]},"finish_reason":"tool_calls"}]})
                    }
                    "claude" => {
                        json!({"id":format!("msg-{id}"),"type":"message","role":"assistant","model":"claude-opus-5","content":[{"type":"thinking","thinking":format!("opaque-{id}"),"signature":format!("signature-{id}")},{"type":"text","text":format!("draft-{id}")},{"type":"tool_use","id":id,"name":"lookup","input":{}}],"stop_reason":"tool_use"})
                    }
                    _ => {
                        json!({"id":format!("resp-{id}"),"status":"completed","model":"claude-opus-5","output":[{"id":format!("reasoning-{id}"),"type":"reasoning","encrypted_content":format!("opaque-{id}"),"summary":[]},{"id":format!("message-{id}"),"type":"message","role":"assistant","content":[{"type":"output_text","text":format!("draft-{id}")}]},{"id":format!("fc-{id}"),"type":"function_call","call_id":id,"name":"lookup","arguments":"{}"}]})
                    }
                };
                let visible =
                    reply(&provider, prepared, auth.clone(), context.clone(), native).await;
                let text = visible.to_string();
                for private in ["draft-", "opaque-", "signature-"] {
                    assert!(!text.contains(private), "{format}: {text}");
                }
                let messages = input["messages"].as_array_mut().unwrap();
                if source == "openai" {
                    messages.push(visible["choices"][0]["message"].clone());
                    messages.push(json!({"role":"tool","tool_call_id":id,"content":"done"}));
                } else {
                    messages.push(json!({"role":"assistant","content":visible["content"]}));
                    messages.push(json!({"role":"user","content":[{"type":"tool_result","tool_use_id":id,"content":"done"}]}));
                }
            }
            let prepared = provider
                .prepare_route(
                    request(source, "claude-opus-5", &input),
                    auth,
                    context,
                    CancellationToken::new(),
                    route,
                    Some(plan),
                )
                .await
                .unwrap();
            let wire = String::from_utf8_lossy(&prepared.request.body);
            for id in ["a", "b"] {
                assert!(wire.contains(&format!("draft-{id}")), "{format}: {wire}");
                assert!(wire.contains(&format!("opaque-{id}")), "{format}: {wire}");
                if format != "openai-response" {
                    assert!(
                        wire.contains(&format!("signature-{id}")),
                        "{format}: {wire}"
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn chat_normalization_does_not_require_private_replay_scope() {
        let (provider, auth, mut context, _) = fixture("kimi-k3", "/chat/completions", json!({}));
        Arc::make_mut(&mut context).session_id = None;
        let input = json!({"messages":[{"role":"user","content":"screen"},{"role":"assistant","content":[{"type":"tool_use","id":"call_screen","name":"screenshot","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"call_screen","content":[{"type":"image","source":{"type":"base64","media_type":"image/png","data":"aGVsbG8="}}]}]}]});
        let prepared = provider
            .prepare(
                request("claude", "kimi-k3", &input),
                auth,
                context,
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&prepared.request.body).unwrap();
        assert_eq!(body["messages"][1]["tool_calls"][0]["id"], "screenshot:0");
        assert_eq!(body["messages"][2]["tool_call_id"], "screenshot:0");
        assert_eq!(body["messages"][3]["content"][1]["type"], "image_url");
    }

    #[test]
    fn inline_media_mode_leaves_other_chat_consumers_unchanged() {
        for (source, input) in [
            (
                "claude",
                json!({"messages":[{"role":"assistant","content":[{"type":"tool_use","id":"call_image","name":"screenshot","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"call_image","content":[{"type":"image","source":{"type":"url","url":"https://example.invalid/image.png"}}]}]}]}),
            ),
            (
                "openai-response",
                json!({"input":[{"type":"function_call","call_id":"call_image","name":"screenshot","arguments":"{}"},{"type":"function_call_output","call_id":"call_image","output":{"type":"input_image","image_url":"https://example.invalid/image.png"}}]}),
            ),
        ] {
            let bytes = Bytes::from(input.to_string());
            let ordinary = crate::translate::openai::translate_request_compat(
                source,
                "kimi-k3",
                bytes.clone(),
                false,
                false,
            )
            .unwrap();
            let copilot = crate::translate::openai::translate_request_copilot(
                source, "kimi-k3", bytes, false,
            )
            .unwrap();
            let ordinary: Value = serde_json::from_slice(&ordinary.body).unwrap();
            let copilot: Value = serde_json::from_slice(&copilot.body).unwrap();
            assert!(ordinary["messages"][1]["content"].is_string());
            assert_eq!(ordinary["messages"][2]["role"], "user");
            assert_eq!(copilot["messages"][1]["role"], "tool");
            assert_eq!(copilot["messages"][1]["content"][0]["type"], "image_url");
            assert_eq!(array(&copilot["messages"]).len(), 2);
        }
    }
}
