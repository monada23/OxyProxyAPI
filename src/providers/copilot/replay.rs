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
    ) -> Capture {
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
        if may_write(config, protected) {
            return capture;
        }
        match route.format.as_str() {
            "openai" => {
                relay_tool_media(body);
                unique_ids(
                    body,
                    request.source_format.as_ref() == "claude"
                        && route.info.id.as_ref() == "kimi-k3",
                );
                if let Some(messages) = body["messages"].as_array_mut() {
                    let (prefix, restored) = self.chat_prefix(
                        seed,
                        messages,
                        true,
                        request.source_format.as_ref() == "claude",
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
                if !output.is_array() || output.to_string().len() > 128 << 10 {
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
                                output.clone()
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
fn may_write(config: &Value, fields: &[&str]) -> bool {
    let payload = &config["payload"];
    for kind in [
        "default",
        "default-raw",
        "override",
        "override-raw",
        "filter",
        "replace",
    ] {
        for rule in array(&payload[kind]) {
            let paths: Vec<&str> = if kind == "filter" {
                array(&rule["params"])
                    .iter()
                    .filter_map(Value::as_str)
                    .collect()
            } else if kind == "replace" {
                array(&rule["target"]["paths"])
                    .iter()
                    .filter_map(Value::as_str)
                    .collect()
            } else {
                rule["params"]
                    .as_object()
                    .map(|m| m.keys().map(String::as_str).collect())
                    .unwrap_or_default()
            };
            if paths.iter().any(|path| {
                fields.iter().any(|field| {
                    *path == *field
                        || path.starts_with(&format!("{field}."))
                        || field.starts_with(&format!("{path}."))
                        || *path == "*"
                })
            }) {
                return true;
            }
        }
    }
    false
}
pub fn relay_tool_media(body: &mut Value) {
    let Some(messages) = body["messages"].as_array() else {
        return;
    };
    let mut out = Vec::new();
    let mut relays = Vec::new();
    for msg in messages {
        if msg["role"] != "tool" {
            out.append(&mut relays);
            out.push(msg.clone());
            continue;
        }
        let mut msg = msg.clone();
        if let Some(parts) = msg["content"].as_array() {
            let mut remaining = Vec::new();
            let mut texts = Vec::new();
            let mut nontext = false;
            let mut media = false;
            for part in parts {
                if matches!(text(&part["type"]), "image_url" | "file") {
                    media = true;
                    let mut content = Vec::new();
                    let mut part = part.clone();
                    if part["type"] == "image_url" {
                        content.push(json!({"type":"text","text":if text(&part["description"]).is_empty(){"Here is an image:"}else{text(&part["description"])}}));
                        part.as_object_mut().unwrap().remove("description");
                    }
                    content.push(part);
                    relays.push(json!({"role":"user","content":content}));
                } else {
                    remaining.push(part.clone());
                    if part["type"] == "text" {
                        texts.push(text(&part["text"]).to_owned());
                    } else {
                        nontext = true;
                    }
                }
            }
            if media {
                msg["content"] = if nontext {
                    json!(remaining)
                } else {
                    json!(texts.join("\n"))
                };
            }
        }
        out.push(msg);
    }
    out.append(&mut relays);
    body["messages"] = json!(out);
}
pub fn unique_ids(body: &mut Value, number_by_name: bool) {
    #[derive(Clone)]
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
        }
    }
}
