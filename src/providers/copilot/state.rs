// Scoped bounded turn/replay state; upstream Copilot helpers (MIT).
use super::catalog::{array, text};
use crate::core::{CredentialSnapshot, ExecutionRequest, RequestContext};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    hash::Hash,
    sync::{Arc, Mutex},
};
use uuid::Uuid;

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Turn {
    pub scope: Uuid,
    pub session: Uuid,
    pub interaction: Uuid,
    pub task: Uuid,
    pub history: Uuid,
}
#[derive(Clone, Debug, Default)]
pub struct Input {
    pub initiator: String,
    pub history: Uuid,
    pub calls: Vec<String>,
    pub users: Vec<User>,
    pub previous: String,
}
#[derive(Clone, Debug)]
pub struct User {
    pub text: String,
    pub image: bool,
    pub index: usize,
    pub digest: Uuid,
    pub key: Uuid,
}
pub fn history_path(format: &str) -> &'static str {
    match format {
        "gemini" => "contents",
        "codex" | "openai-response" | "interactions" => "input",
        _ => "messages",
    }
}
pub fn parse_input(source: &Value, format: &str) -> Input {
    let seq = &source[history_path(format)];
    let mut input = Input {
        initiator: "user".into(),
        previous: text(&source["previous_response_id"]).into(),
        ..Default::default()
    };
    if let Some(value) = seq.as_str() {
        input.history = Uuid::new_v5(&Uuid::nil(), value.as_bytes());
        input.users.push(User {
            text: value.into(),
            image: false,
            index: 0,
            key: input.history,
            digest: Uuid::new_v5(&Uuid::nil(), input.history.as_bytes()),
        });
        return input;
    }
    let mut digest = Uuid::nil();
    let mut previous_role = "user";
    for (index, msg) in array(seq).iter().enumerate() {
        let mut role = text(&msg["role"]);
        if matches!(role, "system" | "developer") {
            continue;
        }
        let content = if format == "gemini" {
            &msg["parts"]
        } else {
            &msg["content"]
        };
        if format == "gemini" {
            role = match role {
                "model" | "assistant" => "assistant",
                "user" => "user",
                _ => {
                    if array(content).iter().any(|p| {
                        p.get("functionResponse")
                            .or_else(|| p.get("function_response"))
                            .is_some()
                    }) {
                        "user"
                    } else {
                        previous_role
                    }
                }
            };
            previous_role = role;
        }
        if format == "interactions" {
            role = match text(&msg["type"]) {
                "function_call" | "model_output" => "assistant",
                "function_result" => "tool",
                _ => {
                    if role.is_empty() {
                        "user"
                    } else {
                        role
                    }
                }
            };
        }
        input.initiator = "agent".into();
        if role == "tool" {
            input.calls.push(
                text(
                    &msg[if format == "interactions" {
                        "call_id"
                    } else {
                        "tool_call_id"
                    }],
                )
                .into(),
            );
            continue;
        }
        if matches!(format, "openai-response" | "codex")
            && matches!(
                text(&msg["type"]),
                "function_call_output" | "custom_tool_call_output"
            )
        {
            input.calls.push(text(&msg["call_id"]).into());
            continue;
        }
        if role != "user" {
            input.calls.clear();
            continue;
        }
        let mut result = false;
        let mut user = false;
        let mut content_text = String::new();
        let mut image = false;
        for part in array(content) {
            if part["type"] == "tool_result" {
                result = true;
                input.calls.push(text(&part["tool_use_id"]).into());
            } else if let Some(response) = part
                .get("functionResponse")
                .or_else(|| part.get("function_response"))
            {
                result = true;
                input.calls.push(tool_id(response).into());
            } else if let Some(t) = part.get("text") {
                user |= !text(t).is_empty();
                if part["thought"] != true {
                    content_text.push_str(text(t));
                }
            } else {
                user = true;
                image |= matches!(text(&part["type"]), "image" | "image_url" | "input_image")
                    || ["inlineData", "inline_data", "fileData", "file_data"]
                        .iter()
                        .any(|k| {
                            part[*k]
                                .get("mimeType")
                                .or_else(|| part[*k].get("mime_type"))
                                .and_then(Value::as_str)
                                .is_some_and(|s| s.to_ascii_lowercase().starts_with("image/"))
                        });
            }
        }
        if result && !user {
            continue;
        }
        input.calls.clear();
        input.initiator = "user".into();
        let bytes = if let Some(s) = content.as_str() {
            content_text.push_str(s);
            s.as_bytes().to_vec()
        } else if array(content).len() == 1 && content[0]["text"].is_string() {
            text(&content[0]["text"]).as_bytes().to_vec()
        } else if content.is_null() {
            serde_json::to_vec(msg).unwrap()
        } else {
            serde_json::to_vec(content).unwrap()
        };
        input.history = Uuid::new_v5(&input.history, &bytes);
        let key = Uuid::new_v5(&Uuid::nil(), &bytes);
        digest = Uuid::new_v5(&digest, key.as_bytes());
        input.users.push(User {
            text: content_text,
            image,
            index,
            key,
            digest,
        });
    }
    input
}
pub fn tool_id(node: &Value) -> &str {
    ["id", "call_id", "callId"]
        .into_iter()
        .filter_map(|k| node[k].as_str())
        .map(str::trim)
        .find(|s| !s.is_empty())
        .unwrap_or_default()
}
pub struct Cache<K, V> {
    capacity: usize,
    items: HashMap<K, V>,
    order: VecDeque<K>,
}
impl<K: Eq + Hash + Clone, V> Cache<K, V> {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            items: HashMap::new(),
            order: VecDeque::new(),
        }
    }
    pub fn get(&mut self, key: &K) -> Option<&V> {
        if !self.items.contains_key(key) {
            return None;
        }
        self.order.retain(|k| k != key);
        self.order.push_back(key.clone());
        self.items.get(key)
    }
    pub fn insert(&mut self, key: K, value: V) {
        self.order.retain(|k| k != &key);
        self.order.push_back(key.clone());
        self.items.insert(key, value);
        while self.items.len() > self.capacity {
            if let Some(key) = self.order.pop_front() {
                self.items.remove(&key);
            }
        }
    }
}
#[derive(Clone)]
struct Link {
    turn: Turn,
    ambiguous: bool,
}
#[derive(Clone, Debug, PartialEq)]
struct ChatEntry {
    reasoning: [String; 3],
    signatures: Vec<String>,
    arguments: Vec<String>,
    ambiguous: bool,
    arguments_ambiguous: bool,
    draft_text: String,
}
pub struct Turns {
    links: Mutex<Cache<Uuid, Link>>,
    chat: Mutex<Cache<Uuid, ChatEntry>>,
    pub messages: Mutex<Cache<Uuid, Replay>>,
    pub responses: Mutex<Cache<Uuid, Replay>>,
}
#[derive(Clone, Debug, PartialEq)]
pub struct Replay {
    pub value: Value,
    pub wire_key: Uuid,
    pub ambiguous: bool,
}
impl Default for Turns {
    fn default() -> Self {
        Self {
            links: Mutex::new(Cache::new(4096)),
            chat: Mutex::new(Cache::new(512)),
            messages: Mutex::new(Cache::new(512)),
            responses: Mutex::new(Cache::new(512)),
        }
    }
}
pub fn scope(auth: &str, context: &RequestContext, request: &ExecutionRequest) -> (Uuid, bool) {
    let caller = request
        .metadata
        .get("caller_scope")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .unwrap_or_else(|| context.key_id.map(|id| id.to_string()).unwrap_or_default());
    let session = context.session_id.as_deref().unwrap_or_default();
    let scope = Uuid::new_v5(
        &Uuid::NAMESPACE_URL,
        format!("{auth}\0{caller}\0{session}").as_bytes(),
    );
    if !session.is_empty() {
        return (scope, true);
    }
    if let Some(derived) = request
        .metadata
        .get("derived_session_id")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        return (Uuid::new_v5(&scope, derived.as_bytes()), true);
    }
    (scope, false)
}
pub fn credential_key(auth: &CredentialSnapshot) -> String {
    use sha2::{Digest, Sha256};
    format!(
        "{}\0{}\0{}\0{}\0{:x}",
        auth.id,
        auth.registration_epoch,
        auth.credential_version,
        auth.metadata
            .get("base_url")
            .and_then(Value::as_str)
            .unwrap_or_default(),
        Sha256::digest(
            auth.metadata
                .get("access_token")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .as_bytes()
        )
    )
}
impl Turns {
    pub fn resolve(
        &self,
        auth: &str,
        input: &Input,
        context: &RequestContext,
        request: &ExecutionRequest,
        format: &str,
        body: &Value,
    ) -> Turn {
        let (scope, stable) = scope(auth, context, request);
        if input.initiator == "agent" {
            let ids = wire_calls(format, body);
            let mut want = input.calls.clone();
            want.sort();
            if let Some(ids) = ids.filter(|ids| want.is_empty() || *ids == want) {
                if let Some(turn) = self.parent(
                    scope,
                    input.history,
                    &ids,
                    text(&body["previous_response_id"]),
                ) {
                    return turn;
                }
            }
        }
        Turn {
            scope,
            session: if stable { scope } else { Uuid::new_v4() },
            interaction: Uuid::new_v4(),
            task: Uuid::new_v4(),
            history: input.history,
        }
    }
    pub fn parent(
        &self,
        scope: Uuid,
        history: Uuid,
        ids: &[String],
        previous: &str,
    ) -> Option<Turn> {
        let mut links = self.links.lock().unwrap_or_else(|e| e.into_inner());
        let mut parent = None;
        let mut explicit = false;
        if !previous.is_empty() {
            if let Some(link) = links
                .get(&Uuid::new_v5(
                    &scope,
                    format!("response:{previous}").as_bytes(),
                ))
                .cloned()
            {
                if link.ambiguous {
                    return None;
                }
                parent = Some(link.turn);
                explicit = true;
            }
        }
        for id in ids {
            let key = Uuid::new_v5(&scope, format!("call:{id}").as_bytes());
            let link = if history != Uuid::nil() {
                links.get(&Uuid::new_v5(&key, history.as_bytes())).cloned()
            } else {
                None
            }
            .or_else(|| links.get(&key).cloned());
            let Some(link) = link else {
                if explicit {
                    continue;
                }
                return None;
            };
            if link.ambiguous || parent.as_ref().is_some_and(|p| p != &link.turn) {
                return None;
            }
            parent = Some(link.turn);
        }
        parent
    }
    pub fn observe(&self, turn: &Turn, format: &str, root: &Value) {
        let mut ids = Vec::new();
        match format {
            "openai" => {
                for choice in array(&root["choices"]) {
                    let msg = choice.get("delta").unwrap_or(&choice["message"]);
                    for call in array(&msg["tool_calls"]) {
                        ids.push(("call:", text(&call["id"])));
                    }
                }
            }
            "claude" => {
                if root["content_block"]["type"] == "tool_use" {
                    ids.push(("call:", text(&root["content_block"]["id"])));
                }
                for block in array(&root["content"]) {
                    if block["type"] == "tool_use" {
                        ids.push(("call:", text(&block["id"])));
                    }
                }
            }
            "openai-response" => {
                let typ = text(&root["type"]);
                if matches!(
                    typ,
                    "response.output_item.added" | "response.output_item.done"
                ) {
                    ids.push(("call:", text(&root["item"]["call_id"])));
                    ids.push(("item:", text(&root["item"]["id"])));
                } else if matches!(typ, "" | "response.completed" | "response.incomplete") {
                    let root = if typ.is_empty() {
                        root
                    } else {
                        &root["response"]
                    };
                    ids.push(("response:", text(&root["id"])));
                    for item in array(&root["output"]) {
                        ids.push(("call:", text(&item["call_id"])));
                        ids.push(("item:", text(&item["id"])));
                    }
                }
            }
            _ => {}
        }
        let mut links = self.links.lock().unwrap_or_else(|e| e.into_inner());
        for (kind, id) in ids {
            if id.is_empty() {
                continue;
            }
            let key = Uuid::new_v5(&turn.scope, format!("{kind}{id}").as_bytes());
            let keys = if kind == "call:" && turn.history != Uuid::nil() {
                vec![key, Uuid::new_v5(&key, turn.history.as_bytes())]
            } else {
                vec![key]
            };
            for key in keys {
                let mut link = links.get(&key).cloned().unwrap_or_else(|| Link {
                    turn: turn.clone(),
                    ambiguous: false,
                });
                link.ambiguous |= link.turn != *turn;
                links.insert(key, link);
            }
        }
    }
    pub fn chat_prefix(
        &self,
        seed: Uuid,
        messages: &mut [Value],
        restore: bool,
        from_claude: bool,
    ) -> (Uuid, bool) {
        if seed == Uuid::nil() {
            return (seed, false);
        }
        let mut prefix = seed;
        let mut restored = false;
        for msg in messages {
            let role = text(&msg["role"]).to_owned();
            let content = &msg["content"];
            let value = if let Some(s) = content.as_str() {
                s.to_owned()
            } else if content.is_null() {
                String::new()
            } else if array(content).len() == 1 && content[0]["type"] == "text" {
                text(&content[0]["text"]).to_owned()
            } else {
                serde_json::to_string(content).unwrap()
            };
            let role_prefix = Uuid::new_v5(&prefix, role.as_bytes());
            prefix = Uuid::new_v5(&role_prefix, value.as_bytes());
            let calls = array(&msg["tool_calls"]);
            if role == "assistant" && (!calls.is_empty() || !value.is_empty()) {
                for call in calls {
                    prefix = call_digest(
                        prefix,
                        text(&call["id"]),
                        text(&call["function"]["name"]),
                        text(&call["function"]["arguments"]),
                    );
                    if prefix == Uuid::nil() {
                        return (prefix, restored);
                    }
                }
                if restore {
                    let entry = self
                        .chat
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .get(&prefix)
                        .cloned();
                    if let Some(entry) = entry.filter(|e| {
                        !e.ambiguous && e.signatures.len() == array(&msg["tool_calls"]).len()
                    }) {
                        if !entry.draft_text.is_empty() {
                            msg["content"] = json!(entry.draft_text);
                        }
                        if !entry.reasoning[0].is_empty()
                            && msg["reasoning_content"] == entry.reasoning[0]
                        {
                            msg.as_object_mut().unwrap().remove("reasoning_content");
                        }
                        for (i, key) in ["reasoning_text", "reasoning_content", "reasoning_opaque"]
                            .iter()
                            .enumerate()
                        {
                            if !entry.reasoning[i].is_empty() && msg.get(*key).is_none() {
                                msg[*key] = json!(entry.reasoning[i]);
                            }
                        }
                        if let Some(calls) = msg["tool_calls"].as_array_mut() {
                            for (i, call) in calls.iter_mut().enumerate() {
                                if from_claude && !entry.arguments_ambiguous {
                                    call["function"]["arguments"] = json!(entry.arguments[i]);
                                }
                                if !entry.signatures[i].is_empty()
                                    && call
                                        .pointer("/extra_content/google/thought_signature")
                                        .is_none()
                                {
                                    if !call["extra_content"].is_object() {
                                        call["extra_content"] = json!({});
                                    }
                                    if !call["extra_content"]["google"].is_object() {
                                        call["extra_content"]["google"] = json!({});
                                    }
                                    call["extra_content"]["google"]["thought_signature"] =
                                        json!(entry.signatures[i]);
                                }
                            }
                        }
                        if !entry.draft_text.is_empty() {
                            prefix = Uuid::new_v5(&role_prefix, entry.draft_text.as_bytes());
                            for call in array(&msg["tool_calls"]) {
                                prefix = call_digest(
                                    prefix,
                                    text(&call["id"]),
                                    text(&call["function"]["name"]),
                                    text(&call["function"]["arguments"]),
                                );
                            }
                        }
                        restored = true;
                    }
                }
            }
            if role == "tool" {
                prefix = Uuid::new_v5(&prefix, text(&msg["tool_call_id"]).as_bytes());
            }
        }
        (prefix, restored)
    }
    pub fn remember_chat(&self, prefix: Uuid, message: &Value, draft: bool) {
        let content = &message["content"];
        if !content.is_string() && !content.is_null() {
            return;
        }
        let calls = array(&message["tool_calls"]);
        if calls.is_empty() && text(content).is_empty() {
            return;
        }
        let mut entry = ChatEntry {
            reasoning: [
                text(&message["reasoning_text"]).into(),
                text(&message["reasoning_content"]).into(),
                text(&message["reasoning_opaque"]).into(),
            ],
            signatures: Vec::new(),
            arguments: Vec::new(),
            ambiguous: false,
            arguments_ambiguous: false,
            draft_text: if draft {
                text(content).into()
            } else {
                String::new()
            },
        };
        if serde_json::to_vec(message).unwrap().len() > 128 << 10 {
            return;
        }
        let mut key = Uuid::new_v5(&prefix, b"assistant");
        key = Uuid::new_v5(&key, if draft { b"" } else { text(content).as_bytes() });
        let mut seen = std::collections::HashSet::new();
        for call in calls {
            let id = text(&call["id"]);
            if !seen.insert(id) {
                return;
            }
            let args = text(&call["function"]["arguments"]);
            key = call_digest(key, id, text(&call["function"]["name"]), args);
            if key == Uuid::nil() {
                return;
            }
            entry
                .signatures
                .push(text(&call["extra_content"]["google"]["thought_signature"]).into());
            entry.arguments.push(args.into());
        }
        let mut cache = self.chat.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(old) = cache.get(&key).cloned() {
            entry.ambiguous = old.ambiguous
                || old.reasoning != entry.reasoning
                || old.signatures != entry.signatures
                || old.draft_text != entry.draft_text;
            entry.arguments_ambiguous = old.arguments_ambiguous || old.arguments != entry.arguments;
        }
        cache.insert(key, entry);
    }
}
pub fn replay_seed(
    auth: &str,
    context: &RequestContext,
    request: &ExecutionRequest,
    model: &str,
) -> Uuid {
    let (scope, stable) = scope(auth, context, request);
    if stable && !auth.is_empty() && !model.is_empty() {
        Uuid::new_v5(&scope, model.as_bytes())
    } else {
        Uuid::nil()
    }
}
pub fn json_digest(seed: Uuid, value: &Value) -> Uuid {
    fn canonical(value: &Value) -> Value {
        match value {
            Value::Object(o) => Value::Object(
                o.iter()
                    .map(|(k, v)| (k.clone(), canonical(v)))
                    .collect::<BTreeMap<_, _>>()
                    .into_iter()
                    .collect(),
            ),
            Value::Array(a) => Value::Array(a.iter().map(canonical).collect()),
            _ => value.clone(),
        }
    }
    Uuid::new_v5(&seed, &serde_json::to_vec(&canonical(value)).unwrap())
}
pub fn call_digest(mut seed: Uuid, id: &str, name: &str, args: &str) -> Uuid {
    if id.is_empty() || name.is_empty() {
        return Uuid::nil();
    }
    let Ok(args) = serde_json::from_str::<Value>(args) else {
        return Uuid::nil();
    };
    seed = Uuid::new_v5(&seed, id.as_bytes());
    seed = Uuid::new_v5(&seed, name.as_bytes());
    json_digest(seed, &args)
}
fn wire_calls(format: &str, body: &Value) -> Option<Vec<String>> {
    let mut ids = Vec::new();
    for msg in array(
        &body[if format == "openai-response" {
            "input"
        } else {
            "messages"
        }],
    )
    .iter()
    .rev()
    {
        match format {
            "openai" => {
                if msg["role"] != "tool" {
                    break;
                }
                ids.push(text(&msg["tool_call_id"]).to_owned());
            }
            "claude" => {
                if msg["role"] != "user"
                    || array(&msg["content"]).is_empty()
                    || !array(&msg["content"])
                        .iter()
                        .all(|p| p["type"] == "tool_result")
                {
                    break;
                }
                for part in array(&msg["content"]) {
                    ids.push(text(&part["tool_use_id"]).to_owned());
                }
            }
            "openai-response" => {
                if !matches!(
                    text(&msg["type"]),
                    "function_call_output" | "custom_tool_call_output"
                ) {
                    break;
                }
                ids.push(text(&msg["call_id"]).to_owned());
            }
            _ => break,
        }
    }
    ids.sort();
    if ids.iter().any(String::is_empty) || ids.windows(2).any(|p| p[0] == p[1]) {
        None
    } else {
        Some(ids)
    }
}
#[derive(Default)]
pub struct ChatCapture {
    pub choices: BTreeMap<usize, Value>,
    pub invalid: bool,
    pub bytes: usize,
}
impl ChatCapture {
    pub fn observe(&mut self, event: &Value) -> Vec<Value> {
        if self.invalid {
            return Vec::new();
        }
        let mut done = Vec::new();
        for choice in array(&event["choices"]) {
            let index = choice["index"].as_u64().unwrap_or(0) as usize;
            if index >= 16 {
                continue;
            }
            if let Some(message) = choice.get("message") {
                done.push(message.clone());
                continue;
            }
            let delta = &choice["delta"];
            let message = self
                .choices
                .entry(index)
                .or_insert_with(|| json!({"role":"assistant","content":""}));
            for field in [
                "content",
                "reasoning_text",
                "reasoning_content",
                "reasoning_opaque",
            ] {
                if let Some(s) = delta[field].as_str() {
                    self.bytes += s.len();
                    let value = format!("{}{s}", text(&message[field]));
                    message[field] = json!(value);
                }
            }
            for call in array(&delta["tool_calls"]) {
                let Some(index) = call["index"].as_u64().filter(|i| *i < 128) else {
                    self.invalid = true;
                    return Vec::new();
                };
                if !message["tool_calls"].is_array() {
                    message["tool_calls"] = json!([]);
                }
                let calls = message["tool_calls"].as_array_mut().unwrap();
                while calls.len() <= index as usize {
                    calls.push(json!({"type":"function","id":"","function":{"name":"","arguments":""},"extra_content":{"google":{"thought_signature":""}}}));
                }
                let target = &mut calls[index as usize];
                for path in [
                    "/id",
                    "/function/name",
                    "/function/arguments",
                    "/extra_content/google/thought_signature",
                ] {
                    if let Some(s) = call.pointer(path).and_then(Value::as_str) {
                        self.bytes += s.len();
                        let value = format!(
                            "{}{s}",
                            target
                                .pointer(path)
                                .and_then(Value::as_str)
                                .unwrap_or_default()
                        );
                        *target.pointer_mut(path).unwrap() = json!(value);
                    }
                }
            }
            if self.bytes > 128 << 10 {
                self.invalid = true;
                return Vec::new();
            }
            if !text(&choice["finish_reason"]).is_empty() {
                done.push(self.choices.remove(&index).unwrap());
            }
        }
        done
    }
}
