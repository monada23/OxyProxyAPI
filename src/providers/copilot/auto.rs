// Account-owned Auto/Fusion selection and continuation history (upstream MIT).
use super::state::{Cache, Input, Turn, User, history_path};
use super::*;
use serde::{Deserialize, Serialize};
use uuid::Uuid;
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Step {
    pub role: String,
    pub route: Route,
    pub effort: String,
}
#[derive(Clone, Debug)]
pub struct Selection {
    pub pattern: String,
    pub steps: Vec<Step>,
    pub session_token: String,
    pub expires_at: i64,
    pub scores: Option<[f64; 4]>,
    pub policy: Policy,
    pub rl: Value,
}
#[derive(Clone, Debug)]
pub struct Policy {
    pub enabled: bool,
    pub anchor_skip: i64,
    pub initial_skip: i64,
    pub max_skip: i64,
    pub backoff: f64,
    pub threshold: f64,
    pub sigma: [f64; 4],
    pub context_window: usize,
}
impl Default for Policy {
    fn default() -> Self {
        Self {
            enabled: true,
            anchor_skip: 0,
            initial_skip: 2,
            max_skip: 32,
            backoff: 2.,
            threshold: 2.,
            sigma: [0.104, 0.141, 0.153, 0.148],
            context_window: 5,
        }
    }
}
impl Policy {
    fn parse(v: &Value) -> Self {
        let mut p = Self::default();
        if v.is_null() {
            return p;
        }
        p.enabled = v["enabled"].as_bool().unwrap_or(p.enabled);
        p.anchor_skip = v["anchor_skip"].as_i64().unwrap_or(p.anchor_skip).max(0);
        p.initial_skip = v["initial_skip"]
            .as_i64()
            .filter(|v| *v >= 0)
            .unwrap_or(p.initial_skip);
        p.max_skip = v["max_skip"]
            .as_i64()
            .filter(|v| *v >= 0)
            .unwrap_or(p.max_skip)
            .max(p.initial_skip);
        p.backoff = v["backoff_coefficient"]
            .as_f64()
            .filter(|v| *v >= 1.)
            .unwrap_or(p.backoff);
        p.threshold = v["escalate_threshold"]
            .as_f64()
            .filter(|v| *v > 0.)
            .unwrap_or(p.threshold);
        p.context_window = v["context_window"]
            .as_u64()
            .map(|v| v as usize)
            .unwrap_or(p.context_window);
        for (i, key) in ["reasoning", "code_gen", "debugging", "tool_use"]
            .iter()
            .enumerate()
        {
            p.sigma[i] = v["sigma"][*key]
                .as_f64()
                .filter(|v| *v > 0.)
                .unwrap_or(p.sigma[i]);
        }
        p
    }
}
#[derive(Debug, Default)]
pub struct Tools {
    pub delivered: HashMap<String, Value>,
    pub continued: bool,
    pub replies: HashMap<Uuid, Arc<tokio::sync::Mutex<Option<CachedReply>>>>,
    pub completed: std::collections::HashSet<Uuid>,
}
#[derive(Clone, Debug)]
pub struct CachedReply {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Bytes,
    pub incomplete: bool,
}
#[derive(Clone, Debug)]
pub struct Plan {
    pub selection: Arc<Selection>,
    pub phase: usize,
    pub turn: Turn,
    pub replay: Uuid,
    pub owner: Arc<str>,
    pub owner_scope: Uuid,
    pub owner_alias_scopes: Vec<Uuid>,
    pub credential: String,
    pub first_user: Uuid,
    pub last_user: Uuid,
    pub recent: Vec<User>,
    pub remaining: i64,
    pub window: i64,
    pub turns_since_anchor: i64,
    pub anchor: Option<[f64; 4]>,
    pub tools: Arc<Mutex<Tools>>,
    pub handoff: String,
    pub original_trailing: usize,
    pub draft_messages: usize,
}
impl Plan {
    pub fn step(&self) -> &Step {
        &self.selection.steps[self.phase]
    }
    pub fn next(&self, phase: usize, handoff: String, draft_messages: usize) -> Arc<Self> {
        let mut next = self.clone();
        next.phase = phase;
        next.handoff = handoff;
        next.draft_messages = draft_messages;
        next.turn.interaction = Uuid::new_v4();
        next.turn.task = Uuid::new_v4();
        next.replay = Uuid::new_v4();
        Arc::new(next)
    }
}
#[derive(Clone)]
struct SavedResponse {
    plan: Arc<Plan>,
    items: Vec<Value>,
    generation: Uuid,
    ambiguous: bool,
}
struct Session {
    active: Option<Arc<Plan>>,
}
#[derive(Clone)]
struct Preview {
    plan: Arc<Plan>,
    key: Uuid,
    fingerprint: Uuid,
    parent: Uuid,
}
pub struct Router {
    sessions: Mutex<Cache<Uuid, Arc<tokio::sync::Mutex<Session>>>>,
    requests: Mutex<Cache<Uuid, Arc<Plan>>>,
    request_ids: Mutex<Cache<Uuid, Preview>>,
    plans: Mutex<Cache<Uuid, Arc<Plan>>>,
    turns: Arc<state::Turns>,
    responses: Mutex<Cache<Uuid, Arc<SavedResponse>>>,
    items: Mutex<Cache<Uuid, (Uuid, Uuid, usize)>>,
    finished: Mutex<(
        std::collections::VecDeque<(
            std::sync::Weak<tokio::sync::Mutex<Option<CachedReply>>>,
            usize,
        )>,
        usize,
    )>,
}
impl Router {
    pub fn new(turns: Arc<state::Turns>) -> Self {
        Self {
            sessions: Mutex::new(Cache::new(512)),
            requests: Mutex::new(Cache::new(4096)),
            request_ids: Mutex::new(Cache::new(4096)),
            plans: Mutex::new(Cache::new(4096)),
            turns,
            responses: Mutex::new(Cache::new(512)),
            items: Mutex::new(Cache::new(4096)),
            finished: Mutex::new((std::collections::VecDeque::new(), 0)),
        }
    }
}
impl Router {
    pub async fn prune_replies(
        &self,
        gate: Arc<tokio::sync::Mutex<Option<CachedReply>>>,
        size: usize,
    ) {
        let evicted = {
            let mut finished = self.finished.lock().unwrap_or_else(|e| e.into_inner());
            finished.0.push_back((Arc::downgrade(&gate), size));
            finished.1 += size;
            let mut evicted = Vec::new();
            while finished.0.len() > 128 || finished.1 > 64 << 20 {
                let (gate, size) = finished.0.pop_front().unwrap();
                finished.1 -= size;
                evicted.push(gate);
            }
            evicted
        };
        for gate in evicted {
            if let Some(gate) = gate.upgrade() {
                *gate.lock().await = None;
            }
        }
    }
    pub fn request_plan(&self, id: Uuid) -> Option<Arc<Plan>> {
        self.request_ids
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&id)
            .map(|preview| preview.plan.clone())
    }
    fn cache_plan(&self, id: Uuid, preview: Preview, commit: bool) {
        if commit {
            self.requests
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(preview.key, preview.plan.clone());
            self.plans
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(preview.plan.turn.interaction, preview.plan.clone());
        }
        self.request_ids
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id, preview);
    }
    fn response(&self, scope: Uuid, id: &str) -> Option<Arc<SavedResponse>> {
        self.responses
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&Uuid::new_v5(
                &scope,
                format!("auto-history:{id}").as_bytes(),
            ))
            .filter(|r| !r.ambiguous)
            .cloned()
    }
    fn resolve_items(
        &self,
        scope: Uuid,
        replay: Uuid,
        body: &mut Value,
    ) -> Result<Option<Arc<Plan>>, ExecutionError> {
        if body.get("conversation").is_some_and(|v| !v.is_null()) {
            return Err(history_error());
        }
        let Some(items) = body["input"].as_array() else {
            return Ok(None);
        };
        if !items.iter().any(|item| item["type"] == "item_reference") {
            return Ok(None);
        }
        let mut rebuilt = Vec::with_capacity(items.len());
        let mut latest = None;
        let mut restored = 0;
        for item in items {
            if item["type"] != "item_reference" {
                rebuilt.push(item.clone());
                continue;
            }
            let id = text(&item["id"]);
            if id.is_empty() {
                return Err(history_error());
            }
            let key = Uuid::new_v5(&scope, format!("auto-history:{id}").as_bytes());
            let (response, generation, index) = self
                .items
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&key)
                .copied()
                .ok_or_else(history_error)?;
            let saved = self
                .responses
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&response)
                .filter(|r| !r.ambiguous && r.generation == generation)
                .cloned()
                .ok_or_else(history_error)?;
            let mut item = saved
                .items
                .get(index)
                .filter(|item| item["id"] == id)
                .cloned()
                .ok_or_else(history_error)?;
            restored += item.to_string().len();
            if restored > 128 << 10 {
                return Err(history_error());
            }
            latest = Some(saved.plan.clone());
            if replay != Uuid::nil() && saved.plan.replay != replay {
                if item["type"] == "reasoning" {
                    continue;
                }
                item.as_object_mut().ok_or_else(history_error)?.remove("id");
            }
            rebuilt.push(item);
        }
        if latest.is_some() {
            body["input"] = json!(rebuilt);
        }
        Ok(latest)
    }
    pub fn prepare_history(
        &self,
        plan: &Plan,
        body: &mut Value,
        format: &str,
    ) -> Result<(), ExecutionError> {
        let responses = matches!(format, "openai-response" | "codex");
        if responses {
            self.resolve_items(plan.turn.scope, plan.replay, body)?;
        }
        let path = history_path(format);
        let input = state::parse_input(body, format);
        let mut items = if let Some(s) = body[path].as_str() {
            vec![json!({"type":"message","role":"user","content":s})]
        } else {
            array(&body[path]).to_vec()
        };
        let mut before = input
            .users
            .iter()
            .find(|u| u.digest == plan.first_user)
            .map(|u| u.index)
            .unwrap_or(items.len());
        let previous = text(&body["previous_response_id"]);
        if responses && !previous.is_empty() {
            let parent = self
                .response(plan.turn.scope, previous)
                .ok_or_else(history_error)?;
            before = if parent.plan.replay != plan.replay {
                parent.items.len() + input.users.last().map(|u| u.index).unwrap_or(0)
            } else {
                0
            };
            let mut prefix = parent.items.clone();
            prefix.append(&mut items);
            items = prefix;
            body.as_object_mut().unwrap().remove("previous_response_id");
        }
        for item in items.iter_mut().take(before) {
            if responses {
                match text(&item["type"]) {
                    "reasoning" => {
                        *item = Value::Null;
                        continue;
                    }
                    "compaction" | "item_reference" => return Err(history_error()),
                    _ => {}
                }
                if let Some(map) = item.as_object_mut() {
                    map.remove("id");
                }
            } else if format == "gemini" {
                if let Some(parts) = item["parts"].as_array_mut() {
                    let had_parts = !parts.is_empty();
                    parts.retain_mut(|part| {
                        if part["thought"] == true {
                            return false;
                        }
                        if plan.step().route.endpoint != catalog::CHAT {
                            if let Some(map) = part.as_object_mut() {
                                map.remove("thoughtSignature");
                                map.remove("thought_signature");
                                for key in ["functionCall", "function_call"] {
                                    if let Some(call) =
                                        map.get_mut(key).and_then(Value::as_object_mut)
                                    {
                                        call.remove("thoughtSignature");
                                        call.remove("thought_signature");
                                    }
                                }
                            }
                        }
                        true
                    });
                    if had_parts && parts.is_empty() {
                        *item = Value::Null;
                    }
                }
            } else if item["role"] == "assistant" {
                let map = item.as_object_mut().unwrap();
                for key in [
                    "reasoning_text",
                    "reasoning_content",
                    "reasoning_opaque",
                    "reasoning_signature",
                    "signature",
                    "encrypted_content",
                ] {
                    map.remove(key);
                }
                if plan.step().route.endpoint != catalog::CHAT {
                    if let Some(calls) = map.get_mut("tool_calls").and_then(Value::as_array_mut) {
                        for call in calls {
                            if let Some(google) = call
                                .pointer_mut("/extra_content/google")
                                .and_then(Value::as_object_mut)
                            {
                                google.remove("thought_signature");
                            }
                        }
                    }
                }
                if let Some(content) = map.get_mut("content").and_then(Value::as_array_mut) {
                    content.retain(|part| {
                        !matches!(text(&part["type"]), "thinking" | "redacted_thinking")
                    });
                    if format == "claude" && content.is_empty() {
                        *item = Value::Null;
                    }
                }
            }
        }
        items.retain(|item| !item.is_null());
        body[path] = json!(items);
        Ok(())
    }
    pub fn observe_response(
        &self,
        plan: &Arc<Plan>,
        input: &Value,
        response: &Value,
        output: &Value,
    ) {
        let id = text(&response["id"]);
        if id.is_empty() || !output.is_array() {
            return;
        }
        let mut items = if let Some(s) = input.as_str() {
            vec![json!({"type":"message","role":"user","content":s})]
        } else {
            array(input).to_vec()
        };
        items.extend_from_slice(array(output));
        if serde_json::to_vec(&items).unwrap().len() > 128 << 10 {
            return;
        }
        let key = Uuid::new_v5(&plan.turn.scope, format!("auto-history:{id}").as_bytes());
        let mut cache = self.responses.lock().unwrap_or_else(|e| e.into_inner());
        let (generation, ambiguous) = cache
            .get(&key)
            .map(|r| {
                (
                    r.generation,
                    r.ambiguous
                        || r.items != items
                        || r.plan.turn.interaction != plan.turn.interaction,
                )
            })
            .unwrap_or_else(|| (Uuid::new_v4(), false));
        let offset = items.len() - array(output).len();
        cache.insert(
            key,
            Arc::new(SavedResponse {
                plan: plan.clone(),
                items,
                generation,
                ambiguous,
            }),
        );
        drop(cache);
        let mut index = self.items.lock().unwrap_or_else(|e| e.into_inner());
        for (i, item) in array(output).iter().enumerate() {
            let i = offset + i;
            let id = text(&item["id"]);
            if !id.is_empty() {
                let item_key =
                    Uuid::new_v5(&plan.turn.scope, format!("auto-history:{id}").as_bytes());
                if index
                    .get(&item_key)
                    .is_some_and(|v| *v != (key, generation, i))
                {
                    index.insert(item_key, (Uuid::nil(), Uuid::nil(), 0));
                } else {
                    index.insert(item_key, (key, generation, i));
                }
            }
        }
    }
    pub fn observe_delivery(&self, plan: &Arc<Plan>, format: &str, event: &Value) {
        let format = if format == "codex" {
            "openai-response"
        } else {
            format
        };
        self.turns.observe(&plan.turn, format, event);
        let mut owner_turn = plan.turn.clone();
        owner_turn.scope = plan.owner_scope;
        self.turns.observe(&owner_turn, format, event);
        for scope in &plan.owner_alias_scopes {
            owner_turn.scope = *scope;
            self.turns.observe(&owner_turn, format, event);
        }
        self.plans
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(plan.turn.interaction, plan.clone());
        let mut ids = Vec::new();
        match format {
            "openai" => {
                for choice in array(&event["choices"]) {
                    let message = choice.get("delta").unwrap_or(&choice["message"]);
                    for call in array(&message["tool_calls"]) {
                        ids.push((text(&call["id"]), call.clone()));
                    }
                }
            }
            "claude" => {
                if event["content_block"]["type"] == "tool_use" {
                    ids.push((
                        text(&event["content_block"]["id"]),
                        event["content_block"].clone(),
                    ));
                }
                for block in array(&event["content"]) {
                    if block["type"] == "tool_use" {
                        ids.push((text(&block["id"]), block.clone()));
                    }
                }
            }
            "openai-response" | "codex" => {
                for item in array(event.get("output").unwrap_or(&event["response"]["output"])) {
                    if matches!(text(&item["type"]), "function_call" | "custom_tool_call") {
                        ids.push((text(&item["call_id"]), item.clone()));
                    }
                }
                if matches!(
                    text(&event["item"]["type"]),
                    "function_call" | "custom_tool_call"
                ) {
                    ids.push((text(&event["item"]["call_id"]), event["item"].clone()));
                }
            }
            _ => {}
        }
        let mut tools = plan.tools.lock().unwrap_or_else(|e| e.into_inner());
        for (id, value) in ids {
            if id.is_empty() {
                continue;
            }
            tools.delivered.entry(id.into()).or_insert(value);
        }
    }
    fn parent_plan(&self, scope: Uuid, input: &Input) -> Option<Arc<Plan>> {
        if input.calls.iter().any(String::is_empty) {
            return None;
        }
        let turn = self
            .turns
            .parent(scope, input.history, &input.calls, &input.previous)?;
        self.plans
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&turn.interaction)
            .cloned()
    }
    pub fn continuation_owner(
        &self,
        request: &ExecutionRequest,
        context: &RequestContext,
    ) -> Arc<str> {
        let model = request.model.trim().to_lowercase();
        let base = crate::translate::common::thinking::parse_suffix(&model).model;
        let tier = catalog::tier(base);
        let keys = if tier.is_empty() {
            let mut keys = vec![format!("alias:{base}")];
            if base != model {
                keys.push(format!("alias:{model}"));
            }
            keys
        } else {
            vec![tier.to_owned()]
        };
        let Ok(mut body) = serde_json::from_slice::<Value>(&request.payload) else {
            return Arc::from("");
        };
        if request.source_format.as_ref() == "gemini" {
            let Ok(normalized) = normalize_gemini(body) else {
                return Arc::from("");
            };
            body = normalized;
        }
        let input = state::parse_input(&body, &request.source_format);
        for key in keys {
            let scope = owner_scope(context, &key);
            let mut owner = self.parent_plan(scope, &input).map(|p| p.owner.clone());
            let mut valid = true;
            if matches!(request.source_format.as_ref(), "openai-response" | "codex") {
                for item in array(&body["input"])
                    .iter()
                    .filter(|item| item["type"] == "item_reference")
                {
                    let Some(turn) = self.turns.item_parent(scope, text(&item["id"])) else {
                        valid = false;
                        break;
                    };
                    let Some(plan) = self
                        .plans
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .get(&turn.interaction)
                        .cloned()
                    else {
                        valid = false;
                        break;
                    };
                    if owner.as_ref().is_some_and(|owner| *owner != plan.owner) {
                        valid = false;
                        break;
                    }
                    owner = Some(plan.owner.clone());
                }
            }
            if valid && let Some(owner) = owner {
                return owner;
            }
        }
        Arc::from("")
    }
}
fn owner_scope(context: &RequestContext, tier: &str) -> Uuid {
    Uuid::new_v5(
        &Uuid::NAMESPACE_URL,
        format!(
            "copilot-owner:{tier}\0{}\0{}",
            context.caller_scope,
            context.session_id.as_deref().unwrap_or_default()
        )
        .as_bytes(),
    )
}
impl CopilotProvider {
    pub fn continuation_auth(
        &self,
        request: &ExecutionRequest,
        context: &RequestContext,
    ) -> Arc<str> {
        self.auto.continuation_owner(request, context)
    }
    pub(super) async fn plan_auto(
        &self,
        request: &mut ExecutionRequest,
        credential: Arc<CredentialSnapshot>,
        context: &RequestContext,
        tier: &str,
        cancel: &CancellationToken,
        commit: bool,
    ) -> Result<Route, ExecutionError> {
        request.metadata.remove("copilot.route_selection_failed");
        let now = (self.clock)();
        let catalog = self.account_catalog(&credential, &request.model)?;
        if !catalog.has_tier(tier, now) {
            return Err(failure(
                StatusCode::NOT_FOUND,
                "copilot: Fusion tier is unavailable for this account",
            ));
        }
        let mut body: Value = serde_json::from_slice(&request.payload)
            .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?;
        if !body.is_object() {
            return Err(history_error());
        }
        if request.source_format.as_ref() == "gemini" {
            body = normalize_gemini(body)?;
        }
        let owner_scope = owner_scope(context, tier);
        let aliases = catalog.aliases.get(tier).map_or(&[][..], Vec::as_slice);
        let requested = if context.requested_model.is_empty() {
            &request.model
        } else {
            &context.requested_model
        };
        let fallback = crate::translate::common::thinking::parse_suffix(requested).model;
        let names = aliases
            .iter()
            .map(String::as_str)
            .chain(aliases.is_empty().then_some(fallback));
        let owner_alias_scopes: Vec<_> = names
            .map(|name| name.trim().to_lowercase())
            .filter(|name| !name.is_empty() && catalog::tier(name).is_empty())
            .map(|name| self::owner_scope(context, &format!("alias:{name}")))
            .collect();
        let credential_key = state::credential_key(&credential);
        let scope = Uuid::new_v5(&owner_scope, credential_key.as_bytes());
        let mut referenced =
            if matches!(request.source_format.as_ref(), "openai-response" | "codex") {
                self.auto.resolve_items(scope, Uuid::nil(), &mut body)?
            } else {
                None
            };
        let input = state::parse_input(&body, &request.source_format);
        if referenced.as_ref().is_some_and(|p| {
            input.users.len() > 1 && input.users[input.users.len() - 2].digest != p.last_user
        }) {
            referenced = None;
        }
        let previous = if input.previous.is_empty() {
            None
        } else {
            Some(
                self.auto
                    .response(scope, &input.previous)
                    .ok_or_else(history_error)?
                    .plan
                    .clone(),
            )
        };
        let count = request.operation.as_ref() == "count_tokens";
        if input.initiator == "agent" {
            if let Some(plan) = self.auto.parent_plan(scope, &input) {
                if !count && plan.selection.expires_at <= now {
                    return Err(failure(
                        StatusCode::BAD_REQUEST,
                        "copilot: Fusion routing tool turn token expired; resend the full conversation history in a new turn",
                    ));
                }
                if commit && !count && !input.calls.is_empty() {
                    plan.tools
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .continued = true;
                }
                self.auto.cache_plan(
                    context.request_id,
                    Preview {
                        plan: plan.clone(),
                        key: Uuid::nil(),
                        fingerprint: Uuid::nil(),
                        parent: Uuid::nil(),
                    },
                    false,
                );
                return Ok(plan.step().route.clone());
            }
            if previous.is_some() || !input.calls.is_empty() {
                return Err(history_error());
            }
        }
        let stable = context.session_id.as_ref().is_some_and(|s| !s.is_empty());
        let transcript = Uuid::new_v5(
            &Uuid::nil(),
            &serde_json::to_vec(&body[history_path(&request.source_format)]).unwrap(),
        );
        let idempotency = request
            .headers
            .get("idempotency-key")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .trim();
        let key = if !idempotency.is_empty() {
            Uuid::new_v5(
                &scope,
                format!("idempotency:{idempotency}:{transcript}:{}", input.previous).as_bytes(),
            )
        } else if !input.previous.is_empty() || stable && input.users.len() > 1 {
            Uuid::new_v5(
                &scope,
                format!("transcript:{transcript}:{}", input.previous).as_bytes(),
            )
        } else {
            Uuid::new_v5(&scope, format!("request:{}", context.request_id).as_bytes())
        };
        let fingerprint = Uuid::new_v5(
            &scope,
            &serde_json::to_vec(&(request.source_format.as_ref(), &body)).unwrap(),
        );
        let session_key = if stable && input.initiator != "agent" {
            scope
        } else {
            key
        };
        let gate = {
            let mut sessions = self.auto.sessions.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(session) = sessions.get(&session_key) {
                session.clone()
            } else {
                let gate = Arc::new(tokio::sync::Mutex::new(Session { active: None }));
                sessions.insert(session_key, gate.clone());
                gate
            }
        };
        let mut session = tokio::select! {_=cancel.cancelled()=>return Err(cancelled()),session=gate.lock()=>session};
        let mut active = previous.or(referenced).or_else(|| session.active.clone());
        if count {
            if let Some(active) = active {
                self.auto.cache_plan(
                    context.request_id,
                    Preview {
                        plan: active.clone(),
                        key,
                        fingerprint,
                        parent: Uuid::nil(),
                    },
                    false,
                );
                return Ok(active.step().route.clone());
            }
            let (model, endpoint) = match request.source_format.as_ref() {
                "claude" => ("claude-sonnet-5", catalog::MESSAGES),
                "codex" | "openai-response" => ("gpt-5.1-codex", catalog::RESPONSES),
                _ => ("gpt-4.1", catalog::CHAT),
            };
            let route = catalog::resolve(
                &json!({"id":model,"supported_endpoints":[endpoint]}),
                crate::registry::ModelInfo {
                    id: Arc::from(model),
                    ..Default::default()
                },
                false,
            )
            .ok_or_else(history_error)?;
            let plan = Arc::new(Plan {
                selection: Arc::new(Selection {
                    pattern: "solo".into(),
                    steps: vec![Step {
                        role: "generation".into(),
                        route: route.clone(),
                        effort: String::new(),
                    }],
                    session_token: String::new(),
                    expires_at: now + 60,
                    scores: None,
                    policy: Policy::default(),
                    rl: json!({}),
                }),
                phase: 0,
                turn: Turn {
                    scope,
                    session: scope,
                    interaction: Uuid::new_v4(),
                    task: Uuid::new_v4(),
                    history: input.history,
                },
                replay: Uuid::new_v4(),
                owner: credential.id.clone(),
                owner_scope,
                owner_alias_scopes,
                credential: credential_key,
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
            self.auto.cache_plan(
                context.request_id,
                Preview {
                    plan,
                    key,
                    fingerprint,
                    parent: Uuid::nil(),
                },
                false,
            );
            return Ok(route);
        }
        if let Some(plan) = self
            .auto
            .requests
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&key)
            .cloned()
        {
            if plan.selection.expires_at <= now {
                return Err(failure(
                    StatusCode::BAD_REQUEST,
                    "copilot: Fusion routing turn token expired; submit a new user turn",
                ));
            }
            self.auto.cache_plan(
                context.request_id,
                Preview {
                    plan: plan.clone(),
                    key,
                    fingerprint,
                    parent: Uuid::nil(),
                },
                false,
            );
            return Ok(plan.step().route.clone());
        }
        if input.users.is_empty() {
            return Err(failure(
                StatusCode::BAD_REQUEST,
                "copilot: Fusion routing needs a user message or a known continuation; resend the full conversation history",
            ));
        }
        let mut users = input.users.clone();
        if let Some(old) = &active {
            if users.len() == 1 || !input.previous.is_empty() {
                let mut digest = old.last_user;
                for user in &mut users {
                    digest = Uuid::new_v5(&digest, user.key.as_bytes());
                    user.digest = digest;
                }
                let mut previous = old.recent.clone();
                previous.append(&mut users);
                users = previous;
            } else if users[users.len() - 2].digest != old.last_user {
                active = None;
            }
        }
        let parent = active
            .as_ref()
            .map(|p| p.turn.interaction)
            .unwrap_or_default();
        let preview = self
            .auto
            .request_ids
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&context.request_id)
            .cloned();
        if let Some(preview) = preview.filter(|p| {
            p.key == key
                && p.fingerprint == fingerprint
                && p.parent == parent
                && p.plan.turn.scope == scope
                && p.plan.selection.expires_at > now
        }) {
            if commit {
                session.active = Some(preview.plan.clone());
            }
            let route = preview.plan.step().route.clone();
            self.auto.cache_plan(context.request_id, preview, commit);
            return Ok(route);
        }
        let session_id = active
            .as_ref()
            .map(|p| p.turn.session)
            .unwrap_or_else(|| if stable { scope } else { Uuid::new_v4() });
        let fresh = active
            .as_ref()
            .is_some_and(|p| p.selection.expires_at > now + 60);
        let mut remaining = 0;
        let mut window = 0;
        let mut turns = 0;
        let mut anchor = None;
        let selection = if tier == "balance"
            && fresh
            && active.as_ref().is_some_and(|p| {
                p.remaining > 0
                    || p.anchor.is_none() && text(&p.selection.rl["state_token"]).is_empty()
            }) {
            let old = active.as_ref().unwrap();
            remaining = (old.remaining - 1).max(0);
            window = old.window;
            turns = old.turns_since_anchor + 1;
            anchor = old.anchor;
            old.selection.clone()
        } else {
            let mut payload = if tier == "balance" {
                let mut request = json!({"tier":tier,"prompt":"","has_image":false,"hydra_rl_multi_turn":{},"fusion":true});
                let mut context_window = 5;
                if let Some(old) = &active {
                    if !text(&old.selection.rl["state_token"]).is_empty() {
                        request["hydra_rl_multi_turn"]["state_token"] =
                            old.selection.rl["state_token"].clone();
                        if !fresh && old.remaining > 0 {
                            request["hydra_rl_multi_turn"]["advance"] = json!(false);
                        }
                    } else if let Some(scores) = old.anchor {
                        request["multi_turn"] = json!({"routing_intent":"drift_check","turns_since_anchor":old.turns_since_anchor+1,"current_skip_window":old.window,"anchor_cap_vector":scores_json(scores)});
                        context_window = old.selection.policy.context_window;
                    } else {
                        request["multi_turn"] = json!({"routing_intent":"anchor"});
                    }
                } else {
                    request["multi_turn"] = json!({"routing_intent":"anchor"});
                }
                let (prompt, image) = auto_prompt(&users, context_window);
                request["prompt"] = json!(prompt);
                request["has_image"] = json!(image);
                request
            } else {
                json!({"plan_version":"2","prompt":users.last().unwrap().text,"fusion_mode":tier})
            };
            let source_model =
                crate::translate::common::thinking::parse_suffix(&request.model).model;
            crate::translate::common::payload::apply(
                &mut payload,
                crate::translate::common::payload::PayloadInput {
                    config: &self.config,
                    model: source_model,
                    requested_model: &context.requested_model,
                    source_model_ids: &[],
                    protocol: "copilot",
                    source_protocol: &request.source_format,
                    target_executor: "copilot",
                    root: "",
                    original: None,
                    request_path: &request.path,
                    headers: &request.headers,
                    credential: Some(&credential),
                    catalogs: &self.catalogs,
                    tracked_paths: &[],
                },
            );
            if tier == "balance" && (payload["tier"] != "balance" || payload["fusion"] != true)
                || tier != "balance"
                    && (payload["fusion_mode"] != tier || payload["plan_version"] != "2")
            {
                return Err(failure(
                    StatusCode::BAD_REQUEST,
                    "copilot: Fusion routing payload rules cannot change the requested mode or plan version",
                ));
            }
            let candidate = self
                .select_route(&credential, &catalog, tier, session_id, payload, cancel)
                .await
                .inspect_err(|error| {
                    if self.home.is_some() && matches!(error.status.as_u16(), 401 | 402 | 403 | 429)
                    {
                        request.metadata.insert(
                            "home_result_model".into(),
                            json!(
                                crate::translate::common::thinking::parse_suffix(&request.model)
                                    .model
                            ),
                        );
                        request
                            .metadata
                            .insert("copilot.route_selection_failed".into(), json!(true));
                    }
                })?;
            if tier == "balance" {
                anchor = candidate.scores;
                if !text(&candidate.rl["state_token"]).is_empty() {
                    anchor = None;
                    remaining = candidate.rl["skip_turns"].as_i64().unwrap_or(0);
                } else if anchor.is_some() {
                    window = candidate.policy.initial_skip;
                    remaining = candidate.policy.anchor_skip;
                }
                if fresh {
                    if let (Some(old), Some(scores)) = (&active, candidate.scores) {
                        if let Some(old_scores) = old.anchor {
                            let distance = old_scores
                                .into_iter()
                                .zip(scores)
                                .zip(candidate.policy.sigma)
                                .map(|((old, new), sigma)| ((new - old).max(0.) / sigma).powi(2))
                                .sum::<f64>()
                                .sqrt();
                            if text(&candidate.rl["state_token"]).is_empty()
                                && distance < candidate.policy.threshold
                            {
                                remaining = old.window;
                                window = ((old.window as f64 * candidate.policy.backoff) as i64)
                                    .min(candidate.policy.max_skip);
                                turns = old.turns_since_anchor + 1;
                                anchor = old.anchor;
                                old.selection.clone()
                            } else {
                                Arc::new(candidate)
                            }
                        } else {
                            Arc::new(candidate)
                        }
                    } else {
                        Arc::new(candidate)
                    }
                } else {
                    Arc::new(candidate)
                }
            } else {
                Arc::new(candidate)
            }
        };
        let same = active.as_ref().filter(|p| {
            p.step().route.info.id == selection.steps[0].route.info.id
                && p.step().route.endpoint == selection.steps[0].route.endpoint
        });
        let first_user = same
            .map(|p| p.first_user)
            .unwrap_or(users.last().unwrap().digest);
        let replay = same.map(|p| p.replay).unwrap_or_else(Uuid::new_v4);
        let last_user = users.last().unwrap().digest;
        let recent = recent_users(&users);
        let trailing = array(&body[history_path(&request.source_format)])
            .len()
            .saturating_sub(input.users.last().unwrap().index + 1);
        let plan = Arc::new(Plan {
            selection,
            phase: 0,
            turn: Turn {
                scope,
                session: session_id,
                interaction: Uuid::new_v4(),
                task: Uuid::new_v4(),
                history: input.history,
            },
            replay,
            owner: credential.id.clone(),
            owner_scope,
            owner_alias_scopes,
            credential: credential_key,
            first_user,
            last_user,
            recent,
            remaining,
            window,
            turns_since_anchor: turns,
            anchor,
            tools: Arc::default(),
            handoff: String::new(),
            original_trailing: trailing,
            draft_messages: 0,
        });
        self.auto.cache_plan(
            context.request_id,
            Preview {
                plan: plan.clone(),
                key,
                fingerprint,
                parent,
            },
            commit,
        );
        if commit {
            session.active = Some(plan.clone());
        }
        Ok(plan.step().route.clone())
    }
    async fn select_route(
        &self,
        credential: &CredentialSnapshot,
        catalog: &Catalog,
        tier: &str,
        session: Uuid,
        payload: Value,
        cancel: &CancellationToken,
    ) -> Result<Selection, ExecutionError> {
        let base = attribute(credential, "base_url");
        if !wire::trusted_api(base) || attribute(credential, "access_token").is_empty() {
            return Err(failure(
                StatusCode::UNAUTHORIZED,
                "copilot: Fusion routing requires a usable Copilot credential",
            ));
        }
        let endpoint = if tier == "balance" {
            "/auto"
        } else {
            "/model/fusion"
        };
        let route = Route {
            endpoint: endpoint.into(),
            format: "openai".into(),
            info: Default::default(),
            defaults: Default::default(),
            default_effort: String::new(),
            default_budget: 0,
            non_streaming_output: 0,
        };
        let turn = Turn {
            scope: session,
            session,
            interaction: session,
            task: Uuid::new_v4(),
            history: Uuid::nil(),
        };
        let mut headers = wire::inference_headers(&route, &payload, "user", &turn)?;
        wire::set_header(&mut headers, "x-interaction-type", "conversation-agent")?;
        if tier != "balance" {
            wire::set_header(
                &mut headers,
                "x-request-id",
                &format!("fusion-{}:route", Uuid::new_v4()),
            )?;
        }
        for attempt in 0..2 {
            let result = self
                .json_request(
                    credential,
                    Method::POST,
                    &format!("{}{endpoint}", base.trim_end_matches('/')),
                    Some(payload.clone()),
                    headers.clone(),
                    cancel,
                )
                .await;
            match result {
                Ok((value, headers)) => {
                    if let Some(selection) = parse_selection(
                        &value,
                        &headers,
                        tier,
                        catalog,
                        &self.catalogs,
                        (self.clock)(),
                    ) {
                        return Ok(selection);
                    }
                    if tier != "balance" {
                        break;
                    }
                }
                Err(mut error) => {
                    if cancel.is_cancelled() {
                        return Err(cancelled());
                    }
                    if matches!(error.status.as_u16(), 401 | 402 | 403 | 429) {
                        return Err(error);
                    }
                    if error.status == StatusCode::SERVICE_UNAVAILABLE && attempt == 0 {
                        continue;
                    }
                    if tier != "balance" {
                        break;
                    }
                    error.request_scoped = true;
                    error.credential_scoped = false;
                    return Err(error);
                }
            }
        }
        if tier == "balance" {
            return Err(failure(
                StatusCode::BAD_GATEWAY,
                "copilot: Fusion routing returned an invalid selection response",
            ));
        }
        fallback(catalog, tier, &self.catalogs)
    }
}
pub fn expiry(v: &Value) -> Option<i64> {
    v.as_i64().or_else(|| {
        v.as_str()
            .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
            .map(|t| t.timestamp())
    })
}
fn valid_token(token: &str) -> bool {
    !token.is_empty() && token.bytes().all(|c| c > b' ' && c <= b'~')
}
fn scores(value: &Value) -> Option<[f64; 4]> {
    Some([
        value["reasoning"].as_f64()?,
        value["code_gen"].as_f64()?,
        value["debugging"].as_f64()?,
        value["tool_use"].as_f64()?,
    ])
}
fn scores_json(v: [f64; 4]) -> Value {
    json!({"reasoning":v[0],"code_gen":v[1],"debugging":v[2],"tool_use":v[3]})
}
fn parse_selection(
    v: &Value,
    headers: &HeaderMap,
    tier: &str,
    catalog: &Catalog,
    catalogs: &Catalogs,
    now: i64,
) -> Option<Selection> {
    let (token, expires, pattern, steps) = if tier == "balance" {
        let token = text(&v["session_token"]);
        let expires = expiry(&v["expires_at"])?;
        let route = catalog.auto_route(&v["selected_model"], catalogs)?;
        (
            token,
            expires,
            "solo",
            vec![Step {
                role: "generation".into(),
                route,
                effort: String::new(),
            }],
        )
    } else {
        if v["fusion_mode"] != tier || v["plan_version"] != "2" {
            return None;
        }
        let token = text(&v["session"]["token"]);
        if headers
            .get("copilot-session-token")
            .is_some_and(|h| h != token)
        {
            return None;
        }
        let expires = expiry(&v["session"]["expires_at"])?;
        let pattern = text(&v["fusion_pattern"]);
        let roles: &[&str] = match pattern {
            "solo" => &["generation"],
            "cascade" => &["draft", "escalation", "repair"],
            "critique" => &["draft", "critic", "revision"],
            _ => return None,
        };
        if array(&v["steps"]).len() != roles.len() {
            return None;
        }
        let mut steps = Vec::new();
        for (step, role) in array(&v["steps"]).iter().zip(roles) {
            if step["role"] != *role {
                return None;
            }
            let route = catalog.fusion_route(text(&step["model_id"]), catalogs)?;
            let effort = text(&step["reasoning_effort"]);
            if !effort.is_empty()
                && !matches!(
                    effort,
                    "none" | "minimal" | "low" | "medium" | "high" | "xhigh" | "max"
                )
            {
                return None;
            }
            steps.push(Step {
                role: (*role).into(),
                route,
                effort: effort.into(),
            });
        }
        (token, expires, pattern, steps)
    };
    if !valid_token(token) || expires <= now {
        return None;
    }
    let rl = v
        .get("hydra_rl_multi_turn")
        .cloned()
        .unwrap_or_else(|| json!({}));
    if v.get("hydra_rl_multi_turn").is_some()
        && (text(&rl["state_token"]).trim().is_empty()
            || !rl["skip_turns"]
                .as_i64()
                .is_some_and(|n| (0..=7).contains(&n)))
    {
        return None;
    }
    let policy = Policy::parse(&v["multi_turn"]);
    Some(Selection {
        pattern: pattern.into(),
        steps,
        session_token: token.into(),
        expires_at: expires,
        scores: if policy.enabled {
            scores(&v["hydra_scores"])
        } else {
            None
        },
        policy,
        rl,
    })
}
fn fallback(
    catalog: &Catalog,
    tier: &str,
    catalogs: &Catalogs,
) -> Result<Selection, ExecutionError> {
    let preferred = if tier == "hydrafusion-max" {
        &[
            "claude-opus-5.5",
            "gpt-6-sol",
            "gpt-6-astra",
            "gpt-6-luna",
            "gpt-5.6-sol",
            "gpt-5.6-luna",
            "gpt-5.6-terra",
            "claude-opus-5",
            "mai-code-1.1-flash",
        ][..]
    } else {
        &[
            "gpt-6.1-sol",
            "gpt-6-luna",
            "claude-opus-5.5",
            "gpt-6-astra",
            "gpt-5.6-sol",
            "gpt-5.6-luna",
            "gpt-5.6-terra",
            "claude-sonnet-5",
            "claude-opus-5",
            "mai-code-1.1-flash",
        ][..]
    };
    let order = [
        "claude-sonnet-5.5",
        "claude-sonnet-5",
        "claude-fable-5.2",
        "claude-fable-5.1",
        "claude-fable-5",
        "claude-opus-5.5",
        "claude-opus-4.8",
        "claude-opus-4.8-fast",
        "claude-sonnet-4.6",
        "claude-haiku-5.5",
        "claude-haiku-4.5",
        "gpt-6.2-sol",
        "gpt-6.2-astra",
        "gpt-6.1-sol",
        "gpt-6.1-terra",
        "gpt-6-sol",
        "gpt-6-luna",
        "gpt-6-astra",
        "gpt-5.6-sol",
        "gpt-5.6-luna",
        "gpt-5.3-codex",
        "mai-code-2",
        "mai-code-2-flash",
        "mai-code-1.1-flash",
        "gemini-4-neon",
        "gemini-4-hydrogen",
        "gemini-4-carbon",
        "gemini-4-argon",
        "gemini-3.8-flash",
        "grok-4.7",
        "grok-4.6",
        "kimi-k3",
    ];
    let excluded = [
        "gpt-5.6-sol-fast",
        "copilot-search-a",
        "copilot-search-b",
        "copilot-search-c",
        "exec-agent-a",
        "exec-agent-b",
        "exec-agent-c",
        "gpt-41-copilot",
        "gpt-4.1",
        "gpt-4.1-2025-04-14",
        "gpt-5.4-nano",
        "gemini-2.5-pro",
        "grok-code-fast-1",
    ];
    for id in preferred
        .iter()
        .copied()
        .chain(order)
        .chain(catalog.models.iter().map(|m| text(&m["id"])))
    {
        if excluded.contains(&id) {
            continue;
        }
        if let Some(route) = catalog.fusion_route(id, catalogs) {
            return Ok(Selection {
                pattern: "solo".into(),
                steps: vec![Step {
                    role: "generation".into(),
                    route,
                    effort: String::new(),
                }],
                session_token: String::new(),
                expires_at: catalog.expires_at,
                scores: None,
                policy: Policy::default(),
                rl: json!({}),
            });
        }
    }
    Err(failure(
        StatusCode::BAD_GATEWAY,
        format!("copilot: /model/fusion invalid plan with no available fallback model for {tier}"),
    ))
}
fn recent_users(users: &[User]) -> Vec<User> {
    let mut budget = 512 * 128;
    let mut recent = Vec::new();
    for user in users.iter().rev() {
        if recent.len() >= 512 {
            break;
        }
        if user.text.trim().is_empty() {
            continue;
        }
        let cost = user.text.len() + 2;
        if cost > budget {
            break;
        }
        budget -= cost;
        recent.push(user.clone());
    }
    recent.reverse();
    recent
}
fn auto_prompt(users: &[User], window: usize) -> (String, bool) {
    let current = users.last().unwrap();
    if users.len() == 1 || window == 0 || current.text.len() >= 512 * 128 {
        return (current.text.clone(), current.image);
    }
    let encoder = tiktoken_rs::o200k_base_singleton();
    let count = encoder.count_ordinary(&current.text);
    if count >= 512 {
        return (current.text.clone(), current.image);
    }
    let mut budget = 512 - count;
    let mut selected = vec![current.text.as_str()];
    for user in users[..users.len() - 1].iter().rev() {
        if selected.len() > window {
            break;
        }
        if user.text.trim().is_empty() {
            continue;
        }
        if user.text.len() > budget * 128 {
            break;
        }
        let count = encoder.count_ordinary(&user.text);
        if count + 1 > budget {
            break;
        }
        selected.push(&user.text);
        budget -= count + 1;
    }
    selected.reverse();
    (selected.join("\n\n"), current.image)
}
fn history_error() -> ExecutionError {
    failure(
        StatusCode::BAD_REQUEST,
        "copilot: Fusion routing cannot recover the full conversation on this route; resend the full conversation history without previous_response_id, conversation, or stored item references",
    )
}
pub fn normalize_gemini(mut body: Value) -> Result<Value, ExecutionError> {
    let mut pending: Vec<(String, String)> = Vec::new();
    let mut generated = 0;
    let mut previous = "user".to_owned();
    if let Some(turns) = body["contents"].as_array_mut() {
        for turn in turns {
            let mut role = text(&turn["role"]).to_owned();
            let parts = array(&turn["parts"]);
            if role.is_empty() {
                role = if parts.iter().any(|p| {
                    p.get("functionResponse")
                        .or_else(|| p.get("function_response"))
                        .is_some()
                }) {
                    "user".into()
                } else {
                    previous.clone()
                };
            }
            if (matches!(role.as_str(), "model" | "assistant") && previous != role)
                || (role == "user"
                    && !parts.iter().any(|p| {
                        p.get("functionResponse")
                            .or_else(|| p.get("function_response"))
                            .is_some()
                    }))
            {
                pending.clear();
            }
            previous = role;
            if let Some(parts) = turn["parts"].as_array_mut() {
                for part in parts {
                    if part["thought"] == true || part.get("text").is_some() {
                        continue;
                    }
                    if ["inlineData", "inline_data", "fileData", "file_data"]
                        .iter()
                        .any(|k| part.get(*k).is_some())
                    {
                        continue;
                    }
                    let key = [
                        "functionCall",
                        "function_call",
                        "functionResponse",
                        "function_response",
                    ]
                    .into_iter()
                    .find(|k| part.get(*k).is_some());
                    let Some(key) = key else {
                        continue;
                    };
                    let node = &mut part[key];
                    let mut id = state::tool_id(node).to_owned();
                    let alias = node.get("id").or_else(|| node.get("call_id")).is_none()
                        && node.get("callId").is_some();
                    let mut write = alias;
                    let name = text(&node["name"]).to_owned();
                    if matches!(key, "functionCall" | "function_call") {
                        if id.is_empty() {
                            generated += 1;
                            id = format!("call_gemini_{generated:016}");
                        }
                        pending.push((id.clone(), name));
                    } else {
                        let mut index = pending.iter().position(|p| p.0 == id);
                        if id.is_empty() || alias && index.is_none() {
                            let matches: Vec<usize> = pending
                                .iter()
                                .enumerate()
                                .filter(|(_, p)| !name.is_empty() && p.1 == name)
                                .map(|(i, _)| i)
                                .collect();
                            if matches.is_empty() || alias && matches.len() > 1 {
                                return Err(failure(
                                    StatusCode::BAD_REQUEST,
                                    format!(
                                        "cannot match Gemini functionResponse {name:?} to a unique pending call. Resend matching call IDs"
                                    ),
                                ));
                            }
                            index = Some(matches[0]);
                            id = pending[matches[0]].0.clone();
                            write = true;
                        }
                        if let Some(index) = index {
                            pending.remove(index);
                        } else if id.is_empty() {
                            return Err(history_error());
                        }
                    }
                    if write {
                        node["id"] = json!(id);
                    }
                }
            }
        }
    }
    Ok(body)
}

#[cfg(test)]
#[path = "auto_tests.rs"]
mod tests;
