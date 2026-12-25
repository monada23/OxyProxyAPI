use super::*;
use sha2::{Digest, Sha256};
use std::collections::VecDeque;

// The ownership lock covers session lookup, foreign-ID remapping and claims together.
#[derive(Default)]
pub(super) struct Envelopes(Mutex<State>);
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct Owner {
    auth: Arc<str>,
    home: String,
    grant: String,
    epoch: u64,
}
#[derive(Clone, Eq, Hash, PartialEq)]
struct Key(Owner, String);
#[derive(Clone)]
struct Session {
    cascade: String,
    trajectory: String,
    current: [String; 4],
    pinned: VecDeque<String>,
    millis: i64,
    claude: bool,
    conservative: bool,
    conservative_known: bool,
    non_gemini: bool,
    used: u64,
}
#[derive(Default)]
struct State {
    clock: u64,
    sessions: HashMap<Key, Session>,
    aliases: HashMap<Key, (Key, u64)>,
    owners: HashMap<String, (Owner, u64)>,
    active: HashMap<String, (Owner, usize)>,
    remaps: HashMap<(Owner, String), (String, u64)>,
}

pub(super) fn hash(raw: &str) -> String {
    let mut hash = 0xcbf29ce484222325u64;
    for byte in raw.bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    (hash as i64).to_string()
}
fn scoped(kind: &str, auth: &str, raw: &str) -> String {
    hash(&format!(
        "{}\0{}\0{}\0antigravity\0cli-proxy-api",
        raw.trim(),
        auth.trim(),
        kind
    ))
}
fn label<'a>(body: &'a Value, key: &str) -> &'a str {
    body.pointer("/request/labels")
        .and_then(|v| v.get(key))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
}
fn owner(credential: &CredentialSnapshot) -> Owner {
    let home = credential
        .attributes
        .get("antigravity_model_enum_scope")
        .cloned()
        .unwrap_or_default();
    let grant = if home.is_empty() && credential.registration_epoch == 0 {
        let refresh = meta(credential, "refresh_token");
        let email = meta(credential, "email").to_lowercase();
        let account = meta(credential, "account_id").to_lowercase();
        let project = meta(credential, "project_id");
        let (kind, raw) = if !refresh.is_empty() || !email.is_empty() || !account.is_empty() {
            (
                "stable",
                format!("{refresh:?}/{project:?}/{email:?}/{account:?}"),
            )
        } else {
            (
                "ephemeral",
                format!(
                    "{project:?}/{:?}/{:?}",
                    token(credential),
                    credential
                        .attributes
                        .get("api_key")
                        .map(String::as_str)
                        .unwrap_or("")
                ),
            )
        };
        format!(
            "{kind}:{:x}",
            Sha256::digest(format!("{kind}:{raw}").as_bytes())
        )
    } else {
        String::new()
    };
    Owner {
        auth: credential.id.clone(),
        home,
        grant,
        epoch: credential.registration_epoch,
    }
}
fn forbidden(key: &str) -> bool {
    matches!(
        key.trim().to_ascii_lowercase().as_str(),
        "via_remote_control"
            | "remote_control_transport"
            | "remote_control_user_agent"
            | "client_event_time_ms"
    )
}
fn sanitize(body: &mut Value, agent: bool) {
    if let Some(labels) = body
        .pointer_mut("/request/labels")
        .and_then(Value::as_object_mut)
    {
        labels.retain(|key, _| !forbidden(key) && (!agent || !key.contains(':')));
        if agent {
            for (key, value) in labels {
                if let Some(raw) = value.as_str().filter(|raw| raw.contains(':')) {
                    *value =
                        json!(raw.replace(':', if key == "subagent_type" { "_" } else { "-" }));
                }
            }
        }
    }
}
impl Envelopes {
    pub fn apply(
        &self,
        body: &mut Value,
        credential: &CredentialSnapshot,
        context: &RequestContext,
        model: &str,
        project: &str,
        model_enum: &str,
    ) -> Result<(), ExecutionError> {
        if !body["request"].is_object() {
            body["request"] = json!({});
        }
        if let Some(top) = body.as_object_mut().unwrap().remove("labels") {
            if !body["request"]["labels"].is_object() {
                body["request"]["labels"] = top;
            } else if let Some(top) = top.as_object() {
                let labels = body["request"]["labels"].as_object_mut().unwrap();
                for (key, value) in top {
                    labels.entry(key.clone()).or_insert_with(|| value.clone());
                }
            }
        }
        validate(body)?;
        body["model"] = json!(model);
        body["userAgent"] = json!("antigravity");
        if project.is_empty() {
            body.as_object_mut().unwrap().remove("project");
        } else {
            body["project"] = json!(project);
        }
        for key in ["service_account", "serviceAccount"] {
            body.as_object_mut().unwrap().remove(key);
            body["request"].as_object_mut().unwrap().remove(key);
        }
        let image = model.to_lowercase().contains("image");
        let kind = match body.get("requestType") {
            None => {
                if image {
                    "image_gen"
                } else {
                    "agent"
                }
            }
            Some(Value::String(raw)) if raw.trim().is_empty() => {
                if image {
                    "image_gen"
                } else {
                    "agent"
                }
            }
            Some(Value::String(raw))
                if matches!(
                    raw.trim(),
                    "image_gen"
                        | "web_search"
                        | "chat"
                        | "eval"
                        | "plan"
                        | "agent"
                        | "mquery"
                        | "command"
                        | "fastapply"
                        | "checkpoint"
                        | "custom_agent"
                        | "context_check"
                        | "agent_monitoring"
                        | "antigravity_review"
                        | "generate_commit_message"
                ) =>
            {
                raw.trim()
            }
            _ => "",
        }
        .to_owned();
        let promote = ["root_cascade_id", "parent_cascade_id"].iter().any(|key| {
            !label(body, key).is_empty() && label(body, key) != label(body, "cascade_id")
        });
        let kind = if !image && kind == "agent" && promote {
            "custom_agent".to_owned()
        } else {
            kind
        };
        if kind.is_empty() {
            body.as_object_mut().unwrap().remove("requestType");
        } else {
            body["requestType"] = json!(kind);
        }
        let incoming = body["request"]
            .get("sessionId")
            .or_else(|| body["request"].get("session_id"))
            .or_else(|| body.get("sessionId"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        let session = if let Some(id) = context
            .session_id
            .as_deref()
            .filter(|id| !id.trim().is_empty())
        {
            scoped("canonical-session", &credential.id, id)
        } else if let Some(id) = context
            .execution_session_id
            .as_deref()
            .filter(|id| !id.trim().is_empty())
        {
            scoped("execution-session", &credential.id, id)
        } else if !incoming.is_empty() {
            scoped("explicit-session", &credential.id, incoming)
        } else if !label(body, "cascade_id").is_empty() {
            scoped(
                "explicit-session",
                &credential.id,
                label(body, "cascade_id"),
            )
        } else {
            let text = body["request"]["contents"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|turn| turn["role"] == "user")
                .flat_map(|turn| turn["parts"].as_array().into_iter().flatten())
                .filter_map(|part| part["text"].as_str())
                .find(|text| !text.is_empty())
                .unwrap_or("");
            if text.is_empty() {
                hash(&uuid::Uuid::new_v4().to_string())
            } else {
                hash(&format!(
                    "{text}\0{}\0cli-proxy-api:antigravity:content-session",
                    credential.id
                ))
            }
        };
        body["request"]
            .as_object_mut()
            .unwrap()
            .remove("session_id");
        body["request"]["sessionId"] = json!(session);
        if image || !matches!(kind.as_str(), "agent" | "custom_agent") {
            if kind != "web_search"
                && body["requestId"]
                    .as_str()
                    .is_none_or(|s| s.trim().is_empty())
            {
                body["requestId"] = json!(format!(
                    "{}/{}",
                    if kind.is_empty() { "agent" } else { &kind },
                    uuid::Uuid::new_v4()
                ));
            }
            sanitize(body, false);
            return Ok(());
        }
        let keepalive = label(body, "prompt_cache_keep_alive").eq_ignore_ascii_case("true")
            || label(body, "request_id").contains("-keepalive-");
        let ids: [String; 4] = [
            "cascade_id",
            "trajectory_id",
            "root_cascade_id",
            "parent_cascade_id",
        ]
        .map(|key| label(body, key).replace(':', "-"));
        let incoming_claude = label(body, "used_claude").eq_ignore_ascii_case("true");
        let incoming_conservative = label(body, "used_claude_conservative");
        let known_conservative = !incoming_conservative.is_empty();
        let incoming_conservative = incoming_conservative.eq_ignore_ascii_case("true");
        let incoming_non_gemini = label(body, "used_non_gemini_model").eq_ignore_ascii_case("true");
        let mut turns = 0;
        let mut results = 0;
        let mut prior = false;
        for turn in body["request"]["contents"].as_array().into_iter().flatten() {
            let role = turn["role"].as_str().unwrap_or("");
            prior |= matches!(role.trim().to_lowercase().as_str(), "model" | "assistant");
            let mut generated = false;
            for part in turn["parts"].as_array().into_iter().flatten() {
                if part
                    .get("functionResponse")
                    .or_else(|| part.get("function_response"))
                    .is_some()
                {
                    results += 1;
                } else if role == "model" {
                    generated = true;
                }
            }
            if generated {
                turns += 1;
            }
        }
        let owner = owner(credential);
        let key = Key(owner.clone(), session);
        let mut state = self.0.lock().unwrap_or_else(|p| p.into_inner());
        state.clock += 1;
        let clock = state.clock;
        let primary = state
            .aliases
            .get(&key)
            .map(|(key, _)| key.clone())
            .filter(|key| state.sessions.contains_key(key))
            .unwrap_or_else(|| key.clone());
        if !keepalive {
            if let Some((_, used)) = state.aliases.get_mut(&key) {
                *used = clock;
            }
        }
        let mut session = state
            .sessions
            .get(&primary)
            .cloned()
            .unwrap_or_else(|| Session {
                cascade: uuid::Uuid::new_v4().to_string(),
                trajectory: uuid::Uuid::new_v4().to_string(),
                current: Default::default(),
                pinned: VecDeque::new(),
                millis: 0,
                claude: false,
                conservative: false,
                conservative_known: false,
                non_gemini: false,
                used: clock,
            });
        let millis = chrono::Utc::now()
            .timestamp_millis()
            .max(session.millis + 1);
        session.claude |= incoming_claude || model.to_lowercase().contains("claude");
        session.conservative |= incoming_conservative
            || session.claude
            || !session.conservative_known && !known_conservative && prior;
        session.conservative_known = true;
        session.non_gemini |= incoming_non_gemini || !model.to_lowercase().contains("gemini");
        let foreign = ids.iter().filter(|id| !id.is_empty()).any(|id| {
            state
                .active
                .get(id)
                .map(|(owner, _)| owner)
                .or_else(|| state.owners.get(id).map(|(owner, _)| owner))
                .is_some_and(|known| known != &owner)
        });
        let mut cascade = session.cascade.clone();
        let mut trajectory = session.trajectory.clone();
        let mut root = ids[2].clone();
        let mut parent = ids[3].clone();
        if foreign {
            let mut remap = |raw: &str| {
                if raw.is_empty() {
                    return String::new();
                }
                let key = (owner.clone(), raw.to_owned());
                if let Some((mapped, used)) = state.remaps.get_mut(&key) {
                    if !keepalive {
                        *used = clock;
                    }
                    return mapped.clone();
                }
                let mapped = uuid::Uuid::new_v4().to_string();
                if !keepalive {
                    state.remaps.insert(key, (mapped.clone(), clock));
                }
                mapped
            };
            if !ids[0].is_empty() {
                cascade = remap(&ids[0]);
            }
            root = if ids[2].is_empty() || ids[2] == ids[0] {
                cascade.clone()
            } else {
                remap(&ids[2])
            };
            parent = if ids[3] == ids[0] {
                cascade.clone()
            } else if ids[3] == ids[2] {
                root.clone()
            } else {
                remap(&ids[3])
            };
            if trajectory == ids[1] {
                trajectory = uuid::Uuid::new_v4().to_string();
            }
        } else {
            if !ids[0].is_empty() {
                cascade = ids[0].clone();
            } else if cascade == root || cascade == parent {
                cascade = uuid::Uuid::new_v4().to_string();
            }
            if !ids[1].is_empty() {
                trajectory = ids[1].clone();
            }
        }
        if root.is_empty() {
            root = cascade.clone();
        }
        if !keepalive {
            session.cascade = cascade.clone();
            session.trajectory = trajectory.clone();
            session.current = [
                cascade.clone(),
                trajectory.clone(),
                root.clone(),
                parent.clone(),
            ];
            session.millis = millis;
            session.used = clock;
            let claims = if foreign { Vec::new() } else { ids.to_vec() };
            for id in claims
                .into_iter()
                .chain(session.current.clone())
                .filter(|id| !id.is_empty())
            {
                state
                    .owners
                    .entry(id.clone())
                    .and_modify(|(_, used)| *used = clock)
                    .or_insert_with(|| (owner.clone(), clock));
                if !session.pinned.contains(&id) {
                    if session.pinned.len() == 64 {
                        if let Some(index) = session
                            .pinned
                            .iter()
                            .position(|id| !session.current.contains(id))
                        {
                            let evicted = session.pinned.remove(index).unwrap();
                            if let Some((_, count)) = state.active.get_mut(&evicted) {
                                *count -= 1;
                                if *count == 0 {
                                    state.active.remove(&evicted);
                                }
                            }
                        }
                    }
                    if session.pinned.len() < 64 {
                        state
                            .active
                            .entry(id.clone())
                            .and_modify(|(_, count)| *count += 1)
                            .or_insert_with(|| (owner.clone(), 1));
                        session.pinned.push_back(id);
                    }
                }
            }
            let sid = hash(&cascade);
            for alias in [
                sid.clone(),
                format!("session:{sid}"),
                scoped("explicit-session", &credential.id, &sid),
                scoped("canonical-session", &credential.id, &sid),
                scoped(
                    "canonical-session",
                    &credential.id,
                    &format!("session:{sid}"),
                ),
            ] {
                let alias = Key(owner.clone(), alias);
                if alias != primary {
                    state.aliases.insert(alias, (primary.clone(), clock));
                }
            }
            state.sessions.insert(primary, session.clone());
            if state.sessions.len() > 4096 {
                if let Some(oldest) = state
                    .sessions
                    .iter()
                    .min_by_key(|(_, s)| s.used)
                    .map(|(key, _)| key.clone())
                {
                    if let Some(evicted) = state.sessions.remove(&oldest) {
                        for id in evicted.pinned {
                            if let Some((_, count)) = state.active.get_mut(&id) {
                                *count -= 1;
                                if *count == 0 {
                                    state.active.remove(&id);
                                }
                            }
                        }
                    }
                    state.aliases.retain(|_, (key, _)| key != &oldest);
                }
            }
            if state.aliases.len() > 16384 {
                if let Some(oldest) = state
                    .aliases
                    .iter()
                    .min_by_key(|(_, (_, used))| *used)
                    .map(|(key, _)| key.clone())
                {
                    state.aliases.remove(&oldest);
                }
            }
            if state.owners.len() > 8192 {
                if let Some(oldest) = state
                    .owners
                    .iter()
                    .min_by_key(|(_, (_, used))| *used)
                    .map(|(key, _)| key.clone())
                {
                    state.owners.remove(&oldest);
                }
            }
            if state.remaps.len() > 8192 {
                if let Some(oldest) = state
                    .remaps
                    .iter()
                    .min_by_key(|(_, (_, used))| *used)
                    .map(|(key, _)| key.clone())
                {
                    state.remaps.remove(&oldest);
                }
            }
        }
        drop(state);
        if !body["request"]["labels"].is_object() {
            body["request"]["labels"] = json!({});
        }
        if foreign {
            let old = label(body, "request_id");
            let request_id = if let Some((_, suffix)) = old.split_once("-keepalive-") {
                format!("{trajectory}-keepalive-{suffix}")
            } else {
                format!("{trajectory}-{turns}")
            };
            body["request"]["labels"]["request_id"] = json!(request_id);
            body["request"]["labels"]
                .as_object_mut()
                .unwrap()
                .remove("X-Aicode-Request-Id");
        }
        if foreign
            || body["requestId"]
                .as_str()
                .is_none_or(|s| s.trim().is_empty())
        {
            body["requestId"] = json!(format!(
                "{}/{cascade}/{millis}/{trajectory}/{}",
                if kind == "custom_agent" {
                    "custom_agent"
                } else {
                    "agent"
                },
                turns + results + 1
            ));
        }
        for (key, value) in [
            ("cascade_id", cascade.clone()),
            ("trajectory_id", trajectory.clone()),
            ("root_cascade_id", root),
            ("parent_cascade_id", parent),
        ] {
            if !value.is_empty() {
                body["request"]["labels"][key] = json!(value);
            }
        }
        for (key, value) in [
            ("request_id", format!("{trajectory}-{turns}")),
            ("last_step_index", (turns + results).to_string()),
        ] {
            if label(body, key).is_empty() {
                body["request"]["labels"][key] = json!(value);
            }
        }
        if model_enum.is_empty() {
            body["request"]["labels"]
                .as_object_mut()
                .unwrap()
                .remove("model_enum");
        } else {
            body["request"]["labels"]["model_enum"] = json!(model_enum);
        }
        body["request"]["labels"]["used_claude"] = json!(session.claude.to_string());
        body["request"]["labels"]["used_claude_conservative"] =
            json!(session.conservative.to_string());
        body["request"]["labels"]["used_non_gemini_model"] = json!(session.non_gemini.to_string());
        body["request"]["sessionId"] = json!(hash(&cascade));
        sanitize(body, true);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn context() -> RequestContext {
        RequestContext {
            request_id: uuid::Uuid::nil(),
            trace_id: "".into(),
            access: Default::default(),
            client_metadata: Default::default(),
            caller_scope: "fixture".into(),
            client_key_hash: None,
            http_log: None,
            plugin_nested_execution: None,
            antigravity_credits: false,
            request_capture: None,
            scope: Default::default(),
            requested_model: "gemini-2.5-flash".into(),
            route: "".into(),
            source_format: "antigravity".into(),
            target_format: "antigravity".into(),
            session_id: None,
            parent_session_id: None,
            execution_session_id: None,
            translation_hooks: None,
        }
    }
    #[test]
    fn native_wire_envelope_matches_pinned_go() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/compat/gemini/agent-envelope.json"
        ))
        .unwrap();
        let envelopes = Envelopes::default();
        for case in fixture["cases"].as_array().unwrap() {
            let mut credential = CredentialSnapshot::default();
            credential.id = case["auth_id"].as_str().unwrap().into();
            credential.registration_epoch = 1;
            let mut body = case["input"].clone();
            envelopes
                .apply(
                    &mut body,
                    &credential,
                    &context(),
                    "gemini-2.5-flash",
                    "fixture-project",
                    "MODEL_FIXTURE",
                )
                .unwrap();
            assert_eq!(body, case["output"]);
        }
    }
    #[test]
    fn ownership_failover_and_keepalive_do_not_cross_accounts() {
        let envelopes = Envelopes::default();
        let mut a = CredentialSnapshot::default();
        a.id = "account-a".into();
        a.registration_epoch = 1;
        let mut b = a.clone();
        b.id = "account-b".into();
        let raw = json!({"requestType":"agent","requestId":"fixed","request":{"sessionId":"same-session","labels":{"cascade_id":"native","root_cascade_id":"native","trajectory_id":"trajectory"},"contents":[]}});
        let mut first = raw.clone();
        envelopes
            .apply(&mut first, &a, &context(), "gemini-2.5-flash", "p", "")
            .unwrap();
        let mut foreign = raw.clone();
        envelopes
            .apply(&mut foreign, &b, &context(), "gemini-2.5-flash", "p", "")
            .unwrap();
        assert_ne!(
            first["request"]["labels"]["cascade_id"],
            foreign["request"]["labels"]["cascade_id"]
        );
        assert_ne!(
            first["request"]["labels"]["trajectory_id"],
            foreign["request"]["labels"]["trajectory_id"]
        );
        assert_eq!(
            foreign["request"]["labels"]["cascade_id"],
            foreign["request"]["labels"]["root_cascade_id"]
        );
        let mut returned = raw.clone();
        envelopes
            .apply(&mut returned, &a, &context(), "gemini-2.5-flash", "p", "")
            .unwrap();
        assert_eq!(
            first["request"]["labels"]["cascade_id"],
            returned["request"]["labels"]["cascade_id"]
        );
        let before = envelopes.0.lock().unwrap().sessions.len();
        let mut keepalive = raw;
        keepalive["request"]["labels"]["prompt_cache_keep_alive"] = json!("true");
        let mut cold = b;
        cold.id = "keepalive-only".into();
        envelopes
            .apply(
                &mut keepalive,
                &cold,
                &context(),
                "gemini-2.5-flash",
                "p",
                "",
            )
            .unwrap();
        assert_eq!(envelopes.0.lock().unwrap().sessions.len(), before);
    }
}
