use std::{
    collections::HashMap,
    sync::{LazyLock, Mutex},
    time::{Duration, Instant},
};

use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::{
    core::{CredentialSnapshot, RequestContext},
    providers::PreparedState,
};

const TTL: Duration = Duration::from_secs(30 * 60);
const CAPACITY: usize = 1024;
static CACHE: LazyLock<Mutex<HashMap<String, Entry>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

#[derive(Clone)]
struct Entry {
    id: String,
    environment: String,
    expires: Instant,
}

#[derive(Clone, Debug, Default)]
pub struct Tracker {
    key: String,
    id: String,
    environment: String,
    calls: Vec<String>,
}

pub(super) fn prepare(
    body: &mut Value,
    model: &str,
    credential: &CredentialSnapshot,
    context: &RequestContext,
) -> Option<Tracker> {
    if !model.to_ascii_lowercase().starts_with("antigravity") {
        return None;
    }
    let input = body.get("input").and_then(Value::as_array);
    let identity = context
        .session_id
        .as_deref()
        .filter(|id| !id.is_empty())
        .map(str::to_owned)
        .or_else(|| {
            let input = input?;
            let last_user = input
                .iter()
                .rposition(|step| step["type"] == "user_input")?;
            Some(digest(&json!({
                "input": &input[..=last_user],
                "system_instruction": body.get("system_instruction")
            })))
        })?;
    let key = digest(&json!([
        context.caller_scope,
        credential.id,
        credential.provider,
        credential.attributes.get("api_key"),
        credential.attributes.get("base_url"),
        model,
        identity
    ]));

    if body.get("previous_interaction_id").is_none()
        && let Some(input) = input
    {
        let suffix: Vec<_> = input
            .iter()
            .rev()
            .take_while(|step| step["type"] == "function_result")
            .collect();
        let Some(mut calls) = suffix
            .iter()
            .map(|step| step["call_id"].as_str().map(str::to_owned))
            .collect::<Option<Vec<_>>>()
        else {
            return Some(Tracker {
                key,
                ..Tracker::default()
            });
        };
        calls.sort_unstable();
        if valid_calls(&calls) {
            let lookup = format!("{key}:{}", calls.join("\0"));
            let cached = CACHE
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .get(&lookup)
                .filter(|entry| entry.expires > Instant::now())
                .cloned();
            if let Some(entry) = cached {
                let results = Value::Array(suffix.into_iter().rev().cloned().collect());
                body["previous_interaction_id"] = json!(entry.id);
                if body.get("environment_id").is_none() && !entry.environment.is_empty() {
                    body["environment_id"] = json!(entry.environment);
                }
                body["input"] = results;
            }
        }
    }
    Some(Tracker {
        key,
        ..Tracker::default()
    })
}

impl Tracker {
    pub(super) fn from_prepared(state: Option<&PreparedState>) -> Option<Self> {
        match state {
            Some(PreparedState::Gemini(tracker)) => Some((**tracker).clone()),
            _ => None,
        }
    }

    pub(super) fn observe(&mut self, value: &Value) {
        let event = value
            .get("event_type")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let interaction = if event.is_empty() {
            value
        } else {
            &value["interaction"]
        };
        if let Some(id) = interaction["id"].as_str().filter(|id| !id.is_empty()) {
            self.id = id.to_owned();
        }
        if let Some(environment) = interaction["environment_id"]
            .as_str()
            .filter(|environment| !environment.is_empty())
        {
            self.environment = environment.to_owned();
        }
        if event == "step.start"
            && value["step"]["type"] == "function_call"
            && let Some(id) = value["step"]["id"].as_str()
        {
            self.calls.push(id.to_owned());
        }
        if !event.is_empty() && event != "interaction.completed" {
            return;
        }
        if interaction["status"] != "requires_action" || self.id.is_empty() {
            return;
        }
        if let Some(steps) = interaction["steps"].as_array() {
            self.calls = steps
                .iter()
                .filter(|step| step["type"] == "function_call")
                .filter_map(|step| step["id"].as_str().map(str::to_owned))
                .collect();
        }
        self.calls.sort_unstable();
        if !valid_calls(&self.calls) {
            return;
        }
        let key = format!("{}:{}", self.key, self.calls.join("\0"));
        let mut cache = CACHE.lock().unwrap_or_else(|error| error.into_inner());
        let now = Instant::now();
        cache.retain(|_, entry| entry.expires > now);
        if !cache.contains_key(&key) && cache.len() >= CAPACITY {
            if let Some(oldest) = cache
                .iter()
                .min_by_key(|(_, entry)| entry.expires)
                .map(|(key, _)| key.clone())
            {
                cache.remove(&oldest);
            }
        }
        cache.insert(
            key,
            Entry {
                id: self.id.clone(),
                environment: self.environment.clone(),
                expires: now + TTL,
            },
        );
    }
}

fn valid_calls(calls: &[String]) -> bool {
    !calls.is_empty()
        && calls.iter().all(|id| !id.is_empty() && !id.contains('\0'))
        && calls.windows(2).all(|pair| pair[0] != pair[1])
}

fn digest(value: &Value) -> String {
    let mut encoded = Vec::new();
    canonical_json(value, &mut encoded);
    format!("{:x}", Sha256::digest(encoded))
}

fn canonical_json(value: &Value, output: &mut Vec<u8>) {
    match value {
        Value::Object(object) => {
            output.push(b'{');
            let mut entries: Vec<_> = object.iter().collect();
            entries.sort_unstable_by(|left, right| left.0.cmp(right.0));
            for (index, (key, value)) in entries.into_iter().enumerate() {
                if index != 0 {
                    output.push(b',');
                }
                serde_json::to_writer(&mut *output, key).expect("JSON key serializes");
                output.push(b':');
                canonical_json(value, output);
            }
            output.push(b'}');
        }
        Value::Array(values) => {
            output.push(b'[');
            for (index, value) in values.iter().enumerate() {
                if index != 0 {
                    output.push(b',');
                }
                canonical_json(value, output);
            }
            output.push(b']');
        }
        _ => serde_json::to_writer(output, value).expect("JSON value serializes"),
    }
}

#[cfg(test)]
mod tests {
    use super::{CACHE, digest, prepare};
    use crate::core::{CredentialSnapshot, RequestContext, ScopeSnapshot};
    use serde_json::json;
    use std::time::Instant;

    #[test]
    fn canonical_digest_ignores_object_key_order_recursively() {
        assert_eq!(
            digest(
                &json!({"input":[{"type":"user_input","text":"hi"}],"system_instruction":{"a":1,"b":2}})
            ),
            digest(
                &json!({"system_instruction":{"b":2,"a":1},"input":[{"text":"hi","type":"user_input"}]})
            )
        );
    }

    #[test]
    fn expired_continuation_replays_full_history() {
        let session = uuid::Uuid::new_v4();
        let context = RequestContext {
            request_id: session,
            trace_id: "continuation-expiry".into(),
            access: Default::default(),
            client_metadata: Default::default(),
            scope: ScopeSnapshot::default(),
            requested_model: "antigravity-gemini-3-pro".into(),
            route: "/v1/interactions".into(),
            source_format: "interactions".into(),
            target_format: "interactions".into(),
            session_id: Some(session.to_string().into()),
            parent_session_id: None,
            execution_session_id: None,
            translation_hooks: None,
            caller_scope: "continuation-expiry".into(),
            client_key_hash: None,
            request_capture: None,
            http_log: None,
            plugin_nested_execution: None,
            antigravity_credits: false,
        };
        let credential = CredentialSnapshot {
            id: session.to_string().into(),
            provider: "gemini-interactions".into(),
            ..Default::default()
        };
        let mut initial = json!({"input":[{"type":"user_input","content":"lookup"}]});
        let mut tracker = prepare(
            &mut initial,
            &context.requested_model,
            &credential,
            &context,
        )
        .unwrap();
        tracker.observe(&json!({"id":"interaction","environment_id":"environment","status":"requires_action","steps":[{"type":"function_call","id":"call"}]}));
        let full_history = json!({"input":[{"type":"user_input","content":"lookup"},{"type":"function_call","id":"call"},{"type":"function_result","call_id":"call","output":"found"}]});
        let mut live = full_history.clone();
        prepare(&mut live, &context.requested_model, &credential, &context).unwrap();
        assert_eq!(
            live,
            json!({"input":[{"type":"function_result","call_id":"call","output":"found"}],"previous_interaction_id":"interaction","environment_id":"environment"})
        );
        let key = format!("{}:call", tracker.key);
        CACHE.lock().unwrap().get_mut(&key).unwrap().expires = Instant::now();
        let mut expired = full_history.clone();
        prepare(
            &mut expired,
            &context.requested_model,
            &credential,
            &context,
        )
        .unwrap();
        assert_eq!(expired, full_history);
        CACHE.lock().unwrap().remove(&key);
    }
}
