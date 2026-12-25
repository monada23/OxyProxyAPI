//! Caller-scoped Responses instruction baselines, ported from CPA 1c0d1cd5 (MIT).
use super::*;
use serde::{
    Deserialize, Deserializer,
    de::{MapAccess, Visitor},
};
use serde_json::{json, value::RawValue};
use sha2::{Digest, Sha256};
use tokio::time::Instant;

const MARKER: &str = "cpa_session_instructions";
const TTL: Duration = Duration::from_secs(24 * 3600);
const MAX_BYTES: usize = 32 << 10;
const MAX_SESSIONS: usize = 512;

#[derive(Debug)]
struct Entry {
    text: String,
    expires: Instant,
}
#[derive(Default)]
pub(super) struct LocalStore(Mutex<HashMap<String, Entry>>);
pub(crate) struct Store {
    home: Option<Arc<crate::home::HomeClient>>,
    local: Arc<LocalStore>,
}
impl std::fmt::Debug for Store {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CodexSessionInstructions")
    }
}
impl Store {
    pub(super) fn new(home: Option<Arc<crate::home::HomeClient>>, local: Arc<LocalStore>) -> Self {
        Self { home, local }
    }
    async fn load(
        &self,
        key: &str,
        candidate: &str,
        cancel: &CancellationToken,
    ) -> Result<String, ExecutionError> {
        if cancel.is_cancelled() {
            return Err(cancelled());
        }
        if let Some(home) = &self.home {
            if !candidate.is_empty()
                && home
                    .kv_set(
                        key,
                        candidate.as_bytes(),
                        crate::runtime::kv::SetOptions {
                            ex: TTL,
                            nx: true,
                            ..Default::default()
                        },
                        cancel,
                    )
                    .await
                    .map_err(storage)?
            {
                return Ok(candidate.to_owned());
            }
            let raw = home
                .kv_get(key, cancel)
                .await
                .map_err(storage)?
                .ok_or_else(missing)?;
            let text = std::str::from_utf8(&raw).map_err(storage)?;
            if text.is_empty() || text.len() > MAX_BYTES {
                return Err(storage("invalid baseline"));
            }
            return Ok(text.to_owned());
        }
        let mut entries = self.local.0.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        if let Some(entry) = entries.get(key).filter(|entry| now < entry.expires) {
            return Ok(entry.text.clone());
        }
        entries.remove(key);
        if candidate.is_empty() {
            return Err(missing());
        }
        if entries.len() >= MAX_SESSIONS {
            entries.retain(|_, entry| now < entry.expires);
            if entries.len() >= MAX_SESSIONS {
                return Err(storage("session capacity exhausted"));
            }
        }
        entries.insert(
            key.to_owned(),
            Entry {
                text: candidate.to_owned(),
                expires: now + TTL,
            },
        );
        Ok(candidate.to_owned())
    }
    /// Called after built-in transformations, before configured payload rules.
    pub(crate) async fn prepare(
        &self,
        body: &mut Value,
        request: &ExecutionRequest,
        context: &RequestContext,
        readonly: bool,
        cancel: &CancellationToken,
    ) -> Result<Turn, ExecutionError> {
        let source = request.source_format.as_ref();
        strip(body, source);
        if source != "openai-response" || readonly {
            return Ok(Turn::default());
        }
        let fields: Fields = serde_json::from_slice(&request.payload).map_err(|_| invalid())?;
        let raw: Value = serde_json::from_slice(&request.payload).map_err(|_| invalid())?;
        let mut markers = Vec::new();
        let mut metadata_count = 0;
        for (name, value) in &fields.0 {
            if name == "client_metadata" {
                metadata_count += 1;
                if let Ok(metadata) = serde_json::from_str::<Fields>(value.get()) {
                    for (name, value) in metadata.0 {
                        if name == MARKER {
                            markers.push(value);
                        }
                    }
                }
            }
        }
        if markers.len() > 1 || (!markers.is_empty() && metadata_count > 1) {
            return Err(invalid());
        }
        let mode: Option<String> = markers
            .first()
            .map(|value| serde_json::from_str(value.get()).map_err(|_| mode_error()))
            .transpose()?;
        if mode
            .as_deref()
            .is_some_and(|value| value != "start" && value != "reuse")
        {
            return Err(mode_error());
        }
        let key = instruction_key(request, context);
        let kind = raw["type"].as_str().unwrap_or("").trim();
        let parent = raw["previous_response_id"]
            .as_str()
            .unwrap_or("")
            .trim()
            .to_owned();
        let incremental = !parent.is_empty() || kind == "response.append";
        let mut turn = Turn {
            key: key.unwrap_or_default(),
            parent,
            incremental,
            ..Default::default()
        };
        if mode.is_none() && (!incremental || turn.key.is_empty()) {
            return Ok(turn);
        }
        if !matches!(kind, "" | "response.create" | "response.append")
            || raw.get("type").is_some_and(|v| !v.is_string())
            || raw
                .get("previous_response_id")
                .is_some_and(|v| !v.is_string())
            || !fields.unique(&["type", "previous_response_id", "instructions", "input"])
        {
            return Err(invalid());
        }
        if !incremental && !request.original_payload.is_empty() {
            let original: Value =
                serde_json::from_slice(&request.original_payload).map_err(|_| invalid())?;
            if original["previous_response_id"]
                .as_str()
                .is_some_and(|v| !v.trim().is_empty())
                || original["type"] == "response.append"
            {
                return Err(replay());
            }
        }
        if turn.key.is_empty() {
            return Err(request_error(
                StatusCode::BAD_REQUEST,
                "session instructions require an authenticated caller and an explicit session ID header",
            ));
        }
        let current = match raw.get("instructions") {
            None | Some(Value::Null) => "",
            Some(Value::String(value)) if value.len() <= MAX_BYTES => value,
            _ => {
                return Err(request_error(
                    StatusCode::BAD_REQUEST,
                    "instructions must be a string of at most 32 KiB or null in session instructions mode",
                ));
            }
        };
        if !incremental && body.get("input").is_some_and(|v| !v.is_array()) {
            return Err(request_error(
                StatusCode::BAD_REQUEST,
                "session instructions require Responses string or array input",
            ));
        }
        let candidate = if mode.as_deref() == Some("start") && !incremental {
            current
        } else {
            ""
        };
        let baseline = match self.load(&turn.key, candidate, cancel).await {
            Ok(baseline) => baseline,
            Err(error) if mode.is_none() && error.status == StatusCode::CONFLICT => {
                return Ok(turn);
            }
            Err(error)
                if mode.as_deref() == Some("start")
                    && candidate.is_empty()
                    && error.status == StatusCode::CONFLICT =>
            {
                return Err(request_error(
                    StatusCode::BAD_REQUEST,
                    "session instructions start requires non-empty instructions to establish a baseline",
                ));
            }
            Err(error) => return Err(error),
        };
        turn.managed = true;
        turn.digest = hash(&baseline);
        body["instructions"] = json!(if current == baseline { "" } else { current });
        if !incremental && !prefix(body.pointer("/input/0"), &turn.digest) {
            let input = body
                .as_object_mut()
                .ok_or_else(invalid)?
                .entry("input")
                .or_insert_with(|| json!([]));
            input.as_array_mut().ok_or_else(invalid)?.insert(0, json!({"type":"message","role":"developer","content":[{"type":"input_text","text":baseline}]}));
        }
        Ok(turn)
    }
}

pub(crate) fn strip(body: &mut Value, source: &str) {
    if source == "openai-response" {
        if let Some(metadata) = body
            .get_mut("client_metadata")
            .and_then(Value::as_object_mut)
        {
            metadata.remove(MARKER);
        }
    }
}
pub(crate) fn validate_final(body: &Value, source: &str) -> Result<(), ExecutionError> {
    if source == "openai-response"
        && body
            .get("client_metadata")
            .and_then(|v| v.get(MARKER))
            .is_some()
    {
        return Err(request_error(
            StatusCode::BAD_REQUEST,
            "outbound payload contains the reserved session instructions marker",
        ));
    }
    Ok(())
}
fn instruction_key(request: &ExecutionRequest, context: &RequestContext) -> Option<String> {
    let caller = context.caller_scope.trim();
    if caller.is_empty() || caller.len() > 256 {
        return None;
    }
    let mut session: Option<&str> = None;
    for name in ["session-id", "session_id", "x-session-id"] {
        for value in request.headers.get_all(name) {
            let value = crate::scheduler::normalize_explicit_id(value.to_str().ok()?)?;
            if session.is_some_and(|old| old != value) {
                return None;
            }
            session = Some(value);
        }
    }
    Some(format!(
        "cpa:codex:session-instructions:v1:{}:{}",
        hash(caller),
        hash(session?)
    ))
}
fn hash(text: &str) -> String {
    format!("{:x}", Sha256::digest(text.as_bytes()))
}
fn missing() -> ExecutionError {
    request_error(
        StatusCode::CONFLICT,
        "session instructions are missing or expired; use start with full input and a new session ID",
    )
}
fn storage(error: impl std::fmt::Display) -> ExecutionError {
    request_error(
        StatusCode::SERVICE_UNAVAILABLE,
        format!("session instructions storage is unavailable: {error}"),
    )
}
fn invalid() -> ExecutionError {
    request_error(
        StatusCode::BAD_REQUEST,
        "invalid session instructions payload",
    )
}
fn mode_error() -> ExecutionError {
    request_error(
        StatusCode::BAD_REQUEST,
        "cpa_session_instructions must be start or reuse",
    )
}
fn replay() -> ExecutionError {
    request_error(
        StatusCode::CONFLICT,
        "upstream websocket replay requires full context",
    )
}
fn prefix(item: Option<&Value>, digest: &str) -> bool {
    let Some(item) = item else {
        return false;
    };
    if item.get("type").is_some_and(|v| v != "message") || item["role"] != "developer" {
        return false;
    }
    let content = &item["content"];
    let text = if let Some(parts) = content.as_array() {
        if parts.len() != 1 || parts[0]["type"] != "input_text" {
            return false;
        }
        parts[0]["text"].as_str()
    } else {
        content.as_str()
    };
    text.is_some_and(|text| hash(text) == digest)
}

#[derive(Clone, Debug, Default)]
pub(crate) struct Turn {
    key: String,
    digest: String,
    parent: String,
    incremental: bool,
    managed: bool,
}
impl Turn {
    pub(crate) fn managed(&self) -> bool {
        self.managed
    }
    pub(crate) fn incremental(&self) -> bool {
        self.incremental
    }
    pub(crate) fn check_final(&mut self, body: &Value) -> Result<(), ExecutionError> {
        if !self.managed {
            return Ok(());
        }
        if body["previous_response_id"].as_str().unwrap_or("") != self.parent {
            return Err(replay());
        }
        if !self.incremental && !prefix(body.pointer("/input/0"), &self.digest) {
            self.digest.clear();
        }
        Ok(())
    }
    pub(crate) fn check_http(&self) -> Result<(), ExecutionError> {
        if self.managed && self.incremental {
            Err(replay())
        } else {
            Ok(())
        }
    }
    pub(crate) fn allows_control(
        &self,
        request: &ExecutionRequest,
        context: &RequestContext,
    ) -> bool {
        !self.managed || instruction_key(request, context).as_deref() == Some(self.key.as_str())
    }
}
#[derive(Clone, Debug)]
struct Parent {
    socket: u64,
    id: String,
    key: String,
    digest: String,
    managed: bool,
}
#[derive(Debug, Default)]
struct Proof {
    armed: bool,
    serial: u64,
    last: Option<Parent>,
}
/// Each physical upstream connection has a unique ID; logical sessions may reconnect.
#[derive(Clone, Debug, Default)]
pub(crate) struct Chain(Arc<Mutex<Proof>>);
impl Chain {
    pub(crate) fn sent(
        &self,
        socket: u64,
        turn: &Turn,
        body: &mut Value,
    ) -> Result<Receipt, ExecutionError> {
        let mut proof = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let mut sent = Parent {
            socket,
            id: String::new(),
            key: turn.key.clone(),
            digest: turn.digest.clone(),
            managed: turn.managed,
        };
        let mut parent = body["previous_response_id"]
            .as_str()
            .unwrap_or("")
            .trim()
            .to_owned();
        let incremental =
            !parent.is_empty() || body["type"] == "response.append" || turn.incremental;
        if (proof.armed || turn.managed) && incremental {
            let last = proof
                .last
                .as_ref()
                .filter(|last| last.socket == socket)
                .ok_or_else(replay)?;
            if parent.is_empty() {
                parent.clone_from(&last.id);
            }
            if parent.is_empty()
                || parent != last.id
                || last.key != turn.key
                || (last.managed && (last.digest.is_empty() || turn.digest != last.digest))
                || (turn.managed && !last.managed)
            {
                return Err(replay());
            }
            if last.managed {
                sent.managed = true;
                sent.digest.clone_from(&last.digest);
            }
            body["previous_response_id"] = json!(parent);
        }
        if !proof.armed && !turn.managed {
            return Ok(Receipt::default());
        }
        proof.armed = true;
        proof.serial += 1;
        proof.last = None;
        Ok(Receipt {
            chain: Some(self.clone()),
            serial: proof.serial,
            sent: Some(sent),
            parent,
            invalid: false,
        })
    }
}
#[derive(Debug, Default)]
pub(crate) struct Receipt {
    chain: Option<Chain>,
    serial: u64,
    sent: Option<Parent>,
    parent: String,
    invalid: bool,
}
impl Receipt {
    pub(crate) fn observe(&mut self, event: &Value) {
        if self.invalid {
            return;
        }
        let (Some(chain), Some(sent)) = (&self.chain, &mut self.sent) else {
            return;
        };
        let response = &event["response"];
        let id = response["id"].as_str().unwrap_or("");
        let parent_matches = response
            .get("previous_response_id")
            .is_none_or(|v| v.as_str() == Some(&self.parent));
        match event["type"].as_str().unwrap_or("") {
            "response.created" => {
                if !sent.id.is_empty() || id.is_empty() || id.len() > 256 || !parent_matches {
                    self.invalid = true;
                    return;
                }
                sent.id = id.to_owned();
            }
            "response.completed" | "response.done" => {
                if sent.id.is_empty()
                    || sent.id != id
                    || !parent_matches
                    || response
                        .get("status")
                        .is_some_and(|v| !matches!(v.as_str().unwrap_or(""), "" | "completed"))
                {
                    return;
                }
                let mut proof = chain.0.lock().unwrap_or_else(|e| e.into_inner());
                if proof.serial == self.serial {
                    proof.last = Some(sent.clone());
                }
            }
            _ => {}
        }
    }
}

// Keep duplicate reserved fields visible until the session contract is validated.
struct Fields(Vec<(String, Box<RawValue>)>);
impl Fields {
    fn unique(&self, names: &[&str]) -> bool {
        names.iter().all(|name| {
            self.0
                .iter()
                .filter(|(key, _)| key.as_str() == *name)
                .count()
                <= 1
        })
    }
}
impl<'de> Deserialize<'de> for Fields {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct FieldsVisitor;
        impl<'de> Visitor<'de> for FieldsVisitor {
            type Value = Fields;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a JSON object")
            }
            fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Fields, M::Error> {
                let mut fields = Vec::new();
                while let Some(entry) = map.next_entry()? {
                    fields.push(entry);
                }
                Ok(Fields(fields))
            }
        }
        deserializer.deserialize_map(FieldsVisitor)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn turn(parent: &str) -> Turn {
        Turn {
            key: "caller/session".into(),
            digest: hash("baseline"),
            parent: parent.into(),
            incremental: !parent.is_empty(),
            managed: true,
        }
    }
    fn event(kind: &str, id: &str, parent: &str) -> Value {
        json!({"type":kind,"response":{"id":id,"status":"completed","previous_response_id":parent}})
    }
    #[test]
    fn continuation_requires_correlated_success_on_same_physical_socket_and_branch() {
        let chain = Chain::default();
        let mut first = chain.sent(41, &turn(""), &mut json!({"input":[]})).unwrap();
        first.observe(&event("response.created", "one", ""));
        first.observe(&event("response.completed", "one", ""));
        assert!(
            chain
                .sent(42, &turn("one"), &mut json!({"previous_response_id":"one"}))
                .is_err()
        );
        let mut other = turn("one");
        other.key = "other-caller/session".into();
        assert!(
            chain
                .sent(41, &other, &mut json!({"previous_response_id":"one"}))
                .is_err()
        );
        assert!(
            chain
                .sent(
                    41,
                    &turn("old-branch"),
                    &mut json!({"previous_response_id":"old-branch"})
                )
                .is_err()
        );
        let mut second = chain
            .sent(41, &turn("one"), &mut json!({"previous_response_id":"one"}))
            .unwrap();
        first.observe(&event("response.completed", "one", ""));
        assert!(
            chain
                .sent(41, &turn("one"), &mut json!({"previous_response_id":"one"}))
                .is_err()
        );
        second.observe(&event("response.created", "two", "one"));
        second.observe(&event("response.done", "two", "one"));
        assert!(
            chain
                .sent(41, &turn("two"), &mut json!({"previous_response_id":"two"}))
                .is_ok()
        );
    }
    #[test]
    fn uncorrelated_or_incomplete_terminal_never_proves_parent() {
        for created in [false, true] {
            let chain = Chain::default();
            let mut receipt = chain.sent(1, &turn(""), &mut json!({})).unwrap();
            if created {
                receipt.observe(&event("response.created", "one", "wrong-parent"));
            }
            receipt.observe(&event("response.completed", "one", ""));
            assert!(
                chain
                    .sent(1, &turn("one"), &mut json!({"previous_response_id":"one"}))
                    .is_err()
            );
        }
        let chain = Chain::default();
        let mut receipt = chain.sent(1, &turn(""), &mut json!({})).unwrap();
        receipt.observe(&event("response.created", "one", ""));
        receipt.observe(&event("response.incomplete", "one", ""));
        assert!(
            chain
                .sent(1, &turn("one"), &mut json!({"previous_response_id":"one"}))
                .is_err()
        );
    }
    #[test]
    fn configured_prefix_removal_and_missing_baseline_disable_continuation_proof() {
        let mut start = turn("");
        start.check_final(&json!({"input":[]})).unwrap();
        let chain = Chain::default();
        let mut receipt = chain.sent(1, &start, &mut json!({})).unwrap();
        receipt.observe(&event("response.created", "one", ""));
        receipt.observe(&event("response.completed", "one", ""));
        assert!(
            chain
                .sent(1, &turn("one"), &mut json!({"previous_response_id":"one"}))
                .is_err()
        );
        assert!(turn("one").check_http().is_err());
    }
}
