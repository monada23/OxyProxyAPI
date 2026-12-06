use super::*;
use sha2::{Digest, Sha256};

const TTL: Duration = Duration::from_secs(3600);
const MAX_LEDGERS: usize = 10240;
const MAX_ITEMS: usize = 4096;
const MAX_BYTES: usize = 16 << 20;

type Hash = [u8; 32];
type Target = (Hash, Hash, usize);
#[derive(Default)]
pub(super) struct Index(Mutex<HashMap<Hash, Ledger>>);
struct Ledger {
    items: HashMap<Target, Arc<str>>,
    bytes: usize,
    used: Instant,
}

fn ledger_key(credential: &CredentialSnapshot, context: &RequestContext, model: &str) -> Hash {
    let mut hash = Sha256::new();
    hash.update(super::replay::scope(credential).as_bytes());
    hash.update([0]);
    for value in [
        &context.caller_scope,
        context.session_id.as_deref().unwrap_or(""),
        model,
    ] {
        hash.update(value.as_bytes());
        hash.update([0]);
    }
    hash.finalize().into()
}

fn canonical(mut value: Value, output: &mut Vec<u8>) {
    value.sort_all_objects();
    output.clear();
    serde_json::to_writer(output, &value).expect("JSON values serialize");
}

pub(super) fn fingerprints(body: &Value) -> Vec<Option<Hash>> {
    let Some(contents) = body.pointer("/request/contents").and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut hash = Sha256::new();
    let mut written = false;
    let mut buffer = Vec::new();
    for field in ["systemInstruction", "tools", "toolConfig"] {
        if let Some(value) = body["request"].get(field) {
            hash.update(b"request.");
            hash.update(field.as_bytes());
            hash.update([0]);
            canonical(value.clone(), &mut buffer);
            hash.update(&buffer);
            hash.update([0]);
            written = true;
        }
    }
    let mut out = Vec::with_capacity(contents.len() + 1);
    out.push(written.then(|| hash.clone().finalize().into()));
    for content in contents {
        for byte in content["role"].as_str().unwrap_or("").trim().bytes() {
            hash.update([byte.to_ascii_lowercase()]);
        }
        hash.update([0]);
        for part in content["parts"].as_array().into_iter().flatten() {
            let mut part = part.clone();
            if let Some(object) = part.as_object_mut() {
                object.remove("thoughtSignature");
                object.remove("thought_signature");
            }
            if let Some(google) = part
                .pointer_mut("/extra_content/google")
                .and_then(Value::as_object_mut)
            {
                google.remove("thought_signature");
            }
            canonical(part, &mut buffer);
            hash.update(&buffer);
            hash.update([0]);
        }
        out.push(Some(hash.clone().finalize().into()));
    }
    out
}

#[derive(Default)]
pub(super) struct Accumulator {
    parts: Vec<Value>,
    bytes: usize,
    overflow: bool,
}
impl Accumulator {
    pub fn push(&mut self, response: &Value) {
        let root = response.get("response").unwrap_or(response);
        for part in root
            .pointer("/candidates/0/content/parts")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            if self.overflow {
                return;
            }
            let signature = part
                .get("thoughtSignature")
                .or_else(|| part.get("thought_signature"))
                .and_then(Value::as_str);
            let text = part["text"].as_str().unwrap_or("");
            self.bytes = self
                .bytes
                .saturating_add(text.len())
                .saturating_add(signature.map_or(0, str::len));
            if self.bytes > MAX_BYTES || self.parts.len() >= MAX_ITEMS {
                self.parts.clear();
                self.overflow = true;
                return;
            }
            if text.is_empty() && signature.is_some() {
                if let Some(previous) = self.parts.last_mut().filter(|previous| {
                    target(previous).is_some()
                        && (part["thought"] != true || previous["thought"] == true)
                }) {
                    previous["thoughtSignature"] = json!(signature);
                    continue;
                }
            }
            if !text.is_empty() && part.get("functionCall").is_none() {
                if let Some(previous) = self.parts.last_mut().filter(|previous| {
                    target(previous).is_some()
                        && (previous["thought"] == true) == (part["thought"] == true)
                        && previous.get("thoughtSignature").is_none()
                        && previous.get("thought_signature").is_none()
                }) {
                    if let Some(Value::String(current)) = previous.get_mut("text") {
                        current.push_str(text);
                    }
                    if let Some(signature) = signature {
                        previous["thoughtSignature"] = json!(signature);
                    }
                    continue;
                }
                self.parts.push(part.clone());
            } else {
                // A non-text part is a boundary, not a target for a detached text signature.
                self.parts.push(json!({}));
            }
        }
    }
    pub fn finish(&mut self) -> Value {
        json!({"candidates":[{"content":{"role":"model","parts":std::mem::take(&mut self.parts)}}]})
    }
}

fn target(part: &Value) -> Option<Hash> {
    if part.get("functionCall").is_some() || part.get("functionResponse").is_some() {
        return None;
    }
    let text = part.get("text")?.as_str()?;
    let kind = if part["thought"] == true {
        "thought"
    } else {
        "text"
    };
    let mut hash = Sha256::new();
    hash.update(kind.as_bytes());
    hash.update([0]);
    hash.update(text.as_bytes());
    Some(hash.finalize().into())
}

impl Index {
    pub fn restore(
        &self,
        body: &mut Value,
        credential: &CredentialSnapshot,
        context: &RequestContext,
        model: &str,
        now: Instant,
    ) {
        let hashes = fingerprints(body);
        let key = ledger_key(credential, context, model);
        let mut ledgers = self.0.lock().unwrap_or_else(|p| p.into_inner());
        let Some(ledger) = ledgers
            .get_mut(&key)
            .filter(|ledger| now.saturating_duration_since(ledger.used) < TTL)
        else {
            return;
        };
        ledger.used = now;
        for (index, content) in body["request"]["contents"]
            .as_array_mut()
            .into_iter()
            .flatten()
            .enumerate()
        {
            if !content["role"]
                .as_str()
                .is_some_and(|role| role.trim().eq_ignore_ascii_case("model"))
            {
                continue;
            }
            let Some(Some(prefix)) = hashes.get(index) else {
                continue;
            };
            let mut occurrences = HashMap::<Hash, usize>::new();
            for part in content["parts"].as_array_mut().into_iter().flatten() {
                let Some(target) = target(part) else {
                    continue;
                };
                let occurrence = occurrences.entry(target).or_default();
                if part.get("thoughtSignature").is_none() && part.get("thought_signature").is_none()
                {
                    if let Some(signature) = ledger.items.get(&(*prefix, target, *occurrence)) {
                        part["thoughtSignature"] = json!(signature);
                    }
                }
                *occurrence += 1;
            }
        }
    }

    pub fn remember(
        &self,
        body: &Value,
        response: Option<&Value>,
        credential: &CredentialSnapshot,
        context: &RequestContext,
        model: &str,
        now: Instant,
    ) {
        let hashes = fingerprints(body);
        let Some(contents) = body.pointer("/request/contents").and_then(Value::as_array) else {
            return;
        };
        let key = ledger_key(credential, context, model);
        let mut ledgers = self.0.lock().unwrap_or_else(|p| p.into_inner());
        ledgers.retain(|_, ledger| now.saturating_duration_since(ledger.used) < TTL);
        if ledgers.len() >= MAX_LEDGERS && !ledgers.contains_key(&key) {
            // Leave headroom, matching the source cache's bounded batch eviction.
            let mut oldest: Vec<_> = ledgers
                .iter()
                .map(|(key, ledger)| (*key, ledger.used))
                .collect();
            oldest.sort_unstable_by_key(|(_, used)| *used);
            for (key, _) in oldest.into_iter().take(128) {
                ledgers.remove(&key);
            }
        }
        let ledger = ledgers.entry(key).or_insert_with(|| Ledger {
            items: HashMap::new(),
            bytes: 0,
            used: now,
        });
        ledger.used = now;
        let response = response.and_then(|response| {
            response
                .get("response")
                .unwrap_or(response)
                .pointer("/candidates/0/content")
        });
        for (index, content) in contents.iter().chain(response).enumerate() {
            if index < contents.len()
                && !content["role"]
                    .as_str()
                    .is_some_and(|role| role.trim().eq_ignore_ascii_case("model"))
            {
                continue;
            }
            let Some(Some(prefix)) = hashes.get(index) else {
                continue;
            };
            let mut occurrences = HashMap::<Hash, usize>::new();
            let parts = content["parts"]
                .as_array()
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            for (part_index, part) in parts.iter().enumerate() {
                let fingerprint = target(part);
                let occurrence = fingerprint.map(|target| {
                    let occurrence = occurrences.entry(target).or_default();
                    let current = *occurrence;
                    *occurrence += 1;
                    (target, current)
                });
                let signature = part
                    .get("thoughtSignature")
                    .or_else(|| part.get("thought_signature"))
                    .and_then(Value::as_str);
                let Some(signature) = signature.filter(|signature| {
                    !signature.is_empty()
                        && *signature != crate::translate::common::signature::GEMINI_BYPASS
                }) else {
                    continue;
                };
                let target = occurrence.or_else(|| {
                    let previous = parts.get(part_index.checked_sub(1)?)?;
                    let target = target(previous)?;
                    Some((target, occurrences.get(&target)?.checked_sub(1)?))
                });
                let Some((target, occurrence)) = target else {
                    continue;
                };
                let key = (*prefix, target, occurrence);
                let old_bytes = ledger.items.get(&key).map_or(0, |value| value.len());
                if ledger.items.len() >= MAX_ITEMS && !ledger.items.contains_key(&key)
                    || ledger.bytes - old_bytes + signature.len() > MAX_BYTES
                {
                    continue;
                }
                ledger.bytes = ledger.bytes - old_bytes + signature.len();
                ledger.items.insert(key, signature.into());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn indexed_context_hashes_match_pinned_go() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/compat/gemini/replay-index.json"
        ))
        .unwrap();
        for case in fixture["cases"].as_array().unwrap() {
            let actual: Vec<_> = fingerprints(&case["input"])
                .into_iter()
                .map(|hash| {
                    hash.map(|hash| {
                        use std::fmt::Write;
                        let mut out = String::with_capacity(64);
                        for byte in hash {
                            write!(&mut out, "{byte:02x}").unwrap();
                        }
                        out
                    })
                    .unwrap_or_default()
                })
                .collect();
            assert_eq!(json!(actual), case["hashes"]);
        }
    }

    fn context() -> RequestContext {
        RequestContext {
            request_id: uuid::Uuid::nil(),
            trace_id: "fixture".into(),
            access: Default::default(),
            client_metadata: Default::default(),
            scope: Default::default(),
            requested_model: "gemini-2.5-flash".into(),
            route: "/v1/responses".into(),
            source_format: "openai-response".into(),
            target_format: "antigravity".into(),
            session_id: Some("session".into()),
            parent_session_id: None,
            execution_session_id: None,
            translation_hooks: None,
            caller_scope: "caller".into(),
            client_key_hash: None,
            request_capture: None,
        }
    }

    #[test]
    fn indexed_restore_matches_go_and_rejects_changed_context_or_scope() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/compat/gemini/replay-index.json"
        ))
        .unwrap();
        let credential = CredentialSnapshot {
            id: "fixture".into(),
            ..Default::default()
        };
        let context = context();
        let now = Instant::now();
        for case in fixture["cases"].as_array().unwrap() {
            let index = Index::default();
            index.remember(
                &case["input"],
                None,
                &credential,
                &context,
                "gemini-2.5-flash",
                now,
            );
            let mut replay = case["replay"].clone();
            index.restore(&mut replay, &credential, &context, "gemini-2.5-flash", now);
            assert_eq!(replay, case["restored"]);
            let mut other = context.clone();
            other.caller_scope = "other".into();
            let mut replay = case["replay"].clone();
            index.restore(&mut replay, &credential, &other, "gemini-2.5-flash", now);
            assert_eq!(replay, case["replay"]);
            other = context.clone();
            other.session_id = Some("other-session".into());
            index.restore(&mut replay, &credential, &other, "gemini-2.5-flash", now);
            assert_eq!(replay, case["replay"]);
            index.restore(
                &mut replay,
                &credential,
                &context,
                "gemini-2.5-flash",
                now + TTL,
            );
            assert_eq!(replay, case["replay"]);
        }
        let index = Index::default();
        let case = &fixture["cases"][1];
        index.remember(
            &case["input"],
            None,
            &credential,
            &context,
            "gemini-2.5-flash",
            now,
        );
        let mut changed = case["replay"].clone();
        changed["request"]["contents"][0]["parts"][0]["text"] = json!("different user prompt");
        let expected = changed.clone();
        index.restore(&mut changed, &credential, &context, "gemini-2.5-flash", now);
        assert_eq!(changed, expected);
    }

    #[test]
    fn stream_text_and_detached_signature_restore_the_complete_segment() {
        let mut accumulator = Accumulator::default();
        for part in [
            json!({"thought":true,"text":"same "}),
            json!({"thought":true,"text":"thought"}),
            json!({"thoughtSignature":"native-signature"}),
        ] {
            accumulator.push(&json!({"candidates":[{"content":{"parts":[part]}}]}));
        }
        let request = json!({"request":{"contents":[{"role":"user","parts":[{"text":"hello"}]}]}});
        let credential = CredentialSnapshot::default();
        let context = context();
        let index = Index::default();
        let now = Instant::now();
        index.remember(
            &request,
            Some(&accumulator.finish()),
            &credential,
            &context,
            "gemini-2.5-flash",
            now,
        );
        let mut replay = request;
        replay["request"]["contents"]
            .as_array_mut()
            .unwrap()
            .push(json!({"role":"model","parts":[{"thought":true,"text":"same thought"}]}));
        index.restore(&mut replay, &credential, &context, "gemini-2.5-flash", now);
        assert_eq!(
            replay["request"]["contents"][1]["parts"][0]["thoughtSignature"],
            "native-signature"
        );
    }
}
