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
#[derive(Clone, Debug)]
pub(super) struct Snapshot {
    key: Hash,
    revision: uuid::Uuid,
    branch: uuid::Uuid,
}
struct Ledger {
    items: HashMap<Target, Arc<str>>,
    compaction_items: HashMap<Target, Arc<str>>,
    compaction_bytes: usize,
    bytes: usize,
    used: Instant,
    revision: uuid::Uuid,
    branch: uuid::Uuid,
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
    fingerprints_for(body, false)
}

pub(super) fn fingerprints_for(body: &Value, compaction: bool) -> Vec<Option<Hash>> {
    let Some(contents) = body.pointer("/request/contents").and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut hash = Sha256::new();
    let mut written = false;
    let mut buffer = Vec::new();
    for field in ["systemInstruction", "tools", "toolConfig"] {
        if compaction && field == "toolConfig" {
            continue;
        }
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
    out.push((written || compaction).then(|| hash.clone().finalize().into()));
    for content in contents {
        let parts = content["parts"]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        if compaction && !parts.is_empty() && parts.iter().all(reasoning_only) {
            out.push(Some(hash.clone().finalize().into()));
            continue;
        }
        for byte in content["role"].as_str().unwrap_or("").trim().bytes() {
            hash.update([byte.to_ascii_lowercase()]);
        }
        hash.update([0]);
        for part in parts {
            if compaction && reasoning_only(part) {
                continue;
            }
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

fn reasoning_only(part: &Value) -> bool {
    let Some(object) = part.as_object() else {
        return false;
    };
    if part["thought"] == true {
        return true;
    }
    part["text"] == ""
        && (object.contains_key("thoughtSignature") || object.contains_key("thought_signature"))
        && object.keys().all(|key| {
            matches!(
                key.as_str(),
                "text" | "thoughtSignature" | "thought_signature"
            )
        })
}

#[derive(Clone, Debug, Default)]
pub(super) struct Accumulator {
    parts: Vec<Value>,
    bytes: usize,
    pub(super) overflow: bool,
}
struct EncodedSize(usize);
impl std::io::Write for EncodedSize {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 = self.0.saturating_add(bytes.len());
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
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
            if let Some(call) = part.get("functionCall") {
                let mut size = EncodedSize(0);
                serde_json::to_writer(&mut size, call).expect("JSON values serialize");
                self.bytes = self.bytes.saturating_add(size.0);
            }
            if self.bytes > MAX_BYTES || self.parts.len() >= MAX_ITEMS {
                self.parts.clear();
                self.overflow = true;
                return;
            }
            if text.is_empty() && signature.is_some() && part.get("functionCall").is_none() {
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
                        && previous.get("functionCall").is_none()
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
            } else if part.get("functionCall").is_some() {
                self.parts.push(part.clone());
            } else {
                self.parts.push(json!({}));
            }
        }
    }
    pub fn finish(&mut self) -> Value {
        json!({"candidates":[{"content":{"role":"model","parts":std::mem::take(&mut self.parts)}}]})
    }
}

pub(super) fn target(part: &Value) -> Option<Hash> {
    if let Some(call) = part.get("functionCall") {
        let mut encoded = Vec::new();
        canonical(call.clone(), &mut encoded);
        return Some(Sha256::digest(&encoded).into());
    }
    if part.get("functionResponse").is_some() {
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
    ) -> Snapshot {
        self.restore_with_mode(body, credential, context, model, now, false)
            .expect("writable replay lookup reserves a generation")
    }

    pub fn restore_compaction(
        &self,
        body: &mut Value,
        credential: &CredentialSnapshot,
        context: &RequestContext,
        model: &str,
        now: Instant,
    ) {
        let _ = self.restore_with_mode(body, credential, context, model, now, true);
    }

    fn restore_with_mode(
        &self,
        body: &mut Value,
        credential: &CredentialSnapshot,
        context: &RequestContext,
        model: &str,
        now: Instant,
        compaction: bool,
    ) -> Option<Snapshot> {
        let hashes = fingerprints(body);
        let compaction_hashes = compaction.then(|| fingerprints_for(body, true));
        let key = ledger_key(credential, context, model);
        let mut ledgers = self.0.lock().unwrap_or_else(|p| p.into_inner());
        if ledgers
            .get(&key)
            .is_some_and(|ledger| now.saturating_duration_since(ledger.used) >= TTL)
        {
            if compaction {
                return None;
            }
            ledgers.remove(&key);
        }
        if !ledgers.contains_key(&key) {
            if compaction {
                return None;
            }
            evict(&mut ledgers);
            ledgers.insert(key, Ledger::empty(now));
        }
        let ledger = ledgers.get_mut(&key).expect("reserved replay ledger");
        ledger.used = now;
        let snapshot = Snapshot {
            key,
            revision: ledger.revision,
            branch: ledger.branch,
        };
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
            let prefix = hashes.get(index).and_then(Option::as_ref);
            let mut occurrences = HashMap::<Hash, usize>::new();
            for part in content["parts"].as_array_mut().into_iter().flatten() {
                let Some(target) = target(part) else {
                    continue;
                };
                let occurrence = occurrences.entry(target).or_default();
                if part.get("thoughtSignature").is_none() && part.get("thought_signature").is_none()
                {
                    let compact = compaction_hashes
                        .as_ref()
                        .and_then(|hashes| hashes.get(index))
                        .and_then(Option::as_ref)
                        .and_then(|prefix| {
                            ledger.compaction_items.get(&(*prefix, target, *occurrence))
                        });
                    if let Some(signature) = compact.or_else(|| {
                        prefix.and_then(|prefix| ledger.items.get(&(*prefix, target, *occurrence)))
                    }) {
                        part["thoughtSignature"] = json!(signature);
                    }
                }
                *occurrence += 1;
            }
        }
        Some(snapshot)
    }

    pub fn publish(
        &self,
        snapshot: &Snapshot,
        body: &Value,
        response: Option<&Value>,
        context: &RequestContext,
        now: Instant,
    ) -> bool {
        let hashes = fingerprints(body);
        let compaction_hashes = matches!(
            context.source_format.as_ref(),
            "openai-response" | "openai-responses" | "codex"
        )
        .then(|| fingerprints_for(body, true));
        let Some(contents) = body.pointer("/request/contents").and_then(Value::as_array) else {
            return false;
        };
        let mut ledger = Ledger::empty(now);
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
                let signature: Arc<str> = signature.into();
                let compact_signature = compaction_hashes
                    .as_ref()
                    .and_then(|hashes| hashes.get(index))
                    .and_then(Option::as_ref)
                    .map(|prefix| (*prefix, signature.clone()));
                ledger.items.insert(key, signature);
                if let Some((prefix, signature)) = compact_signature {
                    let key = (prefix, target, occurrence);
                    let old_bytes = ledger
                        .compaction_items
                        .get(&key)
                        .map_or(0, |value| value.len());
                    if (ledger.compaction_items.len() < MAX_ITEMS
                        || ledger.compaction_items.contains_key(&key))
                        && ledger.compaction_bytes - old_bytes + signature.len() <= MAX_BYTES
                    {
                        ledger.compaction_bytes =
                            ledger.compaction_bytes - old_bytes + signature.len();
                        ledger.compaction_items.insert(key, signature);
                    }
                }
            }
        }
        let mut ledgers = self.0.lock().unwrap_or_else(|p| p.into_inner());
        let Some(current) = ledgers.get(&snapshot.key) else {
            return false;
        };
        let extends_current = current
            .items
            .iter()
            .all(|(key, value)| ledger.items.get(key) == Some(value))
            && current
                .compaction_items
                .iter()
                .all(|(key, value)| ledger.compaction_items.get(key) == Some(value));
        if current.revision != snapshot.revision
            && (current.branch != snapshot.branch || current.items.is_empty() || !extends_current)
        {
            return false;
        }
        if extends_current {
            ledger.branch = snapshot.branch;
        }
        ledgers.insert(snapshot.key, ledger);
        true
    }

    pub fn invalidate(&self, snapshot: &Snapshot, now: Instant) {
        let mut ledgers = self.0.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(current) = ledgers.get_mut(&snapshot.key)
            && current.revision == snapshot.revision
        {
            *current = Ledger::empty(now);
        }
    }

    #[cfg(test)]
    fn remember(
        &self,
        body: &Value,
        response: Option<&Value>,
        credential: &CredentialSnapshot,
        context: &RequestContext,
        model: &str,
        now: Instant,
    ) {
        let snapshot = self.restore(&mut body.clone(), credential, context, model, now);
        self.publish(&snapshot, body, response, context, now);
    }
}

impl Ledger {
    fn empty(now: Instant) -> Self {
        let generation = uuid::Uuid::new_v4();
        Self {
            items: HashMap::new(),
            compaction_items: HashMap::new(),
            compaction_bytes: 0,
            bytes: 0,
            used: now,
            revision: generation,
            branch: generation,
        }
    }
}

fn evict(ledgers: &mut HashMap<Hash, Ledger>) {
    if ledgers.len() >= MAX_LEDGERS {
        let mut oldest: Vec<_> = ledgers
            .iter()
            .map(|(key, ledger)| (*key, ledger.used))
            .collect();
        oldest.sort_unstable_by_key(|(_, used)| *used);
        for (key, _) in oldest.into_iter().take(128) {
            ledgers.remove(&key);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_snapshots_fence_invalidation_and_completed_publication() {
        let index = Index::default();
        let credential = CredentialSnapshot::default();
        let context = context();
        let model = "gemini-2.5-flash";
        let now = Instant::now();
        let request = json!({"request":{"contents":[{"role":"user","parts":[{"text":"hello"}]}]}});
        let response = json!({"candidates":[{"content":{"role":"model","parts":[{"text":"answer","thoughtSignature":"first-signature"}]}}]});
        let initial = index.restore(&mut request.clone(), &credential, &context, model, now);
        index.publish(&initial, &request, Some(&response), &context, now);
        let history = json!({"request":{"contents":[
            {"role":"user","parts":[{"text":"hello"}]},
            {"role":"model","parts":[{"text":"answer"}]},
            {"role":"user","parts":[{"text":"next"}]}
        ]}});
        let mut restored = history.clone();
        let snapshot = index.restore(&mut restored, &credential, &context, model, now);
        assert_eq!(
            restored["request"]["contents"][1]["parts"][0]["thoughtSignature"],
            "first-signature"
        );
        let next = json!({"candidates":[{"content":{"role":"model","parts":[{"text":"second","thoughtSignature":"second-signature"}]}}]});
        index.publish(&snapshot, &restored, Some(&next), &context, now);
        index.invalidate(&snapshot, now);
        let mut replay = history.clone();
        let current = index.restore(&mut replay, &credential, &context, model, now);
        assert_eq!(replay, restored);
        index.invalidate(&current, now);
        index.publish(&snapshot, &restored, Some(&next), &context, now);
        index.publish(&initial, &request, Some(&response), &context, now);
        let mut replay = history.clone();
        index.restore(&mut replay, &credential, &context, model, now);
        assert_eq!(replay, history);
        let mut other = context.clone();
        other.caller_scope = "other-caller".into();
        let independent = index.restore(&mut request.clone(), &credential, &other, model, now);
        index.publish(&independent, &request, Some(&response), &other, now);
        let mut replay = history.clone();
        index.restore(&mut replay, &credential, &other, model, now);
        assert_eq!(replay, restored);
    }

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
            http_log: None,
            plugin_nested_execution: None,
            antigravity_credits: false,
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

    #[test]
    fn compaction_lookup_ignores_private_thoughts_and_disabled_tool_policy_without_writes() {
        let index = Index::default();
        let credential = CredentialSnapshot {
            id: "fixture".into(),
            ..Default::default()
        };
        let context = context();
        let now = Instant::now();
        let mut original = json!({"request":{
            "systemInstruction":{"parts":[{"text":"rules"}]},
            "tools":[{"functionDeclarations":[{"name":"lookup"}]}],
            "toolConfig":{"functionCallingConfig":{"mode":"AUTO"}},
            "contents":[
                {"role":"user","parts":[{"text":"hello"}]},
                {"role":"model","parts":[{"thought":true,"text":"private reasoning","thoughtSignature":"private-signature"}]},
                {"role":"model","parts":[{"functionCall":{"id":"call-1","name":"lookup","args":{}},"thoughtSignature":"historical-signature"}]},
                {"role":"user","parts":[{"functionResponse":{"id":"call-1","name":"lookup","response":{"result":"done"}}}]}
            ]
        }});
        index.remember(
            &original,
            None,
            &credential,
            &context,
            "gemini-2.5-flash",
            now,
        );
        original["request"]["contents"]
            .as_array_mut()
            .unwrap()
            .remove(1);
        original["request"]["contents"][1]["parts"][0]
            .as_object_mut()
            .unwrap()
            .remove("thoughtSignature");
        original["request"]["toolConfig"]["functionCallingConfig"]["mode"] = json!("NONE");
        let mut ordinary = original.clone();
        index.restore(
            &mut ordinary,
            &credential,
            &context,
            "gemini-2.5-flash",
            now,
        );
        assert_eq!(ordinary, original);
        let key = ledger_key(&credential, &context, "gemini-2.5-flash");
        let before = {
            let ledgers = index.0.lock().unwrap();
            let ledger = &ledgers[&key];
            (
                ledger.used,
                ledger.items.len(),
                ledger.compaction_items.len(),
                ledger.bytes,
                ledger.compaction_bytes,
            )
        };
        let mut compact = original.clone();
        index.restore_compaction(
            &mut compact,
            &credential,
            &context,
            "gemini-2.5-flash",
            now + TTL - Duration::from_nanos(1),
        );
        assert_eq!(
            compact["request"]["contents"][1]["parts"][0]["thoughtSignature"],
            "historical-signature"
        );
        let after = {
            let ledgers = index.0.lock().unwrap();
            let ledger = &ledgers[&key];
            (
                ledger.used,
                ledger.items.len(),
                ledger.compaction_items.len(),
                ledger.bytes,
                ledger.compaction_bytes,
            )
        };
        assert_eq!(
            (before.1, before.2, before.3, before.4),
            (after.1, after.2, after.3, after.4)
        );
        assert_eq!(after.0, now + TTL - Duration::from_nanos(1));
        for (path, value) in [
            ("/request/contents/0/parts/0/text", json!("other prompt")),
            (
                "/request/tools/0/functionDeclarations/0/name",
                json!("other tool"),
            ),
            (
                "/request/systemInstruction/parts/0/text",
                json!("other system"),
            ),
        ] {
            let mut changed = original.clone();
            *changed.pointer_mut(path).unwrap() = value;
            let expected = changed.clone();
            index.restore_compaction(&mut changed, &credential, &context, "gemini-2.5-flash", now);
            assert_eq!(changed, expected, "{path}");
        }
        let mut expired = original.clone();
        index.restore_compaction(
            &mut expired,
            &credential,
            &context,
            "gemini-2.5-flash",
            now + TTL * 2,
        );
        assert_eq!(expired, original);
        let empty = Index::default();
        empty.restore_compaction(&mut expired, &credential, &context, "gemini-2.5-flash", now);
        assert!(empty.0.lock().unwrap().is_empty());
    }
}
