use super::*;
use crate::translate::common::signature;
use sha2::{Digest, Sha256};

#[derive(Default)]
pub(super) struct Replay {
    pub(super) signatures: Arc<signature::SignatureCache>,
    owners: Mutex<HashMap<[u8; 32], (String, Instant)>>,
    pub index: super::replay_index::Index,
    pending: Mutex<HashMap<[u8; 32], (Instant, Instant, Turn)>>,
}
pub(super) fn scope(credential: &CredentialSnapshot) -> String {
    format!(
        "{}\0{}\0{}\0{}",
        credential.id,
        credential.registration_epoch,
        meta(credential, "grant_scope"),
        meta(credential, "refresh_token")
    )
}

#[derive(Clone)]
pub(super) struct Turn {
    state: Arc<PreparedState>,
    pub accumulator: super::replay_index::Accumulator,
    tokens: Vec<[u8; 32]>,
}

fn pending_key(state: &PreparedState, context: &RequestContext, token: &str) -> [u8; 32] {
    let mut hash = Sha256::new();
    let owner = if state.home_replay.is_some() {
        super::replay_home::signature_scope(&state.credential)
    } else {
        scope(&state.credential)
    };
    for value in [
        owner.as_str(),
        context.caller_scope.as_ref(),
        context.requested_model.as_ref(),
        token.trim(),
    ] {
        hash.update(value.as_bytes());
        hash.update([0]);
    }
    hash.finalize().into()
}

impl Replay {
    pub(super) fn with_signatures(signatures: Arc<signature::SignatureCache>) -> Self {
        Self {
            signatures,
            ..Default::default()
        }
    }
    pub fn turn(&self, state: &Arc<PreparedState>, context: &RequestContext) -> Turn {
        if let Some(token) = state
            .canonical_body
            .pointer("/request/continuationToken")
            .or_else(|| state.canonical_body.pointer("/request/continuation_token"))
            .or_else(|| state.canonical_body.get("continuationToken"))
            .and_then(Value::as_str)
            .filter(|token| !token.trim().is_empty())
        {
            let key = pending_key(state, context, token);
            let now = Instant::now();
            let mut pending = self.pending.lock().unwrap_or_else(|p| p.into_inner());
            pending.retain(|_, (created, _, _)| {
                now.saturating_duration_since(*created) < Duration::from_secs(1800)
            });
            if let Some((_, used, turn)) = pending.get_mut(&key) {
                *used = now;
                let mut turn = turn.clone();
                if !turn.tokens.contains(&key) {
                    turn.tokens.push(key);
                }
                return turn;
            }
        }
        Turn {
            state: state.clone(),
            accumulator: Default::default(),
            tokens: Vec::new(),
        }
    }

    pub fn handoff(
        &self,
        state: &PreparedState,
        context: &RequestContext,
        token: &str,
        turn: &mut Turn,
    ) {
        if turn.accumulator.overflow
            || turn.state.local_replay.is_none() && turn.state.home_replay.is_none()
        {
            return;
        }
        let key = pending_key(state, context, token);
        let now = Instant::now();
        let mut pending = self.pending.lock().unwrap_or_else(|p| p.into_inner());
        pending.retain(|_, (created, _, _)| {
            now.saturating_duration_since(*created) < Duration::from_secs(1800)
        });
        if !pending.contains_key(&key) && pending.len() >= 256 {
            if let Some(oldest) = pending
                .iter()
                .min_by_key(|(_, (_, used, _))| *used)
                .map(|(key, _)| *key)
            {
                pending.remove(&oldest);
            }
        }
        if !turn.tokens.contains(&key) {
            if turn.tokens.len() == 256 {
                turn.tokens.remove(0);
            }
            turn.tokens.push(key);
        }
        pending.insert(key, (now, now, turn.clone()));
    }
}

impl AntigravityProvider {
    pub(super) async fn publish_replay(
        &self,
        turn: &mut Turn,
        context: &RequestContext,
        cancel: &CancellationToken,
    ) {
        if turn.accumulator.overflow {
            return;
        }
        let response = turn.accumulator.finish();
        let committed = if let Some(snapshot) = &turn.state.local_replay {
            self.replay.index.publish(
                snapshot,
                &turn.state.canonical_body,
                Some(&response),
                context,
                Instant::now(),
            )
        } else if let (Some(snapshot), Some(home)) = (&turn.state.home_replay, self.home.as_deref())
        {
            snapshot
                .publish(home, &turn.state.canonical_body, &response, context, cancel)
                .await
                .unwrap_or(false)
        } else {
            false
        };
        if committed {
            let mut pending = self
                .replay
                .pending
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            for token in &turn.tokens {
                pending.remove(token);
            }
        }
    }
}
impl Replay {
    async fn owns(
        &self,
        scope: &str,
        raw: &str,
        home: Option<&crate::home::HomeClient>,
        cancel: &CancellationToken,
    ) -> bool {
        if raw == signature::GEMINI_BYPASS {
            return false;
        }
        let hash: [u8; 32] = Sha256::digest(raw.as_bytes()).into();
        let owner = format!("{:x}", Sha256::digest(scope.as_bytes()));
        if let Some(home) = home {
            let key = format!("cpa:ag:sigown:v1:{:x}", Sha256::digest(raw.as_bytes()));
            return matches!(home.kv_get(&key,cancel).await,Ok(Some(value)) if value.as_ref()==owner.as_bytes())
                && home
                    .kv_cas(
                        &key,
                        Some(owner.as_bytes()),
                        owner.as_bytes(),
                        self.signatures.ttl(),
                        cancel,
                    )
                    .await
                    .unwrap_or(false);
        }
        self.owners
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&hash)
            .is_some_and(|(known, until)| known == &owner && *until > Instant::now())
    }
    pub async fn scrub(
        &self,
        body: &mut Value,
        credential: &CredentialSnapshot,
        model: &str,
        home: Option<&crate::home::HomeClient>,
        cancel: &CancellationToken,
        context: &RequestContext,
    ) -> Result<Option<super::replay_index::Snapshot>, ExecutionError> {
        self.scrub_with_mode(body, credential, model, home, cancel, context, false)
            .await
    }

    pub async fn scrub_compaction(
        &self,
        body: &mut Value,
        credential: &CredentialSnapshot,
        model: &str,
        home: Option<&crate::home::HomeClient>,
        cancel: &CancellationToken,
        context: &RequestContext,
    ) -> Result<(), ExecutionError> {
        self.scrub_with_mode(body, credential, model, home, cancel, context, true)
            .await
            .map(|_| ())
    }

    async fn scrub_with_mode(
        &self,
        body: &mut Value,
        credential: &CredentialSnapshot,
        model: &str,
        home: Option<&crate::home::HomeClient>,
        cancel: &CancellationToken,
        context: &RequestContext,
        compaction: bool,
    ) -> Result<Option<super::replay_index::Snapshot>, ExecutionError> {
        let owner = if home.is_some() {
            super::replay_home::signature_scope(credential)
        } else {
            scope(credential)
        };
        let snapshot = if home.is_none() {
            if compaction {
                self.index
                    .restore_compaction(body, credential, context, model, Instant::now());
                None
            } else {
                Some(
                    self.index
                        .restore(body, credential, context, model, Instant::now()),
                )
            }
        } else {
            None
        };
        for turn in body["request"]["contents"]
            .as_array_mut()
            .into_iter()
            .flatten()
        {
            for part in turn["parts"].as_array_mut().into_iter().flatten() {
                let raw = part
                    .get("thoughtSignature")
                    .or_else(|| part.get("thought_signature"))
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                if let Some(raw) = raw {
                    let raw = raw
                        .split_once('#')
                        .map_or(raw.as_str(), |(_, payload)| payload)
                        .trim();
                    let valid = if model.to_lowercase().contains("claude") {
                        signature::normalize_claude_antigravity(raw).ok()
                    } else {
                        signature::normalize_gemini(raw, false, signature::BlockKind::ModelPart)
                    };
                    let valid = if let Some(valid) = valid {
                        if self.owns(&owner, &valid, home, cancel).await {
                            Some(valid)
                        } else {
                            None
                        }
                    } else {
                        None
                    };
                    let object = part.as_object_mut().expect("signature is an object field");
                    object.remove("thought_signature");
                    object.remove("thoughtSignature");
                    if let Some(valid) = valid {
                        object.insert("thoughtSignature".into(), json!(valid));
                    }
                }
            }
            if let Some(parts) = turn["parts"].as_array_mut() {
                parts.retain(|p| p["thought"] != true || p.get("thoughtSignature").is_some());
            }
        }
        normalize_gemini_function_response_roles(body, model);
        repair_gemini_replay(body, model);
        if cancel.is_cancelled() {
            return Err(cancelled());
        }
        Ok(snapshot)
    }
    pub async fn observe(
        &self,
        response: &Value,
        credential: &CredentialSnapshot,
        _model: &str,
        home: Option<&crate::home::HomeClient>,
        cancel: &CancellationToken,
    ) {
        let root = response.get("response").unwrap_or(response);
        let scope = if home.is_some() {
            super::replay_home::signature_scope(credential)
        } else {
            scope(credential)
        };
        let owner = format!("{:x}", Sha256::digest(scope.as_bytes()));
        for candidate in root["candidates"].as_array().into_iter().flatten() {
            for part in candidate["content"]["parts"]
                .as_array()
                .into_iter()
                .flatten()
            {
                let Some(raw) = part
                    .get("thoughtSignature")
                    .or_else(|| part.get("thought_signature"))
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty() && *s != signature::GEMINI_BYPASS)
                else {
                    continue;
                };
                let raw = raw.split_once('#').map_or(raw, |(_, s)| s).trim();
                let hash: [u8; 32] = Sha256::digest(raw.as_bytes()).into();
                if let Some(home) = home {
                    let key = format!("cpa:ag:sigown:v1:{:x}", Sha256::digest(raw.as_bytes()));
                    let options = crate::runtime::kv::SetOptions {
                        px: self.signatures.ttl(),
                        nx: true,
                        ..Default::default()
                    };
                    let _ = home.kv_set(&key, owner.as_bytes(), options, cancel).await;
                } else {
                    let mut owners = self.owners.lock().unwrap_or_else(|p| p.into_inner());
                    owners.retain(|_, (_, until)| *until > Instant::now());
                    if owners.len() >= 16384 {
                        if let Some(oldest) = owners
                            .iter()
                            .min_by_key(|(_, (_, until))| *until)
                            .map(|(k, _)| *k)
                        {
                            owners.remove(&oldest);
                        }
                    }
                    let entry = owners
                        .entry(hash)
                        .or_insert_with(|| (owner.clone(), Instant::now() + self.signatures.ttl()));
                    if entry.0 == owner {
                        entry.1 = Instant::now() + self.signatures.ttl();
                    }
                }
            }
        }
    }
}

fn normalize_gemini_function_response_roles(body: &mut Value, model: &str) {
    let lower = model.to_ascii_lowercase();
    if signature::provider_for_model(model) == signature::Provider::Claude
        || !["gemini", "flash", "agent"]
            .iter()
            .any(|name| lower.contains(name))
    {
        return;
    }
    let mut function_names = HashMap::<String, String>::new();
    for content in body
        .pointer("/request/contents")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        for part in content["parts"].as_array().into_iter().flatten() {
            let call = &part["functionCall"];
            let id = call["id"].as_str().unwrap_or_default().trim();
            let name = call["name"].as_str().unwrap_or_default().trim();
            if !id.is_empty() && !name.is_empty() && name != "unknown" {
                function_names.insert(id.to_owned(), name.to_owned());
            }
        }
    }
    let Some(contents) = body
        .pointer_mut("/request/contents")
        .and_then(Value::as_array_mut)
    else {
        return;
    };
    let mut pending = Vec::<(String, String)>::new();
    for content in contents {
        let Some(parts) = content.get_mut("parts").and_then(Value::as_array_mut) else {
            pending.clear();
            continue;
        };
        let mut calls = Vec::new();
        let mut responses = Vec::new();
        let mut other = Vec::new();
        for (index, part) in parts.iter_mut().enumerate() {
            if let Some(call) = part.get("functionCall") {
                calls.push((
                    call["id"].as_str().unwrap_or_default().to_owned(),
                    call["name"].as_str().unwrap_or_default().to_owned(),
                ));
            } else if let Some(response) = part.get_mut("functionResponse") {
                let id = response["id"]
                    .as_str()
                    .unwrap_or_default()
                    .trim()
                    .to_owned();
                let mut name = response["name"].as_str().unwrap_or_default().to_owned();
                if !id.is_empty()
                    && (name.is_empty() || name == "unknown")
                    && let Some(repaired) = function_names.get(&id)
                {
                    name.clone_from(repaired);
                    response["name"] = json!(repaired);
                }
                responses.push((index, id, name));
            } else {
                other.push(index);
            }
        }
        if parts.is_empty() {
            pending.clear();
            continue;
        }
        if !calls.is_empty() && responses.is_empty() {
            pending = calls;
            continue;
        }
        if responses.is_empty() {
            if !other.is_empty() {
                pending.clear();
            }
            continue;
        }
        if !calls.is_empty() {
            pending.clear();
            continue;
        }
        if !pending.is_empty() {
            let mut used = vec![false; responses.len()];
            let mut ordered = Vec::with_capacity(parts.len());
            for (call_id, call_name) in &pending {
                if let Some((response_index, (part_index, _, _))) = responses
                    .iter()
                    .enumerate()
                    .find(|(response_index, (_, id, name))| {
                        !used[*response_index]
                            && ((!call_id.is_empty() && id == call_id)
                                || (call_id.is_empty()
                                    && !call_name.is_empty()
                                    && name == call_name))
                    })
                {
                    used[response_index] = true;
                    ordered.push(parts[*part_index].clone());
                }
            }
            for (response_index, (part_index, _, _)) in responses.iter().enumerate() {
                if !used[response_index] {
                    ordered.push(parts[*part_index].clone());
                }
            }
            ordered.extend(other.iter().map(|index| parts[*index].clone()));
            if ordered.len() == parts.len() {
                *parts = ordered;
            }
        }
        pending.clear();
        if other.is_empty() && content["role"] != "model" {
            content["role"] = json!("model");
        }
    }
}

// Match the native executor's post-lookup degradation and Gemini turn boundaries.
fn repair_gemini_replay(body: &mut Value, model: &str) {
    let claude = signature::provider_for_model(model) == signature::Provider::Claude;
    let continuation = [
        "/request/continuationToken",
        "/request/continuation_token",
        "/continuationToken",
        "/continuation_token",
    ]
    .iter()
    .any(|path| {
        body.pointer(path)
            .and_then(Value::as_str)
            .is_some_and(|token| !token.trim().is_empty())
    });
    if claude || continuation {
        return;
    }
    let lower = model.to_ascii_lowercase();
    let replay_model = ["gemini", "flash", "agent"]
        .iter()
        .any(|name| lower.contains(name));
    let Some(contents) = body
        .pointer_mut("/request/contents")
        .and_then(Value::as_array_mut)
    else {
        return;
    };
    if replay_model {
        for turn in contents.iter_mut() {
            let model_turn = turn["role"]
                .as_str()
                .is_some_and(|role| role.trim().eq_ignore_ascii_case("model"));
            let mut seen_call = false;
            for part in turn["parts"].as_array_mut().into_iter().flatten() {
                let call = part.get("functionCall").is_some();
                let first = call && !seen_call;
                seen_call |= call;
                let key = if call {
                    "functionCall"
                } else {
                    "functionResponse"
                };
                let id = part[key]["id"].as_str().unwrap_or_default().trim();
                if id.strip_prefix("cpa_gemini_").is_some_and(|digest| {
                    digest.len() == 32 && digest.bytes().all(|ch| ch.is_ascii_hexdigit())
                }) {
                    let digest = Sha256::digest(format!("antigravity-degraded-tool-call\0{id}"));
                    use std::fmt::Write;
                    let mut synthetic = String::with_capacity(17);
                    synthetic.push_str("call_");
                    for byte in &digest[..6] {
                        write!(&mut synthetic, "{byte:02x}").unwrap();
                    }
                    part[key]["id"] = json!(synthetic);
                    if call
                        && part["thoughtSignature"]
                            .as_str()
                            .is_some_and(|raw| !raw.is_empty())
                    {
                        if first {
                            part["thoughtSignature"] = json!(signature::GEMINI_BYPASS);
                        } else {
                            part.as_object_mut().unwrap().remove("thoughtSignature");
                        }
                    }
                }
                if model_turn
                    && first
                    && [
                        "/thoughtSignature",
                        "/thought_signature",
                        "/extra_content/google/thought_signature",
                    ]
                    .iter()
                    .all(|path| {
                        part.pointer(path)
                            .and_then(Value::as_str)
                            .is_none_or(|raw| raw.trim().is_empty())
                    })
                {
                    part["thoughtSignature"] = json!(signature::GEMINI_BYPASS);
                }
            }
        }
    }
    while contents.len() > 1
        && contents.last().is_some_and(|turn| {
            matches!(turn["role"].as_str(), Some("model" | "assistant"))
                && turn["parts"].as_array().is_some_and(|parts| {
                    !parts.is_empty() && parts.iter().all(|part| part["thought"] == true)
                })
        })
    {
        contents.pop();
    }
    if contents
        .first()
        .is_some_and(|turn| matches!(turn["role"].as_str(), Some("model" | "assistant")))
    {
        contents.insert(0, json!({"role":"user","parts":[{"text":""}]}));
    }
    if let Some(last) = contents
        .last()
        .filter(|turn| matches!(turn["role"].as_str(), Some("model" | "assistant")))
    {
        let parts = last["parts"].as_array();
        let response = parts.is_some_and(|parts| {
            parts.iter().any(|part| {
                part.get("functionResponse")
                    .or_else(|| part.get("function_response"))
                    .is_some()
            })
        });
        let media = parts.is_some_and(|parts| {
            parts.iter().any(|part| {
                ["functionResponse", "function_response"].iter().any(|key| {
                    part[*key]["parts"].as_array().is_some_and(|nested| {
                        nested.iter().any(|part| {
                            ["inlineData", "inline_data", "fileData", "file_data"]
                                .iter()
                                .any(|key| part.get(*key).is_some())
                        })
                    })
                })
            })
        });
        if !response || media {
            contents.push(json!({"role":"user","parts":[{"text":""}]}));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn ownership_publication_uses_configured_signature_ttl() {
        let signatures = Arc::new(signature::SignatureCache::default());
        let replay = Replay::with_signatures(signatures.clone());
        let credential = CredentialSnapshot {
            id: Arc::from("owner"),
            ..Default::default()
        };
        let raw = "opaque-signature";
        let response = json!({"candidates":[{"content":{"parts":[{"thoughtSignature":raw}]}}]});
        let hash: [u8; 32] = Sha256::digest(raw.as_bytes()).into();
        for ttl in [Duration::from_secs(2), Duration::from_secs(30)] {
            signatures.set_ttl(ttl);
            let before = Instant::now();
            replay
                .observe(
                    &response,
                    &credential,
                    "gemini",
                    None,
                    &CancellationToken::new(),
                )
                .await;
            let after = Instant::now();
            let until = replay.owners.lock().unwrap().get(&hash).unwrap().1;
            assert!(until >= before + ttl && until <= after + ttl);
        }
    }

    #[test]
    fn unresolved_provenance_is_paired_without_changing_native_ids() {
        let id = "cpa_gemini_05931a5f3f29073347d12b20e607bf05";
        let mut body = json!({"request":{"contents":[
            {"role":"model","parts":[{"functionCall":{"id":id},"thoughtSignature":"stale"},{"functionCall":{"id":id},"thoughtSignature":"stale"},{"functionCall":{"id":"native"},"thoughtSignature":"opaque"}]},
            {"role":"user","parts":[{"functionResponse":{"id":id}}]}
        ]}});
        repair_gemini_replay(&mut body, "gemini-2.5-flash");
        let parts = &body["request"]["contents"][1]["parts"];
        assert_eq!(parts[0]["functionCall"]["id"], "call_6fefe32943b1");
        assert_eq!(parts[0]["thoughtSignature"], signature::GEMINI_BYPASS);
        assert_eq!(
            parts[1]["functionCall"]["id"],
            parts[0]["functionCall"]["id"]
        );
        assert!(parts[1].get("thoughtSignature").is_none());
        assert_eq!(
            parts[2],
            json!({"functionCall":{"id":"native"},"thoughtSignature":"opaque"})
        );
        assert_eq!(
            body["request"]["contents"][2]["parts"][0]["functionResponse"]["id"],
            parts[0]["functionCall"]["id"]
        );
    }

    #[test]
    fn missing_function_response_name_and_role_are_repaired() {
        let mut body = json!({"request":{"contents":[
            {"role":"model","parts":[{"functionCall":{"id":"call-1","name":"lookup","args":{}}}]},
            {"role":"user","parts":[{"functionResponse":{"id":"call-1","response":{"result":"ok"}}}]}
        ]}});
        normalize_gemini_function_response_roles(&mut body, "gemini-2.5-flash");
        assert_eq!(body["request"]["contents"][1]["role"], "model");
        assert_eq!(
            body["request"]["contents"][1]["parts"][0]["functionResponse"]["name"],
            "lookup"
        );
    }
    #[test]
    fn boundaries_skip_claude_continuations_and_final_nonmedia_results() {
        let original =
            json!({"request":{"contents":[{"role":"model","parts":[{"text":"answer"}]}]}});
        for model in ["claude-sonnet-4", "anthropic/agent", "vendor/opus-4"] {
            let mut body = original.clone();
            repair_gemini_replay(&mut body, model);
            assert_eq!(body, original);
        }
        for path in [
            "/request/continuationToken",
            "/request/continuation_token",
            "/continuationToken",
            "/continuation_token",
        ] {
            let mut body = original.clone();
            let (parent, key) = path.rsplit_once('/').unwrap();
            body.pointer_mut(parent)
                .unwrap()
                .as_object_mut()
                .unwrap()
                .insert(key.into(), json!("token"));
            let expected = body.clone();
            repair_gemini_replay(&mut body, "gemini-2.5-flash");
            assert_eq!(body, expected);
        }
        let mut body = json!({"request":{"contents":[{"role":"user","parts":[{"text":"q"}]},{"role":"model","parts":[{"functionResponse":{"response":{}}}]}]}});
        let expected = body.clone();
        repair_gemini_replay(&mut body, "gemini-2.5-flash");
        assert_eq!(body, expected);
        body["request"]["contents"][1]["parts"][0]["functionResponse"]["parts"] =
            json!([{"inlineData":{}}]);
        repair_gemini_replay(&mut body, "gemini-2.5-flash");
        assert_eq!(body["request"]["contents"].as_array().unwrap().len(), 3);
    }
}
