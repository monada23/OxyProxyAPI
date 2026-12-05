use super::*;
use crate::translate::common::signature;
use sha2::{Digest, Sha256};

#[derive(Default)]
pub(super) struct Replay {
    owners: Mutex<HashMap<[u8; 32], (String, Instant)>>,
    pub index: super::replay_index::Index,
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
                        signature::SIGNATURE_TTL,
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
    ) -> Result<(), ExecutionError> {
        let owner = scope(credential);
        if home.is_none() {
            self.index
                .restore(body, credential, context, model, Instant::now());
        }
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
        if home.is_none() {
            self.index
                .remember(body, None, credential, context, model, Instant::now());
        }
        if cancel.is_cancelled() {
            return Err(cancelled());
        }
        Ok(())
    }
    pub async fn observe(
        &self,
        response: &Value,
        credential: &CredentialSnapshot,
        model: &str,
        home: Option<&crate::home::HomeClient>,
        cancel: &CancellationToken,
    ) {
        let root = response.get("response").unwrap_or(response);
        let scope = scope(credential);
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
                        px: signature::SIGNATURE_TTL,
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
                    let entry = owners.entry(hash).or_insert_with(|| {
                        (owner.clone(), Instant::now() + signature::SIGNATURE_TTL)
                    });
                    if entry.0 == owner {
                        entry.1 = Instant::now() + signature::SIGNATURE_TTL;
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
