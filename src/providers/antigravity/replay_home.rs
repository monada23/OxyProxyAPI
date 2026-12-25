//! Pinned CPA Home replay values: raw item arrays, generation markers and fenced replacement.
use super::*;
use crate::home::{HomeClient, HomeError};
use base64::{Engine, engine::general_purpose::STANDARD};
use sha2::{Digest, Sha256};

const TTL: Duration = Duration::from_secs(3600);
const MAX_ITEMS: usize = 4096;
const MAX_BYTES: usize = 16 << 20;
const MAX_SERIALIZED: usize = 24 << 20;
const MARKER: &str = "cpa_antigravity_replay_generation";

#[derive(Clone, Debug)]
pub(super) struct Snapshot {
    key: String,
    raw: Option<Bytes>,
    branch: String,
    items: Vec<Value>,
}
fn hash(value: &str) -> String {
    format!("{:x}", Sha256::digest(value.as_bytes()))
}
fn grant(prefix: &str, value: &str) -> String {
    let digest = Sha256::digest(value.as_bytes());
    let mut output = String::with_capacity(prefix.len() + 16);
    output.push_str(prefix);
    for byte in &digest[..8] {
        use std::fmt::Write;
        write!(&mut output, "{byte:02x}").expect("write to string");
    }
    output
}
fn hex(bytes: &[u8]) -> String {
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        use std::fmt::Write;
        write!(&mut output, "{byte:02x}").expect("write to string");
    }
    output
}
pub(super) fn signature_scope(credential: &CredentialSnapshot) -> String {
    let refresh = meta(credential, "refresh_token").trim();
    let access = meta(credential, "access_token").trim();
    if refresh.is_empty() && access.is_empty() {
        return String::new();
    }
    let binding = grant("grant:", &format!("{refresh}\0{access}"));
    let home = credential
        .attributes
        .get("antigravity_model_enum_scope")
        .map(String::as_str)
        .unwrap_or("")
        .trim();
    let retained = meta(credential, "cpa_signature_cache_grant").trim();
    let valid = !retained.is_empty()
        && (meta(credential, "cpa_signature_cache_grant_binding").trim() == binding
            || refresh.is_empty()
                && !home.is_empty()
                && meta(credential, "cpa_signature_cache_grant_home_binding").trim()
                    == grant("home-bind:", home));
    let identity = if valid {
        retained.into()
    } else if refresh.is_empty() && !home.is_empty() {
        grant("home-grant:", home)
    } else {
        binding
    };
    let mut owner = if !credential.id.trim().is_empty() {
        format!("id:{}", credential.id.trim())
    } else if let Some(path) = credential
        .attributes
        .get("path")
        .filter(|value| !value.trim().is_empty())
    {
        format!("path:{}", path.trim())
    } else if let Some(source) = credential
        .attributes
        .get("source")
        .filter(|value| !value.trim().is_empty())
    {
        format!("source:{}", source.trim())
    } else {
        String::new()
    };
    owner.push('\0');
    owner.push_str(&identity);
    if !meta(credential, "project_id").trim().is_empty() {
        owner.push('\0');
        owner.push_str(meta(credential, "project_id").trim());
    }
    owner
}
fn key(
    body: &Value,
    credential: &CredentialSnapshot,
    context: &RequestContext,
    model: &str,
) -> Option<String> {
    let id = context.session_id.as_deref().unwrap_or("").trim();
    let session = if let Some(value) = id.strip_prefix("pck:") {
        format!("prompt-cache:{}", value.trim())
    } else if !id.is_empty() && !id.starts_with("user:") {
        if id.starts_with("session:") || id.starts_with("execution:") || id.starts_with("derived:")
        {
            id.into()
        } else {
            format!("client:{id}")
        }
    } else {
        let id = body
            .pointer("/request/sessionId")
            .or_else(|| body.pointer("/request/session_id"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        if id.is_empty() {
            return None;
        }
        format!("session:{id}")
    };
    let session = if context.caller_scope.trim().is_empty() {
        session
    } else {
        format!("caller:{}:{session}", hash(&context.caller_scope))
    };
    let owner = signature_scope(credential);
    let session = if owner.is_empty() {
        session
    } else {
        format!("auth:{}:{session}", hash(&owner))
    };
    Some(format!(
        "cpa:antigravity:reasoning-replay:{}:{}",
        hash(model.trim()),
        hash(&session)
    ))
}
fn marker(branch: &str, deleted: bool) -> Value {
    let mut value = json!({"type":MARKER,"generation":uuid::Uuid::new_v4().simple().to_string(),"branch":branch});
    if deleted {
        value["deleted"] = json!(true);
    }
    value
}
fn decode(raw: &[u8]) -> Option<(Vec<Value>, bool, String)> {
    if raw.len() > MAX_SERIALIZED {
        return None;
    }
    let mut items = serde_json::from_slice::<Vec<Value>>(raw).ok()?;
    for item in &mut items {
        if let Some(encoded) = item.as_str() {
            *item = serde_json::from_slice(&STANDARD.decode(encoded).ok()?).ok()?;
        }
        if !item.is_object() {
            return None;
        }
    }
    let mut branch = String::new();
    if items.first().is_some_and(|item| item["type"] == MARKER) {
        let marker = items.remove(0);
        branch = marker["branch"].as_str().unwrap_or("").trim().into();
        if marker["deleted"] == true {
            return Some((Vec::new(), true, branch));
        }
    }
    if items.len() > MAX_ITEMS {
        return None;
    }
    for item in &mut items {
        let old = std::mem::take(item);
        let kind = old["type"].as_str()?.trim();
        let mut normalized = json!({"type":kind});
        match kind {
            "thought_signature" => {
                let signature = old["thoughtSignature"]
                    .as_str()
                    .filter(|value| !value.trim().is_empty())
                    .or_else(|| old["thought_signature"].as_str())?
                    .trim();
                if signature.len() < 16
                    || signature == crate::translate::common::signature::GEMINI_BYPASS
                {
                    return None;
                }
                normalized["thoughtSignature"] = json!(signature);
                if matches!(
                    old["targetKind"].as_str().map(str::trim),
                    Some("text" | "thought")
                ) {
                    normalized["targetKind"] = json!(old["targetKind"].as_str().unwrap().trim());
                }
                if let Some(hash) = old["targetHash"]
                    .as_str()
                    .filter(|value| !value.trim().is_empty())
                {
                    normalized["targetHash"] = json!(hash.trim());
                }
            }
            "function_call_part" => {
                let call = &old["functionCall"];
                let name = old["name"]
                    .as_str()
                    .filter(|value| !value.trim().is_empty())
                    .or_else(|| call["name"].as_str())?
                    .trim();
                if name.is_empty() {
                    return None;
                }
                let args = old.get("args").or_else(|| call.get("args"))?;
                normalized["name"] = json!(name);
                normalized["args"] = args.clone();
                if let Some(id) = old["call_id"]
                    .as_str()
                    .filter(|value| !value.trim().is_empty())
                    .or_else(|| old["id"].as_str().filter(|value| !value.trim().is_empty()))
                    .or_else(|| call["id"].as_str())
                    .filter(|value| !value.trim().is_empty())
                {
                    normalized["call_id"] = json!(id.trim());
                }
                if let Some(signature) =
                    old["thoughtSignature"]
                        .as_str()
                        .map(str::trim)
                        .filter(|value| {
                            !value.is_empty()
                                && *value != crate::translate::common::signature::GEMINI_BYPASS
                        })
                {
                    normalized["thoughtSignature"] = json!(signature);
                }
            }
            _ => return None,
        }
        for key in ["contentIndex", "partIndex", "targetOccurrence"] {
            if let Some(value) = old[key]
                .as_i64()
                .filter(|value| key != "targetOccurrence" || *value >= 0)
            {
                normalized[key] = json!(value);
            }
        }
        for key in ["contextHash", "compactionContextHash"] {
            if let Some(value) = old[key]
                .as_str()
                .map(str::trim)
                .filter(|value| !value.is_empty())
            {
                normalized[key] = json!(value);
            }
        }
        *item = normalized;
    }
    if items
        .iter()
        .map(|item| item.to_string().len())
        .sum::<usize>()
        > MAX_BYTES
    {
        return None;
    }
    Some((items, false, branch))
}

pub(super) async fn prepare(
    home: &HomeClient,
    body: &mut Value,
    credential: &CredentialSnapshot,
    context: &RequestContext,
    model: &str,
    read_only: bool,
    cancel: &CancellationToken,
) -> Result<Option<Snapshot>, HomeError> {
    let Some(key) = key(body, credential, context, model) else {
        return Ok(None);
    };
    let mut raw = None;
    for _ in 0..4 {
        raw = home.kv_get(&key, cancel).await?;
        if raw.is_some() || read_only {
            break;
        }
        let branch = uuid::Uuid::new_v4().simple().to_string();
        let reservation = Bytes::from(json!([marker(&branch, true)]).to_string());
        if home.kv_cas(&key, None, &reservation, TTL, cancel).await? {
            raw = Some(reservation);
            break;
        }
    }
    if raw.is_none() && !read_only {
        return Err(HomeError::Protocol(
            "could not fence absent antigravity reasoning replay state".into(),
        ));
    }
    let (items, deleted, branch) = raw.as_ref().and_then(|raw| decode(raw)).unwrap_or_default();
    if !deleted && !items.is_empty() {
        home.kv_expire(&key, TTL, cancel).await?;
        restore_items(body, &items, read_only);
    }
    Ok(Some(Snapshot {
        key,
        raw,
        branch,
        items,
    }))
}

impl Snapshot {
    pub async fn invalidate(
        &self,
        home: &HomeClient,
        cancel: &CancellationToken,
    ) -> Result<bool, HomeError> {
        let branch = uuid::Uuid::new_v4().simple().to_string();
        let tombstone = serde_json::to_vec(&[marker(&branch, true)])
            .map_err(|error| HomeError::Protocol(error.to_string()))?;
        home.kv_cas(&self.key, self.raw.as_deref(), &tombstone, TTL, cancel)
            .await
    }

    pub async fn publish(
        &self,
        home: &HomeClient,
        body: &Value,
        response: &Value,
        context: &RequestContext,
        cancel: &CancellationToken,
    ) -> Result<bool, HomeError> {
        let items = wire_items(
            body,
            response,
            matches!(
                context.source_format.as_ref(),
                "openai-response" | "openai-responses" | "codex"
            ),
        );
        if items.is_empty()
            || items.len() > MAX_ITEMS
            || items
                .iter()
                .map(|item| item.to_string().len())
                .sum::<usize>()
                > MAX_BYTES
        {
            return Ok(false);
        }
        let is_prefix =
            |prefix: &[Value]| prefix.len() <= items.len() && prefix == &items[..prefix.len()];
        let branch = if self.branch.is_empty() || !is_prefix(&self.items) {
            uuid::Uuid::new_v4().simple().to_string()
        } else {
            self.branch.clone()
        };
        let mut expected = self.raw.clone();
        for _ in 0..4 {
            let mut stored = Vec::with_capacity(items.len() + 1);
            stored.push(marker(&branch, false));
            stored.extend(items.iter().cloned());
            let raw = serde_json::to_vec(&stored)
                .map_err(|error| HomeError::Protocol(error.to_string()))?;
            if home
                .kv_cas(&self.key, expected.as_deref(), &raw, TTL, cancel)
                .await?
            {
                return Ok(true);
            }
            let Some(current) = home.kv_get(&self.key, cancel).await? else {
                return Ok(false);
            };
            let Some((current_items, deleted, current_branch)) = decode(&current) else {
                return Ok(false);
            };
            if deleted
                || self.branch.is_empty()
                || current_branch != self.branch
                || !is_prefix(&current_items)
            {
                return Ok(false);
            }
            expected = Some(current);
        }
        Ok(false)
    }
}
fn context_hash(hashes: &[Option<[u8; 32]>], index: usize) -> String {
    hashes
        .get(index)
        .and_then(Option::as_ref)
        .map(|hash| hex(hash))
        .unwrap_or_default()
}
fn wire_items(body: &Value, response: &Value, compaction: bool) -> Vec<Value> {
    let normal = super::replay_index::fingerprints_for(body, false);
    let compact = compaction.then(|| super::replay_index::fingerprints_for(body, true));
    let contents = body
        .pointer("/request/contents")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let output = response
        .get("response")
        .unwrap_or(response)
        .pointer("/candidates/0/content");
    let mut items = Vec::new();
    for (content_index, content) in contents.iter().chain(output).enumerate() {
        if content["role"] != "model" && content_index < contents.len() {
            continue;
        }
        let mut occurrences = HashMap::new();
        for (part_index, part) in content["parts"]
            .as_array()
            .into_iter()
            .flatten()
            .enumerate()
        {
            let signature = part
                .get("thoughtSignature")
                .or_else(|| part.get("thought_signature"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim();
            let mut item = if let Some(call) = part.get("functionCall") {
                if call["name"].as_str().unwrap_or("").is_empty() || call.get("args").is_none() {
                    continue;
                }
                let mut item =
                    json!({"type":"function_call_part","name":call["name"],"args":call["args"]});
                if let Some(id) = call["id"].as_str().filter(|id| !id.is_empty()) {
                    item["call_id"] = json!(id);
                }
                item
            } else {
                if signature.len() < 16
                    || signature == crate::translate::common::signature::GEMINI_BYPASS
                {
                    continue;
                }
                let Some(target) = super::replay_index::target(part) else {
                    continue;
                };
                let occurrence = occurrences.entry(target).or_insert(0usize);
                let item = json!({"type":"thought_signature","targetKind":if part["thought"] == true {"thought"}else{"text"},"targetHash":hex(&target),"targetOccurrence":*occurrence});
                *occurrence += 1;
                item
            };
            if !signature.is_empty()
                && signature != crate::translate::common::signature::GEMINI_BYPASS
            {
                item["thoughtSignature"] = json!(signature);
            }
            item["contentIndex"] = json!(content_index);
            item["partIndex"] = json!(part_index);
            let context = context_hash(&normal, content_index);
            if !context.is_empty() {
                item["contextHash"] = json!(context);
            }
            if let Some(hashes) = &compact {
                item["compactionContextHash"] = json!(format!(
                    "antigravity-compaction-v1:{}",
                    context_hash(hashes, content_index)
                ));
            }
            items.push(item);
        }
    }
    items
}
fn restore_items(body: &mut Value, items: &[Value], compaction: bool) {
    let normal = super::replay_index::fingerprints_for(body, false);
    let compact = compaction.then(|| super::replay_index::fingerprints_for(body, true));
    let Some(contents) = body
        .pointer_mut("/request/contents")
        .and_then(Value::as_array_mut)
    else {
        return;
    };
    for item in items {
        let signature = item["thoughtSignature"].as_str().unwrap_or("");
        if signature.is_empty() {
            continue;
        }
        for (index, content) in contents
            .iter_mut()
            .enumerate()
            .filter(|(_, content)| content["role"] == "model")
        {
            let expected = item["compactionContextHash"]
                .as_str()
                .filter(|hash| compaction && hash.starts_with("antigravity-compaction-v1:"));
            let context_matches = if let (Some(expected), Some(compact)) = (expected, &compact) {
                expected == format!("antigravity-compaction-v1:{}", context_hash(compact, index))
            } else {
                item["contextHash"].as_str().is_none_or(|expected| {
                    expected.is_empty() || expected == context_hash(&normal, index)
                })
            };
            let mut occurrence = 0u64;
            for (part_index, part) in content["parts"]
                .as_array_mut()
                .into_iter()
                .flatten()
                .enumerate()
            {
                let matches = if item["type"] == "function_call_part" {
                    let call = &part["functionCall"];
                    let args = if let Some(raw) = item["args"].as_str() {
                        serde_json::from_str::<Value>(raw).unwrap_or_else(|_| item["args"].clone())
                    } else {
                        item["args"].clone()
                    };
                    context_matches
                        && call.is_object()
                        && call["name"] == item["name"]
                        && call["args"] == args
                        && item["call_id"]
                            .as_str()
                            .is_none_or(|id| id.is_empty() || call["id"] == id)
                } else if let Some(target) = super::replay_index::target(part) {
                    let hash = target
                        .iter()
                        .map(|byte| format!("{byte:02x}"))
                        .collect::<String>();
                    let target_hash = item["targetHash"].as_str().unwrap_or("");
                    if !target_hash.is_empty()
                        && hash == target_hash
                        && item["contentIndex"].as_u64() == Some(index as u64)
                    {
                        let matches = item["targetOccurrence"]
                            .as_u64()
                            .map_or(true, |wanted| wanted == occurrence);
                        occurrence += 1;
                        matches
                    } else {
                        target_hash.is_empty()
                            && context_matches
                            && item["contentIndex"].as_u64() == Some(index as u64)
                            && item["partIndex"].as_u64() == Some(part_index as u64)
                    }
                } else {
                    false
                };
                if matches
                    && part.get("thoughtSignature").is_none()
                    && part.get("thought_signature").is_none()
                {
                    part["thoughtSignature"] = json!(signature);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::home::{
        HomeConfig,
        resp::{Connection, Frame},
    };
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::io::AsyncWriteExt;

    #[tokio::test]
    async fn home_replay_uses_pinned_generation_cas_and_read_only_compaction_lookup() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut config = HomeConfig::new(listener.local_addr().unwrap().to_string());
        config.cluster_discovery = false;
        let home = HomeClient::new(
            config,
            Arc::new(Transport::new(Default::default()).unwrap()),
        );
        let values = Arc::new(tokio::sync::Mutex::new(HashMap::<String, Bytes>::new()));
        let calls = Arc::new(tokio::sync::Mutex::new(Vec::<String>::new()));
        let stop = CancellationToken::new();
        let stopped = stop.clone();
        let stored = values.clone();
        let observed = calls.clone();
        let fail_cas = Arc::new(AtomicBool::new(false));
        let failing = fail_cas.clone();
        let server = tokio::spawn(async move {
            let mut sockets = tokio::task::JoinSet::new();
            loop {
                let socket = tokio::select! { _ = stopped.cancelled() => break, socket = listener.accept() => socket.unwrap().0 };
                let stopped = stopped.clone();
                let values = stored.clone();
                let calls = observed.clone();
                let failing = failing.clone();
                sockets.spawn(async move {
                    let mut connection = Connection::new(socket);
                    loop {
                        let frame = tokio::select! { _ = stopped.cancelled() => break, result = connection.receive() => match result { Ok(frame) => frame, Err(_) => break } };
                        let Frame::Array(Some(args)) = frame else { panic!("expected command"); };
                        let args: Vec<_> = args.into_iter().map(|arg|arg.bytes().unwrap().unwrap()).collect();
                        let command = std::str::from_utf8(&args[0]).unwrap().to_owned();
                        calls.lock().await.push(command.clone());
                        let key = args.get(1).map(|key|std::str::from_utf8(key).unwrap().to_owned()).unwrap_or_default();
                        let mut values = values.lock().await;
                        let reply = match command.as_str() {
                            "PING" => b"+PONG\r\n".to_vec(),
                            "GET" => if let Some(value) = values.get(&key) { let mut reply = format!("${}\r\n",value.len()).into_bytes(); reply.extend_from_slice(value); reply.extend_from_slice(b"\r\n"); reply } else { b"$-1\r\n".to_vec() },
                            "CAS" if failing.load(Ordering::SeqCst) => b"-ERR cleanup unavailable\r\n".to_vec(),
                            "CAS" => {
                                assert_eq!(args[5], "PX"); assert_eq!(args[6], "3600000");
                                let expected = if args[2] == "1" { Some(&args[3]) } else { None };
                                if values.get(&key) == expected { values.insert(key, args[4].clone()); b":1\r\n".to_vec() } else { b":0\r\n".to_vec() }
                            }
                            "EXPIRE" => { assert_eq!(args[2], "3600"); b":1\r\n".to_vec() }
                            other => panic!("unexpected command {other}"),
                        };
                        drop(values);
                        connection.stream.write_all(&reply).await.unwrap();
                    }
                });
            }
            sockets.abort_all();
            while sockets.join_next().await.is_some() {}
        });
        let credential = CredentialSnapshot {
            id: "home-credential".into(),
            metadata: [
                ("access_token".into(), json!("access")),
                ("project_id".into(), json!("project")),
            ]
            .into_iter()
            .collect(),
            ..Default::default()
        };
        let context = RequestContext {
            request_id: uuid::Uuid::nil(),
            trace_id: "replay".into(),
            access: Default::default(),
            client_metadata: Default::default(),
            caller_scope: "caller".into(),
            client_key_hash: None,
            request_capture: None,
            http_log: None,
            plugin_nested_execution: None,
            antigravity_credits: false,
            scope: Default::default(),
            requested_model: "gemini-2.5-flash".into(),
            route: "/v1/responses".into(),
            source_format: "openai-response".into(),
            target_format: "antigravity".into(),
            session_id: Some("session:test".into()),
            parent_session_id: None,
            execution_session_id: None,
            translation_hooks: None,
        };
        let cancel = CancellationToken::new();
        let model = "gemini-2.5-flash";
        let original = json!({"request":{"tools":[{"functionDeclarations":[{"name":"lookup"}]}],"toolConfig":{"functionCallingConfig":{"mode":"AUTO"}},"contents":[{"role":"user","parts":[{"text":"hello"}]}]}});
        let mut missing = original.clone();
        let peek = prepare(
            &home,
            &mut missing,
            &credential,
            &context,
            model,
            true,
            &cancel,
        )
        .await
        .unwrap()
        .unwrap();
        assert!(peek.raw.is_none());
        assert_eq!(missing, original);
        assert!(values.lock().await.is_empty());
        assert!(calls.lock().await.iter().all(|command| command == "GET"));
        let mut request = original.clone();
        let snapshot = prepare(
            &home,
            &mut request,
            &credential,
            &context,
            model,
            false,
            &cancel,
        )
        .await
        .unwrap()
        .unwrap();
        let reservation: Value = serde_json::from_slice(snapshot.raw.as_ref().unwrap()).unwrap();
        assert_eq!(reservation[0]["type"], MARKER);
        assert_eq!(reservation[0]["deleted"], true);
        let response = json!({"response":{"candidates":[{"content":{"role":"model","parts":[{"functionCall":{"id":"call-1","name":"lookup","args":{"q":"rust"}},"thoughtSignature":"a-native-signature-with-at-least-16-bytes"}]}}]}});
        assert!(
            snapshot
                .publish(&home, &request, &response, &context, &cancel)
                .await
                .unwrap()
        );
        let raw = values.lock().await[&snapshot.key].clone();
        let saved: Value = serde_json::from_slice(&raw).unwrap();
        assert_eq!(saved[0]["type"], MARKER);
        assert_eq!(saved[0]["branch"], reservation[0]["branch"]);
        assert_eq!(saved[1]["type"], "function_call_part");
        assert!(
            saved[1]["compactionContextHash"]
                .as_str()
                .unwrap()
                .starts_with("antigravity-compaction-v1:")
        );
        let mut compact = original.clone();
        compact["request"]["toolConfig"]["functionCallingConfig"]["mode"] = json!("NONE");
        compact["request"]["contents"].as_array_mut().unwrap().push(json!({"role":"model","parts":[{"functionCall":{"id":"call-1","name":"lookup","args":{"q":"rust"}}}]}));
        let before = calls.lock().await.len();
        prepare(
            &home,
            &mut compact,
            &credential,
            &context,
            model,
            true,
            &cancel,
        )
        .await
        .unwrap();
        assert_eq!(
            compact["request"]["contents"][1]["parts"][0]["thoughtSignature"],
            "a-native-signature-with-at-least-16-bytes"
        );
        assert_eq!(&calls.lock().await[before..], ["GET", "EXPIRE"]);
        assert_eq!(values.lock().await[&snapshot.key], raw);
        assert!(!snapshot.invalidate(&home, &cancel).await.unwrap());
        assert_eq!(values.lock().await[&snapshot.key], raw);
        let current = prepare(
            &home,
            &mut original.clone(),
            &credential,
            &context,
            model,
            false,
            &cancel,
        )
        .await
        .unwrap()
        .unwrap();
        let upstream = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!(
            "http://{}/v1internal:generateContent",
            upstream.local_addr().unwrap()
        );
        let rejection = r#"{"error":{"code":400,"message":"invalid thoughtSignature"}}"#;
        let upstream_server = tokio::spawn(async move {
            let router = axum::Router::new().route(
                "/{*path}",
                axum::routing::post(move || async move { (StatusCode::BAD_REQUEST, rejection) }),
            );
            axum::serve(upstream, router).await.unwrap();
        });
        let provider = AntigravityProvider::new(
            Arc::new(Transport::new(Default::default()).unwrap()),
            None,
            Arc::new(json!({})),
            Arc::new(Catalogs::embedded().unwrap()),
            Some(home.clone()),
        );
        let payload = codec::encode(&original["request"]);
        let mut state = PreparedState {
            canonical_body: original.clone(),
            credential: Arc::new(credential.clone()),
            aicode: false,
            native_continuation: false,
            request: ExecutionRequest {
                model: model.into(),
                payload: payload.clone(),
                original_payload: payload.clone(),
                source_format: "gemini".into(),
                response_format: "gemini".into(),
                stream: false,
                operation: "generate".into(),
                method: Method::POST,
                path: "/v1/chat/completions".into(),
                headers: HeaderMap::new(),
                query: Vec::new(),
                metadata: BTreeMap::new(),
                proxy_override: Some("direct".into()),
            },
            compaction: Some(compaction::State {
                stream: false,
                model: model.into(),
            }),
            home_replay: Some(current.clone()),
            local_replay: None,
        };
        let wire = PreparedRequest {
            method: Method::POST,
            url: url.parse().unwrap(),
            headers: auth_headers("access").unwrap(),
            body: payload,
            proxy_override: Some("direct".into()),
        };
        for (readonly, fail_cleanup) in [(true, false), (false, true), (false, false)] {
            if !readonly {
                state.compaction = None;
            }
            fail_cas.store(fail_cleanup, Ordering::SeqCst);
            let response = provider
                .send_leg(&wire, &state, &context, None, &cancel, false)
                .await
                .unwrap();
            assert_eq!(response.status, StatusCode::BAD_REQUEST);
            assert_eq!(
                bounded(response.body, &cancel, 1 << 20).await.unwrap(),
                rejection
            );
            if readonly || fail_cleanup {
                assert_eq!(values.lock().await[&snapshot.key], raw);
            }
        }
        upstream_server.abort();
        let tombstone = values.lock().await[&snapshot.key].clone();
        let generation: Value = serde_json::from_slice(&tombstone).unwrap();
        assert_eq!(generation[0]["deleted"], true);
        assert_ne!(generation[0]["generation"], saved[0]["generation"]);
        assert_ne!(generation[0]["branch"], saved[0]["branch"]);
        assert!(!current.invalidate(&home, &cancel).await.unwrap());
        assert!(
            !snapshot
                .publish(&home, &request, &response, &context, &cancel)
                .await
                .unwrap()
        );
        assert_eq!(values.lock().await[&snapshot.key], tombstone);
        compact["request"]["contents"][1]["parts"][0]
            .as_object_mut()
            .unwrap()
            .remove("thoughtSignature");
        let next = compact.clone();
        prepare(
            &home,
            &mut compact,
            &credential,
            &context,
            model,
            false,
            &cancel,
        )
        .await
        .unwrap();
        assert_eq!(compact, next);
        assert_eq!(values.lock().await[&snapshot.key], tombstone);
        home.close();
        stop.cancel();
        server.await.unwrap();
    }
}
