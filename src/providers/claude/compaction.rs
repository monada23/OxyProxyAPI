use super::failure;
use crate::core::ExecutionError;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use bytes::Bytes;
use http::StatusCode;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
const PREFIX: &str = "cpa-ag-compact-v1:";
fn invalid(error: impl std::fmt::Display) -> ExecutionError {
    failure(
        StatusCode::BAD_REQUEST,
        format!("invalid compaction capsule: {error}"),
    )
}
pub fn expand(payload: &Bytes) -> Result<Bytes, ExecutionError> {
    let mut value: Value = serde_json::from_slice(payload).map_err(invalid)?;
    let Some(items) = value["input"].as_array_mut() else {
        return Ok(payload.clone());
    };
    let mut changed = false;
    let mut expanded = Vec::with_capacity(items.len());
    for item in items.iter() {
        if item["type"] != "compaction" {
            expanded.push(item.clone());
            continue;
        }
        changed = true;
        let capsule = item["encrypted_content"].as_str().unwrap_or("").trim();
        if !capsule.starts_with(PREFIX)
            && !item["id"]
                .as_str()
                .is_some_and(|s| s.trim().starts_with("cmp_ag_compact_"))
        {
            continue;
        }
        let summary = unseal(capsule)?;
        expanded.push(json!({"type":"message","role":"developer","content":[{"type":"input_text","text":format!("Context summary from previous turns:\n{summary}")}]}));
    }
    if !changed {
        return Ok(payload.clone());
    }
    *items = expanded;
    Ok(Bytes::from(value.to_string()))
}
pub fn unseal(capsule: &str) -> Result<String, ExecutionError> {
    let capsule = capsule.trim();
    let raw = capsule
        .strip_prefix(PREFIX)
        .ok_or_else(|| invalid("unrecognized compaction capsule format"))?;
    let raw = URL_SAFE_NO_PAD.decode(raw).map_err(invalid)?;
    if raw.len() < 28 {
        return Err(invalid("compaction capsule ciphertext too short"));
    }
    let key = Sha256::digest(b"CLIProxyAPI");
    let plaintext = btls::symm::decrypt_aead(
        btls::symm::Cipher::aes_256_gcm(),
        &key,
        Some(&raw[..12]),
        &[],
        &raw[12..raw.len() - 16],
        &raw[raw.len() - 16..],
    )
    .map_err(invalid)?;
    #[derive(serde::Deserialize)]
    struct Capsule {
        summary: Option<String>,
        #[serde(rename = "model")]
        _model: Option<String>,
        #[serde(rename = "created_at")]
        _created_at: Option<i64>,
    }
    let value: Capsule = serde_json::from_slice(&plaintext).map_err(invalid)?;
    Ok(value.summary.unwrap_or_default())
}
pub fn seal(summary: &str, model: &str) -> Result<String, ExecutionError> {
    let key = Sha256::digest(b"CLIProxyAPI");
    let mut nonce = [0u8; 12];
    getrandom::fill(&mut nonce).map_err(invalid)?;
    let plain =
        json!({"summary":summary,"model":model,"created_at":chrono::Utc::now().timestamp()})
            .to_string();
    let mut tag = [0u8; 16];
    let encrypted = btls::symm::encrypt_aead(
        btls::symm::Cipher::aes_256_gcm(),
        &key,
        Some(&nonce),
        &[],
        plain.as_bytes(),
        &mut tag,
    )
    .map_err(invalid)?;
    let mut raw = Vec::with_capacity(nonce.len() + encrypted.len() + tag.len());
    raw.extend_from_slice(&nonce);
    raw.extend_from_slice(&encrypted);
    raw.extend_from_slice(&tag);
    Ok(format!("{PREFIX}{}", URL_SAFE_NO_PAD.encode(raw)))
}
pub fn requested(path: &str, payload: &Bytes) -> bool {
    path.trim_end_matches('/').ends_with("responses/compact")
        || serde_json::from_slice::<Value>(payload)
            .ok()
            .is_some_and(|v| {
                v["input"]
                    .as_array()
                    .is_some_and(|items| items.iter().any(|i| i["type"] == "compaction_trigger"))
            })
}
pub fn summary(payload: &Bytes) -> Result<Bytes, ExecutionError> {
    let mut body: Value = serde_json::from_slice(payload).map_err(invalid)?;
    if !body.is_object() {
        return Err(invalid("request must be a JSON object"));
    }
    let mut input = match &body["input"] {
        Value::Array(items) => items
            .iter()
            .filter(|i| {
                !matches!(
                    i["type"].as_str().map(str::trim),
                    Some("compaction_trigger" | "configuration_update" | "additional_tools")
                )
            })
            .cloned()
            .collect::<Vec<_>>(),
        Value::String(s) if !s.is_empty() => {
            vec![json!({"type":"message","role":"user","content":[{"type":"input_text","text":s}]})]
        }
        _ => vec![],
    };
    input.push(json!({"type":"message","role":"user","content":[{"type":"input_text","text":"Please provide a concise and comprehensive summary of the preceding conversation and task progress so far, including user goals, key findings, actions taken, and current status, so that work can continue smoothly."}]}));
    body["input"] = json!(input);
    for key in [
        "type",
        "event_id",
        "stream",
        "tool_choice",
        "previous_response_id",
        "parallel_tool_calls",
        "truncation",
        "metadata",
        "text",
    ] {
        body.as_object_mut().unwrap().remove(key);
    }
    body["stream"] = json!(false);
    Ok(Bytes::from(body.to_string()))
}
pub fn finalize_body(body: &mut Value) {
    if body["tools"]
        .as_array()
        .is_some_and(|tools| !tools.is_empty())
    {
        body["tool_choice"] = json!({"type":"none"});
        return;
    }
    if let Some(messages) = body["messages"].as_array_mut() {
        for message in messages {
            for part in message["content"].as_array_mut().into_iter().flatten() {
                let text = match part["type"].as_str() {
                    Some("tool_use") => Some(format!(
                        "Tool call {} ({}): {}",
                        part["name"].as_str().unwrap_or(""),
                        part["id"].as_str().unwrap_or(""),
                        part["input"]
                    )),
                    Some("tool_result") => Some(format!(
                        "Tool result {}: {}",
                        part["tool_use_id"].as_str().unwrap_or(""),
                        part["content"]
                            .as_str()
                            .map(str::to_owned)
                            .unwrap_or_else(|| part["content"].to_string())
                    )),
                    _ => None,
                };
                if let Some(text) = text {
                    *part = json!({"type":"text","text":text});
                }
            }
        }
    }
}
pub fn response(model: &str, message: &Value, stream: bool) -> Result<Bytes, ExecutionError> {
    let summary = message["content"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|p| p["type"] == "text")
        .filter_map(|p| p["text"].as_str())
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join("\n");
    if summary.is_empty() {
        return Err(failure(
            StatusCode::BAD_GATEWAY,
            "no summary text found in upstream response",
        ));
    }
    let capsule = seal(&summary, model)?;
    let id = format!("resp_ag_compact_{}", uuid::Uuid::new_v4());
    let item = json!({"type":"compaction","status":"completed","id":format!("cmp_ag_compact_{}",uuid::Uuid::new_v4()),"encrypted_content":capsule});
    let usage = &message["usage"];
    let n = |key: &str| usage[key].as_i64().unwrap_or(0);
    let input = n("input_tokens") + n("cache_creation_input_tokens") + n("cache_read_input_tokens");
    let output = n("output_tokens");
    let now = chrono::Utc::now().timestamp();
    let mut response = json!({"object":"response.compaction","status":"completed","id":id,"created_at":now,"model":model,"output":[item],"usage":{"input_tokens_details":{"cached_tokens":n("cache_read_input_tokens")},"output_tokens_details":{"reasoning_tokens":0},"input_tokens":input,"output_tokens":output,"total_tokens":input+output}});
    if !stream {
        return Ok(Bytes::from(response.to_string()));
    }
    response["object"] = json!("response");
    response["background"] = json!(false);
    response["error"] = Value::Null;
    response["completed_at"] = json!(now);
    let created = json!({"object":"response","status":"in_progress","background":false,"error":null,"output":[],"id":id,"created_at":now,"model":model});
    let mut pending = item.clone();
    pending["status"] = json!("in_progress");
    let mut bytes = String::new();
    for (sequence, (name, mut event)) in [
        ("response.created", json!({"response":created})),
        ("response.in_progress", json!({"response":created})),
        (
            "response.output_item.added",
            json!({"output_index":0,"item":pending}),
        ),
        (
            "response.output_item.done",
            json!({"output_index":0,"item":item}),
        ),
        ("response.completed", json!({"response":response})),
    ]
    .into_iter()
    .enumerate()
    {
        event["type"] = json!(name);
        event["sequence_number"] = json!(sequence);
        bytes.push_str(&format!("event: {name}\ndata: {event}\n\n"));
    }
    Ok(Bytes::from(bytes))
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn capsules_authenticate_and_expand_without_foreign_state() {
        let capsule = seal("summary", "claude").unwrap();
        assert_eq!(unseal(&capsule).unwrap(), "summary");
        let input = Bytes::from(json!({"input":[{"type":"compaction","encrypted_content":"foreign"},{"type":"compaction","encrypted_content":capsule}]}).to_string());
        let expanded: Value = serde_json::from_slice(&expand(&input).unwrap()).unwrap();
        assert_eq!(expanded["input"].as_array().unwrap().len(), 1);
        assert_eq!(
            expanded["input"][0]["content"][0]["text"],
            "Context summary from previous turns:\nsummary"
        );
        assert!(unseal("cpa-ag-compact-v1:broken").is_err());
    }
}
