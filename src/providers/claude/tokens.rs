use super::failure;
use crate::core::ExecutionError;
use serde_json::Value;
use std::sync::LazyLock;
static ENCODER: LazyLock<Result<tiktoken_rs::CoreBPE, String>> =
    LazyLock::new(|| tiktoken_rs::o200k_base().map_err(|e| e.to_string()));
fn string(value: &Value, out: &mut Vec<String>) {
    if let Some(value) = value.as_str() {
        let value = value.trim();
        if !value.is_empty() {
            out.push(value.to_owned());
        }
    }
}
fn compact(value: &Value, out: &mut Vec<String>) {
    if value.is_null() {
        return;
    }
    if value.is_string() {
        string(value, out);
    } else {
        out.push(value.to_string());
    }
}
fn content(value: &Value, out: &mut Vec<String>) {
    if value.is_string() {
        string(value, out);
        return;
    }
    if let Some(values) = value.as_array() {
        for value in values {
            content(value, out);
        }
        return;
    }
    if !value.is_object() {
        return;
    }
    match value["type"].as_str().unwrap_or("") {
        "text" => string(&value["text"], out),
        "thinking" => string(&value["thinking"], out),
        "document" => {
            if value["source"]["type"] == "text" {
                for v in [
                    &value["title"],
                    &value["context"],
                    &value["source"]["data"],
                    &value["source"]["content"],
                ] {
                    string(v, out);
                }
            }
        }
        "tool_use" | "server_tool_use" | "mcp_tool_use" => {
            string(&value["id"], out);
            string(&value["name"], out);
            compact(&value["input"], out);
        }
        "tool_result"
        | "mcp_tool_result"
        | "web_search_tool_result"
        | "web_fetch_tool_result"
        | "code_execution_tool_result"
        | "bash_code_execution_tool_result"
        | "text_editor_code_execution_tool_result" => {
            string(&value["tool_use_id"], out);
            string(&value["tool_call_id"], out);
            content(&value["content"], out);
        }
        "web_search_result" | "search_result" => {
            for key in ["source", "title", "url", "page_age"] {
                string(&value[key], out);
            }
            content(&value["content"], out);
        }
        "web_fetch_result" => {
            string(&value["url"], out);
            string(&value["retrieved_at"], out);
            content(&value["content"], out);
        }
        "code_execution_result"
        | "bash_code_execution_result"
        | "text_editor_code_execution_result" => {
            for key in ["stdout", "stderr", "return_code"] {
                string(&value[key], out);
            }
            content(&value["content"], out);
            content(&value["output"], out);
        }
        "tool_reference" => string(&value["tool_name"], out),
        "image" | "input_audio" | "audio" | "video" | "redacted_thinking" => {}
        "" => compact(value, out),
        _ => string(&value["text"], out),
    }
}
pub fn count(body: &[u8]) -> Result<i64, ExecutionError> {
    let root: Value = serde_json::from_slice(body)
        .map_err(|e| failure(http::StatusCode::BAD_REQUEST, e.to_string()))?;
    let mut parts = Vec::with_capacity(32);
    let system = &root["system"];
    if system.is_string() {
        string(system, &mut parts);
    } else if let Some(values) = system.as_array() {
        for value in values {
            if value.is_string() {
                string(value, &mut parts);
            } else if value["type"] == "text" {
                string(&value["text"], &mut parts);
            }
        }
    }
    if let Some(messages) = root["messages"].as_array() {
        for message in messages {
            string(&message["role"], &mut parts);
            content(&message["content"], &mut parts);
        }
    }
    if let Some(tools) = root["tools"].as_array() {
        for tool in tools {
            for key in ["type", "name", "description"] {
                string(&tool[key], &mut parts);
            }
            compact(&tool["input_schema"], &mut parts);
        }
    }
    if root["tool_choice"].is_string() {
        string(&root["tool_choice"], &mut parts);
    } else {
        string(&root["tool_choice"]["type"], &mut parts);
        string(&root["tool_choice"]["name"], &mut parts);
    }
    let format = &root["output_config"]["format"];
    if format.is_object() {
        string(&format["type"], &mut parts);
        compact(&format["schema"], &mut parts);
    }
    if parts.is_empty() {
        return Ok(0);
    }
    let encoder = ENCODER
        .as_ref()
        .map_err(|e| failure(http::StatusCode::INTERNAL_SERVER_ERROR, e.clone()))?;
    i64::try_from(encoder.encode_ordinary(&parts.join("\n")).len()).map_err(|_| {
        failure(
            http::StatusCode::INTERNAL_SERVER_ERROR,
            "Claude token count overflow",
        )
    })
}
