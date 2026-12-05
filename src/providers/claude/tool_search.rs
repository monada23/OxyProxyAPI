use super::{failure, wire};
use crate::core::{CredentialSnapshot, ExecutionError};
use bytes::Bytes;
use serde_json::Value;
pub fn supported(auth: &CredentialSnapshot, model: &str) -> bool {
    let model = model
        .rsplit('/')
        .next()
        .unwrap_or(model)
        .split('[')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    if ["claude-3", "claude-2", "claude-instant"]
        .iter()
        .any(|p| model.starts_with(p))
        || matches!(
            model.as_str(),
            "claude-opus-4"
                | "claude-opus-4-0"
                | "claude-opus-4-20250514"
                | "claude-opus-4-1"
                | "claude-opus-4-1-20250805"
                | "claude-sonnet-4"
                | "claude-sonnet-4-0"
                | "claude-sonnet-4-20250514"
        )
    {
        return false;
    }
    let base = wire::attr(auth, "base_url").trim();
    base.is_empty()
        || url::Url::parse(base).is_ok_and(|u| wire::first_party(&u))
        || wire::attr(auth, "native_tool_search")
            .trim()
            .eq_ignore_ascii_case("true")
}
pub fn strip(payload: &Bytes) -> Result<Bytes, ExecutionError> {
    if payload.is_empty() {
        return Ok(payload.clone());
    }
    let mut value: Value = serde_json::from_slice(payload)
        .map_err(|e| failure(http::StatusCode::BAD_REQUEST, e.to_string()))?;
    if let Some(tools) = value["tools"].as_array_mut() {
        tools.retain(|t| {
            !(t["type"]
                .as_str()
                .is_some_and(|s| s.trim() == "tool_search")
                && t["execution"]
                    .as_str()
                    .is_some_and(|s| s.trim() == "client"))
        });
    }
    if let Some(input) = value["input"].as_array_mut() {
        input.retain_mut(|item| {
            if matches!(
                item["type"].as_str().map(str::trim),
                Some("tool_search_call" | "tool_search_output")
            ) {
                return false;
            }
            if item["type"] == "additional_tools"
                && let Some(tools) = item["tools"].as_array_mut()
            {
                tools.retain(|t| {
                    !(t["type"]
                        .as_str()
                        .is_some_and(|s| s.trim() == "tool_search")
                        && t["execution"]
                            .as_str()
                            .is_some_and(|s| s.trim() == "client"))
                });
            }
            true
        });
    }
    Ok(Bytes::from(value.to_string()))
}
