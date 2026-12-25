// Cumulative token snapshots and incremental Gemini-family content artifacts have different lifetimes.
use crate::translate::common::vertex_partial_args::{VertexPartialArgs, is_streaming};
use serde_json::{Map, Value};
use std::collections::{HashMap, HashSet};

struct ActiveCall {
    name: String,
    id: String,
    assembler: VertexPartialArgs,
}
impl ActiveCall {
    fn accepts(&self, call: &Value) -> bool {
        if call.get("args").is_some() && !is_streaming(call) {
            return false;
        }
        let id = call["id"].as_str().unwrap_or("").trim();
        let name = call["name"].as_str().unwrap_or("").trim();
        (id.is_empty() || self.id.is_empty() || id == self.id)
            && (name.is_empty()
                || name == self.name
                    && (!id.is_empty() && id == self.id || self.assembler.can_continue(call)))
    }
}

pub(crate) struct StreamUsage {
    detail: Map<String, Value>,
    requested: Option<Value>,
    active: HashMap<i64, ActiveCall>,
    seen: HashSet<(i64, String)>,
}
impl StreamUsage {
    pub(crate) fn new(request_payload: &[u8]) -> Self {
        let requested = serde_json::from_slice::<Value>(request_payload)
            .ok()
            .and_then(|value| request_image_details(&value));
        Self {
            detail: Map::new(),
            requested,
            active: HashMap::new(),
            seen: HashSet::new(),
        }
    }
    fn call(&mut self, candidate: i64, call: &Value) -> i64 {
        if !call.is_object() {
            return 0;
        }
        if let Some(active) = self.active.get_mut(&candidate)
            && active.accepts(call)
        {
            if !matches!(active.assembler.push(call), Ok((_, false))) {
                self.active.remove(&candidate);
            }
            return 0;
        }
        self.active.remove(&candidate);
        let name = call["name"].as_str().unwrap_or("").trim();
        let id = call["id"].as_str().unwrap_or("").trim();
        if is_streaming(call) {
            if name.is_empty() {
                return 0;
            }
            let mut active = ActiveCall {
                name: name.to_owned(),
                id: id.to_owned(),
                assembler: VertexPartialArgs::default(),
            };
            match active.assembler.push(call) {
                Ok((_, false)) => {
                    self.active.insert(candidate, active);
                }
                Ok((_, true)) => {}
                Err(_) => return 0,
            }
        } else if name.is_empty() && id.is_empty() && call.get("args").is_none() {
            return 0;
        }
        i64::from(id.is_empty() || self.seen.insert((candidate, id.to_owned())))
    }
    pub(crate) fn observe(&mut self, provider: &str, value: &Value) -> Option<&Map<String, Value>> {
        let Value::Object(mut update) = crate::usage::parse_provider(provider, value)? else {
            return None;
        };
        if matches!(provider, "interactions" | "gemini-interactions") {
            self.detail.extend(update);
            return Some(&self.detail);
        }
        let root = value.get("response").unwrap_or(value);
        let mut calls = 0;
        if let Some(candidates) = root["candidates"].as_array() {
            for (position, candidate) in candidates.iter().enumerate() {
                let index = candidate["index"].as_i64().unwrap_or(position as i64);
                if let Some(parts) = candidate
                    .pointer("/content/parts")
                    .and_then(Value::as_array)
                {
                    for part in parts {
                        for key in ["functionCall", "function_call"] {
                            if let Some(call) = part.get(key) {
                                calls += self.call(index, call);
                            }
                        }
                    }
                }
            }
        }
        if let Some(tools) = update
            .get_mut("tool_usage_details")
            .and_then(Value::as_object_mut)
        {
            tools.remove("tool_calls_requested");
        }
        if calls > 0 {
            update
                .entry("tool_usage_details")
                .or_insert_with(|| Value::Object(Map::new()))
                .as_object_mut()
                .unwrap()
                .insert("tool_calls_requested".into(), calls.into());
        }
        let has_tokens = [
            "input_tokens",
            "output_tokens",
            "total_tokens",
            "reasoning_tokens",
            "cached_tokens",
        ]
        .iter()
        .any(|key| {
            update
                .get(*key)
                .and_then(Value::as_i64)
                .is_some_and(|v| v != 0)
        });
        if provider != "antigravity" && !has_tokens {
            update.retain(|key, _| {
                matches!(
                    key.as_str(),
                    "tool_usage_details" | "web_search_requests" | "image_count" | "image_details"
                )
            });
        }
        if let Some(Value::Object(tools)) = update.remove("tool_usage_details") {
            let current = self
                .detail
                .entry("tool_usage_details")
                .or_insert_with(|| Value::Object(Map::new()))
                .as_object_mut()
                .unwrap();
            for (key, value) in tools {
                if matches!(
                    key.as_str(),
                    "tool_calls_requested" | "code_execution_calls"
                ) {
                    let previous = current.get(&key).and_then(Value::as_i64).unwrap_or(0);
                    if let Some(sum) = value.as_i64().and_then(|v| previous.checked_add(v)) {
                        current.insert(key, sum.into());
                    } else {
                        current.remove(&key);
                    }
                } else if key == "extra" {
                    if let Some(extra) = value.as_object() {
                        current
                            .entry(key)
                            .or_insert_with(|| Value::Object(Map::new()))
                            .as_object_mut()
                            .unwrap()
                            .extend(extra.clone());
                    }
                } else if value.as_i64() != Some(0) || !current.contains_key(&key) {
                    current.insert(key, value);
                }
            }
        }
        if let Some(images) = update
            .remove("image_count")
            .and_then(|v| v.as_i64())
            .filter(|v| *v > 0)
        {
            let previous = self
                .detail
                .get("image_count")
                .and_then(Value::as_i64)
                .unwrap_or(0);
            if let Some(sum) = previous.checked_add(images) {
                self.detail.insert("image_count".into(), sum.into());
            }
        }
        self.detail.extend(update);
        if self
            .detail
            .get("image_count")
            .and_then(Value::as_i64)
            .is_some_and(|v| v > 0)
            && let Some(requested) = &self.requested
        {
            self.detail
                .insert("requested_image_details".into(), requested.clone());
        }
        (!self.detail.is_empty()).then_some(&self.detail)
    }
}

pub(crate) fn request_image_details(request: &Value) -> Option<Value> {
    let mut details = Map::new();
    for (key, paths) in [
        ("size", &["/size"][..]),
        (
            "resolution",
            &["/resolution", "/image_config/resolution"][..],
        ),
        (
            "image_size",
            &[
                "/image_size",
                "/imageSize",
                "/image_config/image_size",
                "/image_config/imageSize",
                "/generationConfig/imageConfig/imageSize",
                "/generation_config/image_config/image_size",
                "/request/generationConfig/imageConfig/imageSize",
                "/request/generation_config/image_config/image_size",
                "/parameters/sampleImageSize",
            ][..],
        ),
        (
            "aspect_ratio",
            &[
                "/aspect_ratio",
                "/aspectRatio",
                "/image_config/aspect_ratio",
                "/image_config/aspectRatio",
                "/generationConfig/imageConfig/aspectRatio",
                "/generation_config/image_config/aspect_ratio",
                "/request/generationConfig/imageConfig/aspectRatio",
                "/request/generation_config/image_config/aspect_ratio",
                "/parameters/aspectRatio",
            ][..],
        ),
        ("quality", &["/quality"][..]),
        ("background", &["/background"][..]),
        ("output_format", &["/output_format"][..]),
        ("response_format", &["/response_format"][..]),
        (
            "mime_type",
            &[
                "/mime_type",
                "/mimeType",
                "/parameters/outputOptions/mimeType",
            ][..],
        ),
        ("input_fidelity", &["/input_fidelity"][..]),
    ] {
        if let Some(value) = paths.iter().find_map(|path| {
            request
                .pointer(path)
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
        }) {
            details.insert(key.into(), value.into());
        }
    }

    if details.is_empty()
        && let Some(tool) = request["tools"].as_array().and_then(|tools| {
            tools.iter().find(|tool| {
                tool["type"]
                    .as_str()
                    .is_some_and(|s| s.trim() == "image_generation")
            })
        })
    {
        return request_image_details(tool);
    }
    (!details.is_empty()).then_some(Value::Object(details))
}
pub(crate) fn nonstream_usage(
    provider: &str,
    value: &Value,
    request_payload: &[u8],
) -> Option<Value> {
    let mut detail = crate::usage::parse_provider(provider, value)?;
    if detail["image_count"].as_i64().is_some_and(|v| v > 0)
        && let Some(requested) = serde_json::from_slice::<Value>(request_payload)
            .ok()
            .and_then(|request| request_image_details(&request))
    {
        detail["requested_image_details"] = requested;
    }
    Some(detail)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn wrapped_antigravity_usage_retains_images_tools_and_frozen_request_settings() {
        let request = json!({"request":{"generationConfig":{"imageConfig":{"imageSize":" 2K ","aspectRatio":"16:9"}}}}).to_string();
        let image = json!({"response":{"candidates":[{"content":{"parts":[{"inlineData":{"mimeType":"image/png","data":"AA=="}},{"functionCall":{"id":"one","name":"run","args":{}}}]}}],"usageMetadata":{"promptTokenCount":5,"totalTokenCount":5}}});
        let unary = nonstream_usage("antigravity", &image, request.as_bytes()).unwrap();
        assert_eq!(unary["image_details"]["mime_type"], "image/png");
        assert_eq!(
            unary["requested_image_details"],
            json!({"image_size":"2K","aspect_ratio":"16:9"})
        );
        let mut stream = StreamUsage::new(request.as_bytes());
        stream.observe("antigravity", &image).unwrap();
        stream.observe("antigravity", &image).unwrap();
        let detail = stream
            .observe(
                "antigravity",
                &json!({"response":{"usageMetadata":{"promptTokenCount":7,"totalTokenCount":7}}}),
            )
            .unwrap();
        assert_eq!(detail["input_tokens"], 7);
        assert_eq!(detail["image_count"], 2);
        assert_eq!(detail["tool_usage_details"]["tool_calls_requested"], 1);
        assert_eq!(
            detail["requested_image_details"],
            json!({"image_size":"2K","aspect_ratio":"16:9"})
        );
    }

    #[test]
    fn cumulative_snapshots_preserve_optional_observations_and_apply_explicit_zero() {
        for provider in ["gemini", "antigravity"] {
            let mut stream = StreamUsage::new(b"{}");
            stream
                .observe(
                    provider,
                    &json!({"usageMetadata":{
                        "promptTokenCount":10,"candidatesTokenCount":1,"totalTokenCount":11,
                        "trafficType":"ON_DEMAND",
                        "promptTokensDetails":[{"modality":"IMAGE","tokenCount":10}]
                    }}),
                )
                .unwrap();
            let detail = stream
                .observe(
                    provider,
                    &json!({"usageMetadata":{
                        "promptTokenCount":10,"candidatesTokenCount":2,"totalTokenCount":12
                    }}),
                )
                .unwrap();
            assert_eq!(detail["image_input_tokens"], 10);
            assert_eq!(detail["upstream_service_tier"], "ON_DEMAND");
            assert_eq!(detail["total_tokens"], 12);
            let detail = stream
                .observe(
                    provider,
                    &json!({"usageMetadata":{
                        "promptTokenCount":10,"candidatesTokenCount":3,"totalTokenCount":13,
                        "promptTokensDetails":[{"modality":"IMAGE","tokenCount":0}]
                    }}),
                )
                .unwrap();
            assert_eq!(detail["image_input_tokens"], 0);
            assert_eq!(detail["upstream_service_tier"], "ON_DEMAND");
            assert_eq!(detail["total_tokens"], 13);
        }
    }
}
