use std::sync::{Arc, RwLock};

use bytes::Bytes;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use crate::{
    config::Config,
    core::usage_publication::{
        PluginUsageDelivery, PublishFuture, UsagePublisher, UsageReplacementFuture,
    },
    plugin::{adapters::PluginAdapter, services::UsageRecord},
};

use super::redis_output::RedisOutput;

pub struct UsagePublication {
    redis: Arc<RedisOutput>,
    config: Arc<RwLock<Arc<Config>>>,
    delivery: PluginUsageDelivery,
}

impl UsagePublication {
    pub fn new(
        redis: Arc<RedisOutput>,
        config: Arc<RwLock<Arc<Config>>>,
        plugins: Arc<RwLock<Arc<[Arc<PluginAdapter>]>>>,
    ) -> Self {
        Self {
            redis,
            config,
            delivery: PluginUsageDelivery::new(plugins),
        }
    }
}

impl UsagePublisher for UsagePublication {
    fn statistics_enabled(&self) -> bool {
        self.config
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .value
            .get("usage-statistics-enabled")
            .and_then(Value::as_bool)
            .unwrap_or(true)
    }
    fn publish<'a>(&'a self, record: UsageRecord, _cancel: CancellationToken) -> PublishFuture<'a> {
        Box::pin(async move {
            self.delivery.publish(&record).await;

            let statistics_enabled = self.statistics_enabled();
            if !queue_enabled(&record, statistics_enabled) || record.home_selection.is_some() {
                return;
            }
            if let Ok(payload) = serde_json::to_vec(&queue_record(&record)) {
                self.redis.publish_usage(Bytes::from(payload)).await;
            }
        })
    }
    fn begin_usage_replacement<'a>(
        &'a self,
        plugin_id: &'a str,
        cancel: CancellationToken,
    ) -> UsageReplacementFuture<'a> {
        Box::pin(self.delivery.begin(plugin_id, cancel))
    }
    fn finish_usage_replacement<'a>(&'a self, plugin_id: &'a str) -> PublishFuture<'a> {
        Box::pin(self.delivery.finish(plugin_id))
    }
    fn clear_usage_replacement(&self, plugin_id: &str) {
        self.delivery.clear(Some(plugin_id));
    }
    fn clear_usage_replacements(&self) {
        self.delivery.clear(None);
    }
}

pub(crate) fn queue_enabled(record: &UsageRecord, statistics_enabled: bool) -> bool {
    statistics_enabled
        || (!record.selection_id.trim().is_empty() && record.home_selection.is_some())
}

pub(crate) fn queue_record(record: &UsageRecord) -> Value {
    let mut detail = record.detail.clone();
    if !detail.is_object() {
        detail = json!({});
    }
    if detail.get("input_tokens").is_none() {
        detail["input_tokens"] = 0.into();
    }
    let detail = crate::usage::normalize_detail(&detail, &record.provider, &record.executor_type);
    let mut tokens = json!({
        "input_tokens": count(&detail, "input_tokens"),
        "output_tokens": count(&detail, "output_tokens"),
        "reasoning_tokens": count(&detail, "reasoning_tokens"),
        "cached_tokens": count(&detail, "cached_tokens"),
        "cache_read_tokens": count(&detail, "cache_read_tokens"),
        "cache_read_tokens_present": true,
        "cache_creation_tokens": count(&detail, "cache_creation_tokens"),
        "total_tokens": count(&detail, "total_tokens"),
    });
    if tokens["total_tokens"] == 0 {
        tokens["total_tokens"] = detail
            .pointer("/token_breakdown/total_tokens")
            .cloned()
            .unwrap_or(0.into());
    }
    for key in [
        "cache_creation_5m_tokens",
        "cache_creation_30m_tokens",
        "cache_creation_1h_tokens",
        "cache_creation_12h_tokens",
        "text_input_tokens",
        "image_input_tokens",
        "audio_input_tokens",
        "video_input_tokens",
        "file_input_tokens",
        "cached_text_tokens",
        "cached_image_tokens",
        "cached_audio_tokens",
        "text_output_tokens",
        "image_output_tokens",
        "audio_output_tokens",
        "accepted_prediction_tokens",
        "rejected_prediction_tokens",
    ] {
        if let Some(value) = detail.get(key).filter(|value| !value.is_null()) {
            tokens[key] = value.clone();
        }
    }
    let default_name = |value: &str| {
        if value.trim().is_empty() {
            "unknown".to_owned()
        } else {
            value.trim().to_owned()
        }
    };
    let model = default_name(&record.model);
    let session = canonical_session(&record.session_id);
    let parent = canonical_session(&record.parent_session_id);
    let status = record
        .failure
        .get("StatusCode")
        .and_then(Value::as_i64)
        .unwrap_or_default();
    let mut fail = json!({"status_code": if record.failed { if status > 0 { status } else { 500 } } else { 200 },
        "body": if record.failed { record.failure.get("Body").and_then(Value::as_str).unwrap_or_default().trim() } else { "" }});
    if record.failed && !record.failure_code.trim().is_empty() {
        fail["code"] = record.failure_code.trim().into();
    }
    let metadata = &record.client_metadata;
    let mut payload = json!({
        "timestamp": record.requested_at, "latency_ms": record.latency / 1_000_000, "ttft_ms": record.ttft / 1_000_000,
        "source": record.source, "auth_index": record.auth_index,
        "client_ip": metadata.client_ip, "resolved_client_ip": metadata.resolved_client_ip,
        "x_forwarded_for": metadata.x_forwarded_for, "user_agent": metadata.user_agent,
        "tokens": tokens, "failed": record.failed, "generate": record.generate, "stream": record.stream,
        "fail": fail, "accounting_version": 2, "token_breakdown": detail["token_breakdown"],
        "provider": default_name(&record.provider), "executor_type": default_name(&record.executor_type),
        "model": model, "alias": if record.alias.trim().is_empty() { model.as_str() } else { record.alias.trim() },
        "endpoint": record.endpoint.trim(), "auth_type": default_name(&record.auth_type),
        "api_key": record.api_key.trim(), "is_native_key": record.is_native_key,
        "request_id": record.request_context_id,
        "reasoning_effort": record.reasoning_effort.trim(),
        "service_tier": if record.service_tier.trim().is_empty() { "default" } else { record.service_tier.trim() },
    });
    for (key, value) in [
        ("base_url", record.base_url.as_str()),
        ("auth_id", record.auth_id.as_str()),
        ("access_token_sha256", record.access_token_sha256.as_str()),
        ("access_provider", record.access_provider.trim()),
        ("execution_id", record.request_id.trim()),
        ("selection_id", record.selection_id.trim()),
        (
            "trace_id",
            if record.trace_id.trim().is_empty() {
                ""
            } else {
                record.trace_id.trim()
            },
        ),
        ("session_id", session.as_str()),
        (
            "parent_session_id",
            if session.is_empty() || session == parent {
                ""
            } else {
                parent.as_str()
            },
        ),
        ("node_kind", metadata.node_kind.trim()),
        (
            "effective_service_tier",
            record.effective_service_tier.trim(),
        ),
        ("response_service_tier", record.response_service_tier.trim()),
        ("response_model", record.response_model.trim()),
    ] {
        if !value.is_empty() {
            payload[key] = value.into();
        }
    }
    if record.trace_id.trim().is_empty() {
        payload["trace_id"] = record.request_context_id.to_string().into();
    }
    if metadata.is_fork {
        payload["is_fork"] = true.into();
    }
    if metadata.is_compaction {
        payload["is_compaction"] = true.into();
    }
    if let Some(selection) = &record.home_selection {
        payload["home_selection"] = selection.clone();
    }
    if !record.response_headers.is_empty() {
        payload["response_headers"] = json!(record.response_headers);
    }
    for key in [
        "upstream_service_tier",
        "speed",
        "inference_geo",
        "cache_details",
        "web_search_requests",
        "image_count",
        "requested_image_details",
        "image_details",
        "media_counts",
        "tool_usage_details",
        "iterations",
        "cost_details",
    ] {
        if let Some(value) = detail.get(key).filter(|value| !value.is_null()) {
            if let Some(text) = value.as_str() {
                if !text.trim().is_empty() {
                    payload[key] = text.trim().into();
                }
            } else if !value.as_array().is_some_and(Vec::is_empty) {
                payload[key] = value.clone();
            }
        }
    }
    payload
}

fn count(detail: &Value, key: &str) -> i64 {
    detail.get(key).and_then(Value::as_i64).unwrap_or_default()
}

fn canonical_session(value: &str) -> String {
    use sha2::Digest;
    let mut value = value.trim();
    loop {
        if value.len() == 36 && uuid::Uuid::parse_str(value).is_ok() {
            return value.to_ascii_lowercase();
        }
        let prefix = [
            "lcp:v1:",
            "lcp:",
            "ctx:v1:",
            "ctx:",
            "codex:",
            "claude:",
            "header:",
            "session:",
            "affinity:",
            "slot:",
            "task:",
            "conv:",
            "thread:",
            "clientreq:",
            "geminicache:",
            "pck:",
            "user:",
            "execution:",
            "agy:",
            "derived:",
        ]
        .into_iter()
        .find(|prefix| value.starts_with(prefix));
        match prefix {
            Some(prefix) => value = value[prefix.len()..].trim(),
            None => break,
        }
    }
    if value.is_empty() {
        return String::new();
    }
    if let Some((_, candidate)) = value.split_once(':') {
        let candidate = candidate.trim();
        if candidate.len() == 36 && uuid::Uuid::parse_str(candidate).is_ok() {
            return candidate.to_ascii_lowercase();
        }
    }
    let mut hash = sha2::Sha256::new();
    hash.update(b"cpa:canonical-uuid:v1\0");
    hash.update(value.as_bytes());
    let digest = hash.finalize();
    let mut bytes = [0; 16];
    bytes.copy_from_slice(&digest[..16]);
    bytes[6] = (bytes[6] & 0x0f) | 0x80;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    uuid::Uuid::from_bytes(bytes).to_string()
}

#[cfg(test)]
mod tests {
    use super::{queue_enabled, queue_record};
    use crate::{core::ClientRequestMetadata, plugin::services::UsageRecord};
    use serde_json::{Value, json};

    #[test]
    fn queue_matches_pinned_go_handle_usage_export() {
        let fixture: Value = serde_json::from_slice(include_bytes!(
            "../../tests/fixtures/compat/usage-queue.json"
        ))
        .unwrap();
        assert_eq!(fixture["upstream_revision"], crate::core::UPSTREAM_REVISION);
        for case in fixture["cases"].as_array().unwrap() {
            let input = &case["record"];
            let mut wire = input.clone();
            wire["Generate"] = input["Generate"].as_bool().unwrap_or(true).into();
            if wire["ResponseHeaders"].is_null() {
                wire["ResponseHeaders"] = json!({});
            }
            let mut detail = serde_json::Map::new();
            for (native, name) in [
                ("InputTokens", "input_tokens"),
                ("OutputTokens", "output_tokens"),
                ("ReasoningTokens", "reasoning_tokens"),
                ("CachedTokens", "cached_tokens"),
                ("CacheReadTokens", "cache_read_tokens"),
                ("CacheCreationTokens", "cache_creation_tokens"),
                ("TotalTokens", "total_tokens"),
                ("TokenBreakdown", "token_breakdown"),
                ("CacheCreation5mTokens", "cache_creation_5m_tokens"),
                ("CacheCreation30mTokens", "cache_creation_30m_tokens"),
                ("CacheCreation1hTokens", "cache_creation_1h_tokens"),
                ("CacheCreation12hTokens", "cache_creation_12h_tokens"),
                ("TextInputTokens", "text_input_tokens"),
                ("ImageInputTokens", "image_input_tokens"),
                ("AudioInputTokens", "audio_input_tokens"),
                ("VideoInputTokens", "video_input_tokens"),
                ("FileInputTokens", "file_input_tokens"),
                ("CachedTextTokens", "cached_text_tokens"),
                ("CachedImageTokens", "cached_image_tokens"),
                ("CachedAudioTokens", "cached_audio_tokens"),
                ("TextOutputTokens", "text_output_tokens"),
                ("ImageOutputTokens", "image_output_tokens"),
                ("AudioOutputTokens", "audio_output_tokens"),
                ("AcceptedPredictionTokens", "accepted_prediction_tokens"),
                ("RejectedPredictionTokens", "rejected_prediction_tokens"),
                ("CacheDetails", "cache_details"),
                ("WebSearchRequests", "web_search_requests"),
                ("ImageCount", "image_count"),
                ("RequestedImageDetails", "requested_image_details"),
                ("ImageDetails", "image_details"),
                ("MediaCounts", "media_counts"),
                ("ToolUsageDetails", "tool_usage_details"),
                ("Iterations", "iterations"),
                ("CostDetails", "cost_details"),
                ("Speed", "speed"),
                ("InferenceGeo", "inference_geo"),
                ("UpstreamServiceTier", "upstream_service_tier"),
            ] {
                if let Some(value) = input["Detail"].get(native).filter(|value| !value.is_null()) {
                    detail.insert(name.into(), value.clone());
                }
            }
            wire["Detail"] = detail.into();
            wire["Failure"] =
                json!({"StatusCode":input["Fail"]["StatusCode"],"Body":input["Fail"]["Body"]});
            let mut record: UsageRecord = serde_json::from_value(wire).unwrap();
            record.failure_code = input["Fail"]["Code"].as_str().unwrap().into();
            record.access_token_sha256 = input["AccessTokenSHA256"].as_str().unwrap().into();
            record.home_selection =
                (!input["HomeSelection"].is_null()).then(|| input["HomeSelection"].clone());
            record.request_context_id = fixture["request_context_id"]
                .as_str()
                .unwrap()
                .parse()
                .unwrap();
            record.endpoint = case["endpoint"].as_str().unwrap().into();
            let metadata = &case["client_metadata"];
            record.client_metadata = ClientRequestMetadata {
                endpoint: Default::default(),
                client_ip: metadata["ClientIP"].as_str().unwrap().into(),
                resolved_client_ip: metadata["ResolvedClientIP"].as_str().unwrap().into(),
                x_forwarded_for: metadata["XForwardedFor"].as_str().unwrap().into(),
                user_agent: metadata["UserAgent"].as_str().unwrap().into(),
                node_kind: metadata["NodeKind"].as_str().unwrap().into(),
                is_fork: metadata["IsFork"].as_bool().unwrap(),
                is_compaction: metadata["IsCompaction"].as_bool().unwrap(),
            };
            if record.session_id.trim().is_empty() {
                record.session_id = metadata["SessionID"].as_str().unwrap().into();
                record.parent_session_id = metadata["ParentSessionID"].as_str().unwrap().into();
            } else if record.parent_session_id.trim().is_empty()
                && record.session_id.trim() == metadata["SessionID"].as_str().unwrap().trim()
            {
                record.parent_session_id = metadata["ParentSessionID"].as_str().unwrap().into();
            }
            let status = case["response_status"].as_i64().unwrap();
            record.failed |= status >= 400;
            if record.failed && record.failure["StatusCode"].as_i64().unwrap() <= 0 {
                record.failure["StatusCode"] = status.into();
            }
            let actual = if queue_enabled(&record, case["statistics_enabled"].as_bool().unwrap()) {
                queue_record(&record)
            } else {
                Value::Null
            };
            assert_eq!(actual, case["expected"], "{}", case["name"]);
        }
    }
}
