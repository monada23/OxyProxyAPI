use std::sync::{Arc, RwLock};

use bytes::Bytes;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use crate::{
    config::Config,
    core::usage_publication::{PublishFuture, UsagePublisher},
    plugin::{HostServices, adapters::PluginAdapter, services::UsageRecord},
};

use super::redis_output::RedisOutput;

pub struct UsagePublication {
    redis: Arc<RedisOutput>,
    config: Arc<RwLock<Arc<Config>>>,
    plugins: Arc<RwLock<Arc<[Arc<PluginAdapter>]>>>,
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
            plugins,
        }
    }
}

impl UsagePublisher for UsagePublication {
    fn publish<'a>(&'a self, record: UsageRecord, cancel: CancellationToken) -> PublishFuture<'a> {
        Box::pin(async move {
            let plugins = self
                .plugins
                .read()
                .unwrap_or_else(|error| error.into_inner())
                .clone();
            HostServices::publish_usage(&plugins, &record, cancel).await;

            let config = self
                .config
                .read()
                .unwrap_or_else(|error| error.into_inner())
                .clone();
            let statistics_enabled = config
                .value
                .get("usage-statistics-enabled")
                .and_then(Value::as_bool)
                .unwrap_or(true);
            if !statistics_enabled || record.home_selection.is_some() {
                return;
            }
            if let Ok(payload) = serde_json::to_vec(&queue_record(&record)) {
                self.redis.publish_usage(Bytes::from(payload)).await;
            }
        })
    }
}

fn queue_record(record: &UsageRecord) -> Value {
    let detail = &record.detail;
    let mut tokens = json!({
        "input_tokens": count(detail, "input_tokens"),
        "output_tokens": count(detail, "output_tokens"),
        "reasoning_tokens": count(detail, "reasoning_tokens"),
        "cached_tokens": count(detail, "cached_tokens"),
        "cache_read_tokens": count(detail, "cache_read_tokens"),
        "cache_read_tokens_present": true,
        "cache_creation_tokens": count(detail, "cache_creation_tokens"),
        "total_tokens": count(detail, "total_tokens"),
    });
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
        if let Some(value) = detail.get(key) {
            tokens[key] = value.clone();
        }
    }
    let mut payload = json!({
        "timestamp": record.requested_at,
        "latency_ms": record.latency,
        "ttft_ms": record.ttft,
        "source": record.source,
        "auth_index": record.auth_index,
        "tokens": tokens,
        "failed": record.failed,
        "generate": record.generate,
        "stream": record.stream,
        "fail": {"status_code":record.failure.get("StatusCode"),"body":"","code":record.failure.get("Code")},
        "accounting_version": 2,
        "token_breakdown": detail.get("token_breakdown"),
        "provider": record.provider,
        "base_url": record.base_url,
        "auth_id": record.auth_id,
        "executor_type": record.executor_type,
        "model": record.model,
        "alias": record.alias,
        "endpoint": record.endpoint,
        "operation": record.operation,
        "auth_type": record.auth_type,
        "api_key": record.api_key,
        "is_native_key": record.is_native_key,
        "access_provider": record.access_provider,
        "request_id": record.request_context_id,
        "execution_id": record.request_id,
        "selection_id": record.selection_id,
        "home_selection": record.home_selection,
        "trace_id": record.trace_id,
        "session_id": record.session_id,
        "parent_session_id": record.parent_session_id,
        "reasoning_effort": record.reasoning_effort,
        "service_tier": record.service_tier,
        "effective_service_tier": record.effective_service_tier,
        "response_service_tier": record.response_service_tier,
        "response_model": record.response_model,
        "response_headers": record.response_headers,
    });
    let Some(object) = payload.as_object_mut() else {
        return payload;
    };
    if !detail
        .as_object()
        .is_some_and(|fields| fields.keys().any(|key| key.ends_with("_tokens")))
    {
        object.remove("tokens");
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
        if let Some(value) = detail.get(key) {
            object.insert(key.to_owned(), value.clone());
        }
    }
    payload
}

fn count(detail: &Value, key: &str) -> i64 {
    detail.get(key).and_then(Value::as_i64).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::queue_record;
    use crate::plugin::services::UsageRecord;
    use serde_json::json;

    #[test]
    fn output_projects_normalized_usage_without_exposing_internal_fields() {
        let record = UsageRecord {
            request_id: "execution".into(),
            request_context_id: uuid::Uuid::nil(),
            endpoint: "/v1/chat/completions".into(),
            detail: json!({"input_tokens":3,"token_breakdown":{"schema_version":2,"quality":"complete"},"media_counts":{"completion_media":1}}),
            api_key: "client-key:4".into(),
            ..Default::default()
        };
        let payload = queue_record(&record);
        assert_eq!(payload["execution_id"], "execution");
        assert_eq!(payload["endpoint"], "/v1/chat/completions");
        assert_eq!(payload["tokens"]["input_tokens"], 3);
        assert_eq!(payload["media_counts"]["completion_media"], 1);
        assert_eq!(payload["api_key"], "client-key:4");
    }
}
