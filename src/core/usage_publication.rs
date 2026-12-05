use std::{collections::BTreeMap, future::Future, pin::Pin, sync::Arc, time::Instant};

use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{AttemptOutcome, CredentialSnapshot, ExecutionPhase, ObservedUsage, RequestContext};
use crate::plugin::services::UsageRecord;

pub type PublishFuture<'a> = Pin<Box<dyn Future<Output = ()> + Send + 'a>>;

pub trait UsagePublisher: Send + Sync {
    fn publish<'a>(&'a self, record: UsageRecord, cancel: CancellationToken) -> PublishFuture<'a>;
}

#[derive(Clone)]
pub(crate) struct UsageMetadata {
    pub execution_id: Uuid,
    pub model: Arc<str>,
    pub service_tier: Arc<str>,
    pub requested_service_tier: Arc<str>,
    pub operation: Arc<str>,
    pub stream: bool,
    pub executor_type: Arc<str>,
    pub base_url: Arc<str>,
    pub reasoning_effort: Arc<str>,
    pub is_native_key: bool,
    pub access_provider: Arc<str>,
    pub requested_at: DateTime<Utc>,
    pub started: Instant,
}

pub(crate) fn records(
    metadata: &UsageMetadata,
    context: &RequestContext,
    credential: &CredentialSnapshot,
    observed: &ObservedUsage,
    phases: &[(ExecutionPhase, ObservedUsage)],
    outcome: &AttemptOutcome,
    execution_id: Uuid,
    selection_id: &str,
    home_selection: Option<&Value>,
) -> Vec<UsageRecord> {
    if !matches!(
        metadata.operation.as_ref(),
        "generate" | "images" | "video" | "audio" | "search" | "realtime"
    ) {
        return Vec::new();
    }
    let mut records = Vec::with_capacity(
        observed.additional.len()
            + phases.len()
            + usize::from(
                phases.is_empty() && observed.terminal && observed.primary_detail.is_some(),
            ),
    );
    if phases.is_empty() {
        records.push(make_record(
            metadata,
            context,
            credential,
            execution_id,
            &metadata.model,
            &metadata.service_tier,
            &metadata.operation,
            false,
            !outcome.success,
            observed.primary_detail.as_ref().unwrap_or(&Value::Null),
            observed.first_token_event,
            outcome,
            selection_id,
            home_selection,
        ));
    }
    for additional in &observed.additional {
        records.push(make_record(
            metadata,
            context,
            credential,
            additional.execution_id,
            &additional.model,
            &additional.service_tier,
            &additional.operation,
            true,
            !outcome.success,
            &additional.detail,
            observed.first_token_event,
            outcome,
            selection_id,
            home_selection,
        ));
    }
    for (phase, usage) in phases {
        let failed = usage.failed || (usage.accepted && !usage.terminal);
        if phase.operation.as_ref() != "count_tokens" {
            records.push(make_record(
                metadata,
                context,
                credential,
                phase.execution_id,
                &phase.model,
                &phase.service_tier,
                &phase.operation,
                Some(phase.execution_id) != observed.primary_phase,
                failed || (Some(phase.execution_id) == observed.primary_phase && !outcome.success),
                usage.primary_detail.as_ref().unwrap_or(&Value::Null),
                usage.first_token_event,
                outcome,
                selection_id,
                home_selection,
            ));
        }
        for additional in &usage.additional {
            records.push(make_record(
                metadata,
                context,
                credential,
                additional.execution_id,
                &additional.model,
                &additional.service_tier,
                &additional.operation,
                true,
                failed,
                &additional.detail,
                usage.first_token_event,
                outcome,
                selection_id,
                home_selection,
            ));
        }
    }
    records
}

#[allow(clippy::too_many_arguments)]
fn make_record(
    metadata: &UsageMetadata,
    context: &RequestContext,
    credential: &CredentialSnapshot,
    execution_id: Uuid,
    model: &str,
    service_tier: &str,
    operation: &str,
    additional: bool,
    failed: bool,
    detail: &Value,
    first_token_event: Option<std::time::Duration>,
    outcome: &AttemptOutcome,
    selection_id: &str,
    home_selection: Option<&Value>,
) -> UsageRecord {
    let response_service_tier = detail
        .get("response_service_tier")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let response_model = detail
        .get("response_model")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let response_service_tier = response_service_tier.to_owned();
    let response_model = response_model.to_owned();
    let detail =
        crate::usage::normalize_detail(detail, &credential.provider, &metadata.executor_type);
    let mut response_headers = BTreeMap::<String, Vec<String>>::new();
    for name in [
        "content-type",
        "date",
        "retry-after",
        "request-id",
        "x-request-id",
    ] {
        for value in outcome.response_headers.get_all(name) {
            if let Ok(value) = value.to_str() {
                response_headers
                    .entry(name.to_owned())
                    .or_default()
                    .push(value.to_owned());
            }
        }
    }
    let base_url = safe_base_url(&metadata.base_url);
    let failure = json!({
        "StatusCode": outcome.status.unwrap_or(if failed { 500 } else { 200 }),
        "Body": "",
        "Code": outcome.error_code.as_deref().unwrap_or("")
    });
    UsageRecord {
        request_id: execution_id.to_string(),
        trace_id: context.trace_id.to_string(),
        selection_id: selection_id.to_owned(),
        provider: credential.provider.to_string(),
        base_url,
        executor_type: metadata.executor_type.to_string(),
        model: model.to_owned(),
        alias: context.requested_model.to_string(),
        api_key: client_identity(context),
        is_native_key: metadata.is_native_key,
        access_provider: metadata.access_provider.to_string(),
        session_id: context.session_id.as_deref().unwrap_or_default().to_owned(),
        parent_session_id: context
            .parent_session_id
            .as_deref()
            .unwrap_or_default()
            .to_owned(),
        auth_id: credential.id.to_string(),
        auth_index: credential.auth_index.to_string(),
        auth_type: if credential
            .attributes
            .get("api_key")
            .is_some_and(|key| !key.is_empty())
        {
            "api_key".into()
        } else {
            "oauth".into()
        },
        source: source_identity(credential),
        reasoning_effort: metadata.reasoning_effort.to_string(),
        service_tier: metadata.requested_service_tier.to_string(),
        effective_service_tier: service_tier.to_owned(),
        response_service_tier: response_service_tier.to_owned(),
        response_model: response_model.to_owned(),
        generate: operation != "count_tokens",
        stream: metadata.stream,
        requested_at: metadata
            .requested_at
            .to_rfc3339_opts(SecondsFormat::Millis, true),
        latency: metadata.started.elapsed().as_millis().min(i64::MAX as u128) as i64,
        ttft: first_token_event
            .map(|duration| duration.as_millis().min(i64::MAX as u128) as i64)
            .unwrap_or_default(),
        failed,
        failure,
        detail,
        response_headers,
        request_context_id: context.request_id,
        endpoint: context.route.to_string(),
        operation: operation.to_owned(),
        home_selection: home_selection.cloned().map(|mut value| {
            if additional {
                value["additional"] = Value::Bool(true);
            }
            value
        }),
    }
}

pub(crate) fn safe_base_url(value: &str) -> String {
    let Ok(mut url) = url::Url::parse(value) else {
        return String::new();
    };
    let _ = url.set_username("");
    let _ = url.set_password(None);
    url.set_query(None);
    url.set_fragment(None);
    url.to_string()
}

pub(crate) fn client_identity(context: &RequestContext) -> String {
    context
        .key_id
        .map(|id| format!("client-key:{id}"))
        .or_else(|| {
            context.client_key_hash.map(|hash| {
                use std::fmt::Write;
                let mut identity = String::with_capacity(71);
                identity.push_str("sha256:");
                for byte in hash {
                    write!(identity, "{byte:02x}").expect("format into string");
                }
                identity
            })
        })
        .unwrap_or_default()
}

pub(crate) fn source_identity(credential: &CredentialSnapshot) -> String {
    credential
        .metadata
        .get("project_id")
        .or_else(|| credential.metadata.get("project"))
        .filter(|_| credential.provider.as_ref() == "vertex")
        .or_else(|| credential.metadata.get("email"))
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .unwrap_or(if credential.auth_index.is_empty() {
            &credential.id
        } else {
            &credential.auth_index
        })
        .to_owned()
}

#[cfg(test)]
mod tests {
    use super::safe_base_url;

    #[test]
    fn strips_credentials_and_query_from_upstream_url() {
        assert_eq!(
            safe_base_url("https://user:secret@example.test/path?api_key=hidden"),
            "https://example.test/path"
        );
    }
}
