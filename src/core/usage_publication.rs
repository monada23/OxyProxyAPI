use std::{future::Future, pin::Pin, sync::Arc, time::Instant};

use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{AttemptOutcome, CredentialSnapshot, ExecutionPhase, ObservedUsage, RequestContext};
use crate::plugin::services::UsageRecord;

mod plugin_delivery;
pub(crate) use plugin_delivery::PluginUsageDelivery;

pub type PublishFuture<'a> = Pin<Box<dyn Future<Output = ()> + Send + 'a>>;
pub type UsageReplacementFuture<'a> = Pin<Box<dyn Future<Output = bool> + Send + 'a>>;

pub trait UsagePublisher: Send + Sync {
    fn publish<'a>(&'a self, record: UsageRecord, cancel: CancellationToken) -> PublishFuture<'a>;
    fn statistics_enabled(&self) -> bool {
        true
    }
    fn begin_usage_replacement<'a>(
        &'a self,
        _plugin_id: &'a str,
        cancel: CancellationToken,
    ) -> UsageReplacementFuture<'a> {
        Box::pin(async move { !cancel.is_cancelled() })
    }
    fn finish_usage_replacement<'a>(&'a self, _plugin_id: &'a str) -> PublishFuture<'a> {
        Box::pin(async {})
    }
    fn clear_usage_replacement(&self, _plugin_id: &str) {}
    fn clear_usage_replacements(&self) {}
}

#[derive(Clone)]
pub(crate) struct UsageMetadata {
    pub execution_id: Uuid,
    pub model: Arc<str>,
    pub service_tier: Arc<str>,
    pub request: super::execution::RequestUsage,
    pub operation: Arc<str>,
    pub stream: bool,
    pub executor_type: Arc<str>,
    pub direct_plugin_id: Option<Arc<str>>,
    pub internal_source: bool,
    pub base_url: Arc<str>,
    pub reasoning_effort: Arc<str>,
    pub home_result_model: Arc<str>,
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
    principal: Option<&str>,
    policy: Option<&super::request_scoped::Policy>,
) -> Vec<UsageRecord> {
    if !matches!(
        metadata.operation.as_ref(),
        "generate" | "images" | "video" | "audio" | "search"
    ) {
        return Vec::new();
    }
    let mut records = Vec::with_capacity(
        observed.additional.len() + phases.len() + usize::from(phases.is_empty()),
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
            observed.first_token_event.or(observed.first_byte),
            outcome,
            selection_id,
            home_selection,
            principal,
            None,
            observed.reasoning_effort.as_deref(),
            observed.access_token_sha256.as_deref(),
            observed.executor_type.as_deref(),
        ));
    }
    for additional in &observed.additional {
        records.push(make_record(
            metadata,
            context,
            credential,
            additional.execution_id,
            &additional.model,
            &metadata.service_tier,
            &additional.operation,
            true,
            false,
            &additional.detail,
            observed.first_token_event.or(observed.first_byte),
            outcome,
            selection_id,
            home_selection,
            principal,
            None,
            observed.reasoning_effort.as_deref(),
            observed.access_token_sha256.as_deref(),
            observed.executor_type.as_deref(),
        ));
    }
    for (phase, usage) in phases {
        let failed = usage.failed || usage.failure.is_some() || (usage.accepted && !usage.terminal);
        let primary = Some(phase.execution_id) == observed.primary_phase;
        let mut phase_outcome = if primary {
            outcome.clone()
        } else {
            AttemptOutcome {
                success: !failed,
                status: Some(if failed { 500 } else { 200 }),
                ..Default::default()
            }
        };
        phase_outcome.response_headers = usage.response_headers.clone();
        if let Some(error) = &usage.failure {
            phase_outcome.success = false;
            phase_outcome.status = Some(error.status.as_u16());
            phase_outcome.error_message = Some(if error.body.is_empty() {
                error.message.as_ref().into()
            } else {
                String::from_utf8_lossy(&error.body).into_owned().into()
            });
            phase_outcome.request_scoped = error.request_scoped;
            phase_outcome.stream_truncated = error.stream_truncated;
            let action = policy.and_then(|policy| {
                policy.action(
                    error.status.as_u16(),
                    phase_outcome.error_message.as_deref().unwrap_or_default(),
                )
            });
            phase_outcome.error_code = if error.stream_truncated {
                Some("stream_truncated".into())
            } else if let Some(action) = action {
                use super::request_scoped::Action;
                Some(match action {
                    Action::Stop | Action::Continue => "request_scoped".into(),
                    Action::StopAndCooldown | Action::ContinueAndCooldown => {
                        "force_cooldown".into()
                    }
                })
            } else {
                error.request_scoped.then(|| "request_scoped".into())
            };
        }
        let (requested_at, elapsed) = phase.observation.started_at();
        let timing = Some((requested_at, usage.completed.unwrap_or(elapsed)));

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
                usage.first_token_event.or(usage.first_byte),
                &phase_outcome,
                selection_id,
                home_selection,
                principal,
                timing,
                usage.reasoning_effort.as_deref(),
                usage
                    .access_token_sha256
                    .as_deref()
                    .or(observed.access_token_sha256.as_deref()),
                usage
                    .executor_type
                    .as_deref()
                    .or(observed.executor_type.as_deref()),
            ));
        }
        for additional in &usage.additional {
            records.push(make_record(
                metadata,
                context,
                credential,
                additional.execution_id,
                &additional.model,
                &phase.service_tier,
                &additional.operation,
                true,
                false,
                &additional.detail,
                usage.first_token_event.or(usage.first_byte),
                &phase_outcome,
                selection_id,
                home_selection,
                principal,
                timing,
                usage.reasoning_effort.as_deref(),
                usage
                    .access_token_sha256
                    .as_deref()
                    .or(observed.access_token_sha256.as_deref()),
                usage
                    .executor_type
                    .as_deref()
                    .or(observed.executor_type.as_deref()),
            ));
        }
    }
    if let Some(attribution) = &observed.plugin_attribution {
        for record in &mut records {
            if record.auth_index.is_empty() {
                record.auth_index = attribution.auth_index.trim().to_owned();
            }
            if record.auth_type.is_empty() {
                record.auth_type = attribution.auth_type.trim().to_owned();
            }
            let source = attribution.source.trim();
            if !source.is_empty() {
                record.source = source.to_owned();
            }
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
    principal: Option<&str>,
    timing: Option<(DateTime<Utc>, std::time::Duration)>,
    reasoning_effort: Option<&str>,
    access_token_sha256: Option<&str>,
    executor_type: Option<&str>,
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
    let detail = crate::usage::normalize_detail(
        detail,
        &credential.provider,
        executor_type.unwrap_or(&metadata.executor_type),
    );
    let base_url = safe_base_url(&metadata.base_url);
    let failure = json!({
        "StatusCode": if failed { outcome.status.unwrap_or(500) } else { 0 },
        "Body": if failed { outcome.error_message.as_deref().unwrap_or("") } else { "" }
    });
    UsageRecord {
        request_id: execution_id.to_string(),
        trace_id: context.trace_id.to_string(),
        selection_id: selection_id.to_owned(),
        provider: metadata
            .direct_plugin_id
            .as_deref()
            .unwrap_or(&credential.provider)
            .to_owned(),
        base_url,
        executor_type: executor_type.unwrap_or(&metadata.executor_type).to_owned(),
        model: model.to_owned(),
        alias: context.requested_model.to_string(),
        api_key: principal
            .filter(|value| !value.trim().is_empty())
            .unwrap_or(&context.access.principal)
            .to_owned(),
        is_native_key: context.access.is_native_key,
        access_provider: context.access.provider.to_string(),
        session_id: context.session_id.as_deref().unwrap_or_default().to_owned(),
        parent_session_id: context
            .parent_session_id
            .as_deref()
            .unwrap_or_default()
            .to_owned(),
        auth_id: credential.id.to_string(),
        auth_index: credential.auth_index.to_string(),
        auth_type: match crate::scheduler::auth_kind(credential) {
            Some(crate::scheduler::CandidateAuthKind::ApiKey) => "apikey",
            Some(crate::scheduler::CandidateAuthKind::OAuth) => "oauth",
            None => "",
        }
        .into(),
        source: source_identity(
            credential,
            principal
                .filter(|value| !value.trim().is_empty())
                .unwrap_or(&context.access.principal),
        ),
        reasoning_effort: reasoning_effort
            .unwrap_or(&metadata.reasoning_effort)
            .to_owned(),
        service_tier: metadata.request.tier.to_string(),
        effective_service_tier: service_tier.to_owned(),
        response_service_tier: response_service_tier.to_owned(),
        response_model: response_model.to_owned(),
        generate: metadata.request.generate && operation != "count_tokens",
        stream: metadata.stream,
        requested_at: timing
            .map_or(metadata.requested_at, |(requested_at, _)| requested_at)
            .with_timezone(&chrono::Local)
            .to_rfc3339_opts(SecondsFormat::AutoSi, true),
        latency: timing
            .map_or_else(|| metadata.started.elapsed(), |(_, duration)| duration)
            .as_nanos()
            .min(i64::MAX as u128) as i64,
        ttft: first_token_event
            .map(|duration| duration.as_nanos().min(i64::MAX as u128) as i64)
            .unwrap_or_default(),
        failed,
        failure,
        detail,
        // Raw upstream metadata belongs to trusted usage subscribers, not public responses or logs.
        response_headers: crate::logging::header_values(&outcome.response_headers),
        request_context_id: context.request_id,
        endpoint: if context.client_metadata.endpoint.is_empty() {
            context.route.to_string()
        } else {
            context.client_metadata.endpoint.to_string()
        },
        client_metadata: context.client_metadata.clone(),
        access_token_sha256: access_token_sha256
            .map(str::to_owned)
            .unwrap_or_else(|| super::observation::access_token_fingerprint(credential)),
        failure_code: if failed {
            if outcome.stream_truncated {
                "stream_truncated".to_owned()
            } else {
                match outcome.error_code.as_deref() {
                    Some(code @ ("request_scoped" | "force_cooldown" | "stream_truncated")) => {
                        code.to_owned()
                    }
                    _ => String::new(),
                }
            }
        } else {
            String::new()
        },
        home_selection: home_selection.cloned().map(|mut value| {
            if !metadata.home_result_model.is_empty() {
                value["result_model"] = Value::String(metadata.home_result_model.to_string());
            }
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

pub(crate) fn source_identity(credential: &CredentialSnapshot, principal: &str) -> String {
    let text = |key: &str| {
        credential
            .metadata
            .get(key)
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
    };
    if credential.provider.trim().eq_ignore_ascii_case("vertex") {
        for key in ["project_id", "project"] {
            if !text(key).is_empty() {
                return text(key).to_owned();
            }
        }
    }
    let key = credential
        .attributes
        .get("api_key")
        .map(String::as_str)
        .unwrap_or("")
        .trim();
    let account = match crate::scheduler::auth_kind(credential) {
        Some(crate::scheduler::CandidateAuthKind::ApiKey) => key,
        Some(crate::scheduler::CandidateAuthKind::OAuth) if text("email").is_empty() => credential
            .metadata
            .get("service_account")
            .and_then(|value| value.get("client_email"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim(),
        _ => text("email"),
    };
    [account, text("email"), key, principal.trim()]
        .into_iter()
        .find(|value| !value.is_empty())
        .unwrap_or("")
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

#[cfg(test)]
mod phase_tests {
    use super::*;
    use crate::core::{AccessIdentity, ExecutionError, ExecutionObservation};
    use bytes::Bytes;
    use http::{HeaderMap, HeaderValue, StatusCode};
    use std::time::Duration;

    #[tokio::test]
    async fn phase_records_keep_concrete_failures_timing_and_home_principal() {
        let parent = ExecutionObservation::default();
        let draft = parent
            .begin_phase("draft".into(), "default".into(), "generate".into())
            .await
            .unwrap();
        let reviewer = parent
            .begin_phase("reviewer".into(), "default".into(), "generate".into())
            .await
            .unwrap();
        let final_phase = parent
            .begin_phase("final".into(), "priority".into(), "generate".into())
            .await
            .unwrap();
        draft.observation.mark_terminal();
        draft.observation.observe_reasoning_effort("low".into());
        reviewer.observation.observe_reasoning_effort("high".into());
        final_phase
            .observation
            .observe_reasoning_effort("medium".into());
        parent.observe_access_token_fingerprint(&CredentialSnapshot {
            metadata: [("access_token".into(), json!("abc"))].into(),
            ..Default::default()
        });
        reviewer
            .observation
            .observe_access_token_fingerprint(&CredentialSnapshot::default());
        final_phase
            .observation
            .observe_executor_type("CodexExecutor".into());
        let mut headers = HeaderMap::new();
        headers.insert(
            "x-request-id",
            HeaderValue::from_static("reviewer-upstream"),
        );
        reviewer
            .observation
            .record_failure(Arc::new(ExecutionError {
                status: StatusCode::TOO_MANY_REQUESTS,
                message: "reviewer quota".into(),
                body: Bytes::from_static(b"reviewer concrete body"),
                headers,
                retry_after: None,
                request_scoped: false,
                credential_scoped: true,
                stream_truncated: false,
                transient_rate_limit: false,
                accepted: true,
                replay: Default::default(),
                home_request_retry: None,
                home_scheduler_rejected: false,
            }));
        final_phase.observation.mark_terminal();
        final_phase.observation.publish_additional(
            "image-child".into(),
            "".into(),
            "images".into(),
            json!({"input_tokens":1}),
        );
        parent.select_primary(&draft).unwrap();
        let mut observed = parent.take();
        let mut phases: Vec<_> = observed
            .phases
            .drain(..)
            .enumerate()
            .map(|(index, phase)| {
                let mut usage = phase.observation.take();
                usage.completed = Some(
                    Duration::from_millis((index as u64 + 1) * 10) + Duration::from_nanos(321),
                );
                (phase, usage)
            })
            .collect();
        let context = RequestContext {
            access: AccessIdentity {
                principal: "config-principal".into(),
                provider: "config-inline".into(),
                is_native_key: true,
                metadata: Default::default(),
            },
            client_key_hash: Some([7; 32]),
            request_id: Uuid::nil(),
            trace_id: "trace".into(),
            scope: Default::default(),
            client_metadata: Default::default(),
            requested_model: "alias".into(),
            route: "/v1/responses".into(),
            source_format: "openai".into(),
            target_format: "openai".into(),
            session_id: None,
            parent_session_id: None,
            execution_session_id: None,
            translation_hooks: None,
            caller_scope: "caller".into(),
            http_log: None,
            plugin_nested_execution: None,
            antigravity_credits: false,
            request_capture: None,
        };
        let metadata = UsageMetadata {
            execution_id: Uuid::new_v4(),
            model: "draft".into(),
            service_tier: "default".into(),
            request: crate::core::execution::RequestUsage::parse(br#"{"service_tier":"default"}"#),
            operation: "generate".into(),
            stream: false,
            executor_type: "copilot".into(),
            direct_plugin_id: None,
            internal_source: false,
            base_url: "".into(),
            reasoning_effort: "".into(),
            home_result_model: "copilot/fusion-high".into(),
            requested_at: Utc::now(),
            started: Instant::now(),
        };
        let outcome = AttemptOutcome {
            success: true,
            status: Some(200),
            ..Default::default()
        };
        let records = records(
            &metadata,
            &context,
            &CredentialSnapshot::default(),
            &observed,
            &phases,
            &outcome,
            metadata.execution_id,
            "selection",
            Some(&json!({"model":"route","reused":true})),
            Some("home-user-key"),
            None,
        );
        for (code, truncated, expected) in [
            ("request_scoped", false, "request_scoped"),
            ("force_cooldown", false, "force_cooldown"),
            ("force_cooldown", true, "stream_truncated"),
            ("tos_violation", false, ""),
            ("transient_transport", false, ""),
        ] {
            let failed = super::records(
                &metadata,
                &context,
                &CredentialSnapshot::default(),
                &ObservedUsage::default(),
                &[],
                &AttemptOutcome {
                    error_code: Some(code.into()),
                    stream_truncated: truncated,
                    status: Some(429),
                    error_message: Some("provider body".into()),
                    ..Default::default()
                },
                metadata.execution_id,
                "selection",
                None,
                None,
                None,
            );
            assert_eq!(failed[0].failure_code, expected);
            assert_eq!(
                failed[0].failure,
                json!({"StatusCode":429,"Body":"provider body"})
            );
        }
        assert_eq!(records.len(), 4);
        assert_eq!(
            records
                .iter()
                .map(|record| record.reasoning_effort.as_str())
                .collect::<Vec<_>>(),
            ["low", "high", "medium", "medium"]
        );
        assert_eq!(
            records[0].access_token_sha256,
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(records[1].access_token_sha256, "");
        assert_eq!(records[2].executor_type, "CodexExecutor");
        assert_eq!(records[3].executor_type, "CodexExecutor");
        assert!(records.iter().all(
            |record| record.home_selection.as_ref().unwrap()["result_model"]
                == "copilot/fusion-high"
        ));
        assert_eq!(
            records
                .iter()
                .map(|record| record.latency)
                .collect::<Vec<_>>(),
            [10_000_321, 20_000_321, 30_000_321, 30_000_321]
        );
        assert!(
            records
                .iter()
                .all(|record| record.api_key == "home-user-key")
        );
        assert!(!records[0].failed);
        assert!(records[1].failed);
        assert_eq!(
            records[1].failure,
            json!({"StatusCode":429,"Body":"reviewer concrete body"})
        );
        assert_eq!(
            records[1].response_headers["X-Request-Id"],
            ["reviewer-upstream"]
        );
        assert!(!records[2].failed);
        assert!(!records[3].failed);
        assert_eq!(
            records[0]
                .home_selection
                .as_ref()
                .unwrap()
                .get("additional"),
            None
        );
        assert!(
            records[1..]
                .iter()
                .all(|record| record.home_selection.as_ref().unwrap()["additional"] == true)
        );
        assert_ne!(records[0].request_id, records[1].request_id);
        let local = super::records(
            &metadata,
            &context,
            &CredentialSnapshot::default(),
            &observed,
            &phases,
            &outcome,
            metadata.execution_id,
            "",
            None,
            None,
            None,
        );
        assert!(
            local
                .iter()
                .all(|record| record.api_key == "config-principal")
        );
        observed.access_token_sha256 = None;
        for (_, phase) in &mut phases {
            phase.access_token_sha256 = None;
        }
        for (credential, kind, source, fingerprint) in [
            (
                CredentialSnapshot {
                    attributes: [("api_key".into(), " upstream-key ".into())].into(),
                    ..Default::default()
                },
                "apikey",
                "upstream-key",
                "",
            ),
            (
                CredentialSnapshot {
                    metadata: [
                        ("accessToken".into(), json!(" abc ")),
                        ("email".into(), json!(" account@example.test ")),
                    ]
                    .into(),
                    ..Default::default()
                },
                "oauth",
                "account@example.test",
                "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
            ),
            (
                CredentialSnapshot {
                    metadata: [
                        ("Token".into(), json!({"accessToken":" abc "})),
                        (
                            "service_account".into(),
                            json!({"client_email":"service@example.test"}),
                        ),
                    ]
                    .into(),
                    ..Default::default()
                },
                "oauth",
                "service@example.test",
                "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
            ),
            (
                CredentialSnapshot {
                    provider: "vertex".into(),
                    metadata: [
                        ("project_id".into(), json!(" ")),
                        ("project".into(), json!(" project-a ")),
                    ]
                    .into(),
                    ..Default::default()
                },
                "",
                "project-a",
                "",
            ),
            (CredentialSnapshot::default(), "", "config-principal", ""),
        ] {
            let inherited = super::records(
                &metadata,
                &context,
                &credential,
                &observed,
                &phases,
                &outcome,
                metadata.execution_id,
                "",
                None,
                Some("  "),
                None,
            );
            for record in inherited {
                assert_eq!(record.api_key, "config-principal");
                assert_eq!(record.auth_type, kind);
                assert_eq!(record.source, source);
                assert_eq!(record.access_token_sha256, fingerprint);
            }
        }
        let failed_outcome = AttemptOutcome {
            success: false,
            status: Some(502),
            ..Default::default()
        };
        let failed_primary = super::records(
            &metadata,
            &context,
            &CredentialSnapshot::default(),
            &observed,
            &phases,
            &failed_outcome,
            metadata.execution_id,
            "",
            None,
            None,
            None,
        );
        assert!(failed_primary[0].failed);
        assert_eq!(failed_primary[1].failure["StatusCode"], 429);
        assert!(!failed_primary[2].failed);
        assert!(!failed_primary[3].failed);
        assert_eq!(failed_primary[3].failure, json!({"StatusCode":0,"Body":""}));
        for action in [
            "stop",
            "continue",
            "stop-and-cooldown",
            "continue-and-cooldown",
        ] {
            let credential = CredentialSnapshot {
                metadata: [(
                    "request_scoped_errors".into(),
                    json!([{
                        "status":429, "match":["reviewer concrete body"], "action":action,
                    }]),
                )]
                .into(),
                ..Default::default()
            };
            let policy = super::super::request_scoped::Policy {
                rules: super::super::request_scoped::resolve_rules(&credential, &Value::Null),
                refresh_unauthorized: false,
            };
            for primary in [draft.execution_id, reviewer.execution_id] {
                observed.primary_phase = Some(primary);
                for truncated in [false, true] {
                    Arc::make_mut(phases[1].1.failure.as_mut().unwrap()).stream_truncated =
                        truncated;
                    let classified = super::records(
                        &metadata,
                        &context,
                        &credential,
                        &observed,
                        &phases,
                        &outcome,
                        metadata.execution_id,
                        "selection",
                        None,
                        None,
                        Some(&policy),
                    );
                    let expected = if truncated {
                        "stream_truncated"
                    } else if action.ends_with("-cooldown") {
                        "force_cooldown"
                    } else {
                        "request_scoped"
                    };
                    let queued = crate::runtime::usage_publication::queue_record(&classified[1]);
                    assert_eq!(
                        queued["fail"],
                        json!({
                            "status_code":429, "body":"reviewer concrete body", "code":expected,
                        }),
                        "action={action}, primary={primary}, truncated={truncated}"
                    );
                }
            }
        }
    }
}
