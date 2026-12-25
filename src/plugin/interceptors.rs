use std::{
    collections::BTreeMap,
    sync::{Arc, RwLock},
};

use axum::body::Body;
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use super::{
    PluginError,
    adapters::PluginAdapter,
    body_patch::apply_body_patch,
    translation::{decode_wire_response, deserialize_bytes},
};
use crate::core::{ExecutionError, ExecutionRequest, ExecutionResponse, RequestContext};

mod stream;
mod websocket;
pub use stream::{
    STREAM_CHUNK_HEADER_INIT_INDEX, StreamChunkHistory, StreamChunkInterceptRequest,
    StreamChunkInterceptResponse, StreamInterception,
};
pub(crate) use websocket::WebsocketResponseObserver;

#[derive(Clone, Debug)]
pub struct AfterAuthCapture {
    /// The candidate after after-auth interception, before executor preparation/translation.
    pub request: ExecutionRequest,
    pub original_request: Bytes,
    pub original_request_replaced: bool,
}

pub struct AfterAuthResult {
    pub termination: Option<InterceptTermination>,
    pub capture: Option<AfterAuthCapture>,
}

#[derive(Clone, Default)]
pub struct RequestInterceptors {
    active: Arc<[Arc<PluginAdapter>]>,
    stream_active: Arc<RwLock<Arc<[Arc<PluginAdapter>]>>>,
    skip_plugin_ids: Arc<[Arc<str>]>,
}

pub struct InterceptTermination {
    pub response: ExecutionResponse,
    pub credential_scoped: bool,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct RequestCompletion {
    pub request_id: String,
    pub trace_id: String,
    pub source_format: String,
    pub model: String,
    pub requested_model: String,
    pub stream: bool,
    pub outcome: CompletionOutcome,
    pub status_code: u16,
    pub error: String,
    pub started_at: chrono::DateTime<chrono::Utc>,
    pub completed_at: chrono::DateTime<chrono::Utc>,
    pub metadata: BTreeMap<String, Value>,
}

#[derive(Clone, Copy, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CompletionOutcome {
    Succeeded,
    Failed,
    Rejected,
    Canceled,
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "lowercase")]
struct InterceptResponse {
    path: String,
    headers: Option<BTreeMap<String, Option<Vec<String>>>>,
    #[serde(deserialize_with = "deserialize_bytes")]
    body: Option<Bytes>,
    #[serde(rename = "body_edits")]
    body_edits: Option<Vec<Value>>,
    edits: Option<Vec<Value>>,
    #[serde(rename = "clearheaders")]
    clear_headers: Option<Vec<String>>,
    terminate: bool,
    #[serde(rename = "terminatescope")]
    terminate_scope: String,
    #[serde(rename = "statuscode")]
    status_code: i64,
    #[serde(rename = "responseheaders")]
    response_headers: Option<BTreeMap<String, Option<Vec<String>>>>,
    #[serde(rename = "responsebody", deserialize_with = "deserialize_bytes")]
    response_body: Option<Bytes>,
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "lowercase")]
struct ResponseInterceptResponse {
    headers: Option<BTreeMap<String, Option<Vec<String>>>>,
    #[serde(deserialize_with = "deserialize_bytes")]
    body: Option<Bytes>,
    #[serde(rename = "clearheaders")]
    clear_headers: Option<Vec<String>>,
}

impl RequestInterceptors {
    pub fn new(active: Arc<[Arc<PluginAdapter>]>) -> Self {
        Self {
            stream_active: Arc::new(RwLock::new(active.clone())),
            active,
            skip_plugin_ids: Arc::from([]),
        }
    }

    pub fn publish(&mut self, active: Arc<[Arc<PluginAdapter>]>) {
        *self
            .stream_active
            .write()
            .unwrap_or_else(|error| error.into_inner()) = active.clone();
        self.active = active;
    }

    /// Nested host executions and plugin executors skip only their own callbacks.
    pub fn except(&self, plugin_id: &str) -> Self {
        let plugin_id = plugin_id.trim();
        if plugin_id.is_empty() || self.skips(plugin_id) {
            return self.clone();
        }
        let mut skip_plugin_ids = self.skip_plugin_ids.to_vec();
        skip_plugin_ids.push(Arc::from(plugin_id));
        Self {
            active: self.active.clone(),
            stream_active: self.stream_active.clone(),
            skip_plugin_ids: skip_plugin_ids.into(),
        }
    }

    fn skips(&self, plugin_id: &str) -> bool {
        self.skip_plugin_ids
            .iter()
            .any(|skipped| skipped.as_ref() == plugin_id)
    }

    pub(crate) fn has_stream_interceptor(&self) -> bool {
        let active = self
            .stream_active
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        active.iter().any(|adapter| {
            adapter.is_active()
                && !self.skips(adapter.native.id())
                && adapter
                    .registration
                    .capabilities
                    .get("response_stream_interceptor")
                    .and_then(Value::as_bool)
                    == Some(true)
        })
    }

    pub async fn before_auth(
        &self,
        request: &mut ExecutionRequest,
        context: &RequestContext,
        cancel: CancellationToken,
    ) -> Result<Option<InterceptTermination>, ExecutionError> {
        self.intercept(request, context, "", true, cancel)
            .await
            .map(|(termination, _)| termination)
    }

    pub async fn after_auth(
        &self,
        request: &mut ExecutionRequest,
        context: &RequestContext,
        to_format: &str,
        cancel: CancellationToken,
    ) -> Result<Option<InterceptTermination>, ExecutionError> {
        self.intercept(request, context, to_format, false, cancel)
            .await
            .map(|(termination, _)| termination)
    }

    /// Capture explicitly, before prepare consumes the candidate; terminating hooks have no capture.
    pub async fn after_auth_with_capture(
        &self,
        request: &mut ExecutionRequest,
        context: &RequestContext,
        to_format: &str,
        cancel: CancellationToken,
    ) -> Result<AfterAuthResult, ExecutionError> {
        let (termination, replaced) = self
            .intercept(request, context, to_format, false, cancel)
            .await?;
        let capture = termination.is_none().then(|| AfterAuthCapture {
            request: request.clone(),
            original_request: if replaced {
                request.payload.clone()
            } else {
                request.original_payload.clone()
            },
            original_request_replaced: replaced,
        });
        Ok(AfterAuthResult {
            termination,
            capture,
        })
    }

    fn response_interceptors(&self) -> impl Iterator<Item = &PluginAdapter> {
        self.active.iter().map(Arc::as_ref).filter(|adapter| {
            adapter.is_active()
                && !self.skips(adapter.native.id())
                && adapter.registration.capabilities["response_interceptor"] == true
        })
    }

    pub(crate) fn has_response_interceptor(&self) -> bool {
        self.response_interceptors().next().is_some()
    }

    pub(crate) async fn after_response(
        &self,
        mut response: ExecutionResponse,
        capture: &AfterAuthCapture,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
        passthrough: bool,
    ) -> Result<ExecutionResponse, axum::Error> {
        let mut adapters = self.response_interceptors().peekable();
        if adapters.peek().is_none() {
            return Ok(response);
        }
        let mut body = axum::body::to_bytes(response.body, usize::MAX).await?;
        let request = &capture.request;
        let request_id = request
            .metadata
            .get("request_id")
            .and_then(Value::as_str)
            .map_or_else(|| context.request_id.to_string(), str::to_owned);
        let request_headers = wire_headers(&request.headers);
        let original_request = wire_bytes(&capture.original_request);
        let request_body = wire_bytes(&request.payload);
        let mut headers = response.headers.clone();
        for adapter in adapters {
            let input = json!({
                "Kind": if request.operation.as_ref() == "count_tokens" { "count_tokens" } else { "execution" },
                "RequestID": request_id,
                "SourceFormat": request.response_format,
                "Model": request.model,
                "RequestedModel": context.requested_model,
                "Stream": false,
                "RequestHeaders": request_headers,
                "ResponseHeaders": wire_headers(&headers),
                "OriginalRequest": original_request,
                "RequestBody": request_body,
                "Body": wire_bytes(&body),
                "StatusCode": response.status.as_u16(),
                "Metadata": if request.metadata.is_empty() { None } else { Some(&request.metadata) },
            });
            let value = match adapter
                .invoke_with_context(
                    cancel.clone(),
                    "response.intercept_after",
                    input,
                    context.clone(),
                )
                .await
            {
                Ok(value) => value,
                Err(error) => {
                    adapter.report_failure(&error);
                    continue;
                }
            };
            let result: ResponseInterceptResponse = match decode_wire_response(value) {
                Ok(result) => result,
                Err(error) => {
                    tracing::warn!(plugin = adapter.native.id(), %error, "invalid response interceptor response");
                    continue;
                }
            };
            let (updates, clear) = match decode_header_updates(result.headers, result.clear_headers)
            {
                Ok(updates) => updates,
                Err(error) => {
                    tracing::warn!(plugin = adapter.native.id(), %error, "invalid response interceptor headers");
                    continue;
                }
            };
            if let Some(replacement) = result.body {
                body = replacement;
            }
            for name in clear {
                headers.remove(name);
            }
            for name in updates.keys() {
                headers.remove(name);
                for value in updates.get_all(name) {
                    headers.append(name, value.clone());
                }
            }
        }
        response.headers = crate::http::common::downstream_headers_after_interceptors(
            &response.headers,
            &headers,
            passthrough,
        );
        response.body = Body::from(body);
        Ok(response)
    }

    async fn intercept(
        &self,
        request: &mut ExecutionRequest,
        context: &RequestContext,
        to_format: &str,
        before: bool,
        cancel: CancellationToken,
    ) -> Result<(Option<InterceptTermination>, bool), ExecutionError> {
        let phase = if before { "before" } else { "after" };
        let mut replaced = false;
        for adapter in self.active.iter() {
            if !adapter.is_active() || self.skips(adapter.native.id()) {
                continue;
            }
            let caps = &adapter.registration.capabilities;
            let has_interceptor =
                caps.get("request_interceptor").and_then(Value::as_bool) == Some(true);
            let patcher = adapter.registration.schema_version >= 8
                && [
                    format!("request_body_patcher_{phase}"),
                    format!("request_interceptor_patch_body_{phase}"),
                ]
                .iter()
                .any(|name| caps.get(name).and_then(Value::as_bool) == Some(true));
            let omit = adapter.registration.schema_version >= 7
                && caps
                    .get(format!("request_interceptor_omit_body_{phase}"))
                    .and_then(Value::as_bool)
                    == Some(true);
            if patcher {
                if !request.payload.is_empty() {
                    match adapter
                        .patch_body(cancel.clone(), before, &request.payload)
                        .await
                    {
                        Ok(patch) => match apply_edits(request.payload.clone(), patch) {
                            Ok((body, modified)) => {
                                replaced |= modified;
                                if modified && !before {
                                    request.original_payload = body.clone();
                                }
                                request.payload = body;
                            }
                            Err(error) => {
                                tracing::warn!(plugin = adapter.native.id(), %error, "plugin body edits rejected")
                            }
                        },
                        Err(error) => adapter.report_failure(&error),
                    }
                }
                if !has_interceptor || !omit {
                    continue;
                }
            } else if !has_interceptor {
                continue;
            }
            let headers = crate::logging::header_values(&request.headers);
            let request_id = request
                .metadata
                .get("request_id")
                .and_then(Value::as_str)
                .map(str::to_owned)
                .unwrap_or_else(|| context.request_id.to_string());
            let metadata = request.metadata.clone();
            let caller_scope = metadata
                .get("caller_scope")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim();
            let input = json!({"RequestID": request_id, "TraceID": context.trace_id, "SourceFormat": request.source_format,
                "ToFormat": to_format, "Model": request.model, "RequestedModel": context.requested_model,
                "Stream": request.stream, "Headers": (!headers.is_empty()).then_some(&headers), "Body": if omit || request.payload.is_empty() { Value::Null } else { Value::String(STANDARD.encode(&request.payload)) },
                "CallerScope": caller_scope, "Metadata": (!metadata.is_empty()).then_some(&metadata)});
            let method = if before {
                "request.intercept_before"
            } else {
                "request.intercept_after"
            };
            let value = match adapter
                .invoke_with_context(cancel.clone(), method, input, Arc::new(context.clone()))
                .await
            {
                Ok(value) => value,
                Err(error) => {
                    adapter.report_failure(&error);
                    continue;
                }
            };
            let result = match decode_wire_response::<InterceptResponse>(value) {
                Ok(result) => result,
                Err(error) => {
                    tracing::warn!(plugin = adapter.native.id(), %error, "invalid request interceptor response");
                    continue;
                }
            };
            let update = match decode_response(result, request.payload.clone(), before) {
                Ok(update) => update,
                Err(error) => {
                    tracing::warn!(plugin = adapter.native.id(), %error, "invalid request interceptor response");
                    continue;
                }
            };
            for name in update.clear_headers {
                request.headers.remove(name);
            }
            for name in update.headers.keys() {
                request.headers.remove(name);
                for value in update.headers.get_all(name) {
                    request.headers.append(name, value.clone());
                }
            }
            if let Some(body) = update.body {
                replaced = true;
                if !before {
                    request.original_payload = body.clone();
                }
                request.payload = body;
            }
            if !update.path.is_empty() {
                request.path = Arc::from(update.path.as_str());
                request
                    .metadata
                    .insert("request_path".into(), Value::String(update.path));
            }
            if let Some(termination) = update.termination {
                return Ok((Some(termination), replaced && !request.payload.is_empty()));
            }
        }
        Ok((None, replaced && !request.payload.is_empty()))
    }

    /// Await from the runtime-owned completion task, not the response body/handler.
    pub async fn complete(&self, completion: RequestCompletion) {
        let mut serialized = None;
        let mut calls = tokio::task::JoinSet::new();
        for adapter in self.active.iter() {
            if !adapter.is_active()
                || self.skips(adapter.native.id())
                || adapter
                    .registration
                    .capabilities
                    .get("request_lifecycle_plugin")
                    .and_then(Value::as_bool)
                    != Some(true)
            {
                continue;
            }
            if serialized.is_none() {
                let Ok(value) = serde_json::to_value(&completion) else {
                    return;
                };
                serialized = Some(value);
            }
            let adapter = adapter.clone();
            let completion = serialized
                .as_ref()
                .expect("completion serialized for active plugin")
                .clone();
            calls.spawn(async move {
                if let Err(error) = adapter
                    .invoke(CancellationToken::new(), "request.complete", completion)
                    .await
                {
                    adapter.report_failure(&error);
                }
            });
        }
        while let Some(result) = calls.join_next().await {
            if let Err(error) = result {
                tracing::warn!(%error, "plugin completion task failed");
            }
        }
    }
}

struct RequestUpdate {
    headers: HeaderMap,
    clear_headers: Vec<HeaderName>,
    body: Option<Bytes>,
    path: String,
    termination: Option<InterceptTermination>,
}

fn decode_response(
    result: InterceptResponse,
    body: Bytes,
    before: bool,
) -> Result<RequestUpdate, PluginError> {
    let (headers, clear_headers) = decode_header_updates(result.headers, result.clear_headers)?;
    let replacement = if result.body.is_some() {
        result.body
    } else {
        let body_edits = result.body_edits.unwrap_or_default();
        let edits = if body_edits.is_empty() {
            result.edits.unwrap_or_default()
        } else {
            body_edits
        };
        if edits.is_empty() || body.is_empty() {
            None
        } else {
            // Invalid edits are fail-open independently of header/path/termination changes.
            match apply_edits(body.clone(), json!({"edits": edits})) {
                Ok((edited, true)) => Some(edited),
                Ok((_, false)) => None,
                Err(error) => {
                    tracing::warn!(%error, "plugin interceptor body edits rejected");
                    None
                }
            }
        }
    };
    let termination = if result.terminate {
        let status = u16::try_from(result.status_code)
            .ok()
            .filter(|status| (100..=599).contains(status))
            .and_then(|status| StatusCode::from_u16(status).ok())
            .unwrap_or(StatusCode::FORBIDDEN);
        let response_body = result.response_body.unwrap_or_default();
        Some(InterceptTermination {
            credential_scoped: !before
                && result
                    .terminate_scope
                    .trim()
                    .eq_ignore_ascii_case("credential"),
            response: ExecutionResponse {
                status,
                headers: decode_headers(result.response_headers)?,
                body: Body::from(response_body),
                incomplete: false,
                metadata: BTreeMap::new(),
            },
        })
    } else {
        None
    };
    Ok(RequestUpdate {
        headers,
        clear_headers,
        body: replacement,
        path: result.path.trim().to_owned(),
        termination,
    })
}

fn decode_header_updates(
    headers: Option<BTreeMap<String, Option<Vec<String>>>>,
    clear: Option<Vec<String>>,
) -> Result<(HeaderMap, Vec<HeaderName>), PluginError> {
    let mut cleared = clear.unwrap_or_default();
    if let Some(headers) = &headers {
        cleared.extend(
            headers
                .iter()
                .filter(|(_, values)| values.as_ref().is_none_or(Vec::is_empty))
                .map(|(name, _)| name.clone()),
        );
    }
    let headers = decode_headers(headers)?;
    let cleared = cleared
        .iter()
        .map(|name| {
            HeaderName::from_bytes(name.as_bytes())
                .map_err(|error| PluginError::Call(error.to_string()))
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok((headers, cleared))
}

fn decode_headers(
    headers: Option<BTreeMap<String, Option<Vec<String>>>>,
) -> Result<HeaderMap, PluginError> {
    let mut result = HeaderMap::new();
    for (name, values) in headers.unwrap_or_default() {
        let name = HeaderName::from_bytes(name.as_bytes())
            .map_err(|error| PluginError::Call(error.to_string()))?;
        for value in values.unwrap_or_default() {
            result.append(
                name.clone(),
                HeaderValue::from_str(&value)
                    .map_err(|error| PluginError::Call(error.to_string()))?,
            );
        }
    }
    Ok(result)
}

fn wire_bytes(bytes: &[u8]) -> Value {
    if bytes.is_empty() {
        Value::Null
    } else {
        Value::String(STANDARD.encode(bytes))
    }
}

fn wire_headers(headers: &HeaderMap) -> Option<BTreeMap<String, Vec<String>>> {
    (!headers.is_empty()).then(|| crate::logging::header_values(headers))
}

#[derive(Deserialize)]
struct BodyEditProvenance {
    start: usize,
    end: usize,
    #[serde(default)]
    replacement: String,
    #[serde(default)]
    replacement_bytes: Option<String>,
}

fn apply_edits(body: Bytes, patch: Value) -> Result<(Bytes, bool), PluginError> {
    let response = serde_json::to_vec(&json!({"ok": true, "result": &patch}))?;
    let edited = apply_body_patch(body.clone(), &response)?;
    let Some(edits) = patch.get("edits") else {
        return Ok((edited, false));
    };
    let edits: Vec<BodyEditProvenance> = serde_json::from_value(edits.clone())?;
    for edit in edits {
        let replacement = match edit.replacement_bytes.as_deref() {
            Some(encoded) if !encoded.is_empty() => STANDARD
                .decode(encoded)
                .map_err(|error| PluginError::Call(error.to_string()))?,
            _ => edit.replacement.into_bytes(),
        };
        if body
            .get(edit.start..edit.end)
            .is_some_and(|original| original != replacement.as_slice())
        {
            return Ok((edited, true));
        }
    }
    Ok((edited, false))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn response_decoder_accepts_go_bytes_and_rejects_invalid_edits_atomically() {
        for value in [
            json!({"bOdY":[111,107],"hEaDeRs":{"X-Test":null},"cLeArHeAdErS":["X-Remove"]}),
            json!({"Body":"b2t=\r\n","Headers":{"X-Test":[]},"ClearHeaders":["X-Remove"]}),
        ] {
            let reply: ResponseInterceptResponse = decode_wire_response(value).unwrap();
            assert_eq!(reply.body.unwrap(), "ok");
            let (headers, cleared) =
                decode_header_updates(reply.headers, reply.clear_headers).unwrap();
            assert!(headers.is_empty());
            assert!(cleared.iter().any(|name| name == "x-test"));
            assert!(cleared.iter().any(|name| name == "x-remove"));
        }
        assert!(
            decode_wire_response::<ResponseInterceptResponse>(json!({
                "Headers":{"X-Test":["changed"]},"Body":"invalid-base64!"
            }))
            .is_err()
        );
        assert!(
            decode_wire_response::<ResponseInterceptResponse>(json!({
                "Headers":{"X-Test":[1]},"Body":"b2s="
            }))
            .is_err()
        );
        let empty: ResponseInterceptResponse = decode_wire_response(Value::Null).unwrap();
        assert!(empty.body.is_none());
        assert!(empty.headers.is_none());
    }

    #[test]
    fn termination_scope_and_edit_failure_are_independent() {
        let response: InterceptResponse = decode_wire_response(json!({"path":" /custom ", "Headers":{"X-Test":["a","b"]}, "Body":"", "body_edits":[{"start":9,"end":10}], "Terminate":true,"TerminateScope":"credential","StatusCode":0})).unwrap();
        let update = decode_response(response, Bytes::from_static(b"{}"), false).unwrap();
        assert!(update.body.is_none());
        assert_eq!(update.path, "/custom");
        assert_eq!(update.headers.get_all("x-test").iter().count(), 2);
        let termination = update.termination.unwrap();
        assert!(termination.credential_scoped);
        assert_eq!(termination.response.status, StatusCode::FORBIDDEN);
        let response: InterceptResponse = decode_wire_response(
            json!({"Terminate":true,"TerminateScope":"credential","StatusCode":401}),
        )
        .unwrap();
        assert!(
            !decode_response(response, Bytes::new(), true)
                .unwrap()
                .termination
                .unwrap()
                .credential_scoped
        );
    }
}
