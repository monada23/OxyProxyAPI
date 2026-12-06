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

use super::{PluginError, adapters::PluginAdapter, body_patch::apply_body_patch};
use crate::core::{ExecutionError, ExecutionRequest, ExecutionResponse, RequestContext};

mod stream;
pub use stream::{
    STREAM_CHUNK_HEADER_INIT_INDEX, StreamChunkHistory, StreamChunkInterceptRequest,
    StreamChunkInterceptResponse, StreamInterception,
};

#[derive(Clone, Debug)]
pub struct AfterAuthCapture {
    /// The candidate before executor preparation/translation; original_payload stays immutable.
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
#[serde(default, rename_all = "PascalCase")]
struct InterceptResponse {
    #[serde(rename = "path", alias = "Path")]
    path: String,
    headers: Option<BTreeMap<String, Vec<String>>>,
    body: Option<String>,
    #[serde(rename = "body_edits", alias = "BodyEdits")]
    body_edits: Vec<Value>,
    #[serde(rename = "edits", alias = "Edits")]
    edits: Vec<Value>,
    clear_headers: Option<Vec<String>>,
    terminate: bool,
    terminate_scope: String,
    status_code: i64,
    response_headers: Option<BTreeMap<String, Vec<String>>>,
    response_body: Option<String>,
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
            let mut headers = BTreeMap::<String, Vec<String>>::new();
            for (name, value) in &request.headers {
                headers
                    .entry(name.as_str().to_owned())
                    .or_default()
                    .push(String::from_utf8_lossy(value.as_bytes()).into_owned());
            }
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
                .unwrap_or("");
            let input = json!({"RequestID": request_id, "TraceID": context.trace_id, "SourceFormat": request.source_format,
                "ToFormat": to_format, "Model": request.model, "RequestedModel": context.requested_model,
                "Stream": request.stream, "Headers": headers, "Body": if omit || request.payload.is_empty() { Value::Null } else { Value::String(STANDARD.encode(&request.payload)) },
                "CallerScope": caller_scope, "Metadata": metadata});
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
            let result = match serde_json::from_value::<InterceptResponse>(value) {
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
    let mut cleared = result.clear_headers.unwrap_or_default();
    if let Some(headers) = &result.headers {
        for (name, values) in headers {
            if values.is_empty() {
                cleared.push(name.clone());
            }
        }
    }
    let headers = decode_headers(result.headers)?;
    let clear_headers = cleared
        .iter()
        .map(|name| {
            HeaderName::from_bytes(name.as_bytes())
                .map_err(|error| PluginError::Call(error.to_string()))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let replacement = result
        .body
        .filter(|body| !body.is_empty())
        .map(|body| {
            STANDARD
                .decode(body)
                .map(Bytes::from)
                .map_err(|error| PluginError::Call(error.to_string()))
        })
        .transpose()?;
    let replacement = if replacement.as_ref().is_some_and(|body| !body.is_empty()) {
        replacement
    } else {
        let edits = if result.body_edits.is_empty() {
            result.edits
        } else {
            result.body_edits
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
        let response_body = result
            .response_body
            .filter(|body| !body.is_empty())
            .map(|body| {
                STANDARD
                    .decode(body)
                    .map_err(|error| PluginError::Call(error.to_string()))
            })
            .transpose()?
            .unwrap_or_default();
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

fn decode_headers(
    headers: Option<BTreeMap<String, Vec<String>>>,
) -> Result<HeaderMap, PluginError> {
    let mut result = HeaderMap::new();
    for (name, values) in headers.unwrap_or_default() {
        let name = HeaderName::from_bytes(name.as_bytes())
            .map_err(|error| PluginError::Call(error.to_string()))?;
        // Empty values still remove an existing header, as Go http.Header does.
        if values.is_empty() {
            continue;
        }
        for value in values {
            result.append(
                name.clone(),
                HeaderValue::from_str(&value)
                    .map_err(|error| PluginError::Call(error.to_string()))?,
            );
        }
    }
    Ok(result)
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
    fn termination_scope_and_edit_failure_are_independent() {
        let response: InterceptResponse = serde_json::from_value(json!({"path":" /custom ", "Headers":{"X-Test":["a","b"]}, "Body":"", "body_edits":[{"start":9,"end":10}], "Terminate":true,"TerminateScope":"credential","StatusCode":0})).unwrap();
        let update = decode_response(response, Bytes::from_static(b"{}"), false).unwrap();
        assert!(update.body.is_none());
        assert_eq!(update.path, "/custom");
        assert_eq!(update.headers.get_all("x-test").iter().count(), 2);
        let termination = update.termination.unwrap();
        assert!(termination.credential_scoped);
        assert_eq!(termination.response.status, StatusCode::FORBIDDEN);
        let response: InterceptResponse = serde_json::from_value(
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
