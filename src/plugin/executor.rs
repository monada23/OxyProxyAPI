use super::{PluginError, adapters::PluginAdapter, stream::StreamBridge};
use crate::core::{
    CredentialSnapshot, ExecutionError, ExecutionRequest, ExecutionResponse, PreparedRequest,
};
use axum::body::Body;
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc};
use tokio_util::sync::CancellationToken;

use super::translation::{decode_wire_response, deserialize_bytes};

impl PluginAdapter {
    /// Credentials remain exact provider-owned JSON; host callback policy is supplied by the owner.
    pub async fn execute_request(
        &self,
        request: &ExecutionRequest,
        credential: &CredentialSnapshot,
        storage_json: &[u8],
        format: &str,
        cancel: CancellationToken,
    ) -> Result<ExecutionResponse, ExecutionError> {
        self.execute_request_inner(request, credential, storage_json, format, cancel, None)
            .await
            .map_err(execution_error)
    }

    pub async fn execute_request_with_context(
        &self,
        request: &ExecutionRequest,
        credential: &CredentialSnapshot,
        storage_json: &[u8],
        format: &str,
        cancel: CancellationToken,
        context: Arc<crate::core::RequestContext>,
    ) -> Result<ExecutionResponse, ExecutionError> {
        self.execute_request_inner(
            request,
            credential,
            storage_json,
            format,
            cancel,
            Some(context),
        )
        .await
        .map_err(execution_error)
    }

    pub(crate) async fn execute_request_inner(
        &self,
        request: &ExecutionRequest,
        credential: &CredentialSnapshot,
        storage_json: &[u8],
        format: &str,
        cancel: CancellationToken,
        context: Option<Arc<crate::core::RequestContext>>,
    ) -> Result<ExecutionResponse, PluginError> {
        let input = executor_input(request, credential, storage_json, format);
        let method = if request.operation.as_ref() == "count_tokens" {
            "executor.count_tokens"
        } else {
            "executor.execute"
        };
        let response = self
            .invoke_inner(
                cancel,
                method,
                input,
                context,
                Some(executor_proxy(request, credential)),
            )
            .await?;
        executor_response(response, false)
    }

    pub async fn execute_request_stream(
        &self,
        bridge: &Arc<StreamBridge>,
        request: &ExecutionRequest,
        credential: &CredentialSnapshot,
        storage_json: &[u8],
        format: &str,
        cancel: CancellationToken,
    ) -> Result<ExecutionResponse, ExecutionError> {
        self.execute_request_stream_inner(
            bridge,
            request,
            credential,
            storage_json,
            format,
            cancel,
            None,
        )
        .await
        .map_err(execution_error)
    }

    pub async fn execute_request_stream_with_context(
        &self,
        bridge: &Arc<StreamBridge>,
        request: &ExecutionRequest,
        credential: &CredentialSnapshot,
        storage_json: &[u8],
        format: &str,
        cancel: CancellationToken,
        context: Arc<crate::core::RequestContext>,
    ) -> Result<ExecutionResponse, ExecutionError> {
        self.execute_request_stream_inner(
            bridge,
            request,
            credential,
            storage_json,
            format,
            cancel,
            Some(context),
        )
        .await
        .map_err(execution_error)
    }

    pub(crate) async fn execute_request_stream_inner(
        &self,
        bridge: &Arc<StreamBridge>,
        request: &ExecutionRequest,
        credential: &CredentialSnapshot,
        storage_json: &[u8],
        format: &str,
        cancel: CancellationToken,
        context: Option<Arc<crate::core::RequestContext>>,
    ) -> Result<ExecutionResponse, PluginError> {
        let input = executor_input(request, credential, storage_json, format);
        let stream = self
            .execute_stream_scoped(
                bridge,
                cancel,
                input,
                context,
                Some(executor_proxy(request, credential)),
            )
            .await?;
        let headers = decode_headers(&stream.headers)?;
        let mut metadata = BTreeMap::new();
        if let Some(attribution) = &stream.attribution {
            metadata.insert("plugin_attribution".into(), attribution.clone());
        }
        let body = Body::from_stream(futures_util::stream::unfold(
            stream,
            |mut stream| async move { stream.recv().await.map(|chunk| (chunk, stream)) },
        ));
        Ok(ExecutionResponse {
            status: StatusCode::OK,
            headers,
            body,
            incomplete: false,
            metadata,
        })
    }

    pub async fn http_request(
        &self,
        request: &PreparedRequest,
        credential: &CredentialSnapshot,
        storage_json: &[u8],
        cancel: CancellationToken,
    ) -> Result<ExecutionResponse, ExecutionError> {
        self.http_request_inner(request, credential, storage_json, cancel, None)
            .await
    }

    pub async fn http_request_with_context(
        &self,
        request: &PreparedRequest,
        credential: &CredentialSnapshot,
        storage_json: &[u8],
        cancel: CancellationToken,
        context: Arc<crate::core::RequestContext>,
    ) -> Result<ExecutionResponse, ExecutionError> {
        self.http_request_inner(request, credential, storage_json, cancel, Some(context))
            .await
    }

    async fn http_request_inner(
        &self,
        request: &PreparedRequest,
        credential: &CredentialSnapshot,
        storage_json: &[u8],
        cancel: CancellationToken,
        context: Option<Arc<crate::core::RequestContext>>,
    ) -> Result<ExecutionResponse, ExecutionError> {
        let input = json!({"AuthID":credential.id,"AuthProvider":credential.provider,"Method":request.method.as_str(),"URL":request.url.as_str(),"Headers":encode_headers(&request.headers),"Body":(!request.body.is_empty()).then(|| STANDARD.encode(&request.body)),"StorageJSON":(!storage_json.is_empty()).then(|| STANDARD.encode(storage_json)),"Metadata":(!credential.metadata.is_empty()).then_some(&credential.metadata),"Attributes":(!credential.attributes.is_empty()).then_some(&credential.attributes)});
        let response = self
            .invoke_inner(
                cancel,
                "executor.http_request",
                input,
                context,
                Some(&credential.proxy_url),
            )
            .await
            .map_err(execution_error)?;
        executor_response(response, true).map_err(execution_error)
    }
}

fn executor_proxy<'a>(
    request: &'a ExecutionRequest,
    credential: &'a CredentialSnapshot,
) -> &'a str {
    request
        .proxy_override
        .as_deref()
        .map(str::trim)
        .filter(|proxy| !proxy.is_empty())
        .unwrap_or(&credential.proxy_url)
}

fn executor_input(
    request: &ExecutionRequest,
    credential: &CredentialSnapshot,
    storage_json: &[u8],
    format: &str,
) -> Value {
    let mut query = BTreeMap::<&str, Vec<&str>>::new();
    for (name, value) in &request.query {
        query.entry(name).or_default().push(value);
    }
    json!({"AuthID":credential.id,"AuthProvider":credential.provider,"Model":request.model,"Format":format,"Stream":request.stream,"Alt":request.metadata.get("alt").and_then(Value::as_str).unwrap_or(""),"Headers":encode_headers(&request.headers),"Query":(!query.is_empty()).then_some(query),"OriginalRequest":(!request.original_payload.is_empty()).then(|| STANDARD.encode(&request.original_payload)),"SourceFormat":request.source_format,"Payload":(!request.payload.is_empty()).then(|| STANDARD.encode(&request.payload)),"Metadata":(!request.metadata.is_empty()).then_some(&request.metadata),"StorageJSON":(!storage_json.is_empty()).then(|| STANDARD.encode(storage_json)),"AuthMetadata":(!credential.metadata.is_empty()).then_some(&credential.metadata),"AuthAttributes":(!credential.attributes.is_empty()).then_some(&credential.attributes)})
}

fn encode_headers(headers: &HeaderMap) -> Option<BTreeMap<String, Vec<String>>> {
    (!headers.is_empty()).then(|| crate::logging::header_values(headers))
}

fn decode_headers(value: &Value) -> Result<HeaderMap, PluginError> {
    let mut headers = HeaderMap::new();
    if value.is_null() {
        return Ok(headers);
    }
    let values: BTreeMap<String, Option<Vec<String>>> = serde_json::from_value(value.clone())?;
    for (name, values) in values {
        let name = HeaderName::from_bytes(name.as_bytes())
            .map_err(|error| PluginError::Call(error.to_string()))?;
        for value in values.unwrap_or_default() {
            headers.append(
                name.clone(),
                HeaderValue::from_str(&value)
                    .map_err(|error| PluginError::Call(error.to_string()))?,
            );
        }
    }
    Ok(headers)
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct ExecutorReply {
    #[serde(deserialize_with = "deserialize_bytes")]
    payload: Option<Bytes>,
    headers: Value,
    metadata: Option<BTreeMap<String, Value>>,
    attribution: Value,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct ExecutorHttpReply {
    statuscode: Option<u16>,
    headers: Value,
    #[serde(deserialize_with = "deserialize_bytes")]
    body: Option<Bytes>,
}

fn executor_response(value: Value, http: bool) -> Result<ExecutionResponse, PluginError> {
    let (body, headers, status, metadata) = if http {
        let reply: ExecutorHttpReply = decode_wire_response(value)?;
        let status = match reply.statuscode.unwrap_or_default() {
            0 => StatusCode::OK,
            status => StatusCode::from_u16(status)
                .map_err(|_| PluginError::Call("invalid executor HTTP status".into()))?,
        };
        (reply.body, reply.headers, status, BTreeMap::new())
    } else {
        let reply: ExecutorReply = decode_wire_response(value)?;
        let mut metadata = reply.metadata.unwrap_or_default();
        if !reply.attribution.is_null() {
            metadata.insert("plugin_attribution".into(), reply.attribution);
        }
        (reply.payload, reply.headers, StatusCode::OK, metadata)
    };
    Ok(ExecutionResponse {
        status,
        headers: decode_headers(&headers)?,
        body: Body::from(body.unwrap_or_default()),
        incomplete: false,
        metadata,
    })
}

pub(crate) fn execution_error(error: PluginError) -> ExecutionError {
    let (status, request_scoped, truncated, retry_after, transient, body, credential_scoped) =
        if let PluginError::Rpc(detail) = &error {
            let code = detail.code.trim();
            let normalized = code.to_ascii_lowercase();
            let status = StatusCode::from_u16(detail.http_status)
                .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
            let request_scoped = matches!(
                normalized.as_str(),
                "request_scoped"
                    | "stream_truncated"
                    | "connection_lifecycle"
                    | "transient_transport"
            );
            let credential_scoped = detail.credential_scoped || normalized == "credential_quota";
            let body = Bytes::from(
                serde_json::json!({
                    "error": { "code": code, "message": detail.message }
                })
                .to_string(),
            );
            (
                status,
                request_scoped && !credential_scoped,
                normalized == "stream_truncated" && !credential_scoped,
                detail
                    .retry_after_seconds
                    .filter(|seconds| *seconds != 0)
                    .map(|seconds| {
                        std::time::Duration::from_secs(seconds.min(i64::MAX as u64 / 1_000_000_000))
                    }),
                normalized == "transient_rate_limit" && !credential_scoped,
                body,
                credential_scoped,
            )
        } else {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                false,
                false,
                None,
                false,
                Bytes::new(),
                false,
            )
        };
    let mut headers = HeaderMap::new();
    if let Some(retry_after) = retry_after {
        headers.insert(
            http::header::RETRY_AFTER,
            HeaderValue::from_str(&retry_after.as_secs().to_string())
                .expect("retry delay contains only digits"),
        );
    }
    ExecutionError {
        status,
        message: error.to_string().into(),
        body,
        headers,
        retry_after,
        request_scoped,
        credential_scoped,
        stream_truncated: truncated,
        transient_rate_limit: transient,
        accepted: truncated,
        replay: Default::default(),
        home_request_retry: None,
        home_scheduler_rejected: false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn http_and_executor_responses_preserve_duplicate_headers_and_attribution() {
        let result=executor_response(json!({"Payload":"b2s=","Headers":{"X-Test":["a","b"]},"Metadata":{"open":{"x":true}},"attribution":{"auth_index":"credential"}}),false).unwrap();
        assert_eq!(result.headers.get_all("x-test").iter().count(), 2);
        assert_eq!(
            result.metadata["plugin_attribution"]["auth_index"],
            "credential"
        );
        for wire in [json!({"StatusCode":0,"Body":""}), json!({"Body":""})] {
            assert_eq!(
                executor_response(wire, true).unwrap().status,
                StatusCode::OK
            );
        }
        let error = execution_error(
            super::super::RpcError {
                code: "request_scoped".into(),
                message: "bad".into(),
                http_status: 400,
                ..Default::default()
            }
            .into(),
        );
        assert!(error.request_scoped);
        assert_eq!(error.status, StatusCode::BAD_REQUEST);
        let error = execution_error(
            super::super::RpcError {
                code: "model_not_found".into(),
                message: "missing".into(),
                ..Default::default()
            }
            .into(),
        );
        assert!(!error.request_scoped);
        assert_eq!(error.status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(
            serde_json::from_slice::<Value>(&error.body)
                .unwrap()
                .pointer("/error/code")
                .and_then(Value::as_str),
            Some("model_not_found")
        );
        let error = execution_error(
            super::super::RpcError {
                code: "quota_exceeded".into(),
                message: "quota".into(),
                credential_scoped: true,
                ..Default::default()
            }
            .into(),
        );
        assert!(error.credential_scoped);
        assert_eq!(error.status, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(
            serde_json::from_slice::<Value>(&error.body)
                .unwrap()
                .pointer("/error/code")
                .and_then(Value::as_str),
            Some("quota_exceeded")
        );
    }
}
