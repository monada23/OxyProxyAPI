use super::{PluginError, adapters::PluginAdapter, stream::StreamBridge};
use crate::core::{
    CredentialSnapshot, ExecutionError, ExecutionRequest, ExecutionResponse, PreparedRequest,
};
use axum::body::Body;
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc};
use tokio_util::sync::CancellationToken;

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
    }

    async fn execute_request_inner(
        &self,
        request: &ExecutionRequest,
        credential: &CredentialSnapshot,
        storage_json: &[u8],
        format: &str,
        cancel: CancellationToken,
        context: Option<Arc<crate::core::RequestContext>>,
    ) -> Result<ExecutionResponse, ExecutionError> {
        let input = executor_input(request, credential, storage_json, format);
        let method = if request.operation.as_ref() == "count_tokens" {
            "executor.count_tokens"
        } else {
            "executor.execute"
        };
        let response = if let Some(context) = context {
            self.invoke_with_context(cancel, method, input, context)
                .await
        } else {
            self.invoke(cancel, method, input).await
        }
        .map_err(execution_error)?;
        executor_response(response, false).map_err(execution_error)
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
    }

    async fn execute_request_stream_inner(
        &self,
        bridge: &Arc<StreamBridge>,
        request: &ExecutionRequest,
        credential: &CredentialSnapshot,
        storage_json: &[u8],
        format: &str,
        cancel: CancellationToken,
        context: Option<Arc<crate::core::RequestContext>>,
    ) -> Result<ExecutionResponse, ExecutionError> {
        let input = executor_input(request, credential, storage_json, format);
        let stream = if let Some(context) = context {
            self.execute_stream_with_context(bridge, cancel, input, context)
                .await
        } else {
            self.execute_stream(bridge, cancel, input).await
        }
        .map_err(execution_error)?;
        let headers = decode_headers(&stream.headers).map_err(execution_error)?;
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
        let input = json!({"AuthID":credential.id,"AuthProvider":credential.provider,"Method":request.method.as_str(),"URL":request.url.as_str(),"Headers":encode_headers(&request.headers),"Body":STANDARD.encode(&request.body),"StorageJSON":STANDARD.encode(storage_json),"Metadata":credential.metadata,"Attributes":credential.attributes});
        let response = if let Some(context) = context {
            self.invoke_with_context(cancel, "executor.http_request", input, context)
                .await
        } else {
            self.invoke(cancel, "executor.http_request", input).await
        }
        .map_err(execution_error)?;
        executor_response(response, true).map_err(execution_error)
    }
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
    json!({"AuthID":credential.id,"AuthProvider":credential.provider,"Model":request.model,"Format":format,"Stream":request.stream,"Alt":request.metadata.get("alt").and_then(Value::as_str).unwrap_or(""),"Headers":encode_headers(&request.headers),"Query":query,"OriginalRequest":STANDARD.encode(&request.original_payload),"SourceFormat":request.source_format,"Payload":STANDARD.encode(&request.payload),"Metadata":request.metadata,"StorageJSON":STANDARD.encode(storage_json),"AuthMetadata":credential.metadata,"AuthAttributes":credential.attributes})
}

fn encode_headers(headers: &HeaderMap) -> BTreeMap<&str, Vec<String>> {
    let mut result = BTreeMap::<&str, Vec<String>>::new();
    for (name, value) in headers {
        result
            .entry(name.as_str())
            .or_default()
            .push(String::from_utf8_lossy(value.as_bytes()).into_owned());
    }
    result
}

fn decode_headers(value: &Value) -> Result<HeaderMap, PluginError> {
    let mut headers = HeaderMap::new();
    if value.is_null() {
        return Ok(headers);
    }
    let values: BTreeMap<String, Vec<String>> = serde_json::from_value(value.clone())?;
    for (name, values) in values {
        let name = HeaderName::from_bytes(name.as_bytes())
            .map_err(|error| PluginError::Call(error.to_string()))?;
        for value in values {
            headers.append(
                name.clone(),
                HeaderValue::from_str(&value)
                    .map_err(|error| PluginError::Call(error.to_string()))?,
            );
        }
    }
    Ok(headers)
}

fn executor_response(value: Value, http: bool) -> Result<ExecutionResponse, PluginError> {
    let object = value
        .as_object()
        .ok_or_else(|| PluginError::Call("executor response must be an object".into()))?;
    let payload = object
        .get(if http { "Body" } else { "Payload" })
        .and_then(Value::as_str)
        .unwrap_or("");
    let body = STANDARD
        .decode(payload)
        .map_err(|error| PluginError::Call(error.to_string()))?;
    let headers = decode_headers(object.get("Headers").unwrap_or(&Value::Null))?;
    let status = if http {
        object
            .get("StatusCode")
            .and_then(Value::as_u64)
            .and_then(|status| u16::try_from(status).ok())
            .and_then(|status| StatusCode::from_u16(status).ok())
            .ok_or_else(|| PluginError::Call("invalid executor HTTP status".into()))?
    } else {
        StatusCode::OK
    };
    let mut metadata = match object.get("Metadata") {
        Some(value) if !value.is_null() => serde_json::from_value(value.clone())?,
        _ => BTreeMap::new(),
    };
    if let Some(attribution) = object.get("attribution").filter(|value| !value.is_null()) {
        metadata.insert("plugin_attribution".into(), attribution.clone());
    }
    Ok(ExecutionResponse {
        status,
        headers,
        body: Body::from(body),
        incomplete: false,
        metadata,
    })
}

fn execution_error(error: PluginError) -> ExecutionError {
    let (status, request_scoped, truncated, retry_after, transient, body) =
        if let PluginError::Rpc(detail) = &error {
            let status = StatusCode::from_u16(detail.http_status)
                .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
            (
                status,
                matches!(
                    detail.code.as_str(),
                    "request_scoped" | "stream_truncated" | "connection_lifecycle"
                ),
                detail.code == "stream_truncated",
                detail
                    .retry_after_seconds
                    .map(std::time::Duration::from_secs),
                detail.code == "transient_rate_limit",
                Bytes::new(),
            )
        } else {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                false,
                false,
                None,
                false,
                Bytes::new(),
            )
        };
    ExecutionError {
        status,
        message: error.to_string().into(),
        body,
        headers: HeaderMap::new(),
        retry_after,
        request_scoped,
        credential_scoped: matches!(&error, PluginError::Rpc(detail) if detail.code == "credential_scoped"),
        stream_truncated: truncated,
        transient_rate_limit: transient,
        accepted: truncated,
        replay: Default::default(),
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
        assert!(executor_response(json!({"StatusCode":0,"Body":""}), true).is_err());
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
    }
}
