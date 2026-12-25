use super::*;

pub struct WebsocketInput {
    pub request: ExecutionRequest,
    pub context: Arc<RequestContext>,
    pub(crate) retry: Option<Box<session_turn::WebsocketRetry>>,
    pub(crate) same_socket: bool,
}
impl std::fmt::Debug for WebsocketInput {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("WebsocketInput")
            .field("request", &self.request)
            .field("context", &self.context)
            .finish_non_exhaustive()
    }
}
impl WebsocketInput {
    pub(crate) fn new(request: ExecutionRequest, context: Arc<RequestContext>) -> Self {
        Self {
            request,
            context,
            retry: None,
            same_socket: false,
        }
    }
}
#[derive(Debug)]
pub enum WebsocketInputDisposition {
    Forwarded,
    Handoff(Vec<WebsocketInput>),
}
impl Coordinator {
    pub fn close_execution_session(&self, id: &str) {
        if Uuid::parse_str(id).is_err() {
            return;
        }
        let executors: Vec<_> = self
            .executors
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .values()
            .cloned()
            .collect();
        for executor in executors {
            if let Executor::Native(provider) = executor {
                match provider.as_ref() {
                    ProviderExecutor::Codex(provider) => provider.close_execution_session(id),
                    ProviderExecutor::Xai(provider) => provider.close_execution_session(id),
                    _ => {}
                }
            }
        }
    }
    pub async fn interrupt_execution_session(
        &self,
        id: &str,
        payload: Bytes,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> Result<(), ExecutionError> {
        let value: Value = serde_json::from_slice(&payload).map_err(|_| {
            failure(
                StatusCode::BAD_REQUEST,
                "invalid_request",
                "invalid websocket control",
            )
        })?;
        if value["type"] != "response.interrupt"
            || value["response_id"]
                .as_str()
                .is_none_or(|id| id.trim().is_empty())
        {
            return Err(failure(
                StatusCode::BAD_REQUEST,
                "invalid_request",
                "response.interrupt requires response_id",
            ));
        }
        let executor = self.codex_session(id, &context)?;
        let ProviderExecutor::Codex(provider) = executor.as_ref() else {
            return Err(no_socket());
        };
        let runtime = provider
            .execution_session_authority(id)
            .ok_or_else(no_socket)?;
        runtime.check_owner(&context)?;
        provider
            .send_execution_control(
                id,
                payload,
                cancel,
                Some(Arc::new(move |_, caller| {
                    let runtime = runtime.clone();
                    let context = context.clone();
                    Box::pin(async move {
                        if caller != context.caller_scope {
                            return Err(failure(
                                StatusCode::FORBIDDEN,
                                "scope_denied",
                                "websocket caller scope changed; reconnect",
                            ));
                        }
                        runtime.authorize(&context).await
                    })
                })),
            )
            .await
    }
    pub async fn steer_execution_session(
        &self,
        id: &str,
        request: ExecutionRequest,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> Result<(), ExecutionError> {
        let config = self
            .config
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        if config
            .get("codex.response-steering")
            .and_then(Value::as_bool)
            != Some(true)
            && config
                .get("codex-response-steering")
                .and_then(Value::as_bool)
                != Some(true)
        {
            return Err(failure(
                StatusCode::BAD_REQUEST,
                "invalid_request",
                "unsupported websocket request type: response.steer",
            ));
        }
        let value: Value = serde_json::from_slice(&request.payload).map_err(|_| {
            failure(
                StatusCode::BAD_REQUEST,
                "invalid_request",
                "invalid websocket control",
            )
        })?;
        if value["type"] != "response.steer" {
            return Err(failure(
                StatusCode::BAD_REQUEST,
                "invalid_request",
                "expected response.steer control frame",
            ));
        }
        let executor = self.codex_session(id, &context)?;
        let ProviderExecutor::Codex(provider) = executor.as_ref() else {
            return Err(no_socket());
        };
        let runtime = provider
            .execution_session_authority(id)
            .ok_or_else(no_socket)?;
        if !runtime.duplex {
            return Err(no_socket());
        }
        match provider
            .send_websocket_input(id, request, context, cancel)
            .await?
        {
            WebsocketInputDisposition::Forwarded => Ok(()),
            WebsocketInputDisposition::Handoff(_) => Err(no_socket()),
        }
    }
    pub async fn websocket_input(
        &self,
        id: &str,
        request: ExecutionRequest,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> Result<WebsocketInputDisposition, ExecutionError> {
        let value: Value = serde_json::from_slice(&request.payload).map_err(|_| {
            failure(
                StatusCode::BAD_REQUEST,
                "invalid_request",
                "invalid websocket request JSON",
            )
        })?;
        if !matches!(
            value["type"].as_str(),
            Some("response.create" | "response.append")
        ) {
            return Err(failure(
                StatusCode::BAD_REQUEST,
                "invalid_request",
                "expected response.create or response.append",
            ));
        }
        let executor = self.codex_session(id, &context)?;
        let ProviderExecutor::Codex(provider) = executor.as_ref() else {
            return Err(no_socket());
        };
        provider
            .send_websocket_input(id, request, context, cancel)
            .await
    }
    pub async fn websocket_handoff(
        &self,
        id: &str,
        context: &RequestContext,
    ) -> Result<Option<oneshot::Receiver<Vec<WebsocketInput>>>, ExecutionError> {
        let executor = self.codex_session(id, context)?;
        let ProviderExecutor::Codex(provider) = executor.as_ref() else {
            return Err(no_socket());
        };
        let runtime = provider
            .execution_session_authority(id)
            .ok_or_else(no_socket)?;
        runtime.check_owner(context)?;
        Ok(runtime.take_handoff())
    }
    pub async fn retire_execution_session(
        &self,
        id: &str,
        context: &RequestContext,
    ) -> Result<(), ExecutionError> {
        let executor = self.codex_session(id, context)?;
        let ProviderExecutor::Codex(provider) = executor.as_ref() else {
            return Err(no_socket());
        };
        let runtime = provider
            .execution_session_authority(id)
            .ok_or_else(no_socket)?;
        runtime.access(context).await?;
        runtime.retirement.cancel();
        Ok(())
    }
    pub(super) fn codex_session(
        &self,
        id: &str,
        context: &RequestContext,
    ) -> Result<Arc<ProviderExecutor>, ExecutionError> {
        if Uuid::parse_str(id).is_err() || context.execution_session_id.as_deref() != Some(id) {
            return Err(no_socket());
        }
        let executor = self
            .executors
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .get("codex")
            .cloned();
        let Some(Executor::Native(provider)) = executor else {
            return Err(no_socket());
        };
        if !matches!(provider.as_ref(), ProviderExecutor::Codex(_)) {
            return Err(no_socket());
        }
        Ok(provider)
    }
}
fn no_socket() -> ExecutionError {
    failure(
        StatusCode::CONFLICT,
        "no_active_upstream_websocket",
        "no active upstream websocket",
    )
}
