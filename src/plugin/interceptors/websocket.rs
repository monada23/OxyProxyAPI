use super::*;
use crate::core::CredentialSnapshot;

#[derive(Clone)]
pub(crate) struct WebsocketResponseObserver {
    pub(crate) interceptors: RequestInterceptors,
    pub(crate) context: Arc<RequestContext>,
    pub(crate) credential: Arc<CredentialSnapshot>,
}

impl RequestInterceptors {
    pub(crate) fn has_websocket_observer(&self) -> bool {
        self.stream_active
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .iter()
            .any(|adapter| {
                adapter.is_active()
                    && !self.skips(adapter.native.id())
                    && adapter.registration.capabilities["websocket_response_observer"] == true
            })
    }
}

impl WebsocketResponseObserver {
    pub(crate) async fn observe(
        &self,
        model: &str,
        source_format: &str,
        metadata: &BTreeMap<String, Value>,
        payload: &[u8],
        event_type: &str,
    ) {
        let active = self
            .interceptors
            .stream_active
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        let mut event = None;
        for adapter in active.iter() {
            if !adapter.is_active()
                || self.interceptors.skips(adapter.native.id())
                || adapter.registration.capabilities["websocket_response_observer"] != true
            {
                continue;
            }
            let event = event.get_or_insert_with(|| {
                let metadata_string = |name: &str| metadata.get(name).and_then(Value::as_str);
                let requested_model = metadata_string("requested_model")
                    .unwrap_or(&self.context.requested_model)
                    .trim();
                let request_id = metadata_string("request_id")
                    .filter(|value| !value.is_empty())
                    .map_or_else(|| self.context.request_id.to_string(), str::to_owned);
                json!({
                    "RequestID": request_id,
                    "TraceID": metadata_string("trace_id").filter(|value| !value.is_empty()).unwrap_or(&self.context.trace_id),
                    "SourceFormat": source_format,
                    "Model": model,
                    "RequestedModel": if requested_model.is_empty() { model.trim() } else { requested_model },
                    "Provider": self.credential.provider,
                    "AuthID": self.credential.id,
                    "AuthLabel": self.credential.label,
                    "AuthType": match crate::scheduler::auth_kind(&self.credential) {
                        Some(crate::scheduler::CandidateAuthKind::ApiKey) => "api_key",
                        Some(crate::scheduler::CandidateAuthKind::OAuth) => "oauth",
                        None => "",
                    },
                    "EventType": event_type,
                    "Payload": STANDARD.encode(payload),
                    "Metadata": if metadata.is_empty() { None } else { Some(metadata) },
                })
            });
            if let Err(error) = adapter
                .invoke_with_context(
                    CancellationToken::new(),
                    "websocket.response_event",
                    event.clone(),
                    self.context.clone(),
                )
                .await
            {
                adapter.report_failure(&error);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plugin::NativePlugin;

    #[tokio::test]
    async fn observer_forwards_exact_payload_bytes_and_request_context() {
        let directory = tempfile::tempdir().unwrap();
        let library = directory
            .path()
            .join(format!("scheduler.{}", std::env::consts::DLL_EXTENSION));
        let source = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/plugin/scheduler.c");
        let mut compiler =
            std::process::Command::new(std::env::var_os("CC").unwrap_or_else(|| {
                if cfg!(target_env = "msvc") {
                    "cl".into()
                } else {
                    "cc".into()
                }
            }));
        compiler.current_dir(directory.path());
        if cfg!(target_env = "msvc") {
            compiler
                .args(["/nologo", "/LD"])
                .arg(&source)
                .arg(format!("/Fe{}", library.display()));
        } else {
            compiler
                .args(if cfg!(target_os = "macos") {
                    &["-dynamiclib", "-fPIC", "-pthread"][..]
                } else if cfg!(windows) {
                    &["-shared"][..]
                } else {
                    &["-shared", "-fPIC", "-pthread"][..]
                })
                .arg(&source)
                .arg("-o")
                .arg(&library);
        }
        let output = compiler.output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );

        let (observed_tx, mut observations) = tokio::sync::mpsc::unbounded_channel();
        let native = NativePlugin::load(
            "ws-observer",
            library,
            Arc::new(move |context, method, bytes| {
                assert_eq!(method, "host.log");
                let event: Value = serde_json::from_slice(bytes).unwrap();
                let request = context.request_context.as_ref().unwrap();
                observed_tx.send((event, request.request_id)).unwrap();
                Ok(br#"{"ok":true,"result":null}"#.to_vec())
            }),
        )
        .unwrap();
        native
            .rpc::<Value>(
                CancellationToken::new(),
                "fixture.registration",
                &json!({"ok":true,"result":{
                    "schema_version":11,
                    "metadata":{
                        "name":"ws-observer",
                        "version":"fixture",
                        "author":"fixture",
                        "GitHubRepository":"https://github.com/example/fixture"
                    },
                    "capabilities":{"websocket_response_observer":true}
                }}),
            )
            .await
            .unwrap();
        let adapter = PluginAdapter::register(native, CancellationToken::new(), b"{}")
            .await
            .unwrap();
        let context = Arc::new(RequestContext {
            request_id: uuid::Uuid::new_v4(),
            trace_id: "observer-trace".into(),
            access: Default::default(),
            client_metadata: Default::default(),
            scope: Default::default(),
            requested_model: "gpt-5.4".into(),
            route: "/v1/responses".into(),
            source_format: "openai-response".into(),
            target_format: "codex-websocket".into(),
            session_id: None,
            parent_session_id: None,
            execution_session_id: None,
            translation_hooks: None,
            caller_scope: "client".into(),
            client_key_hash: None,
            plugin_nested_execution: None,
            request_capture: None,
            http_log: None,
            antigravity_credits: false,
        });
        let observer = WebsocketResponseObserver {
            interceptors: RequestInterceptors::new(Arc::from([adapter])),
            context: context.clone(),
            credential: Arc::new(CredentialSnapshot {
                id: "native".into(),
                provider: "codex".into(),
                ..Default::default()
            }),
        };
        for payload in [
            b" \t\r\n".as_slice(),
            b"",
            b" \t{\"type\":\"response.done\"}\r\n ",
        ] {
            observer
                .observe(
                    "gpt-5.4",
                    "codex-websocket",
                    &BTreeMap::new(),
                    payload,
                    "response.done",
                )
                .await;
            let (event, request_id) = observations.try_recv().unwrap();
            assert_eq!(request_id, context.request_id);
            assert_eq!(event["RequestID"], context.request_id.to_string());
            assert_eq!(
                STANDARD.decode(event["Payload"].as_str().unwrap()).unwrap(),
                payload
            );
        }
    }
}
