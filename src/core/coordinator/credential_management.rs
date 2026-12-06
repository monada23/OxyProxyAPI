use super::*;
use futures_util::StreamExt;

impl Coordinator {
    pub(crate) fn clear_management_auth_plugins(&self) {
        self.plugin_auth
            .write()
            .unwrap_or_else(|error| error.into_inner())
            .clear();
    }
    /// Operator refresh is credential-pinned and never enters downstream admission.
    pub async fn management_refresh(
        &self,
        id: &str,
        cancel: CancellationToken,
    ) -> Result<Arc<CredentialSnapshot>, ExecutionError> {
        if self.home_required.load(Ordering::Acquire) {
            return Err(failure(StatusCode::NOT_FOUND, "not_found", "Not found"));
        }
        let original = self.scheduler.credential(id).ok_or_else(|| {
            failure(
                StatusCode::NOT_FOUND,
                "auth_not_found",
                "credential not found",
            )
        })?;
        let gate = self.scheduler.refresh_gate(id).ok_or_else(|| {
            failure(
                StatusCode::CONFLICT,
                "credential_superseded",
                "credential was removed",
            )
        })?;
        let _guard = tokio::select! {
            _ = cancel.cancelled() => return Err(canceled()),
            guard = gate.lock() => guard,
        };
        let current = self.scheduler.credential(id).ok_or_else(|| {
            failure(
                StatusCode::CONFLICT,
                "credential_superseded",
                "credential was removed",
            )
        })?;
        if current.registration_epoch != original.registration_epoch {
            return Err(failure(
                StatusCode::CONFLICT,
                "credential_superseded",
                "credential was replaced",
            ));
        }
        if current.credential_version != original.credential_version {
            return Ok(current);
        }
        let context = Arc::new(management_context("", "refresh"));
        let plugin = {
            let providers = self
                .plugin_auth
                .read()
                .unwrap_or_else(|error| error.into_inner());
            [
                current
                    .attributes
                    .get("oauth_provider")
                    .map(String::as_str)
                    .unwrap_or(""),
                current
                    .metadata
                    .get("oauth_provider")
                    .and_then(Value::as_str)
                    .unwrap_or(""),
                current.provider.as_ref(),
                current
                    .attributes
                    .get("provider_key")
                    .map(String::as_str)
                    .unwrap_or(""),
                current
                    .attributes
                    .get("compat_name")
                    .map(String::as_str)
                    .unwrap_or(""),
            ]
            .into_iter()
            .find_map(|provider| {
                providers
                    .get(provider.trim().to_ascii_lowercase().as_str())
                    .cloned()
            })
        };
        if plugin.as_ref().is_some_and(|plugin| !plugin.is_active()) {
            return Err(failure(
                StatusCode::CONFLICT,
                "credential_superseded",
                "Auth plugin was unloaded",
            ));
        }
        let mut refreshed = if let Some(plugin) = plugin {
            super::super::plugin_execution::refresh_plugin(
                &plugin,
                current.clone(),
                context,
                cancel,
            )
            .await?
        } else {
            self.management_executor(&current)?
                .refresh(current.clone(), context, cancel)
                .await?
        };
        if refreshed.id != current.id || refreshed.provider != current.provider {
            return Err(failure(
                StatusCode::BAD_GATEWAY,
                "invalid_auth",
                "Refresh changed credential identity",
            ));
        }
        if !current.file_name.is_empty()
            && current
                .attributes
                .get("source_backend")
                .is_some_and(|source| source == "file")
            && !current.attributes.contains_key("virtual_source")
        {
            let files = self
                .credentials
                .read()
                .unwrap_or_else(|error| error.into_inner())
                .clone()
                .ok_or_else(|| {
                    failure(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "storage_unavailable",
                        "Credential persistence unavailable",
                    )
                })?;
            let persisted = files
                .snapshot()
                .iter()
                .find(|auth| auth.id == refreshed.id && auth.metadata == refreshed.metadata)
                .cloned();
            refreshed = match persisted {
                Some(auth) => auth,
                None => {
                    let candidate = (*refreshed).clone();
                    files
                        .refresh_candidate(current.clone(), |_| async move { Ok(candidate) })
                        .await
                        .map_err(|_| {
                            failure(
                                StatusCode::SERVICE_UNAVAILABLE,
                                "credential_persistence_failed",
                                "Failed to persist refreshed credential",
                            )
                        })?
                }
            };
        }
        self.scheduler
            .adopt_refresh(&current, refreshed)
            .map_err(|_| {
                failure(
                    StatusCode::CONFLICT,
                    "credential_superseded",
                    "credential was replaced during refresh",
                )
            })
    }

    fn management_executor(
        &self,
        credential: &CredentialSnapshot,
    ) -> Result<Executor, ExecutionError> {
        let key = credential
            .attributes
            .get("executor_key")
            .filter(|key| !key.trim().is_empty())
            .map(String::as_str)
            .unwrap_or(&credential.provider);
        self.executors
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .get(key)
            .cloned()
            .ok_or_else(|| {
                failure(
                    StatusCode::BAD_REQUEST,
                    "executor_not_found",
                    "executor not registered for provider",
                )
            })
    }

    /// Minimal inference probe, explicitly pinned; it cannot fall back to another account.
    pub async fn management_verify(
        &self,
        id: &str,
        model: &str,
        cancel: CancellationToken,
    ) -> Result<Arc<CredentialSnapshot>, ExecutionError> {
        if self.home_required.load(Ordering::Acquire) {
            return Err(failure(StatusCode::NOT_FOUND, "not_found", "Not found"));
        }
        let mut credential = self.scheduler.credential(id).ok_or_else(|| {
            failure(
                StatusCode::NOT_FOUND,
                "auth_not_found",
                "credential not found",
            )
        })?;
        if credential.disabled || credential.status.as_ref() == "disabled" {
            return Err(failure(
                StatusCode::CONFLICT,
                "auth_disabled",
                "credential is disabled",
            ));
        }
        if credential
            .attributes
            .get("requires_sign_in")
            .is_some_and(|value| value == "true")
        {
            return Err(failure(
                StatusCode::CONFLICT,
                "sign_in_required",
                "credential requires sign-in before inference verification",
            ));
        }
        let model = if !model.trim().is_empty() {
            model.trim().to_owned()
        } else {
            let models = self
                .registry
                .models_for_credential(id)
                .map(|(_, models)| models)
                .unwrap_or_else(|| Arc::from([]));
            let text = |info: &&Arc<crate::registry::ModelInfo>| {
                !info.id.contains("image")
                    && !info.id.contains("video")
                    && ["supported_input_modalities", "supported_output_modalities"]
                        .iter()
                        .all(|key| {
                            info.metadata
                                .get(*key)
                                .and_then(Value::as_array)
                                .is_none_or(|values| {
                                    values.is_empty()
                                        || values.iter().any(|value| value.as_str() == Some("text"))
                                })
                        })
            };
            models.iter().filter(text).find(|info| info.thinking.is_none()).or_else(|| models.iter().filter(text).find(|info| info.thinking.as_ref().is_some_and(|thinking| thinking.zero_allowed))).or_else(|| models.iter().filter(text).next()).or_else(|| models.first()).map(|model| model.id.to_string()).or_else(|| matches!(credential.provider.as_ref(), "codex" | "openai").then(|| "gpt-5".into())).ok_or_else(|| failure(StatusCode::BAD_REQUEST, "model_required", &format!("no registered models available for {} credential; specify a model or wait for model discovery", credential.provider)))?
        };
        let mut context = management_context(&model, "verify");
        context.session_id = Some(Arc::from(format!(
            "verify-{}-{}",
            credential.id, context.request_id
        )));
        context.scope.credentials = Some(Arc::new([credential.id.clone()].into_iter().collect()));
        let context = Arc::new(context);
        let executor = self.management_executor(&credential)?;
        let mut retried = false;
        loop {
            let mut payload = json!({"model":model,"input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"ping"}]}],"store":false});
            if credential.provider.as_ref() == "codex" {
                payload["max_output_tokens"] = json!(16);
            }
            let payload = Bytes::from(serde_json::to_vec(&payload).expect("serializable probe"));
            let mut request = ExecutionRequest {
                model: Arc::from(model.as_str()),
                payload: payload.clone(),
                original_payload: payload,
                source_format: Arc::from("openai-response"),
                response_format: Arc::from("openai-response"),
                stream: true,
                operation: Arc::from("generate"),
                method: http::Method::POST,
                path: Arc::from("/v1/responses"),
                headers: HeaderMap::new(),
                query: Vec::new(),
                metadata: BTreeMap::new(),
                proxy_override: None,
            };
            request.headers.insert(
                "x-session-id",
                context
                    .session_id
                    .as_ref()
                    .expect("probe session")
                    .parse()
                    .expect("safe session"),
            );
            request
                .metadata
                .insert("session_id".into(), json!(context.session_id));
            let attempt = async {
                executor.plan(&mut request, credential.clone(), context.clone(), cancel.clone()).await?;
                credential = self.prepare_auth(&executor, credential.clone(), context.clone(), None, cancel.clone()).await?;
                let target_format = executor.to_format(&request, &credential);
                let mut prepare_context = (*context).clone();
                prepare_context.target_format = target_format;
                let context = Arc::new(prepare_context);
                let mut lease = None;
                let result = async {
                    let call = executor.prepare(request, credential.clone(), context.clone(), cancel.clone()).await?;
                    let observation = call.prepared.observation.clone();
                    lease = Some(self.scheduler.lease_for_management(&credential, &model).map_err(|_| failure(StatusCode::CONFLICT, "credential_superseded", "credential was replaced during verification"))?);
                    let response = executor.execute(call, credential.clone(), context, cancel.clone()).await?;
                    let headers = response.headers.clone();
                    if !response.status.is_success() {
                        let mut error = failure(response.status, "verification_failed", "upstream rejected inference verification");
                        error.headers = headers;
                        error.request_scoped = false;
                        return Err(error);
                    }
                    let mut body = response.body.into_data_stream();
                    let mut received = false;
                    while let Some(chunk) = tokio::select! { _ = cancel.cancelled() => return Err(canceled()), chunk = body.next() => chunk } {
                        let bytes = chunk.map_err(|_| failure(StatusCode::BAD_GATEWAY, "verification_failed", "upstream verification response was truncated"))?;
                        received |= !bytes.is_empty();
                    }
                    if response.incomplete || !received || observation.as_ref().is_some_and(|observation| observation.take().failed) {
                        return Err(failure(StatusCode::BAD_GATEWAY, "verification_failed", "upstream verification response was incomplete"));
                    }
                    Ok(headers)
                }.await;
                if let Some(lease) = lease {
                    let outcome = match &result {
                        Ok(headers) => AttemptOutcome { success: true, status: Some(200), response_headers: headers.clone(), ..Default::default() },
                        Err(error) => {
                            let mut outcome = error_outcome(error);
                            outcome.error_code = serde_json::from_slice::<Value>(&error.body).ok().and_then(|value| value.pointer("/error/code").and_then(Value::as_str).map(Arc::from));
                            outcome
                        },
                    };
                    self.scheduler.complete(lease, outcome);
                }
                result.map(|_| ())
            }.await;
            match attempt {
                Err(error)
                    if error.status == StatusCode::UNAUTHORIZED
                        && !retried
                        && !cancel.is_cancelled() =>
                {
                    let current = self.scheduler.credential(id).ok_or_else(|| {
                        failure(
                            StatusCode::CONFLICT,
                            "credential_superseded",
                            "credential was removed during verification",
                        )
                    })?;
                    if current.registration_epoch != credential.registration_epoch
                        || current.credential_version != credential.credential_version
                    {
                        return Err(failure(
                            StatusCode::CONFLICT,
                            "credential_superseded",
                            "credential was replaced during verification",
                        ));
                    }
                    credential = self.management_refresh(id, cancel.clone()).await?;
                    retried = true;
                }
                Err(error) => return Err(error),
                Ok(()) => break,
            }
        }
        let current = self.scheduler.credential(id).ok_or_else(|| {
            failure(
                StatusCode::CONFLICT,
                "credential_superseded",
                "credential was removed during verification",
            )
        })?;
        if current.registration_epoch != credential.registration_epoch
            || current.credential_version != credential.credential_version
        {
            return Err(failure(
                StatusCode::CONFLICT,
                "credential_superseded",
                "credential was replaced during verification",
            ));
        }
        let mut verified = (*current).clone();
        verified
            .attributes
            .insert("inference_verified".into(), "true".into());
        verified.attributes.insert(
            "last_inference_verified_at".into(),
            chrono::Utc::now().to_rfc3339(),
        );
        self.scheduler.register(Arc::new(verified)).map_err(|_| {
            failure(
                StatusCode::CONFLICT,
                "credential_superseded",
                "credential was replaced during verification",
            )
        })
    }
}

fn management_context(model: &str, operation: &str) -> RequestContext {
    RequestContext {
        request_id: Uuid::new_v4(),
        trace_id: Arc::from(""),
        access: Default::default(),
        client_metadata: Default::default(),
        scope: ScopeSnapshot::default(),
        requested_model: Arc::from(model),
        route: Arc::from(format!("management:{operation}")),
        source_format: Arc::from("openai-response"),
        target_format: Arc::from("openai-response"),
        session_id: None,
        parent_session_id: None,
        execution_session_id: None,
        translation_hooks: None,
        caller_scope: Arc::from("management"),
        client_key_hash: None,
        request_capture: None,
    }
}
