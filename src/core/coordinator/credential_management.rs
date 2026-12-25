use super::*;
use futures_util::StreamExt;

impl Coordinator {
    pub(super) fn plugin_refresh_host(&self) -> crate::runtime::command_line::HostConfigSummary {
        let config = self.config.read().unwrap_or_else(|error| error.into_inner()).clone();
        let directory = self.credentials.read().unwrap_or_else(|error| error.into_inner()).as_ref().map(|files| files.directory());
        crate::runtime::command_line::HostConfigSummary::from_config(
            &config.value,
            &directory.as_deref().map(std::path::Path::to_string_lossy).unwrap_or_default(),
        )
    }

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
        let plugin = self.management_auth_plugin(&current);
        if plugin.as_ref().is_some_and(|plugin| !plugin.is_active()) {
            return Err(failure(
                StatusCode::CONFLICT,
                "credential_superseded",
                "Auth plugin was unloaded",
            ));
        }
        let via_plugin = plugin.is_some()
            || matches!(
                self.management_executor(&current),
                Ok(Executor::Plugin { .. })
            );
        let result = if let Some(plugin) = plugin {
            super::super::plugin_execution::refresh_plugin(
                &plugin,
                current.clone(),
                || self.plugin_refresh_host(),
                context,
                cancel,
            )
            .await
        } else {
            self.management_executor(&current)?
                .refresh(current.clone(), || self.plugin_refresh_host(), context, cancel)
                .await
        };
        let refreshed = match result {
            Ok(mut refreshed) => {
                if via_plugin {
                    Arc::make_mut(&mut refreshed).refresh_outcome =
                        Some(crate::core::CredentialRefreshOutcome {
                            upstream: true,
                            outer_renewed: true,
                            siwc_renewed: true,
                            ..Default::default()
                        });
                }
                refreshed
            }
            Err(error) => {
                self.record_renewal_failure(&current, &error);
                return Err(crate::runtime::credentials::sanitize_renewal_error(
                    &current, error,
                ));
            }
        };
        self.commit_refresh(&current, refreshed).await
    }

    pub fn management_refresh_eligible(&self, auth: &CredentialSnapshot) -> bool {
        if auth.disabled || auth.status.as_ref() == "disabled" {
            return false;
        }
        if auth.provider.as_ref() == "antigravity" {
            let config = self
                .config
                .read()
                .unwrap_or_else(|error| error.into_inner());
            let skip_tos = config
                .value
                .pointer("/antigravity/skip-refresh-on-tos-violation")
                == Some(&Value::Bool(true));
            if crate::runtime::credentials::has_rejected_refresh_grant(auth)
                || (skip_tos
                    && (auth
                        .metadata
                        .get("disabled_reason")
                        .and_then(Value::as_str)
                        .is_some_and(|value| value.eq_ignore_ascii_case("TOS_VIOLATION"))
                        || auth.metadata.get("tos_violation") == Some(&Value::Bool(true))))
            {
                return false;
            }
        }
        crate::runtime::credentials::refresh_eligible(auth)
            || self
                .management_auth_plugin(auth)
                .is_some_and(|plugin| plugin.is_active())
            || matches!(self.management_executor(auth), Ok(Executor::Plugin { ref adapter, .. }) if adapter.is_active())
    }

    fn management_auth_plugin(&self, auth: &CredentialSnapshot) -> Option<Arc<PluginAdapter>> {
        let providers = self
            .plugin_auth
            .read()
            .unwrap_or_else(|error| error.into_inner());
        [
            auth.attributes
                .get("oauth_provider")
                .map(String::as_str)
                .unwrap_or(""),
            auth.metadata
                .get("oauth_provider")
                .and_then(Value::as_str)
                .unwrap_or(""),
            auth.provider.as_ref(),
            auth.attributes
                .get("provider_key")
                .map(String::as_str)
                .unwrap_or(""),
            auth.attributes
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
    }

    pub(crate) fn record_renewal_failure(
        &self,
        original: &CredentialSnapshot,
        error: &ExecutionError,
    ) {
        use crate::runtime::credentials::{
            apply_refresh_lifecycle, same_grant, terminal_renewal_code,
        };
        let Some(code) =
            terminal_renewal_code(&original.provider, error.status.as_u16(), &error.message)
        else {
            return;
        };
        let Some(current) = self.scheduler.credential(&original.id) else {
            return;
        };
        if current.registration_epoch != original.registration_epoch
            || current.credential_version != original.credential_version
            || !same_grant(original, &current)
        {
            return;
        }
        let mut updated = (*current).clone();
        let siwc = error.message.to_ascii_lowercase().contains("siwc");
        let classified = error.message.contains("outer_refresh_error=")
            || error.message.contains("siwc_refresh_error=");
        apply_refresh_lifecycle(
            &current,
            &mut updated,
            Some(crate::core::CredentialRefreshOutcome {
                outer_rejection: if classified {
                    error
                        .message
                        .contains("outer_refresh_error=")
                        .then(|| Arc::from(code))
                } else {
                    (!siwc).then(|| Arc::from(code))
                },
                siwc_rejection: if classified {
                    error
                        .message
                        .contains("siwc_refresh_error=")
                        .then(|| Arc::from(code))
                } else {
                    siwc.then(|| Arc::from(code))
                },
                ..Default::default()
            }),
        );
        updated.renewal_error = Some(Arc::new(crate::core::RenewalError {
            code: Arc::from(code),
            message: crate::logging::sanitize_renewal_message(&error.message).into(),
            http_status: error.status.as_u16(),
            occurred_at: current
                .renewal_error
                .as_ref()
                .map_or_else(chrono::Utc::now, |prior| prior.occurred_at),
        }));
        let _ = self.scheduler.adopt_refresh(&current, Arc::new(updated));
    }

    pub(super) async fn commit_refresh(
        &self,
        original: &CredentialSnapshot,
        mut refreshed: Arc<CredentialSnapshot>,
    ) -> Result<Arc<CredentialSnapshot>, ExecutionError> {
        use crate::runtime::credentials::{
            LIFECYCLE_ATTRIBUTES, apply_refresh_lifecycle, same_grant,
        };
        if refreshed.id != original.id || refreshed.provider != original.provider {
            return Err(failure(
                StatusCode::BAD_GATEWAY,
                "invalid_auth",
                "Refresh changed credential identity",
            ));
        }
        if self
            .scheduler
            .credential(&original.id)
            .is_none_or(|current| current.registration_epoch != original.registration_epoch)
        {
            return Err(failure(
                StatusCode::CONFLICT,
                "credential_superseded",
                "credential was replaced during refresh",
            ));
        }
        let outcome = Arc::make_mut(&mut refreshed).refresh_outcome.take();
        let candidate = refreshed.clone();
        let file_backed = !original.file_name.is_empty()
            && original
                .attributes
                .get("source_backend")
                .is_some_and(|source| source == "file")
            && !original.attributes.contains_key("virtual_source");
        if file_backed {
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
                        .refresh_candidate(
                            Arc::new(original.clone()),
                            |_| async move { Ok(candidate) },
                        )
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
        let current = self.scheduler.credential(&original.id).ok_or_else(|| {
            failure(
                StatusCode::CONFLICT,
                "credential_superseded",
                "credential was removed during refresh",
            )
        })?;
        if current.registration_epoch != original.registration_epoch
            || (!same_grant(original, &current)
                && !(file_backed && same_grant(&candidate, &current)))
        {
            return Err(failure(
                StatusCode::CONFLICT,
                "credential_superseded",
                "credential was replaced during refresh",
            ));
        }
        if !same_grant(&candidate, &refreshed) {
            return Err(failure(
                StatusCode::CONFLICT,
                "credential_superseded",
                "credential grant was replaced during refresh",
            ));
        }
        // Refresh contributes deltas; the live snapshot owns concurrent policy and runtime state.
        let mut updated = (*current).clone();
        for (key, value) in &refreshed.metadata {
            if key == "siwc" {
                if let (Some(before), Some(target), Some(after)) = (
                    original.metadata.get(key).and_then(Value::as_object),
                    updated.metadata.get_mut(key).and_then(Value::as_object_mut),
                    value.as_object(),
                ) {
                    for (field, value) in after {
                        if before.get(field) != Some(value)
                            && target.get(field) == before.get(field)
                        {
                            target.insert(field.clone(), value.clone());
                        }
                    }
                    for (field, value) in before {
                        if !after.contains_key(field) && target.get(field) == Some(value) {
                            target.remove(field);
                        }
                    }
                    continue;
                }
            }
            if original.metadata.get(key) != Some(value)
                && current.metadata.get(key) == original.metadata.get(key)
            {
                updated.metadata.insert(key.clone(), value.clone());
            }
        }
        for (key, value) in &original.metadata {
            if !refreshed.metadata.contains_key(key) && current.metadata.get(key) == Some(value) {
                updated.metadata.remove(key);
            }
        }
        for (key, value) in &refreshed.attributes {
            if original.attributes.get(key) != Some(value)
                && current.attributes.get(key) == original.attributes.get(key)
            {
                updated.attributes.insert(key.clone(), value.clone());
            }
        }
        for (key, value) in &original.attributes {
            if !refreshed.attributes.contains_key(key) && current.attributes.get(key) == Some(value)
            {
                updated.attributes.remove(key);
            }
        }
        if file_backed
            && current.attributes.get("next_refresh_after")
                == original.attributes.get("next_refresh_after")
            && let Some(time) = candidate.attributes.get("next_refresh_after")
        {
            updated.attributes.insert("next_refresh_after".into(), time.clone());
        }
        if file_backed && same_grant(original, &current) {
            if let Some(digest) = refreshed.attributes.get("source_sha256") {
                updated
                    .attributes
                    .insert("source_sha256".into(), digest.clone());
            }
        }
        if current.priority == original.priority {
            updated.priority = refreshed.priority;
        }
        if current.weight == original.weight {
            updated.weight = refreshed.weight;
        }
        if !file_backed && current.file_name == original.file_name {
            updated.file_name = refreshed.file_name.clone();
        }
        if current.prefix == original.prefix {
            updated.prefix = refreshed.prefix.clone();
        }
        if current.label == original.label {
            updated.label = refreshed.label.clone();
        }
        if current.disabled == original.disabled {
            updated.disabled = refreshed.disabled;
        }
        if current.status == original.status {
            updated.status = refreshed.status.clone();
        }
        if current.unavailable == original.unavailable {
            updated.unavailable = refreshed.unavailable;
        }
        if current.proxy_url == original.proxy_url {
            updated.proxy_url = refreshed.proxy_url.clone();
        }
        // A watcher may have published our rotated file and reset its adoption-only lifecycle.
        let rotated = !same_grant(original, &current)
            && outcome.as_ref().is_some_and(|outcome| outcome.upstream);
        if rotated {
            for &key in LIFECYCLE_ATTRIBUTES {
                if let Some(value) = original.attributes.get(key) {
                    updated
                        .attributes
                        .entry(key.into())
                        .or_insert_with(|| value.clone());
                }
            }
        }
        apply_refresh_lifecycle(&current, &mut updated, outcome);
        if rotated {
            updated.adopted_at = original.adopted_at;
        }
        self.scheduler
            .adopt_refresh(&current, Arc::new(updated))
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
            let upstream_model = {
                let config = self
                    .config
                    .read()
                    .unwrap_or_else(|error| error.into_inner());
                resolve_model_alias(&config.value, &credential, &model).upstream_model
            };
            let mut payload = json!({"model":upstream_model,"input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"ping"}]}],"store":false});
            if credential.provider.as_ref() == "codex" {
                payload["max_output_tokens"] = json!(16);
            }
            let payload = Bytes::from(serde_json::to_vec(&payload).expect("serializable probe"));
            let mut request = ExecutionRequest {
                model: upstream_model,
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
                credential = self.prepare_auth_mode(
                    &executor,
                    credential.clone(),
                    context.clone(),
                    None,
                    cancel.clone(),
                    false,
                    true,
                ).await?;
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
                    let mut decoder = crate::translate::codex::SseDecoder::default();
                    let (mut completed, mut incomplete) = (false, response.incomplete);
                    while let Some(chunk) = tokio::select! { _ = cancel.cancelled() => return Err(canceled()), chunk = body.next() => chunk } {
                        let bytes = chunk.map_err(|_| failure(StatusCode::BAD_GATEWAY, "verification_failed", "upstream verification response was truncated"))?;
                        decoder.push(&bytes);
                        while let Some(frame) = decoder.next_frame() {
                            let (done, failed) = verification_completion(&frame);
                            completed |= done;
                            incomplete |= failed;
                        }
                    }
                    if let Some(frame) = decoder.finish() {
                        let (done, failed) = verification_completion(&frame);
                        completed |= done;
                        incomplete |= failed;
                    }
                    if !completed || incomplete || observation.as_ref().is_some_and(|observation| observation.flags().2) {
                        return Err(failure(StatusCode::BAD_GATEWAY, "verification_failed", "upstream verification response was incomplete"));
                    }
                    Ok(headers)
                }.await;
                if let Some(lease) = lease {
                    let outcome = match &result {
                        Ok(headers) => AttemptOutcome { success: true, operator_verification: true, status: Some(200), response_headers: headers.clone(), ..Default::default() },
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
        self.scheduler
            .update_verification(&current, Arc::new(verified), &model, Instant::now())
            .map_err(|error| {
                if error == crate::scheduler::SelectionError::Unavailable {
                    failure(
                        StatusCode::CONFLICT,
                        "verification_not_applied",
                        "upstream completed the verification request, but the credential is still cooling down or disabled; it was not marked verified",
                    )
                } else {
                    failure(
                        StatusCode::CONFLICT,
                        "credential_superseded",
                        "credential was replaced during verification",
                    )
                }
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
        http_log: None,
        plugin_nested_execution: None,
        antigravity_credits: false,
        request_capture: None,
    }
}

fn verification_completion(frame: &[u8]) -> (bool, bool) {
    let data = crate::translate::codex::event_data(frame);
    let Ok(value) = serde_json::from_slice::<Value>(&data) else {
        return (false, false);
    };
    let response = value.get("response").unwrap_or(&value);
    let interaction = value.get("interaction");
    let status = interaction
        .and_then(|value| value.get("status"))
        .or_else(|| response.get("status"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let kind = value
        .get("type")
        .or_else(|| value.get("event_type"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let failed = [&value, response]
        .into_iter()
        .chain(interaction)
        .any(|object| {
            ["error", "incomplete_details"]
                .iter()
                .any(|key| object.get(*key).is_some_and(|value| !value.is_null()))
        });
    if failed
        || matches!(status, "incomplete" | "failed" | "cancelled" | "canceled")
        || matches!(
            kind,
            "response.incomplete"
                | "response.failed"
                | "response.cancelled"
                | "response.canceled"
                | "error"
                | "interaction.incomplete"
                | "interaction.failed"
                | "interaction.cancelled"
                | "interaction.canceled"
        )
    {
        return (false, true);
    }
    let is_interaction =
        interaction.is_some() || value.get("object").and_then(Value::as_str) == Some("interaction");
    let mut completed = is_interaction && matches!(status, "completed" | "requires_action");
    let mut incomplete = false;
    if is_interaction
        || kind.starts_with("interaction.")
        || (value.get("event_type").is_some() && kind == "finish")
    {
        incomplete |= [&value].into_iter().chain(interaction).any(|object| {
            matches!(
                object
                    .get("finish_reason")
                    .and_then(Value::as_str)
                    .unwrap_or(""),
                "length"
                    | "max_tokens"
                    | "max_output_tokens"
                    | "content_filter"
                    | "safety"
                    | "recitation"
            )
        });
    }
    match kind {
        "response.completed" | "response.done" | "message_stop" => {
            completed |= matches!(status, "" | "completed");
            incomplete |= !matches!(status, "" | "completed");
        }
        "interaction.completed" | "interaction.complete" | "interaction.done" => {
            completed |= matches!(status, "" | "completed" | "requires_action");
            incomplete |= !matches!(status, "" | "completed" | "requires_action");
        }
        "finish" if value.get("event_type").is_some() => {
            completed |= matches!(status, "" | "completed" | "requires_action");
            incomplete |= !matches!(status, "" | "completed" | "requires_action");
        }
        "message_delta" => match value
            .pointer("/delta/stop_reason")
            .and_then(Value::as_str)
            .unwrap_or("")
        {
            "end_turn" | "stop_sequence" | "tool_use" => completed = true,
            "max_tokens"
            | "stopsequencemaxtokens"
            | "refusal"
            | "model_context_window_exceeded"
            | "pause_turn" => incomplete = true,
            _ => {}
        },
        _ => {}
    }
    for choice in value
        .get("choices")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        match choice
            .get("finish_reason")
            .and_then(Value::as_str)
            .unwrap_or("")
        {
            "stop" | "tool_calls" | "function_call" | "end_turn" => completed = true,
            "length" | "content_filter" => incomplete = true,
            _ => {}
        }
    }
    for candidate in [&value, response]
        .into_iter()
        .filter_map(|object| object.get("candidates").and_then(Value::as_array))
        .flatten()
    {
        match candidate
            .get("finishReason")
            .and_then(Value::as_str)
            .unwrap_or("")
        {
            "STOP" => completed = true,
            "MAX_TOKENS"
            | "SAFETY"
            | "RECITATION"
            | "OTHER"
            | "MALFORMED_FUNCTION_CALL"
            | "UNEXPECTED_TOOL_CALL"
            | "MALFORMED_RESPONSE"
            | "PROHIBITED_CONTENT"
            | "BLOCKLIST"
            | "SPII"
            | "IMAGE_SAFETY"
            | "LANGUAGE"
            | "NO_IMAGE" => incomplete = true,
            _ => {}
        }
    }
    (completed, incomplete)
}
