use super::*;
use crate::providers::antigravity::credits_admission;

impl Coordinator {
    // CPA's paid fallback is a separate, single candidate pass after ordinary retries.
    pub(super) async fn try_antigravity_credits(
        &self,
        request: &ExecutionRequest,
        context: &RequestContext,
        last_error: &ExecutionError,
        attempted: &HashSet<CredentialId>,
        refused: &HashSet<CredentialId>,
        interceptors: &RequestInterceptors,
        lifecycle: &RequestLifecycle,
        response_transform: Option<&ResponseTransform>,
        passthrough_headers: bool,
        keepalive_seconds: Option<u64>,
        in_flight: Option<&InFlightExecution>,
        cancel: &CancellationToken,
    ) -> Result<Option<ExecutionResponse>, ExecutionError> {
        let config = self
            .config
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        if request.operation.as_ref() == "count_tokens"
            || config
                .get("quota-exceeded.antigravity-credits")
                .or_else(|| config.get("oauth.providers.antigravity.antigravity-credits"))
                .and_then(Value::as_bool)
                != Some(true)
            || !credits_admission::eligible_error(last_error)
            || attempted.len() > 1
        {
            return Ok(None);
        }
        check_cancel(cancel)?;
        let (model, scope, providers) = self.local_route(request, context)?;
        if !providers
            .iter()
            .any(|provider| provider.as_ref() == "antigravity")
        {
            return Ok(None);
        }
        let mut pinned = request
            .metadata
            .get("auth_id")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty());
        if let Some(attempted_id) = attempted.iter().next() {
            if refused.contains(attempted_id)
                || pinned.is_some_and(|id| id != attempted_id.as_ref())
            {
                return Ok(None);
            }
            pinned = Some(attempted_id.as_ref());
        }
        let binding = context.session_id.as_deref().map(|session| {
            self.scheduler.lookup_affinity_for_caller(
                "antigravity",
                model,
                session,
                &context.caller_scope,
                &scope,
                Instant::now(),
            )
        });
        let mut preferred = None;
        if let Some(binding) = &binding {
            if self.scheduler.affinity_rebind_policy(model) == crate::scheduler::RebindPolicy::Never
            {
                if binding.status == "ambiguous" {
                    return Ok(None);
                }
                if let Some(credential) = &binding.credential {
                    if pinned.is_some_and(|id| id != credential.id.as_ref()) {
                        return Ok(None);
                    }
                    pinned = Some(credential.id.as_ref());
                }
            } else if pinned.is_none() {
                preferred = binding.credential.as_ref().map(|credential| &credential.id);
            }
        }
        let plugin = request
            .metadata
            .get("executor_plugin_id")
            .and_then(Value::as_str)
            .unwrap_or("");
        let executor = self.executor("antigravity", plugin)?;
        let max = self.scheduler.max_retry_credentials();
        let mut attempts = 0;
        let mut candidates = Vec::new();
        for credential in self.scheduler.credentials() {
            check_cancel(cancel)?;
            if credential.provider.as_ref() != "antigravity"
                || credential.disabled
                || credential.status.as_ref() == "disabled"
                || refused.contains(&credential.id)
                || pinned.is_some_and(|id| id != credential.id.as_ref())
                || !allows(&scope, &credential)
                || credential
                    .metadata
                    .get("requires_sign_in")
                    .and_then(Value::as_bool)
                    == Some(true)
            {
                continue;
            }
            let resolved = resolve_model_alias(&config.value, &credential, model);
            if !credits_admission::anthropic_model(&resolved.upstream_model) {
                continue;
            }
            let mut known = false;
            if let Executor::Native(provider) = &executor {
                if let ProviderExecutor::Antigravity(provider) = provider.as_ref() {
                    let Some(rank) = provider.credits_candidate_rank(&credential, cancel).await?
                    else {
                        continue;
                    };
                    known = rank;
                }
            }
            candidates.push((credential, resolved, known));
        }
        candidates.sort_unstable_by(|(left, _, left_known), (right, _, right_known)| {
            (preferred == Some(&right.id))
                .cmp(&(preferred == Some(&left.id)))
                .then_with(|| right_known.cmp(left_known))
                .then_with(|| left.id.cmp(&right.id))
        });
        for (credential, resolved, _) in candidates {
            check_cancel(cancel)?;
            if max > 0 && attempts >= max {
                break;
            }
            let Ok(lease) = self.scheduler.acquire_antigravity_credits(
                &SelectionRequest {
                    provider: "antigravity".into(),
                    model: Arc::from(model),
                    scope: scope.clone(),
                    pinned: Some(credential.id.clone()),
                    ..Default::default()
                },
                Instant::now(),
            ) else {
                continue;
            };
            if lease.epoch != credential.registration_epoch
                || lease.version != credential.credential_version
            {
                continue;
            }
            attempts += 1;
            let mut owner = ExecutionOwner::Local {
                scheduler: self.scheduler.clone(),
                lease,
            };
            let credential = owner.credential();
            if let Some(in_flight) = in_flight {
                in_flight.set_provider("antigravity");
            }
            let mut context = context.clone();
            context.antigravity_credits = true;
            let mut candidate = request.clone();
            candidate.model = resolved.upstream_model;
            candidate.metadata.remove("selection_id");
            candidate.metadata.remove("home_selection");
            candidate
                .metadata
                .insert("selected_auth_id".into(), json!(credential.id));
            let policy = super::super::request_scoped::Policy {
                rules: super::super::request_scoped::resolve_rules(&credential, &config.value),
                refresh_unauthorized: super::super::request_scoped::refreshable(&credential),
            };
            let prepared = async {
                let credential = self
                    .prepare_auth(
                        &executor,
                        credential.clone(),
                        Arc::new(context.clone()),
                        None,
                        cancel.clone(),
                    )
                    .await?;
                if let ExecutionOwner::Local { lease, .. } = &mut owner {
                    lease.epoch = credential.registration_epoch;
                    lease.version = credential.credential_version;
                    lease.credential = credential.clone();
                }
                if let Some(log) = &context.http_log {
                    log.select_credential(chrono::Local::now(), &credential.auth_index);
                }
                executor
                    .plan(
                        &mut candidate,
                        credential.clone(),
                        Arc::new(context.clone()),
                        cancel.clone(),
                    )
                    .await?;
                context.target_format = executor.to_format(&candidate, &credential);
                Ok::<_, ExecutionError>(())
            }
            .await;
            if let Err(error) = prepared {
                let (outcome, action) = policy.error(&error, "antigravity");
                owner.complete(outcome);
                if cancel.is_cancelled()
                    || action.is_some_and(|action| !action.continues())
                    || error.status == StatusCode::BAD_REQUEST
                {
                    return Err(error);
                }
                continue;
            }
            let after_auth = interceptors
                .after_auth_with_capture(
                    &mut candidate,
                    &context,
                    &context.target_format,
                    cancel.clone(),
                )
                .await?;
            if let Some(termination) = after_auth.termination {
                if termination.credential_scoped {
                    continue;
                }
                lifecycle
                    .complete(
                        CompletionOutcome::Rejected,
                        termination.response.status.as_u16(),
                        "",
                    )
                    .await;
                return Ok(Some(termination.response));
            }
            candidate.metadata.remove("canonical_session_id");
            candidate.metadata.remove("parent_session_id");
            context.session_id = None;
            context.parent_session_id = None;
            self.enrich(&mut candidate, &mut context);
            let context = Arc::new(context);
            let mut call = match executor
                .prepare(
                    candidate,
                    owner.credential(),
                    context.clone(),
                    cancel.clone(),
                )
                .await
            {
                Ok(call) => call,
                Err(error) => {
                    let (outcome, action) = policy.error(&error, "antigravity");
                    owner.complete(outcome);
                    if cancel.is_cancelled()
                        || action.is_some_and(|action| !action.continues())
                        || error.status == StatusCode::BAD_REQUEST
                    {
                        return Err(error);
                    }
                    continue;
                }
            };
            let task = ExecutionTask::start_owned(owner, context, &mut call.prepared)
                .await?
                .with_lifecycle(lifecycle.clone())
                .with_stream_capture(after_auth.capture)
                .with_stream_interceptors(interceptors.clone(), passthrough_headers)
                .with_in_flight(in_flight.cloned())
                .with_response_transform(response_transform.cloned(), keepalive_seconds)
                .with_response_model(resolved.response_model)
                .with_prepared_usage(&call.prepared)
                .with_usage_publisher(self.usage_publisher())
                .with_error_policy(policy.clone());
            match task
                .execute_registered(executor.clone(), call, &self.tasks, cancel.clone())
                .await
            {
                Ok(response) => return Ok(Some(response)),
                Err(failure) => {
                    let error = failure.error;
                    let (_, action) = policy.error(&error, "antigravity");
                    if cancel.is_cancelled()
                        || error.accepted
                        || error.stream_truncated
                        || action.is_some_and(|action| !action.continues())
                        || error.status == StatusCode::BAD_REQUEST
                    {
                        return Err(error);
                    }
                }
            }
        }
        Ok(None)
    }
}
