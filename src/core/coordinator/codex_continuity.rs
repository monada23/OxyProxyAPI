// Local Codex continuity policy from pinned conductor_continuity.go (MIT).
use super::*;
use crate::{
    plugin::scheduler::{
        SchedulerContinuityCandidate, SchedulerContinuityRequest, SchedulerOptions,
    },
    scheduler::{ContinuityObservationOptions, CooldownReason},
};
use tokio::{sync::watch, time::Instant as ClockInstant};

#[derive(Default)]
pub(super) struct ContinuitySession {
    started: Option<ClockInstant>,
    pub deadline: Option<ClockInstant>,
    pub prior_attempt: bool,
    pub terminated: bool,
    pub immediate_ready: u32,
}

pub(super) enum Gate {
    Unavailable,
    Ready { waited: bool },
    Disabled,
}

struct WaitObserver(watch::Sender<bool>);
impl Drop for WaitObserver {
    fn drop(&mut self) {
        self.0.send_replace(false);
    }
}

impl ContinuitySession {
    pub fn expired(&self) -> bool {
        self.deadline
            .is_some_and(|deadline| ClockInstant::now() >= deadline)
    }

    pub async fn wait(
        &self,
        delay: Duration,
        cancel: &CancellationToken,
    ) -> Result<(), ExecutionError> {
        let until = ClockInstant::now() + delay;
        let until = self.deadline.map_or(until, |deadline| deadline.min(until));
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(canceled()),
            _ = tokio::time::sleep_until(until) => Ok(()),
        }
    }
}

impl Coordinator {
    // Shared with acquisition: registry identity, model-prefix and caller scope are authoritative.
    pub(super) fn local_route<'a>(
        &self,
        request: &'a ExecutionRequest,
        context: &RequestContext,
        config: &Config,
    ) -> Result<(&'a str, ScopeSnapshot, Vec<ProviderId>), ExecutionError> {
        let mut model = request
            .metadata
            .get("auth_selection_model")
            .and_then(Value::as_str)
            .filter(|model| !model.is_empty())
            .unwrap_or(&request.model);
        let mut scope = context.scope.clone();
        if request.source_format.as_ref() == "codex-alpha-search" {
            scope.credentials = Some(Arc::new(
                self.scheduler
                    .credentials()
                    .iter()
                    .filter(|credential| {
                        allows(&scope, credential)
                            && crate::providers::codex::alpha_search_allowed(credential)
                    })
                    .map(|credential| credential.id.clone())
                    .collect(),
            ));
        }
        let credentials =
            if model.contains('/') || config.value["force-model-prefix"].as_bool() == Some(true) {
                self.scheduler.credentials()
            } else {
                Vec::new()
            };
        if let Some((prefix, rest)) = model.split_once('/') {
            let members: HashSet<_> = credentials
                .iter()
                .filter(|c| c.prefix.as_ref() == prefix && allows(&scope, c))
                .map(|c| c.id.clone())
                .collect();
            if !members.is_empty() {
                scope.credentials = Some(Arc::new(members));
                model = rest;
            }
        } else if config.value["force-model-prefix"].as_bool() == Some(true) {
            scope.credentials = Some(Arc::new(
                credentials
                    .iter()
                    .filter(|c| c.prefix.is_empty() && allows(&scope, c))
                    .map(|c| c.id.clone())
                    .collect(),
            ));
        }
        let base = thinking::parse_suffix(model).model;
        let mut providers = self.registry.providers_for(base, &scope);
        if base.is_empty() {
            providers = request
                .metadata
                .get("forced_provider")
                .and_then(Value::as_str)
                .map(|provider| vec![Arc::from(provider)])
                .unwrap_or_default();
        }
        if let Some(forced) = request
            .metadata
            .get("forced_provider")
            .and_then(Value::as_str)
            .filter(|p| !p.is_empty())
        {
            if scope
                .providers
                .as_ref()
                .is_some_and(|p| !p.contains(forced))
            {
                return Err(failure(
                    StatusCode::FORBIDDEN,
                    "scope_violation",
                    "Provider is outside caller scope",
                ));
            }
            providers.retain(|provider| provider.as_ref() == forced);
        }
        Ok((model, scope, providers))
    }

    pub(super) async fn codex_websocket_failover_gate(
        &self,
        request: &ExecutionRequest,
        quota: bool,
        context: &mut RequestContext,
        ceiling: Option<&ScopeSnapshot>,
        session: &SessionInfo,
        rejected: &HashSet<CredentialId>,
        state: &mut ContinuitySession,
        retry: &RetryState,
        waiting: &watch::Sender<bool>,
        committed: &AtomicBool,
        home: Option<&Arc<HomeExecution>>,
        home_headers: Option<&BTreeMap<String, String>>,
        cancel: &CancellationToken,
    ) -> Result<bool, ExecutionError> {
        if committed.load(Ordering::SeqCst) || state.expired() || state.terminated {
            return Ok(false);
        }
        if home.is_none() && !self.plugin_schedulers.has_continuity() {
            return Ok(false);
        }
        if let Some(home) = home {
            if home.client.scheduler_protocol() < 1 {
                return Ok(false);
            }
            let _observer = WaitObserver(waiting.clone());
            let mut poll = 0;
            loop {
                if !quota {
                    break;
                }
                check_cancel(cancel)?;
                if committed.load(Ordering::SeqCst) || state.expired() || state.terminated {
                    return Ok(false);
                }
                let input = SchedulerContinuityRequest {
                    request_id: context.request_id.to_string(),
                    trace_id: context.trace_id.to_string(),
                    execution_session_id: context
                        .execution_session_id
                        .as_deref()
                        .unwrap_or("")
                        .into(),
                    canonical_session_id: session.session_id.as_deref().unwrap_or("").into(),
                    provider: "codex".into(),
                    providers: vec!["codex".into()],
                    model: request.model.to_string(),
                    requested_model: context.requested_model.to_string(),
                    stream: true,
                    phase: "pre_output_429".into(),
                    attempt: poll,
                    elapsed_ms: state.started.map_or(0, |started| {
                        started.elapsed().as_millis().min(i64::MAX as u128) as i64
                    }),
                    options: SchedulerOptions {
                        headers: home_headers
                            .map(|headers| {
                                headers
                                    .iter()
                                    .map(|(name, value)| (name.clone(), vec![value.clone()]))
                                    .collect()
                            })
                            .unwrap_or_else(|| {
                                request
                                    .headers
                                    .keys()
                                    .map(|name| {
                                        (
                                            name.to_string(),
                                            request
                                                .headers
                                                .get_all(name)
                                                .iter()
                                                .filter_map(|value| {
                                                    value.to_str().ok().map(str::to_owned)
                                                })
                                                .collect(),
                                        )
                                    })
                                    .collect()
                            }),
                        metadata: BTreeMap::new(),
                    },
                    candidates: Vec::new(),
                };
                let query = json!({"request": input, "retry_round": retry.round().saturating_add(1),
                    "apply_retry_round_exclusions": true,
                    "excluded_auth_ids": rejected.iter().map(ToString::to_string).collect::<Vec<_>>()});
                let response = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return Err(canceled()),
                    _ = async { if let Some(deadline) = state.deadline { tokio::time::sleep_until(deadline).await; } else { std::future::pending::<()>().await; } } => return Ok(false),
                    response = home.client.scheduler_continuity(query, cancel) => response,
                };
                let response = match response {
                    Ok(Some((response, true))) => serde_json::from_value::<
                        crate::plugin::scheduler::SchedulerContinuityResponse,
                    >(response)
                    .map_err(|_| {
                        failure(
                            StatusCode::BAD_GATEWAY,
                            "invalid_auth",
                            "Home returned invalid continuity response",
                        )
                    })?,
                    Ok(_) => return Ok(false),
                    Err(crate::home::HomeError::SchedulerContinuity(error)) => {
                        return Err(super::super::home_execution::decode_home_dispatch_error(
                            &error,
                        ));
                    }
                    Err(_) => {
                        return Err(failure(
                            StatusCode::SERVICE_UNAVAILABLE,
                            "home_unavailable",
                            "Home control center unavailable",
                        ));
                    }
                };
                if committed.load(Ordering::SeqCst) || state.expired() {
                    return Ok(false);
                }
                match response.decision.trim().to_ascii_lowercase().as_str() {
                    "ready" => break,
                    "wait" => {
                        let budget = Duration::from_millis(if response.wait_budget_ms <= 0 {
                            30_000
                        } else {
                            response.wait_budget_ms.min(120_000) as u64
                        });
                        if let Some(started) = state.started {
                            if response.wait_budget_ms > 0 {
                                let proposed = started + budget;
                                state.deadline = Some(
                                    state
                                        .deadline
                                        .map_or(proposed, |deadline| deadline.min(proposed)),
                                );
                            }
                        } else {
                            if response.wait_budget_ms < 0 {
                                return Ok(false);
                            }
                            state.started = Some(ClockInstant::now());
                            state.deadline = state.started.map(|started| started + budget);
                        }
                        waiting.send_replace(true);
                        state
                            .wait(
                                Duration::from_millis(if response.poll_interval_ms <= 0 {
                                    500
                                } else {
                                    response.poll_interval_ms.clamp(10, 5_000) as u64
                                }),
                                cancel,
                            )
                            .await?;
                    }
                    _ => return Ok(false),
                }
                poll += 1;
            }
            let mut probe = DispatchRequest::new(request.model.to_string());
            probe.count = 2;
            probe.retry_round = Some(0);
            probe.excluded_auth_ids = Some(rejected.iter().map(ToString::to_string).collect());
            probe.headers = home_headers.cloned().unwrap_or_else(|| {
                request
                    .headers
                    .iter()
                    .filter_map(|(name, value)| {
                        value
                            .to_str()
                            .ok()
                            .map(|value| (name.to_string(), value.to_owned()))
                    })
                    .collect()
            });
            probe.executor_plugins = self.home_plugin_providers();
            let selected = home.dispatch(&probe, cancel).await?;
            let eligible = allows(&context.scope, &selected.credential)
                && !rejected.contains(&selected.credential.id);
            selected.grant.complete();
            return Ok(eligible && !committed.load(Ordering::SeqCst) && !state.expired());
        }
        if quota
            && !matches!(
                self.codex_continuity_gate(
                    request,
                    context,
                    ceiling,
                    session,
                    rejected,
                    state,
                    "pre_output_429",
                    retry,
                    waiting,
                    committed,
                    cancel
                )
                .await?,
                Gate::Ready { .. }
            )
        {
            return Ok(false);
        }
        if committed.load(Ordering::SeqCst) || state.expired() {
            return Ok(false);
        }

        let config = self
            .config
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        let (model, scope, providers) = self.local_route(request, context, &config)?;
        for provider in providers {
            let selection = SelectionRequest {
                provider,
                model: Arc::from(model),
                scope: scope.clone(),
                excluded: rejected.clone(),
                ..Default::default()
            };
            if self
                .scheduler
                .observe_plugin_candidates(&selection, &SessionInfo::default(), Instant::now())
                .is_ok_and(|(_, candidates)| {
                    candidates
                        .iter()
                        .any(|candidate| retry.eligible_next_round(candidate))
                })
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub(super) async fn codex_continuity_gate(
        &self,
        request: &ExecutionRequest,
        context: &mut RequestContext,
        ceiling: Option<&ScopeSnapshot>,
        session: &SessionInfo,
        rejected: &HashSet<CredentialId>,
        state: &mut ContinuitySession,
        phase: &str,
        retry: &RetryState,
        waiting: &watch::Sender<bool>,
        committed: &AtomicBool,
        cancel: &CancellationToken,
    ) -> Result<Gate, ExecutionError> {
        if !self.plugin_schedulers.has_continuity() {
            return Ok(Gate::Unavailable);
        }
        let _observer = WaitObserver(waiting.clone());
        let mut waited = false;
        let mut poll = 0;
        loop {
            check_cancel(cancel)?;
            if state.terminated
                || state.expired()
                || (phase == "pre_output_429" && committed.load(Ordering::SeqCst))
            {
                state.terminated = true;
                return Ok(Gate::Disabled);
            }

            let config = self
                .config
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            let (model, scope, providers) = self.local_route(request, context, &config)?;
            if !providers
                .iter()
                .any(|provider| provider.as_ref() == "codex")
            {
                if poll > 0 || phase == "pre_output_429" {
                    state.terminated = true;
                    return Ok(Gate::Disabled);
                }
                return Ok(Gate::Unavailable);
            }
            let plugin = request
                .metadata
                .get("executor_plugin_id")
                .and_then(Value::as_str)
                .unwrap_or("");
            let executor = self.executor("codex", plugin)?;
            let selection = SelectionRequest {
                provider: Arc::from("codex"),
                model: Arc::from(model),
                scope,
                pinned: request
                    .metadata
                    .get("auth_id")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .map(Arc::from)
                    .or_else(|| executor.continuation(request, context)),
                excluded: rejected.clone(),
                session_id: session.session_id.clone(),
                transport: request
                    .metadata
                    .get("transport")
                    .and_then(Value::as_str)
                    .map(Arc::from),
            };
            let now = Instant::now();
            let mut candidates = self.scheduler.observe_codex_continuity(
                &selection,
                ContinuityObservationOptions::default(),
                now,
            );
            if phase == "pre_output_429" {
                candidates.retain(|candidate| {
                    self.scheduler
                        .credential(&candidate.id)
                        .is_some_and(|credential| retry.eligible_next_round(&credential))
                });
            }
            if candidates.is_empty() {
                if poll > 0 || phase == "pre_output_429" {
                    state.terminated = true;
                    return Ok(Gate::Disabled);
                }
                return Ok(Gate::Unavailable);
            }
            let input = SchedulerContinuityRequest {
                request_id: context.request_id.to_string(),
                trace_id: context.trace_id.to_string(),
                execution_session_id: context.execution_session_id.as_deref().unwrap_or("").into(),
                canonical_session_id: context.session_id.as_deref().unwrap_or("").into(),
                provider: "codex".into(),
                providers: providers.iter().map(ToString::to_string).collect(),
                model: model.into(),
                requested_model: context.requested_model.to_string(),
                stream: request.stream,
                phase: phase.into(),
                attempt: poll,
                elapsed_ms: state.started.map_or(0, |started| {
                    started.elapsed().as_millis().min(i64::MAX as u128) as i64
                }),
                options: SchedulerOptions {
                    headers: request
                        .headers
                        .keys()
                        .map(|name| {
                            (
                                name.to_string(),
                                request
                                    .headers
                                    .get_all(name)
                                    .iter()
                                    .filter_map(|value| value.to_str().ok().map(str::to_owned))
                                    .collect(),
                            )
                        })
                        .collect(),
                    metadata: request.metadata.clone(),
                },
                candidates: candidates
                    .into_iter()
                    .map(|candidate| SchedulerContinuityCandidate {
                        id: candidate.id.to_string(),
                        provider: candidate.provider.to_string(),
                        priority: candidate.priority,
                        status: candidate.status.to_string(),
                        in_cooldown: candidate.quota_deadline.is_some(),
                        cooldown_reason: candidate
                            .cooldown_reason
                            .map_or("", |reason| match reason {
                                CooldownReason::CredentialQuota => "credential_quota",
                                _ => "quota",
                            })
                            .into(),
                        cooldown_until: candidate
                            .quota_deadline
                            .and_then(|deadline| {
                                chrono::Duration::from_std(deadline.saturating_duration_since(now))
                                    .ok()
                            })
                            .and_then(|remaining| chrono::Utc::now().checked_add_signed(remaining)),
                        attributes: candidate.attributes,
                    })
                    .collect(),
            };
            let response = tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(canceled()),
                _ = async {
                    if let Some(deadline) = state.deadline { tokio::time::sleep_until(deadline).await; }
                    else { std::future::pending::<()>().await; }
                } => {
                    state.terminated = true;
                    return Ok(Gate::Disabled);
                }
                response = self.plugin_schedulers.continuity(&input, Some(Arc::new(context.clone())), cancel.clone()) => response,
            };
            check_cancel(cancel)?;
            if state.expired() || (phase == "pre_output_429" && committed.load(Ordering::SeqCst)) {
                state.terminated = true;
                return Ok(Gate::Disabled);
            }
            let Ok(Some(response)) = response else {
                state.terminated = true;
                return Ok(Gate::Disabled);
            };
            match response.decision.as_str() {
                "ready" => return Ok(Gate::Ready { waited }),
                "wait" => {
                    let now = ClockInstant::now();
                    let budget = Duration::from_millis(if response.wait_budget_ms <= 0 {
                        30_000
                    } else {
                        response.wait_budget_ms.min(120_000) as u64
                    });
                    if let Some(started) = state.started {
                        if response.wait_budget_ms > 0 {
                            let proposed = started + budget;
                            state.deadline = Some(
                                state
                                    .deadline
                                    .map_or(proposed, |deadline| deadline.min(proposed)),
                            );
                        }
                    } else {
                        if response.wait_budget_ms < 0 {
                            state.terminated = true;
                            return Ok(Gate::Disabled);
                        }
                        state.started = Some(now);
                        state.deadline = Some(now + budget);
                    }
                    if state.expired() {
                        state.terminated = true;
                        return Ok(Gate::Disabled);
                    }
                    let interval = Duration::from_millis(if response.poll_interval_ms <= 0 {
                        500
                    } else {
                        response.poll_interval_ms.clamp(10, 5_000) as u64
                    });
                    if !waited {
                        waiting.send_replace(true);
                    }
                    state.wait(interval, cancel).await?;
                    waited = true;
                }
                _ => {
                    state.terminated = true;
                    return Ok(Gate::Disabled);
                }
            }
            poll += 1;
        }
    }
}

pub(super) fn positive_quota(error: &ExecutionError) -> bool {
    if error.status != StatusCode::TOO_MANY_REQUESTS
        || error.request_scoped
        || error.stream_truncated
        || error.transient_rate_limit
    {
        return false;
    }
    if error.credential_scoped {
        return true;
    }
    let body = if error.body.is_empty() {
        error.message.as_bytes()
    } else {
        &error.body
    };
    let Ok(value) = serde_json::from_slice::<Value>(body) else {
        return false;
    };
    ["", "/error", "/response/error", "/body/error"]
        .iter()
        .any(|path| {
            value.pointer(path).is_some_and(|error| {
                ["code", "type"].iter().any(|field| {
                    error
                        .get(field)
                        .and_then(Value::as_str)
                        .is_some_and(|code| {
                            [
                                "credential_quota",
                                "model_cooldown",
                                "usage_limit_reached",
                                "quota_exceeded",
                            ]
                            .iter()
                            .any(|known| code.trim().eq_ignore_ascii_case(known))
                        })
                })
            })
        })
}

pub(super) fn websocket_rejection(error: &ExecutionError) -> bool {
    positive_quota(error)
        || (error.status == StatusCode::UNAUTHORIZED
            && !error.request_scoped
            && !error.stream_truncated
            && !error.transient_rate_limit)
}
