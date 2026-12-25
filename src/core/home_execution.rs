use std::{
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use http::StatusCode;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use super::coordinator::failure;
use super::{CredentialSnapshot, ExecutionError, RequestContext};
use crate::{
    config::Config,
    home::{DispatchRequest, HomeClient, release::ReleaseFlusher},
    runtime::{RuntimeError, usage_output::UsageOutput},
    translate::common::thinking,
};

pub(crate) struct HomeUsageQueue {
    client: Mutex<Option<Arc<HomeClient>>>,
    config: Arc<RwLock<Arc<Config>>>,
    queue: UsageOutput,
    notify: Notify,
    active: AtomicUsize,
    started: AtomicBool,
}
impl HomeUsageQueue {
    pub(crate) fn new(config: Arc<RwLock<Arc<Config>>>) -> Self {
        Self {
            client: Mutex::default(),
            config,
            queue: UsageOutput::default(),
            notify: Notify::new(),
            active: AtomicUsize::new(0),
            started: AtomicBool::new(false),
        }
    }
    fn retention(&self) -> Duration {
        let config = self.config.read().unwrap_or_else(|e| e.into_inner());
        Duration::from_secs(
            config.value["redis-usage-queue-retention-seconds"]
                .as_u64()
                .unwrap_or_default(),
        )
    }
    fn enqueue(&self, items: impl IntoIterator<Item = Bytes>) {
        let retention = self.retention();
        for item in items {
            self.queue.publish(item, retention);
        }
    }
    fn pop_batch(&self) -> Vec<Bytes> {
        self.queue.pop_oldest(64, self.retention())
    }
    pub(crate) fn bind(&self, client: Option<Arc<HomeClient>>) {
        *self.client.lock().unwrap_or_else(|e| e.into_inner()) = client;
        self.notify.notify_one();
    }
    pub(crate) fn start(self: &Arc<Self>, tasks: &crate::runtime::RuntimeTasks) {
        if !self.started.swap(true, Ordering::AcqRel) {
            let queue = self.clone();
            let cancel = tasks.service_stop.clone();
            tasks.spawn_service(async move { queue.run(cancel).await });
        }
    }
    async fn flush(
        &self,
        client: &HomeClient,
        mut batch: impl Iterator<Item = Bytes>,
        draining: bool,
    ) -> crate::home::Result<()> {
        let cancel = CancellationToken::new();
        while let Some(item) = batch.next() {
            let result = if draining {
                client.push_final_usage(&item, &cancel).await
            } else {
                client.push("usage", &item, &cancel).await
            };
            if let Err(error) = result {
                self.enqueue(std::iter::once(item).chain(batch));
                return Err(error);
            }
        }
        Ok(())
    }
    async fn run(self: Arc<Self>, shutdown: CancellationToken) -> crate::runtime::Result<()> {
        loop {
            let draining = shutdown.is_cancelled();
            let finished = draining && self.active.load(Ordering::Acquire) == 0;
            let client = self
                .client
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            let ready = client
                .as_ref()
                .is_some_and(|client| draining || client.heartbeat_ok());
            let mut failed_push = false;
            if ready || finished {
                let batch = self.pop_batch();
                if batch.is_empty() {
                    if finished {
                        return Ok(());
                    }
                } else {
                    let Some(client) = client.as_deref() else {
                        self.enqueue(batch);
                        return Err(RuntimeError::Storage(
                            "Home usage remains queued: Home heartbeat unavailable".into(),
                        ));
                    };
                    match self.flush(client, batch.into_iter(), draining).await {
                        Ok(()) => continue,
                        Err(error) if finished => {
                            return Err(RuntimeError::Storage(format!(
                                "Home usage remains queued: {error}"
                            )));
                        }
                        Err(_) => failed_push = true,
                    }
                }
            }
            tokio::select! {
                _ = self.notify.notified(), if !failed_push || draining => {},
                _ = shutdown.cancelled(), if !draining => {},
                _ = tokio::time::sleep(Duration::from_secs(1)), if failed_push || (client.is_some() && !ready) => {},
            }
        }
    }
}

/// A published Home lifetime owns its counters until every operation has ended.
pub(crate) struct HomeExecution {
    pub client: Arc<HomeClient>,
    releases: Arc<ReleaseFlusher>,
    usage: Arc<HomeUsageQueue>,
    aliases: Arc<super::home_session_alias::HomeSessionAliasCache>,
    scheduler: Arc<crate::scheduler::Scheduler>,
}
#[derive(Clone)]
pub(crate) struct HomeLcpBinding {
    pub(crate) namespace: Arc<str>,
    caller_scope: Arc<str>,
    provider: Arc<str>,
    ttl: Duration,
    route: Option<super::home_session_alias::HomeLcpRoute>,
    pub(crate) fingerprints: Vec<String>,
    pub(crate) minimum: usize,
    pub(crate) tails: Vec<String>,
    pub(crate) environment: String,
    pub(crate) session_id: Arc<str>,
    pub(crate) model: Arc<str>,
    pub(crate) parent_session_id: Option<Arc<str>>,
    pub(crate) keepalive: bool,
    pub(crate) is_fork: bool,
    pub(crate) auth_id: Arc<str>,
    pub(crate) generation: u64,
    pub(crate) cross_account: bool,
}
impl HomeExecution {
    pub(crate) fn canonicalize_session(
        &self,
        caller_scope: &str,
        session: &crate::scheduler::SessionInfo,
        ttl: Duration,
    ) -> Option<super::home_session_alias::HomeSessionBinding> {
        self.aliases.for_session(caller_scope, session, ttl)
    }
    pub(crate) fn canonicalize_parent(
        &self,
        caller_scope: &str,
        parent: &str,
        ttl: Duration,
    ) -> Option<Arc<str>> {
        self.aliases.canonical_parent(caller_scope, parent, ttl)
    }
    pub(crate) fn lcp_provider(
        source_format: &str,
        metadata: &std::collections::BTreeMap<String, Value>,
    ) -> String {
        let explicit = metadata
            .get("session_affinity_provider")
            .or_else(|| metadata.get("forced_provider"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|provider| {
                !provider.is_empty()
                    && !provider.eq_ignore_ascii_case("mixed")
                    && !provider.eq_ignore_ascii_case("home")
            });
        if let Some(provider) = explicit {
            return match provider.to_ascii_lowercase().as_str() {
                "google" | "gemini" => "gemini".into(),
                "codex" | "openai" => "openai".into(),
                "claude" | "anthropic" => "claude".into(),
                _ => provider.to_ascii_lowercase(),
            };
        }
        if source_format.eq_ignore_ascii_case("antigravity") {
            "antigravity".into()
        } else {
            "home".into()
        }
    }
    pub(crate) fn prepare_lcp(
        &self,
        caller_scope: &str,
        session: &mut crate::scheduler::SessionInfo,
        alias_ttl: Duration,
        provider: &str,
        model: &str,
    ) -> Result<Option<HomeLcpBinding>, ExecutionError> {
        if session.explicit
            || session.authoritative_metadata
            || session.count_tokens
            || caller_scope.trim().is_empty()
            || session.turns.is_empty()
        {
            return Ok(None);
        }
        let namespace = self
            .scheduler
            .home_lcp_namespace(provider, model, caller_scope);
        let (fingerprints, minimum, tails, environment) =
            self.scheduler.home_lcp_prepare(&session.turns);
        if minimum == 0 || minimum > fingerprints.len() {
            return Ok(None);
        }
        let now = std::time::Instant::now();
        if session.keepalive {
            let Some(match_result) = self.home_matcher_peek(
                &namespace,
                &fingerprints,
                minimum,
                &tails,
                &environment,
                now,
            ) else {
                return Err(failure(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "auth_not_found",
                    "unbound prompt-cache keepalive",
                ));
            };
            let bound_session_id = if match_result.bound_session_id.is_empty() {
                match_result.session_id.clone()
            } else {
                match_result.bound_session_id.clone()
            };
            let Some(latest) = self
                .scheduler
                .home_lcp_peek_latest(&namespace, &bound_session_id, now)
                .filter(|latest| {
                    !latest.ambiguous
                        && !latest.auth_id.is_empty()
                        && latest.auth_id.as_ref() != "home-pending"
                })
            else {
                return Err(failure(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "auth_not_found",
                    "unbound prompt-cache keepalive",
                ));
            };
            if self
                .canonicalize_session(caller_scope, session, alias_ttl)
                .and_then(|binding| binding.keepalive_auth)
                .is_some_and(|auth_id| auth_id != latest.auth_id)
            {
                return Err(failure(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "session_auth_unavailable",
                    "conflicting Home session bindings",
                ));
            }
            session.session_id = Some(Arc::clone(&bound_session_id));
            session.parent_session_id = None;
            session.preferred_credential = Some(Arc::clone(&latest.auth_id));
            return Ok(Some(HomeLcpBinding {
                namespace,
                caller_scope: Arc::from(caller_scope),
                provider: Arc::from(provider),
                ttl: alias_ttl,
                route: self.aliases.lcp_route(caller_scope, &bound_session_id),
                fingerprints,
                minimum,
                tails,
                environment,
                session_id: bound_session_id,
                model: Arc::from(model),
                parent_session_id: None,
                keepalive: true,
                is_fork: match_result.is_fork,
                auth_id: latest.auth_id,
                generation: latest.generation,
                cross_account: match_result.cross_account || latest.cross_account,
            }));
        }
        let observed_generation = self.scheduler.home_lcp_generation();
        let matched = self
            .scheduler
            .home_lcp_lookup(
                &namespace,
                &fingerprints,
                minimum,
                &tails,
                &environment,
                now,
            )
            .or_else(|| {
                self.scheduler.home_lcp_bind(
                    Arc::clone(&namespace),
                    fingerprints.clone(),
                    minimum,
                    tails.clone(),
                    environment.clone(),
                    Arc::from("home-pending"),
                    None,
                    observed_generation,
                    now,
                )
            });
        let Some(matched) = matched else {
            return Ok(None);
        };
        let bound_session_id = if matched.bound_session_id.is_empty() {
            matched.session_id.clone()
        } else {
            matched.bound_session_id.clone()
        };
        session.session_id = Some(Arc::clone(&matched.session_id));
        session.parent_session_id = matched.parent_session_id.clone();
        session.is_fork = matched.is_fork;
        session.is_compaction = matched.is_compaction;
        session.preferred_credential = (!matched.credential_id.is_empty()
            && matched.credential_id.as_ref() != "home-pending")
            .then(|| Arc::clone(&matched.credential_id));
        Ok(Some(HomeLcpBinding {
            namespace,
            caller_scope: Arc::from(caller_scope),
            provider: Arc::from(provider),
            ttl: alias_ttl,
            route: self.aliases.lcp_route(caller_scope, &bound_session_id),
            fingerprints,
            minimum,
            tails,
            environment,
            session_id: matched.session_id,
            model: Arc::from(model),
            parent_session_id: matched.parent_session_id,
            keepalive: false,
            is_fork: matched.is_fork,
            auth_id: matched.credential_id,
            generation: matched.generation,
            cross_account: matched.cross_account,
        }))
    }
    pub(crate) fn apply_lcp_binding(
        dispatch: &mut DispatchRequest,
        binding: &HomeLcpBinding,
        keepalive: bool,
    ) -> Result<(), ExecutionError> {
        if binding.provider.as_ref() == "home" {
            if let Some(route) = &binding.route {
                if !dispatch.pinned_auth_id.is_empty()
                    && dispatch.pinned_auth_id != route.auth_id.as_ref()
                {
                    return Err(failure(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "session_auth_unavailable",
                        "pinned credential does not match the bound Home session",
                    ));
                }
                if !binding.auth_id.is_empty()
                    && binding.auth_id.as_ref() != "home-pending"
                    && binding.auth_id != route.auth_id
                {
                    return Err(failure(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "session_auth_unavailable",
                        "Home session route does not match its bound credential",
                    ));
                }
                dispatch.pinned_auth_id = route.auth_id.to_string();
            } else if !binding.auth_id.is_empty() && binding.auth_id.as_ref() != "home-pending" {
                return Err(failure(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "session_auth_unavailable",
                    "Home session route could not be verified",
                ));
            }
        }
        if !binding.auth_id.is_empty() && binding.auth_id.as_ref() != "home-pending" {
            if !dispatch.pinned_auth_id.is_empty()
                && dispatch.pinned_auth_id != binding.auth_id.as_ref()
            {
                return Err(failure(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "session_auth_unavailable",
                    "pinned credential does not match the bound Home session",
                ));
            }
            dispatch.pinned_auth_id = binding.auth_id.to_string();
        }
        if !dispatch.pinned_auth_id.is_empty()
            && dispatch
                .excluded_auth_ids
                .as_ref()
                .is_some_and(|excluded| excluded.contains(&dispatch.pinned_auth_id))
        {
            return Err(failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "session_auth_unavailable",
                "bound Home session credential is unavailable",
            ));
        }
        dispatch.session_id = binding.session_id.to_string();
        dispatch.parent_session_id = if keepalive {
            String::new()
        } else {
            binding
                .parent_session_id
                .as_deref()
                .unwrap_or_default()
                .to_owned()
        };
        dispatch.session_aliases.clear();
        Ok(())
    }

    pub(crate) fn validate_lcp_selection(
        &self,
        binding: &HomeLcpBinding,
        credential: &CredentialSnapshot,
    ) -> Result<(), ExecutionError> {
        let provider = credential.provider.trim().to_ascii_lowercase();
        let provider = match provider.as_str() {
            "google" | "gemini" => "gemini",
            "codex" | "openai" => "openai",
            "claude" | "anthropic" => "claude",
            provider => provider,
        };
        let expected = binding
            .route
            .as_ref()
            .map_or(binding.provider.as_ref(), |route| route.provider.as_ref());
        if expected != "home" && expected != provider {
            return Err(failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "session_auth_unavailable",
                "Home session provider changed during dispatch",
            ));
        }
        if binding.provider.as_ref() == "home" {
            let grant = home_lcp_route_grant(credential);
            if binding
                .route
                .as_ref()
                .is_some_and(|route| route.grant.as_ref() != grant)
                || !self.aliases.claim_lcp_route(
                    &binding.caller_scope,
                    &binding.session_id,
                    provider,
                    &credential.id,
                    &grant,
                    binding.ttl,
                )
            {
                return Err(failure(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "session_auth_unavailable",
                    "Home session route changed during dispatch",
                ));
            }
        }
        Ok(())
    }

    fn home_matcher_peek(
        &self,
        namespace: &str,
        fingerprints: &[String],
        minimum: usize,
        tails: &[String],
        environment: &str,
        now: std::time::Instant,
    ) -> Option<crate::scheduler::lcp::PrefixMatch> {
        self.scheduler
            .home_lcp_peek(namespace, fingerprints, minimum, tails, environment, now)
    }

    pub(crate) fn pin_keepalive_auth(
        dispatch: &mut DispatchRequest,
        auth: &str,
    ) -> Result<(), ExecutionError> {
        if auth.is_empty()
            || (!dispatch.pinned_auth_id.is_empty() && dispatch.pinned_auth_id != auth)
        {
            return Err(failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "auth_not_found",
                "unbound prompt-cache keepalive",
            ));
        }
        dispatch.pinned_auth_id = auth.to_owned();
        dispatch.parent_session_id.clear();
        dispatch.session_aliases.clear();
        Ok(())
    }
    pub(crate) fn pin_keepalive(
        dispatch: &mut DispatchRequest,
        binding: Option<&super::home_session_alias::HomeSessionBinding>,
    ) -> Result<(), ExecutionError> {
        let auth = binding
            .and_then(|binding| binding.keepalive_auth.as_deref())
            .ok_or_else(|| {
                failure(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "auth_not_found",
                    "unbound prompt-cache keepalive",
                )
            })?;
        Self::pin_keepalive_auth(dispatch, auth)
    }
}

#[derive(Default)]
pub(crate) struct HomeSelectedSession {
    pub(crate) session_id: Option<Arc<str>>,
    pub(crate) parent_session_id: Option<Arc<str>>,
    node_kind: Arc<str>,
    is_fork: bool,
    is_compaction: bool,
    pub(crate) cross_account: bool,
    lcp_session_id: Option<Arc<str>>,
    lcp_generation: Option<u64>,
}

impl HomeSelectedSession {
    pub(crate) fn prepare(
        dispatch: &mut DispatchRequest,
        session: &crate::scheduler::SessionInfo,
        request: &super::ExecutionRequest,
        context: &RequestContext,
        lcp: Option<&HomeLcpBinding>,
    ) -> Self {
        let (is_fork, is_compaction, node_kind) = if session.keepalive {
            dispatch.parent_session_id.clear();
            dispatch.session_aliases.clear();
            (false, false, "")
        } else if lcp.is_some() {
            (
                session.is_fork,
                session.is_compaction,
                if session.is_fork {
                    "fork"
                } else if session.is_compaction {
                    "compaction"
                } else {
                    ""
                },
            )
        } else {
            let is_fork = session.is_fork
                || context.client_metadata.is_fork
                || request.metadata.get("is_fork").and_then(Value::as_bool) == Some(true);
            let is_compaction = session.is_compaction
                || context.client_metadata.is_compaction
                || request
                    .metadata
                    .get("is_compaction")
                    .and_then(Value::as_bool)
                    == Some(true);
            let node_kind = if is_fork {
                "fork"
            } else if is_compaction {
                "compaction"
            } else {
                request
                    .metadata
                    .get("node_kind")
                    .and_then(Value::as_str)
                    .unwrap_or(&context.client_metadata.node_kind)
                    .trim()
            };
            (is_fork, is_compaction, node_kind)
        };
        dispatch
            .headers
            .retain(|name, _| !name.eq_ignore_ascii_case("x-node-kind"));
        if !node_kind.is_empty() {
            dispatch
                .headers
                .insert("x-node-kind".into(), node_kind.into());
        }
        dispatch.normalize();
        Self {
            session_id: (!dispatch.session_id.is_empty())
                .then(|| Arc::from(dispatch.session_id.as_str())),
            parent_session_id: (!dispatch.parent_session_id.is_empty()
                && dispatch.parent_session_id != dispatch.session_id)
                .then(|| Arc::from(dispatch.parent_session_id.as_str())),
            node_kind: Arc::from(node_kind),
            is_fork,
            is_compaction,
            cross_account: lcp.is_some_and(|binding| binding.cross_account)
                || request
                    .metadata
                    .get("cross_account_failover")
                    .and_then(Value::as_bool)
                    == Some(true),
            lcp_session_id: lcp.map(|binding| binding.session_id.clone()),
            lcp_generation: lcp
                .filter(|binding| !binding.keepalive && binding.generation > 0)
                .map(|binding| binding.generation),
        }
    }

    pub(crate) fn apply_context(&self, context: &mut RequestContext) {
        if self.session_id.is_some() {
            context.session_id = self.session_id.clone();
            context.parent_session_id = self.parent_session_id.clone();
        }
        context.client_metadata.node_kind = self.node_kind.clone();
        context.client_metadata.is_fork = self.is_fork;
        context.client_metadata.is_compaction = self.is_compaction;
    }

    pub(crate) fn apply(
        &self,
        request: &mut super::ExecutionRequest,
        context: &mut RequestContext,
    ) {
        self.apply_context(context);
        if let Some(session_id) = &self.session_id {
            request
                .metadata
                .insert("canonical_session_id".into(), json!(session_id));
            request.metadata.remove("parent_session_id");
            if let Some(parent) = &self.parent_session_id {
                request
                    .metadata
                    .insert("parent_session_id".into(), json!(parent));
            }
        }
        for (key, value) in [
            ("is_fork", self.is_fork),
            ("is_compaction", self.is_compaction),
        ] {
            request.metadata.remove(key);
            if value {
                request.metadata.insert(key.into(), json!(true));
            }
        }
        request.metadata.remove("node_kind");
        if !self.node_kind.is_empty() {
            request
                .metadata
                .insert("node_kind".into(), json!(self.node_kind));
        }
        if let Some(session_id) = &self.lcp_session_id {
            request
                .metadata
                .insert("lcp_affinity_session_id".into(), json!(session_id));
            request.metadata.remove("lcp_access_generation");
            if let Some(generation) = self.lcp_generation {
                request
                    .metadata
                    .insert("lcp_access_generation".into(), json!(generation));
            }
        }
        if self.cross_account {
            request
                .metadata
                .insert("cross_account_failover".into(), json!(true));
        }
    }
}

pub(crate) struct HomeGrant {
    pub(crate) selected_session: HomeSelectedSession,
    pub(crate) home: Arc<HomeExecution>,
    tuple: Option<Concurrency>,
    pub(crate) selection_id: String,
    pub(crate) selection: Value,
    pub(crate) client_identity: String,
    session_binding: Mutex<Option<(super::home_session_alias::HomeSessionBinding, Arc<str>)>>,
    lcp_binding: Mutex<Option<(HomeLcpBinding, Arc<str>)>>,
    completion: Mutex<Option<crate::home::HomeExecutionGuard>>,
    release: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
}

pub(crate) struct HomeSelection {
    pub credential: Arc<CredentialSnapshot>,
    pub model: Arc<str>,
    pub executor_plugin: String,
    pub request_retry: Option<u32>,
    pub grant: HomeGrant,
}

#[derive(Deserialize)]
struct Concurrency {
    accounted: bool,
    credential_id: String,
    model: String,
}

pub(crate) fn decode_home_dispatch_error(error: &Value) -> ExecutionError {
    // Go's typed error envelope accepts null zero values, but rejects mismatched field types.
    let malformed = || {
        failure(
            StatusCode::BAD_GATEWAY,
            "invalid_auth",
            "home returned malformed error payload",
        )
    };
    if !error.is_object()
        || ["type", "code", "message"].iter().any(|key| {
            error
                .get(*key)
                .is_some_and(|value| !value.is_null() && !value.is_string())
        })
        || error
            .get("retryable")
            .is_some_and(|value| !value.is_null() && !value.is_boolean())
        || ["retry_after_ms", "request_retry"].iter().any(|key| {
            error
                .get(*key)
                .is_some_and(|value| !value.is_null() && value.as_i64().is_none())
        })
    {
        return malformed();
    }
    let code = error
        .get("type")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|code| !code.is_empty())
        .or_else(|| {
            error
                .get("code")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|code| !code.is_empty())
        });
    let Some(code) = code else {
        return malformed();
    };
    let message = error
        .get("message")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|message| !message.is_empty())
        .unwrap_or("home returned error");
    if code == "scheduler_rejected" {
        let code = error
            .get("code")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|code| !code.is_empty())
            .unwrap_or("auth_unavailable");
        let mut result = failure(StatusCode::SERVICE_UNAVAILABLE, code, message);
        result.home_scheduler_rejected = true;
        return result;
    }
    let normalized = code.to_ascii_lowercase();
    let status = match normalized.as_str() {
        "model_not_found" => StatusCode::NOT_FOUND,
        "authentication_error" | "unauthorized" | "no_credentials" | "invalid_credential" => {
            StatusCode::UNAUTHORIZED
        }
        "user_credits_insufficient" => StatusCode::PAYMENT_REQUIRED,
        "model_cooldown"
        | "credential_concurrency_exceeded"
        | "credential_model_concurrency_exceeded"
        | "user_period_limit_exceeded" => StatusCode::TOO_MANY_REQUESTS,
        "auth_not_found"
        | "auth_unavailable"
        | "refresh_temporarily_unavailable"
        | "home_unavailable"
        | "concurrency_protocol_required"
        | "concurrency_tracker_unavailable"
        | "concurrency_node_unavailable" => StatusCode::SERVICE_UNAVAILABLE,
        _ => StatusCode::BAD_GATEWAY,
    };
    let mut result = failure(status, code, message);
    result.request_scoped = matches!(
        normalized.as_str(),
        "credential_concurrency_exceeded" | "credential_model_concurrency_exceeded"
    );
    if matches!(
        normalized.as_str(),
        "model_cooldown"
            | "credential_concurrency_exceeded"
            | "credential_model_concurrency_exceeded"
    ) {
        result.retry_after = error
            .get("retry_after_ms")
            .and_then(Value::as_u64)
            .filter(|ms| *ms > 0)
            .map(Duration::from_millis);
    }
    if normalized == "model_cooldown" {
        result.home_request_retry = error
            .get("request_retry")
            .and_then(Value::as_u64)
            .map(|limit| limit.min(u64::from(u32::MAX)) as u32);
    }
    result
}

impl HomeExecution {
    pub fn new(
        client: Arc<HomeClient>,
        releases: Arc<ReleaseFlusher>,
        usage: Arc<HomeUsageQueue>,
        aliases: Arc<super::home_session_alias::HomeSessionAliasCache>,
        scheduler: Arc<crate::scheduler::Scheduler>,
    ) -> Arc<Self> {
        Arc::new(Self {
            client,
            releases,
            usage,
            aliases,
            scheduler,
        })
    }

    pub(crate) fn producer(
        self: &Arc<Self>,
        cancel: &CancellationToken,
    ) -> Result<HomeGrant, ExecutionError> {
        let completion = self.client.track_execution(cancel).map_err(|error| {
            failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "home_unavailable",
                &error.to_string(),
            )
        })?;
        self.usage.active.fetch_add(1, Ordering::AcqRel);
        Ok(HomeGrant {
            selected_session: HomeSelectedSession::default(),
            home: self.clone(),
            tuple: None,
            selection_id: String::new(),
            selection: Value::Null,
            client_identity: String::new(),
            session_binding: Mutex::new(None),
            lcp_binding: Mutex::new(None),
            completion: Mutex::new(Some(completion)),
            release: Mutex::new(None),
        })
    }

    pub async fn dispatch(
        self: &Arc<Self>,
        request: &DispatchRequest,
        cancel: &CancellationToken,
    ) -> Result<HomeSelection, ExecutionError> {
        if !request.pinned_auth_id.is_empty()
            && request
                .excluded_auth_ids
                .as_ref()
                .is_some_and(|excluded| excluded.contains(&request.pinned_auth_id))
        {
            return Err(failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "auth_not_found",
                "pinned auth is unavailable in the current retry round",
            ));
        }
        let _pending = self.client.pending_dispatch();
        let mut grant = self.producer(cancel)?;
        if !self.client.heartbeat_ok() {
            return Err(failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "home_unavailable",
                "Home control center unavailable",
            ));
        }
        let raw = self
            .client
            .dispatch(request, cancel)
            .await
            .map_err(|error| {
                failure(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "home_unavailable",
                    &error.to_string(),
                )
            })?;
        let value: Value =
            serde_json::from_slice(&raw).map_err(|_| self.invalid("Home returned invalid JSON"))?;
        let tuple = value
            .get("concurrency")
            .map(|value| {
                let tuple: Concurrency = serde_json::from_value(value.clone())
                    .map_err(|_| self.invalid("Home returned invalid concurrency"))?;
                if !tuple.accounted
                    || tuple.credential_id.is_empty()
                    || tuple.credential_id.trim() != tuple.credential_id
                    || tuple.credential_id.len() > 256
                    || tuple.model.is_empty()
                    || tuple.model.len() > 256
                    || canonical_model(&tuple.model) != tuple.model
                {
                    return Err(self.invalid("Home returned invalid concurrency"));
                }
                Ok(tuple)
            })
            .transpose()?;
        grant.tuple = tuple;
        grant.selection_id = value
            .get("selection_id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .into();
        grant.selection = value
            .get("home_selection")
            .filter(|selection| selection.is_object())
            .cloned()
            .unwrap_or_else(|| json!({"reused":false,"model":request.model}));
        grant.client_identity = value
            .get("user_api_key")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        if let Some(error) = value.get("error") {
            if grant.tuple.is_some() {
                return Err(self.invalid("Home returned accounted concurrency with an error"));
            }
            return Err(decode_home_dispatch_error(error));
        }
        let mut credential: CredentialSnapshot =
            serde_json::from_value(value.get("auth").unwrap_or(&value).clone()).map_err(|_| {
                failure(
                    StatusCode::BAD_GATEWAY,
                    "invalid_auth",
                    "Home returned invalid auth",
                )
            })?;
        let executor_plugin = value
            .get("executor_plugin")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        if !executor_plugin.is_empty()
            && value
                .get("model")
                .and_then(Value::as_str)
                .is_none_or(|model| model.trim().is_empty())
        {
            return Err(failure(
                StatusCode::BAD_GATEWAY,
                "invalid_auth",
                "home plugin dispatch requires an enabled auth and an upstream model",
            ));
        }
        let model = value
            .get("model")
            .and_then(Value::as_str)
            .filter(|model| !model.trim().is_empty())
            .unwrap_or(&request.model)
            .trim();
        if let Some(tuple) = &grant.tuple {
            if tuple.credential_id != credential.id.as_ref()
                || value.get("auth_index").and_then(Value::as_str)
                    != Some(tuple.credential_id.as_str())
                || tuple.model != canonical_model(model)
            {
                return Err(
                    self.invalid("Home concurrency identity/model does not match dispatched auth")
                );
            }
        }
        if credential.id.is_empty()
            || credential.provider.is_empty()
            || credential.disabled
            || credential.status.eq_ignore_ascii_case("disabled")
        {
            return Err(failure(
                StatusCode::BAD_GATEWAY,
                "invalid_auth",
                "Home returned invalid auth identity",
            ));
        }
        if !request.pinned_auth_id.is_empty() && request.pinned_auth_id != credential.id.as_ref() {
            return Err(failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "auth_not_found",
                "home returned an auth that does not match the pinned credential",
            ));
        }
        if let Some(index) = value.get("auth_index").and_then(Value::as_str) {
            credential.auth_index = Arc::from(index);
        }
        if let Some(catalog) = value.get("copilot_catalog") {
            credential
                .metadata
                .insert("copilot_catalog".into(), catalog.clone());
        }
        if let Some(info) = value.get("model_info") {
            credential
                .metadata
                .insert("home_model_info".into(), info.clone());
        }
        if let Some(upstream) = value
            .get("model")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|model| !model.is_empty())
        {
            credential
                .attributes
                .insert("home_upstream_model".into(), upstream.into());
        }
        if value.get("force_mapping").and_then(Value::as_bool) == Some(true)
            && let Some(alias) = value
                .get("original_alias")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|alias| !alias.is_empty())
        {
            credential
                .attributes
                .insert("home_force_mapping".into(), "true".into());
            credential
                .attributes
                .insert("home_original_alias".into(), alias.into());
        }
        credential.ensure_index();
        Ok(HomeSelection {
            credential: Arc::new(credential),
            request_retry: value
                .get("request_retry")
                .and_then(Value::as_u64)
                .map(|limit| limit.min(u64::from(u32::MAX)) as u32),
            model: Arc::from(model),
            grant,
            executor_plugin: executor_plugin.to_owned(),
        })
    }

    fn invalid(&self, message: &str) -> ExecutionError {
        self.client.abort_ambiguous();
        failure(StatusCode::BAD_GATEWAY, "invalid_home_concurrency", message)
    }
}

impl HomeGrant {
    pub(crate) fn active(&self) -> bool {
        self.completion
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_some()
    }
    pub(crate) fn bind_session(
        &self,
        mut binding: super::home_session_alias::HomeSessionBinding,
        model: Arc<str>,
    ) {
        binding.cross_account |= self.selected_session.cross_account;
        *self
            .session_binding
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = Some((binding, model));
    }
    pub(crate) fn bind_lcp_session(&self, binding: HomeLcpBinding, auth_id: Arc<str>) {
        *self
            .lcp_binding
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = Some((binding, auth_id));
    }
    fn record_lcp_result(
        &self,
        binding: &HomeLcpBinding,
        auth_id: &str,
        outcome: &super::AttemptOutcome,
    ) {
        if outcome.count_tokens || binding.keepalive {
            return;
        }
        let now = std::time::Instant::now();
        if outcome.success {
            let touched = self.home.scheduler.home_lcp_touch(
                Arc::clone(&binding.namespace),
                &binding.fingerprints,
                binding.minimum,
                &binding.tails,
                &binding.environment,
                Arc::from(auth_id),
                Some(Arc::clone(&binding.session_id)),
                binding.generation,
                now,
            );
            if touched && self.selected_session.cross_account {
                self.home.scheduler.home_lcp_mark_cross_account(
                    &binding.namespace,
                    &binding.fingerprints,
                    &binding.session_id,
                );
            }
            return;
        }
        let rebind = self.home.scheduler.affinity_rebind_policy(&binding.model);
        if !super::home_session_alias::should_rebind_result(outcome, rebind) {
            return;
        }
        if !self.home.scheduler.home_lcp_remove(
            &binding.namespace,
            &binding.fingerprints,
            auth_id,
            binding.generation,
        ) && !binding.is_fork
        {
            let _ = self.home.scheduler.home_lcp_unbind_before(
                &binding.namespace,
                &binding.session_id,
                auth_id,
                binding.generation,
            );
        }
    }

    pub(crate) fn record_session_result(
        &self,
        auth_id: &str,
        provider: &str,
        outcome: &super::AttemptOutcome,
    ) {
        if let Some((binding, selected_auth)) = self
            .lcp_binding
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
        {
            if selected_auth.as_ref() == auth_id {
                self.record_lcp_result(&binding, auth_id, outcome);
            }
        }
        let Some((binding, model)) = self
            .session_binding
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
        else {
            return;
        };
        self.home.aliases.record_result(
            &binding,
            auth_id,
            provider,
            outcome,
            self.home.scheduler.affinity_rebind_policy(&model),
        );
    }
    pub(crate) fn complete(&self) {
        let mut completion = self.completion.lock().unwrap_or_else(|e| e.into_inner());
        let Some(completed) = completion.take() else {
            return;
        };
        if let Some(tuple) = &self.tuple {
            match self
                .home
                .releases
                .record_release(tuple.credential_id.clone(), tuple.model.clone())
            {
                Ok(ticket) => {
                    *self.release.lock().unwrap_or_else(|e| e.into_inner()) = Some(ticket)
                }
                Err(error) => {
                    self.home.client.abort_ambiguous();
                    tracing::error!(%error, "Home release could not be queued");
                }
            }
        }
        self.home.usage.active.fetch_sub(1, Ordering::AcqRel);
        self.home.usage.notify.notify_one();
        drop(completed);
    }

    pub(crate) async fn wait_release(
        &self,
        bound: Duration,
        cancel: &CancellationToken,
    ) -> Result<(), ExecutionError> {
        self.complete();
        let ticket = self
            .release
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        let Some(ticket) = ticket else {
            return Ok(());
        };
        let result = tokio::select! {
            _ = cancel.cancelled() => return Err(failure(StatusCode::REQUEST_TIMEOUT, "request_canceled", "Request canceled")),
            result = tokio::time::timeout(bound, ticket) => result,
        };
        if matches!(result, Ok(Ok(()))) {
            Ok(())
        } else {
            Err(failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "home_unavailable",
                "Home did not acknowledge credential release",
            ))
        }
    }

    pub(crate) fn publish(
        &self,
        records: &[crate::plugin::services::UsageRecord],
        statistics_enabled: bool,
    ) {
        self.home.usage.enqueue(
            records
                .iter()
                .filter(|record| {
                    crate::runtime::usage_publication::queue_enabled(record, statistics_enabled)
                })
                .map(|record| {
                    Bytes::from(
                        serde_json::to_vec(&crate::runtime::usage_publication::queue_record(
                            record,
                        ))
                        .expect("usage JSON is serializable"),
                    )
                }),
        );
        self.home.usage.notify.notify_one();
    }
}

impl Drop for HomeGrant {
    fn drop(&mut self) {
        self.complete();
    }
}

pub(super) fn canonical_model(model: &str) -> String {
    let model = model
        .trim_matches(|c: char| c.is_ascii_whitespace())
        .to_ascii_lowercase();
    let parsed = thinking::parse_suffix(&model);
    if let Some(suffix) = parsed.value {
        let recognized = matches!(
            suffix,
            "none" | "auto" | "minimal" | "low" | "medium" | "high" | "xhigh" | "max" | "-1"
        ) || suffix.parse::<u32>().is_ok_and(|n| n <= i32::MAX as u32);
        if recognized {
            return parsed.model.trim().to_owned();
        }
    }
    model
}

fn home_lcp_route_grant(credential: &CredentialSnapshot) -> String {
    use sha2::{Digest, Sha256};
    if !credential.provider.eq_ignore_ascii_case("antigravity") {
        return String::new();
    }
    if let Some(scope) = credential
        .attributes
        .get("antigravity_model_enum_scope")
        .map(|scope| scope.trim())
        .filter(|scope| !scope.is_empty())
    {
        return format!("home:{scope}");
    }
    for (prefix, keys) in [
        ("refresh:", ["refresh_token", "refreshToken"]),
        ("access:", ["access_token", "accessToken"]),
    ] {
        for nested in [false, true] {
            for key in keys {
                let value = if nested {
                    credential
                        .metadata
                        .get("token")
                        .and_then(|token| token.get(key))
                        .and_then(Value::as_str)
                } else {
                    credential.metadata.get(key).and_then(Value::as_str)
                };
                if let Some(value) = value.map(str::trim).filter(|value| !value.is_empty()) {
                    let mut hash = Sha256::new();
                    hash.update(prefix.as_bytes());
                    hash.update(value.as_bytes());
                    return format!("{:x}", hash.finalize());
                }
            }
        }
    }
    String::new()
}

#[cfg(test)]
mod tests {
    use super::canonical_model;
    #[test]
    fn route_grant_uses_registration_or_domain_separated_tokens() {
        use super::*;
        use sha2::{Digest, Sha256};
        let mut credential = CredentialSnapshot {
            provider: Arc::from("antigravity"),
            ..Default::default()
        };
        credential.metadata.insert(
            "token".into(),
            json!({"refreshToken":" refresh ","accessToken":"access"}),
        );
        assert_eq!(
            home_lcp_route_grant(&credential),
            format!("{:x}", Sha256::digest(b"refresh:refresh"))
        );
        credential
            .metadata
            .insert("refresh_token".into(), json!(" primary "));
        assert_eq!(
            home_lcp_route_grant(&credential),
            format!("{:x}", Sha256::digest(b"refresh:primary"))
        );
        credential.metadata.remove("refresh_token");
        credential.metadata.remove("token");
        credential
            .metadata
            .insert("accessToken".into(), json!(" access "));
        assert_eq!(
            home_lcp_route_grant(&credential),
            format!("{:x}", Sha256::digest(b"access:access"))
        );
        credential.attributes.insert(
            "antigravity_model_enum_scope".into(),
            " registration ".into(),
        );
        assert_eq!(home_lcp_route_grant(&credential), "home:registration");
    }
    #[test]
    fn concurrency_keys_match_the_pinned_home_contract() {
        assert_eq!(canonical_model(" GPT-5 (HIGH) "), "gpt-5");
        assert_eq!(canonical_model("M(-1)"), "m");
        assert_eq!(canonical_model("M(2147483648)"), "m(2147483648)");
        assert_eq!(canonical_model("M(custom)"), "m(custom)");
    }
    #[test]
    fn home_dispatch_errors_preserve_remote_status_and_retry_contract() {
        use super::*;
        let error = decode_home_dispatch_error(
            &json!({"type":" MODEL_COOLDOWN ","message":" wait ","retry_after_ms":125,"request_retry":3}),
        );
        assert_eq!(error.status, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(error.message.as_ref(), "wait");
        assert_eq!(error.retry_after, Some(Duration::from_millis(125)));
        assert_eq!(error.home_request_retry, Some(3));
        let error = decode_home_dispatch_error(&json!({"type":" ","code":" model_not_found "}));
        assert_eq!(error.status, StatusCode::NOT_FOUND);
        assert_eq!(error.message.as_ref(), "home returned error");
        let error = decode_home_dispatch_error(
            &json!({"type":"scheduler_rejected","code":" auth_unavailable "}),
        );
        assert!(error.home_scheduler_rejected);
        assert_eq!(error.status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            decode_home_dispatch_error(&json!({"type":"future_error"})).status,
            StatusCode::BAD_GATEWAY
        );
        for envelope in [
            Value::Null,
            json!({}),
            json!({"type":17}),
            json!({"type":"model_cooldown","request_retry":"3"}),
        ] {
            let error = decode_home_dispatch_error(&envelope);
            assert_eq!(error.status, StatusCode::BAD_GATEWAY);
            assert_eq!(
                error.message.as_ref(),
                "home returned malformed error payload"
            );
        }
    }
    fn usage_queue() -> std::sync::Arc<super::HomeUsageQueue> {
        use super::*;
        let config =
            Arc::new(Config::parse_yaml(b"redis-usage-queue-retention-seconds: 5\n").unwrap());
        Arc::new(HomeUsageQueue::new(Arc::new(RwLock::new(config))))
    }

    #[tokio::test(start_paused = true)]
    async fn home_usage_reloads_retention_and_retries_the_unsent_tail_behind_newer_records() {
        use super::*;
        use crate::{home::HomeConfig, transport::Transport};
        use tokio::time::advance;

        let queue = usage_queue();
        queue.enqueue([Bytes::from_static(b"expired-on-pop")]);
        advance(Duration::from_secs(1)).await;
        queue.enqueue((0..65).map(|i| Bytes::from(i.to_string())));
        advance(Duration::from_secs(4)).await;
        *queue.config.write().unwrap() =
            Arc::new(Config::parse_yaml(b"redis-usage-queue-retention-seconds: 4\n").unwrap());
        let mut batch = queue.pop_batch().into_iter();
        assert_eq!(batch.len(), 64);
        assert_eq!(batch.next().unwrap(), "0");
        queue.enqueue([Bytes::from_static(b"newer")]);
        let client = HomeClient::new(
            HomeConfig::new("127.0.0.1:1".into()),
            Arc::new(Transport::new(Default::default()).unwrap()),
        );
        client.fence_dispatch();
        assert!(matches!(
            queue.flush(&client, batch, false).await,
            Err(crate::home::HomeError::Fenced)
        ));
        advance(Duration::from_secs(4)).await;
        let mut retried = queue.pop_batch().into_iter();
        assert_eq!(retried.next().unwrap(), "newer");
        for i in 1..64 {
            assert_eq!(retried.next().unwrap(), i.to_string().as_str());
        }
        assert!(queue.pop_batch().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn home_usage_prunes_on_enqueue_and_ignores_expired_records_at_shutdown() {
        use super::*;
        let queue = usage_queue();
        queue.enqueue([Bytes::from_static(b"expired")]);
        tokio::time::advance(Duration::from_secs(6)).await;
        queue.enqueue([Bytes::from_static(b"fresh")]);
        *queue.config.write().unwrap() =
            Arc::new(Config::parse_yaml(b"redis-usage-queue-retention-seconds: 0\n").unwrap());
        assert_eq!(queue.pop_batch(), [Bytes::from_static(b"fresh")]);

        queue.enqueue([Bytes::from_static(b"detached")]);
        tokio::time::advance(Duration::from_secs(61)).await;
        let tasks = crate::runtime::RuntimeTasks::default();
        queue.start(&tasks);
        tasks.shutdown().await.unwrap();
        assert!(queue.pop_batch().is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn home_usage_resends_on_the_new_ready_lifetime_without_joining_the_service() {
        use super::*;
        use crate::{
            home::{
                HomeConfig,
                resp::{Connection, Frame},
            },
            runtime::RuntimeTasks,
            transport::Transport,
        };
        use tokio::{
            io::AsyncWriteExt,
            net::TcpListener,
            sync::{mpsc, oneshot},
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let (pushed, mut received) = mpsc::unbounded_channel();
        let stop = CancellationToken::new();
        let peer_stop = stop.clone();
        let failed = Arc::new(AtomicBool::new(false));
        let fail = failed.clone();
        let peer = tokio::spawn(async move {
            let mut connections = tokio::task::JoinSet::new();
            loop {
                let socket = tokio::select! {_=peer_stop.cancelled()=>break,socket=listener.accept()=>socket.unwrap().0};
                let pushed = pushed.clone();
                let failed = fail.clone();
                let stop = peer_stop.clone();
                connections.spawn(async move {let mut connection=Connection::new(socket);loop {
                    let frame=tokio::select!{_=stop.cancelled()=>return,frame=connection.receive()=>match frame{Ok(frame)=>frame,Err(_)=>return}};
                    let Frame::Array(Some(args))=frame else{panic!()};let args:Vec<_>=args.into_iter().map(|v|v.bytes().unwrap().unwrap()).collect();
                    match args[0].as_ref(){
                        b"GET"=>connection.stream.write_all(b"$11\r\nport: 8317\n\r\n").await.unwrap(),
                        b"PING"=>connection.stream.write_all(b"+PONG\r\n").await.unwrap(),
                        b"SUBSCRIBE"=>connection.stream.write_all(b"*3\r\n$9\r\nsubscribe\r\n$6\r\nconfig\r\n:1\r\n").await.unwrap(),
                        b"LPUSH"=>{let first=!failed.swap(true,Ordering::AcqRel);pushed.send((first,args[2].clone())).unwrap();connection.stream.write_all(if first{b"-ERR unavailable\r\n"}else{b":1\r\n"}).await.unwrap();},
                        _=>panic!("unexpected {args:?}")
                    }
                }});
            }
            connections.abort_all();
            while connections.join_next().await.is_some() {}
        });
        let mut settings = HomeConfig::new(address);
        settings.cluster_discovery = false;
        let first = HomeClient::new(
            settings,
            Arc::new(Transport::new(Default::default()).unwrap()),
        );
        let first_cancel = CancellationToken::new();
        let (ready, ready_rx) = oneshot::channel();
        let first_subscription = tokio::spawn(first.clone().run_subscription(
            first_cancel.clone(),
            |_| async { Ok(()) },
            || {
                let _ = ready.send(());
            },
        ));
        ready_rx.await.unwrap();
        let tasks = RuntimeTasks::default();
        let queue = usage_queue();
        queue.bind(Some(first.clone()));
        let record=Bytes::from_static(b"{\"home_selection\":{\"selection_id\":\"original\",\"credential_id\":\"old-credential\"}}");
        let later = Bytes::from_static(b"{\"home_selection\":{\"selection_id\":\"later\"}}");
        queue.enqueue([record.clone(), later.clone()]);
        queue.start(&tasks);
        assert_eq!(received.recv().await.unwrap(), (true, record.clone()));
        first_cancel.cancel();
        first_subscription.await.unwrap().unwrap();
        queue.bind(None);
        first.close();
        tasks.join().await.unwrap();
        assert!(!tasks.cancel.is_cancelled());
        let second = first.new_lifetime(None);
        let second_cancel = CancellationToken::new();
        let (ready, ready_rx) = oneshot::channel();
        let second_subscription = tokio::spawn(second.clone().run_subscription(
            second_cancel.clone(),
            |_| async { Ok(()) },
            || {
                let _ = ready.send(());
            },
        ));
        ready_rx.await.unwrap();
        queue.bind(Some(second));
        assert_eq!(received.recv().await.unwrap(), (false, record));
        assert_eq!(received.recv().await.unwrap(), (false, later));
        tasks.shutdown().await.unwrap();
        second_cancel.cancel();
        second_subscription.await.unwrap().unwrap();
        stop.cancel();
        peer.await.unwrap();
    }
    #[tokio::test]
    async fn home_usage_shutdown_reports_undelivered_records_once() {
        use super::*;
        let tasks = crate::runtime::RuntimeTasks::default();
        let queue = usage_queue();
        queue.enqueue([Bytes::from_static(b"retained")]);
        queue.start(&tasks);
        let first = tasks.shutdown().await.unwrap_err().to_string();
        assert!(first.contains("Home usage remains queued"));
        assert_eq!(tasks.shutdown().await.unwrap_err().to_string(), first);
        assert_eq!(queue.pop_batch(), [Bytes::from_static(b"retained")]);
    }

    #[tokio::test]
    async fn lcp_preparation_preserves_authoritative_metadata() {
        use super::*;
        use crate::{
            home::HomeConfig,
            scheduler::{Scheduler, SessionInput, resolve_session},
            transport::Transport,
        };

        let client = HomeClient::new(
            HomeConfig::new("127.0.0.1:1".into()),
            Arc::new(Transport::new(Default::default()).unwrap()),
        );
        let scheduler = Arc::new(Scheduler::new(crate::scheduler::SchedulerConfig {
            affinity: crate::scheduler::AffinityConfig {
                enabled: true,
                ..Default::default()
            },
            ..Default::default()
        }));
        let home = HomeExecution::new(
            client.clone(),
            ReleaseFlusher::new(client, Duration::from_secs(1), Duration::from_secs(5)),
            usage_queue(),
            Arc::default(),
            scheduler,
        );
        let headers = http::HeaderMap::new();
        let body = br#"{"messages":[{"role":"system","content":"system"},{"role":"user","content":"hello"}]}"#;
        let ttl = Duration::from_secs(60);
        for key in [
            Some("canonical_session_id"),
            Some("lcp_affinity_session_id"),
            Some("derived_session_id"),
            None,
        ] {
            let mut metadata = std::collections::BTreeMap::new();
            if let Some(key) = key {
                metadata.insert(key.into(), json!("session:authoritative"));
            }
            let mut session = resolve_session(SessionInput {
                headers: &headers,
                body,
                metadata: &metadata,
                format: "openai",
                count_tokens: false,
            });
            let original = session.session_id.clone().unwrap();
            let binding = home
                .prepare_lcp("caller", &mut session, ttl, "home", "model")
                .unwrap();
            if matches!(
                key,
                Some("canonical_session_id" | "lcp_affinity_session_id")
            ) {
                assert!(binding.is_none(), "{key:?}");
                assert_eq!(original.as_ref(), "session:authoritative");
                assert_eq!(session.session_id.as_ref(), Some(&original));
            } else {
                let binding = binding.unwrap();
                assert_ne!(session.session_id.as_ref(), Some(&original));
                assert_eq!(session.session_id.as_ref(), Some(&binding.session_id));
                assert!(
                    home.prepare_lcp("caller", &mut session, ttl, "home", "model")
                        .unwrap()
                        .is_some()
                );
            }
        }
    }

    #[tokio::test]
    async fn lcp_success_establishes_keepalive_authority_without_refreshing_it() {
        use super::*;
        use crate::{
            home::HomeConfig,
            scheduler::{Scheduler, SessionInfo, lcp::CanonicalTurn},
            transport::Transport,
        };

        let client = HomeClient::new(
            HomeConfig::new("127.0.0.1:1".into()),
            Arc::new(Transport::new(Default::default()).unwrap()),
        );
        let scheduler = Arc::new(Scheduler::new(crate::scheduler::SchedulerConfig {
            affinity: crate::scheduler::AffinityConfig {
                enabled: true,
                ..Default::default()
            },
            ..Default::default()
        }));
        let home = HomeExecution::new(
            client.clone(),
            ReleaseFlusher::new(client, Duration::from_secs(1), Duration::from_secs(5)),
            usage_queue(),
            Arc::default(),
            scheduler.clone(),
        );
        let mut session = SessionInfo {
            turns: vec![CanonicalTurn {
                role: "user".into(),
                parts: vec![],
            }],
            ..Default::default()
        };
        let ttl = Duration::from_secs(60);
        let binding = home
            .prepare_lcp("caller", &mut session, ttl, "home", "model")
            .unwrap()
            .unwrap();
        let mut dispatch = DispatchRequest::new("model".into());
        HomeExecution::apply_lcp_binding(&mut dispatch, &binding, false).unwrap();
        assert_eq!(dispatch.session_id, binding.session_id.as_ref());
        home.validate_lcp_selection(
            &binding,
            &CredentialSnapshot {
                id: Arc::from("account"),
                provider: Arc::from("antigravity"),
                ..Default::default()
            },
        )
        .unwrap();
        let grant = HomeGrant {
            selected_session: HomeSelectedSession {
                cross_account: true,
                ..Default::default()
            },
            home: home.clone(),
            tuple: None,
            selection_id: String::new(),
            selection: Value::Null,
            client_identity: String::new(),
            session_binding: Mutex::new(None),
            lcp_binding: Mutex::new(None),
            completion: Mutex::new(None),
            release: Mutex::new(None),
        };
        let mut peer_turns = session.turns.clone();
        peer_turns.push(CanonicalTurn {
            role: "assistant".into(),
            parts: vec![],
        });
        let (peer_fingerprints, peer_minimum, peer_tails, peer_environment) =
            scheduler.home_lcp_prepare(&peer_turns);
        let peer_binding = scheduler
            .home_lcp_bind(
                Arc::clone(&binding.namespace),
                peer_fingerprints.clone(),
                peer_minimum,
                peer_tails.clone(),
                peer_environment.clone(),
                Arc::from("home-pending"),
                Some(Arc::clone(&binding.session_id)),
                scheduler.home_lcp_generation(),
                std::time::Instant::now(),
            )
            .unwrap();
        assert!(!peer_binding.cross_account);
        grant.bind_lcp_session(binding.clone(), Arc::from("account"));
        let success = super::super::AttemptOutcome {
            success: true,
            ..Default::default()
        };
        grant.record_session_result("account", "antigravity", &success);
        assert!(
            scheduler
                .home_lcp_peek(
                    &binding.namespace,
                    &peer_fingerprints,
                    peer_minimum,
                    &peer_tails,
                    &peer_environment,
                    std::time::Instant::now(),
                )
                .unwrap()
                .cross_account
        );
        let generation = scheduler.home_lcp_generation();
        let mut keepalive = session.clone();
        keepalive.keepalive = true;
        keepalive.parent_session_id = Some(Arc::from("parent"));
        let keepalive_binding = home
            .prepare_lcp("caller", &mut keepalive, ttl, "home", "model")
            .unwrap()
            .unwrap();
        assert!(keepalive_binding.cross_account);
        HomeExecution::apply_lcp_binding(&mut dispatch, &keepalive_binding, true).unwrap();
        assert_eq!(dispatch.pinned_auth_id, "account");
        assert_eq!(dispatch.session_id, binding.session_id.as_ref());
        assert_eq!(dispatch.parent_session_id, "");
        assert_eq!(dispatch.session_aliases, Vec::<String>::new());
        grant.bind_lcp_session(keepalive_binding, Arc::from("account"));
        grant.record_session_result("account", "antigravity", &success);
        assert_eq!(scheduler.home_lcp_generation(), generation);

        let turns = |labels: &[&str]| {
            crate::scheduler::lcp::canonical_turns(
                "openai",
                &json!({"messages": labels.iter().map(|label| {
                    json!({"role":"user", "content":label})
                }).collect::<Vec<_>>()}),
            )
        };
        let mut parent = SessionInfo {
            turns: turns(&["p1", "p2", "p3", "p4", "p5", "p6"]),
            ..Default::default()
        };
        let parent_binding = home
            .prepare_lcp("compaction-caller", &mut parent, ttl, "home", "model")
            .unwrap()
            .unwrap();
        home.validate_lcp_selection(
            &parent_binding,
            &CredentialSnapshot {
                id: Arc::from("account"),
                provider: Arc::from("antigravity"),
                ..Default::default()
            },
        )
        .unwrap();
        grant.bind_lcp_session(parent_binding.clone(), Arc::from("account"));
        grant.record_session_result("account", "antigravity", &success);
        let mut compacted = SessionInfo {
            turns: turns(&["summary", "p4", "p5", "p6", "c1"]),
            ..Default::default()
        };
        let compacted_binding = home
            .prepare_lcp("compaction-caller", &mut compacted, ttl, "home", "model")
            .unwrap()
            .unwrap();
        assert!(compacted.is_compaction);
        assert_ne!(compacted_binding.session_id, parent_binding.session_id);
        grant.bind_lcp_session(compacted_binding, Arc::from("account"));
        grant.record_session_result(
            "account",
            "antigravity",
            &super::super::AttemptOutcome {
                status: Some(429),
                ..Default::default()
            },
        );
        parent.keepalive = true;
        let retained = home
            .prepare_lcp("compaction-caller", &mut parent, ttl, "home", "model")
            .unwrap()
            .unwrap();
        HomeExecution::apply_lcp_binding(&mut dispatch, &retained, true).unwrap();
        assert_eq!(dispatch.pinned_auth_id, "account");
        assert_eq!(dispatch.session_id, parent_binding.session_id.as_ref());
        assert_eq!(dispatch.parent_session_id, "");
        assert!(dispatch.session_aliases.is_empty());
    }
}
