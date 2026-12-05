use std::{
    collections::{BTreeMap, VecDeque},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use bytes::Bytes;
use http::StatusCode;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use super::coordinator::failure;
use super::{
    AttemptOutcome, CredentialSnapshot, ExecutionError, ExecutionPhase, ObservedUsage,
    PreparedExecution, RequestContext,
};
use crate::runtime::RuntimeError;
use crate::{
    home::{DispatchRequest, HomeClient, release::ReleaseFlusher},
    translate::common::thinking,
};
use uuid::Uuid;

#[derive(Default)]
pub(crate) struct HomeUsageQueue {
    client: Mutex<Option<Arc<HomeClient>>>,
    queue: Mutex<VecDeque<Bytes>>,
    notify: Notify,
    active: AtomicUsize,
    started: AtomicBool,
}
impl HomeUsageQueue {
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
    async fn flush(&self, draining: bool) -> Result<(), String> {
        let client = self
            .client
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .filter(|client| draining || client.heartbeat_ok())
            .ok_or("Home heartbeat unavailable")?;
        let mut batch: VecDeque<_> = {
            let mut queue = self.queue.lock().unwrap_or_else(|e| e.into_inner());
            let count = queue.len().min(64);
            queue.drain(..count).collect()
        };
        while let Some(item) = batch.pop_front() {
            let cancel = CancellationToken::new();
            let result = if draining {
                client.push_final_usage(&item, &cancel).await
            } else {
                client.push("usage", &item, &cancel).await
            };
            if let Err(error) = result {
                batch.push_front(item);
                let mut queue = self.queue.lock().unwrap_or_else(|e| e.into_inner());
                batch.append(&mut queue);
                *queue = batch;
                return Err(error.to_string());
            }
        }
        Ok(())
    }
    async fn run(self: Arc<Self>, shutdown: CancellationToken) -> crate::runtime::Result<()> {
        loop {
            let notified = self.notify.notified();
            let pending = !self
                .queue
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .is_empty();
            let finished = shutdown.is_cancelled() && self.active.load(Ordering::Acquire) == 0;
            if !pending && finished {
                return Ok(());
            }
            if pending {
                match self.flush(shutdown.is_cancelled()).await {
                    Ok(()) => continue,
                    Err(error) if finished => {
                        return Err(RuntimeError::Storage(format!(
                            "Home usage remains queued: {error}"
                        )));
                    }
                    Err(_) => {}
                }
            }
            tokio::select! {
                _ = notified => {},
                _ = shutdown.cancelled(), if !shutdown.is_cancelled() => {},
                _ = tokio::time::sleep(Duration::from_secs(1)), if pending => {},
            }
        }
    }
}

/// A published Home lifetime owns its counters until every operation has ended.
pub(crate) struct HomeExecution {
    pub client: Arc<HomeClient>,
    releases: Arc<ReleaseFlusher>,
    usage: Arc<HomeUsageQueue>,
}

pub(crate) struct HomeGrant {
    pub(crate) home: Arc<HomeExecution>,
    tuple: Option<Concurrency>,
    pub(crate) selection_id: String,
    pub(crate) selection: Value,
    pub(crate) client_identity: String,
    completion: Mutex<Option<crate::home::HomeExecutionGuard>>,
}

pub(crate) struct HomeSelection {
    pub credential: Arc<CredentialSnapshot>,
    pub model: Arc<str>,
    pub executor_plugin: String,
    pub grant: HomeGrant,
}

#[derive(Deserialize)]
struct Concurrency {
    accounted: bool,
    credential_id: String,
    model: String,
}

pub(crate) fn decode_home_dispatch_error(error: &Value) -> ExecutionError {
    let code = error.get("type").or_else(|| error.get("code"))
        .and_then(Value::as_str).unwrap_or("home_unavailable");
    let status = match code {
        "model_not_found" => StatusCode::NOT_FOUND,
        "authentication_error" | "unauthorized" | "no_credentials" | "invalid_credential" => StatusCode::UNAUTHORIZED,
        "user_credits_insufficient" => StatusCode::PAYMENT_REQUIRED,
        "model_cooldown" | "credential_concurrency_exceeded" | "credential_model_concurrency_exceeded"
            | "user_period_limit_exceeded" => StatusCode::TOO_MANY_REQUESTS,
        _ => StatusCode::SERVICE_UNAVAILABLE,
    };
    let mut result = failure(status, code,
        error.get("message").and_then(Value::as_str).unwrap_or("Home dispatch failed"));
    if let Some(ms) = error.get("retry_after_ms").and_then(Value::as_u64) {
        result.retry_after = Some(std::time::Duration::from_millis(ms));
    }
    result
}

impl HomeExecution {
    pub fn new(
        client: Arc<HomeClient>,
        releases: Arc<ReleaseFlusher>,
        usage: Arc<HomeUsageQueue>,
    ) -> Arc<Self> {
        Arc::new(Self {
            client,
            releases,
            usage,
        })
    }

    pub(crate) fn producer(self: &Arc<Self>, cancel: &CancellationToken) -> Result<HomeGrant, ExecutionError> {
        let completion = self.client.track_execution(cancel).map_err(|error| failure(
            StatusCode::SERVICE_UNAVAILABLE, "home_unavailable", &error.to_string(),
        ))?;
        self.usage.active.fetch_add(1, Ordering::AcqRel);
        Ok(HomeGrant {
            home: self.clone(),
            tuple: None,
            selection_id: String::new(),
            selection: Value::Null,
            client_identity: String::new(),
            completion: Mutex::new(Some(completion)),
        })
    }

    pub async fn dispatch(
        self: &Arc<Self>,
        request: &DispatchRequest,
        cancel: &CancellationToken,
    ) -> Result<HomeSelection, ExecutionError> {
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
            .filter(|key| !key.is_empty())
            .map(|key| {
                use sha2::Digest;
                format!("sha256:{:x}", sha2::Sha256::digest(key.as_bytes()))
            })
            .unwrap_or_default();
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
                "auth_unavailable",
                "Home returned a different pinned credential",
            ));
        }
        if let Some(index) = value.get("auth_index").and_then(Value::as_str) {
            credential.auth_index = Arc::from(index);
        }
        if let Some(retry) = value.get("request_retry").and_then(Value::as_u64) {
            credential
                .metadata
                .insert("request_retry".into(), Value::from(retry));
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
        credential.ensure_index();
        Ok(HomeSelection {
            credential: Arc::new(credential),
            model: Arc::from(model),
            grant,
            executor_plugin: value
                .get("executor_plugin")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned(),
        })
    }

    fn enqueue(&self, items: Vec<Bytes>) {
        self.usage
            .queue
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .extend(items);
        self.usage.notify.notify_one();
    }

    fn invalid(&self, message: &str) -> ExecutionError {
        self.client.abort_ambiguous();
        failure(StatusCode::BAD_GATEWAY, "invalid_home_concurrency", message)
    }
}

pub(crate) struct HomeUsage {
    model: Arc<str>,
    service_tier: Arc<str>,
    operation: Arc<str>,
    stream: bool,
    metadata: BTreeMap<String, Value>,
    executor_type: String,
    pub(crate) attribution: Option<Value>,
    pub(crate) execution_id: Uuid,
    requested_at: chrono::DateTime<chrono::Utc>,
    started: Instant,
}

impl HomeUsage {
    pub(crate) fn new(prepared: &PreparedExecution, executor_type: String) -> Self {
        Self {
            model: prepared.upstream_model.clone(),
            service_tier: prepared.service_tier.clone(),
            operation: prepared.operation.clone(),
            stream: prepared.stream,
            metadata: prepared.metadata.clone(),
            executor_type,
            attribution: None,
            execution_id: Uuid::new_v4(),
            requested_at: chrono::Utc::now(),
            started: Instant::now(),
        }
    }
}

impl HomeGrant {
    pub(crate) fn complete(&self) {
        let Some(completion) = self.completion.lock().unwrap_or_else(|e| e.into_inner()).take() else {
            return;
        };
        if let Some(tuple) = &self.tuple {
            if let Err(error) = self.home.releases.record_release(tuple.credential_id.clone(), tuple.model.clone()) {
                self.home.client.abort_ambiguous();
                tracing::error!(%error, "Home release could not be queued");
            }
        }
        self.home.usage.active.fetch_sub(1, Ordering::AcqRel);
        self.home.usage.notify.notify_one();
        drop(completion);
    }

    pub(crate) fn publish(
        &self,
        report: &HomeUsage,
        context: &RequestContext,
        credential: &CredentialSnapshot,
        observed: &ObservedUsage,
        phases: &[(ExecutionPhase, ObservedUsage)],
        outcome: &AttemptOutcome,
    ) {
        let source = super::usage_publication::source_identity(credential);
        let auth_type = if credential
            .attributes
            .get("api_key")
            .is_some_and(|key| !key.is_empty())
        {
            "api_key"
        } else {
            "oauth"
        };
        let mut headers = BTreeMap::<&str, Vec<String>>::new();
        for (name, value) in &outcome.response_headers {
            if !matches!(
                name.as_str(),
                "content-type" | "date" | "retry-after" | "request-id" | "x-request-id"
            ) {
                continue;
            }
            headers
                .entry(name.as_str())
                .or_default()
                .push(String::from_utf8_lossy(value.as_bytes()).into_owned());
        }
        let base = json!({
            "accounting_version":2,"provider":credential.provider,"auth_id":credential.id,
            "auth_index":credential.auth_index,"auth_type":auth_type,"source":source,
            "base_url":super::usage_publication::safe_base_url(credential.attributes.get("base_url").map(String::as_str).unwrap_or("")),
            "executor_type":report.executor_type,"alias":context.requested_model,
            "endpoint":context.route,"request_id":context.request_id,"trace_id":context.trace_id,
            "selection_id":self.selection_id,"api_key":if context.key_id.is_some() || context.client_key_hash.is_some() {super::usage_publication::client_identity(context)} else {self.client_identity.clone()},
            "is_native_key":report.metadata.get("is_native_key").and_then(Value::as_bool).unwrap_or(false),
            "access_provider":report.metadata.get("access_provider").and_then(Value::as_str).unwrap_or(""),
            "session_id":context.session_id,"parent_session_id":context.parent_session_id,
            "timestamp":report.requested_at,"latency_ms":report.started.elapsed().as_millis() as u64,
            "ttft_ms":observed.first_token_event.or(observed.first_byte).map(|d| d.as_millis() as u64).unwrap_or(0),
            "generate":report.operation.as_ref() != "count_tokens","stream":report.stream,
            "response_headers":headers,
        });
        let mut items = Vec::new();
        let mut record = |id: Uuid,
                          model: &str,
                          tier: &str,
                          operation: &str,
                          additional: bool,
                          failed: bool,
                          detail: Option<&Value>| {
            let mut value = base.clone();
            value["execution_id"] = json!(id);
            value["model"] = json!(model);
            value["service_tier"] = json!(tier);
            value["effective_service_tier"] = json!(tier);
            value["operation"] = json!(operation);
            value["failed"] = json!(failed);
            value["fail"] = json!({"status_code":outcome.status.unwrap_or(if failed {500} else {200}),"body":""});
            let mut selection = self.selection.clone();
            if additional {
                selection["additional"] = json!(true);
            }
            value["home_selection"] = selection;
            if let Some(detail) = detail {
                let detail = crate::usage::normalize_detail(
                    detail,
                    &credential.provider,
                    &report.executor_type,
                );
                if let Some(fields) = detail.as_object() {
                    let mut tokens = serde_json::Map::new();
                    for (key, field) in fields {
                        if key.ends_with("_tokens") || key == "cache_read_tokens_present" {
                            tokens.insert(key.clone(), field.clone());
                        } else {
                            value[key] = field.clone();
                        }
                    }
                    if !tokens.is_empty() {
                        value["tokens"] = Value::Object(tokens);
                    }
                }
            }
            items.push(Bytes::from(
                serde_json::to_vec(&value).expect("usage JSON is serializable"),
            ));
        };
        if phases.is_empty() {
            record(
                report.execution_id,
                &report.model,
                &report.service_tier,
                &report.operation,
                false,
                !outcome.success,
                observed.primary_detail.as_ref(),
            );
        }
        for child in &observed.additional {
            record(
                child.execution_id,
                &child.model,
                &child.service_tier,
                &child.operation,
                true,
                !outcome.success,
                Some(&child.detail),
            );
        }
        for (phase, usage) in phases {
            let failed = usage.failed
                || usage.accepted && !usage.terminal
                || (Some(phase.execution_id) == observed.primary_phase && !outcome.success);
            record(
                phase.execution_id,
                &phase.model,
                &phase.service_tier,
                &phase.operation,
                Some(phase.execution_id) != observed.primary_phase,
                failed,
                usage.primary_detail.as_ref(),
            );
            for child in &usage.additional {
                record(
                    child.execution_id,
                    &child.model,
                    &child.service_tier,
                    &child.operation,
                    true,
                    failed,
                    Some(&child.detail),
                );
            }
        }
        self.home.enqueue(items);
    }
}

impl Drop for HomeGrant {
    fn drop(&mut self) {
        self.complete();
    }
}

fn canonical_model(model: &str) -> String {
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

#[cfg(test)]
mod tests {
    use super::canonical_model;
    #[test]
    fn concurrency_keys_match_the_pinned_home_contract() {
        assert_eq!(canonical_model(" GPT-5 (HIGH) "), "gpt-5");
        assert_eq!(canonical_model("M(-1)"), "m");
        assert_eq!(canonical_model("M(2147483648)"), "m(2147483648)");
        assert_eq!(canonical_model("M(custom)"), "m(custom)");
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
        let queue = Arc::new(HomeUsageQueue::default());
        queue.bind(Some(first.clone()));
        queue.start(&tasks);
        let record=Bytes::from_static(b"{\"home_selection\":{\"selection_id\":\"original\",\"credential_id\":\"old-credential\"}}");
        let later = Bytes::from_static(b"{\"home_selection\":{\"selection_id\":\"later\"}}");
        queue
            .queue
            .lock()
            .unwrap()
            .extend([record.clone(), later.clone()]);
        queue.notify.notify_one();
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
        let queue = Arc::new(HomeUsageQueue::default());
        queue
            .queue
            .lock()
            .unwrap()
            .push_back(Bytes::from_static(b"retained"));
        queue.start(&tasks);
        let first = tasks.shutdown().await.unwrap_err().to_string();
        assert!(first.contains("Home usage remains queued"));
        assert_eq!(tasks.shutdown().await.unwrap_err().to_string(), first);
        assert_eq!(queue.queue.lock().unwrap().front().unwrap(), "retained");
    }
}
