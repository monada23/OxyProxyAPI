//! Native scheduler host policy, ported from pinned pluginhost/scheduler.go.
//!
//! The caller owns eligibility and sanitization; publication fences live here so
//! a pending pick can refresh the same plugin ID after a runtime replacement.
use std::{
    collections::{BTreeMap, HashSet},
    sync::{Arc, RwLock},
    time::Duration,
};

use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use super::{PluginError, RpcError, adapters::PluginAdapter};
use crate::core::RequestContext;

#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct SchedulerOptions {
    pub headers: BTreeMap<String, Vec<String>>,
    pub metadata: BTreeMap<String, Value>,
}

/// Caller-sanitized scheduling projection, not an auth record.
#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct SchedulerAuthCandidate {
    #[serde(rename = "ID")]
    pub id: String,
    pub provider: String,
    pub priority: i64,
    pub status: String,
    pub attributes: BTreeMap<String, String>,
    pub metadata: BTreeMap<String, Value>,
}

#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct SchedulerPickRequest {
    pub provider: String,
    pub providers: Vec<String>,
    pub model: String,
    pub stream: bool,
    pub options: SchedulerOptions,
    pub candidates: Vec<SchedulerAuthCandidate>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct SchedulerPickResponse {
    pub auth_id: String,
    pub delegate_builtin: String,
    pub handled: bool,
    pub reject: bool,
    pub reject_reason: String,
    pub reject_code: String,
    pub reject_http_status: i64,
    pub reject_retry_after_seconds: i64,
    pub reject_body: Option<Value>,
    pub exclude_candidates: Vec<String>,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct SchedulerContinuityCandidate {
    pub id: String,
    pub provider: String,
    #[serde(skip_serializing_if = "is_zero")]
    pub priority: i64,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub status: String,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub in_cooldown: bool,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub cooldown_reason: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cooldown_until: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub attributes: BTreeMap<String, String>,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct SchedulerContinuityRequest {
    #[serde(skip_serializing_if = "String::is_empty")]
    pub request_id: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub trace_id: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub execution_session_id: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub canonical_session_id: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub provider: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub providers: Vec<String>,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub model: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub requested_model: String,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub stream: bool,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub phase: String,
    #[serde(skip_serializing_if = "is_zero")]
    pub attempt: i64,
    #[serde(skip_serializing_if = "is_zero")]
    pub elapsed_ms: i64,
    pub options: SchedulerOptions,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub candidates: Vec<SchedulerContinuityCandidate>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct SchedulerContinuityResponse {
    /// Unknown and empty decisions are preserved; the continuity owner treats them as disabled.
    pub decision: String,
    pub poll_interval_ms: i64,
    pub wait_budget_ms: i64,
    pub reason: String,
}

fn is_zero(value: &i64) -> bool {
    *value == 0
}

// Go validates both spellings, prefers non-null Pascal fields, and defaults absent/null scalars.
fn dual<T: DeserializeOwned + Default>(
    value: &Value,
    pascal: &str,
    snake: &str,
) -> Result<T, serde_json::Error> {
    let primary = value
        .get(pascal)
        .filter(|v| !v.is_null())
        .cloned()
        .map(serde_json::from_value)
        .transpose()?;
    let alternate = value
        .get(snake)
        .filter(|v| !v.is_null())
        .cloned()
        .map(serde_json::from_value)
        .transpose()?;
    Ok(primary.or(alternate).unwrap_or_default())
}

fn response_object<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Value, D::Error> {
    let value = Value::deserialize(deserializer)?;
    if !value.is_object() && !value.is_null() {
        return Err(serde::de::Error::custom(
            "scheduler response must be an object",
        ));
    }
    Ok(value)
}

impl<'de> Deserialize<'de> for SchedulerPickResponse {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = response_object(deserializer)?;
        let parse = || -> Result<Self, serde_json::Error> {
            let excluded = value
                .get("ExcludeCandidates")
                .or_else(|| value.get("exclude_candidates"));
            Ok(Self {
                auth_id: dual(&value, "AuthID", "auth_id")?,
                delegate_builtin: dual(&value, "DelegateBuiltin", "delegate_builtin")?,
                handled: dual(&value, "Handled", "handled")?,
                reject: dual(&value, "Reject", "reject")?,
                reject_reason: dual(&value, "RejectReason", "reject_reason")?,
                reject_code: dual(&value, "RejectCode", "reject_code")?,
                reject_http_status: dual(&value, "RejectHTTPStatus", "reject_http_status")?,
                reject_retry_after_seconds: dual(
                    &value,
                    "RejectRetryAfterSeconds",
                    "reject_retry_after_seconds",
                )?,
                reject_body: value
                    .get("RejectBody")
                    .or_else(|| value.get("reject_body"))
                    .filter(|v| v.is_object())
                    .cloned(),
                exclude_candidates: match excluded {
                    Some(v) if !v.is_null() => serde_json::from_value(v.clone())?,
                    _ => Vec::new(),
                },
            })
        };
        parse().map_err(serde::de::Error::custom)
    }
}

impl<'de> Deserialize<'de> for SchedulerContinuityResponse {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = response_object(deserializer)?;
        let parse = || -> Result<Self, serde_json::Error> {
            Ok(Self {
                decision: dual(&value, "Decision", "decision")?,
                poll_interval_ms: dual(&value, "PollIntervalMs", "poll_interval_ms")?,
                wait_budget_ms: dual(&value, "WaitBudgetMs", "wait_budget_ms")?,
                reason: dual(&value, "Reason", "reason")?,
            })
        };
        parse().map_err(serde::de::Error::custom)
    }
}

#[derive(Clone)]
pub struct PluginSchedulers {
    publication: Arc<RwLock<SchedulerPublication>>,
    changed: Arc<tokio::sync::watch::Sender<u64>>,
}

#[derive(Default)]
struct SchedulerPublication {
    active: Arc<[Arc<PluginAdapter>]>,
    reloads: BTreeMap<String, (bool, u64)>,
    reload_depth: usize,
}

/// Dropping the publication boundary also wakes picks when publication failed.
pub struct SchedulerReload {
    host: PluginSchedulers,
}

impl Drop for SchedulerReload {
    fn drop(&mut self) {
        let mut publication = self.host.publication.write().unwrap();
        publication.reload_depth -= 1;
        if publication.reload_depth == 0 {
            for state in publication.reloads.values_mut().filter(|state| state.0) {
                state.0 = false;
                state.1 += 1;
            }
        }
        drop(publication);
        self.host.changed.send_modify(|revision| *revision += 1);
    }
}

impl Default for PluginSchedulers {
    fn default() -> Self {
        Self {
            publication: Arc::default(),
            changed: Arc::new(tokio::sync::watch::channel(0).0),
        }
    }
}

impl PluginSchedulers {
    pub fn new(active: Arc<[Arc<PluginAdapter>]>) -> Self {
        let host = Self::default();
        host.publish(active);
        host
    }

    pub fn publish(&self, active: Arc<[Arc<PluginAdapter>]>) {
        let mut publication = self.publication.write().unwrap();
        let ids: HashSet<_> = publication
            .active
            .iter()
            .chain(active.iter())
            .map(|plugin| plugin.native.id().to_owned())
            .collect();
        let reloading = publication.reload_depth > 0;
        for id in ids {
            let old = publication
                .active
                .iter()
                .find(|plugin| plugin.native.id() == id);
            let new = active.iter().find(|plugin| plugin.native.id() == id);
            if !matches!((old, new), (Some(old), Some(new)) if Arc::ptr_eq(old, new)) {
                publication.reloads.entry(id.clone()).or_default().1 += 1;
            }
            if reloading {
                publication.reloads.entry(id).or_default().0 = true;
            }
        }
        publication.active = active;
        drop(publication);
        self.changed.send_modify(|revision| *revision += 1);
    }

    pub fn begin_reload(&self) -> SchedulerReload {
        let mut publication = self.publication.write().unwrap();
        publication.reload_depth += 1;
        let ids: Vec<_> = publication
            .active
            .iter()
            .filter(|plugin| capability(plugin, "scheduler"))
            .map(|plugin| plugin.native.id().to_owned())
            .collect();
        for id in &ids {
            let state = publication.reloads.entry(id.clone()).or_default();
            state.0 = true;
            state.1 += 1;
        }
        drop(publication);
        self.changed.send_modify(|revision| *revision += 1);
        SchedulerReload { host: self.clone() }
    }

    fn schedulers(&self) -> std::vec::IntoIter<Arc<PluginAdapter>> {
        self.publication
            .read()
            .unwrap()
            .active
            .iter()
            .filter(|plugin| plugin.is_active() && capability(plugin, "scheduler"))
            .cloned()
            .collect::<Vec<_>>()
            .into_iter()
    }

    fn record(&self, id: &str) -> (bool, u64, Option<Arc<PluginAdapter>>) {
        let publication = self.publication.read().unwrap();
        let (reloading, generation) = publication.reloads.get(id).copied().unwrap_or_default();
        let plugin = publication
            .active
            .iter()
            .find(|plugin| {
                plugin.native.id() == id && plugin.is_active() && capability(plugin, "scheduler")
            })
            .cloned();
        (reloading, generation, plugin)
    }

    async fn wait_reload(&self, id: &str, cancel: &CancellationToken) -> Result<bool, PluginError> {
        let mut changed = self.changed.subscribe();
        let wait = async {
            while self.record(id).0 {
                if changed.changed().await.is_err() {
                    return false;
                }
            }
            true
        };
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(canceled()),
            result = tokio::time::timeout(Duration::from_secs(10), wait) => Ok(result.unwrap_or(false)),
        }
    }

    async fn pick_record(
        &self,
        mut plugin: Arc<PluginAdapter>,
        request: &SchedulerPickRequest,
        seen: &HashSet<String>,
        context: Option<Arc<RequestContext>>,
        cancel: CancellationToken,
    ) -> Result<Option<SchedulerPickResponse>, PluginError> {
        let id = plugin.native.id().to_owned();
        if self.record(&id).0 {
            if !self.wait_reload(&id, &cancel).await? {
                return Ok(None);
            }
            let Some(current) = self.record(&id).2 else {
                return Ok(None);
            };
            plugin = current;
        }
        for attempt in 0..2 {
            let (_, generation, current) = self.record(&id);
            let offered = offered_candidates(&plugin, request, seen);
            let result = if current
                .as_ref()
                .is_some_and(|current| Arc::ptr_eq(current, &plugin))
            {
                let input = json!({"Plugin":plugin.registration.metadata, "Provider":request.provider,
                    "Providers":request.providers, "Model":request.model, "Stream":request.stream,
                    "Options":request.options, "Candidates":offered});
                match invoke(
                    &plugin,
                    "scheduler.pick",
                    input,
                    context.clone(),
                    cancel.clone(),
                )
                .await
                {
                    Ok(Some(value)) => serde_json::from_value::<SchedulerPickResponse>(value)
                        .map(Some)
                        .map_err(PluginError::from),
                    Ok(None) => Ok(None),
                    Err(error) => Err(error),
                }
            } else {
                Ok(None)
            };
            if cancel.is_cancelled() {
                return Err(canceled());
            }
            let (reloading, after, current) = self.record(&id);
            let changed = reloading
                || after != generation
                || !current
                    .as_ref()
                    .is_some_and(|current| Arc::ptr_eq(current, &plugin));
            // A valid handled pick/delegation survives reload; errors/rejections do not.
            let retry = match &result {
                Ok(Some(response)) => {
                    !response.handled || response.reject || !valid_pick(response, &offered)
                }
                _ => true,
            };
            if attempt == 0 && changed && retry && self.wait_reload(&id, &cancel).await? {
                let Some(current) = self.record(&id).2 else {
                    return Ok(None);
                };
                plugin = current;
                continue;
            }
            if let Ok(Some(response)) = &result {
                if response.handled && !response.reject && !valid_pick(response, &offered) {
                    return Ok(None);
                }
            }
            return result;
        }
        unreachable!()
    }

    pub fn has_scheduler(&self) -> bool {
        self.schedulers().next().is_some()
    }

    pub fn wants_across_priorities(&self) -> bool {
        self.schedulers()
            .any(|p| capability(&p, "scheduler_across_priorities"))
    }

    pub fn wants_all_priority_candidates(&self) -> bool {
        let mut count = 0;
        self.schedulers().any(|p| {
            count += 1;
            count > 1 || capability(&p, "scheduler_across_priorities")
        })
    }

    pub fn has_continuity(&self) -> bool {
        self.schedulers()
            .next()
            .is_some_and(|p| capability(&p, "scheduler_continuity"))
    }

    /// Context uses the adapter's request-bound callback scope, including cancel-enabled picks.
    pub async fn pick(
        &self,
        request: &SchedulerPickRequest,
        context: Option<Arc<RequestContext>>,
        cancel: CancellationToken,
    ) -> Result<SchedulerPickResponse, PluginError> {
        let mut excluded = Vec::new();
        let mut seen = HashSet::new();
        for plugin in self.schedulers() {
            let Some(mut response) = self
                .pick_record(plugin, request, &seen, context.clone(), cancel.clone())
                .await?
            else {
                continue;
            };
            if !response.handled {
                append_excluded(&mut excluded, &mut seen, response.exclude_candidates);
                if !excluded.is_empty()
                    && !request
                        .candidates
                        .iter()
                        .any(|c| !seen.contains(c.id.trim()))
                {
                    break;
                }
                continue;
            }
            response.auth_id = response.auth_id.trim().into();
            response.delegate_builtin = response.delegate_builtin.trim().into();
            response.reject_code = response.reject_code.trim().into();
            response.reject_reason = response.reject_reason.trim().into();
            if response.reject {
                if response.reject_code.is_empty() {
                    response.reject_code = "auth_unavailable".into();
                }
                if response.reject_reason.is_empty() {
                    response.reject_reason = "scheduler rejected candidate selection".into();
                }
                if !(400..=599).contains(&response.reject_http_status) {
                    response.reject_http_status = 0;
                }
                response.reject_retry_after_seconds = response.reject_retry_after_seconds.max(0);
                response.exclude_candidates.clear();
                return Ok(response);
            }
            response.reject_http_status = 0;
            response.reject_retry_after_seconds = 0;
            response.reject_body = None;
            if !response.auth_id.is_empty() {
                if !request
                    .candidates
                    .iter()
                    .any(|c| c.id.trim() == response.auth_id)
                {
                    continue;
                }
                response.exclude_candidates.clear();
            } else {
                if !matches!(
                    response.delegate_builtin.as_str(),
                    "round-robin" | "fill-first"
                ) {
                    continue;
                }
                append_excluded(&mut excluded, &mut seen, response.exclude_candidates);
                response.exclude_candidates = excluded;
            }
            return Ok(response);
        }
        Ok(SchedulerPickResponse {
            exclude_candidates: excluded,
            ..Default::default()
        })
    }

    /// Only the first active scheduler may provide continuity; no waiting or admission occurs here.
    pub async fn continuity(
        &self,
        request: &SchedulerContinuityRequest,
        context: Option<Arc<RequestContext>>,
        cancel: CancellationToken,
    ) -> Result<Option<SchedulerContinuityResponse>, PluginError> {
        let Some(plugin) = self
            .schedulers()
            .next()
            .filter(|p| capability(p, "scheduler_continuity"))
        else {
            return Ok(None);
        };
        let mut input = serde_json::to_value(request)?;
        input["plugin"] = plugin.registration.metadata.clone();
        let Some(value) = invoke(&plugin, "scheduler.continuity", input, context, cancel).await?
        else {
            return Ok(None);
        };
        let mut response: SchedulerContinuityResponse = serde_json::from_value(value)?;
        response.decision = response.decision.trim().to_lowercase();
        response.reason = response.reason.trim().into();
        Ok(Some(response))
    }
}

fn offered_candidates<'a>(
    plugin: &PluginAdapter,
    request: &'a SchedulerPickRequest,
    seen: &HashSet<String>,
) -> Vec<&'a SchedulerAuthCandidate> {
    let best = if capability(plugin, "scheduler_across_priorities") {
        None
    } else {
        request
            .candidates
            .iter()
            .filter(|candidate| !seen.contains(candidate.id.trim()))
            .map(|candidate| candidate.priority)
            .max()
    };
    request
        .candidates
        .iter()
        .filter(|candidate| {
            !seen.contains(candidate.id.trim())
                && best.is_none_or(|priority| priority == candidate.priority)
        })
        .collect()
}

fn valid_pick(response: &SchedulerPickResponse, offered: &[&SchedulerAuthCandidate]) -> bool {
    if !response.auth_id.trim().is_empty() {
        offered
            .iter()
            .any(|candidate| candidate.id.trim() == response.auth_id.trim())
    } else {
        matches!(
            response.delegate_builtin.trim(),
            "round-robin" | "fill-first"
        )
    }
}

fn capability(plugin: &PluginAdapter, name: &str) -> bool {
    plugin
        .registration
        .capabilities
        .get(name)
        .and_then(Value::as_bool)
        == Some(true)
}

fn append_excluded(output: &mut Vec<String>, seen: &mut HashSet<String>, additions: Vec<String>) {
    for id in additions {
        let id = id.trim();
        if !id.is_empty() && seen.insert(id.to_owned()) {
            output.push(id.to_owned());
        }
    }
}

async fn invoke(
    plugin: &PluginAdapter,
    method: &str,
    input: Value,
    context: Option<Arc<RequestContext>>,
    cancel: CancellationToken,
) -> Result<Option<Value>, PluginError> {
    if !plugin.is_active() {
        return Ok(None);
    }
    if cancel.is_cancelled() {
        return Err(canceled());
    }
    let result = if let Some(context) = context {
        plugin
            .invoke_with_context(cancel.clone(), method, input, context)
            .await
    } else {
        plugin.invoke(cancel.clone(), method, input).await
    };
    if method == "scheduler.pick" && cancel.is_cancelled() {
        return Err(canceled());
    }
    match result {
        Ok(value) => Ok(Some(value)),
        Err(error) => {
            plugin.report_failure(&error);
            if matches!(error, PluginError::CallbackPanic) {
                Ok(None)
            } else {
                Err(error)
            }
        }
    }
}

fn canceled() -> PluginError {
    RpcError {
        code: "canceled".into(),
        message: "context canceled".into(),
        ..Default::default()
    }
    .into()
}
