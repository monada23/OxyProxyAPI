// Codex observation contract from CLIProxyAPI conductor_continuity.go (MIT).
use super::*;
use crate::providers::codex::{alpha_search_allowed, siwc_enabled};
use serde_json::Value;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CandidateAuthKind {
    ApiKey,
    OAuth,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CandidateCredentialPolicy {
    CodexAlphaSearchV1,
}

/// Request eligibility not yet represented by core::SelectionRequest.
#[derive(Clone, Copy, Debug, Default)]
pub struct ContinuityObservationOptions {
    pub required_auth_kind: Option<CandidateAuthKind>,
    pub credential_policy: Option<CandidateCredentialPolicy>,
    pub disallow_free_auth: bool,
    pub decisions_route: bool,
    /// None skips round filtering; Some(round) applies per-credential retry limits.
    pub retry_round: Option<u32>,
}

/// Deliberately excludes credential documents, metadata, headers and tokens.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ContinuityCandidate {
    pub id: CredentialId,
    pub provider: ProviderId,
    pub priority: i64,
    pub status: Arc<str>,
    pub quota_deadline: Option<Instant>,
    pub cooldown_reason: Option<CooldownReason>,
    pub attributes: BTreeMap<String, String>,
}

impl Scheduler {
    /// Observe ready and purely quota-cooled Codex candidates across priority tiers.
    /// This is not a reservation: callers must reselect against current scope before dispatch.
    pub fn observe_codex_continuity(
        &self,
        request: &SelectionRequest,
        options: ContinuityObservationOptions,
        now: Instant,
    ) -> Vec<ContinuityCandidate> {
        if request.provider.as_ref() != "codex"
            || !scope_allows_provider(&request.scope, &request.provider)
            || options.decisions_route
        {
            return Vec::new();
        }
        let snapshot = Arc::clone(&self.snapshot.read().unwrap());
        let Some(provider) = snapshot.providers.get("codex") else {
            return Vec::new();
        };
        let config = self.config.read().unwrap();
        let model = canonical_model(&request.model);
        let mut candidates = Vec::new();
        for slot in &provider.slots {
            let credential = &slot.credential;
            if !scope_allows_credential(&request.scope, &credential.id)
                || request.excluded.contains(&credential.id)
                || request
                    .pinned
                    .as_ref()
                    .is_some_and(|id| *id != credential.id)
                || credential.disabled
                || credential.status.as_ref() == "disabled"
                || !supports_model(credential, model)
                || (config.strategy == Strategy::WeightedRoundRobin && credential.weight == 0)
                || !options.allows(credential)
                || options.retry_round.is_some_and(|round| {
                    round > retry::credential_round_limit(credential, config.retry.request_retry)
                })
            {
                continue;
            }
            let runtime = slot.state.read();
            if runtime.terminal {
                continue;
            }
            let (cooldown, quota_only) = self.with_state_model(credential, &request.model, |key| {
                (
                    runtime.blocked_until(key, now),
                    runtime.quota_only_block(key, now),
                )
            });
            if !quota_only {
                continue;
            }
            if cooldown.is_none() && credential.unavailable && runtime.models.is_empty() {
                continue;
            }
            let quota_deadline = cooldown.map(|(deadline, _)| deadline);
            let cooldown_reason = quota_deadline.map(|_| runtime.quota_reason(now));
            drop(runtime);
            candidates.push(ContinuityCandidate {
                id: Arc::clone(&credential.id),
                provider: Arc::clone(&credential.provider),
                priority: credential.priority,
                status: Arc::clone(&credential.status),
                quota_deadline,
                cooldown_reason,
                attributes: credential
                    .attributes
                    .iter()
                    .filter(|(key, _)| !sensitive_attribute(key))
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect(),
            });
        }
        candidates
            .sort_unstable_by(|a, b| b.priority.cmp(&a.priority).then_with(|| a.id.cmp(&b.id)));
        candidates
    }
}

impl ContinuityObservationOptions {
    fn allows(self, credential: &CredentialSnapshot) -> bool {
        if self
            .required_auth_kind
            .is_some_and(|kind| auth_kind(credential) != Some(kind))
        {
            return false;
        }
        if self.credential_policy == Some(CandidateCredentialPolicy::CodexAlphaSearchV1)
            && !alpha_search_allowed(credential)
        {
            return false;
        }
        !self.disallow_free_auth
            || !credential
                .attributes
                .get("plan_type")
                .is_some_and(|plan| plan.trim().eq_ignore_ascii_case("free"))
    }
}

pub(crate) fn auth_kind(credential: &CredentialSnapshot) -> Option<CandidateAuthKind> {
    if siwc_enabled(credential) {
        return Some(CandidateAuthKind::OAuth);
    }
    for kind in [
        credential.attributes.get("auth_kind").map(String::as_str),
        credential.metadata.get("auth_kind").and_then(Value::as_str),
    ]
    .into_iter()
    .flatten()
    {
        if ["apikey", "api_key", "api-key"]
            .iter()
            .any(|name| kind.trim().eq_ignore_ascii_case(name))
        {
            return Some(CandidateAuthKind::ApiKey);
        }
        if ["oauth", "oauth2"]
            .iter()
            .any(|name| kind.trim().eq_ignore_ascii_case(name))
        {
            return Some(CandidateAuthKind::OAuth);
        }
    }
    if credential
        .attributes
        .get("api_key")
        .is_some_and(|key| !key.trim().is_empty())
    {
        return Some(CandidateAuthKind::ApiKey);
    }
    if [
        "access_token",
        "refresh_token",
        "id_token",
        "email",
        "token_type",
        "expires_at",
        "expired",
    ]
    .iter()
    .any(|key| {
        credential
            .metadata
            .get(*key)
            .and_then(Value::as_str)
            .is_some_and(|value| !value.trim().is_empty())
    }) || ["token", "siwc", "service_account"].iter().any(|key| {
        credential
            .metadata
            .get(*key)
            .and_then(Value::as_object)
            .is_some_and(|value| !value.is_empty())
    }) {
        return Some(CandidateAuthKind::OAuth);
    }
    None
}

fn sensitive_attribute(key: &str) -> bool {
    let compact: String = key
        .trim()
        .chars()
        .filter(|c| !matches!(c, '_' | '-' | '.' | ' '))
        .map(|c| c.to_ascii_lowercase())
        .collect();
    [
        "apikey",
        "token",
        "secret",
        "cookie",
        "credential",
        "password",
        "storage",
        "authorization",
        "authheader",
        "proxyurl",
    ]
    .iter()
    .any(|fragment| compact.contains(fragment))
}
