use super::{Result, RuntimeError};
use base64::Engine;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio_util::sync::CancellationToken;

mod calls;
pub mod media;
mod tcp_proxy;
pub use calls::{
    Call, CallAccess, CallClaim, CallLease, CallOwner, CallRegistration, CallRoute, Calls,
};
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SecretAuthorization {
    pub principal: String,
    pub issuer_principal: String,
    pub issuer_provider: String,
    pub session: Value,
    pub expires_at: DateTime<Utc>,
}
pub struct ClientSecrets {
    entries: Mutex<HashMap<String, SecretAuthorization>>,
}
impl Default for ClientSecrets {
    fn default() -> Self {
        Self {
            entries: Mutex::new(HashMap::new()),
        }
    }
}
fn random(prefix: &str, size: usize) -> Result<String> {
    let mut bytes = vec![0; size];
    getrandom::fill(&mut bytes).map_err(|error| RuntimeError::Storage(error.to_string()))?;
    Ok(format!(
        "{prefix}{}",
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
    ))
}
impl ClientSecrets {
    pub fn create(
        &self,
        session: Value,
        lifetime: Option<Duration>,
        issuer_principal: String,
        issuer_provider: String,
        now: DateTime<Utc>,
    ) -> Result<(String, SecretAuthorization)> {
        let lifetime = lifetime.unwrap_or(Duration::from_secs(600));
        if !(Duration::from_secs(10)..=Duration::from_secs(7200)).contains(&lifetime) {
            return Err(RuntimeError::Invalid(
                "Realtime client secret expiry must be between 10 and 7200 seconds".into(),
            ));
        }
        if !session.is_object()
            || session["type"]
                .as_str()
                .is_some_and(|kind| !matches!(kind, "realtime" | "transcription"))
        {
            return Err(RuntimeError::Invalid(
                "Realtime session type is not supported".into(),
            ));
        }
        let token = random("ek_", 32)?;
        let authorization = SecretAuthorization {
            principal: random("sess_", 18)?,
            issuer_principal: issuer_principal.trim().into(),
            issuer_provider: issuer_provider.trim().into(),
            session,
            expires_at: now
                + chrono::Duration::from_std(lifetime)
                    .map_err(|_| RuntimeError::Invalid("expiry overflow".into()))?,
        };
        let mut entries = self
            .entries
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        entries.retain(|_, entry| entry.expires_at > now);
        if entries.len() >= 1024
            || (!authorization.issuer_principal.is_empty()
                && entries
                    .values()
                    .filter(|entry| {
                        entry.issuer_principal == authorization.issuer_principal
                            && entry.issuer_provider == authorization.issuer_provider
                    })
                    .count()
                    >= 64)
        {
            return Err(RuntimeError::Storage(
                "Realtime client secret capacity exhausted".into(),
            ));
        }
        entries.insert(token.clone(), authorization.clone());
        Ok((token, authorization))
    }
    pub fn authenticate(&self, token: &str, now: DateTime<Utc>) -> Result<SecretAuthorization> {
        let mut entries = self
            .entries
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        match entries.get(token) {
            Some(entry) if token.starts_with("ek_") && entry.expires_at > now => Ok(entry.clone()),
            _ => {
                entries.remove(token);
                Err(RuntimeError::Invalid(
                    "Realtime client secret is invalid or expired".into(),
                ))
            }
        }
    }
    pub fn close(&self) {
        self.entries
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .clear();
    }
}

pub fn selection_model(model: &str) -> String {
    let model = model.trim(); let lower = model.to_ascii_lowercase();
    if lower.is_empty() || lower == "gpt-realtime" || lower.starts_with("gpt-realtime-") || lower.contains("realtime-preview") { "gpt-live-1-codex".into() } else { model.into() }
}
