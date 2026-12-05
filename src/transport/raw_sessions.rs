use super::{ProxyConfig, TlsConfig, TransportError, TransportProfile};
use btls::ssl::{SslSession, SslSessionCacheMode, SslVersion};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};

type SessionKey = (TlsConfig, ProxyConfig, String);
#[derive(Default)]
pub(super) struct RawSessions(Mutex<VecDeque<(SessionKey, SslSession)>>);

impl RawSessions {
    pub fn configure(
        self: &Arc<Self>,
        builder: &mut btls::ssl::SslConnectorBuilder,
        tls: &TlsConfig,
        proxy: &ProxyConfig,
        authority: &str,
    ) {
        if !matches!(
            tls.profile,
            TransportProfile::ClaudeInference | TransportProfile::ClaudeOAuth
        ) {
            return;
        }
        builder.set_session_cache_mode(SslSessionCacheMode::CLIENT);
        let key = (tls.clone(), proxy.clone(), authority.to_owned());
        let cache = self.clone();
        builder.set_new_session_callback(move |_, session| {
            let Ok(mut entries) = cache.0.lock() else {
                return;
            };
            entries.retain(|(candidate, _)| candidate != &key);
            let capacity = if key.0.profile == TransportProfile::ClaudeInference {
                32
            } else {
                8
            };
            while entries
                .iter()
                .filter(|(candidate, _)| {
                    candidate.0.profile == key.0.profile && candidate.1 == key.1
                })
                .count()
                >= capacity
            {
                let Some(index) = entries.iter().position(|(candidate, _)| {
                    candidate.0.profile == key.0.profile && candidate.1 == key.1
                }) else {
                    break;
                };
                entries.remove(index);
            }
            if entries.len() >= 64 * 32 {
                entries.pop_front();
            }
            entries.push_back((key.clone(), session));
        });
    }

    pub fn take(
        &self,
        tls: &TlsConfig,
        proxy: &ProxyConfig,
        authority: &str,
    ) -> Result<Option<SslSession>, TransportError> {
        let key = (tls.clone(), proxy.clone(), authority.to_owned());
        let mut entries = self.0.lock().map_err(|_| TransportError::Poisoned)?;
        Ok(entries
            .iter()
            .position(|(candidate, _)| candidate == &key)
            .and_then(|index| {
                if entries[index].1.protocol_version() == SslVersion::TLS1_2 {
                    Some(entries[index].1.clone())
                } else {
                    entries.remove(index).map(|(_, session)| session)
                }
            }))
    }
}
