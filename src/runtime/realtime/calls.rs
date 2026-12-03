use super::media::MediaSession;
use crate::core::{CredentialId, RequestContext};
use crate::runtime::{Result, RuntimeError};
use chrono::{DateTime, Utc};
use serde_json::Value;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug, Default)]
pub struct CallRoute {
    pub credential_id: CredentialId,
    pub model: Arc<str>,
    pub session_id: Arc<str>,
    pub parent_session_id: Arc<str>,
    pub context: Option<Arc<RequestContext>>,
}
#[derive(Clone, Debug, Default)]
pub struct CallOwner {
    pub principal: Arc<str>,
    pub provider: Arc<str>,
    pub client_secret_principal: Arc<str>,
}
pub enum CallAccess<'a> {
    Owner {
        principal: &'a str,
        provider: &'a str,
    },
    ClientSecret {
        principal: &'a str,
    },
}
impl CallOwner {
    fn permits(&self, access: &CallAccess<'_>) -> bool {
        match access {
            CallAccess::ClientSecret { principal } => {
                !self.client_secret_principal.is_empty()
                    && *principal == self.client_secret_principal.as_ref()
            }
            CallAccess::Owner {
                principal,
                provider,
            } => {
                self.principal.is_empty()
                    || (*principal == self.principal.as_ref()
                        && *provider == self.provider.as_ref())
            }
        }
    }
}
#[derive(Default)]
pub struct CallRegistration {
    pub call_id: String,
    pub route: CallRoute,
    pub owner: CallOwner,
    pub session: Value,
    pub media: Option<Arc<MediaSession>>,
    pub cancel: CancellationToken,
}
pub struct Call {
    pub id: String,
    pub route: CallRoute,
    pub owner: CallOwner,
    pub session: Value,
    pub created_at: DateTime<Utc>,
    pub cancel: CancellationToken,
    pub media: Option<Arc<MediaSession>>,
    slot: Mutex<Option<OwnedSemaphorePermit>>,
}
impl Call {
    pub async fn close(&self) -> Result<()> {
        self.cancel.cancel();
        self.slot
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .take();
        if let Some(media) = &self.media {
            media.close().await?;
        }
        Ok(())
    }
}
struct Entry {
    call: Arc<Call>,
    claimed: bool,
    expires_at: DateTime<Utc>,
}
pub struct Calls {
    entries: Mutex<HashMap<String, Entry>>,
    capacity: Arc<Semaphore>,
    changed: Notify,
    clock: Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>,
}
pub enum CallClaim {
    Missing,
    Forbidden,
    Busy,
    Acquired(CallLease),
}
pub struct CallLease {
    pub call: Arc<Call>,
    store: Arc<Calls>,
    finished: bool,
}
impl CallLease {
    pub async fn complete(mut self) -> Result<()> {
        self.finished = true;
        self.store.complete(&self.call).await
    }
}
impl Drop for CallLease {
    fn drop(&mut self) {
        if !self.finished {
            self.store.release(&self.call, (self.store.clock)());
        }
    }
}
fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
}
impl Calls {
    pub fn new(max: usize) -> Self {
        Self::with_clock(max, Arc::new(Utc::now))
    }
    pub fn with_clock(max: usize, clock: Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>) -> Self {
        Self {
            entries: Mutex::new(HashMap::new()),
            capacity: Arc::new(Semaphore::new(max)),
            changed: Notify::new(),
            clock,
        }
    }
    pub async fn insert(
        &self,
        registration: CallRegistration,
        now: DateTime<Utc>,
    ) -> Result<Arc<Call>> {
        if !valid_id(&registration.call_id) {
            return Err(RuntimeError::Invalid("invalid realtime call ID".into()));
        }
        let slot =
            if registration.media.is_some() {
                Some(self.capacity.clone().try_acquire_owned().map_err(|_| {
                    RuntimeError::Storage("Realtime media capacity exhausted".into())
                })?)
            } else {
                None
            };
        let call = Arc::new(Call {
            id: registration.call_id,
            route: registration.route,
            owner: registration.owner,
            session: registration.session,
            created_at: now,
            cancel: registration.cancel,
            media: registration.media,
            slot: Mutex::new(slot),
        });
        let previous = self
            .entries
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .insert(
                call.id.clone(),
                Entry {
                    call: call.clone(),
                    claimed: false,
                    expires_at: now + chrono::Duration::hours(1),
                },
            );
        self.changed.notify_one();
        if let Some(previous) = previous {
            previous.call.close().await?;
        }
        Ok(call)
    }
    pub fn get(&self, id: &str, access: CallAccess<'_>, now: DateTime<Utc>) -> Option<Arc<Call>> {
        let entries = self
            .entries
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let entry = entries.get(id)?;
        (entry.call.owner.permits(&access) && (entry.claimed || entry.expires_at > now))
            .then(|| entry.call.clone())
    }
    pub fn claim(
        self: &Arc<Self>,
        id: &str,
        access: CallAccess<'_>,
        now: DateTime<Utc>,
    ) -> CallClaim {
        if !valid_id(id) {
            return CallClaim::Missing;
        }
        let mut entries = self
            .entries
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let Some(entry) = entries.get_mut(id) else {
            return CallClaim::Missing;
        };
        if !entry.claimed && entry.expires_at <= now {
            return CallClaim::Missing;
        }
        if !entry.call.owner.permits(&access) {
            return CallClaim::Forbidden;
        }
        if entry.claimed {
            return CallClaim::Busy;
        }
        entry.claimed = true;
        self.changed.notify_one();
        CallClaim::Acquired(CallLease {
            call: entry.call.clone(),
            store: self.clone(),
            finished: false,
        })
    }
    pub fn release(&self, call: &Arc<Call>, now: DateTime<Utc>) -> bool {
        let mut entries = self
            .entries
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let Some(entry) = entries
            .get_mut(&call.id)
            .filter(|entry| Arc::ptr_eq(&entry.call, call) && entry.claimed)
        else {
            return false;
        };
        entry.claimed = false;
        entry.expires_at = now + chrono::Duration::hours(1);
        self.changed.notify_one();
        true
    }
    pub async fn complete(&self, call: &Arc<Call>) -> Result<()> {
        {
            let mut entries = self
                .entries
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            if entries
                .get(&call.id)
                .is_some_and(|entry| Arc::ptr_eq(&entry.call, call))
            {
                entries.remove(&call.id);
            }
        }
        self.changed.notify_one();
        call.close().await
    }
    pub async fn remove(
        &self,
        id: &str,
        access: CallAccess<'_>,
        now: DateTime<Utc>,
    ) -> Result<bool> {
        let Some(call) = self.get(id, access, now) else {
            return Ok(false);
        };
        self.complete(&call).await?;
        Ok(true)
    }
    pub async fn cleanup(&self, now: DateTime<Utc>) -> Result<usize> {
        let stale = {
            let mut entries = self
                .entries
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            let ids: Vec<_> = entries
                .iter()
                .filter(|(_, entry)| !entry.claimed && entry.expires_at <= now)
                .map(|(id, _)| id.clone())
                .collect();
            ids.into_iter()
                .filter_map(|id| entries.remove(&id).map(|entry| entry.call))
                .collect::<Vec<_>>()
        };
        let count = stale.len();
        let mut failure = None;
        for call in stale {
            if let Err(error) = call.close().await {
                failure.get_or_insert(error);
            }
        }
        self.changed.notify_one();
        if let Some(error) = failure {
            return Err(error);
        }
        Ok(count)
    }
    pub async fn run_cleanup(self: Arc<Self>, cancel: CancellationToken) -> Result<()> {
        loop {
            let changed = self.changed.notified();
            let now = (self.clock)();
            let next = self
                .entries
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .values()
                .filter(|entry| !entry.claimed)
                .map(|entry| entry.expires_at)
                .min();
            let delay = next.map(|next| (next - now).to_std().unwrap_or(Duration::ZERO));
            match delay {
                Some(delay) => {
                    tokio::select! {_=cancel.cancelled()=>return self.close().await,_=changed=>{},_=tokio::time::sleep(delay)=>{self.cleanup((self.clock)()).await?;}}
                }
                None => {
                    tokio::select! {_=cancel.cancelled()=>return self.close().await,_=changed=>{}}
                }
            }
        }
    }
    pub async fn close(&self) -> Result<()> {
        let calls = self
            .entries
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .drain()
            .map(|(_, entry)| entry.call)
            .collect::<Vec<_>>();
        let mut failure = None;
        for call in calls {
            if let Err(error) = call.close().await {
                failure.get_or_insert(error);
            }
        }
        if let Some(error) = failure {
            return Err(error);
        }
        Ok(())
    }
}
