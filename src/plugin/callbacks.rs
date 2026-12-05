use super::{Invocation, PluginError};
use serde_json::Value;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, Weak},
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[derive(Default)]
pub(super) struct CallbackRegistry {
    entries: Mutex<HashMap<String, Arc<Invocation>>>,
}

#[derive(Clone)]
pub struct CallbackScope(Arc<ScopeInner>);
struct ScopeInner {
    id: String,
    registry: Weak<CallbackRegistry>,
    invocation: Arc<Invocation>,
    watcher: tokio::task::AbortHandle,
}
impl CallbackScope {
    pub fn id(&self) -> &str {
        &self.0.id
    }
    pub fn cancellation(&self) -> CancellationToken {
        self.0.invocation.cancellation.clone()
    }
    pub fn bind_request(
        &self,
        context: Arc<crate::core::RequestContext>,
    ) -> Result<(), PluginError> {
        let mut bound = self
            .0
            .invocation
            .request_context
            .lock()
            .map_err(|_| PluginError::Call("callback context poisoned".into()))?;
        if bound.is_some() {
            return Err(PluginError::Call(
                "callback request context is already bound".into(),
            ));
        }
        *bound = Some(context);
        Ok(())
    }
    pub(super) fn belongs_to(&self, registry: &Arc<CallbackRegistry>) -> bool {
        self.0.registry.ptr_eq(&Arc::downgrade(registry))
    }
}
impl Drop for ScopeInner {
    fn drop(&mut self) {
        self.invocation.cancel();
        self.watcher.abort();
        if let Some(registry) = self.registry.upgrade() {
            if let Ok(mut entries) = registry.entries.lock() {
                entries.remove(&self.id);
            }
        }
    }
}
impl CallbackRegistry {
    pub fn open(
        self: &Arc<Self>,
        cancellation: CancellationToken,
    ) -> Result<CallbackScope, PluginError> {
        let id = Uuid::new_v4().to_string();
        let invocation = Arc::new(Invocation {
            cancellation: cancellation.child_token(),
            ..Invocation::default()
        });
        self.entries
            .lock()
            .map_err(|_| PluginError::Call("callback registry poisoned".into()))?
            .insert(id.clone(), invocation.clone());
        let watched = invocation.clone();
        let watcher = tokio::spawn(async move {
            watched.cancellation.cancelled().await;
            watched.cancel();
        });
        Ok(CallbackScope(Arc::new(ScopeInner {
            id,
            registry: Arc::downgrade(self),
            invocation,
            watcher: watcher.abort_handle(),
        })))
    }
    pub fn resolve(&self, body: &[u8]) -> Result<Option<(String, Arc<Invocation>)>, String> {
        let request: Value = serde_json::from_slice(body).map_err(|e| e.to_string())?;
        let id = request
            .get("host_callback_id")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let entries = self
            .entries
            .lock()
            .map_err(|_| "callback registry poisoned")?;
        if !id.is_empty() {
            return Ok(entries.get(id).map(|entry| (id.to_owned(), entry.clone())));
        }
        // Legacy native clients omitted the context identity. Never bind one to
        // an arbitrary request when several native invocations are in flight.
        if entries.len() == 1 {
            Ok(entries
                .iter()
                .next()
                .map(|(id, entry)| (id.clone(), entry.clone())))
        } else {
            Ok(None)
        }
    }
    pub fn close(&self) {
        if let Ok(mut entries) = self.entries.lock() {
            for entry in entries.values() {
                entry.cancellation.cancel();
                entry.cancel();
            }
            entries.clear();
        }
    }
}
