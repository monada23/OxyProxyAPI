use super::{Invocation, PluginError};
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
    pub(super) fn bind_http_proxy(&self, proxy: Arc<str>) -> Result<(), PluginError> {
        *self
            .0
            .invocation
            .http_proxy
            .lock()
            .map_err(|_| PluginError::Call("callback context poisoned".into()))? = Some(proxy);
        Ok(())
    }
    pub(super) fn belongs_to(&self, registry: &Arc<CallbackRegistry>) -> bool {
        self.0.registry.ptr_eq(&Arc::downgrade(registry))
    }
}
impl Drop for ScopeInner {
    fn drop(&mut self) {
        if let Some(registry) = self.registry.upgrade() {
            if let Ok(mut entries) = registry.entries.lock() {
                entries.remove(&self.id);
            }
        }
        self.invocation.close();
        self.watcher.abort();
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
            parent: cancellation,
            changed: Default::default(),
            closed: Default::default(),
            stream_lifetime: Default::default(),
            request_context: Default::default(),
            http_proxy: Default::default(),
        });
        self.entries
            .lock()
            .map_err(|_| PluginError::Call("callback registry poisoned".into()))?
            .insert(id.clone(), invocation.clone());
        let watched = invocation.clone();
        let watcher = tokio::spawn(async move {
            watched.cancellation.cancelled().await;
            watched.wake();
        });
        Ok(CallbackScope(Arc::new(ScopeInner {
            id,
            registry: Arc::downgrade(self),
            invocation,
            watcher: watcher.abort_handle(),
        })))
    }
    pub fn lookup(&self, id: &str) -> Result<Option<Arc<Invocation>>, String> {
        Ok(self
            .entries
            .lock()
            .map_err(|_| "callback registry poisoned")?
            .get(id)
            .cloned())
    }

    pub fn close(&self) {
        if let Ok(mut entries) = self.entries.lock() {
            for (_, entry) in entries.drain() {
                entry.close();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plugin::ContextDone;

    #[tokio::test]
    async fn resolved_callback_wait_distinguishes_close_from_cancellation() {
        let registry = Arc::new(CallbackRegistry::default());
        for (cancel_parent, reason) in [(false, ContextDone::Closed), (true, ContextDone::Canceled)]
        {
            let parent = CancellationToken::new();
            let scope = registry.open(parent.clone()).unwrap();
            let resolved = registry.lookup(scope.id()).unwrap().unwrap();
            if cancel_parent {
                parent.cancel();
            }
            drop(scope);
            assert_eq!(resolved.wait(None), Some(reason));
        }
    }
}
