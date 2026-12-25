use super::{Application, Config, Result, wsrelay};
use std::sync::{Arc, Weak, atomic::Ordering};

impl Application {
    pub(super) fn relay_options(app: Weak<Self>) -> wsrelay::Options {
        let disconnected = app.clone();
        wsrelay::Options {
            on_connected: Some(Arc::new(move |channel| {
                if let Some(app) = app.upgrade() {
                    app.relay_changed(channel);
                }
            })),
            on_disconnected: Some(Arc::new(move |channel, reason| {
                if !reason.0.contains("replaced by new connection") {
                    if let Some(app) = disconnected.upgrade() {
                        app.relay_changed(channel);
                    }
                }
            })),
            ..Default::default()
        }
    }

    fn relay_changed(self: &Arc<Self>, channel: &str) {
        if self.home.is_some() {
            return;
        }
        let channel = channel.to_owned();
        let app = self.clone();
        self.spawn(async move {
            // A callback queued before reload must not restore the previous configuration.
            let _reload = app.reload_gate.lock().await;
            if app.closing.load(Ordering::Acquire) {
                let mut state = app.publication.lock().await;
                app.scheduler.remove(&channel);
                app.registry.unregister(&channel);
                state.credentials.remove(channel.as_str());
                state.epochs.remove(channel.as_str());
                return Result::<()>::Ok(());
            }
            let config = app.config.read().unwrap_or_else(|e| e.into_inner()).clone();
            app.publish(config).await
        });
    }

    pub(super) fn publish_relay_config(&self, config: Arc<Config>) {
        let reset = {
            let mut current = self.config.write().unwrap_or_else(|e| e.into_inner());
            let reset = current.get("ws-auth").and_then(serde_json::Value::as_bool) == Some(false)
                && config.get("ws-auth").and_then(serde_json::Value::as_bool) != Some(false);
            *current = config;
            reset
        };
        if reset {
            self.relay.stop();
        }
    }
}
