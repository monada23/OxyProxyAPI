use axum::{
    Router,
    body::Body,
    http::{Request, Response, StatusCode, header},
};
use std::collections::BTreeMap;
use tokio::{net::TcpListener, sync::Mutex, task::JoinHandle};
use tokio_util::sync::CancellationToken;

/// One browser callback listener per provider port; stale sessions cannot stop replacements.
#[derive(Default)]
pub struct CallbackForwarders(Mutex<BTreeMap<u16, Forwarder>>);
struct Forwarder {
    state: String,
    cancel: CancellationToken,
    task: JoinHandle<()>,
}
impl Drop for Forwarder {
    fn drop(&mut self) {
        self.cancel.cancel();
        self.task.abort();
    }
}
impl Forwarder {
    async fn stop(mut self) {
        self.cancel.cancel();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(2), &mut self.task).await;
    }
}
impl CallbackForwarders {
    pub async fn start(&self, port: u16, state: &str, target: String) -> std::io::Result<()> {
        let mut entries = self.0.lock().await;
        if let Some(previous) = entries.remove(&port) {
            previous.stop().await;
        }
        let listener = TcpListener::bind((std::net::Ipv4Addr::UNSPECIFIED, port)).await?;
        let cancel = CancellationToken::new();
        let shutdown = cancel.clone();
        let router = Router::new().fallback(move |request: Request<Body>| {
            let mut target = target.clone();
            async move {
                if let Some(query) = request.uri().query().filter(|query| !query.is_empty()) {
                    target.push(if target.contains('?') { '&' } else { '?' });
                    target.push_str(query);
                }
                Response::builder()
                    .status(StatusCode::FOUND)
                    .header(header::CACHE_CONTROL, "no-store")
                    .header(header::LOCATION, target)
                    .body(Body::empty())
                    .expect("valid callback redirect")
            }
        });
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, router)
                .with_graceful_shutdown(shutdown.cancelled_owned())
                .await;
        });
        entries.insert(
            port,
            Forwarder {
                state: state.into(),
                cancel,
                task,
            },
        );
        Ok(())
    }
    pub async fn stop(&self, state: &str) {
        let mut entries = self.0.lock().await;
        let port = entries
            .iter()
            .find_map(|(port, entry)| (entry.state == state).then_some(*port));
        if let Some(entry) = port.and_then(|port| entries.remove(&port)) {
            entry.stop().await;
        }
    }
}
