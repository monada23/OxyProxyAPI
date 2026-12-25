use axum::{
    Router,
    extract::{
        OriginalUri, State,
        ws::{WebSocketUpgrade, rejection::WebSocketUpgradeRejection},
    },
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
    routing::any,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

mod http;
mod session;
pub use http::{HTTPRequest, HTTPResponse, NonStreamError, StreamEvent};
use session::Session;

pub const PENDING_CAPACITY: usize = 64;
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Message {
    #[serde(default, deserialize_with = "null_as_default")]
    pub id: String,
    #[serde(rename = "type", default, deserialize_with = "null_as_default")]
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload: Option<Map<String, Value>>,
}

fn null_as_default<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(Option::<String>::deserialize(deserializer)?.unwrap_or_default())
}
#[derive(Clone, Debug, thiserror::Error)]
#[error("{0}")]
pub struct RelayError(pub String);
impl RelayError {
    pub(crate) fn closed() -> Self {
        Self("websocket session closed".into())
    }
    pub(crate) fn cancelled() -> Self {
        Self("context canceled".into())
    }
}
pub type ProviderFactory =
    Arc<dyn Fn(&HeaderMap, &Uri) -> Result<String, RelayError> + Send + Sync>;
pub type Connected = Arc<dyn Fn(&str) + Send + Sync>;
pub type Disconnected = Arc<dyn Fn(&str, &RelayError) + Send + Sync>;
#[derive(Default)]
pub struct Options {
    pub path: String,
    pub provider_factory: Option<ProviderFactory>,
    pub on_connected: Option<Connected>,
    pub on_disconnected: Option<Disconnected>,
}
pub struct Manager {
    path: String,
    options: Options,
    sessions: Mutex<HashMap<String, Arc<Session>>>,
}
impl Manager {
    pub fn new(options: Options) -> Arc<Self> {
        let path = options.path.trim();
        let path = if path.is_empty() {
            "/v1/ws".into()
        } else if path.starts_with('/') {
            path.to_owned()
        } else {
            format!("/{path}")
        };
        Arc::new(Self {
            path,
            options,
            sessions: Mutex::new(HashMap::new()),
        })
    }
    pub fn path(&self) -> &str {
        &self.path
    }
    pub fn routes(self: &Arc<Self>) -> Router {
        Router::new()
            .route(self.path(), any(upgrade))
            .with_state(self.clone())
    }
    pub fn connected(&self, provider: &str) -> bool {
        self.sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains_key(&provider.trim().to_lowercase())
    }
    pub fn providers(&self) -> Vec<String> {
        let mut providers: Vec<_> = self
            .sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .keys()
            .cloned()
            .collect();
        providers.sort_unstable();
        providers
    }
    pub fn stop(&self) {
        let sessions =
            std::mem::take(&mut *self.sessions.lock().unwrap_or_else(|p| p.into_inner()));
        for (_, session) in sessions {
            session.close(RelayError("wsrelay: manager stopped".into()));
        }
    }
    pub async fn send(
        &self,
        provider: &str,
        message: Message,
        cancel: CancellationToken,
    ) -> Result<mpsc::Receiver<Message>, RelayError> {
        let session = self
            .sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&provider.trim().to_lowercase())
            .cloned()
            .ok_or_else(|| RelayError(format!("wsrelay: provider {provider} not connected")))?;
        session.request(message, cancel).await
    }
    fn remove(&self, session: &Session, cause: &RelayError) {
        {
            let mut sessions = self.sessions.lock().unwrap_or_else(|p| p.into_inner());
            if sessions
                .get(&session.provider)
                .is_some_and(|current| current.id == session.id)
            {
                sessions.remove(&session.provider);
            }
        }
        if let Some(callback) = &self.options.on_disconnected {
            callback(&session.provider, cause);
        }
    }
    async fn accept(
        self: Arc<Self>,
        socket: axum::extract::ws::WebSocket,
        headers: HeaderMap,
        uri: Uri,
    ) {
        let mut entropy = [0; 16];
        if getrandom::fill(&mut entropy).is_err() {
            return;
        }
        let mut id = String::with_capacity(25);
        id.push_str("aistudio-");
        for byte in entropy {
            id.push(b"abcdefghijklmnopqrstuvwxyz0123456789"[usize::from(byte) % 36] as char);
        }
        let provider = match &self.options.provider_factory {
            Some(factory) => match factory(&headers, &uri) {
                Ok(name) if !name.trim().is_empty() => name.trim().to_lowercase(),
                Ok(_) => id.clone(),
                Err(_) => return,
            },
            None => id.clone(),
        };
        let (session, outgoing) = Session::new(id, provider.clone(), Arc::downgrade(&self));
        let replaced = self
            .sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(provider.clone(), session.clone());
        if let Some(replaced) = replaced {
            replaced.close(RelayError("replaced by new connection".into()));
        }
        if let Some(callback) = &self.options.on_connected {
            callback(&provider);
        }
        session.run(socket, outgoing).await;
    }
}
async fn upgrade(
    State(manager): State<Arc<Manager>>,
    OriginalUri(uri): OriginalUri,
    method: Method,
    headers: HeaderMap,
    websocket: Result<WebSocketUpgrade, WebSocketUpgradeRejection>,
) -> Response {
    if uri.path() != manager.path() {
        return StatusCode::NOT_FOUND.into_response();
    }
    if method != Method::GET {
        return StatusCode::NOT_FOUND.into_response();
    }
    let websocket = match websocket {
        Ok(websocket) => websocket,
        Err(error) => return error.into_response(),
    };
    websocket
        .max_message_size(64 << 20)
        .max_frame_size(64 << 20)
        .on_upgrade(move |socket| manager.accept(socket, headers, uri))
}
