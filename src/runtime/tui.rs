mod client;
mod i18n;
mod interaction;

use super::{Result, RuntimeError};
use crate::logging::AppLogHook;
use crate::transport::{
    ConnectionPool, ProxyConfig, Transport, TransportProfile, TransportRequest,
};
use bytes::Bytes;
use crossterm::{
    event::{self, Event, KeyCode, KeyModifiers},
    execute,
    terminal::{self, EnterAlternateScreen, LeaveAlternateScreen},
};
use http::{HeaderMap, HeaderValue, Method, StatusCode};
use ratatui::{
    Terminal,
    backend::CrosstermBackend,
    layout::{Constraint, Direction, Layout},
    style::{Color, Style},
    text::Line,
    widgets::{Block, Borders, Paragraph, Tabs, Wrap},
};
use std::{
    io::{self, Write},
    sync::Arc,
    time::Duration,
};
use tokio_util::sync::CancellationToken;

pub struct ManagementClient {
    base: String,
    secret: std::sync::RwLock<String>,
    transport: Arc<Transport>,
    v8: tokio::sync::Mutex<Option<bool>>,
}
impl ManagementClient {
    pub fn new(base: String, secret: String, transport: Arc<Transport>) -> Self {
        let base = base.trim().trim_end_matches('/');
        Self {
            base: if base.is_empty() {
                "http://127.0.0.1:8317".into()
            } else if base.starts_with("http://") || base.starts_with("https://") {
                base.into()
            } else {
                format!("http://{base}")
            },
            secret: std::sync::RwLock::new(secret.trim().into()),
            transport,
            v8: tokio::sync::Mutex::new(None),
        }
    }
    pub async fn request(
        &self,
        method: Method,
        path: &str,
        body: Bytes,
        extra: HeaderMap,
    ) -> Result<(StatusCode, HeaderMap, Bytes)> {
        let mut headers = extra;
        {
            let secret = self.secret.read().unwrap_or_else(|p| p.into_inner());
            if !secret.is_empty() {
                headers.insert(
                    http::header::AUTHORIZATION,
                    HeaderValue::from_str(&format!("Bearer {secret}"))
                        .map_err(|_| RuntimeError::Invalid("invalid management password".into()))?,
                );
            }
        }
        if !body.is_empty() && !headers.contains_key(http::header::CONTENT_TYPE) {
            headers.insert(
                http::header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            );
        }
        let response = self
            .transport
            .send(TransportRequest {
                method,
                uri: format!("{}{path}", self.base)
                    .parse()
                    .map_err(|_| RuntimeError::Invalid("invalid management URL".into()))?,
                headers,
                ordered_headers: Vec::new(),
                body,
                profile: TransportProfile::Standard,
                proxy: ProxyConfig::Direct,
                tls: None,
                pool: ConnectionPool::Shared,
                timeout: Some(Duration::from_secs(10)),
            })
            .await
            .map_err(|error| RuntimeError::Storage(error.to_string()))?;
        let bytes = axum::body::to_bytes(response.body, 32 * 1024 * 1024)
            .await
            .map_err(|error| RuntimeError::Storage(error.to_string()))?;
        Ok((response.status, response.headers, bytes))
    }
    pub async fn supports_v8(&self) -> Result<bool> {
        let mut cached = self.v8.lock().await;
        if let Some(value) = *cached {
            return Ok(value);
        }
        let (status, _, bytes) = self
            .request(
                Method::GET,
                "/v8/management/config",
                Bytes::new(),
                HeaderMap::new(),
            )
            .await?;
        if matches!(
            status,
            StatusCode::NOT_FOUND | StatusCode::METHOD_NOT_ALLOWED | StatusCode::NOT_IMPLEMENTED
        ) {
            *cached = Some(false);
            return Ok(false);
        }
        if status == StatusCode::OK {
            let _: serde_json::Value = serde_json::from_slice(&bytes)?;
            *cached = Some(true);
            return Ok(true);
        }
        Err(RuntimeError::Storage(format!(
            "management API probe returned {status}"
        )))
    }
    pub async fn preflight(&self) -> Result<()> {
        if !self.supports_v8().await? {
            let (status, _, bytes) = self
                .request(
                    Method::GET,
                    "/v0/management/config",
                    Bytes::new(),
                    HeaderMap::new(),
                )
                .await?;
            if !status.is_success() {
                return Err(RuntimeError::Storage(format!(
                    "management API probe returned {status}: {}",
                    String::from_utf8_lossy(&bytes)
                )));
            }
            let _: serde_json::Value = serde_json::from_slice(&bytes)?;
        }
        Ok(())
    }
    pub async fn resource(
        &self,
        method: Method,
        v8: &str,
        v0: &str,
        body: Bytes,
        headers: HeaderMap,
    ) -> Result<(HeaderMap, Bytes)> {
        let modern = self.supports_v8().await?;
        let (mut status, mut response_headers, mut bytes) = self
            .request(
                method.clone(),
                if modern { v8 } else { v0 },
                body.clone(),
                headers.clone(),
            )
            .await?;
        if modern
            && v8 != v0
            && matches!(
                status,
                StatusCode::METHOD_NOT_ALLOWED | StatusCode::NOT_IMPLEMENTED
            )
        {
            (status, response_headers, bytes) = self.request(method, v0, body, headers).await?;
        }
        if !status.is_success() {
            return Err(RuntimeError::Storage(format!(
                "management API returned {status}: {}",
                String::from_utf8_lossy(&bytes)
            )));
        }
        Ok((response_headers, bytes))
    }
}
struct TerminalGuard {
    writer: io::Stdout,
}
impl TerminalGuard {
    fn enter() -> Result<Self> {
        terminal::enable_raw_mode()?;
        let mut guard = Self {
            writer: io::stdout(),
        };
        execute!(&mut guard.writer, EnterAlternateScreen)?;
        Ok(guard)
    }
}
impl Drop for TerminalGuard {
    fn drop(&mut self) {
        let _ = execute!(&mut self.writer, LeaveAlternateScreen);
        let _ = terminal::disable_raw_mode();
    }
}

pub async fn run(client: Arc<ManagementClient>, cancel: CancellationToken) -> Result<()> {
    run_mode(client, cancel, false, None).await
}

pub async fn run_mode(
    client: Arc<ManagementClient>,
    cancel: CancellationToken,
    standalone: bool,
    log_hook: Option<Arc<AppLogHook>>,
) -> Result<()> {
    client.preflight().await?;
    use interaction::{Action, Ui};
    let mut terminal_guard = TerminalGuard::enter()?;
    let mut terminal = Terminal::new(CrosstermBackend::new(&mut terminal_guard.writer))?;
    let password = client
        .secret
        .read()
        .unwrap_or_else(|p| p.into_inner())
        .clone();
    let mut ui = Ui::new(standalone, &password);
    let mut actions = if standalone {
        vec![Action::Load(0)]
    } else {
        Vec::new()
    };
    let mut tasks = tokio::task::JoinSet::new();
    let mut logs_at = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        if let Some(hook) = &log_hook {
            ui.add_hook_logs(hook.drain());
        }
        for action in actions.drain(..) {
            let client = client.clone();
            let generation = if let Action::Poll(_, generation) = &action {
                Some(*generation)
            } else {
                None
            };
            tasks.spawn(async move { (generation, action.execute(client).await) });
        }
        while let Some(result) = tasks.try_join_next() {
            let (generation, result) = result?;
            if let (Some(generation), Err(error)) = (generation, &result) {
                ui.poll_failed(generation, error);
            } else {
                actions.extend(ui.complete(result));
            }
        }
        if let Some(action) = ui.poll() {
            actions.push(action);
        }
        if ui.tab == 5 && tokio::time::Instant::now() >= logs_at {
            let client = client.clone();
            let after = ui.log_after;
            tasks.spawn(async move {
                let v8 = format!("/v8/management/observability/logs?after={after}&limit=200");
                let v0 = format!("/v0/management/logs?after={after}&limit=200");
                let result = client
                    .json_resource(Method::GET, &v8, &v0, None)
                    .await
                    .map(|doc| {
                        interaction::Update::Loaded(
                            5,
                            doc,
                            Vec::new(),
                            Vec::new(),
                            serde_json::Value::Null,
                            true,
                        )
                    });
                (None, result)
            });
            logs_at = tokio::time::Instant::now() + Duration::from_secs(2);
        }
        terminal.draw(|frame| {
            let areas = Layout::default()
                .direction(Direction::Vertical)
                .constraints([
                    Constraint::Length(3),
                    Constraint::Min(1),
                    Constraint::Length(3),
                ])
                .split(frame.area());
            let labels = ui.tabs();
            let titles = labels
                .iter()
                .take(if ui.logs_enabled { 6 } else { 5 })
                .map(|s| Line::from(*s))
                .collect::<Vec<_>>();
            frame.render_widget(
                Tabs::new(titles)
                    .select(ui.tab)
                    .highlight_style(Style::default().fg(Color::Cyan))
                    .block(Block::default().borders(Borders::ALL).title("CLIProxyAPI")),
                areas[0],
            );
            frame.render_widget(
                Paragraph::new(ui.content())
                    .wrap(Wrap { trim: false })
                    .scroll((ui.viewport_scroll(areas[1].height.saturating_sub(2)), 0))
                    .block(Block::default().borders(Borders::ALL)),
                areas[1],
            );
            frame.render_widget(
                Paragraph::new(format!("{}\n{}", ui.footer(), ui.status))
                    .block(Block::default().borders(Borders::ALL)),
                areas[2],
            );
        })?;
        if cancel.is_cancelled() {
            break;
        }
        let event = tokio::task::spawn_blocking(|| {
            if event::poll(Duration::from_millis(50))? {
                Ok(Some(event::read()?))
            } else {
                Ok::<_, io::Error>(None)
            }
        })
        .await??;
        if let Some(Event::Key(key)) = event {
            match ui.key(key) {
                Ok((quit, next)) => {
                    actions.extend(next);
                    if quit {
                        break;
                    }
                }
                Err(error) => ui.status = error.to_string(),
            }
        }
    }
    if let Some(action) = ui.cancel_oauth() {
        actions.push(action);
    }
    for action in actions {
        let _ = action.execute(client.clone()).await;
    }
    // A late start must be cancelled on the server rather than saving credentials after exit.
    while let Some(result) = tasks.join_next().await {
        let (_, result) = result?;
        for action in ui.complete(result) {
            let _ = action.execute(client.clone()).await;
        }
    }
    terminal.show_cursor()?;
    Ok(())
}
async fn execute_command(client: &ManagementClient, command: &str) -> Result<String> {
    let (verb, arguments) = command
        .trim()
        .split_once(' ')
        .unwrap_or((command.trim(), ""));
    let (method, path, body) = match verb {
        "enable" | "disable" | "refresh" | "delete" => {
            if arguments.trim().is_empty() {
                return Err(RuntimeError::Invalid("credential name required".into()));
            }
            let modern = client.supports_v8().await?;
            let base = if modern {
                "/v8/management/credentials"
            } else {
                "/v0/management/auth-files"
            };
            match verb {
                "enable" | "disable" => (
                    Method::PATCH,
                    format!("{base}/status"),
                    serde_json::to_vec(
                        &serde_json::json!({"name":arguments,"disabled":verb=="disable"}),
                    )?,
                ),
                "refresh" => (
                    Method::POST,
                    format!("{base}/refresh"),
                    serde_json::to_vec(&if arguments == "all" {
                        serde_json::json!({"all":true})
                    } else {
                        serde_json::json!({"name":arguments})
                    })?,
                ),
                _ => (
                    Method::DELETE,
                    format!(
                        "{base}?{}",
                        url::form_urlencoded::Serializer::new(String::new())
                            .append_pair("name", arguments)
                            .finish()
                    ),
                    Vec::new(),
                ),
            }
        }
        "oauth" | "oauth-status" | "oauth-cancel" => {
            if arguments.trim().is_empty() {
                return Err(RuntimeError::Invalid(
                    "OAuth provider or state required".into(),
                ));
            }
            let modern = client.supports_v8().await?;
            if verb == "oauth" {
                if !matches!(
                    arguments,
                    "codex"
                        | "claude"
                        | "antigravity"
                        | "kimi"
                        | "kimi-ai"
                        | "xai"
                        | "copilot"
                        | "devin"
                        | "meta"
                ) {
                    return Err(RuntimeError::Invalid("unknown OAuth provider".into()));
                }
                let query = url::form_urlencoded::Serializer::new(String::new())
                    .append_pair("provider", arguments)
                    .append_pair("is_webui", "true")
                    .finish();
                let path = if modern {
                    format!("/v8/management/oauth/auth-url?{query}")
                } else {
                    format!(
                        "/v0/management/{}-auth-url?is_webui=true",
                        if arguments == "claude" {
                            "anthropic"
                        } else {
                            arguments
                        }
                    )
                };
                (Method::GET, path, Vec::new())
            } else {
                let query = url::form_urlencoded::Serializer::new(String::new())
                    .append_pair("state", arguments)
                    .finish();
                let path = if modern {
                    format!(
                        "/v8/management/oauth/{}?{query}",
                        if verb == "oauth-status" {
                            "status"
                        } else {
                            "session"
                        }
                    )
                } else {
                    format!(
                        "/v0/management/{}?{query}",
                        if verb == "oauth-status" {
                            "get-auth-status"
                        } else {
                            "oauth-session"
                        }
                    )
                };
                (
                    if verb == "oauth-status" {
                        Method::GET
                    } else {
                        Method::DELETE
                    },
                    path,
                    Vec::new(),
                )
            }
        }
        _ => {
            let method: Method = verb
                .parse()
                .map_err(|_| RuntimeError::Invalid("invalid method".into()))?;
            let (path, body) = arguments.split_once(' ').unwrap_or((arguments, ""));
            if !path.starts_with("/v8/management/") && !path.starts_with("/v0/management/") {
                return Err(RuntimeError::Invalid("management path required".into()));
            }
            if !body.is_empty() {
                let _: serde_json::Value = serde_json::from_str(body)?;
            }
            (method, path.to_owned(), body.as_bytes().to_vec())
        }
    };
    let (mut status, _, mut bytes) = client
        .request(
            method.clone(),
            &path,
            Bytes::from(body.clone()),
            HeaderMap::new(),
        )
        .await?;
    if matches!(
        status,
        StatusCode::METHOD_NOT_ALLOWED | StatusCode::NOT_IMPLEMENTED
    ) && client.supports_v8().await?
        && path.starts_with("/v8/management/")
    {
        let fallback = match verb {
            "enable" | "disable" | "refresh" | "delete" => {
                path.replace("/v8/management/credentials", "/v0/management/auth-files")
            }
            "oauth" => format!(
                "/v0/management/{}-auth-url?is_webui=true",
                if arguments == "claude" {
                    "anthropic"
                } else {
                    arguments
                }
            ),
            "oauth-status" => path.replace(
                "/v8/management/oauth/status",
                "/v0/management/get-auth-status",
            ),
            "oauth-cancel" => path.replace(
                "/v8/management/oauth/session",
                "/v0/management/oauth-session",
            ),
            _ => path.clone(),
        };
        if fallback != path {
            (status, _, bytes) = client
                .request(method, &fallback, Bytes::from(body), HeaderMap::new())
                .await?;
        }
    }
    if !status.is_success() {
        return Err(RuntimeError::Storage(format!(
            "{status}: {}",
            String::from_utf8_lossy(&bytes)
        )));
    }
    Ok(String::from_utf8_lossy(&bytes).into())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn management_actions_use_real_v8_routes_and_do_not_fallback_on_business_errors() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorded = seen.clone();
        let app = axum::Router::new().fallback(move |request: axum::extract::Request| {
            let recorded = recorded.clone();
            async move {
                assert_eq!(
                    request.headers()[http::header::AUTHORIZATION],
                    "Bearer fixture"
                );
                let method = request.method().clone();
                let path = request.uri().to_string();
                let body = axum::body::to_bytes(request.into_body(), 1024)
                    .await
                    .unwrap();
                recorded.lock().unwrap().push((method, path.clone(), body));
                if path.contains("missing") {
                    (StatusCode::NOT_FOUND, "missing")
                } else {
                    (StatusCode::OK, "{}")
                }
            }
        });
        let cancel = CancellationToken::new();
        let stopped = cancel.clone();
        let peer = tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(stopped.cancelled_owned())
                .await
                .unwrap();
        });
        let client = ManagementClient::new(
            format!("http://{address}"),
            "fixture".into(),
            Arc::new(Transport::new(Default::default()).unwrap()),
        );
        for command in [
            "disable a name.json",
            "enable a name.json",
            "refresh all",
            "oauth codex",
            "oauth-status s/a?",
            "oauth-cancel s/a?",
        ] {
            execute_command(&client, command).await.unwrap();
        }
        assert!(execute_command(&client, "delete missing").await.is_err());
        assert_eq!(client::config_path("routing/strategy"), "routing/strategy");
        assert_eq!(client::config_path("proxy-url"), "requests/proxy-url");
        {
            let requests = seen.lock().unwrap();
            assert_eq!(requests[0].1, "/v8/management/config");
            assert_eq!(requests[1].0, Method::PATCH);
            assert_eq!(requests[1].1, "/v8/management/credentials/status");
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&requests[1].2).unwrap(),
                serde_json::json!({"name":"a name.json","disabled":true})
            );
            assert_eq!(requests[3].1, "/v8/management/credentials/refresh");
            assert_eq!(
                requests[4].1,
                "/v8/management/oauth/auth-url?provider=codex&is_webui=true"
            );
            assert_eq!(requests[5].1, "/v8/management/oauth/status?state=s%2Fa%3F");
            assert_eq!(requests[6].0, Method::DELETE);
            assert_eq!(requests[6].1, "/v8/management/oauth/session?state=s%2Fa%3F");
            assert_eq!(requests.len(), 8);
        }
        cancel.cancel();
        peer.await.unwrap();
    }
}
