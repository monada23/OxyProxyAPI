use super::{Result, RuntimeError};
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
    secret: String,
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
            secret: secret.trim().into(),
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
        if !self.secret.is_empty() {
            headers.insert(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&format!("Bearer {}", self.secret))
                    .map_err(|_| RuntimeError::Invalid("invalid management password".into()))?,
            );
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
    pub async fn resource(
        &self,
        method: Method,
        v8: &str,
        v0: &str,
        body: Bytes,
        headers: HeaderMap,
    ) -> Result<(HeaderMap, Bytes)> {
        let modern = self.supports_v8().await?;
        let (status, headers, bytes) = self
            .request(method, if modern { v8 } else { v0 }, body, headers)
            .await?;
        if !status.is_success() {
            return Err(RuntimeError::Storage(format!(
                "management API returned {status}: {}",
                String::from_utf8_lossy(&bytes)
            )));
        }
        Ok((headers, bytes))
    }
}
struct TerminalGuard;
impl TerminalGuard {
    fn enter() -> Result<Self> {
        terminal::enable_raw_mode()?;
        if let Err(error) = execute!(io::stdout(), EnterAlternateScreen) {
            let _ = terminal::disable_raw_mode();
            return Err(error.into());
        }
        Ok(Self)
    }
}
impl Drop for TerminalGuard {
    fn drop(&mut self) {
        let _ = execute!(io::stdout(), LeaveAlternateScreen);
        let _ = terminal::disable_raw_mode();
    }
}
#[derive(Clone, Copy)]
enum Tab {
    Dashboard,
    Config,
    Auth,
    Keys,
    OAuth,
    Logs,
}
impl Tab {
    fn from(index: usize) -> Self {
        [
            Self::Dashboard,
            Self::Config,
            Self::Auth,
            Self::Keys,
            Self::OAuth,
            Self::Logs,
        ][index]
    }
    fn paths(self) -> (&'static str, &'static str) {
        match self {
            Self::Dashboard => ("/v8/management/usage", "/v0/management/usage"),
            Self::Config => ("/v8/management/config", "/v0/management/config"),
            Self::Auth => ("/v8/management/auth-files", "/v0/management/auth-files"),
            Self::Keys => (
                "/v8/management/config/access/api-keys",
                "/v0/management/api-keys",
            ),
            Self::OAuth => ("/v8/management/auth-files", "/v0/management/auth-files"),
            Self::Logs => ("/v8/management/logs", "/v0/management/logs"),
        }
    }
}

pub async fn run(client: Arc<ManagementClient>, cancel: CancellationToken) -> Result<()> {
    let _guard = TerminalGuard::enter()?;
    let backend = CrosstermBackend::new(io::stdout());
    let mut terminal = Terminal::new(backend)?;
    let mut tab = 0;
    let mut content = String::new();
    let mut status = String::new();
    let mut edit = None::<String>;
    let mut scroll = 0u16;
    let mut etag = None;
    let mut refresh = true;
    loop {
        if refresh {
            let (v8, v0) = Tab::from(tab).paths();
            match client
                .resource(Method::GET, v8, v0, Bytes::new(), HeaderMap::new())
                .await
            {
                Ok((headers, bytes)) => {
                    etag = headers.get(http::header::ETAG).cloned();
                    content = serde_json::from_slice::<serde_json::Value>(&bytes)
                        .ok()
                        .and_then(|value| serde_json::to_string_pretty(&value).ok())
                        .unwrap_or_else(|| String::from_utf8_lossy(&bytes).into());
                    status = "Loaded".into();
                }
                Err(error) => status = error.to_string(),
            };
            refresh = false;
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
            let titles = [
                "Dashboard",
                "Configuration",
                "Credentials",
                "API Keys",
                "OAuth",
                "Logs",
            ]
            .into_iter()
            .map(Line::from)
            .collect::<Vec<_>>();
            frame.render_widget(
                Tabs::new(titles)
                    .select(tab)
                    .highlight_style(Style::default().fg(Color::Cyan))
                    .block(Block::default().borders(Borders::ALL).title("CLIProxyAPI")),
                areas[0],
            );
            frame.render_widget(
                Paragraph::new(edit.as_deref().unwrap_or(&content))
                    .wrap(Wrap { trim: false })
                    .scroll((scroll, 0))
                    .block(Block::default().borders(Borders::ALL)),
                areas[1],
            );
            let hint = if edit.is_some() {
                "Ctrl-S save | Esc cancel | Enter newline"
            } else {
                "Tab switch | r refresh | e edit Config/Keys | : METHOD /path JSON | q quit"
            };
            frame.render_widget(
                Paragraph::new(format!("{hint}\n{status}"))
                    .block(Block::default().borders(Borders::ALL)),
                areas[2],
            );
        })?;
        if cancel.is_cancelled() {
            break;
        }
        let event = tokio::task::spawn_blocking(|| {
            if event::poll(Duration::from_millis(100))? {
                Ok(Some(event::read()?))
            } else {
                Ok::<_, io::Error>(None)
            }
        })
        .await??;
        let Some(Event::Key(key)) = event else {
            continue;
        };
        if let Some(buffer) = &mut edit {
            match key.code {
                KeyCode::Esc => {
                    edit = None;
                }
                KeyCode::Char('s') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                    let source = buffer.clone();
                    let result = if let Some(command) = source.strip_prefix(':') {
                        execute_command(&client, command).await
                    } else {
                        let (v8, v0) = Tab::from(tab).paths();
                        let mut headers = HeaderMap::new();
                        if let Some(etag) = &etag {
                            headers.insert(http::header::IF_MATCH, etag.clone());
                        }
                        let body = serde_json::from_str::<serde_json::Value>(&source)
                            .map_err(RuntimeError::from);
                        match body {
                            Ok(value) => client
                                .resource(
                                    Method::PUT,
                                    v8,
                                    v0,
                                    Bytes::from(serde_json::to_vec(&value)?),
                                    headers,
                                )
                                .await
                                .map(|(_, bytes)| String::from_utf8_lossy(&bytes).into_owned()),
                            Err(error) => Err(error),
                        }
                    };
                    match result {
                        Ok(message) => {
                            status = message;
                            edit = None;
                            refresh = true;
                        }
                        Err(error) => status = error.to_string(),
                    };
                }
                KeyCode::Backspace => {
                    buffer.pop();
                }
                KeyCode::Enter => buffer.push('\n'),
                KeyCode::Char(character) => buffer.push(character),
                _ => {}
            }
            continue;
        }
        match key.code {
            KeyCode::Char('q') | KeyCode::Esc => break,
            KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL) => break,
            KeyCode::Tab => {
                tab = (tab + 1) % 6;
                scroll = 0;
                refresh = true;
            }
            KeyCode::BackTab => {
                tab = (tab + 5) % 6;
                scroll = 0;
                refresh = true;
            }
            KeyCode::Char('r') => refresh = true,
            KeyCode::Down => scroll = scroll.saturating_add(1),
            KeyCode::Up => scroll = scroll.saturating_sub(1),
            KeyCode::Char('e') if tab == 1 || tab == 3 => edit = Some(content.clone()),
            KeyCode::Char(':') => edit = Some(":".into()),
            _ => {}
        }
    }
    terminal.show_cursor()?;
    Ok(())
}
async fn execute_command(client: &ManagementClient, command: &str) -> Result<String> {
    let mut parts = command.trim().splitn(3, ' ');
    let method: Method = parts
        .next()
        .unwrap_or_default()
        .parse()
        .map_err(|_| RuntimeError::Invalid("invalid method".into()))?;
    let path = parts
        .next()
        .ok_or_else(|| RuntimeError::Invalid("missing path".into()))?;
    if !path.starts_with("/v8/management/") && !path.starts_with("/v0/management/") {
        return Err(RuntimeError::Invalid("management path required".into()));
    }
    let body = parts.next().unwrap_or_default();
    if !body.is_empty() {
        let _: serde_json::Value = serde_json::from_str(body)?;
    }
    let (status, _, bytes) = client
        .request(
            method,
            path,
            Bytes::copy_from_slice(body.as_bytes()),
            HeaderMap::new(),
        )
        .await?;
    if !status.is_success() {
        return Err(RuntimeError::Storage(format!(
            "{status}: {}",
            String::from_utf8_lossy(&bytes)
        )));
    }
    Ok(String::from_utf8_lossy(&bytes).into())
}
