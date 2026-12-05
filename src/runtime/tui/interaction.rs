use super::client::{config_value, flatten_provider_keys};
use super::*;
use crossterm::event::KeyEvent;
use serde_json::{Value, json};
use std::fmt::Write as _;

const FIELDS: &[(&str, &str)] = &[
    ("port", "readonly"),
    ("host", "readonly"),
    ("debug", "bool"),
    ("proxy-url", "string"),
    ("request-retry", "int"),
    ("max-retry-interval", "int"),
    ("force-model-prefix", "string"),
    ("logging-to-file", "bool"),
    ("logs-max-total-size-mb", "int"),
    ("error-logs-max-files", "int"),
    ("usage-statistics-enabled", "bool"),
    ("request-log", "bool"),
    ("quota-exceeded/switch-project", "bool"),
    ("quota-exceeded/switch-preview-model", "bool"),
    ("routing/strategy", "string"),
    ("ws-auth", "bool"),
];
const PROVIDERS: &[&str] = &[
    "claude",
    "codex",
    "antigravity",
    "kimi",
    "kimi-ai",
    "xai",
    "meta",
];
#[derive(Clone, Debug)]
pub(super) enum Action {
    Load(usize),
    Password(String),
    Config(&'static str, Value),
    Key(Option<usize>, Option<String>, Option<String>),
    Fields(String, &'static str, Value),
    Command(String),
    Start(String, u64),
    Poll(String, u64),
    Cancel(String),
    Callback(String, String, String),
}
pub(super) enum Update {
    Loaded(usize, Value, Vec<Value>, Vec<String>, Value, bool),
    Authenticated,
    Changed,
    Message(String),
    Started(Value, u64),
    Polled(Value, u64),
}
impl Action {
    pub async fn execute(self, client: Arc<ManagementClient>) -> Result<Update> {
        match self {
            Self::Password(password) => {
                *client.secret.write().unwrap_or_else(|p| p.into_inner()) = password;
                *client.v8.lock().await = None;
                client.config_document().await?;
                Ok(Update::Authenticated)
            }
            Self::Load(tab) => {
                let modern = client.supports_v8().await?;
                let mut doc = Value::Null;
                let mut files = Vec::new();
                let mut keys = Vec::new();
                let mut providers = Value::Null;
                if tab == 0 || tab == 1 || tab == 3 {
                    doc = client.config_document().await?;
                }
                if tab == 0 || tab == 2 {
                    let data = client
                        .json_resource(
                            Method::GET,
                            "/v8/management/credentials",
                            "/v0/management/auth-files",
                            None,
                        )
                        .await?;
                    files =
                        serde_json::from_value(data.get("files").cloned().unwrap_or(json!([])))?;
                }
                if tab == 0 || tab == 3 {
                    let node = if modern {
                        doc.pointer("/access/api-keys")
                    } else {
                        doc.get("api-keys")
                    };
                    keys = serde_json::from_value(
                        node.filter(|v| !v.is_null()).cloned().unwrap_or(json!([])),
                    )?;
                }
                if tab == 3 {
                    let mut lists = serde_json::Map::new();
                    for provider in [
                        "gemini",
                        "interactions",
                        "claude",
                        "codex",
                        "xai",
                        "vertex",
                        "openai-compatibility",
                    ] {
                        let entries = if modern {
                            flatten_provider_keys(provider, &doc["api-keys"][provider])
                        } else {
                            let key = if provider == "openai-compatibility" {
                                provider.to_owned()
                            } else {
                                format!("{provider}-api-key")
                            };
                            let path = format!("/v0/management/{key}");
                            client
                                .json_resource(Method::GET, &path, &path, None)
                                .await
                                .ok()
                                .and_then(|v| v.get(&key).cloned())
                                .and_then(|v| v.as_array().cloned())
                                .unwrap_or_default()
                        };
                        lists.insert(provider.into(), Value::Array(entries));
                    }
                    providers = Value::Object(lists);
                }
                if tab == 5 {
                    doc = client
                        .json_resource(
                            Method::GET,
                            "/v8/management/observability/logs?limit=200",
                            "/v0/management/logs?limit=200",
                            None,
                        )
                        .await?;
                }
                Ok(Update::Loaded(tab, doc, files, keys, providers, modern))
            }
            Self::Config(path, value) => {
                client.set_config_field(path, value).await?;
                Ok(Update::Changed)
            }
            Self::Key(index, expected, value) => {
                client
                    .mutate_key(index, expected.as_deref(), value.as_deref())
                    .await?;
                Ok(Update::Changed)
            }
            Self::Fields(name, key, value) => {
                client.credential_fields(&name, key, value).await?;
                Ok(Update::Changed)
            }
            Self::Command(command) => {
                execute_command(&client, &command).await?;
                Ok(Update::Changed)
            }
            Self::Start(provider, generation) => {
                let data: Value = serde_json::from_str(
                    &execute_command(&client, &format!("oauth {provider}")).await?,
                )?;
                if data["url"].as_str().is_none_or(str::is_empty) {
                    return Err(RuntimeError::Storage("no OAuth URL returned".into()));
                }
                Ok(Update::Started(data, generation))
            }
            Self::Poll(state, generation) => Ok(Update::Polled(
                serde_json::from_str(
                    &execute_command(&client, &format!("oauth-status {state}")).await?,
                )?,
                generation,
            )),
            Self::Cancel(state) => {
                execute_command(&client, &format!("oauth-cancel {state}")).await?;
                Ok(Update::Message("OAuth session cancelled".into()))
            }
            Self::Callback(provider, state, redirect_url) => {
                client
                    .json_resource(
                        Method::POST,
                        "/v8/management/oauth/callback",
                        "/v0/management/oauth-callback",
                        Some(
                            json!({"provider":provider,"state":state,"redirect_url":redirect_url}),
                        ),
                    )
                    .await?;
                Ok(Update::Message(
                    "Callback submitted; waiting for authorization".into(),
                ))
            }
        }
    }
}
#[derive(Clone)]
enum Target {
    Password,
    Config(usize),
    Key(Option<usize>, Option<String>),
    Field(String, &'static str),
    Callback,
    Command,
}
struct Input {
    target: Target,
    text: String,
}
#[derive(Clone)]
enum Confirm {
    Key(usize, String),
    Credential(String),
}
struct OAuth {
    generation: u64,
    state: String,
    provider: String,
    url: String,
    user_code: String,
    device: bool,
    deadline: tokio::time::Instant,
    next: tokio::time::Instant,
    errors: usize,
    polling: bool,
}
pub(super) struct Ui {
    pub tab: usize,
    cursors: [usize; 6],
    pub scroll: u16,
    pub status: String,
    config: Value,
    modern: bool,
    files: Vec<Value>,
    keys: Vec<String>,
    providers: Value,
    input: Option<Input>,
    confirm: Option<Confirm>,
    expanded: Option<usize>,
    authenticated: bool,
    pub logs_enabled: bool,
    standalone: bool,
    logs: Vec<String>,
    pub log_after: i64,
    filter: u8,
    auto_scroll: bool,
    oauth: Option<OAuth>,
    generation: u64,
}
impl Ui {
    pub fn new(standalone: bool, password: &str) -> Self {
        Self {
            tab: 0,
            cursors: [0; 6],
            scroll: 0,
            status: String::new(),
            config: Value::Null,
            modern: true,
            files: Vec::new(),
            keys: Vec::new(),
            providers: Value::Null,
            input: (!standalone).then(|| Input {
                target: Target::Password,
                text: password.into(),
            }),
            confirm: None,
            expanded: None,
            authenticated: standalone,
            logs_enabled: true,
            standalone,
            logs: Vec::new(),
            log_after: 0,
            filter: 0,
            auto_scroll: true,
            oauth: None,
            generation: 0,
        }
    }
    pub fn hint(&self) -> &'static str {
        if matches!(
            self.input.as_ref().map(|v| &v.target),
            Some(Target::Password)
        ) {
            return "Management password | Enter connect | Ctrl-C quit";
        }
        if self.input.is_some() {
            return "Enter save | Esc cancel";
        }
        if self.confirm.is_some() {
            return "Delete selected entry? y / n";
        }
        match self.tab {
            1 => "j/k select | Enter/Space edit or toggle | r refresh | Tab switch | q quit",
            2 => {
                "j/k select | Enter details | e enable/disable | 1 prefix | 2 proxy | 3 priority | R refresh token | d delete"
            }
            3 => "j/k select | a add | e edit | d delete | c copy | r refresh",
            4 => "j/k select | Enter login | c enter callback | Esc cancel session",
            5 => "a auto-scroll | c clear | 1 all | 2 info | 3 warn | 4 error | Ctrl-C quit",
            _ => "r refresh | Tab switch | q quit",
        }
    }
    pub fn content(&self) -> String {
        if let Some(input) = &self.input {
            let value = if matches!(input.target, Target::Password) {
                "*".repeat(input.text.chars().count())
            } else {
                input.text.clone()
            };
            return format!("{}\n\n{value}", self.hint());
        }
        let mut out = String::new();
        match self.tab {
            0 => {
                let active = self.files.iter().filter(|f| f["disabled"] != true).count();
                let _ = write!(
                    out,
                    "Connected\nAPI keys: {}\nCredentials: {} ({active} active)\n\n{}",
                    self.keys.len(),
                    self.files.len(),
                    serde_json::to_string_pretty(&self.config).unwrap_or_default()
                );
            }
            1 => {
                for (index, (path, kind)) in FIELDS.iter().enumerate() {
                    let value = config_value(&self.config, path, self.modern);
                    let shown = if value.is_null() {
                        if *kind == "bool" {
                            "false"
                        } else if *kind == "int" {
                            "0"
                        } else {
                            ""
                        }
                        .into()
                    } else if let Some(value) = value.as_str() {
                        value.into()
                    } else {
                        value.to_string()
                    };
                    let _ = writeln!(
                        out,
                        "{} {path}: {shown}{}",
                        if index == self.cursors[1] { ">" } else { " " },
                        if *kind == "readonly" {
                            " (read only)"
                        } else {
                            ""
                        }
                    );
                }
            }
            2 => {
                for (index, file) in self.files.iter().enumerate() {
                    let _ = writeln!(
                        out,
                        "{} {} {} {}",
                        if index == self.cursors[2] { ">" } else { " " },
                        file["name"].as_str().unwrap_or_default(),
                        file["provider"]
                            .as_str()
                            .or_else(|| file["type"].as_str())
                            .unwrap_or_default(),
                        if file["disabled"] == true {
                            "disabled"
                        } else if file["requires_sign_in"] == true {
                            "sign-in required"
                        } else {
                            "active"
                        }
                    );
                    if self.expanded == Some(index) {
                        let _ = writeln!(
                            out,
                            "{}",
                            serde_json::to_string_pretty(file).unwrap_or_default()
                        );
                    }
                }
            }
            3 => {
                for (index, key) in self.keys.iter().enumerate() {
                    let _ = writeln!(
                        out,
                        "{} {key}",
                        if index == self.cursors[3] { ">" } else { " " }
                    );
                }
                let _ = write!(
                    out,
                    "\nUpstream credentials (read only)\n{}",
                    serde_json::to_string_pretty(&self.providers).unwrap_or_default()
                );
            }
            4 => {
                if let Some(oauth) = &self.oauth {
                    let _ = write!(
                        out,
                        "{}\n{}\nUser code: {}\nWaiting for authorization",
                        oauth.provider, oauth.url, oauth.user_code
                    );
                } else {
                    for (index, provider) in PROVIDERS.iter().enumerate() {
                        let _ = writeln!(
                            out,
                            "{} {provider}",
                            if index == self.cursors[4] { ">" } else { " " }
                        );
                    }
                }
            }
            5 => {
                for line in &self.logs {
                    let show = match self.filter {
                        1 => !line.contains("[debug]"),
                        2 => {
                            line.contains("[warn")
                                || line.contains("[error]")
                                || line.contains("[fatal]")
                        }
                        3 => {
                            line.contains("[error]")
                                || line.contains("[fatal]")
                                || line.contains("[panic]")
                        }
                        _ => true,
                    };
                    if show {
                        let _ = writeln!(out, "{line}");
                    }
                }
            }
            _ => {}
        }
        out
    }
}
impl Ui {
    pub fn complete(&mut self, result: Result<Update>) -> Vec<Action> {
        let update = match result {
            Ok(update) => update,
            Err(error) => {
                self.status = error.to_string();
                return Vec::new();
            }
        };
        match update {
            Update::Authenticated => {
                self.authenticated = true;
                self.input = None;
                return vec![Action::Load(0)];
            }
            Update::Loaded(tab, doc, files, keys, providers, modern) => {
                self.modern = modern;
                if tab == 0 || tab == 1 || tab == 3 {
                    self.config = doc.clone();
                    self.logs_enabled = self.standalone
                        || config_value(&self.config, "logging-to-file", modern)
                            .as_bool()
                            .unwrap_or(false);
                }
                if tab == 0 || tab == 2 {
                    self.files = files;
                    self.cursors[2] = self.cursors[2].min(self.files.len().saturating_sub(1));
                }
                if tab == 0 || tab == 3 {
                    self.keys = keys;
                    self.cursors[3] = self.cursors[3].min(self.keys.len().saturating_sub(1));
                }
                if tab == 3 {
                    self.providers = providers;
                }
                if tab == 5 {
                    self.add_logs(&doc);
                }
                self.status = "Loaded".into();
            }
            Update::Changed => {
                self.status = "Updated".into();
                return vec![Action::Load(self.tab)];
            }
            Update::Message(message) => self.status = message,
            Update::Started(doc, generation) => {
                let state = doc["state"].as_str().unwrap_or_default().to_owned();
                if generation != self.generation {
                    return if state.is_empty() {
                        Vec::new()
                    } else {
                        vec![Action::Cancel(state)]
                    };
                }
                let provider = PROVIDERS[self.cursors[4]].to_owned();
                let device = doc["flow"] == "device"
                    || doc["user_code"].as_str().is_some_and(|v| !v.is_empty())
                    || matches!(provider.as_str(), "kimi" | "kimi-ai" | "xai" | "meta");
                let seconds = doc["expires_in"]
                    .as_u64()
                    .filter(|v| *v > 0)
                    .unwrap_or(if device { 1800 } else { 300 });
                let now = tokio::time::Instant::now();
                self.oauth = Some(OAuth {
                    generation,
                    state,
                    provider,
                    url: doc["url"].as_str().unwrap_or_default().into(),
                    user_code: doc["user_code"].as_str().unwrap_or_default().into(),
                    device,
                    deadline: now + Duration::from_secs(seconds),
                    next: now + Duration::from_secs(2),
                    errors: 0,
                    polling: false,
                });
                if !device {
                    self.input = Some(Input {
                        target: Target::Callback,
                        text: String::new(),
                    });
                }
            }
            Update::Polled(doc, generation) => {
                let Some(oauth) = self.oauth.as_mut().filter(|o| o.generation == generation) else {
                    return Vec::new();
                };
                oauth.polling = false;
                oauth.errors = 0;
                oauth.next = tokio::time::Instant::now() + Duration::from_secs(2);
                match doc["status"].as_str().unwrap_or_default() {
                    "wait" => {}
                    "error" => {
                        self.status = format!(
                            "OAuth failed: {}",
                            doc["error"].as_str().unwrap_or_default()
                        );
                        self.oauth = None;
                        self.input = None;
                    }
                    _ => {
                        self.status = "OAuth completed".into();
                        self.oauth = None;
                        self.input = None;
                    }
                }
            }
        }
        Vec::new()
    }
    pub fn add_logs(&mut self, doc: &Value) {
        let lines = doc["lines"]
            .as_array()
            .map(|lines| lines.iter().filter_map(Value::as_str).map(str::to_owned).collect())
            .unwrap_or_default();
        self.add_hook_logs(lines);
        self.log_after = self
            .log_after
            .max(doc["latest-timestamp"].as_i64().unwrap_or_default());
    }
    pub fn add_hook_logs(&mut self, lines: Vec<String>) {
        self.logs.extend(lines);
        if self.logs.len() > 5000 {
            self.logs.drain(..self.logs.len() - 5000);
        }
        if self.auto_scroll {
            self.scroll = self.logs.len().saturating_sub(10).min(u16::MAX as usize) as u16;
        }
    }
    pub fn poll(&mut self) -> Option<Action> {
        let oauth = self.oauth.as_mut()?;
        let now = tokio::time::Instant::now();
        if now >= oauth.deadline {
            self.status = "OAuth timed out".into();
            self.oauth = None;
            self.input = None;
            return None;
        }
        if !oauth.polling && now >= oauth.next {
            oauth.polling = true;
            return Some(Action::Poll(oauth.state.clone(), oauth.generation));
        }
        None
    }
    pub fn poll_failed(&mut self, generation: u64, error: &RuntimeError) {
        if let Some(oauth) = self.oauth.as_mut().filter(|o| o.generation == generation) {
            oauth.polling = false;
            oauth.errors += 1;
            oauth.next = tokio::time::Instant::now() + Duration::from_secs(2);
            if oauth.errors >= 5 {
                self.status = format!("OAuth status failed: {error}");
                self.oauth = None;
                self.input = None;
            }
        }
    }
    pub fn cancel_oauth(&mut self) -> Option<Action> {
        self.generation += 1;
        self.input = None;
        self.oauth.take().map(|o| Action::Cancel(o.state))
    }
    pub fn key(&mut self, key: KeyEvent) -> Result<(bool, Vec<Action>)> {
        if key.code == KeyCode::Char('c') && key.modifiers.contains(KeyModifiers::CONTROL) {
            return Ok((true, Vec::new()));
        }
        if let Some(input) = &mut self.input {
            match key.code {
                KeyCode::Esc => {
                    if matches!(input.target, Target::Callback) {
                        return Ok((false, self.cancel_oauth().into_iter().collect()));
                    }
                    if !matches!(input.target, Target::Password) {
                        self.input = None;
                    }
                }
                KeyCode::Backspace => {
                    input.text.pop();
                }
                KeyCode::Char(ch) => {
                    let max = if matches!(input.target, Target::Callback) {
                        2048
                    } else {
                        512
                    };
                    if input.text.chars().count() < max {
                        input.text.push(ch);
                    }
                }
                KeyCode::Enter => {
                    let target = input.target.clone();
                    let password = matches!(target, Target::Password);
                    let text = input.text.clone();
                    let action =
                        match target {
                            Target::Password => {
                                if text.trim().is_empty() {
                                    return Err(RuntimeError::Invalid(
                                        "management password required".into(),
                                    ));
                                }
                                Action::Password(text.trim().into())
                            }
                            Target::Config(index) => {
                                let (path, kind) = FIELDS[index];
                                let value = if kind == "int" {
                                    json!(text.parse::<i64>().map_err(
                                        |_| RuntimeError::Invalid("invalid integer".into())
                                    )?)
                                } else {
                                    json!(text)
                                };
                                Action::Config(path, value)
                            }
                            Target::Key(index, expected) => {
                                if text.trim().is_empty() {
                                    self.input = None;
                                    return Ok((false, Vec::new()));
                                }
                                Action::Key(index, expected, Some(text.trim().into()))
                            }
                            Target::Field(name, field) => {
                                let value = if field == "priority" {
                                    json!(text.parse::<i64>().map_err(
                                        |_| RuntimeError::Invalid("invalid integer".into())
                                    )?)
                                } else {
                                    json!(text)
                                };
                                Action::Fields(name, field, value)
                            }
                            Target::Callback => {
                                let Some(oauth) = &self.oauth else {
                                    return Ok((false, Vec::new()));
                                };
                                if text.is_empty() {
                                    return Ok((false, Vec::new()));
                                }
                                Action::Callback(oauth.provider.clone(), oauth.state.clone(), text)
                            }
                            Target::Command => Action::Command(text),
                        };
                    if !password {
                        self.input = None;
                    }
                    return Ok((false, vec![action]));
                }
                _ => {}
            }
            return Ok((false, Vec::new()));
        }
        if let Some(confirm) = self.confirm.clone() {
            match key.code {
                KeyCode::Char('y' | 'Y') => {
                    self.confirm = None;
                    return Ok((
                        false,
                        vec![match confirm {
                            Confirm::Key(index, expected) => {
                                Action::Key(Some(index), Some(expected), None)
                            }
                            Confirm::Credential(name) => Action::Command(format!("delete {name}")),
                        }],
                    ));
                }
                KeyCode::Esc | KeyCode::Char('n' | 'N') => self.confirm = None,
                _ => {}
            }
            return Ok((false, Vec::new()));
        }
        if !self.authenticated {
            return Ok((false, Vec::new()));
        }
        match key.code {
            KeyCode::Char('q') if self.tab != 5 => return Ok((true, Vec::new())),
            KeyCode::Tab | KeyCode::BackTab => {
                let count = if self.logs_enabled { 6 } else { 5 };
                self.tab = (self.tab
                    + if key.code == KeyCode::Tab {
                        1
                    } else {
                        count - 1
                    })
                    % count;
                self.scroll = 0;
                return Ok((false, vec![Action::Load(self.tab)]));
            }
            KeyCode::Char('r') => return Ok((false, vec![Action::Load(self.tab)])),
            KeyCode::Char(':') => {
                self.input = Some(Input {
                    target: Target::Command,
                    text: String::new(),
                });
                return Ok((false, Vec::new()));
            }
            _ => {}
        }
        let cursor = self.cursors[self.tab];
        let len = match self.tab {
            1 => FIELDS.len(),
            2 => self.files.len(),
            3 => self.keys.len(),
            4 => PROVIDERS.len(),
            _ => 0,
        };
        match key.code {
            KeyCode::Down | KeyCode::Char('j') => {
                if len > 0 {
                    self.cursors[self.tab] = if self.tab == 2 || self.tab == 3 {
                        (cursor + 1) % len
                    } else {
                        (cursor + 1).min(len - 1)
                    };
                } else {
                    self.scroll = self.scroll.saturating_add(1);
                    self.auto_scroll = false;
                }
            }
            KeyCode::Up | KeyCode::Char('k') => {
                if len > 0 {
                    self.cursors[self.tab] = if self.tab == 2 || self.tab == 3 {
                        (cursor + len - 1) % len
                    } else {
                        cursor.saturating_sub(1)
                    };
                } else {
                    self.scroll = self.scroll.saturating_sub(1);
                    self.auto_scroll = false;
                }
            }
            KeyCode::Enter | KeyCode::Char(' ') if self.tab == 1 => {
                let (path, kind) = FIELDS[cursor];
                let value = config_value(&self.config, path, self.modern);
                if kind == "bool" {
                    return Ok((
                        false,
                        vec![Action::Config(
                            path,
                            json!(!value.as_bool().unwrap_or(false)),
                        )],
                    ));
                }
                if kind != "readonly" {
                    let text = value.as_str().map(str::to_owned).unwrap_or_else(|| {
                        if value.is_null() {
                            if kind == "int" {
                                "0".into()
                            } else {
                                String::new()
                            }
                        } else {
                            value.to_string()
                        }
                    });
                    self.input = Some(Input {
                        target: Target::Config(cursor),
                        text,
                    });
                }
            }
            KeyCode::Enter | KeyCode::Char(' ') if self.tab == 2 => {
                self.expanded = if self.expanded == Some(cursor) {
                    None
                } else {
                    Some(cursor)
                }
            }
            KeyCode::Char('e' | 'E') if self.tab == 2 => {
                if let Some(file) = self.files.get(cursor) {
                    let name = file["name"].as_str().unwrap_or_default();
                    return Ok((
                        false,
                        vec![Action::Command(format!(
                            "{} {name}",
                            if file["disabled"] == true {
                                "enable"
                            } else {
                                "disable"
                            }
                        ))],
                    ));
                }
            }
            KeyCode::Char('1' | '2' | '3') if self.tab == 2 => {
                if let Some(file) = self.files.get(cursor) {
                    let field = match key.code {
                        KeyCode::Char('1') => "prefix",
                        KeyCode::Char('2') => "proxy_url",
                        _ => "priority",
                    };
                    self.input = Some(Input {
                        target: Target::Field(
                            file["name"].as_str().unwrap_or_default().into(),
                            field,
                        ),
                        text: file[field].as_str().map(str::to_owned).unwrap_or_else(|| {
                            if file[field].is_null() {
                                String::new()
                            } else {
                                file[field].to_string()
                            }
                        }),
                    });
                }
            }
            KeyCode::Char('R') if self.tab == 2 => {
                if let Some(file) = self.files.get(cursor) {
                    return Ok((
                        false,
                        vec![Action::Command(format!(
                            "refresh {}",
                            file["name"].as_str().unwrap_or_default()
                        ))],
                    ));
                }
            }
            KeyCode::Char('d' | 'D') if self.tab == 2 => {
                if let Some(file) = self.files.get(cursor) {
                    self.confirm = Some(Confirm::Credential(
                        file["name"].as_str().unwrap_or_default().into(),
                    ));
                }
            }
            KeyCode::Char('a') if self.tab == 3 => {
                self.input = Some(Input {
                    target: Target::Key(None, None),
                    text: String::new(),
                })
            }
            KeyCode::Char('e') if self.tab == 3 => {
                if let Some(key) = self.keys.get(cursor) {
                    self.input = Some(Input {
                        target: Target::Key(Some(cursor), Some(key.clone())),
                        text: key.clone(),
                    });
                }
            }
            KeyCode::Char('d') if self.tab == 3 => {
                if let Some(key) = self.keys.get(cursor) {
                    self.confirm = Some(Confirm::Key(cursor, key.clone()));
                }
            }
            KeyCode::Char('c') if self.tab == 3 => {
                if let Some(key) = self.keys.get(cursor) {
                    copy_clipboard(key)?;
                    self.status = "Copied".into();
                }
            }
            KeyCode::Enter if self.tab == 4 && self.oauth.is_none() => {
                self.generation += 1;
                return Ok((
                    false,
                    vec![Action::Start(PROVIDERS[cursor].into(), self.generation)],
                ));
            }
            KeyCode::Char('c' | 'C') if self.tab == 4 => {
                if self.oauth.as_ref().is_some_and(|o| !o.device) {
                    self.input = Some(Input {
                        target: Target::Callback,
                        text: String::new(),
                    });
                }
            }
            KeyCode::Esc if self.tab == 4 => {
                return Ok((false, self.cancel_oauth().into_iter().collect()));
            }
            KeyCode::Char('a') if self.tab == 5 => self.auto_scroll = !self.auto_scroll,
            KeyCode::Char('c') if self.tab == 5 => {
                self.logs.clear();
                self.scroll = 0;
            }
            KeyCode::Char('1' | '2' | '3' | '4') if self.tab == 5 => {
                self.filter = match key.code {
                    KeyCode::Char('2') => 1,
                    KeyCode::Char('3') => 2,
                    KeyCode::Char('4') => 3,
                    _ => 0,
                }
            }
            _ => {}
        }
        Ok((false, Vec::new()))
    }
}
fn copy_clipboard(text: &str) -> Result<()> {
    #[cfg(target_os = "macos")]
    let mut command = std::process::Command::new("pbcopy");
    #[cfg(target_os = "windows")]
    let mut command = std::process::Command::new("clip");
    #[cfg(not(any(target_os = "macos", target_os = "windows")))]
    let mut command = {
        let mut command =
            std::process::Command::new(if std::env::var_os("WAYLAND_DISPLAY").is_some() {
                "wl-copy"
            } else {
                "xclip"
            });
        if std::env::var_os("WAYLAND_DISPLAY").is_none() {
            command.args(["-selection", "clipboard"]);
        }
        command
    };
    let mut child = command.stdin(std::process::Stdio::piped()).spawn()?;
    if let Some(mut stdin) = child.stdin.take() {
        stdin.write_all(text.as_bytes())?;
    }
    if !child.wait()?.success() {
        return Err(RuntimeError::Storage("clipboard command failed".into()));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn press(ui: &mut Ui, code: KeyCode) -> Vec<Action> {
        ui.key(KeyEvent::new(code, KeyModifiers::NONE)).unwrap().1
    }
    #[test]
    fn credential_keyboard_targets_selected_identity_and_delete_requires_confirmation() {
        let mut ui = Ui::new(true, "");
        ui.tab = 2;
        ui.complete(Ok(Update::Loaded(
            2,
            Value::Null,
            vec![
                json!({"name":"a.json","disabled":false,"priority":3}),
                json!({"name":"b.json","disabled":true}),
            ],
            Vec::new(),
            Value::Null,
            true,
        )));
        assert!(
            matches!(&press(&mut ui,KeyCode::Char('e'))[..],[Action::Command(command)]if command=="disable a.json")
        );
        press(&mut ui, KeyCode::Char('j'));
        assert!(
            matches!(&press(&mut ui,KeyCode::Char('R'))[..],[Action::Command(command)]if command=="refresh b.json")
        );
        assert!(press(&mut ui, KeyCode::Char('d')).is_empty());
        assert!(press(&mut ui, KeyCode::Char('n')).is_empty());
        press(&mut ui, KeyCode::Char('d'));
        assert!(
            matches!(&press(&mut ui,KeyCode::Char('y'))[..],[Action::Command(command)]if command=="delete b.json")
        );
        ui.cursors[2] = 0;
        press(&mut ui, KeyCode::Char('3'));
        press(&mut ui, KeyCode::Backspace);
        press(&mut ui, KeyCode::Char('9'));
        assert!(
            matches!(&press(&mut ui,KeyCode::Enter)[..],[Action::Fields(name,"priority",value)]if name=="a.json"&&*value==json!(9))
        );
    }
    #[test]
    fn key_edit_binds_original_value_even_if_background_refresh_reorders() {
        let mut ui = Ui::new(true, "");
        ui.tab = 3;
        ui.keys = vec!["old".into(), "other".into()];
        press(&mut ui, KeyCode::Char('e'));
        ui.keys.swap(0, 1);
        assert!(
            matches!(&press(&mut ui,KeyCode::Enter)[..],[Action::Key(Some(0),Some(expected),Some(value))]if expected=="old"&&value=="old")
        );
        press(&mut ui, KeyCode::Char('a'));
        press(&mut ui, KeyCode::Char('x'));
        assert!(
            matches!(&press(&mut ui,KeyCode::Enter)[..],[Action::Key(None,None,Some(value))]if value=="x")
        );
    }
    #[tokio::test(start_paused = true)]
    async fn oauth_cancel_fences_late_start_and_poll_errors_are_bounded() {
        let mut ui = Ui::new(true, "");
        ui.tab = 4;
        assert!(
            matches!(&press(&mut ui,KeyCode::Enter)[..],[Action::Start(provider,1)]if provider=="claude")
        );
        press(&mut ui, KeyCode::Esc);
        let cancelled = ui.complete(Ok(Update::Started(
            json!({"url":"http://fixture","state":"stale"}),
            1,
        )));
        assert!(matches!(&cancelled[..],[Action::Cancel(state)]if state=="stale"));
        press(&mut ui, KeyCode::Enter);
        ui.complete(Ok(Update::Started(
            json!({"url":"http://fixture","state":"current","expires_in":10}),
            3,
        )));
        tokio::time::advance(Duration::from_secs(2)).await;
        assert!(matches!(ui.poll(),Some(Action::Poll(state,3))if state=="current"));
        for _ in 0..5 {
            ui.poll_failed(3, &RuntimeError::Invalid("fixture".into()));
        }
        assert!(ui.oauth.is_none());
        assert!(ui.status.contains("OAuth status failed"));
    }
    #[test]
    fn config_keyboard_toggles_effective_v8_values_and_logs_filters() {
        let mut ui = Ui::new(true, "");
        ui.tab = 1;
        ui.cursors[1] = 2;
        ui.config = json!({"observability":{"logs":{"debug":true}}});
        assert!(matches!(
            &press(&mut ui, KeyCode::Enter)[..],
            [Action::Config("debug", Value::Bool(false))]
        ));
        ui.tab = 5;
        ui.add_logs(
            &json!({"lines":["[debug] d","[info] i","[warn] w","[error] e"],"latest-timestamp":40}),
        );
        press(&mut ui, KeyCode::Char('4'));
        assert_eq!(ui.content(), "[error] e\n");
        press(&mut ui, KeyCode::Char('c'));
        assert!(ui.content().is_empty());
        assert_eq!(ui.log_after, 40);
    }
    #[tokio::test]
    async fn standalone_app_log_hook_feeds_tui_log_tab() {
        let home = crate::logging::HomeAppForwarder::start(1);
        let logger = Arc::new(
            crate::logging::AppLogger::new(std::env::temp_dir(), false, 0, home.clone()).unwrap(),
        );
        let (hook, _guard) = logger.install_tui_hook();
        logger.write_line(b"[error] fixture entry\n").unwrap();
        let mut ui = Ui::new(true, "");
        ui.tab = 5;
        ui.add_hook_logs(hook.drain());
        assert_eq!(ui.content(), "[error] fixture entry\n");
        home.stop().await;
    }
}
