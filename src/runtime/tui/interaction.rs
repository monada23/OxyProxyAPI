use super::client::{config_value, flatten_provider_keys};
use super::i18n::Locale;
use super::*;
use crossterm::event::KeyEvent;
use serde_json::{Value, json};
use std::fmt::Write as _;

// CPA keeps field labels in English; section headings use the active dictionary.
const FIELDS: &[(&str, &str, &str, &str)] = &[
    ("port", "readonly", "Port", "section_server"),
    ("host", "readonly", "Host", "section_server"),
    ("debug", "bool", "Debug", "section_server"),
    ("proxy-url", "string", "Proxy URL", "section_server"),
    ("request-retry", "int", "Request Retry", "section_server"),
    (
        "max-retry-interval",
        "int",
        "Max Retry Interval (s)",
        "section_server",
    ),
    (
        "force-model-prefix",
        "string",
        "Force Model Prefix",
        "section_server",
    ),
    (
        "logging-to-file",
        "bool",
        "Logging to File",
        "section_logging",
    ),
    (
        "logs-max-total-size-mb",
        "int",
        "Logs Max Total Size (MB)",
        "section_logging",
    ),
    (
        "error-logs-max-files",
        "int",
        "Error Logs Max Files",
        "section_logging",
    ),
    (
        "usage-statistics-enabled",
        "bool",
        "Usage Stats Enabled",
        "section_logging",
    ),
    ("request-log", "bool", "Request Log", "section_logging"),
    (
        "quota-exceeded/switch-project",
        "bool",
        "Switch Project on Quota",
        "section_quota",
    ),
    (
        "quota-exceeded/switch-preview-model",
        "bool",
        "Switch Preview Model",
        "section_quota",
    ),
    (
        "routing/strategy",
        "string",
        "Routing Strategy",
        "section_routing",
    ),
    ("ws-auth", "bool", "WebSocket Auth", "section_websocket"),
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
    Message(&'static str),
    Started(Value, String, u64),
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
                Ok(Update::Started(data, provider, generation))
            }
            Self::Poll(state, generation) => Ok(Update::Polled(
                serde_json::from_str(
                    &execute_command(&client, &format!("oauth-status {state}")).await?,
                )?,
                generation,
            )),
            Self::Cancel(state) => {
                execute_command(&client, &format!("oauth-cancel {state}")).await?;
                Ok(Update::Message(""))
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
                Ok(Update::Message("oauth_submit_ok"))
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
    locale: Locale,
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
    connecting: bool,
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
            locale: Locale::default(),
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
            connecting: false,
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
    pub fn tabs(&self) -> [&'static str; 6] {
        self.locale.tabs()
    }

    pub fn footer(&self) -> String {
        if !self.authenticated {
            self.locale.text("auth_gate_enter").into()
        } else {
            format!(
                "{} | {}",
                self.locale.text("status_left"),
                self.locale.text("status_right")
            )
        }
    }

    pub fn hint(&self) -> String {
        let key = match self.input.as_ref().map(|input| &input.target) {
            Some(Target::Password) => "auth_gate_enter",
            Some(Target::Callback) => {
                return format!(
                    "{} • {}",
                    self.locale.text("enter_submit"),
                    self.locale.text("esc_cancel")
                );
            }
            Some(Target::Key(None, _)) => "enter_add",
            Some(_) => "enter_save_esc",
            None => match self.tab {
                1 => "config_help1",
                2 => "auth_help1",
                3 => "keys_help",
                4 => "oauth_help",
                5 => "logs_help",
                _ => "dashboard_help",
            },
        };
        self.locale.text(key).into()
    }

    pub fn content(&self) -> String {
        let locale = self.locale;
        if let Some(input) = &self.input {
            let (title, prompt) = match &input.target {
                Target::Password => (
                    locale.text("auth_gate_title"),
                    locale.text("auth_gate_password"),
                ),
                Target::Config(index) => (locale.text("config_title"), FIELDS[*index].2),
                Target::Key(None, _) => (locale.text("keys_title"), locale.text("new_key_prompt")),
                Target::Key(Some(_), _) => {
                    (locale.text("keys_title"), locale.text("edit_key_prompt"))
                }
                Target::Field(_, field) => (
                    locale.text("auth_title"),
                    match *field {
                        "prefix" => "Prefix",
                        "proxy_url" => "Proxy URL",
                        _ => "Priority",
                    },
                ),
                Target::Callback => (
                    locale.text("oauth_title"),
                    locale.text("oauth_callback_url"),
                ),
                Target::Command => ("CLIProxyAPI", ":"),
            };
            let mut out = format!("{title}\n{}\n\n", self.hint());
            if matches!(input.target, Target::Password) {
                let _ = writeln!(out, "{}\n", locale.text("auth_gate_help"));
                if self.connecting {
                    let _ = writeln!(out, "{}\n", locale.text("auth_gate_connecting"));
                }
            }
            if let Some(oauth) = self
                .oauth
                .as_ref()
                .filter(|_| matches!(input.target, Target::Callback))
            {
                let _ = writeln!(
                    out,
                    "{}\n{}\n{}\n",
                    locale.text("oauth_auth_url"),
                    oauth.url,
                    locale.text("oauth_remote_hint")
                );
            }
            let value = if matches!(input.target, Target::Password) {
                "*".repeat(input.text.chars().count())
            } else {
                input.text.clone()
            };
            let separator = if matches!(
                input.target,
                Target::Key(_, _) | Target::Callback | Target::Command
            ) {
                ""
            } else {
                ": "
            };
            let _ = write!(out, "{prompt}{separator}{value}");
            return out;
        }
        let mut out = format!(
            "{}\n{}\n\n",
            locale.text(match self.tab {
                1 => "config_title",
                2 => "auth_title",
                3 => "keys_title",
                4 => "oauth_title",
                5 => "logs_title",
                _ => "dashboard_title",
            }),
            self.hint()
        );
        if let Some(confirm) = &self.confirm {
            let (key, name) = match confirm {
                Confirm::Key(_, key) => ("confirm_delete_key", mask_key(key)),
                Confirm::Credential(name) => ("confirm_delete", name.clone()),
            };
            let _ = writeln!(out, "{}\n", locale.text(key).replacen("%s", &name, 1));
        }
        match self.tab {
            0 => {
                let active = self.files.iter().filter(|f| f["disabled"] != true).count();
                let _ = writeln!(
                    out,
                    "{}\n{}: {}\n{}: {} ({active} {})\n\n{}",
                    locale.text("connected"),
                    locale.text("mgmt_keys"),
                    self.keys.len(),
                    locale.text("auth_files_label"),
                    self.files.len(),
                    locale.text("active_suffix"),
                    locale.text("current_config")
                );
                for (key, path, default) in [
                    ("debug_mode", "debug", false),
                    ("usage_stats", "usage-statistics-enabled", true),
                    ("log_to_file", "logging-to-file", false),
                ] {
                    let enabled = config_value(&self.config, path, self.modern)
                        .as_bool()
                        .unwrap_or(default);
                    let _ = writeln!(
                        out,
                        "{}: {}",
                        locale.text(key),
                        locale.text(if enabled { "bool_yes" } else { "bool_no" })
                    );
                }
                let _ = writeln!(
                    out,
                    "{}: {}",
                    locale.text("retry_count"),
                    config_value(&self.config, "request-retry", self.modern)
                        .as_i64()
                        .unwrap_or_default()
                );
                let proxy = config_value(&self.config, "proxy-url", self.modern);
                if let Some(proxy) = proxy.as_str().filter(|proxy| !proxy.is_empty()) {
                    let _ = writeln!(out, "{}: {proxy}", locale.text("proxy_url"));
                }
                let strategy = config_value(&self.config, "routing/strategy", self.modern);
                let _ = writeln!(
                    out,
                    "{}: {}",
                    locale.text("routing_strategy"),
                    strategy
                        .as_str()
                        .filter(|s| !s.is_empty())
                        .unwrap_or("round-robin")
                );
            }
            1 => {
                let _ = writeln!(out, "{}\n", locale.text("config_help2"));
                if self.config.is_null() {
                    out.push_str(locale.text("no_config"));
                    return out;
                }
                let mut current_section = "";
                for (index, (path, kind, label, section)) in FIELDS.iter().enumerate() {
                    if current_section != *section {
                        current_section = section;
                        let _ = writeln!(out, "\n── {}", locale.text(section));
                    }
                    let value = config_value(&self.config, path, self.modern);
                    let shown = if *kind == "bool" {
                        if value.as_bool().unwrap_or(false) {
                            "● ON".into()
                        } else {
                            "○ OFF".into()
                        }
                    } else if value.is_null() {
                        if *kind == "int" || *path == "port" {
                            "0".into()
                        } else {
                            String::new()
                        }
                    } else if let Some(value) = value.as_str() {
                        value.into()
                    } else {
                        value.to_string()
                    };
                    let _ = writeln!(
                        out,
                        "{} {label}: {shown}",
                        if index == self.cursors[1] { ">" } else { " " }
                    );
                }
            }
            2 => {
                let _ = writeln!(out, "{}\n", locale.text("auth_help2"));
                if self.files.is_empty() {
                    out.push_str(locale.text("no_auth_files"));
                }
                for (index, file) in self.files.iter().enumerate() {
                    let state = if file["disabled"] == true {
                        locale.text("status_disabled")
                    } else if file["requires_sign_in"] == true {
                        "sign-in required"
                    } else {
                        locale.text("status_active")
                    };
                    let _ = writeln!(
                        out,
                        "{} {} {} {state}",
                        if index == self.cursors[2] { ">" } else { " " },
                        file["name"].as_str().unwrap_or_default(),
                        file["provider"]
                            .as_str()
                            .or_else(|| file["type"].as_str())
                            .unwrap_or_default()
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
                let _ = writeln!(out, "{} ({})", locale.text("access_keys"), self.keys.len());
                if self.keys.is_empty() {
                    out.push_str(locale.text("no_keys"));
                }
                for (index, key) in self.keys.iter().enumerate() {
                    let _ = writeln!(
                        out,
                        "{} {}",
                        if index == self.cursors[3] { ">" } else { " " },
                        mask_key(key)
                    );
                }
                for (provider, title) in [
                    ("gemini", "Gemini API Keys"),
                    ("interactions", "Interactions API Keys"),
                    ("claude", "Claude API Keys"),
                    ("codex", "Codex API Keys"),
                    ("xai", "xAI API Keys"),
                    ("vertex", "Vertex API Keys"),
                    ("openai-compatibility", "OpenAI Compatibility"),
                ] {
                    if let Some(entries) = self.providers[provider]
                        .as_array()
                        .filter(|entries| !entries.is_empty())
                    {
                        let _ = writeln!(out, "\n{title} ({})", entries.len());
                        for entry in entries {
                            let _ = writeln!(
                                out,
                                "{} {} {}",
                                entry["name"].as_str().unwrap_or_default(),
                                mask_key(entry["api-key"].as_str().unwrap_or_default()),
                                entry["base-url"].as_str().unwrap_or_default()
                            );
                        }
                    }
                }
            }
            4 => {
                if let Some(oauth) = &self.oauth {
                    let _ = writeln!(
                        out,
                        "{}\n{}\n{}",
                        oauth.provider,
                        locale.text("oauth_auth_url"),
                        oauth.url
                    );
                    if oauth.device {
                        if !oauth.user_code.is_empty() {
                            let _ = writeln!(
                                out,
                                "{} {}",
                                locale.text("oauth_user_code"),
                                oauth.user_code
                            );
                        }
                        let _ = writeln!(out, "{}", locale.text("oauth_device_hint"));
                    } else {
                        let _ = writeln!(
                            out,
                            "{}\n{}",
                            locale.text("oauth_remote_hint"),
                            locale.text("oauth_press_c")
                        );
                    }
                    let _ = writeln!(
                        out,
                        "{}\n{}",
                        locale.text("oauth_waiting"),
                        locale.text("oauth_press_esc")
                    );
                } else {
                    let _ = writeln!(out, "{}\n", locale.text("oauth_select"));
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
                let _ = writeln!(
                    out,
                    "{}  {}: {}  {}: {}\n",
                    locale.text(if self.auto_scroll {
                        "logs_auto_scroll"
                    } else {
                        "logs_paused"
                    }),
                    locale.text("logs_filter"),
                    ["ALL", "INFO+", "WARN+", "ERROR+"][usize::from(self.filter)],
                    locale.text("logs_lines"),
                    self.logs.len()
                );
                if self.logs.is_empty() {
                    out.push_str(locale.text("logs_waiting"));
                }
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
                self.connecting = false;
                self.status = if !self.authenticated {
                    self.locale
                        .text("auth_gate_connect_fail")
                        .replacen("%s", &error.to_string(), 1)
                } else {
                    format!("{}{error}", self.locale.text("error_prefix"))
                };
                return Vec::new();
            }
        };
        match update {
            Update::Authenticated => {
                self.connecting = false;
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
                self.status.clear();
            }
            Update::Changed => {
                self.status = self.locale.text("updated_ok").into();
                return vec![Action::Load(self.tab)];
            }
            Update::Message(key) => self.status = self.locale.text(key).into(),
            Update::Started(doc, provider, generation) => {
                let state = doc["state"].as_str().unwrap_or_default().to_owned();
                if generation != self.generation {
                    return if state.is_empty() {
                        Vec::new()
                    } else {
                        vec![Action::Cancel(state)]
                    };
                }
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
                            "{}: {}",
                            self.locale.text("oauth_failed"),
                            doc["error"].as_str().unwrap_or_default()
                        );
                        self.oauth = None;
                        self.input = None;
                    }
                    _ => {
                        self.status = self
                            .locale
                            .text(if doc["status"] == "ok" {
                                "oauth_success"
                            } else {
                                "oauth_completed"
                            })
                            .into();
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
            .map(|lines| {
                lines
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect()
            })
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
    pub fn viewport_scroll(&self, height: u16) -> u16 {
        if !matches!(self.tab, 1..=3) {
            return self.scroll;
        }
        let content = self.content();
        let Some(selected) = content.lines().position(|line| line.starts_with("> ")) else {
            return self.scroll;
        };
        let height = usize::from(height.max(1));
        let scroll = usize::from(self.scroll);
        scroll
            .max(selected.saturating_add(1).saturating_sub(height))
            .min(selected)
            .min(u16::MAX as usize) as u16
    }
    pub fn poll(&mut self) -> Option<Action> {
        let oauth = self.oauth.as_mut()?;
        let now = tokio::time::Instant::now();
        if now >= oauth.deadline {
            self.status = self.locale.text("oauth_timeout").into();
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
                self.status = format!("{}: {error}", self.locale.text("oauth_status_error"));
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
        // App.Update in CPA consumes uppercase L before any focused text input.
        if key.code == KeyCode::Char('L')
            && !key
                .modifiers
                .intersects(KeyModifiers::CONTROL | KeyModifiers::ALT)
        {
            self.locale.toggle();
            return Ok((
                false,
                if self.authenticated {
                    vec![Action::Load(0)]
                } else {
                    Vec::new()
                },
            ));
        }
        if !self.authenticated && key.code == KeyCode::Char('q') {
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
                    let action = match target {
                        Target::Password => {
                            if text.trim().is_empty() {
                                return Err(RuntimeError::Invalid(
                                    self.locale.text("auth_gate_password_required").into(),
                                ));
                            }
                            if self.connecting {
                                return Ok((false, Vec::new()));
                            }
                            self.connecting = true;
                            Action::Password(text.trim().into())
                        }
                        Target::Config(index) => {
                            let (path, kind, _, _) = FIELDS[index];
                            let value = if kind == "int" {
                                json!(text.parse::<i64>().map_err(|_| RuntimeError::Invalid(
                                    self.locale.text("invalid_int").into()
                                ))?)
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
                                json!(text.parse::<i64>().map_err(|_| RuntimeError::Invalid(
                                    self.locale.text("invalid_int").into()
                                ))?)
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
            KeyCode::PageDown => {
                self.scroll = self.scroll.saturating_add(10);
                if len > 0 {
                    self.cursors[self.tab] = (cursor + 10).min(len - 1);
                }
                self.auto_scroll = false;
            }
            KeyCode::PageUp => {
                self.scroll = self.scroll.saturating_sub(10);
                if len > 0 {
                    self.cursors[self.tab] = cursor.saturating_sub(10);
                }
                self.auto_scroll = false;
            }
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
                let (path, kind, _, _) = FIELDS[cursor];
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
                    self.status = match copy_clipboard(key) {
                        Ok(()) => self.locale.text("copied").into(),
                        Err(error) => format!("{}: {error}", self.locale.text("copy_failed")),
                    };
                }
            }
            KeyCode::Enter if self.tab == 4 && self.oauth.is_none() => {
                self.generation += 1;
                self.status =
                    self.locale
                        .text("oauth_initiating")
                        .replacen("%s", PROVIDERS[cursor], 1);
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
fn mask_key(key: &str) -> String {
    let count = key.chars().count();
    if count <= 8 {
        "*".repeat(count)
    } else {
        format!(
            "{}{}{}",
            key.chars().take(4).collect::<String>(),
            "*".repeat(count - 8),
            key.chars().skip(count - 4).collect::<String>()
        )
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
            "claude".into(),
            1,
        )));
        assert!(matches!(&cancelled[..],[Action::Cancel(state)]if state=="stale"));
        press(&mut ui, KeyCode::Enter);
        ui.cursors[4] = PROVIDERS
            .iter()
            .position(|provider| *provider != "claude")
            .unwrap();
        ui.complete(Ok(Update::Started(
            json!({"url":"http://fixture","state":"current","expires_in":10}),
            "claude".into(),
            3,
        )));
        assert_eq!(ui.oauth.as_ref().unwrap().provider, "claude");
        tokio::time::advance(Duration::from_secs(2)).await;
        assert!(matches!(ui.poll(),Some(Action::Poll(state,3))if state=="current"));
        for _ in 0..5 {
            ui.poll_failed(3, &RuntimeError::Invalid("fixture".into()));
        }
        assert!(ui.oauth.is_none());
        assert!(ui.status.contains("Failed to query OAuth status"));
    }
    #[test]
    fn page_navigation_keeps_config_credential_and_key_selection_in_view() {
        let mut ui = Ui::new(true, "");
        ui.config = json!({});
        ui.tab = 1;
        press(&mut ui, KeyCode::PageDown);
        assert_eq!(ui.cursors[1], 10);
        assert!(ui.viewport_scroll(5) > 0);
        ui.files = (0..30)
            .map(|index| json!({"name":format!("{index}.json")}))
            .collect();
        ui.tab = 2;
        press(&mut ui, KeyCode::PageDown);
        assert_eq!(ui.cursors[2], 10);
        assert!(ui.viewport_scroll(5) > 0);
        ui.keys = (0..30).map(|index| format!("key-{index}")).collect();
        ui.tab = 3;
        press(&mut ui, KeyCode::PageDown);
        assert_eq!(ui.cursors[3], 10);
        assert!(ui.viewport_scroll(5) > 0);
        press(&mut ui, KeyCode::PageUp);
        assert_eq!(ui.cursors[3], 0);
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
        assert!(ui.content().ends_with("[error] e\n"));
        assert!(!ui.content().contains("[info] i"));
        press(&mut ui, KeyCode::Char('c'));
        assert!(ui.content().contains("Waiting for log output"));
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
        assert!(ui.content().ends_with("[error] fixture entry\n"));
        home.stop().await;
    }

    #[test]
    fn locale_switches_at_auth_gate_and_survives_login_refresh_and_navigation() {
        let mut ui = Ui::new(false, "fixture");
        assert_eq!(ui.locale, Locale::English);
        assert!(ui.content().contains("Connect Management API"));
        assert!(ui.footer().contains("L: lang"));
        assert!(press(&mut ui, KeyCode::Char('L')).is_empty());
        assert_eq!(ui.tabs()[0], "仪表盘");
        assert!(ui.content().contains("连接管理 API"));
        assert!(ui.footer().contains("L: 语言"));
        press(&mut ui, KeyCode::Char('l'));
        assert_eq!(ui.input.as_ref().unwrap().text, "fixturel");
        assert!(!ui.content().contains("fixture"));
        assert!(
            matches!(&press(&mut ui, KeyCode::Enter)[..], [Action::Password(value)] if value == "fixturel")
        );
        assert!(ui.content().contains("正在连接"));
        assert!(press(&mut ui, KeyCode::Enter).is_empty());
        ui.complete(Ok(Update::Authenticated));
        ui.complete(Ok(Update::Loaded(
            0,
            json!({"logging-to-file":false}),
            Vec::new(),
            Vec::new(),
            Value::Null,
            false,
        )));
        assert_eq!(ui.locale, Locale::Chinese);
        assert!(!ui.logs_enabled);
        assert!(ui.content().contains("已连接"));
        press(&mut ui, KeyCode::Tab);
        assert_eq!(ui.tab, 1);
        assert!(ui.content().contains("服务器"));
        assert!(ui.content().contains("Proxy URL")); // Field labels stay English in CPA.
        assert!(ui.content().contains("日志与统计"));
        assert!(ui.content().contains("配额超限处理"));
        assert!(ui.content().contains("路由"));
        assert!(matches!(
            &press(&mut ui, KeyCode::Char('L'))[..],
            [Action::Load(0)]
        ));
        assert_eq!(ui.tab, 1);
        assert!(ui.content().contains("Logging & Stats"));
        assert!(
            Ui::new(false, "")
                .content()
                .contains("Connect Management API")
        );
        assert_eq!(Ui::new(true, "").locale, Locale::English);
    }

    #[test]
    fn uppercase_locale_key_preempts_all_editors_without_changing_their_text() {
        // Pinned app.go handles L before routing even to focused tab inputs.
        let mut ui = Ui::new(true, "");
        for target in [
            Target::Config(3),
            Target::Key(None, None),
            Target::Key(Some(0), Some("old".into())),
            Target::Field("a.json".into(), "prefix"),
            Target::Callback,
            Target::Command,
        ] {
            ui.input = Some(Input {
                target,
                text: "original".into(),
            });
            ui.locale = Locale::English;
            let (_, actions) = ui
                .key(KeyEvent::new(KeyCode::Char('L'), KeyModifiers::SHIFT))
                .unwrap();
            assert!(matches!(&actions[..], [Action::Load(0)]));
            assert_eq!(ui.locale, Locale::Chinese);
            assert_eq!(ui.input.as_ref().unwrap().text, "original");
            press(&mut ui, KeyCode::Char('l'));
            assert_eq!(ui.input.as_ref().unwrap().text, "originall");
            press(&mut ui, KeyCode::Char('L'));
            assert_eq!(ui.locale, Locale::English);
            assert_eq!(ui.input.as_ref().unwrap().text, "originall");
        }
    }

    #[test]
    fn locale_updates_every_cached_tab_and_confirmation_without_losing_selection() {
        let mut ui = Ui::new(true, "");
        ui.config = json!({"debug":true});
        ui.files = vec![json!({"name":"a.json", "disabled":true})];
        ui.keys = vec!["fixture-secret-value".into()];
        ui.tab = 2;
        press(&mut ui, KeyCode::Char('d'));
        press(&mut ui, KeyCode::Char('L'));
        assert!(ui.content().contains("删除 a.json? [y/n]"));
        assert!(ui.content().contains("已停用"));
        assert!(
            matches!(&press(&mut ui, KeyCode::Char('y'))[..], [Action::Command(command)] if command == "delete a.json")
        );
        ui.tab = 3;
        press(&mut ui, KeyCode::Char('d'));
        assert!(
            ui.content()
                .contains("确认删除 fixt************alue? [y/n]")
        );
        assert!(!ui.content().contains("fixture-secret-value"));
        press(&mut ui, KeyCode::Char('L'));
        assert!(ui.content().contains("Delete fixt************alue? [y/n]"));
        press(&mut ui, KeyCode::Char('n'));
        for (tab, chinese, english) in [
            (0, "当前配置", "Current Config"),
            (1, "日志与统计", "Logging & Stats"),
            (2, "认证文件", "Auth Files"),
            (3, "API 密钥", "API Keys"),
            (4, "选择提供商", "Select a provider"),
            (5, "等待日志输出", "Waiting for log output"),
        ] {
            ui.tab = tab;
            press(&mut ui, KeyCode::Char('L'));
            assert!(ui.content().contains(chinese), "tab {tab}");
            assert!(ui.footer().contains("L: 语言"));
            press(&mut ui, KeyCode::Char('L'));
            assert!(ui.content().contains(english), "tab {tab}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn oauth_labels_callback_and_results_use_the_selected_locale() {
        let mut ui = Ui::new(true, "");
        ui.tab = 4;
        press(&mut ui, KeyCode::Char('L'));
        press(&mut ui, KeyCode::Enter);
        assert!(ui.status.contains("正在初始化 claude 登录"));
        ui.complete(Ok(Update::Started(
            json!({"url":"http://fixture", "state":"state"}),
            "claude".into(),
            1,
        )));
        assert!(ui.content().contains("授权链接"));
        assert!(ui.content().contains("回调 URL"));
        assert!(ui.hint().contains("Enter: 提交"));
        press(&mut ui, KeyCode::Char('l'));
        press(&mut ui, KeyCode::Char('L'));
        assert!(ui.content().contains("Callback URL"));
        assert_eq!(ui.input.as_ref().unwrap().text, "l");
        ui.complete(Ok(Update::Message("oauth_submit_ok")));
        assert!(ui.status.contains("Callback submitted"));
        ui.complete(Ok(Update::Polled(json!({"status":"ok"}), 1)));
        assert!(ui.status.contains("Authentication successful"));
        assert!(ui.oauth.is_none());
        ui.cursors[4] = 3;
        press(&mut ui, KeyCode::Enter);
        ui.complete(Ok(Update::Started(
            json!({"url":"http://fixture", "state":"device", "user_code":"ABCD", "expires_in":1}),
            "codex".into(),
            2,
        )));
        press(&mut ui, KeyCode::Char('L'));
        assert!(ui.content().contains("用户码: ABCD"));
        assert!(ui.content().contains("设备码登录"));
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(ui.poll().is_none());
        assert_eq!(ui.status, "OAuth 流程超时");
    }

    #[test]
    fn auth_failures_and_password_validation_use_locale_without_resetting_it() {
        let mut ui = Ui::new(false, "");
        press(&mut ui, KeyCode::Char('L'));
        let error = ui
            .key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE))
            .unwrap_err();
        assert!(error.to_string().contains("请输入密码"));
        press(&mut ui, KeyCode::Char('x'));
        press(&mut ui, KeyCode::Enter);
        ui.complete(Err(RuntimeError::Invalid("fixture".into())));
        assert!(ui.status.contains("连接失败："));
        assert!(!ui.connecting);
        assert_eq!(ui.locale, Locale::Chinese);
        assert_eq!(ui.input.as_ref().unwrap().text, "x");
        assert!(
            ui.key(KeyEvent::new(KeyCode::Char('q'), KeyModifiers::NONE))
                .unwrap()
                .0
        );
    }
}
