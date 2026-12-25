use super::{
    Result, RuntimeError,
    cli::CliOptions,
    credentials::Credentials,
    oauth::{OAuthManager, OAuthSpec},
};
use crate::{core::CredentialSnapshot, transport::ProxyConfig};
use axum::{
    extract::{Query, State},
    http::StatusCode,
    response::Html,
    routing::get,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    io,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CommandMode {
    VertexImport,
    SiwcBind,
    BrowserLogin(&'static str),
    DeviceLogin(&'static str),
    Discover,
    Tui,
    Server,
}
impl CliOptions {
    pub fn mode(&self) -> CommandMode {
        if self.discover_subcommand || self.boolean("discover") || self.boolean("discover-json") {
            return CommandMode::Discover;
        }
        if !self.string("vertex-import").is_empty() {
            return CommandMode::VertexImport;
        }
        if !self.string("siwc-bind").is_empty() {
            return CommandMode::SiwcBind;
        }
        for (flag, mode) in [
            (
                "antigravity-login",
                CommandMode::BrowserLogin("antigravity"),
            ),
            ("codex-login", CommandMode::BrowserLogin("codex")),
            ("codex-device-login", CommandMode::DeviceLogin("codex")),
            ("claude-login", CommandMode::BrowserLogin("claude")),
            ("kimi-login", CommandMode::DeviceLogin("kimi")),
            ("kimi-ai-login", CommandMode::DeviceLogin("kimi-ai")),
            ("xai-login", CommandMode::DeviceLogin("xai")),
            ("copilot-login", CommandMode::DeviceLogin("copilot")),
            ("devin-login", CommandMode::BrowserLogin("devin")),
            ("meta-login", CommandMode::DeviceLogin("meta")),
        ] {
            if self.boolean(flag) {
                return mode;
            }
        }
        if self.boolean("tui") {
            CommandMode::Tui
        } else {
            CommandMode::Server
        }
    }
}

pub async fn import_vertex(
    store: &Credentials,
    path: &Path,
    prefix: &str,
) -> Result<Arc<CredentialSnapshot>> {
    let mut account: Value = serde_json::from_slice(&std::fs::read(path)?)?;
    let object = account.as_object_mut().ok_or_else(|| {
        RuntimeError::Invalid("vertex-import: service account must be an object".into())
    })?;
    let key = object
        .get("private_key")
        .and_then(Value::as_str)
        .ok_or_else(|| RuntimeError::Invalid("vertex-import: private_key missing".into()))?
        .replace("\\n", "\n");
    let key = btls::pkey::PKey::private_key_from_pem(key.trim().as_bytes())
        .map_err(|_| RuntimeError::Invalid("vertex-import: invalid private_key".into()))?
        .rsa()
        .map_err(|_| RuntimeError::Invalid("vertex-import: private_key is not RSA".into()))?;
    object.insert(
        "private_key".into(),
        json!(
            String::from_utf8(
                key.private_key_to_pem()
                    .map_err(|error| RuntimeError::Invalid(error.to_string()))?
            )
            .map_err(|_| RuntimeError::Invalid("invalid private key encoding".into()))?
        ),
    );
    let project = account["project_id"]
        .as_str()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| {
            RuntimeError::Invalid(
                "vertex-import: project_id missing in service account json".into(),
            )
        })?;
    let email = account["client_email"].as_str().unwrap_or_default().trim();
    let prefix = prefix.trim().trim_matches('/');
    if prefix.contains('/') {
        return Err(RuntimeError::Invalid(
            "vertex-import: prefix must be a single segment".into(),
        ));
    }
    let sanitize = |value: &str| {
        value
            .trim()
            .replace(['/', '\\', ':'], "_")
            .replace(' ', "-")
    };
    let name = format!(
        "vertex-{}{}.json",
        if prefix.is_empty() {
            String::new()
        } else {
            format!("{}-", sanitize(prefix))
        },
        sanitize(project)
    );
    let label = if email.is_empty() {
        project.to_owned()
    } else {
        format!("{project} ({email})")
    };
    let value = json!({"type":"vertex","project_id":project,"email":email,"location":"global","prefix":prefix,"label":label,"service_account":account});
    store.save_authoritative(&name, &value).await?;
    store
        .snapshot()
        .iter()
        .find(|auth| auth.file_name.as_ref() == name)
        .cloned()
        .ok_or(RuntimeError::StaleCredential)
}

struct FlowGuard {
    manager: Arc<OAuthManager>,
    state: String,
}
impl Drop for FlowGuard {
    fn drop(&mut self) {
        self.manager.cancel(&self.state);
    }
}
#[derive(Clone)]
struct CallbackState {
    expected: String,
    sender: Arc<Mutex<Option<oneshot::Sender<BTreeMap<String, String>>>>>,
}
async fn receive_callback(
    State(callback): State<CallbackState>,
    Query(parameters): Query<BTreeMap<String, String>>,
) -> (StatusCode, Html<&'static str>) {
    if parameters.get("state") != Some(&callback.expected) {
        return (StatusCode::BAD_REQUEST, Html("Invalid OAuth state"));
    }
    if !parameters.contains_key("code") && !parameters.contains_key("error") {
        return (
            StatusCode::BAD_REQUEST,
            Html("Missing authorization response"),
        );
    }
    match callback
        .sender
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .take()
    {
        Some(sender) => {
            let _ = sender.send(parameters);
            (
                StatusCode::OK,
                Html("Authentication received. You may close this window."),
            )
        }
        None => (
            StatusCode::CONFLICT,
            Html("Authorization response already received"),
        ),
    }
}
fn launch_browser(url: &str) -> Result<()> {
    #[cfg(target_os = "macos")]
    let mut command = std::process::Command::new("open");
    #[cfg(target_os = "windows")]
    let mut command = {
        let mut command = std::process::Command::new("rundll32");
        command.arg("url.dll,FileProtocolHandler");
        command
    };
    #[cfg(not(any(target_os = "macos", target_os = "windows")))]
    let mut command = std::process::Command::new("xdg-open");
    command
        .arg(url)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .map(|mut child| {
            std::thread::spawn(move || {
                let _ = child.wait();
            });
        })
        .map_err(RuntimeError::from)
}

pub struct LoginOptions {
    pub no_browser: bool,
    pub callback_port: Option<u16>,
    pub proxy: ProxyConfig,
    pub saved_proxy: Option<String>,
}
impl LoginOptions {
    pub fn from_cli(options: &CliOptions, config: &Value) -> Result<Self> {
        let port = options.integer("oauth-callback-port");
        let callback_port = if port == 0 {
            None
        } else {
            Some(
                u16::try_from(port)
                    .ok()
                    .filter(|port| *port > 0)
                    .ok_or_else(|| RuntimeError::Invalid("invalid OAuth callback port".into()))?,
            )
        };
        let raw = options.string("login-proxy").trim();
        let effective = if raw.is_empty() {
            config["proxy-url"].as_str().unwrap_or_default().trim()
        } else {
            raw
        };
        let proxy = if effective.is_empty() {
            ProxyConfig::Inherit
        } else if matches!(effective, "direct" | "none") {
            ProxyConfig::Direct
        } else {
            let url = url::Url::parse(effective)
                .map_err(|_| RuntimeError::Invalid("invalid login proxy URL".into()))?;
            if !matches!(url.scheme(), "http" | "https" | "socks5" | "socks5h")
                || url.host_str().is_none()
            {
                return Err(RuntimeError::Invalid("unsupported login proxy URL".into()));
            }
            ProxyConfig::Explicit(Arc::from(effective))
        };
        Ok(Self {
            no_browser: options.boolean("no-browser"),
            callback_port,
            proxy,
            saved_proxy: (!raw.is_empty()).then(|| raw.to_owned()),
        })
    }
}

fn parse_devin_paste(input: &str, expected_state: &str) -> Result<(String, String)> {
    let input = input.trim().trim_matches(['\'', '"']).trim();
    if input.is_empty() {
        return Err(RuntimeError::Invalid(
            "Devin authentication canceled: empty input".into(),
        ));
    }
    if input.starts_with("devin-session-token$") || input.starts_with("eyJ") {
        return Ok((String::new(), input.into()));
    }
    let candidate = if input.contains("://") {
        input.to_owned()
    } else if input.starts_with('?') {
        format!("http://localhost{input}")
    } else if input.contains(['/', '?', '#', ':']) {
        format!("http://{input}")
    } else {
        format!("http://localhost/?{input}")
    };
    if let Ok(url) = url::Url::parse(&candidate) {
        let mut parameters: BTreeMap<String, String> = url.query_pairs().into_owned().collect();
        if let Some(fragment) = url.fragment() {
            for (key, value) in url::form_urlencoded::parse(fragment.as_bytes()) {
                if parameters
                    .get(key.as_ref())
                    .is_none_or(|value| value.trim().is_empty())
                {
                    parameters.insert(key.into_owned(), value.into_owned());
                }
            }
        }
        if ["error", "error_description"].iter().any(|key| {
            parameters
                .get(*key)
                .is_some_and(|value| !value.trim().is_empty())
        }) {
            return Err(RuntimeError::Invalid(
                "Devin OAuth authorization rejected".into(),
            ));
        }
        if let Some(code) = parameters
            .get("code")
            .map(|code| code.trim())
            .filter(|code| !code.is_empty())
        {
            let (code, code_state) = code.split_once('#').unwrap_or((code, ""));
            let state = parameters
                .get("state")
                .map(|state| state.trim())
                .filter(|state| !state.is_empty())
                .unwrap_or(code_state);
            if !state.is_empty() && state != expected_state {
                return Err(RuntimeError::Invalid("Devin OAuth state mismatch".into()));
            }
            return Ok((code.into(), String::new()));
        }
    }
    if !input
        .chars()
        .any(|character| character.is_whitespace() || "/?#=".contains(character))
    {
        return Ok((input.into(), String::new()));
    }
    Err(RuntimeError::Invalid(
        "unrecognized Devin authorization code or token format".into(),
    ))
}

fn parse_oauth_callback(input: &str) -> Result<Option<BTreeMap<String, String>>> {
    let input = input.trim();
    if input.is_empty() {
        return Ok(None);
    }
    let candidate = if input.contains("://") {
        input.to_owned()
    } else if input.starts_with('?') {
        format!("http://localhost{input}")
    } else if input.contains('=') {
        format!("http://localhost/?{input}")
    } else if input.contains(['/', '?', '#', ':']) {
        format!("http://{input}")
    } else {
        return Err(RuntimeError::Invalid("invalid OAuth callback URL".into()));
    };
    let url = url::Url::parse(&candidate)
        .map_err(|_| RuntimeError::Invalid("invalid OAuth callback URL".into()))?;
    let mut parameters: BTreeMap<String, String> = url.query_pairs().into_owned().collect();
    if let Some(fragment) = url.fragment() {
        for (key, value) in url::form_urlencoded::parse(fragment.as_bytes()) {
            if parameters
                .get(key.as_ref())
                .is_none_or(|value| value.trim().is_empty())
            {
                parameters.insert(key.into_owned(), value.into_owned());
            }
        }
    }
    if let Some(code) = parameters.get("code").cloned() {
        let (code, state) = code.split_once('#').unwrap_or((code.as_str(), ""));
        parameters.insert("code".into(), code.into());
        if !state.is_empty() && parameters.get("state").is_none() {
            parameters.insert("state".into(), state.into());
        }
    }
    if parameters
        .get("error")
        .is_none_or(|error| error.trim().is_empty())
        && parameters
            .get("error_description")
            .is_some_and(|description| !description.trim().is_empty())
    {
        parameters.insert("error".into(), parameters["error_description"].clone());
        parameters.remove("error_description");
    }
    if !parameters
        .get("code")
        .is_some_and(|code| !code.trim().is_empty())
        && !parameters
            .get("error")
            .is_some_and(|error| !error.trim().is_empty())
    {
        return Err(RuntimeError::Invalid("callback URL missing code".into()));
    }
    Ok(Some(parameters))
}

fn spawn_stdin_reader(
    sender: tokio::sync::mpsc::UnboundedSender<std::result::Result<String, io::Error>>,
) {
    std::thread::spawn(move || {
        let mut input = String::new();
        let result = io::stdin().read_line(&mut input).map(|_| input);
        let _ = sender.send(result);
    });
}

async fn devin_manual_login(
    manager: Arc<OAuthManager>,
    store: Arc<Credentials>,
    config: &Value,
    options: &LoginOptions,
    cancel: CancellationToken,
    emit: impl Fn(&str),
) -> Result<Arc<CredentialSnapshot>> {
    let (spec, _) = OAuthSpec::provider("devin", config)?;
    let (state, url) = manager.begin(spec, String::new())?;
    let _guard = FlowGuard {
        manager: manager.clone(),
        state: state.clone(),
    };
    emit(&format!("Open this URL to authenticate:\n{url}"));
    emit("Paste the Devin authorization code, callback URL, or session token directly:");
    let (sender, receiver) = oneshot::channel();
    // A detached prompt thread must not prevent runtime shutdown after cancellation.
    std::thread::spawn(move || {
        let mut input = String::new();
        let result = std::io::stdin().read_line(&mut input).map(|_| input);
        let _ = sender.send(result);
    });
    let operation = async {
        let input = receiver
            .await
            .map_err(|_| RuntimeError::Invalid("Devin input closed".into()))??;
        let (code, token) = parse_devin_paste(&input, &state)?;
        let value = if token.is_empty() {
            manager
                .callback(&state, &code, None, options.proxy.clone())
                .await?
        } else {
            manager
                .devin_credential(&token, options.proxy.clone(), &cancel)
                .await?
        };
        if cancel.is_cancelled() {
            return Err(RuntimeError::Invalid("OAuth login cancelled".into()));
        }
        store
            .save_login(value, options.saved_proxy.as_deref())
            .await
    };
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(RuntimeError::Invalid("OAuth login cancelled".into())),
        result = tokio::time::timeout(Duration::from_secs(600), operation) => {
            result.map_err(|_| RuntimeError::Invalid("OAuth login timed out".into()))?
        }
    }
}

pub async fn browser_login(
    manager: Arc<OAuthManager>,
    store: Arc<Credentials>,
    provider: &str,
    config: &Value,
    options: &LoginOptions,
    siwc_target: Option<&str>,
    cancel: CancellationToken,
    emit: impl Fn(&str),
) -> Result<Arc<CredentialSnapshot>> {
    if provider == "devin" && options.no_browser && siwc_target.is_none() {
        return devin_manual_login(manager, store, config, options, cancel, emit).await;
    }
    let (spec, default_redirect) = if siwc_target.is_some() {
        (None, "http://127.0.0.1:1455/auth/callback".to_owned())
    } else {
        let (spec, redirect) = OAuthSpec::provider(provider, config)?;
        (Some(spec), redirect)
    };
    let mut redirect = url::Url::parse(&default_redirect)
        .map_err(|_| RuntimeError::Invalid("invalid OAuth callback URL".into()))?;
    if let Some(port) = options.callback_port {
        redirect
            .set_port(Some(port))
            .map_err(|_| RuntimeError::Invalid("invalid OAuth callback port".into()))?;
    }
    let listener = tokio::net::TcpListener::bind((
        "127.0.0.1",
        redirect.port_or_known_default().unwrap_or(80),
    ))
    .await?;
    if provider == "devin" {
        redirect
            .set_port(Some(listener.local_addr()?.port()))
            .map_err(|_| RuntimeError::Invalid("invalid OAuth callback port".into()))?;
    }
    let (state, url) = if let Some(target) = siwc_target {
        let path = if Path::new(target).is_absolute() {
            PathBuf::from(target)
        } else {
            store.directory().join(target)
        };
        let root = store.directory().canonicalize()?;
        let path = path.canonicalize()?;
        if path.parent() != Some(root.as_path()) {
            return Err(RuntimeError::Invalid(
                "siwc-bind: credential must belong to auth-dir".into(),
            ));
        }
        let value: Value = serde_json::from_slice(&std::fs::read(path)?)?;
        if value["type"].as_str() != Some("codex")
            || ["access_token", "refresh_token"].iter().any(|field| {
                !value[*field]
                    .as_str()
                    .is_some_and(|value| !value.trim().is_empty())
            })
        {
            return Err(RuntimeError::Invalid(
                "siwc-bind: incomplete Codex credential".into(),
            ));
        }
        if value["siwc"]
            .get("client_id")
            .is_some_and(|value| !value.is_string())
        {
            return Err(RuntimeError::Invalid(
                "siwc-bind: invalid saved registration".into(),
            ));
        }
        let device = value["siwc"]["device_id"]
            .as_str()
            .and_then(|value| uuid::Uuid::parse_str(value).ok())
            .unwrap_or_else(uuid::Uuid::new_v4)
            .to_string();
        manager.begin_siwc(
            &device,
            value["siwc"]["client_id"].as_str(),
            Some(redirect.to_string()),
        )?
    } else {
        manager.begin(spec.expect("provider specification"), redirect.to_string())?
    };
    let _guard = FlowGuard {
        manager: manager.clone(),
        state: state.clone(),
    };
    let (sender, mut receiver) = oneshot::channel();
    let callback = CallbackState {
        expected: state.clone(),
        sender: Arc::new(Mutex::new(Some(sender))),
    };
    let stop = cancel.child_token();
    let stopped = stop.clone();
    let app = axum::Router::new()
        .route(redirect.path(), get(receive_callback))
        .with_state(callback);
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(stopped.cancelled_owned())
            .await
    });
    emit(&format!("Open this URL to authenticate:\n{url}"));
    if !options.no_browser {
        if let Err(error) = launch_browser(&url) {
            emit(&format!("Could not open browser: {error}"));
        }
    }
    let result = async {
        let allow_manual = provider == "codex" || provider == "claude" || siwc_target.is_some();
        let (manual_sender, mut manual_receiver) = tokio::sync::mpsc::unbounded_channel();
        let mut manual_started = false;
        let mut prompt_pending = allow_manual;
        let mut prompt_timer = Box::pin(tokio::time::sleep(Duration::from_secs(15)));
        let parameters = tokio::time::timeout(Duration::from_secs(600), async {
            loop {
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return Err(RuntimeError::Invalid("OAuth login cancelled".into())),
                    callback = &mut receiver => {
                        return callback.map_err(|_| RuntimeError::Invalid("OAuth callback closed".into()));
                    }
                    _ = &mut prompt_timer, if prompt_pending && !manual_started => {
                        prompt_pending = false;
                        manual_started = true;
                        emit(if siwc_target.is_some() { "Paste the callback URL (or press Enter to keep waiting): " } else if provider == "claude" { "Paste the Claude callback URL (or press Enter to keep waiting): " } else { "Paste the Codex callback URL (or press Enter to keep waiting): " });
                        spawn_stdin_reader(manual_sender.clone());
                    },
                    input = manual_receiver.recv(), if manual_started => {
                        match input {
                            Some(Ok(input)) => match parse_oauth_callback(&input) {
                                Ok(Some(parameters)) => break Ok(parameters),
                                Ok(None) => manual_started = false,
                                Err(error) => break Err(error),
                            },
                            Some(Err(error)) => break Err(RuntimeError::Io(error)),
                            None => break Err(RuntimeError::Invalid("OAuth input closed".into())),
                        }
                    },
                }
            }
        })
        .await
        .map_err(|_| RuntimeError::Invalid("OAuth login timed out".into()))??;
        let value = manager
            .callback_parameters(&state, &parameters, options.proxy.clone())
            .await?;
        if let Some(target) = siwc_target {
            store.bind_siwc(target, &value).await
        } else {
            store.save_login(value, options.saved_proxy.as_deref()).await
        }
    }
    .await;
    stop.cancel();
    server.await??;
    result
}

pub async fn device_login(
    manager: Arc<OAuthManager>,
    store: Arc<Credentials>,
    provider: &str,
    options: &LoginOptions,
    cancel: CancellationToken,
    emit: impl Fn(&str),
) -> Result<Arc<CredentialSnapshot>> {
    let device = manager
        .start_device(provider, options.proxy.clone(), &cancel)
        .await?;
    let _guard = FlowGuard {
        manager: manager.clone(),
        state: device.state.clone(),
    };
    emit(&format!(
        "Open {} and enter code: {}",
        device.verification_uri, device.user_code
    ));
    let url = if device.verification_uri_complete.is_empty() {
        &device.verification_uri
    } else {
        &device.verification_uri_complete
    };
    if !options.no_browser {
        if let Err(error) = launch_browser(url) {
            emit(&format!("Could not open browser: {error}"));
        }
    }
    let value = manager.poll_device(device, options.proxy.clone()).await?;
    store
        .save_login(value, options.saved_proxy.as_deref())
        .await
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn command_precedence_and_proxy_validation() {
        let options = CliOptions::parse(
            ["-codex-login", "-claude-login"].map(str::to_owned),
            &BTreeMap::new(),
        )
        .unwrap();
        assert_eq!(options.mode(), CommandMode::BrowserLogin("codex"));
        let options = CliOptions::parse(
            ["-codex-login", "-discover-json"].map(str::to_owned),
            &BTreeMap::new(),
        )
        .unwrap();
        assert_eq!(options.mode(), CommandMode::Discover);
        let options = CliOptions::parse(
            ["-login-proxy", "file:///private"].map(str::to_owned),
            &BTreeMap::new(),
        )
        .unwrap();
        assert!(LoginOptions::from_cli(&options, &json!({})).is_err());
    }
    #[test]
    fn pasted_callback_urls_accept_query_fragment_and_enter() {
        assert_eq!(parse_oauth_callback("").unwrap(), None);
        let query = parse_oauth_callback("http://127.0.0.1:1455/auth/callback?code=abc&state=xyz")
            .unwrap()
            .unwrap();
        assert_eq!(query.get("code").map(String::as_str), Some("abc"));
        assert_eq!(query.get("state").map(String::as_str), Some("xyz"));

        let fragment = parse_oauth_callback("?code=abc#state=xyz")
            .unwrap()
            .unwrap();
        assert_eq!(fragment.get("code").map(String::as_str), Some("abc"));
        assert_eq!(fragment.get("state").map(String::as_str), Some("xyz"));
        assert!(parse_oauth_callback("http://localhost/callback").is_err());
    }
}
