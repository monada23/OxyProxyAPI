//! Process orchestration; Application owns services, while this module owns admission and signals.
pub mod bootstrap;
pub mod environment;
pub mod frontend;
use super::{
    Result, RuntimeError,
    assembly::{Application, ApplicationOptions},
    backends::{Authority, BackendConfig},
    cli::{self, CliOptions},
    command_line::{CommandLine, HostConfigSummary},
    credentials::Credentials,
    discovery::advertiser,
    discovery::{self, DiscoveryOptions},
    modes::{self, CommandMode},
    oauth::OAuthManager,
    tui::{self, ManagementClient},
};
use crate::{
    config::Config,
    home::{HomeClient, certificate},
    transport::{TlsConfig, Transport, TransportConfig},
};
use environment::Environment;
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio_util::sync::CancellationToken;

pub fn version_banner() -> String {
    format!(
        "CLIProxyAPI Version: {}, Commit: {}, BuiltAt: {}",
        option_env!("OXY_VERSION").unwrap_or("dev"),
        option_env!("OXY_COMMIT").unwrap_or("none"),
        option_env!("OXY_BUILD_DATE").unwrap_or("unknown")
    )
}
fn compiled_config() -> &'static str {
    option_env!("OXY_DEFAULT_CONFIG_PATH").unwrap_or("")
}
pub fn bootstrap_config_path(args: &[String], default: &str, cwd: &Path) -> PathBuf {
    for (index, arg) in args.iter().enumerate() {
        if arg == "--" {
            break;
        }
        if matches!(arg.as_str(), "-config" | "--config") {
            return args
                .get(index + 1)
                .map(PathBuf::from)
                .unwrap_or_else(|| default_config(default, cwd));
        }
        if let Some(value) = arg
            .strip_prefix("-config=")
            .or_else(|| arg.strip_prefix("--config="))
        {
            return PathBuf::from(value);
        }
    }
    default_config(default, cwd)
}
fn default_config(default: &str, cwd: &Path) -> PathBuf {
    if default.trim().is_empty() {
        cwd.join("config.yaml")
    } else {
        PathBuf::from(default)
    }
}
pub fn argv_enables_bool(args: &[String], name: &str) -> bool {
    let specs = cli::flag_specs();
    let mut enabled = false;
    let mut index = 0;
    while let Some(arg) = args.get(index) {
        if arg == "--" || arg == "-" || !arg.starts_with('-') {
            break;
        }
        let flag = arg
            .strip_prefix("--")
            .or_else(|| arg.strip_prefix('-'))
            .unwrap_or(arg);
        let (key, value) = flag
            .split_once('=')
            .map(|(k, v)| (k, Some(v)))
            .unwrap_or((flag, None));
        if key == name {
            if let Some(value) = value {
                match value {
                    "1" | "t" | "T" | "true" | "TRUE" | "True" => enabled = true,
                    "0" | "f" | "F" | "false" | "FALSE" | "False" => enabled = false,
                    _ => {}
                }
            } else {
                enabled = true;
            }
        }
        if value.is_none()
            && !specs
                .get(key)
                .is_some_and(|spec| spec.kind == cli::FlagKind::Bool)
            && !key.is_empty()
            && args.get(index + 1).is_some_and(|arg| arg != "--")
        {
            index += 1;
        }
        index += 1;
    }
    enabled
}

pub fn is_discovery_args(arguments: &[String]) -> bool {
    arguments.first().is_some_and(|arg| arg == "discover")
        || argv_enables_bool(arguments, "discover")
        || argv_enables_bool(arguments, "discover-json")
}

/// Load `.env` before Tokio or a native plugin can create process threads.
pub fn load_dotenv_before_runtime(arguments: &[String]) {
    if is_discovery_args(arguments) {
        return;
    }
    let Ok(cwd) = std::env::current_dir() else {
        return;
    };
    if let Err(error) = dotenvy::from_path(cwd.join(".env"))
        && !error.not_found()
    {
        eprintln!("failed to load .env file: {error}");
    }
}
/// Includes argv[0]; all ownership is unwound before the binary applies the return code.
pub async fn run(args: Vec<String>) -> i32 {
    let program = args.first().map(String::as_str).unwrap_or("oxyproxy-api");
    let arguments = args.get(1..).unwrap_or_default();
    let cwd = match std::env::current_dir() {
        Ok(path) => path,
        Err(error) => {
            eprintln!("failed to get working directory: {error}");
            return 1;
        }
    };
    let subcommand = arguments.first().is_some_and(|arg| arg == "discover");
    let discovery = is_discovery_args(arguments);
    if !subcommand && !argv_enables_bool(arguments, "discover-json") {
        println!("{}", version_banner());
    }
    let stop = CancellationToken::new();
    if !discovery {
        crate::logging::tracing::install_process_tracing();
    }
    let signals = tokio::spawn(signal(stop.clone()));
    let bootstrap = if discovery {
        Arc::new(bootstrap::BootstrapPlugins::default())
    } else {
        bootstrap::BootstrapPlugins::load(
            &bootstrap_config_path(arguments, compiled_config(), &cwd),
            &stop,
        )
        .await
    };
    let mut commands = CommandLine::register(&bootstrap.adapters(), stop.child_token()).await;
    let mut options = match CliOptions::parse(arguments.iter().cloned(), commands.flag_specs()) {
        Ok(options) => options,
        Err(error) => {
            eprintln!(
                "{error}\n{}",
                if subcommand {
                    discover_usage()
                } else {
                    cli::usage(program, commands.flag_specs())
                }
            );
            stop.cancel();
            let _ = signals.await;
            return 2;
        }
    };
    if options.help {
        eprint!(
            "{}",
            if subcommand {
                discover_usage()
            } else {
                cli::usage(program, commands.flag_specs())
            }
        );
        stop.cancel();
        let _ = signals.await;
        return 0;
    }
    if options.string("config").is_empty() {
        options.flags.insert(
            "config".into(),
            vec![
                default_config(compiled_config(), &cwd)
                    .to_string_lossy()
                    .into_owned(),
            ],
        );
    }
    let status = if options.mode() == CommandMode::Discover {
        if subcommand && !options.boolean("json") {
            eprintln!("{}", version_banner());
        }
        run_discovery(&options).await
    } else {
        let environment = Environment::load(&cwd);
        match run_configured(
            &options,
            &mut commands,
            &args,
            bootstrap,
            &cwd,
            &environment,
            &stop,
        )
        .await
        {
            Ok(status) => status,
            Err(error) => {
                eprintln!("{error}");
                1
            }
        }
    };
    stop.cancel();
    let _ = signals.await;
    status
}
async fn signal(stop: CancellationToken) {
    #[cfg(unix)]
    {
        let interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt());
        let terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate());
        match (interrupt, terminate) {
            (Ok(mut interrupt), Ok(mut terminate)) => {
                tokio::select! {_=stop.cancelled()=>{},_=interrupt.recv()=>stop.cancel(),_=terminate.recv()=>stop.cancel()}
            }
            _ => {
                eprintln!("failed to install shutdown signal handlers");
                stop.cancel();
            }
        }
    }
    #[cfg(not(unix))]
    tokio::select! {_=stop.cancelled()=>{},_=tokio::signal::ctrl_c()=>stop.cancel()}
}
async fn run_configured(
    options: &CliOptions,
    commands: &mut CommandLine,
    args: &[String],
    bootstrap: Arc<bootstrap::BootstrapPlugins>,
    cwd: &Path,
    env: &Environment,
    stop: &CancellationToken,
) -> Result<i32> {
    let transport = Arc::new(Transport::new(TransportConfig::default()).map_err(invalid)?);
    let mut config_path = PathBuf::from(options.string("config"));
    let jwt = if options.string("home-jwt").trim().is_empty() {
        env.lookup("HOME_JWT").unwrap_or_default()
    } else {
        options.string("home-jwt").trim().to_owned()
    };
    let cloud = env.0.get("DEPLOY").is_some_and(|value| value == "cloud");
    let mut home_settings = None;
    let mut home_initial_config = None;
    let mut bootstrap_home = None;
    let mut authority = None;
    let mut backend = BackendConfig::from_values(
        !jwt.is_empty(),
        env.resolve_auth_dir("")?,
        config_path.clone(),
        |name| env.0.get(name).cloned(),
    );
    let seed = if matches!(
        &backend,
        BackendConfig::Postgres { .. } | BackendConfig::S3 { .. } | BackendConfig::Git { .. }
    ) {
        match std::fs::read(cwd.join("config.example.yaml")) {
            Ok(bytes) => Some(bytes),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => return Err(error.into()),
        }
    } else {
        None
    };
    let config = if !jwt.is_empty() {
        let claims = certificate::EnrollmentClaims::parse(&jwt).map_err(invalid)?;
        let mut settings = tokio::time::timeout(
            Duration::from_secs(30),
            certificate::config_from_jwt(
                &jwt,
                &environment::home_directory()?.join(".cli-proxy-api"),
                transport.clone(),
                stop,
            ),
        )
        .await
        .map_err(|_| invalid("Home enrollment timed out"))?
        .map_err(invalid)?;
        settings.cluster_discovery = !options.boolean("home-disable-cluster-discovery");
        let client = HomeClient::new(settings.clone(), transport.clone());
        let result = tokio::time::timeout(Duration::from_secs(30), client.get_config(stop)).await;
        let raw = match result {
            Ok(Ok(bytes)) => bytes,
            Ok(Err(error)) => {
                client.close();
                return Err(invalid(error));
            }
            Err(_) => {
                client.close();
                return Err(invalid("Home initial config timed out"));
            }
        };
        let parsed = Config::parse_yaml(&raw).map_err(invalid);
        let mut config = match parsed {
            Ok(config) => config,
            Err(error) => {
                client.close();
                return Err(error);
            }
        };
        config.value["home"] = json!({"enabled":true,"node-id":claims.certificate_id});
        config.value["usage-statistics-enabled"] = json!(true);
        if config.port() == 0 {
            config.value["port"] = json!(8317);
        }
        home_initial_config = Some(raw);
        home_settings = Some(settings);
        bootstrap_home = Some(client);
        Some(config)
    } else {
        // Opening the selected authority once establishes remote mirror/seed precedence before config loading.
        authority = Authority::open_optional(
            backend.clone(),
            transport.clone(),
            TlsConfig::default(),
            seed.as_deref(),
            cloud,
        )
        .await?
        .map(Arc::new);
        match authority.as_ref() {
            Some(authority) => authority.load_config(cloud)?,
            None => None,
        }
    };
    let config_unavailable = config.is_none();
    let config_missing = config.as_ref().is_none_or(|config| config.port() == 0);
    let mut config = config.unwrap_or(Config::parse_yaml(b"{}\n").map_err(invalid)?);
    let auth_dir = match (&backend, &authority) {
        (BackendConfig::Local { .. }, _) | (_, None) => env.resolve_auth_dir(config.auth_dir())?,
        (_, Some(authority)) => authority.auth_dir(),
    };
    config.value["auth-dir"] = json!(auth_dir.to_string_lossy());
    if matches!(backend, BackendConfig::Local { .. }) {
        backend = BackendConfig::Local {
            auth_dir: auth_dir.clone(),
            config_path: config_path.clone(),
        };
        authority = Authority::open(
            backend.clone(),
            transport.clone(),
            TlsConfig::default(),
            None,
        )
        .await?
        .map(Arc::new);
    }
    if let Some(authority) = &authority {
        config_path = authority.config_path().to_path_buf();
    }
    let mut credentials = authority
        .as_ref()
        .map(|authority| Credentials::open_with_authority(authority.clone()).map(Arc::new))
        .transpose()?;
    let mut application = None;
    if commands.has_triggered(options) {
        let app = if cloud && config_unavailable {
            None
        } else {
            drop(credentials.take());
            drop(authority.take());
            let opened = Application::open(
                config.clone(),
                backend.clone(),
                ApplicationOptions {
                    seed: seed.clone(),
                    optional_config: cloud,
                    home: home_settings.clone(),
                    home_initial_config: home_initial_config.take(),
                    bootstrap_plugins: Some(bootstrap.clone()),
                    local_model: options.boolean("local-model"),
                    writable_path: env.lookup("WRITABLE_PATH").map(PathBuf::from),
                    ..Default::default()
                },
            )
            .await;
            if let Some(client) = bootstrap_home.take() {
                client.close();
            }
            let app = opened?;
            Some(app)
        };
        bootstrap.close();
        let plugins = app.as_ref().map_or_else(
            || Arc::from([]),
            |app| {
                app.plugins
                    .read()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone()
            },
        );
        let accepted_config = app
            .as_ref()
            .map(|app| app.config.read().unwrap_or_else(|e| e.into_inner()).clone());
        let config = accepted_config.as_deref().unwrap_or(&config);
        let host = HostConfigSummary::from_config(&config.value, &auth_dir.to_string_lossy());
        let result = commands
            .execute(
                &plugins,
                options,
                args.first().map(String::as_str).unwrap_or_default(),
                args.get(1..).unwrap_or_default(),
                config_path.to_string_lossy().as_ref(),
                &host,
                app.as_ref()
                    .map_or(credentials.as_deref(), |app| app.credentials.as_deref()),
                stop.child_token(),
                &mut std::io::stdout(),
                &mut std::io::stderr(),
            )
            .await;
        if let Some(client) = bootstrap_home.take() {
            client.close();
        }
        if result.handled {
            if let Some(app) = app
                && let Err(error) = app.shutdown().await
            {
                eprintln!("{error}");
            }
            return Ok(result.exit_code);
        }
        application = app;
    }
    let mode = options.mode();
    if !matches!(mode, CommandMode::Server | CommandMode::Tui) {
        let result = if let Some(app) = application.take() {
            let result = run_builtin(
                options,
                mode.clone(),
                &config,
                app.credentials.clone(),
                app.transport.clone(),
                stop,
            )
            .await;
            app.shutdown().await?;
            result
        } else {
            run_builtin(options, mode.clone(), &config, credentials, transport, stop).await
        };
        if let Some(client) = bootstrap_home.take() {
            client.close();
        }
        if let Err(error) = result {
            eprintln!("{error}");
            return Ok(if callback_bind_conflict(mode, &error) {
                13
            } else {
                0
            });
        }
        return Ok(0);
    }
    if cloud && config_missing {
        if let Some(app) = application.take() {
            app.shutdown().await?;
        }
        if let Some(client) = bootstrap_home.take() {
            client.close();
        }
        eprintln!("Cloud deploy mode: Standing by for valid configuration");
        stop.cancelled().await;
        return Ok(0);
    }
    if mode == CommandMode::Tui && !options.boolean("standalone") {
        if let Some(app) = application.take() {
            app.shutdown().await?;
        }
        if let Some(client) = bootstrap_home.take() {
            client.close();
        }
        let client = Arc::new(ManagementClient::new(
            management_base_url(options, &config),
            options.string("password").to_owned(),
            transport,
        ));
        tui::run(client, stop.child_token()).await?;
        return Ok(0);
    }
    let app = if let Some(app) = application.take() {
        app
    } else {
        drop(credentials);
        drop(authority);
        let opened = Application::open(
            config,
            backend,
            ApplicationOptions {
                seed,
                optional_config: cloud,
                home: home_settings,
                home_initial_config,
                bootstrap_plugins: Some(bootstrap.clone()),
                local_model: options.boolean("local-model"),
                writable_path: env.lookup("WRITABLE_PATH").map(PathBuf::from),
                ..Default::default()
            },
        )
        .await;
        if let Some(client) = bootstrap_home.take() {
            client.close();
        }
        bootstrap.close();
        let app = opened?;
        drop(bootstrap);
        app
    };
    let result = serve_application(app.clone(), options, &config_path, env, stop).await;
    let shutdown = app.shutdown().await;
    result?;
    shutdown?;
    Ok(0)
}
async fn run_builtin(
    options: &CliOptions,
    mode: CommandMode,
    config: &Config,
    credentials: Option<Arc<Credentials>>,
    transport: Arc<Transport>,
    stop: &CancellationToken,
) -> Result<()> {
    let credentials =
        credentials.ok_or_else(|| invalid("login requires an authoritative credential store"))?;
    if mode == CommandMode::VertexImport {
        let credential = modes::import_vertex(
            &credentials,
            Path::new(options.string("vertex-import")),
            options.string("vertex-import-prefix"),
        )
        .await?;
        println!("Authentication saved to {}", credential.file_name);
        return Ok(());
    }
    let login = modes::LoginOptions::from_cli(options, &config.value)?;
    let manager = Arc::new(OAuthManager::new(transport));
    let emit = |line: &str| println!("{line}");
    let result = match mode {
        CommandMode::SiwcBind => {
            modes::browser_login(
                manager.clone(),
                credentials,
                "codex",
                &config.value,
                &login,
                Some(options.string("siwc-bind")),
                stop.child_token(),
                emit,
            )
            .await
        }
        CommandMode::BrowserLogin(provider) => {
            modes::browser_login(
                manager.clone(),
                credentials,
                provider,
                &config.value,
                &login,
                None,
                stop.child_token(),
                emit,
            )
            .await
        }
        CommandMode::DeviceLogin(provider) => {
            tokio::select! {_=stop.cancelled()=>Err(invalid("login cancelled")),result=modes::device_login(manager.clone(),credentials,provider,&login,stop.child_token(),emit)=>result}
        }
        _ => return Ok(()),
    };
    manager.close();
    let credential = result?;
    println!("Authentication saved to {}", credential.file_name);
    Ok(())
}
fn callback_bind_conflict(mode: CommandMode, error: &RuntimeError) -> bool {
    matches!(mode, CommandMode::SiwcBind | CommandMode::BrowserLogin(_))
        && matches!(error, RuntimeError::Io(error) if error.kind() == std::io::ErrorKind::AddrInUse)
}
pub fn management_base_url(options: &CliOptions, config: &Config) -> String {
    if !options.string("management-base-url").trim().is_empty() {
        return options.string("management-base-url").trim().into();
    }
    if let Some(value) = config
        .value
        .pointer("/remote-management/base-url")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        return value.into();
    }
    format!(
        "http://127.0.0.1:{}",
        if config.port() > 0 {
            config.port()
        } else {
            8317
        }
    )
}
async fn serve_application(
    app: Arc<Application>,
    options: &CliOptions,
    config_path: &Path,
    env: &Environment,
    stop: &CancellationToken,
) -> Result<()> {
    let config = app.config.read().unwrap_or_else(|e| e.into_inner()).clone();
    let standalone = options.mode() == CommandMode::Tui;
    let log_hook = standalone.then(|| app.app_logger.install_tui_hook());
    let safe_mode_enabled = super::http::safe_mode::should_enable(
        &config,
        false,
        options.boolean("tui"),
        options.boolean("standalone"),
        false,
        app.home.is_some()
            || config
                .get("home.enabled")
                .and_then(Value::as_bool)
                .unwrap_or(false),
    );
    let password = if standalone && options.string("password").is_empty() {
        Some(format!(
            "tui-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4()
        ))
    } else {
        Some(options.string("password").to_owned()).filter(|password| !password.is_empty())
    };
    let auth = crate::http::legacy::ManagementAuth::new(
        crate::http::legacy::ManagementAuthConfig::default(),
    );
    let redis = Arc::new(super::redis_output::RedisOutput::new(
        app.config.clone(),
        auth,
        super::usage_output::UsageOutput::default(),
    ));
    let frontend =
        frontend::Frontend::new(app.config.clone(), app.transport.clone(), config_path, env);
    let mut router = super::http::router(
        app.clone(),
        redis.clone(),
        password.clone(),
        env.0.get("MANAGEMENT_PASSWORD").cloned(),
    )
    .await?
    .merge(frontend.routes());
    let serving_stop = stop.child_token();
    let keep_alive = if !standalone {
        if let Some(password) = password.as_ref() {
            let (routes, task) =
                super::http::keep_alive_router(password.clone().into(), serving_stop.clone());
            router = router.merge(routes.layer(axum::middleware::from_fn_with_state(
                app.clone(),
                super::http::home_gate,
            )));
            Some(task)
        } else {
            None
        }
    } else {
        None
    };
    let router = super::http::finish_router(router, app.config.clone(), safe_mode_enabled);
    let listener = tokio::net::TcpListener::bind((
        if config.host().is_empty() {
            "0.0.0.0"
        } else {
            config.host()
        },
        config.port(),
    ))
    .await?;
    let endpoint = listener.local_addr()?;
    let advertiser = advertiser::spawn(
        endpoint,
        config.clone(),
        app.config.clone(),
        serving_stop.child_token(),
        env,
        app.config_changed.clone(),
    );
    let updater = tokio::spawn(frontend.updater(serving_stop.child_token()));
    let serving = async {
        if standalone {
            let server = tokio::spawn(super::server::serve(
                listener,
                config.clone(),
                app.config.clone(),
                router,
                redis,
                serving_stop.clone(),
            ));
            let client = Arc::new(ManagementClient::new(
                format!("http://127.0.0.1:{}", config.port()),
                password.unwrap_or_default(),
                app.transport.clone(),
            ));
            let ready=async {let mut backoff=Duration::from_millis(100);for _ in 0..30 {if client.supports_v8().await.is_ok(){return Ok(());}tokio::select!{_=serving_stop.cancelled()=>return Err(invalid("embedded server stopped")),_=tokio::time::sleep(backoff)=>{}}backoff=(backoff.mul_f64(1.5)).min(Duration::from_secs(1));}Err(invalid("TUI error: embedded server is not ready"))}.await;
            let result = match ready {
                Ok(()) => {
                    tui::run_mode(
                        client,
                        serving_stop.child_token(),
                        true,
                        log_hook.as_ref().map(|(hook, _)| hook.clone()),
                    )
                    .await
                }
                Err(error) => Err(error),
            };
            serving_stop.cancel();
            let finished = server.await?;
            result.and(finished)
        } else {
            super::server::serve(
                listener,
                config.clone(),
                app.config.clone(),
                router,
                redis,
                serving_stop.clone(),
            )
            .await
        }
    };
    tokio::pin!(serving);
    let result = tokio::select! {
        result = &mut serving => result,
        _ = app.stop.cancelled() => {
            serving_stop.cancel();
            serving.await
        }
    };
    serving_stop.cancel();
    let _ = updater.await;
    let _ = advertiser.await;
    if let Some(keep_alive) = keep_alive {
        let _ = keep_alive.await;
    }
    result
}
fn duration_text(duration: Duration) -> String {
    let seconds = duration.as_secs();
    if seconds >= 60 {
        format!("{}m{}s", seconds / 60, seconds % 60)
    } else {
        format!("{seconds}s")
    }
}

fn discovery_scan_message(service: &str, timeout: Duration) -> String {
    format!(
        "Scanning LAN for AI Gateways ({service})... (timeout {})",
        duration_text(timeout)
    )
}
fn discover_usage() -> String {
    "Usage of discover:\n  -config string\n    Configure File Path\n  -exclude value\n    Comma-separated interface names to skip\n  -include value\n    Comma-separated interface names to scan\n  -json\n    Output in JSON format\n  -service-type string\n    DNS-SD service type (default _ai-gateway._tcp)\n  -timeout int\n    Discovery timeout in seconds (default 3)\n".into()
}
async fn run_discovery(options: &CliOptions) -> i32 {
    let sub = options.discover_subcommand;
    let mut include = options.interface_list(if sub { "include" } else { "discover-include" });
    let mut exclude = options.interface_list(if sub { "exclude" } else { "discover-exclude" });
    if include.is_empty() && exclude.is_empty() {
        let path = options.string("config");
        if let Ok(bytes) = std::fs::read(if path.trim().is_empty() {
            "config.yaml"
        } else {
            path.trim()
        }) {
            if let Ok(config) = Config::document_value(&bytes) {
                let list = |key: &str| -> Vec<String> {
                    let values = config.pointer(&format!("/discovery/interfaces/{key}"));
                    let mut out = Vec::new();
                    for value in values
                        .and_then(Value::as_array)
                        .into_iter()
                        .flatten()
                        .filter_map(Value::as_str)
                        .flat_map(|value| value.split(','))
                    {
                        let value = value.trim();
                        if !value.is_empty() && !out.iter().any(|item| item == value) {
                            out.push(value.to_owned());
                        }
                    }
                    out
                };
                include = list("include");
                exclude = list("exclude");
            }
        }
    }
    let timeout = options.integer(if sub { "timeout" } else { "discover-timeout" });
    let timeout = Duration::from_secs(if timeout <= 0 {
        3
    } else {
        timeout.min(60) as u64
    });
    let service = options.string(if sub {
        "service-type"
    } else {
        "discover-service-type"
    });
    let service = if service.trim().is_empty() {
        "_ai-gateway._tcp"
    } else {
        service.trim()
    }
    .to_owned();
    let json = options.boolean(if sub { "json" } else { "discover-json" });
    if !json {
        println!("{}", discovery_scan_message(&service, timeout));
    }
    let result = tokio::task::spawn_blocking(move || {
        discovery::browse(&DiscoveryOptions {
            timeout,
            service_type: service,
            include,
            exclude,
        })
    })
    .await;
    match result {
        Ok(Ok(items)) => {
            if json {
                if let Err(error) = write_discovery_json(&items, &mut std::io::stdout()) {
                    eprintln!("failed to write results: {error}");
                    return 1;
                }
            } else {
                if let Err(error) = write_discovery(&items, &mut std::io::stdout()) {
                    eprintln!("failed to write results: {error}");
                    return 1;
                }
            }
            0
        }
        result => {
            let error = match result {
                Ok(Err(error)) => error.to_string(),
                Err(error) => error.to_string(),
                _ => unreachable!(),
            };
            if json {
                let _ = write_discovery_json(
                    &json!({"error":error,"gateways":[]}),
                    &mut std::io::stdout(),
                );
            } else {
                eprintln!("Error scanning LAN: {error}");
            }
            1
        }
    }
}
fn write_discovery_json(
    value: &impl serde::Serialize,
    output: &mut impl std::io::Write,
) -> std::io::Result<()> {
    let encoded = serde_json::to_string_pretty(value).map_err(std::io::Error::other)?;
    let mut start = 0;
    // Go's MarshalIndent retains Marshal's HTML-safe string escaping.
    for (index, character) in encoded.char_indices() {
        let escape = match character {
            '&' => b"\\u0026".as_slice(),
            '<' => b"\\u003c".as_slice(),
            '>' => b"\\u003e".as_slice(),
            '\u{2028}' => b"\\u2028".as_slice(),
            '\u{2029}' => b"\\u2029".as_slice(),
            _ => continue,
        };
        output.write_all(&encoded.as_bytes()[start..index])?;
        output.write_all(escape)?;
        start = index + character.len_utf8();
    }
    output.write_all(&encoded.as_bytes()[start..])?;
    output.write_all(b"\n")
}

pub fn write_discovery(
    items: &[discovery::DiscoveredService],
    output: &mut impl std::io::Write,
) -> std::io::Result<()> {
    if items.is_empty() {
        return writeln!(
            output,
            "\nNo AI gateways found on local network.\nTips:\n  1. Ensure the target CPA instance has 'discovery.enabled: true' in its config.yaml.\n  2. Ensure your device is on the same local Wi-Fi / Ethernet subnet (mDNS does not traverse WAN).\n  3. Check that your local firewall allows UDP port 5353 multicast traffic."
        );
    }
    writeln!(
        output,
        "\nFound {} AI Gateway(s) on local network:\n",
        items.len()
    )?;
    for (index, item) in items.iter().enumerate() {
        let product = sanitize_terminal(&item.product);
        let version = sanitize_terminal(&item.version);
        writeln!(
            output,
            "[{}] {} (Product: {}, Version: {})",
            index + 1,
            sanitize_terminal(&item.instance_name),
            if product.is_empty() {
                "generic"
            } else {
                &product
            },
            if version.is_empty() {
                "unknown"
            } else {
                &version
            }
        )?;
        let addresses = display_addresses(item);
        let host = addresses.first().map(String::as_str).unwrap_or("");
        let host_port = if host.contains(':') {
            format!("[{host}]:{}", item.port)
        } else {
            format!("{host}:{}", item.port)
        };
        writeln!(
            output,
            "    Host:      {} ({host_port})",
            sanitize_terminal(&item.host)
        )?;
        if addresses.len() > 1 {
            writeln!(output, "    Addresses: {}", addresses.join(", "))?;
        }
        if !item.protocols.is_empty() {
            writeln!(
                output,
                "    Protocols: {}",
                item.protocols
                    .iter()
                    .map(|value| sanitize_terminal(value))
                    .collect::<Vec<_>>()
                    .join(", ")
            )?;
        }
        let auth = if !item.auth_required {
            "No".into()
        } else if item.auth_methods.is_empty() {
            "Required".into()
        } else {
            format!(
                "Required ({})",
                item.auth_methods
                    .iter()
                    .map(|value| sanitize_terminal(value))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        };
        writeln!(output, "    Auth:      {auth}")?;
        if !item.path.is_empty() {
            writeln!(output, "    Path:      {}", sanitize_terminal(&item.path))?;
        }
        writeln!(output, "    TLS:       {}", item.tls)?;
        if !item.endpoints.is_empty() && !host.is_empty() {
            writeln!(output, "    Endpoints:")?;
            for (protocol, path) in &item.endpoints {
                let scheme = match (protocol.as_str(), item.tls) {
                    ("responses-ws", true) => "wss",
                    ("responses-ws", false) => "ws",
                    (_, true) => "https",
                    (_, false) => "http",
                };
                writeln!(
                    output,
                    "      - {:16} {scheme}://{}{}",
                    format!("{}:", sanitize_terminal(protocol)),
                    host_port.replace('%', "%25"),
                    sanitize_terminal(path)
                )?;
            }
        }
        writeln!(output)?;
    }
    Ok(())
}
fn sanitize_terminal(value: &str) -> String {
    value
        .chars()
        .filter_map(|c| {
            if c == '\t' {
                return Some(' ');
            }
            (!c.is_control()
                && !matches!(c,
            '\u{ad}' | '\u{61c}' | '\u{200b}'..='\u{200f}' |
            '\u{2028}'..='\u{202e}' | '\u{2066}'..='\u{2069}' | '\u{feff}'))
            .then_some(c)
        })
        .collect()
}
fn display_addresses(item: &discovery::DiscoveredService) -> Vec<String> {
    let usable = |ip: &&std::net::IpAddr| discovery::usable_address(ip);
    let ipv4: Vec<_> = item
        .ipv4
        .iter()
        .filter(usable)
        .map(ToString::to_string)
        .collect();
    if !ipv4.is_empty() {
        return ipv4;
    }
    let mut routable = Vec::new();
    let mut local = Vec::new();
    for ip in item.ipv6.iter().filter(usable) {
        if matches!(ip, std::net::IpAddr::V6(ip) if ip.is_unicast_link_local()) {
            if let Some(zone) = item.ipv6_zones.get(&ip.to_string())
                && !zone.is_empty()
                && zone
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.'))
            {
                local.push(format!("{ip}%{zone}"));
            }
        } else {
            routable.push(ip.to_string());
        }
    }
    if !routable.is_empty() {
        routable.extend(local);
        return routable;
    }
    if !local.is_empty() {
        return local;
    }
    let host = sanitize_terminal(item.host.strip_suffix('.').unwrap_or(&item.host).trim());
    if !host.is_empty()
        && !host.eq_ignore_ascii_case("localhost")
        && host
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'.'))
        && !host.contains("..")
        && !host.starts_with(['-', '.'])
        && !host.ends_with(['-', '.'])
    {
        vec![host]
    } else {
        Vec::new()
    }
}
fn invalid(error: impl std::fmt::Display) -> RuntimeError {
    RuntimeError::Invalid(error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[tokio::test]
    async fn application_cancellation_stops_the_listener_without_an_external_signal() {
        let directory = tempfile::tempdir().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        let path = directory.path().join("config.yaml");
        let bytes = format!(
            "host: 127.0.0.1\nport: {}\nauth-dir: {}\ndiscovery: {{enabled: false}}\nremote-management: {{disable-control-panel: true}}\n",
            address.port(),
            directory.path().join("auth").display()
        );
        std::fs::write(&path, &bytes).unwrap();
        let app = Application::open(
            Config::parse_yaml(bytes.as_bytes()).unwrap(),
            super::super::backends::BackendConfig::Local {
                auth_dir: directory.path().join("auth"),
                config_path: path.clone(),
            },
            ApplicationOptions {
                local_model: true,
                log_directory: Some(directory.path().join("logs")),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let options = CliOptions::parse(Vec::new(), &BTreeMap::new()).unwrap();
        let stop = CancellationToken::new();
        app.stop.cancel();
        tokio::time::timeout(
            Duration::from_secs(1),
            serve_application(
                app.clone(),
                &options,
                &path,
                &Environment(BTreeMap::new()),
                &stop,
            ),
        )
        .await
        .unwrap()
        .unwrap();
        let released = tokio::net::TcpListener::bind(address).await.unwrap();
        assert_eq!(released.local_addr().unwrap(), address);
        app.shutdown().await.unwrap();
    }

    #[test]
    fn discovery_json_preserves_pretty_results_and_go_string_escaping() {
        let value = json!([{"instance_name": "Gateway <&>\u{2028}\u{2029}", "path": "/a\\b"}]);
        let mut output = Vec::new();
        write_discovery_json(&value, &mut output).unwrap();
        assert_eq!(
            output,
            b"[\n  {\n    \"instance_name\": \"Gateway \\u003c\\u0026\\u003e\\u2028\\u2029\",\n    \"path\": \"/a\\\\b\"\n  }\n]\n"
        );
        assert_eq!(serde_json::from_slice::<Value>(&output).unwrap(), value);

        output.clear();
        write_discovery_json(
            &json!({"error": "write udp source->destination", "gateways": []}),
            &mut output,
        )
        .unwrap();
        assert_eq!(
            output,
            b"{\n  \"error\": \"write udp source-\\u003edestination\",\n  \"gateways\": []\n}\n"
        );
    }
    #[test]
    fn discovery_duration_matches_go_minute_boundary_text() {
        assert_eq!(
            discovery_scan_message("_ai-gateway._tcp", Duration::from_secs(60)),
            "Scanning LAN for AI Gateways (_ai-gateway._tcp)... (timeout 1m0s)"
        );
    }
}
