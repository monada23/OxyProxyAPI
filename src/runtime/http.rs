//! Production composition shares Application authorities with every protocol adapter.
mod access;
pub mod body_limit;
mod compression;
mod recovery;
pub mod safe_mode;
use super::{Result, assembly::Application, redis_output::RedisOutput};
use crate::{
    config::{ConfigSnapshot, ConfigWriteError},
    http::{
        common::{TrustedProxies, json_response},
        legacy::{
            self, ConfigOperations, LegacyOperation, LegacyOperations, LegacyState,
            ManagementAuthConfig, PluginOperations, ReadOperations,
            auth_operations::AuthOperations,
        },
        public::{self, state::PublicState},
    },
};
use axum::{
    Router,
    body::Body,
    extract::State,
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::get,
};
use http::{HeaderValue, Method, Request, StatusCode, header};
use serde_json::{Value, json};
use std::{future::Future, pin::Pin, sync::Arc, time::Duration};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

#[derive(Clone)]
struct KeepAliveState {
    password: Arc<str>,
    heartbeat: mpsc::Sender<()>,
}

pub fn keep_alive_router(
    password: Arc<str>,
    stop: CancellationToken,
) -> (Router, tokio::task::JoinHandle<()>) {
    let (heartbeat, mut signals) = mpsc::channel(1);
    let state = KeepAliveState {
        password,
        heartbeat,
    };
    let task = tokio::spawn(async move {
        let timer = tokio::time::sleep(Duration::from_secs(10));
        tokio::pin!(timer);
        loop {
            tokio::select! {
                _ = stop.cancelled() => return,
                _ = &mut timer => {
                    stop.cancel();
                    return;
                }
                signal = signals.recv() => {
                    if signal.is_none() { return; }
                    timer.as_mut().reset(tokio::time::Instant::now() + Duration::from_secs(10));
                }
            }
        }
    });
    (
        Router::new()
            .route("/keep-alive", axum::routing::any(handle_keep_alive))
            .with_state(state),
        task,
    )
}

async fn handle_keep_alive(
    State(state): State<KeepAliveState>,
    request: Request<Body>,
) -> Response {
    if request.method() != Method::GET {
        return StatusCode::NOT_FOUND.into_response();
    }
    let mut provided = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .trim();
    if let Some((scheme, value)) = provided.split_once(' ')
        && scheme.eq_ignore_ascii_case("bearer")
    {
        provided = value;
    }
    if provided.is_empty() {
        provided = request
            .headers()
            .get("x-local-password")
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .trim();
    }
    if !constant_time_equal(provided.as_bytes(), state.password.as_bytes()) {
        return json_response(
            StatusCode::UNAUTHORIZED,
            &json!({"error":"invalid password"}),
        );
    }
    let _ = state.heartbeat.try_send(());
    json_response(StatusCode::OK, &json!({"status":"ok"}))
}

fn constant_time_equal(left: &[u8], right: &[u8]) -> bool {
    let mut difference = left.len() ^ right.len();
    for index in 0..left.len().max(right.len()) {
        difference |= usize::from(
            left.get(index).copied().unwrap_or(0) ^ right.get(index).copied().unwrap_or(0),
        );
    }
    difference == 0
}

struct Operations {
    app: Arc<Application>,
    config: ConfigOperations,
    auth: Arc<AuthOperations>,
    plugins: Arc<PluginOperations>,
    reads: ReadOperations,
    redis: Arc<RedisOutput>,
}
impl LegacyOperations for Operations {
    fn decorate_config(&self, config: Value) -> Value {
        self.config.decorate_config(config)
    }
    fn commit_config(
        &self,
        etag: Option<String>,
        bytes: Vec<u8>,
    ) -> Pin<
        Box<dyn Future<Output = std::result::Result<ConfigSnapshot, ConfigWriteError>> + Send + '_>,
    > {
        Box::pin(async move {
            self.app
                .management_commit_config(etag.as_deref(), &bytes)
                .await
        })
    }
    fn execute(
        &self,
        operation: LegacyOperation,
        request: Request<Body>,
    ) -> Pin<Box<dyn Future<Output = Response<Body>> + Send + '_>> {
        Box::pin(async move {
            if operation == LegacyOperation::GetUsageQueue {
                return self.usage_queue(request).await;
            }
            if operation == LegacyOperation::GetServerID {
                let id = request
                    .extensions()
                    .get::<legacy::AuthenticatedManagement>()
                    .and_then(|identity| identity.server_id.as_deref())
                    .unwrap_or("");
                let mut response = json_response(StatusCode::OK, &json!({"server-id":id}));
                response
                    .headers_mut()
                    .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
                return response;
            }
            let request = match self.auth.handle(operation, request).await {
                Ok(response) => return response,
                Err(request) => request,
            };
            let request = match self.config.handle(operation, request).await {
                Ok(response) => return response,
                Err(request) => request,
            };
            let request = match self.plugins.handle(operation, request).await {
                Ok(response) => return response,
                Err(request) => request,
            };
            match self.reads.handle(operation, request).await {
                Ok(response) => response,
                Err(_) => StatusCode::NOT_FOUND.into_response(),
            }
        })
    }
}
impl Operations {
    async fn usage_queue(&self, request: Request<Body>) -> Response {
        let count = url::form_urlencoded::parse(request.uri().query().unwrap_or("").as_bytes())
            .find(|(key, _)| key == "count")
            .map(|(_, value)| value.into_owned())
            .unwrap_or_default();
        let count = if count.trim().is_empty() {
            1
        } else {
            match count.trim().parse::<usize>() {
                Ok(value) if value > 0 && value <= isize::MAX as usize => value,
                _ => {
                    return json_response(
                        StatusCode::BAD_REQUEST,
                        &json!({"error":"count must be a positive integer"}),
                    );
                }
            }
        };
        let records: Vec<Value> = self
            .redis
            .pop_oldest(count)
            .await
            .into_iter()
            .map(|bytes| {
                serde_json::from_slice(&bytes)
                    .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()))
            })
            .collect();
        json_response(StatusCode::OK, &json!(records))
    }
}
#[derive(Clone)]
struct Management {
    app: Arc<Application>,
    redis: Arc<RedisOutput>,
    local_password: Option<Arc<str>>,
    environment_password: Option<Arc<str>>,
    ephemeral_server_id: Arc<str>,
    trusted_proxies: TrustedProxies,
}
impl Management {
    fn refresh(&self) -> bool {
        let config = self
            .app
            .config
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let secret = config
            .get("remote-management.secret-key")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .map(Arc::from);
        let enabled = secret.is_some()
            || self.environment_password.is_some()
            || self.local_password.is_some();
        let home = self.app.home.is_some();
        self.redis.set_enabled(enabled || home);
        self.redis.management.update(ManagementAuthConfig {
            available: enabled && !home,
            allow_remote: self.environment_password.is_some()
                || config
                    .get("remote-management.allow-remote")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
            secret_hash: secret,
            env_secret: self.environment_password.clone(),
            local_password: self.local_password.clone(),
            server_id: Some(
                config
                    .get("server.server-id")
                    .and_then(Value::as_str)
                    .and_then(|id| uuid::Uuid::parse_str(id.trim()).ok())
                    .filter(|id| !id.is_nil())
                    .map(|id| Arc::from(id.to_string()))
                    .unwrap_or_else(|| self.ephemeral_server_id.clone()),
            ),
            trusted_proxies: self.trusted_proxies.0.to_vec(),
        });
        enabled && !home
    }
}
async fn management_available(
    State(state): State<Management>,
    request: Request<Body>,
    next: Next,
) -> Response {
    if !state.refresh() {
        return StatusCode::NOT_FOUND.into_response();
    }
    next.run(request).await
}

/// The listener and HTTP management queue receive the same RedisOutput and auth state.
pub async fn router(
    app: Arc<Application>,
    redis: Arc<RedisOutput>,
    local_password: Option<String>,
    management_password: Option<String>,
) -> Result<Router> {
    let trusted_proxies = TrustedProxies::from_config(
        &app.config
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .value,
    );
    let management = Management {
        app: app.clone(),
        redis: redis.clone(),
        local_password: local_password.filter(|v| !v.is_empty()).map(Arc::from),
        environment_password: management_password
            .map(|v| v.trim().to_owned())
            .filter(|v| !v.is_empty())
            .map(Arc::from),
        ephemeral_server_id: uuid::Uuid::new_v4().to_string().into(),
        trusted_proxies: trusted_proxies.clone(),
    };
    management.refresh();
    app.coordinator.set_usage_publisher(Some(Arc::new(
        super::usage_publication::UsagePublication::new(
            redis.clone(),
            app.config.clone(),
            app.plugins.clone(),
        ),
    )));
    let state = Arc::new(PublicState {
        coordinator: app.coordinator.clone(),
        logger: app.logger.clone(),
        config: app.config.clone(),
        catalogs: app.catalogs.clone(),
        home: app.home.clone(),
        plugins: app.plugins.clone(),
    });
    let auth = Arc::new(AuthOperations::new(app.clone()));
    let plugins = Arc::new(PluginOperations::new(app.clone()));
    let mut router = public::basic_routes()
        .merge(public::inference::routes(state.clone()))
        .merge(public::media::routes(state.clone()))
        .merge(public::realtime::routes(state.clone()))
        .merge(public::auxiliary::routes(state.clone(), app.tunnel.clone()))
        .merge(public::search::routes(state.clone()))
        .merge(public::responses::http::routes(state.clone()))
        .merge(legacy::plugin_http::resources(plugins.clone()));
    if app.home.is_none() {
        router = router.merge(
            app.relay
                .routes()
                .layer(middleware::from_fn_with_state(state, relay_auth)),
        );
    }
    if let Some(manager) = &app.config_manager {
        let operations = Arc::new(Operations {
            app: app.clone(),
            config: ConfigOperations::new(app.clone()),
            auth: auth.clone(),
            plugins: plugins.clone(),
            reads: ReadOperations::new(app.clone()),
            redis: redis.clone(),
        });
        let routes = legacy::routes(LegacyState::new(manager.as_ref().clone(), operations))
            .layer(middleware::from_fn_with_state(
                plugins,
                legacy::plugin_http::management,
            ))
            .layer(middleware::from_fn_with_state(
                auth.clone(),
                legacy::auth_operations::plugin_auth_url,
            ));
        router = router.merge(redis.management.protect(routes).layer(
            middleware::from_fn_with_state(management.clone(), management_available),
        ));
        let callbacks = Router::new()
            .route(
                "/v0/management/oauth-callback",
                get(management_callback).post(management_callback),
            )
            .route(
                "/v8/management/oauth/callback",
                get(management_callback).post(management_callback),
            )
            .with_state(auth.clone())
            .layer(middleware::from_fn_with_state(
                management,
                management_available,
            ));
        router = router.merge(callbacks);
    }
    for path in [
        "/anthropic/callback",
        "/codex/callback",
        "/antigravity/callback",
        "/callback",
        "/devin/callback",
    ] {
        let auth = auth.clone();
        router = router.route(
            path,
            get(move |request| {
                let auth = auth.clone();
                async move { auth.public_callback(request).await }
            }),
        );
    }
    Ok(router
        .method_not_allowed_fallback(|| async { StatusCode::NOT_FOUND })
        .layer(middleware::from_fn(public_head_boundary))
        .layer(axum::Extension(trusted_proxies))
        .layer(middleware::from_fn_with_state(app, home_gate)))
}

async fn public_head_boundary(request: Request<Body>, next: Next) -> Response {
    let path = request.uri().path();
    if request.method() == Method::HEAD
        && !matches!(path, "/healthz" | "/v1/tunnel")
        && !path.starts_with("/v0/management")
        && !path.starts_with("/v8/management")
    {
        return StatusCode::NOT_FOUND.into_response();
    }
    next.run(request).await
}

async fn relay_auth(
    State(state): State<Arc<PublicState>>,
    mut request: Request<Body>,
    next: Next,
) -> Response {
    if request.uri().path() == "/v1/ws" && request.method() != Method::GET {
        return StatusCode::NOT_FOUND.into_response();
    }
    let enabled = state
        .config
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .get("ws-auth")
        .and_then(Value::as_bool)
        != Some(false);
    if enabled {
        if let Err(error) = public::request::authenticate_websocket(&state, &mut request).await {
            return error.response("openai");
        }
    }
    next.run(request).await
}

/// Apply global middleware after merging the management frontend and plugin routes.
pub fn finish_router(
    router: Router,
    config: Arc<std::sync::RwLock<Arc<crate::config::Config>>>,
    example_api_key_safe_mode: bool,
) -> Router {
    let router = safe_mode::protect(router, config.clone(), example_api_key_safe_mode);
    let router = compression::apply(router, config.clone())
        .layer(middleware::from_fn(recovery::recover))
        .layer(middleware::from_fn(cors));
    access::apply(body_limit::apply(router, config.clone()), &config)
}
async fn management_callback(
    State(auth): State<Arc<AuthOperations>>,
    request: Request<Body>,
) -> Response {
    let v8 = request.uri().path().starts_with("/v8/");
    let post = request.method() == Method::POST;
    let operation = match (v8, post) {
        (true, true) => LegacyOperation::PostOAuthCallbackV8,
        (true, false) => LegacyOperation::GetOAuthCallbackV8,
        (false, true) => LegacyOperation::PostOAuthCallback,
        (false, false) => LegacyOperation::GetOAuthCallback,
    };
    match auth.handle(operation, request).await {
        Ok(response) => response,
        Err(_) => StatusCode::NOT_FOUND.into_response(),
    }
}
pub(super) async fn home_gate(
    State(app): State<Arc<Application>>,
    request: Request<Body>,
    next: Next,
) -> Response {
    if app.home.is_some() {
        let path = request.uri().path();
        let management = path == "/management.html"
            || path == "/v0/management"
            || path.starts_with("/v0/management/")
            || path == "/v8/management"
            || path.starts_with("/v8/management/")
            || path.starts_with("/v0/resource/plugins/");
        if !management && app.current_home().is_none_or(|home| !home.heartbeat_ok()) {
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        }
    }
    next.run(request).await
}
pub(crate) async fn cors(request: Request<Body>, next: Next) -> Response {
    const ALLOWED: &str =
        "Authorization, Content-Type, X-Api-Key, X-Goog-Api-Key, Anthropic-Version, Anthropic-Beta";
    let mut allowed = HeaderValue::from_static(ALLOWED);
    if request.method() == Method::OPTIONS
        && let Some(requested) = request
            .headers()
            .get(header::ACCESS_CONTROL_REQUEST_HEADERS)
            .and_then(|v| v.to_str().ok())
    {
        let mut names: Vec<&str> = ALLOWED.split(", ").collect();
        let mut value = String::with_capacity(ALLOWED.len() + requested.len() + 2);
        value.push_str(ALLOWED);
        for name in requested
            .split(',')
            .map(str::trim)
            .filter(|v| !v.is_empty())
        {
            if names
                .iter()
                .any(|existing| existing.eq_ignore_ascii_case(name))
            {
                continue;
            }
            names.push(name);
            value.push_str(", ");
            let mut initial = true;
            for character in name.chars() {
                value.push(if initial {
                    character.to_ascii_uppercase()
                } else {
                    character.to_ascii_lowercase()
                });
                initial = character == '-';
            }
        }
        if let Ok(value) = HeaderValue::from_str(&value) {
            allowed = value;
        }
    }
    let mut response = if request.method() == Method::OPTIONS {
        StatusCode::NO_CONTENT.into_response()
    } else {
        next.run(request).await
    };
    let headers = response.headers_mut();
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_ORIGIN,
        HeaderValue::from_static("*"),
    );
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_METHODS,
        HeaderValue::from_static("GET, POST, PUT, PATCH, DELETE, OPTIONS"),
    );
    headers.insert(header::ACCESS_CONTROL_ALLOW_HEADERS, allowed);
    headers.insert(header::ACCESS_CONTROL_EXPOSE_HEADERS, HeaderValue::from_static("X-CPA-TRACE-ID, X-CPA-VERSION, X-CPA-COMMIT, X-CPA-BUILD-DATE, X-CPA-SUPPORT-PLUGIN, X-CPA-SERVER-ID, X-CPA-HOME-VERSION, X-CPA-HOME-BUILD-DATE, X-SERVER-VERSION, X-SERVER-BUILD-DATE, Location, Retry-After, ETag, X-Request-Id, OpenAI-Request-Id"));
    response
}

#[cfg(test)]
mod keep_alive_tests {
    use super::*;
    use crate::{
        config::Config,
        home::{
            HomeConfig,
            resp::{Connection, Frame},
        },
        runtime::{assembly::ApplicationOptions, backends::BackendConfig},
    };
    use axum::body::to_bytes;
    use http::Request;
    use std::sync::Arc;
    use tokio::{
        io::AsyncWriteExt,
        net::TcpListener,
        sync::oneshot,
        time::{advance, pause, resume},
    };
    use tower::ServiceExt;

    #[tokio::test(start_paused = true)]
    async fn authenticated_keep_alive_returns_success_and_idle_timer_stops_service() {
        let stop = CancellationToken::new();
        let (router, task) = keep_alive_router(Arc::from("password"), stop.clone());
        tokio::task::yield_now().await;
        advance(Duration::from_secs(7)).await;
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/keep-alive")
                    .header(header::AUTHORIZATION, "Bearer password")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            to_bytes(response.into_body(), usize::MAX).await.unwrap(),
            br#"{"status":"ok"}"#[..]
        );
        tokio::task::yield_now().await;
        advance(Duration::from_secs(7)).await;
        assert!(!stop.is_cancelled());
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::HEAD)
                    .uri("/keep-alive")
                    .header(header::AUTHORIZATION, "Bearer password")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        advance(Duration::from_secs(3)).await;
        tokio::task::yield_now().await;
        assert!(stop.is_cancelled());
        task.await.unwrap();
    }

    async fn keep_alive_status(router: &Router) -> StatusCode {
        router
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/keep-alive")
                    .header(header::AUTHORIZATION, "Bearer password")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap()
            .status()
    }

    #[tokio::test]
    async fn home_gate_blocks_keep_alive_renewal_until_lifecycle_recovers() {
        const CONFIG: &[u8] = b"port: 0\ncredential-concurrency: {cpa-heartbeat-timeout: 3s}\n";
        let directory = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut settings = HomeConfig::new(listener.local_addr().unwrap().to_string());
        settings.cluster_discovery = false;
        settings.operation_timeout = Duration::from_secs(60);
        let peer_stop = CancellationToken::new();
        let stopped = peer_stop.clone();
        let (configuration, mut configurations) = mpsc::unbounded_channel();
        let peer = tokio::spawn(async move {
            let mut connections = tokio::task::JoinSet::new();
            loop {
                let socket = tokio::select! {
                    _ = stopped.cancelled() => break,
                    socket = listener.accept() => socket.unwrap().0,
                };
                let stopped = stopped.clone();
                let configuration = configuration.clone();
                connections.spawn(async move {
                    let mut connection = Connection::new(socket);
                    loop {
                        let frame = tokio::select! {
                            _ = stopped.cancelled() => return,
                            frame = connection.receive() => match frame {
                                Ok(frame) => frame,
                                Err(_) => return,
                            },
                        };
                        let Frame::Array(Some(args)) = frame else {
                            panic!("expected Home command");
                        };
                        let args: Vec<_> = args
                            .into_iter()
                            .map(|arg| arg.bytes().unwrap().unwrap())
                            .collect();
                        let reply: &[u8] = match args[0].as_ref() {
                            b"GET" if args[1] == "config" => {
                                let (allow, allowed) = oneshot::channel();
                                configuration.send(allow).unwrap();
                                tokio::select! {
                                    _ = stopped.cancelled() => return,
                                    result = allowed => result.unwrap(),
                                }
                                connection
                                    .stream
                                    .write_all(format!("${}\r\n", CONFIG.len()).as_bytes())
                                    .await
                                    .unwrap();
                                connection.stream.write_all(CONFIG).await.unwrap();
                                b"\r\n"
                            }
                            b"GET" if args[1] == "plugin-tasks" => b"$-1\r\n",
                            b"PING" => b"+PONG\r\n",
                            b"SUBSCRIBE" => b"*3\r\n$9\r\nsubscribe\r\n$6\r\nconfig\r\n:1\r\n",
                            _ => panic!("unexpected Home command {args:?}"),
                        };
                        connection.stream.write_all(reply).await.unwrap();
                    }
                });
            }
            while let Some(result) = connections.join_next().await {
                result.unwrap();
            }
        });
        let node = Config::parse_yaml(b"port: 0\nhome: {enabled: true}\n").unwrap();
        let app = Application::open(
            node,
            BackendConfig::Home,
            ApplicationOptions {
                home: Some(settings),
                home_initial_config: Some(bytes::Bytes::from_static(CONFIG)),
                local_model: true,
                log_directory: Some(directory.path().join("logs")),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let home = app.home.as_ref().unwrap();
        let mut current = home.subscribe();
        let initial_config = configurations.recv().await.unwrap();
        pause();
        let stop = CancellationToken::new();
        let (routes, task) = keep_alive_router(Arc::from("password"), stop.clone());
        let router = routes.layer(middleware::from_fn_with_state(app.clone(), home_gate));
        assert!(home.current().is_none());
        tokio::task::yield_now().await;
        advance(Duration::from_secs(7)).await;
        assert_eq!(
            keep_alive_status(&router).await,
            StatusCode::SERVICE_UNAVAILABLE
        );
        advance(Duration::from_secs(4)).await;
        tokio::task::yield_now().await;
        assert!(
            stop.is_cancelled(),
            "unpublished Home must not renew keep-alive"
        );
        task.await.unwrap();
        resume();

        initial_config.send(()).unwrap();
        while current.borrow().is_none() {
            current.changed().await.unwrap();
        }
        let first = current.borrow_and_update().clone().unwrap();
        assert!(first.heartbeat_ok());
        pause();
        let stop = CancellationToken::new();
        let (routes, task) = keep_alive_router(Arc::from("password"), stop.clone());
        let router = routes.layer(middleware::from_fn_with_state(app.clone(), home_gate));

        tokio::task::yield_now().await;
        advance(Duration::from_secs(2)).await;
        assert_eq!(keep_alive_status(&router).await, StatusCode::OK);
        tokio::task::yield_now().await;
        advance(Duration::from_secs(2)).await;
        resume();
        while current.borrow().is_some() {
            current.changed().await.unwrap();
        }
        assert!(!first.heartbeat_ok());
        assert!(app.current_home().is_none());

        pause();
        advance(Duration::from_secs(5)).await;
        assert_eq!(
            keep_alive_status(&router).await,
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert!(!stop.is_cancelled());
        advance(Duration::from_secs(2)).await;
        tokio::task::yield_now().await;
        assert!(
            !stop.is_cancelled(),
            "healthy GET must renew the initial deadline"
        );
        advance(Duration::from_secs(2)).await;
        tokio::task::yield_now().await;
        assert!(
            stop.is_cancelled(),
            "503 must not renew the last healthy GET deadline"
        );
        task.await.unwrap();
        resume();

        let recovered_config = configurations.recv().await.unwrap();
        assert_eq!(
            keep_alive_status(&router).await,
            StatusCode::SERVICE_UNAVAILABLE
        );
        recovered_config.send(()).unwrap();
        while current.borrow().is_none() {
            current.changed().await.unwrap();
        }
        let recovered = current.borrow_and_update().clone().unwrap();
        assert!(recovered.heartbeat_ok());
        assert!(!Arc::ptr_eq(&first, &recovered));
        pause();
        let recovered_stop = CancellationToken::new();
        let (routes, recovered_task) =
            keep_alive_router(Arc::from("password"), recovered_stop.clone());
        let recovered_router = routes.layer(middleware::from_fn_with_state(app.clone(), home_gate));
        tokio::task::yield_now().await;

        advance(Duration::from_secs(2)).await;
        assert_eq!(keep_alive_status(&recovered_router).await, StatusCode::OK);
        tokio::task::yield_now().await;
        advance(Duration::from_secs(7)).await;
        assert!(!recovered_stop.is_cancelled());
        advance(Duration::from_secs(2)).await;
        tokio::task::yield_now().await;
        assert!(
            !recovered_stop.is_cancelled(),
            "recovered GET must renew the initial deadline"
        );
        advance(Duration::from_secs(2)).await;
        tokio::task::yield_now().await;
        assert!(recovered_stop.is_cancelled());
        recovered_task.await.unwrap();
        resume();

        app.shutdown().await.unwrap();
        peer_stop.cancel();
        peer.await.unwrap();
    }
}
