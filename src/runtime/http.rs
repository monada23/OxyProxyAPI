//! Production composition shares Application authorities with every protocol adapter.
pub mod body_limit;
pub mod safe_mode;
use super::{Result, assembly::Application, redis_output::RedisOutput};
use crate::{
    config::{ConfigSnapshot, ConfigWriteError},
    http::{
        common::json_response,
        extensions,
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
use std::{future::Future, pin::Pin, sync::Arc};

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
            trusted_proxies: config
                .get("trusted-proxies")
                .and_then(Value::as_array)
                .map(|values| {
                    values
                        .iter()
                        .filter_map(Value::as_str)
                        .map(str::to_owned)
                        .collect()
                })
                .unwrap_or_default(),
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
    let management = Management {
        app: app.clone(),
        redis: redis.clone(),
        local_password: local_password.filter(|v| !v.is_empty()).map(Arc::from),
        environment_password: management_password
            .map(|v| v.trim().to_owned())
            .filter(|v| !v.is_empty())
            .map(Arc::from),
        ephemeral_server_id: uuid::Uuid::new_v4().to_string().into(),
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
        .merge(public::responses::http::routes(state))
        .merge(legacy::plugin_http::resources(plugins.clone()));
    if let Some(manager) = &app.config_manager {
        let operations = Arc::new(Operations {
            app: app.clone(),
            config: ConfigOperations::new(app.clone()),
            auth: auth.clone(),
            plugins: plugins.clone(),
            reads: ReadOperations::new(app.clone()),
            redis: redis.clone(),
        });
        let mut routes = legacy::routes(LegacyState::new(manager.as_ref().clone(), operations))
            .layer(middleware::from_fn_with_state(
                plugins,
                legacy::plugin_http::management,
            ));
        if let Some(store) = &app.store {
            routes = routes.nest("/v8/management/oxyproxy", extensions::routes(store.clone()));
            router = router.merge(extensions::self_usage_routes(store.clone()));
        }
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
    Ok(router.layer(middleware::from_fn_with_state(app, home_gate)))
}

/// Apply global middleware after merging the management frontend and plugin routes.
pub fn finish_router(
    router: Router,
    config: Arc<std::sync::RwLock<Arc<crate::config::Config>>>,
    example_api_key_safe_mode: bool,
) -> Router {
    let router = safe_mode::protect(router, config.clone(), example_api_key_safe_mode)
        .layer(middleware::from_fn(cors));
    body_limit::apply(router, config)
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
async fn home_gate(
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
