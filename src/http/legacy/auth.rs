use axum::{
    Router,
    body::Body,
    extract::{State, connect_info::ConnectInfo},
    http::{Request, Response, StatusCode, header},
    middleware::{self, Next},
};
use serde::Serialize;
use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{Arc, Mutex, RwLock},
    time::{Duration, Instant},
};

#[derive(Clone, Debug, Default)]
pub struct ManagementAuthConfig {
    pub available: bool,
    pub allow_remote: bool,
    pub secret_hash: Option<Arc<str>>,
    pub env_secret: Option<Arc<str>>,
    pub local_password: Option<Arc<str>>,
    pub server_id: Option<Arc<str>>,
}

#[derive(Clone)]
pub struct ManagementAuth {
    config: Arc<RwLock<ManagementAuthConfig>>,
    attempts: Arc<Mutex<HashMap<String, Attempt>>>,
}

#[derive(Clone, Copy, Default)]
struct Attempt {
    failures: u8,
    last_activity: Option<Instant>,
    blocked_until: Option<Instant>,
}

#[derive(Serialize)]
struct AuthError<'a> {
    error: &'a str,
}

impl ManagementAuth {
    pub fn new(config: ManagementAuthConfig) -> Self {
        Self {
            config: Arc::new(RwLock::new(config)),
            attempts: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn update(&self, config: ManagementAuthConfig) {
        *self
            .config
            .write()
            .expect("management auth config lock poisoned") = config;
    }

    /// Apply one shared authentication state to all management routers, including extensions.
    pub fn protect(&self, router: Router) -> Router {
        router.layer(middleware::from_fn_with_state(self.clone(), authorize))
    }

    pub fn authenticate(
        &self,
        client_ip: &str,
        local_client: bool,
        provided: Option<&str>,
    ) -> Result<(), (StatusCode, String)> {
        const BAN: Duration = Duration::from_secs(30 * 60);
        const IDLE: Duration = Duration::from_secs(2 * 60 * 60);
        let config = self
            .config
            .read()
            .expect("management auth config lock poisoned")
            .clone();
        if !config.available {
            return Err((StatusCode::NOT_FOUND, "".into()));
        }
        let now = Instant::now();
        {
            let mut attempts = self
                .attempts
                .lock()
                .expect("management attempts lock poisoned");
            attempts.retain(|_, entry| {
                entry
                    .last_activity
                    .is_some_and(|at| now.duration_since(at) <= IDLE)
                    || entry.blocked_until.is_some_and(|until| now < until)
            });
            let entry = attempts.entry(client_ip.to_owned()).or_default();
            entry.last_activity = Some(now);
            if let Some(until) = entry.blocked_until {
                if now < until {
                    return Err((
                        StatusCode::FORBIDDEN,
                        format!(
                            "IP banned due to too many failed attempts. Try again in {}",
                            format_duration(until.duration_since(now).as_secs_f64())
                        ),
                    ));
                }
                entry.blocked_until = None;
                entry.failures = 0;
            }
        }
        if !local_client && !config.allow_remote {
            return Err((StatusCode::FORBIDDEN, "remote management disabled".into()));
        }
        if config.secret_hash.is_none() && config.env_secret.is_none() {
            return Err((
                StatusCode::FORBIDDEN,
                "remote management key not set".into(),
            ));
        }
        let Some(provided) = provided.filter(|key| !key.is_empty()) else {
            self.record_failure(client_ip, now, BAN);
            return Err((StatusCode::UNAUTHORIZED, "missing management key".into()));
        };
        let valid_local = local_client
            && config
                .local_password
                .as_deref()
                .is_some_and(|secret| constant_time_equal(provided.as_bytes(), secret.as_bytes()));
        let valid_env = config
            .env_secret
            .as_deref()
            .is_some_and(|secret| constant_time_equal(provided.as_bytes(), secret.as_bytes()));
        let valid_hash = config
            .secret_hash
            .as_deref()
            .is_some_and(|hash| bcrypt::verify(provided, hash).unwrap_or(false));
        if valid_local || valid_env || valid_hash {
            if let Some(attempt) = self
                .attempts
                .lock()
                .expect("management attempts lock poisoned")
                .get_mut(client_ip)
            {
                attempt.failures = 0;
                attempt.blocked_until = None;
            }
            return Ok(());
        }
        self.record_failure(client_ip, now, BAN);
        Err((StatusCode::UNAUTHORIZED, "invalid management key".into()))
    }

    fn record_failure(&self, client_ip: &str, now: Instant, ban: Duration) {
        let mut attempts = self
            .attempts
            .lock()
            .expect("management attempts lock poisoned");
        failed(attempts.entry(client_ip.to_owned()).or_default(), now, ban);
    }
}

fn failed(entry: &mut Attempt, now: Instant, ban: Duration) {
    entry.failures = entry.failures.saturating_add(1);
    entry.last_activity = Some(now);
    if entry.failures >= 5 {
        entry.failures = 0;
        entry.blocked_until = Some(now + ban);
    }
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

fn format_duration(seconds: f64) -> String {
    let rounded = (seconds + 0.5) as u64;
    if rounded >= 60 {
        format!("{}m {}s", rounded / 60, rounded % 60)
    } else {
        format!("{rounded}s")
    }
}

async fn authorize(
    State(auth): State<ManagementAuth>,
    request: Request<Body>,
    next: Next,
) -> Response<Body> {
    let path = request.uri().path();
    let callback = matches!(
        path,
        "/v0/management/oauth-callback" | "/v8/management/oauth/callback"
    );
    if callback {
        let available = auth
            .config
            .read()
            .expect("management auth config lock poisoned")
            .available;
        if !available {
            return Response::builder()
                .status(StatusCode::NOT_FOUND)
                .body(Body::empty())
                .expect("valid response");
        }
        return next.run(request).await;
    }
    let client_ip = request
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|address| address.0.ip());
    let ip = client_ip.map_or_else(|| "unknown".to_owned(), |address| address.to_string());
    let local = client_ip.is_some_and(|address| address.is_loopback());
    let provided = management_key(request.headers());
    if let Err((status, message)) = auth.authenticate(&ip, local, provided.as_deref()) {
        if status == StatusCode::NOT_FOUND {
            return Response::builder()
                .status(status)
                .body(Body::empty())
                .expect("valid response");
        }
        let body =
            serde_json::to_vec(&AuthError { error: &message }).expect("serializable auth error");
        return Response::builder()
            .status(status)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body))
            .expect("valid response");
    }
    let server_id = auth
        .config
        .read()
        .expect("management auth config lock poisoned")
        .server_id
        .clone();
    let include_server_id = request.method() != http::Method::OPTIONS;
    let mut response = next.run(request).await;
    if include_server_id {
        if let Some(server_id) = server_id {
            if let Ok(value) = server_id.parse() {
                response.headers_mut().insert("x-server-id", value);
            }
        }
    }
    response
}

fn management_key(headers: &http::HeaderMap) -> Option<String> {
    if let Some(value) = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .filter(|value| !value.is_empty())
    {
        let mut parts = value.splitn(2, ' ');
        let scheme = parts.next().unwrap_or_default();
        let key = parts.next();
        return match key {
            Some(key) if scheme.eq_ignore_ascii_case("bearer") => Some(key.to_owned()),
            _ => Some(value.to_owned()),
        };
    }
    headers
        .get("x-management-key")
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fifth_bad_key_bans_until_expiration_and_valid_key_clears_count() {
        let hash = bcrypt::hash("secret", 4).unwrap();
        let auth = ManagementAuth::new(ManagementAuthConfig {
            available: true,
            secret_hash: Some(hash.into()),
            ..Default::default()
        });
        for _ in 0..4 {
            assert_eq!(
                auth.authenticate("127.0.0.1", true, Some("wrong"))
                    .unwrap_err()
                    .0,
                StatusCode::UNAUTHORIZED
            );
        }
        assert_eq!(
            auth.authenticate("127.0.0.1", true, Some("wrong"))
                .unwrap_err()
                .0,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            auth.authenticate("127.0.0.1", true, Some("secret"))
                .unwrap_err()
                .0,
            StatusCode::FORBIDDEN
        );
    }
}
