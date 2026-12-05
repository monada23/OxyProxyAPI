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
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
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
    /// Forwarded client headers are accepted only when the direct peer is in this list.
    pub trusted_proxies: Vec<String>,
}

#[derive(Clone)]
pub struct ManagementAuth {
    config: Arc<RwLock<ManagementAuthConfig>>,
    attempts: Arc<Mutex<HashMap<String, Attempt>>>,
}

#[derive(Clone)]
pub(crate) struct AuthenticatedManagement {
    pub(crate) server_id: Option<Arc<str>>,
}

#[derive(Clone)]
pub(crate) struct ConfigServerIdentity(pub(crate) Arc<str>);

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
        let config = self
            .config
            .read()
            .expect("management auth config lock poisoned")
            .clone();
        self.authenticate_config(&config, client_ip, local_client, provided)
    }

    fn authenticate_config(
        &self,
        config: &ManagementAuthConfig,
        client_ip: &str,
        local_client: bool,
        provided: Option<&str>,
    ) -> Result<(), (StatusCode, String)> {
        const BAN: Duration = Duration::from_secs(30 * 60);
        const IDLE: Duration = Duration::from_secs(2 * 60 * 60);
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

fn canonical_ip(address: IpAddr) -> IpAddr {
    match address {
        IpAddr::V6(address) => address
            .to_ipv4_mapped()
            .map(IpAddr::V4)
            .unwrap_or(IpAddr::V6(address)),
        address => address,
    }
}
fn trusted_proxy(peer: IpAddr, entries: &[String]) -> bool {
    entries.iter().any(|entry| {
        if let Ok(address) = entry.parse::<IpAddr>() {
            return canonical_ip(address) == peer;
        }
        let Some((address, prefix)) = entry.split_once('/') else {
            return false;
        };
        let Ok(address) = address.parse::<IpAddr>() else {
            return false;
        };
        let Ok(prefix) = prefix.parse::<u8>() else {
            return false;
        };
        let address = canonical_ip(address);
        match (address, peer) {
            (IpAddr::V4(network), IpAddr::V4(peer)) if prefix <= 32 => {
                let mask = if prefix == 0 {
                    0
                } else {
                    u32::MAX << (32 - prefix)
                };
                u32::from(network) & mask == u32::from(peer) & mask
            }
            (IpAddr::V6(network), IpAddr::V6(peer)) if prefix <= 128 => {
                let mask = if prefix == 0 {
                    0
                } else {
                    u128::MAX << (128 - prefix)
                };
                u128::from(network) & mask == u128::from(peer) & mask
            }
            _ => false,
        }
    })
}

fn request_client_ip(request: &Request<Body>, config: &ManagementAuthConfig) -> Option<IpAddr> {
    let direct = request
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|address| canonical_ip(address.0.ip()))?;
    if !trusted_proxy(direct, &config.trusted_proxies) {
        return Some(direct);
    }
    let forwarded = request
        .headers()
        .get("x-forwarded-for")
        .and_then(|value| value.to_str().ok());
    if let Some(forwarded) = forwarded {
        let parsed = forwarded
            .split(',')
            .map(|item| item.trim().parse::<IpAddr>().map(canonical_ip))
            .collect::<Result<Vec<_>, _>>();
        if let Ok(mut addresses) = parsed {
            if !addresses.is_empty() {
                addresses.push(direct);
                while addresses.len() > 1
                    && trusted_proxy(
                        *addresses.last().expect("nonempty chain"),
                        &config.trusted_proxies,
                    )
                {
                    addresses.pop();
                }
                return addresses.last().copied();
            }
        }
    }
    request
        .headers()
        .get("x-real-ip")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse().ok())
        .map(canonical_ip)
        .or(Some(direct))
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
        format!("{}m{}s", rounded / 60, rounded % 60)
    } else {
        format!("{rounded}s")
    }
}

async fn authorize(
    State(auth): State<ManagementAuth>,
    mut request: Request<Body>,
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
    let auth_config = auth
        .config
        .read()
        .expect("management auth config lock poisoned")
        .clone();
    let client_ip = request_client_ip(&request, &auth_config);
    let ip = client_ip.map_or_else(|| "unknown".to_owned(), |address| address.to_string());
    let local = client_ip.is_some_and(|address| {
        address == IpAddr::V4(Ipv4Addr::LOCALHOST) || address == IpAddr::V6(Ipv6Addr::LOCALHOST)
    });
    let provided = management_key(request.headers());
    if let Err((status, message)) =
        auth.authenticate_config(&auth_config, &ip, local, provided.as_deref())
    {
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
    let server_id = auth_config.server_id.clone();
    request.extensions_mut().insert(AuthenticatedManagement {
        server_id: server_id.clone(),
    });
    let include_server_id = request.method() != http::Method::OPTIONS;
    let mut response = next.run(request).await;
    if include_server_id {
        let id = response
            .extensions_mut()
            .remove::<ConfigServerIdentity>()
            .map(|identity| identity.0)
            .or(server_id);
        response.headers_mut().remove("x-cpa-server-id");
        if let Some(value) = id.and_then(|id| id.parse().ok()) {
            response.headers_mut().insert("x-cpa-server-id", value);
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
        let provided = match key {
            Some(key) if scheme.eq_ignore_ascii_case("bearer") => key,
            _ => value,
        };
        if !provided.is_empty() {
            return Some(provided.to_owned());
        }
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

#[cfg(test)]
mod identity_tests {
    use super::*;
    use tower::ServiceExt;

    #[test]
    fn trusted_forwarded_chain_resolves_the_first_untrusted_client() {
        let config = ManagementAuthConfig {
            trusted_proxies: vec!["10.0.0.0/8".into()],
            ..Default::default()
        };
        let mut request = Request::builder()
            .header("x-forwarded-for", "198.51.100.5, 203.0.113.7, 10.0.0.2")
            .body(Body::empty())
            .unwrap();
        request
            .extensions_mut()
            .insert(ConnectInfo("10.0.0.1:1234".parse::<SocketAddr>().unwrap()));
        assert_eq!(
            request_client_ip(&request, &config),
            Some("203.0.113.7".parse().unwrap())
        );
        assert_eq!(
            canonical_ip("::ffff:127.0.0.1".parse().unwrap()),
            IpAddr::V4(Ipv4Addr::LOCALHOST)
        );
    }

    #[tokio::test]
    async fn successful_auth_preserves_a_committed_management_identity() {
        let auth = ManagementAuth::new(ManagementAuthConfig {
            available: true,
            env_secret: Some("secret".into()),
            local_password: Some("local".into()),
            server_id: Some("old-id".into()),
            trusted_proxies: vec!["10.0.0.0/8".into()],
            ..Default::default()
        });
        let router = auth.protect(Router::new().route(
            "/",
            axum::routing::get(|| async {
                let mut response = Response::new(Body::from("ok"));
                response
                    .extensions_mut()
                    .insert(ConfigServerIdentity("committed-id".into()));
                response
            }),
        ));
        let mut request = Request::builder()
            .header("x-forwarded-for", "127.0.0.1, 10.0.0.2")
            .header("authorization", "Bearer ")
            .header("x-management-key", "local")
            .body(Body::empty())
            .unwrap();
        request
            .extensions_mut()
            .insert(ConnectInfo("10.0.0.1:1234".parse::<SocketAddr>().unwrap()));
        let response = router.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()["x-cpa-server-id"], "committed-id");
    }
}
