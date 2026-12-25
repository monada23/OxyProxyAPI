use super::super::*;
use sha2::{Digest, Sha256};
use std::sync::{
    LazyLock,
    atomic::{AtomicBool, Ordering},
};

const SCOPE: usize = 0;
const LOCATION: usize = 1;
const BARE: usize = 2;
const WARN: usize = 3;
const TTL: Duration = Duration::from_secs(3600);
struct Refusal {
    until: Instant,
    generation: u64,
    touched: u64,
}
#[derive(Default)]
struct Caches {
    entries: [HashMap<String, Refusal>; 4],
    sequence: u64,
    exchanges: HashMap<String, Vec<(u64, Arc<AtomicBool>)>>,
}
static CACHES: LazyLock<Mutex<Caches>> = LazyLock::new(|| Mutex::new(Caches::default()));

pub(in super::super) fn cache_key(credential: &CredentialSnapshot) -> String {
    let field = |names: &[&str]| {
        [None, credential.metadata.get("token")]
            .into_iter()
            .find_map(|nested| {
                names.iter().find_map(|name| {
                    nested
                        .map_or_else(|| credential.metadata.get(*name), |value| value.get(*name))
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|value| !value.is_empty())
                })
            })
    };
    let binding = if let Some(refresh) = field(&["refresh_token", "refreshToken"]) {
        let digest = format!("{:x}", Sha256::digest(refresh.as_bytes()));
        format!("refresh:{}", &digest[..16])
    } else if !meta(credential, "grant_scope").trim().is_empty() {
        format!("grant:{}", meta(credential, "grant_scope").trim())
    } else if let Some(access) = field(&["access_token", "accessToken"]) {
        format!("access_sha256:{:x}", Sha256::digest(access.as_bytes()))
    } else {
        return String::new();
    };
    let identity = if !credential.id.trim().is_empty() {
        format!("id:{}", credential.id.trim())
    } else if !credential.auth_index.trim().is_empty() {
        format!("index:{}", credential.auth_index.trim())
    } else if let Some(path) = credential
        .attributes
        .get("path")
        .filter(|value| !value.trim().is_empty())
    {
        format!("path:{}", path.trim())
    } else if let Some(source) = credential
        .attributes
        .get("source")
        .filter(|value| !value.trim().is_empty())
    {
        format!("source:{}", source.trim())
    } else {
        "anon".into()
    };
    format!(
        "{identity}|{binding}|epoch:{}",
        credential.registration_epoch
    )
}

fn active(caches: &mut Caches, kind: usize, key: &str, now: Instant) -> bool {
    caches.sequence += 1;
    let touched = caches.sequence;
    caches.entries[kind].get_mut(key).is_some_and(|entry| {
        entry.touched = touched;
        now < entry.until
    })
}
fn mark(caches: &mut Caches, kind: usize, key: &str, now: Instant) {
    if key.is_empty() {
        return;
    }
    let capacity = if kind == BARE { 4096 } else { 8192 };
    let entries = &mut caches.entries[kind];
    if entries.len() >= capacity && !entries.contains_key(key) {
        if let Some(oldest) = entries
            .iter()
            .min_by_key(|(_, entry)| entry.touched)
            .map(|(key, _)| key.clone())
        {
            entries.remove(&oldest);
        }
    }
    caches.sequence += 1;
    entries.insert(
        key.to_owned(),
        Refusal {
            until: now + TTL,
            generation: caches.sequence,
            touched: caches.sequence,
        },
    );
}
fn refusal(message: &'static str) -> ExecutionError {
    let mut error = failure(StatusCode::FORBIDDEN, message);
    error.request_scoped = true;
    error
}

pub(in super::super) fn check_probe(
    credential: &CredentialSnapshot,
) -> Result<u64, ExecutionError> {
    let key = cache_key(credential);
    let mut caches = CACHES.lock().unwrap_or_else(|error| error.into_inner());
    let now = Instant::now();
    if active(&mut caches, BARE, &key, now) {
        return Err(refusal("antigravity: upstream permission denied"));
    }
    if active(&mut caches, SCOPE, &key, now) {
        return Err(refusal("antigravity: credential missing auth/aicode scope"));
    }
    if active(&mut caches, LOCATION, &key, now) {
        return Err(refusal("antigravity: aicode location not eligible"));
    }
    caches.entries[LOCATION].remove(&key);
    Ok(0)
}
pub(in super::super) fn location_generation(credential: &CredentialSnapshot) -> u64 {
    CACHES
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .entries[LOCATION]
        .get(&cache_key(credential))
        .map_or(0, |entry| entry.generation)
}
pub(in super::super) fn clear_location(credential: &CredentialSnapshot, generation: u64) {
    let key = cache_key(credential);
    let mut caches = CACHES.lock().unwrap_or_else(|error| error.into_inner());
    if caches.entries[LOCATION]
        .get(&key)
        .is_some_and(|entry| entry.generation == generation)
    {
        caches.entries[LOCATION].remove(&key);
    }
}
pub(in super::super) fn mark_scope(
    credential: &CredentialSnapshot,
    tokens: &Mutex<HashMap<String, (Instant, String)>>,
) {
    let key = cache_key(credential);
    let mut caches = CACHES.lock().unwrap_or_else(|error| error.into_inner());
    mark(&mut caches, SCOPE, &key, Instant::now());
    if let Some(exchanges) = caches.exchanges.get(&key) {
        for (_, invalidated) in exchanges {
            invalidated.store(true, Ordering::Release);
        }
    }
    drop(caches);
    tokens
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .remove(&key);
}
pub(in super::super) fn observe_error(
    credential: &CredentialSnapshot,
    kind: Kind,
    shadow: bool,
    tokens: &Mutex<HashMap<String, (Instant, String)>>,
) {
    if shadow && kind == Kind::Scope {
        mark_scope(credential, tokens);
        return;
    }
    let kind = match (shadow, kind) {
        (true, Kind::Location) => LOCATION,
        (false, Kind::Bare) => BARE,
        _ => return,
    };
    mark(
        &mut CACHES.lock().unwrap_or_else(|error| error.into_inner()),
        kind,
        &cache_key(credential),
        Instant::now(),
    );
}

pub(super) fn cached_token(
    key: &str,
    tokens: &Mutex<HashMap<String, (Instant, String)>>,
) -> Result<Option<String>, ExecutionError> {
    let mut caches = CACHES.lock().unwrap_or_else(|error| error.into_inner());
    if active(&mut caches, SCOPE, key, Instant::now()) {
        return Err(refusal("antigravity: credential missing auth/aicode scope"));
    }
    Ok(tokens
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .get(key)
        .filter(|(until, _)| *until > Instant::now() + Duration::from_secs(300))
        .map(|(_, token)| token.clone()))
}

pub(super) struct ExchangeGuard {
    key: String,
    id: u64,
    invalidated: Arc<AtomicBool>,
}
impl Drop for ExchangeGuard {
    fn drop(&mut self) {
        let mut caches = CACHES.lock().unwrap_or_else(|error| error.into_inner());
        if let Some(exchanges) = caches.exchanges.get_mut(&self.key) {
            exchanges.retain(|(id, _)| *id != self.id);
            if exchanges.is_empty() {
                caches.exchanges.remove(&self.key);
            }
        }
    }
}
pub(super) fn begin_exchange(key: &str) -> Result<ExchangeGuard, ExecutionError> {
    let mut caches = CACHES.lock().unwrap_or_else(|error| error.into_inner());
    if active(&mut caches, SCOPE, key, Instant::now()) {
        return Err(refusal("antigravity: credential missing auth/aicode scope"));
    }
    caches.sequence += 1;
    let guard = ExchangeGuard {
        key: key.to_owned(),
        id: caches.sequence,
        invalidated: Arc::new(AtomicBool::new(false)),
    };
    caches
        .exchanges
        .entry(key.to_owned())
        .or_default()
        .push((guard.id, guard.invalidated.clone()));
    Ok(guard)
}
impl ExchangeGuard {
    pub(super) fn commit(
        &self,
        tokens: &Mutex<HashMap<String, (Instant, String)>>,
        token: String,
        until: Instant,
    ) -> Result<String, ExecutionError> {
        let _caches = CACHES.lock().unwrap_or_else(|error| error.into_inner());
        if self.invalidated.load(Ordering::Acquire) {
            return Err(refusal("antigravity: credential missing auth/aicode scope"));
        }
        let mut cache = tokens.lock().unwrap_or_else(|error| error.into_inner());
        cache.retain(|_, (until, _)| *until > Instant::now());
        if cache.len() >= 8192 && !cache.contains_key(&self.key) {
            if let Some(oldest) = cache
                .iter()
                .min_by_key(|(_, (until, _))| *until)
                .map(|(key, _)| key.clone())
            {
                cache.remove(&oldest);
            }
        }
        cache.insert(self.key.clone(), (until, token.clone()));
        Ok(token)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in super::super) enum Kind {
    Transient,
    Strict,
    Scope,
    Location,
    Bare,
    Auth,
    Rate,
    Payment,
    Cached,
}
#[derive(Debug)]
pub(in super::super) struct ProbeFailure {
    pub error: ExecutionError,
    pub kind: Kind,
}
impl From<ExecutionError> for ProbeFailure {
    fn from(error: ExecutionError) -> Self {
        Self {
            error,
            kind: Kind::Transient,
        }
    }
}
pub(in super::super) fn classify(status: StatusCode, body: &[u8]) -> Kind {
    let parsed = serde_json::from_slice::<Value>(body).unwrap_or(Value::Null);
    let value = parsed
        .as_array()
        .and_then(|items| items.first())
        .unwrap_or(&parsed);
    let value = value
        .get("response")
        .filter(|response| response.get("error").is_some())
        .unwrap_or(value);
    let policy = policy::classify(value);
    if policy.credential_terminal || policy.request_terminal {
        return Kind::Strict;
    }
    let effective = if status.is_success() {
        rpc_error(value, &HeaderMap::new()).map_or(status, |error| error.status)
    } else {
        status
    };
    let has_details = policy::details(value).next().is_some();
    let scope = if has_details {
        policy::details(value).any(|detail| {
            detail["reason"].as_str().is_some_and(|reason| {
                reason
                    .trim()
                    .eq_ignore_ascii_case("ACCESS_TOKEN_SCOPE_INSUFFICIENT")
            })
        })
    } else if effective == StatusCode::BAD_REQUEST {
        value["error"]
            .as_str()
            .is_some_and(|error| error.trim().eq_ignore_ascii_case("invalid_scope"))
    } else if effective == StatusCode::FORBIDDEN {
        ["/error/message", "/error/status", "/message", "/status"]
            .iter()
            .filter_map(|path| value.pointer(path).and_then(Value::as_str))
            .any(|message| {
                message
                    .to_ascii_uppercase()
                    .contains("ACCESS_TOKEN_SCOPE_INSUFFICIENT")
            })
            || parsed.is_null()
                && String::from_utf8_lossy(body)
                    .to_ascii_uppercase()
                    .contains("ACCESS_TOKEN_SCOPE_INSUFFICIENT")
    } else {
        false
    };
    if matches!(effective.as_u16(), 400 | 403) && scope {
        return Kind::Scope;
    }
    if effective == StatusCode::FORBIDDEN
        && policy::details(value).any(|detail| {
            detail["reason"]
                .as_str()
                .is_some_and(|reason| reason.trim().eq_ignore_ascii_case("LOCATION_NOT_ELIGIBLE"))
        })
    {
        return Kind::Location;
    }
    if status == StatusCode::FORBIDDEN
        && value.pointer("/error/status").and_then(Value::as_str) == Some("PERMISSION_DENIED")
        && !has_details
    {
        return Kind::Bare;
    }
    match effective.as_u16() {
        401 => Kind::Auth,
        402 => Kind::Payment,
        403 => Kind::Strict,
        429 => Kind::Rate,
        _ => Kind::Transient,
    }
}

pub(in super::super) fn target(
    config: &Value,
    snapshot: Option<&catalog::CatalogSnapshot>,
) -> (&'static str, bool, bool) {
    target_with_env(
        config,
        snapshot,
        std::env::var("USE_AICODE").ok().as_deref(),
    )
}
fn target_with_env(
    config: &Value,
    snapshot: Option<&catalog::CatalogSnapshot>,
    env: Option<&str>,
) -> (&'static str, bool, bool) {
    let flag = |flag: &str| {
        snapshot.is_some_and(|snapshot| {
            snapshot.aicode_flags_loaded
                && snapshot.aicode_experiment_flags.get(flag) == Some(&true)
        })
    };
    let preprod = flag("use-aicode-preprod-endpoint");
    let env = env.and_then(|value| match value.trim() {
        "1" | "t" | "T" | "true" | "TRUE" | "True" => Some(true),
        "0" | "f" | "F" | "false" | "FALSE" | "False" => Some(false),
        _ => None,
    });
    if let Some(enabled) = env {
        return if enabled {
            ("v1alpha", true, preprod)
        } else {
            ("v1internal", false, false)
        };
    }
    match config
        .pointer("/antigravity/aicode-endpoint-mode")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase()
        .as_str()
    {
        "v1alpha" => ("v1alpha", true, preprod),
        "auto" => (
            "auto",
            flag("use-aicode-jetski-endpoint")
                || flag("enable-inference-traffic-migration")
                || preprod,
            preprod,
        ),
        _ => ("v1internal", false, false),
    }
}
pub(in super::super) fn endpoint(credential: &CredentialSnapshot, preprod: bool) -> String {
    endpoint_with_env(
        credential,
        preprod,
        std::env::var("AICODE_ENDPOINT_URL").ok().as_deref(),
    )
}
fn admin_endpoint(raw: &str) -> Option<url::Url> {
    if raw.contains(['\r', '\n', '\t']) {
        return None;
    }
    let url = url::Url::parse(raw.trim()).ok()?;
    if url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || url.path() != "/"
    {
        return None;
    }
    if url.scheme() != "https"
        && !(url.scheme() == "http"
            && (url.host_str() == Some("localhost")
                || url
                    .host_str()
                    .and_then(|host| {
                        host.trim_matches(['[', ']'])
                            .parse::<std::net::IpAddr>()
                            .ok()
                    })
                    .is_some_and(|ip| ip.is_loopback())))
    {
        return None;
    }
    Some(url)
}
fn endpoint_with_env(credential: &CredentialSnapshot, preprod: bool, env: Option<&str>) -> String {
    if let Some(url) = env.and_then(admin_endpoint) {
        return url.as_str().trim_end_matches('/').to_owned();
    }
    for key in ["base_url", "baseUrl", "base_urls", "baseUrls"] {
        for raw in credential
            .attributes
            .get(key)
            .into_iter()
            .flat_map(|raw| raw.split(','))
        {
            let Some(url) = admin_endpoint(raw) else {
                continue;
            };
            let host = url.host_str().unwrap_or("");
            let trusted = matches!(
                host,
                "aicode.googleapis.com"
                    | "businessaicode.googleapis.com"
                    | "preprod-aicode.sandbox.googleapis.com"
            ) || [
                "-aicode.sandbox.googleapis.com",
                ".aicode.googleapis.com",
                "-businessaicode.sandbox.googleapis.com",
                ".businessaicode.googleapis.com",
            ]
            .iter()
            .any(|suffix| host.ends_with(suffix));
            if url.scheme() == "https" && url.port_or_known_default() == Some(443) && trusted {
                return format!("https://{host}");
            }
        }
    }
    if preprod {
        "https://preprod-aicode.sandbox.googleapis.com".into()
    } else {
        "https://aicode.googleapis.com".into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grant_keys_follow_refresh_or_verified_grant_and_registration_not_access_refresh() {
        let mut credential = CredentialSnapshot {
            id: "key-test".into(),
            registration_epoch: 1,
            ..Default::default()
        };
        assert!(cache_key(&credential).is_empty());
        credential.metadata.insert(
            "token".into(),
            json!({"refreshToken":"refresh","accessToken":"access"}),
        );
        let first = cache_key(&credential);
        credential
            .metadata
            .insert("access_token".into(), json!("rotated"));
        assert_eq!(cache_key(&credential), first);
        credential.registration_epoch = 2;
        assert_ne!(cache_key(&credential), first);
        credential.metadata.remove("token");
        credential
            .metadata
            .insert("grant_scope".into(), json!("home-verified"));
        assert!(cache_key(&credential).contains("|grant:home-verified|epoch:2"));
    }

    #[test]
    fn scope_mark_fences_inflight_exchange_even_after_bounded_cache_eviction() {
        let credential = CredentialSnapshot {
            id: "exchange-guard-test".into(),
            metadata: BTreeMap::from([("access_token".into(), json!("guard-token"))]),
            ..Default::default()
        };
        let key = cache_key(&credential);
        let tokens = Mutex::new(HashMap::new());
        let guard = begin_exchange(&key).unwrap();
        mark_scope(&credential, &tokens);
        {
            let mut caches = CACHES.lock().unwrap();
            for index in 0..8193 {
                mark(
                    &mut caches,
                    SCOPE,
                    &format!("scope-churn-{index}"),
                    Instant::now(),
                );
            }
        }
        assert!(
            guard
                .commit(&tokens, "late-grant".into(), Instant::now() + TTL)
                .is_err()
        );
        assert!(tokens.lock().unwrap().is_empty());
    }

    #[test]
    fn location_success_cannot_clear_a_newer_refusal_and_bare_denial_is_grant_scoped() {
        let credential = CredentialSnapshot {
            id: "location-fence-test".into(),
            metadata: BTreeMap::from([("refresh_token".into(), json!("location-grant"))]),
            ..Default::default()
        };
        let tokens = Mutex::new(HashMap::new());
        let before = location_generation(&credential);
        observe_error(&credential, Kind::Location, true, &tokens);
        clear_location(&credential, before);
        assert!(check_probe(&credential).is_err());
        let current = location_generation(&credential);
        clear_location(&credential, current);
        assert!(check_probe(&credential).is_ok());
        observe_error(&credential, Kind::Bare, false, &tokens);
        assert!(check_probe(&credential).unwrap_err().request_scoped);
        let mut replacement = credential.clone();
        replacement.registration_epoch = 1;
        assert!(check_probe(&replacement).is_ok());
    }

    #[test]
    fn probe_classification_obeys_strict_scope_location_and_wire_only_bare_denial_precedence() {
        for (status, body, expected) in [
            (
                403,
                json!({"error":{"code":403,"status":"PERMISSION_DENIED"}}),
                Kind::Bare,
            ),
            (
                200,
                json!({"error":{"code":403,"status":"PERMISSION_DENIED"}}),
                Kind::Strict,
            ),
            (
                403,
                json!({"error":{"code":403,"details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"LOCATION_NOT_ELIGIBLE"}]}}),
                Kind::Location,
            ),
            (
                403,
                json!({"error":{"code":403,"details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"ACCESS_TOKEN_SCOPE_INSUFFICIENT"}]}}),
                Kind::Scope,
            ),
            (
                429,
                json!({"error":{"code":429,"details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"ACCESS_TOKEN_SCOPE_INSUFFICIENT"}]}}),
                Kind::Rate,
            ),
            (
                403,
                json!({"error":{"code":403,"details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"TOS_VIOLATION"},{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"ACCESS_TOKEN_SCOPE_INSUFFICIENT"}]}}),
                Kind::Strict,
            ),
            (400, json!({"error":"invalid_scope"}), Kind::Scope),
        ] {
            assert_eq!(
                classify(
                    StatusCode::from_u16(status).unwrap(),
                    body.to_string().as_bytes()
                ),
                expected,
                "{body}"
            );
        }
    }

    #[test]
    fn target_and_endpoint_use_loaded_flags_and_validated_admin_authority_only() {
        let config = json!({"antigravity":{"aicode-endpoint-mode":"auto"}});
        let mut snapshot = catalog::CatalogSnapshot {
            aicode_experiment_flags: BTreeMap::from([("use-aicode-preprod-endpoint".into(), true)]),
            ..Default::default()
        };
        assert_eq!(
            target_with_env(&config, Some(&snapshot), None),
            ("auto", false, false)
        );
        snapshot.aicode_flags_loaded = true;
        assert_eq!(
            target_with_env(&config, Some(&snapshot), None),
            ("auto", true, true)
        );
        assert_eq!(
            target_with_env(&config, Some(&snapshot), Some(" FALSE ")),
            ("v1internal", false, false)
        );
        let mut credential = CredentialSnapshot {
            metadata: BTreeMap::from([(
                "aicode_base_url".into(),
                json!("http://attacker.invalid"),
            )]),
            ..Default::default()
        };
        assert_eq!(
            endpoint_with_env(&credential, true, None),
            "https://preprod-aicode.sandbox.googleapis.com"
        );
        credential.attributes.insert(
            "base_urls".into(),
            "https://untrusted.invalid,https://businessaicode.googleapis.com/".into(),
        );
        assert_eq!(
            endpoint_with_env(&credential, true, None),
            "https://businessaicode.googleapis.com"
        );
        assert_eq!(
            endpoint_with_env(&credential, true, Some("http://127.0.0.1:1234/")),
            "http://127.0.0.1:1234"
        );
        assert_eq!(
            endpoint_with_env(&credential, true, Some("http://remote.invalid")),
            "https://businessaicode.googleapis.com"
        );
    }
}

pub(in super::super) fn warn_scope(credential: &CredentialSnapshot, enabled: bool) -> bool {
    if !enabled {
        return false;
    }
    let key = cache_key(credential);
    if key.is_empty() {
        return false;
    }
    let mut caches = CACHES.lock().unwrap_or_else(|error| error.into_inner());
    let now = Instant::now();
    if active(&mut caches, WARN, &key, now) {
        return false;
    }
    mark(&mut caches, WARN, &key, now);
    drop(caches);
    tracing::warn!(auth_id = %credential.id, flag = "sign-out-missing-aicode-scope", required_scope = "https://www.googleapis.com/auth/aicode", "Antigravity credential missing auth/aicode scope; re-authenticate this account");
    true
}

#[cfg(test)]
#[test]
fn scope_sign_out_warning_is_opt_in_and_rate_limited_per_grant() {
    let credential = CredentialSnapshot {
        id: "scope-warning".into(),
        metadata: BTreeMap::from([("access_token".into(), json!("warning-binding"))]),
        ..Default::default()
    };
    assert!(!warn_scope(&credential, false));
    assert!(warn_scope(&credential, true));
    assert!(!warn_scope(&credential, true));
}
