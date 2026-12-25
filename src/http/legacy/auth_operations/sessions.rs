use super::files::{recovery_fields, siwc_eligible, siwc_status};
use super::*;
use crate::{
    logging::sanitize_renewal_message, plugin::adapters::PluginAdapter, runtime::RuntimeError,
    transport::ProxyConfig,
};
use sha2::{Digest, Sha256};
use std::time::Duration;
use tokio::time::Instant;

pub(super) struct Session {
    provider: String,
    proxy: ProxyConfig,
    target: Option<Arc<CredentialSnapshot>>,
    verify: Option<String>,
    kind: Kind,
    expires: Instant,
    cancel: CancellationToken,
    gate: AsyncMutex<()>,
    progress: Mutex<Progress>,
}
#[derive(Clone)]
enum Kind {
    Browser,
    Device,
    Siwc {
        redirect: String,
    },
    Plugin {
        adapter: Arc<PluginAdapter>,
        metadata: Value,
    },
}
#[derive(Clone, Copy)]
pub(super) struct SiwcCallbackRequiresV8;
enum Progress {
    Pending,
    Exchanging,
    Committing,
    Completed {
        auth_id: String,
        at: Instant,
        recovery: Option<Box<PluginRecovery>>,
    },
    Failed(String, Instant),
}
struct PluginPoll(Arc<Session>);

impl Drop for PluginPoll {
    fn drop(&mut self) {
        let mut progress = self
            .0
            .progress
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if matches!(*progress, Progress::Exchanging) {
            *progress = Progress::Pending;
        }
    }
}

struct PluginRecovery {
    grant: Option<[u8; 32]>,
    adopted: Option<(u64, u64)>,
    adoption_error: &'static str,
    verification_error: Option<String>,
}

impl PluginRecovery {
    fn status(&mut self, application: &Application, id: &str) -> Value {
        let mut response = json!({"status":"ok","auth_id":id,"saved":true,"adopted":false});
        let mut adoption_error = self.adoption_error;
        if let Some(auth) = application.scheduler.credential(id) {
            let version = (auth.registration_epoch, auth.credential_version);
            let matches = if let Some(grant) = self.grant {
                let matches = oauth_grant(&auth) == Some(grant);
                if !matches && self.adopted.is_some() {
                    adoption_error = "Credential was replaced in active runtime after login";
                }
                matches
            } else {
                self.adopted == Some(version)
            };
            if matches {
                self.adopted.get_or_insert(version);
                self.adoption_error = "";
                response["adopted"] = json!(true);
                let now = chrono::Utc::now();
                let quota_blocked = application
                    .scheduler
                    .auth_observation(id, std::time::Instant::now(), now)
                    .is_some_and(|observation| observation.quota_blocked);
                recovery_fields(&mut response, &auth, quota_blocked, now);
            }
        }
        if response["adopted"] == false {
            response["recovery_stage"] = json!("credential_saved");
            if !adoption_error.is_empty() {
                response["adoption_error"] = json!(adoption_error);
            }
        }
        if let Some(error) = &self.verification_error {
            response["verification_error"] = json!(error);
        }
        response
    }
}

impl Session {
    fn pending(&self) -> bool {
        !self.cancel.is_cancelled()
            && Instant::now() < self.expires
            && matches!(
                *self
                    .progress
                    .lock()
                    .unwrap_or_else(|error| error.into_inner()),
                Progress::Pending | Progress::Exchanging
            )
    }
    fn fail(&self, message: &str) {
        let expires = if matches!(self.kind, Kind::Plugin { .. }) {
            Instant::now() + Duration::from_secs(1800)
        } else {
            self.expires
        };
        *self
            .progress
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = Progress::Failed(message.into(), expires);
        self.cancel.cancel();
    }
    fn public_status(&self, application: &Application) -> Value {
        match &mut *self
            .progress
            .lock()
            .unwrap_or_else(|error| error.into_inner())
        {
            Progress::Completed {
                auth_id,
                at,
                recovery,
            } if Instant::now().duration_since(*at) < Duration::from_secs(60) => {
                if let Some(recovery) = recovery {
                    return recovery.status(application, auth_id);
                }
                let mut value = json!({"status":"ok"});
                if self.target.is_some() {
                    value["saved"] = json!(true);
                    value["adopted"] = json!(true);
                    value["auth_id"] = json!(auth_id);
                }
                value
            }
            Progress::Completed { .. } => {
                json!({"status":"error","error":"unknown or expired state"})
            }
            Progress::Failed(message, expires) if Instant::now() < *expires => {
                json!({"status":"error","error":message})
            }
            Progress::Committing => json!({"status":"wait"}),
            _ if Instant::now() >= self.expires || self.cancel.is_cancelled() => {
                json!({"status":"error","error":"unknown or expired state"})
            }
            _ => json!({"status":"wait"}),
        }
    }
}
fn plugin_metadata(query: Option<&str>, v8: bool) -> serde_json::Map<String, Value> {
    let mut metadata = serde_json::Map::new();
    for (key, value) in url::form_urlencoded::parse(query.unwrap_or("").as_bytes()) {
        if v8 && key == "provider" {
            continue;
        }
        match metadata.entry(key.into_owned()) {
            serde_json::map::Entry::Vacant(entry) => {
                entry.insert(json!(value));
            }
            serde_json::map::Entry::Occupied(mut entry) => {
                let previous = entry.get_mut();
                if let Value::Array(values) = previous {
                    values.push(json!(value));
                } else {
                    *previous = json!([previous.take(), value]);
                }
            }
        }
    }
    metadata
}

impl AuthOperations {
    fn session(&self, state: &str) -> Option<Arc<Session>> {
        let mut sessions = self
            .sessions
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        sessions.retain(|state, session| {
            let keep = match &*session
                .progress
                .lock()
                .unwrap_or_else(|error| error.into_inner())
            {
                Progress::Completed { at, .. } => {
                    Instant::now().duration_since(*at) < Duration::from_secs(60)
                }
                Progress::Committing => true,
                Progress::Failed(_, expires) => Instant::now() < *expires,
                _ => Instant::now() < session.expires,
            };
            if !keep {
                session.cancel.cancel();
                self.oauth.cancel(state);
            }
            keep
        });
        sessions.get(state).cloned()
    }
    pub(super) async fn invalidate_target(&self, name: &str) {
        let sessions = self
            .sessions
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .iter()
            .filter(|(_, session)| {
                session.target.as_ref().is_some_and(|target| {
                    target.id.as_ref() == name || target.file_name.as_ref() == name
                })
            })
            .map(|(state, session)| (state.clone(), session.clone()))
            .collect::<Vec<_>>();
        for (state, session) in sessions {
            let _gate = session.gate.lock().await;
            if session.pending() {
                session.fail(if matches!(session.kind, Kind::Plugin { .. }) {
                    "Failed to save authentication tokens"
                } else {
                    "SIWC binding target is no longer available"
                });
                self.oauth.cancel(&state);
            }
        }
    }
    pub(super) async fn start_plugin_oauth(
        &self,
        provider: &str,
        adapter: Arc<PluginAdapter>,
        request: Request<Body>,
    ) -> Response<Body> {
        let cancel = self.application.tasks.cancel.child_token();
        let (state, url, kind) = match self
            .plugin_login(
                provider,
                adapter,
                false,
                "",
                plugin_metadata(request.uri().query(), false),
                cancel.clone(),
            )
            .await
        {
            Ok(login) => login,
            Err(response) => return response,
        };
        let session = Arc::new(Session {
            provider: provider.to_owned(),
            proxy: ProxyConfig::Inherit,
            target: None,
            verify: None,
            kind,
            expires: Instant::now() + Duration::from_secs(1800),
            cancel,
            gate: AsyncMutex::new(()),
            progress: Mutex::new(Progress::Pending),
        });
        if let Err(response) = self.register_session(state.clone(), session) {
            return response;
        }
        json_response(
            StatusCode::OK,
            json!({"status":"ok","url":url,"state":state}),
        )
    }

    async fn plugin_login(
        &self,
        provider: &str,
        adapter: Arc<PluginAdapter>,
        v8: bool,
        raw_proxy: &str,
        metadata: serde_json::Map<String, Value>,
        cancel: CancellationToken,
    ) -> Result<(String, String, Kind), Response<Body>> {
        let callback = if v8 {
            "/v8/management/oauth/callback"
        } else {
            "/v0/management/oauth-callback"
        };
        let config = self
            .application
            .config
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        let base = format!(
            "{}://127.0.0.1:{}{callback}",
            if config.value.pointer("/tls/enable") == Some(&json!(true)) {
                "https"
            } else {
                "http"
            },
            config.value["port"].as_u64().unwrap_or(8317)
        );
        let mut host = self.application.management_host_summary();
        if !raw_proxy.is_empty() {
            host["ProxyURL"] = json!(raw_proxy);
        }
        let response = adapter
            .invoke(
                cancel,
                "auth.login.start",
                json!({"Provider":provider,"BaseURL":base,"Host":host,"Metadata":metadata}),
            )
            .await
            .map_err(|_| {
                error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "failed to generate authorization url",
                )
            })?;
        let state = response["State"].as_str().unwrap_or("").trim().to_owned();
        if !valid_state(&state) {
            return Err(error(StatusCode::BAD_GATEWAY, "invalid oauth state"));
        }
        let url = response["URL"].as_str().unwrap_or("").to_owned();
        Ok((
            state,
            url,
            Kind::Plugin {
                adapter,
                metadata: response["Metadata"].clone(),
            },
        ))
    }

    fn register_session(&self, state: String, session: Arc<Session>) -> Result<(), Response<Body>> {
        let mut sessions = self
            .sessions
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if sessions.contains_key(&state) {
            self.oauth.cancel(&state);
            return Err(error(
                StatusCode::BAD_GATEWAY,
                "failed to generate authorization url",
            ));
        }
        sessions.insert(state, session);
        Ok(())
    }

    pub(super) async fn start_oauth(
        &self,
        builtin: Option<&str>,
        request: Request<Body>,
    ) -> Response<Body> {
        let q = query(&request);
        let v8 = request.uri().path() == "/v8/management/oauth/auth-url";
        let method = request.method().clone();
        let uri = request.uri().clone();
        let bytes = match to_bytes(request.into_body(), usize::MAX).await {
            Ok(bytes) => bytes,
            Err(failure) => {
                return error(
                    if crate::runtime::http::body_limit::is_too_large(&failure) {
                        StatusCode::PAYLOAD_TOO_LARGE
                    } else {
                        StatusCode::BAD_REQUEST
                    },
                    "invalid request body",
                );
            }
        };
        let mut body = if bytes.iter().all(u8::is_ascii_whitespace) {
            json!({})
        } else {
            if method != http::Method::POST {
                return error(StatusCode::BAD_REQUEST, "request body requires POST");
            }
            match serde_json::from_slice::<Value>(&bytes) {
                Ok(value) if value.is_object() => value,
                _ => return error(StatusCode::BAD_REQUEST, "invalid request body"),
            }
        };
        if v8 && (q.contains_key("proxy_url") || q.contains_key("proxy-url")) {
            return error(
                StatusCode::BAD_REQUEST,
                "proxy_url must be provided in the request body",
            );
        }
        for key in [
            "provider",
            "proxy_url",
            "proxy-url",
            "name",
            "target_auth_id",
            "auth_id",
            "auth_index",
            "verify_model",
        ] {
            if body
                .get(key)
                .is_some_and(|value| !value.is_null() && !value.is_string())
            {
                return error(StatusCode::BAD_REQUEST, &format!("invalid {key}"));
            }
        }
        let body_domain = if body.get("domain").is_some_and(|value| !value.is_null()) {
            match body["domain"].as_str() {
                Some(value) => value.trim(),
                None => return error(StatusCode::BAD_REQUEST, "invalid domain"),
            }
        } else if body.get("channel").is_some_and(|value| !value.is_null()) {
            match body["channel"].as_str() {
                Some(value) => value.trim(),
                None => return error(StatusCode::BAD_REQUEST, "invalid channel"),
            }
        } else {
            ""
        };
        let body_webui = match body.get("is_webui").filter(|value| !value.is_null()) {
            Some(value) => match bool_value(value) {
                Some(value) => value,
                None => return error(StatusCode::BAD_REQUEST, "invalid is_webui"),
            },
            None => false,
        };
        let webui = q
            .get("is_webui")
            .map(|value| value.trim())
            .filter(|value| !value.is_empty())
            .map(|value| bool_value(&json!(value)) == Some(true))
            .unwrap_or(body_webui);
        let query_provider = q.get("provider").map(|value| value.trim()).unwrap_or("");
        let body_provider = body["provider"].as_str().unwrap_or("").trim();
        if !query_provider.is_empty()
            && !body_provider.is_empty()
            && !query_provider.eq_ignore_ascii_case(body_provider)
        {
            return error(StatusCode::BAD_REQUEST, "conflicting provider parameter");
        }
        let provider = builtin.unwrap_or(if query_provider.is_empty() {
            body_provider
        } else {
            query_provider
        });
        let mut provider = provider.trim().to_ascii_lowercase();
        let domain = q
            .get("domain")
            .into_iter()
            .chain(q.get("channel"))
            .map(|value| value.trim())
            .find(|value| !value.is_empty())
            .unwrap_or(body_domain);
        if !normalize_domain(&mut provider, domain) {
            return error(StatusCode::BAD_REQUEST, "invalid domain");
        }
        let mut name = String::new();
        for key in ["name", "target_auth_id", "auth_id"] {
            if name.is_empty() {
                name = q
                    .get(key)
                    .map(|value| value.trim())
                    .filter(|value| !value.is_empty())
                    .or_else(|| body[key].as_str())
                    .unwrap_or("")
                    .trim()
                    .to_owned();
            }
        }
        let index = q
            .get("auth_index")
            .map(String::as_str)
            .filter(|value| !value.is_empty())
            .or_else(|| body["auth_index"].as_str())
            .unwrap_or("")
            .trim();
        let target = if !name.is_empty() || !index.is_empty() {
            let Some(auth) = self.lookup(&name, index) else {
                return error(StatusCode::NOT_FOUND, "auth file not found");
            };
            let portals = [
                attr(&auth, "oauth_provider"),
                meta(&auth, "oauth_provider"),
                attr(&auth, "portal"),
                meta(&auth, "portal"),
            ]
            .into_iter()
            .map(str::trim)
            .filter(|name| !name.is_empty());
            if provider.is_empty() {
                for portal in portals.clone() {
                    if self
                        .application
                        .management_auth_plugin(portal)
                        .await
                        .is_some()
                    {
                        provider = portal.to_ascii_lowercase();
                        break;
                    }
                }
                if provider.is_empty() {
                    provider = auth.provider.trim().to_ascii_lowercase();
                }
                if !normalize_domain(&mut provider, domain) {
                    return error(
                        StatusCode::BAD_REQUEST,
                        "provider does not match target credential",
                    );
                }
            }
            if !canonical_provider(&provider)
                .eq_ignore_ascii_case(canonical_provider(&auth.provider))
                && !portals
                    .clone()
                    .any(|portal| portal.eq_ignore_ascii_case(&provider))
            {
                let requested = self.application.management_auth_plugin(&provider).await;
                let mut same_plugin = false;
                if let Some(requested) = requested {
                    for candidate in portals.chain([auth.provider.as_ref()]) {
                        if self
                            .application
                            .management_auth_plugin(candidate)
                            .await
                            .is_some_and(|plugin| Arc::ptr_eq(&plugin, &requested))
                        {
                            same_plugin = true;
                            break;
                        }
                    }
                }
                if !same_plugin {
                    return error(
                        StatusCode::BAD_REQUEST,
                        "provider does not match target credential",
                    );
                }
            }
            Some(auth.clone())
        } else {
            None
        };
        if provider.is_empty() {
            return error(StatusCode::BAD_REQUEST, "provider is required");
        }
        let snake = body["proxy_url"].as_str().unwrap_or("").trim();
        let kebab = body["proxy-url"].as_str().unwrap_or("").trim();
        if !snake.is_empty() && !kebab.is_empty() && snake != kebab {
            return error(StatusCode::BAD_REQUEST, "invalid proxy_url");
        }
        let raw_proxy = if snake.is_empty() { kebab } else { snake }.to_owned();
        let proxy = match proxy_setting(&raw_proxy) {
            Ok(proxy) => proxy,
            Err(()) => return error(StatusCode::BAD_REQUEST, "invalid proxy_url"),
        };
        let verify_value = body
            .get("verify")
            .filter(|value| !value.is_null())
            .cloned()
            .or_else(|| q.get("verify").map(|value| json!(value)))
            .unwrap_or(json!(false));
        let verify = match bool_value(&verify_value) {
            Some(true) => Some(
                q.get("verify_model")
                    .cloned()
                    .or_else(|| body["verify_model"].as_str().map(str::to_owned))
                    .unwrap_or_default(),
            ),
            Some(false) => None,
            None => return error(StatusCode::BAD_REQUEST, "invalid verify"),
        };
        let session_cancel = self.application.tasks.cancel.child_token();
        let mut device = None;
        let (state, url, kind, ttl, mut payload) = if matches!(
            provider.as_str(),
            "kimi" | "kimi-ai" | "xai" | "meta" | "copilot"
        ) || provider == "codex"
            && q.get("flow").is_some_and(|flow| flow == "device")
        {
            let grant = match self
                .oauth
                .start_device(&provider, proxy.clone(), &session_cancel)
                .await
            {
                Ok(grant) => grant,
                Err(_) => {
                    return error(
                        StatusCode::BAD_GATEWAY,
                        "failed to start device authorization flow",
                    );
                }
            };
            let ttl = grant.expires_in.min(1800);
            let url = if grant.verification_uri_complete.is_empty() {
                grant.verification_uri.clone()
            } else {
                grant.verification_uri_complete.clone()
            };
            let payload = json!({"status":"ok","state":grant.state,"flow":"device","url":url,"user_code":grant.user_code,"expires_in":ttl});
            let state = grant.state.clone();
            device = Some(grant);
            (state, url, Kind::Device, ttl, payload)
        } else if matches!(
            provider.as_str(),
            "claude" | "codex" | "antigravity" | "devin"
        ) {
            let config = self
                .application
                .config
                .read()
                .unwrap_or_else(|error| error.into_inner())
                .clone();
            let redirect = if provider == "devin" {
                Some(format!(
                    "http://127.0.0.1:{}/callback",
                    config.value["port"].as_u64().unwrap_or(8317)
                ))
            } else {
                None
            };
            let (state, url) = match self
                .oauth
                .begin_provider(&provider, &config.value, redirect)
            {
                Ok(value) => value,
                Err(_) => {
                    return error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "failed to generate authorization url",
                    );
                }
            };
            if webui {
                let callback = match provider.as_str() {
                    "codex" => Some((1455, "/codex/callback")),
                    "claude" => Some((54545, "/anthropic/callback")),
                    "antigravity" => Some((51121, "/antigravity/callback")),
                    _ => None,
                };
                if let Some((port, path)) = callback {
                    let Some(server_port) = config.value["port"]
                        .as_u64()
                        .filter(|port| *port > 0 && *port <= u16::MAX as u64)
                    else {
                        self.oauth.cancel(&state);
                        return error(
                            StatusCode::INTERNAL_SERVER_ERROR,
                            "callback server unavailable",
                        );
                    };
                    let target = format!(
                        "{}://127.0.0.1:{server_port}{path}",
                        if config.value.pointer("/tls/enable") == Some(&json!(true)) {
                            "https"
                        } else {
                            "http"
                        }
                    );
                    if self.forwarders.start(port, &state, target).await.is_err() {
                        self.oauth.cancel(&state);
                        return error(
                            StatusCode::INTERNAL_SERVER_ERROR,
                            "failed to start callback server",
                        );
                    }
                }
            }
            let payload = json!({"status":"ok","url":url,"state":state});
            (state, url, Kind::Browser, 300, payload)
        } else {
            if !provider
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
            {
                return error(StatusCode::NOT_FOUND, "provider_not_found");
            }
            let Some(adapter) = self.application.management_auth_plugin(&provider).await else {
                return error(StatusCode::NOT_FOUND, "provider_not_found");
            };
            let mut metadata = plugin_metadata(uri.query(), v8);
            let object = body.as_object_mut().expect("object");
            for key in [
                "provider",
                "proxy_url",
                "proxy-url",
                "is_webui",
                "name",
                "target_auth_id",
                "auth_id",
                "auth_index",
                "verify",
                "verify_model",
            ] {
                object.remove(key);
            }
            for (key, value) in object {
                metadata.entry(key.clone()).or_insert_with(|| value.clone());
            }
            let (state, url, kind) = match self
                .plugin_login(
                    &provider,
                    adapter,
                    v8,
                    &raw_proxy,
                    metadata,
                    session_cancel.clone(),
                )
                .await
            {
                Ok(login) => login,
                Err(response) => return response,
            };
            let payload = json!({"status":"ok","url":url,"state":state});
            (state, url, kind, 1800, payload)
        };
        let session = Arc::new(Session {
            provider: provider.clone(),
            proxy,
            target,
            verify,
            kind,
            expires: Instant::now() + Duration::from_secs(ttl),
            cancel: session_cancel,
            gate: AsyncMutex::new(()),
            progress: Mutex::new(Progress::Pending),
        });
        if let Some(target) = &session.target {
            payload["target_auth_id"] = json!(target.id);
        }
        if let Err(response) = self.register_session(state.clone(), session.clone()) {
            return response;
        }
        if matches!(session.kind, Kind::Browser) {
            let operations = self.clone();
            let watched = session.clone();
            let state = state.clone();
            self.application.tasks.spawn(async move {
                tokio::select! {
                    _ = watched.cancel.cancelled() => {},
                    _ = tokio::time::sleep_until(watched.expires) => {
                        if matches!(*watched.progress.lock().unwrap_or_else(|error| error.into_inner()), Progress::Pending | Progress::Exchanging) {
                            watched.fail("Timeout waiting for OAuth callback");
                        }
                    }
                }
                operations.forwarders.stop(&state).await;
                operations.oauth.cancel(&state);
                Ok(())
            });
        }
        if let Some(device) = device {
            let operations = self.clone();
            self.application.tasks.spawn(async move{let result=tokio::select!{_=session.cancel.cancelled()=>return Ok(()),_=tokio::time::sleep_until(session.expires)=>{session.fail("Authentication failed");return Ok(());},result=operations.oauth.poll_device(device,session.proxy.clone())=>result};match result{Ok(value)=>operations.finish_login(&state,&session,value).await,Err(_)=>session.fail("Authentication failed")};Ok(())});
        }
        let _ = (url, uri);
        json_response(StatusCode::OK, payload)
    }
    pub(super) async fn start_siwc(&self, request: Request<Body>) -> Response<Body> {
        let body = match json_body(request).await {
            Ok(body) => body,
            Err(response) => return response,
        };
        let name = body["name"].as_str().unwrap_or("").trim();
        if name.is_empty() {
            return error(StatusCode::BAD_REQUEST, "name is required");
        }
        let _mutation = self.mutation.lock().await;
        let Some(target) = self.lookup(name, "") else {
            return error(StatusCode::NOT_FOUND, "auth file not found");
        };
        if !siwc_eligible(&target) {
            return error(
                StatusCode::BAD_REQUEST,
                "SIWC binding requires a file-backed Codex OAuth credential",
            );
        }
        let path = self
            .credentials()
            .directory()
            .join(target.file_name.as_ref());
        let info = match std::fs::symlink_metadata(&path) {
            Ok(info) if info.is_file() && !info.file_type().is_symlink() => info,
            _ => {
                return error(
                    StatusCode::BAD_REQUEST,
                    "SIWC binding target is unavailable or invalid",
                );
            }
        };
        let _ = info;
        let root = match self.credentials().directory().canonicalize() {
            Ok(path) => path,
            Err(_) => {
                return error(
                    StatusCode::BAD_REQUEST,
                    "SIWC binding target is unavailable or invalid",
                );
            }
        };
        if !path.canonicalize().is_ok_and(|path| path.starts_with(root)) {
            return error(
                StatusCode::BAD_REQUEST,
                "SIWC binding target is unavailable or invalid",
            );
        }
        let sessions = self
            .sessions
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .values()
            .cloned()
            .collect::<Vec<_>>();
        if sessions.iter().any(|session| {
            matches!(session.kind, Kind::Siwc { .. })
                && session
                    .target
                    .as_ref()
                    .is_some_and(|auth| auth.id == target.id)
                && session.pending()
        }) {
            return error(
                StatusCode::CONFLICT,
                "a SIWC binding is already pending for this credential",
            );
        }
        let device = target
            .metadata
            .get("siwc")
            .and_then(|section| section["device_id"].as_str())
            .and_then(|value| uuid::Uuid::parse_str(value).ok())
            .unwrap_or_else(uuid::Uuid::new_v4)
            .to_string();
        let redirect = "http://127.0.0.1:1455/auth/callback".to_owned();
        let (state, url) = match self.oauth.begin_siwc(&device, None, Some(redirect.clone())) {
            Ok(value) => value,
            Err(_) => {
                return error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "failed to initialize SIWC authorization",
                );
            }
        };
        let raw_proxy = target.proxy_url.to_string();
        let proxy = match proxy_setting(&raw_proxy) {
            Ok(proxy) => proxy,
            Err(()) => {
                return error(
                    StatusCode::BAD_REQUEST,
                    "SIWC binding target has invalid proxy_url",
                );
            }
        };
        let session = Arc::new(Session {
            provider: "codex".into(),
            proxy,
            target: Some(target),
            verify: None,
            kind: Kind::Siwc { redirect },
            expires: Instant::now() + Duration::from_secs(300),
            cancel: self.application.tasks.cancel.child_token(),
            gate: AsyncMutex::new(()),
            progress: Mutex::new(Progress::Pending),
        });
        self.sessions
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .insert(state.clone(), session);
        json_response(
            StatusCode::OK,
            json!({"status":"ok","url":url,"state":state,"flow":"siwc_bind","expires_in":300}),
        )
    }
    pub(super) fn siwc_status(&self, request: &Request<Body>) -> Response<Body> {
        let q = query(request);
        let name = q
            .get("name")
            .or_else(|| q.get("id"))
            .map(|value| value.trim())
            .unwrap_or("");
        let index = q
            .get("auth_index")
            .or_else(|| q.get("authIndex"))
            .map(|value| value.trim())
            .unwrap_or("");
        if name.is_empty() && index.is_empty() {
            return error(StatusCode::BAD_REQUEST, "name or auth_index is required");
        }
        let Some(auth) = self.lookup(name, index) else {
            return error(StatusCode::NOT_FOUND, "auth file not found");
        };
        if auth.provider.as_ref() != "codex" {
            return error(
                StatusCode::BAD_REQUEST,
                "SIWC status requires a Codex credential",
            );
        }
        json_response(StatusCode::OK, json!({"status":siwc_status(&auth)}))
    }
    pub(super) async fn auth_status(&self, request: Request<Body>) -> Response<Body> {
        let state = query(&request).get("state").cloned().unwrap_or_default();
        let state = state.trim();
        if state.is_empty() {
            return json_response(StatusCode::OK, json!({"status":"ok"}));
        }
        if !valid_state(state) {
            return callback_error(StatusCode::BAD_REQUEST, "invalid state");
        }
        let Some(session) = self.session(state) else {
            return callback_error(StatusCode::OK, "unknown or expired state");
        };
        let poll = matches!(session.kind, Kind::Plugin { .. })
            && session.gate.try_lock().is_ok_and(|_gate| {
                let mut progress = session
                    .progress
                    .lock()
                    .unwrap_or_else(|error| error.into_inner());
                if !matches!(*progress, Progress::Pending)
                    || session.cancel.is_cancelled()
                    || Instant::now() >= session.expires
                {
                    return false;
                }
                *progress = Progress::Exchanging;
                true
            });
        if poll {
            self.poll_plugin(state, PluginPoll(session.clone())).await;
        }
        json_response(StatusCode::OK, session.public_status(&self.application))
    }

    async fn poll_plugin(&self, state: &str, claim: PluginPoll) {
        let session = &claim.0;
        let Kind::Plugin { adapter, metadata } = &session.kind else {
            unreachable!()
        };
        let mut host = self.application.management_host_summary();
        if let ProxyConfig::Explicit(proxy) = &session.proxy {
            host["ProxyURL"] = json!(proxy);
        }
        let response = tokio::select! {
            _ = session.cancel.cancelled() => return,
            _ = tokio::time::sleep_until(session.expires) => return,
            response = adapter.invoke(
                session.cancel.clone(),
                "auth.login.poll",
                json!({"Provider":session.provider,"State":state,"Host":host,"Metadata":metadata}),
            ) => response,
        };
        let gate = session.gate.lock().await;
        if !session.pending() {
            return;
        }
        let response = match response {
            Ok(response) if response["Status"] == "success" => response,
            Ok(response) if response["Status"] == "error" => {
                fail_plugin_poll(session, response["Message"].as_str().unwrap_or(""));
                return;
            }
            Err(crate::plugin::PluginError::Closed) => return,
            Err(error) => {
                fail_plugin_poll(session, &error.to_string());
                return;
            }
            _ => return,
        };
        let records = response["Auths"]
            .as_array()
            .filter(|records| !records.is_empty())
            .map_or_else(|| std::slice::from_ref(&response["Auth"]), Vec::as_slice);
        let targeted = session.target.is_some();
        let multi_portal = self
            .application
            .management_plugin_has_multiple_auth_portals(adapter);
        let decoded = records
            .iter()
            .map(|record| {
                if !record.as_object().is_some_and(|record| !record.is_empty()) {
                    return Err(RuntimeError::Invalid("missing login credential".into()));
                }
                let mut auth =
                    crate::runtime::assembly::auth_management::decode_management_plugin_auth(
                        record,
                        &session.provider,
                    )?;
                if multi_portal || auth.provider.as_ref() != session.provider {
                    auth.metadata
                        .entry("oauth_provider".into())
                        .or_insert_with(|| json!(session.provider));
                }
                if let ProxyConfig::Explicit(proxy) = &session.proxy {
                    auth.proxy_url = proxy.clone();
                }
                Ok(auth)
            })
            .collect::<crate::runtime::Result<Vec<_>>>();
        let Ok(mut auths) = decoded else {
            session.fail("Authentication failed");
            return;
        };
        if targeted && auths.len() != 1 {
            session.fail(ACCOUNT_MISMATCH);
            return;
        }
        let adapter = adapter.clone();
        drop(gate);
        // A disconnected status request cannot abandon a save in progress.
        let (done, completion) = tokio::sync::oneshot::channel();
        let operations = self.clone();
        let state = state.to_owned();
        self.application.tasks.spawn(async move {
            if targeted {
                operations
                    .finish_plugin_recovery(&claim.0, &adapter, auths.pop().unwrap())
                    .await;
            } else {
                let credentials = auths
                    .into_iter()
                    .map(|mut auth| {
                        let name = (!auth.file_name.is_empty()).then(|| auth.file_name.to_string());
                        apply_plugin_fields(&mut auth);
                        if !auth.label.is_empty() {
                            auth.metadata.insert("label".into(), json!(auth.label));
                        }
                        auth.metadata
                            .insert("disabled".into(), json!(auth.disabled));
                        (Value::Object(auth.metadata.into_iter().collect()), name)
                    })
                    .collect();
                operations
                    .finish_logins(&state, &claim.0, credentials)
                    .await;
            }
            drop(claim);
            let _ = done.send(());
            Ok(())
        });
        let _ = completion.await;
    }
    pub(super) async fn cancel_session(&self, request: Request<Body>) -> Response<Body> {
        let state = query(&request).get("state").cloned().unwrap_or_default();
        let state = state.trim();
        if state.is_empty() {
            return callback_error(StatusCode::BAD_REQUEST, "missing state");
        }
        if !valid_state(state) {
            return callback_error(StatusCode::BAD_REQUEST, "invalid state");
        }
        let Some(session) = self.session(state) else {
            return json_response(StatusCode::OK, json!({"status":"ok","cancelled":false}));
        };
        let _gate = session.gate.lock().await;
        let cancelled = session.pending();
        if cancelled {
            session.cancel.cancel();
            self.oauth.cancel(state);
            self.forwarders.stop(state).await;
            self.sessions
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .remove(state);
        }
        json_response(StatusCode::OK, json!({"status":"ok","cancelled":cancelled}))
    }
    pub(super) async fn oauth_callback(&self, request: Request<Body>, v8: bool) -> Response<Body> {
        let method = request.method().clone();
        let pairs = url::form_urlencoded::parse(request.uri().query().unwrap_or("").as_bytes())
            .into_owned()
            .collect::<Vec<_>>();
        let mut parameters = BTreeMap::new();
        for (key, value) in pairs {
            if v8 {
                if parameters.insert(key, value).is_some() {
                    return callback_error(
                        StatusCode::BAD_REQUEST,
                        "conflicting callback parameters",
                    );
                }
            } else {
                parameters.entry(key).or_insert(value);
            }
        }
        if method == http::Method::POST {
            let body = match json_body(request).await {
                Ok(body) => body,
                Err(_) => return callback_error(StatusCode::BAD_REQUEST, "invalid body"),
            };
            for (key, value) in body.as_object().expect("object") {
                if value.is_null() {
                    continue;
                }
                let Some(value) = value.as_str() else {
                    return callback_error(StatusCode::BAD_REQUEST, "invalid body");
                };
                if v8
                    && parameters
                        .get(key)
                        .is_some_and(|previous| previous != value.trim())
                {
                    return callback_error(
                        StatusCode::BAD_REQUEST,
                        "conflicting callback parameters",
                    );
                }
                parameters.insert(key.clone(), value.trim().into());
            }
        }
        let redirect = if let Some(raw) = parameters
            .get("redirect_url")
            .filter(|raw| !raw.trim().is_empty())
        {
            match url::Url::parse(raw) {
                Ok(url) => Some(url),
                Err(_) => return callback_error(StatusCode::BAD_REQUEST, "invalid redirect_url"),
            }
        } else {
            None
        };
        if let Some(url) = &redirect {
            for (key, value) in url.query_pairs() {
                if key == "redirect_url" {
                    continue;
                }
                if parameters
                    .get(key.as_ref())
                    .is_none_or(|value| value.trim().is_empty())
                {
                    parameters.insert(key.into_owned(), value.into_owned());
                } else if v8 && parameters.get(key.as_ref()) != Some(&value.to_string()) {
                    return callback_error(
                        StatusCode::BAD_REQUEST,
                        "conflicting callback parameters",
                    );
                }
            }
        }
        let state = parameters
            .get("state")
            .map(|state| state.trim())
            .unwrap_or("")
            .to_owned();
        if state.is_empty() {
            return callback_error(StatusCode::BAD_REQUEST, "state is required");
        }
        if !valid_state(&state) {
            return callback_error(StatusCode::BAD_REQUEST, "invalid state");
        }
        let Some(session) = self.session(&state) else {
            return callback_error(StatusCode::NOT_FOUND, "unknown or expired state");
        };
        let _gate = session.gate.lock().await;
        if !session.pending()
            || (!matches!(session.kind, Kind::Plugin { .. })
                && !matches!(
                    *session
                        .progress
                        .lock()
                        .unwrap_or_else(|error| error.into_inner()),
                    Progress::Pending
                ))
        {
            return callback_error(StatusCode::CONFLICT, "oauth flow is already completed");
        }
        if let Some(provider) = parameters
            .get("provider")
            .filter(|provider| !provider.is_empty())
        {
            let matches = if matches!(session.kind, Kind::Plugin { .. }) {
                provider.trim().eq_ignore_ascii_case(&session.provider)
            } else {
                canonical_provider(provider) == canonical_provider(&session.provider)
            };
            if !matches {
                return callback_error(StatusCode::BAD_REQUEST, "provider does not match state");
            }
        }
        if let Kind::Siwc { redirect: expected } = &session.kind {
            if !v8 {
                let mut response = callback_error(
                    StatusCode::CONFLICT,
                    "SIWC callbacks require /v8/management/oauth/callback",
                );
                response.extensions_mut().insert(SiwcCallbackRequiresV8);
                return response;
            }
            if let Some(url) = &redirect {
                let expected = url::Url::parse(expected).expect("static URL");
                if url.scheme() != expected.scheme()
                    || url.host_str() != expected.host_str()
                    || url.port_or_known_default() != expected.port_or_known_default()
                    || url.path() != expected.path()
                    || !url.username().is_empty()
                    || url.password().is_some()
                    || url.fragment().is_some()
                {
                    return callback_error(StatusCode::BAD_REQUEST, "unexpected SIWC callback URL");
                }
                let mut seen = std::collections::BTreeSet::new();
                for (key, _) in url.query_pairs() {
                    if !seen.insert(key.into_owned()) {
                        return callback_error(
                            StatusCode::BAD_REQUEST,
                            "conflicting callback parameters",
                        );
                    }
                }
            }
            if parameters.get("error").is_none_or(|error| error.is_empty())
                && (parameters.get("code").is_none_or(|code| code.is_empty())
                    || parameters
                        .get("client_id")
                        .is_none_or(|client| client.is_empty()))
            {
                return callback_error(
                    StatusCode::BAD_REQUEST,
                    "SIWC callback requires code and client_id",
                );
            }
        }
        let rejection = parameters
            .get("error")
            .or_else(|| parameters.get("error_description"))
            .filter(|value| !value.is_empty())
            .cloned();
        if parameters.get("code").is_none_or(|code| code.is_empty()) && rejection.is_none() {
            return callback_error(StatusCode::BAD_REQUEST, "code or error is required");
        }
        if let Kind::Plugin { .. } = session.kind {
            let provider = &session.provider;
            let path = self
                .credentials()
                .directory()
                .join(format!(".oauth-{provider}-{state}.oauth"));
            let payload = json!({"code":parameters.get("code").cloned().unwrap_or_default(),"state":state,"error":rejection.unwrap_or_default()});
            if crate::runtime::atomic_write(
                &path,
                &serde_json::to_vec(&payload).expect("JSON value"),
            )
            .is_err()
            {
                return callback_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "failed to persist oauth callback",
                );
            }
            return json_response(StatusCode::OK, json!({"status":"ok"}));
        }
        if rejection.is_some() {
            session.fail(if matches!(session.kind, Kind::Siwc { .. }) {
                "SIWC authorization was denied or failed"
            } else {
                "OAuth authorization rejected"
            });
            self.oauth.cancel(&state);
            self.forwarders.stop(&state).await;
            return json_response(StatusCode::OK, json!({"status":"ok"}));
        }
        *session
            .progress
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = Progress::Exchanging;
        let operations = self.clone();
        let flow = session.clone();
        let state_clone = state.clone();
        self.application.tasks.spawn(async move{let result=tokio::select!{_=flow.cancel.cancelled()=>return Ok(()),_=tokio::time::sleep_until(flow.expires)=>{flow.fail("Authentication failed");return Ok(());},result=operations.oauth.callback_parameters(&state_clone,&parameters,flow.proxy.clone())=>result};match result{Ok(value)=>operations.finish_login(&state_clone,&flow,value).await,Err(_)=>flow.fail("Failed to exchange authorization code for tokens")};Ok(())});
        json_response(StatusCode::OK, json!({"status":"ok"}))
    }
    async fn finish_plugin_recovery(
        &self,
        session: &Session,
        adapter: &Arc<PluginAdapter>,
        mut auth: CredentialSnapshot,
    ) {
        let _mutation = self.mutation.lock().await;
        let _gate = session.gate.lock().await;
        if !session.pending() {
            return;
        }
        *session
            .progress
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = Progress::Committing;
        let result = async {
            let target = session.target.as_ref().expect("targeted plugin login");
            let current = self
                .application
                .scheduler
                .credential(&target.id)
                .filter(|current| current.registration_epoch == target.registration_epoch)
                .ok_or(RuntimeError::StaleCredential)?;
            if !self
                .application
                .management_auth_plugin(&session.provider)
                .await
                .is_some_and(|owner| Arc::ptr_eq(&owner, adapter))
            {
                return Err(RuntimeError::StaleCredential);
            }
            let mut previous = Value::Null;
            let mut grant = None;
            let previous_source = current.attributes.get("source_sha256").cloned();
            auth.metadata.insert("oauth_provider".into(), json!(session.provider));
            apply_plugin_fields(&mut auth);
            let stored = self.credentials().mutate_authoritative(current, |disk| {
                if !matches_plugin_target(target, disk, &session.provider, &auth) {
                    return Err(RuntimeError::Invalid(ACCOUNT_MISMATCH.into()));
                }
                let options = disk.as_object().ok_or_else(|| RuntimeError::Invalid("invalid target credential".into()))?;
                for (key, value) in options {
                    if !matches!(key.trim().to_ascii_lowercase().as_str(),
                        "access_token" | "refresh_token" | "id_token" | "session_id" |
                        "expired" | "last_refresh" | "expires_in" | "timestamp" | "token_type" |
                        "user_code" | "verification_uri" | "verification_uri_complete" | "portal"
                    ) && !auth.metadata.contains_key(key) {
                        auth.metadata.insert(key.clone(), value.clone());
                    }
                }
                grant = oauth_grant(&auth);
                previous = std::mem::replace(disk, Value::Object(auth.metadata.into_iter().collect()));
                Ok(())
            }).await?;
            if let Err(error) = self.application.reload().await {
                let source = stored.attributes.get("source_sha256");
                let published = source != previous_source.as_ref()
                    && self.application.scheduler.credential(&target.id)
                        .is_some_and(|runtime| runtime.attributes.get("source_sha256") == source);
                // Restore the previous credential only if a newer write hasn't replaced this save.
                let restored = self.credentials().mutate_authoritative(stored, |disk| {
                    *disk = previous;
                    Ok(())
                }).await;
                if restored.is_err() || (published && self.application.reload().await.is_err()) {
                    tracing::warn!("failed to roll back targeted plugin OAuth save");
                }
                return Err(error);
            }

            let mut recovery = PluginRecovery { grant, adopted: None, adoption_error: "", verification_error: None };
            match self.application.scheduler.credential(&target.id) {
                Some(runtime) if oauth_grant(&runtime) == grant => {
                    recovery.adopted = Some((runtime.registration_epoch, runtime.credential_version));
                    if let Some(model) = &session.verify {
                        match self
                            .application
                            .coordinator
                            .management_verify(&target.id, model, session.cancel.clone())
                            .await
                        {
                            Ok(verified) if verified.registration_epoch == runtime.registration_epoch => {
                                recovery.grant = oauth_grant(&verified);
                                recovery.adopted = Some((verified.registration_epoch, verified.credential_version));
                            }
                            Ok(_) => {}
                            Err(error) => {
                                recovery.verification_error = Some(sanitize_renewal_message(error.message.trim()));
                            }
                        }
                    }
                }
                Some(_) => {
                    recovery.adoption_error = "Credential saved to storage, but runtime did not adopt the new credential version";
                }
                None => {
                    recovery.adoption_error = "Credential saved to storage, but was not registered in active runtime";
                }
            }
            Ok((target.id.to_string(), recovery))
        }.await;
        match result {
            Ok((auth_id, recovery)) => {
                *session
                    .progress
                    .lock()
                    .unwrap_or_else(|error| error.into_inner()) = Progress::Completed {
                    auth_id,
                    at: Instant::now(),
                    recovery: Some(Box::new(recovery)),
                };
                session.cancel.cancel();
            }
            Err(RuntimeError::Invalid(message)) if message == ACCOUNT_MISMATCH => {
                session.fail(ACCOUNT_MISMATCH)
            }
            Err(_) => session.fail("Failed to save authentication tokens"),
        }
    }

    async fn finish_login(&self, state: &str, session: &Session, credential: Value) {
        self.finish_logins(state, session, vec![(credential, None)])
            .await;
    }
    async fn finish_logins(
        &self,
        state: &str,
        session: &Session,
        credentials: Vec<(Value, Option<String>)>,
    ) {
        let _mutation = self.mutation.lock().await;
        let _gate = session.gate.lock().await;
        if !session.pending() {
            return;
        }
        *session
            .progress
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = Progress::Committing;
        let result = async {
            if credentials.is_empty() || session.target.is_some() && credentials.len() != 1 {
                return Err(RuntimeError::Invalid(
                    "invalid login credential count".into(),
                ));
            }
            if let Kind::Plugin { adapter, .. } = &session.kind {
                let current = self
                    .application
                    .management_auth_plugin(&session.provider)
                    .await;
                if !adapter.is_active()
                    || !current
                        .as_ref()
                        .is_some_and(|current| Arc::ptr_eq(current, adapter))
                {
                    return Err(RuntimeError::StaleCredential);
                }
            }
            for (credential, file_name) in &credentials {
                if !credential.is_object()
                    || file_name.as_ref().is_some_and(|name| !safe_name(name))
                {
                    return Err(RuntimeError::Invalid("invalid login credential".into()));
                }
            }
            let mut auth_ids = Vec::with_capacity(credentials.len());
            for (credential, file_name) in credentials {
                if let Some(target) = &session.target {
                    let current = self
                        .application
                        .scheduler
                        .credential(&target.id)
                        .ok_or(RuntimeError::StaleCredential)?;
                    if current.registration_epoch != target.registration_epoch {
                        return Err(RuntimeError::StaleCredential);
                    }
                    if matches!(session.kind, Kind::Siwc { .. }) {
                        if !std::fs::symlink_metadata(
                            self.credentials()
                                .directory()
                                .join(target.file_name.as_ref()),
                        )
                        .is_ok_and(|info| info.is_file() && !info.file_type().is_symlink())
                        {
                            return Err(RuntimeError::StaleCredential);
                        }
                        if meta(&current, "account_id") != meta(target, "account_id") {
                            return Err(RuntimeError::StaleCredential);
                        }
                        let account = meta(target, "account_id").to_owned();
                        self.credentials()
                            .mutate_authoritative(current, |disk| {
                                if disk["account_id"].as_str().unwrap_or("") != account {
                                    return Err(RuntimeError::StaleCredential);
                                }
                                disk["use_siwc"] = json!(true);
                                disk["siwc"] = credential;
                                Ok(())
                            })
                            .await?;
                    } else {
                        for key in ["email", "account_id", "organization_uuid"] {
                            let expected = meta(target, key).trim();
                            if !expected.is_empty()
                                && !credential[key].as_str().is_some_and(|value| {
                                    value.trim().eq_ignore_ascii_case(expected)
                                })
                            {
                                return Err(RuntimeError::Invalid(
                                    "Authenticated account does not match target credential".into(),
                                ));
                            }
                        }
                        credential
                            .as_object()
                            .ok_or_else(|| RuntimeError::Invalid("invalid credential".into()))?;
                        self.credentials()
                            .mutate_authoritative(current, |disk| {
                                let updates = credential.as_object().ok_or_else(|| {
                                    RuntimeError::Invalid("invalid credential".into())
                                })?;
                                for (key, value) in updates {
                                    disk[key] = value.clone();
                                }
                                Ok(())
                            })
                            .await?;
                    }
                    auth_ids.push(target.id.to_string());
                } else {
                    let auth = if let Some(name) = file_name {
                        if !safe_name(&name) {
                            return Err(RuntimeError::Invalid(
                                "invalid credential file name".into(),
                            ));
                        }
                        self.credentials()
                            .save_bytes_authoritative(&name, &serde_json::to_vec(&credential)?)
                            .await?;
                        self.credentials()
                            .snapshot()
                            .iter()
                            .find(|auth| auth.file_name.as_ref() == name)
                            .cloned()
                            .ok_or(RuntimeError::StaleCredential)?
                    } else {
                        self.credentials().save_login(credential, None).await?
                    };
                    auth_ids.push(auth.id.to_string());
                }
            }
            self.application.reload().await?;
            for id in &mut auth_ids {
                if let Some(auth) = self.lookup(id, "") {
                    *id = auth.id.to_string();
                }
            }
            Ok(auth_ids)
        }
        .await;
        match result {
            Ok(auth_ids) => {
                if let Some(model) = &session.verify {
                    for auth_id in &auth_ids {
                        if self
                            .application
                            .coordinator
                            .management_verify(&auth_id, model, session.cancel.clone())
                            .await
                            .is_err()
                        {
                            session.fail("Authentication saved but inference verification failed");
                            return;
                        }
                    }
                }
                *session
                    .progress
                    .lock()
                    .unwrap_or_else(|error| error.into_inner()) = Progress::Completed {
                    auth_id: auth_ids.join(","),
                    at: Instant::now(),
                    recovery: None,
                };
                self.oauth.cancel(state);
                session.cancel.cancel();
            }
            Err(RuntimeError::StaleCredential) => {
                session.fail("Failed to save authentication tokens; the target may have changed")
            }
            Err(RuntimeError::Invalid(message))
                if message == "Authenticated account does not match target credential" =>
            {
                session.fail(&message)
            }
            Err(_) => session.fail("Failed to save authentication tokens"),
        }
    }
}
const ACCOUNT_MISMATCH: &str = "Authenticated account does not match target credential";
const ACCOUNT_IDS: &[&str] = &["account_id", "account_uuid", "sub", "user_id", "user_name"];

fn identity<'a>(auth: &'a CredentialSnapshot, disk: &'a Value, keys: &[&str]) -> &'a str {
    keys.iter()
        .map(|key| {
            auth.metadata
                .get(*key)
                .or_else(|| disk.get(*key))
                .and_then(Value::as_str)
                .unwrap_or("")
        })
        .chain(keys.iter().map(|key| attr(auth, key)))
        .map(str::trim)
        .find(|value| !value.is_empty())
        .unwrap_or("")
}

fn matches_plugin_target(
    target: &CredentialSnapshot,
    disk: &Value,
    portal: &str,
    auth: &CredentialSnapshot,
) -> bool {
    let email = identity(target, disk, &["email", "account_email"]);
    let account = identity(target, disk, ACCOUNT_IDS);
    let org = identity(target, disk, &["organization_uuid"]);
    let got_email = identity(auth, &Value::Null, &["email", "account_email"]);
    let got_account = identity(auth, &Value::Null, ACCOUNT_IDS);
    if !org.is_empty()
        && !identity(auth, &Value::Null, &["organization_uuid"]).eq_ignore_ascii_case(org)
    {
        return false;
    }
    if email.is_empty() && account.is_empty() {
        if got_email.is_empty() && got_account.is_empty() {
            return matches!(portal, "kimi" | "kimi-ai");
        }
        let candidate = if auth.file_name.is_empty() {
            auth.id.trim()
        } else {
            auth.file_name.as_ref()
        };
        return candidate == target.file_name.as_ref() || candidate == target.id.as_ref();
    }
    (email.is_empty() || email.eq_ignore_ascii_case(got_email))
        && (account.is_empty() || account.eq_ignore_ascii_case(got_account))
}

fn apply_plugin_fields(auth: &mut CredentialSnapshot) {
    if !auth.prefix.is_empty() {
        auth.metadata.insert("prefix".into(), json!(auth.prefix));
    }
    if !auth.label.is_empty() && auth.label != auth.provider {
        auth.metadata.insert("label".into(), json!(auth.label));
    }
    if !auth.proxy_url.is_empty() {
        auth.metadata
            .insert("proxy_url".into(), json!(auth.proxy_url));
    }
    if auth.disabled {
        auth.metadata.insert("disabled".into(), json!(true));
    }
}

fn oauth_grant(auth: &CredentialSnapshot) -> Option<[u8; 32]> {
    let access = [
        meta(auth, "access_token"),
        meta(auth, "api_key"),
        meta(auth, "session_token"),
        attr(auth, "api_key"),
        attr(auth, "session_token"),
    ]
    .into_iter()
    .map(str::trim)
    .find(|value| !value.is_empty())
    .unwrap_or("");
    let refresh = meta(auth, "refresh_token").trim();
    if access.is_empty() && refresh.is_empty() {
        return None;
    }
    let email = identity(auth, &Value::Null, &["email", "account_email"]).to_lowercase();
    let account = identity(auth, &Value::Null, &["account_id"]).to_lowercase();
    let mut hash = Sha256::new();
    hash.update(access);
    for part in [refresh, &email, &account] {
        hash.update([0]);
        hash.update(part);
    }
    Some(hash.finalize().into())
}

fn fail_plugin_poll(session: &Session, message: &str) {
    let message = message.trim();
    if message.is_empty() {
        session.fail("Authentication failed");
        return;
    }
    if let ProxyConfig::Explicit(proxy) = &session.proxy
        && let Ok(mut url) = url::Url::parse(proxy)
        && (!url.username().is_empty() || url.password().is_some())
    {
        let username = url.username().to_owned();
        let password = url.password().map(str::to_owned);
        let _ = url.set_username("redacted");
        let _ = url.set_password(None);
        let mut redacted = message.replace(proxy.as_ref(), url.as_str().trim_end_matches('/'));
        let user_info = match &password {
            Some(password) => format!("{username}:{password}"),
            None => username,
        };
        if !user_info.is_empty() {
            redacted = redacted.replace(&user_info, "redacted");
        }
        if let Some(password) = password.filter(|password| !password.is_empty()) {
            redacted = redacted.replace(&password, "redacted");
            if password.contains('%') {
                let decoded = super::super::plugin_operations::percent_decode(&password);
                redacted = redacted.replace(&decoded, "redacted");
            }
        }
        session.fail(&redacted);
    } else {
        session.fail(message);
    }
}

fn valid_state(state: &str) -> bool {
    !state.is_empty()
        && state.len() <= 128
        && !state.contains("..")
        && state
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
}
fn canonical_provider(provider: &str) -> &str {
    let trimmed = provider.trim();
    for (alias, canonical) in [
        ("anthropic", "claude"),
        ("claude", "claude"),
        ("openai", "codex"),
        ("codex", "codex"),
        ("anti-gravity", "antigravity"),
        ("antigravity", "antigravity"),
        ("x-ai", "xai"),
        ("x.ai", "xai"),
        ("grok", "xai"),
        ("xai", "xai"),
        ("cognition", "devin"),
        ("devin", "devin"),
        ("muse", "meta"),
        ("meta", "meta"),
        ("kimi", "kimi"),
        ("kimi-ai", "kimi-ai"),
        ("copilot", "copilot"),
    ] {
        if trimmed.eq_ignore_ascii_case(alias) {
            return canonical;
        }
    }
    trimmed
}
fn normalize_domain(provider: &mut String, domain: &str) -> bool {
    if domain.is_empty() || !matches!(provider.as_str(), "kimi" | "kimi-ai") {
        return true;
    }
    let domain = domain.trim().to_ascii_lowercase();
    if matches!(domain.as_str(), "kimi.ai" | "ai" | "kimi-ai") || domain.ends_with(".kimi.ai") {
        *provider = "kimi-ai".into();
        true
    } else {
        provider.as_str() == "kimi"
            && (matches!(domain.as_str(), "kimi.com" | "com" | "kimi")
                || domain.ends_with(".kimi.com"))
    }
}
fn bool_value(value: &Value) -> Option<bool> {
    value.as_bool().or_else(|| {
        value
            .as_str()
            .and_then(|value| match value.trim().to_ascii_lowercase().as_str() {
                "1" | "true" | "yes" | "on" => Some(true),
                "0" | "false" | "no" | "off" | "" => Some(false),
                _ => None,
            })
    })
}
fn proxy_setting(raw: &str) -> Result<ProxyConfig, ()> {
    if raw.is_empty() {
        return Ok(ProxyConfig::Inherit);
    }
    let url = url::Url::parse(raw).map_err(|_| ())?;
    if !matches!(url.scheme(), "http" | "https" | "socks5" | "socks5h")
        || url.host_str().is_none()
        || url.query().is_some()
        || url.fragment().is_some()
        || (!url.path().is_empty() && url.path() != "/")
        || matches!(url.scheme(), "socks5" | "socks5h") && url.port().is_none()
        || url.as_str().trim_end_matches('/').ends_with(':')
    {
        return Err(());
    }
    Ok(ProxyConfig::Explicit(Arc::from(raw)))
}
fn callback_error(status: StatusCode, message: &str) -> Response<Body> {
    json_response(status, json!({"status":"error","error":message}))
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::Engine;
    async fn application(directory: &Path) -> Arc<Application> {
        let auth = directory.join("auth");
        let path = directory.join("config.yaml");
        let bytes = format!("port: 8317\nauth-dir: {}\n", auth.display());
        std::fs::write(&path, &bytes).unwrap();
        Application::open(
            crate::config::Config::parse_yaml(bytes.as_bytes()).unwrap(),
            crate::runtime::backends::BackendConfig::Local {
                auth_dir: auth,
                config_path: path,
            },
            crate::runtime::assembly::ApplicationOptions {
                watch_interval: Duration::from_secs(3600),
                log_directory: Some(directory.join("logs")),
                ..Default::default()
            },
        )
        .await
        .unwrap()
    }
    #[tokio::test(start_paused = true)]
    async fn webui_forwarder_expires_without_a_status_poll() {
        let directory = tempfile::tempdir().unwrap();
        let app = application(directory.path()).await;
        let operations = AuthOperations::new(app.clone());
        let response = operations
            .start_oauth(
                None,
                Request::builder()
                    .method("POST")
                    .uri("/v8/management/oauth/auth-url")
                    .body(Body::from(r#"{"provider":"codex","is_webui":true}"#))
                    .unwrap(),
            )
            .await;
        assert_eq!(response.status(), StatusCode::OK);
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(301)).await;
        let mut released = None;
        for _ in 0..100 {
            tokio::task::yield_now().await;
            if let Ok(listener) = tokio::net::TcpListener::bind("127.0.0.1:1455").await {
                released = Some(listener);
                break;
            }
        }
        assert!(
            released.is_some(),
            "expired session retained the callback port"
        );
        app.shutdown().await.unwrap();
    }
    #[tokio::test]
    async fn loopback_exchange_commits_selected_store_and_public_status_is_token_free() {
        let directory = tempfile::tempdir().unwrap();
        let app = application(directory.path()).await;
        let operations = AuthOperations::new(app.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let claims=base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(serde_json::to_vec(&json!({"email":"login@example.invalid","https://api.openai.com/auth":{"chatgpt_account_id":"account","chatgpt_plan_type":"plus"}})).unwrap());
        let token = json!({"access_token":"private-access","refresh_token":"private-refresh","id_token":format!("e30.{claims}.signature"),"expires_in":3600});
        let router = axum::Router::new().route(
            "/token",
            axum::routing::post(move |body: axum::body::Bytes| {
                let token = token.clone();
                async move {
                    let form = url::form_urlencoded::parse(&body)
                        .into_owned()
                        .collect::<BTreeMap<_, _>>();
                    assert_eq!(form["code"], "fixture-code");
                    assert_eq!(form["grant_type"], "authorization_code");
                    assert!(!form["code_verifier"].is_empty());
                    axum::Json(token)
                }
            }),
        );
        let stop = CancellationToken::new();
        let server_stop = stop.clone();
        let server = tokio::spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(server_stop.cancelled_owned())
                .await
                .unwrap()
        });
        let (state, _) = operations
            .oauth
            .begin(
                crate::runtime::oauth::OAuthSpec {
                    provider: "codex".into(),
                    authorization_url: format!("{endpoint}/authorize"),
                    token_url: format!("{endpoint}/token"),
                    client_id: "fixture-client".into(),
                    client_secret: None,
                    scopes: vec!["openid".into()],
                    extra_authorize: vec![],
                    extra_token: vec![],
                    profile: crate::transport::TransportProfile::Standard,
                },
                "http://localhost/callback".into(),
            )
            .unwrap();
        let session = Arc::new(Session {
            provider: "codex".into(),
            proxy: ProxyConfig::Direct,
            target: None,
            verify: None,
            kind: Kind::Browser,
            expires: Instant::now() + Duration::from_secs(300),
            cancel: app.tasks.cancel.child_token(),
            gate: AsyncMutex::new(()),
            progress: Mutex::new(Progress::Pending),
        });
        operations
            .sessions
            .lock()
            .unwrap()
            .insert(state.clone(), session.clone());
        let response = operations
            .public_callback(
                Request::builder()
                    .uri(format!(
                        "/codex/callback?state=%20{state}%09&code=%20fixture-code%20&code=duplicate&provider=antigravity&error=%20&error_description=access_denied&redirect_url=https%3A%2F%2Fexample.invalid%2Fcallback%3Ferror%3Dredirect-error"
                    ))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await;
        assert_eq!(response.status(), StatusCode::OK);
        tokio::time::timeout(Duration::from_secs(3), async {
            while matches!(
                *session.progress.lock().unwrap(),
                Progress::Pending | Progress::Exchanging | Progress::Committing
            ) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(matches!(
            *session.progress.lock().unwrap(),
            Progress::Completed { .. }
        ));
        let status = operations
            .auth_status(
                Request::builder()
                    .uri(format!("/oauth/status?state={state}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await;
        let bytes = to_bytes(status.into_body(), 1 << 20).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&bytes).unwrap(),
            json!({"status":"ok"})
        );
        assert!(!String::from_utf8_lossy(&bytes).contains("private"));
        let auth = app
            .scheduler
            .credentials()
            .into_iter()
            .find(|auth| {
                auth.metadata.get("email").and_then(Value::as_str) == Some("login@example.invalid")
            })
            .unwrap();
        assert_eq!(auth.metadata["access_token"], "private-access");
        assert!(
            app.credentials
                .as_ref()
                .unwrap()
                .directory()
                .join(auth.file_name.as_ref())
                .is_file()
        );
        stop.cancel();
        server.await.unwrap();
        app.shutdown().await.unwrap();
    }
    #[tokio::test(start_paused = true)]
    async fn session_deadline_and_cancellation_use_virtual_time() {
        let directory = tempfile::tempdir().unwrap();
        let app = application(directory.path()).await;
        let operations = AuthOperations::new(app.clone());
        let session = Arc::new(Session {
            provider: "codex".into(),
            proxy: ProxyConfig::Direct,
            target: None,
            verify: None,
            kind: Kind::Browser,
            expires: Instant::now() + Duration::from_secs(300),
            cancel: app.tasks.cancel.child_token(),
            gate: AsyncMutex::new(()),
            progress: Mutex::new(Progress::Pending),
        });
        operations
            .sessions
            .lock()
            .unwrap()
            .insert("virtual-state".into(), session.clone());
        assert_eq!(
            session.public_status(&operations.application),
            json!({"status":"wait"})
        );
        let response = operations
            .cancel_session(
                Request::builder()
                    .uri("/oauth/session?state=virtual-state")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await;
        assert_eq!(
            serde_json::from_slice::<Value>(
                &to_bytes(response.into_body(), 1 << 20).await.unwrap()
            )
            .unwrap(),
            json!({"status":"ok","cancelled":true})
        );
        let session = Arc::new(Session {
            provider: "codex".into(),
            proxy: ProxyConfig::Direct,
            target: None,
            verify: None,
            kind: Kind::Browser,
            expires: Instant::now() + Duration::from_secs(300),
            cancel: app.tasks.cancel.child_token(),
            gate: AsyncMutex::new(()),
            progress: Mutex::new(Progress::Pending),
        });
        operations
            .sessions
            .lock()
            .unwrap()
            .insert("expires-state".into(), session);
        tokio::time::advance(Duration::from_secs(301)).await;
        let response = operations
            .auth_status(
                Request::builder()
                    .uri("/oauth/status?state=expires-state")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await;
        assert_eq!(
            serde_json::from_slice::<Value>(
                &to_bytes(response.into_body(), 1 << 20).await.unwrap()
            )
            .unwrap(),
            json!({"status":"error","error":"unknown or expired state"})
        );
        app.shutdown().await.unwrap();
    }
    #[tokio::test]
    async fn siwc_commit_merges_current_outer_tokens_and_serializes_target_mutations() {
        let directory = tempfile::tempdir().unwrap();
        let app = application(directory.path()).await;
        let operations = AuthOperations::new(app.clone());
        let files = app.credentials.as_ref().unwrap();
        files.save_bytes_authoritative("target.json", br#"{"type":"codex","email":"a@example.invalid","account_id":"account","access_token":"outer-before","refresh_token":"outer-refresh","unknown":{"keep":true}}"#).await.unwrap();
        app.reload().await.unwrap();
        let target = app.scheduler.credential("target.json").unwrap();
        let session = Arc::new(Session {
            provider: "codex".into(),
            proxy: ProxyConfig::Direct,
            target: Some(target.clone()),
            verify: None,
            kind: Kind::Siwc {
                redirect: "http://127.0.0.1:1455/auth/callback".into(),
            },
            expires: Instant::now() + Duration::from_secs(300),
            cancel: app.tasks.cancel.child_token(),
            gate: AsyncMutex::new(()),
            progress: Mutex::new(Progress::Exchanging),
        });
        files
            .mutate_authoritative(target, |disk| {
                disk["access_token"] = json!("outer-after");
                Ok(())
            })
            .await
            .unwrap();
        app.reload().await.unwrap();
        operations.finish_login("siwc-success", &session, json!({"access_token":"siwc-access","refresh_token":"siwc-refresh","client_id":"issued-client","expires_at":"2099-01-01T00:00:00Z"})).await;
        let status = session.public_status(&operations.application);
        assert_eq!(status["status"], "ok", "{status}");
        let auth = app.scheduler.credential("target.json").unwrap();
        assert_eq!(auth.metadata["access_token"], "outer-after");
        assert_eq!(auth.metadata["siwc"]["access_token"], "siwc-access");
        assert_eq!(auth.metadata["unknown"]["keep"], true);
        assert_eq!(siwc_status(&auth), "valid");
        assert!(
            !session
                .public_status(&operations.application)
                .to_string()
                .contains("siwc-access")
        );
        app.shutdown().await.unwrap();
    }
}
