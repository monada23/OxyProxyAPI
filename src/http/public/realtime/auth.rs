use super::*;
use crate::runtime::realtime::SecretAuthorization;
use std::collections::HashMap;

#[derive(Clone)]
pub(super) struct Issuer {
    pub headers: HeaderMap,
    pub query: Vec<(String, String)>,
    pub expires_at: chrono::DateTime<Utc>,
}
pub(super) struct Authenticated {
    pub public: PublicRequest,
    pub secret: Option<SecretAuthorization>,
}
impl Authenticated {
    pub fn access(&self) -> CallAccess<'_> {
        match &self.secret {
            Some(secret) => CallAccess::ClientSecret { principal: &secret.principal },
            None => CallAccess::Owner { principal: &self.public.caller_scope, provider: &self.public.access.provider },
        }
    }
}
pub(super) type Issuers = std::sync::Mutex<HashMap<String, Issuer>>;

pub(super) async fn authenticate(state: &Arc<RealtimeState>, mut request: Request, ephemeral: bool) -> Result<Authenticated, Response> {
    let live = request.uri().path() == "/v1/live" || request.uri().path().starts_with("/v1/live/");
    let token = if live { None } else { request.headers().get(header::AUTHORIZATION).and_then(|v| v.to_str().ok()).and_then(|value| value.split_once(' ')).filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer")).map(|(_, token)| token.trim().to_owned()) };
    let secret = if let Some(token) = token.filter(|token| token.starts_with("ek_")) {
        if !ephemeral { return Err(error(StatusCode::UNAUTHORIZED, "Invalid API key", "authentication_error", "invalid_api_key")); }
        let authorization = state.secrets.authenticate(&token, Utc::now()).map_err(|_| error(StatusCode::UNAUTHORIZED, "Realtime client secret is invalid or expired", "invalid_request_error", "invalid_realtime_client_secret"))?;
        let issuer = {
            let mut issuers = state.issuers.lock().unwrap_or_else(|e| e.into_inner());
            issuers.retain(|_, issuer| issuer.expires_at > Utc::now());
            issuers.get(&authorization.principal).cloned()
        }.ok_or_else(|| error(StatusCode::UNAUTHORIZED, "Realtime client secret is invalid or expired", "invalid_request_error", "invalid_realtime_client_secret"))?;
        for name in ["authorization", "x-api-key", "x-goog-api-key"] { request.headers_mut().remove(name); }
        for name in ["authorization", "x-api-key", "x-goog-api-key"] {
            for value in issuer.headers.get_all(name) { request.headers_mut().append(name, value.clone()); }
        }
        let mut uri = request.uri().clone().into_parts();
        let mut query: Vec<(String, String)> = url::form_urlencoded::parse(request.uri().query().unwrap_or("").as_bytes()).into_owned().filter(|(key, _)| !matches!(key.as_str(), "key" | "auth_token")).collect();
        query.extend(issuer.query);
        let query = url::form_urlencoded::Serializer::new(String::new()).extend_pairs(query.iter().map(|(k,v)| (k,v))).finish();
        uri.path_and_query = Some(format!("{}{}{}", request.uri().path(), if query.is_empty() { "" } else { "?" }, query).parse().map_err(|_| error(StatusCode::BAD_REQUEST, "Invalid request URI", "invalid_request_error", "invalid_request"))?);
        *request.uri_mut() = http::Uri::from_parts(uri).map_err(|_| error(StatusCode::BAD_REQUEST, "Invalid request URI", "invalid_request_error", "invalid_request"))?;
        Some(authorization)
    } else { None };
    let public = read_request(&state.public, request).await.map_err(|failure| {
        if failure.authentication && !live { error(failure.status, &failure.message, "authentication_error", "invalid_api_key") } else { failure.response("openai") }
    })?;
    if secret.as_ref().is_some_and(|secret| secret.issuer_principal != public.caller_scope.as_ref() || secret.issuer_provider != public.access.provider.as_ref()) {
        return Err(error(StatusCode::FORBIDDEN, "Realtime client secret owner changed; reconnect", "invalid_request_error", "realtime_client_secret_scope_mismatch"));
    }
    Ok(Authenticated { public, secret })
}

pub(super) async fn create(State(state): State<Arc<RealtimeState>>, request: Request) -> Response {
    let authenticated = match authenticate(&state, request, false).await { Ok(value) => value, Err(error) => return error };
    let public = authenticated.public;
    if public.body.len() > 64 * 1024 { return error(StatusCode::PAYLOAD_TOO_LARGE, "Realtime client secret request body too large", "invalid_request_error", "invalid_request"); }
    let legacy = public.path.ends_with("/sessions");
    let body: Value = if public.body.iter().all(u8::is_ascii_whitespace) { json!({}) } else { match serde_json::from_slice(&public.body) { Ok(value) => value, Err(_) => return error(StatusCode::BAD_REQUEST, "Invalid Realtime client secret request", "invalid_request_error", "invalid_request") } };
    if !body.is_object() && !body.is_null() { return error(StatusCode::BAD_REQUEST, "Invalid Realtime client secret request", "invalid_request_error", "invalid_request"); }
    let lifetime = if !legacy && !body["expires_after"].is_null() {
        let expires = &body["expires_after"];
        if !expires.is_object() || expires.get("anchor").is_some_and(|anchor| !matches!(anchor.as_str(), Some("" | "created_at"))) {
            return error(StatusCode::BAD_REQUEST, "expires_after.anchor must be created_at", "invalid_request_error", "invalid_expires_after");
        }
        let Some(seconds) = expires["seconds"].as_u64().filter(|seconds| (10..=7200).contains(seconds)) else { return error(StatusCode::BAD_REQUEST, "expires_after.seconds must be between 10 and 7200", "invalid_request_error", "invalid_expires_after"); };
        Some(std::time::Duration::from_secs(seconds))
    } else { None };
    let mut session = if legacy { body } else { body["session"].clone() };
    if session.is_null() { session = json!({}); }
    let Some(object) = session.as_object_mut() else { return error(StatusCode::BAD_REQUEST, "session must be a valid JSON object", "invalid_request_error", "invalid_session"); };
    if object.get("type").and_then(Value::as_str).is_none_or(|value| value.trim().is_empty()) { object.insert("type".into(), json!("realtime")); }
    if object["type"] != "realtime" { return error(StatusCode::NOT_IMPLEMENTED, &format!("Realtime session type is not supported by the Codex OAuth upstream: {}", object["type"]), "not_supported_error", "realtime_capability_not_supported"); }
    if object.get("model").and_then(Value::as_str).is_none_or(|value| value.trim().is_empty()) { object.insert("model".into(), json!("gpt-realtime")); }
    let mut upstream = session.clone();
    upstream["model"] = json!(selection_model(session["model"].as_str().unwrap_or("")));
    let (token, authorization) = match state.secrets.create(upstream, lifetime, public.caller_scope.to_string(), public.access.provider.to_string(), Utc::now()) {
        Ok(value) => value,
        Err(crate::runtime::RuntimeError::Storage(message)) if message == "Realtime client secret capacity exhausted" => {
            let mut response = error(StatusCode::TOO_MANY_REQUESTS, &message, "rate_limit_error", "realtime_client_secret_capacity_exhausted");
            response.headers_mut().insert(header::RETRY_AFTER, HeaderValue::from_static("1")); return response;
        }
        Err(_) => return error(StatusCode::INTERNAL_SERVER_ERROR, "Failed to create Realtime client secret", "server_error", "realtime_client_secret_failed"),
    };
    {
        let mut issuers = state.issuers.lock().unwrap_or_else(|e| e.into_inner());
        issuers.retain(|_, issuer| issuer.expires_at > Utc::now());
        issuers.insert(authorization.principal.clone(), Issuer { headers: public.inbound_headers().clone(), query: public.inbound_query().iter().filter(|(name,_)| matches!(name.as_str(), "key" | "auth_token")).cloned().collect(), expires_at: authorization.expires_at });
    }
    session["id"] = json!(authorization.principal);
    session["object"] = json!("realtime.session");
    session["expires_at"] = json!(authorization.expires_at.timestamp());
    let value = if legacy { session["client_secret"] = json!({"value":token,"expires_at":authorization.expires_at.timestamp()}); session } else { json!({"value":token,"expires_at":authorization.expires_at.timestamp(),"session":session}) };
    let mut response = json_response(StatusCode::OK, &value);
    response.headers_mut().insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    public.capture_response(response.status(), response.headers(), &[]);
    public.finish_capture(&state.public).await;
    response
}
