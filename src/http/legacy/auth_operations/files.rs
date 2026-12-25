use super::*;
use crate::logging::sanitize_renewal_message;
use crate::runtime::{RuntimeError, credentials::normalize_metadata as normalize};
use base64::{
    Engine,
    engine::general_purpose::{URL_SAFE, URL_SAFE_NO_PAD},
};
use chrono::{DateTime, SecondsFormat, Utc};
use futures_util::{StreamExt, stream};

impl AuthOperations {
    pub(super) async fn list(&self, request: Request<Body>) -> Response<Body> {
        let q = query(&request);
        let pagination = q.contains_key("page") || q.contains_key("page_size");
        let parse = |key: &str, default: usize| {
            q.get(key).map_or(Ok(default), |value| {
                value
                    .trim()
                    .parse::<isize>()
                    .ok()
                    .filter(|value| *value > 0)
                    .map(|value| value as usize)
                    .ok_or_else(|| {
                        error(
                            StatusCode::BAD_REQUEST,
                            &format!("{key} must be a positive integer"),
                        )
                    })
            })
        };
        let page = match parse("page", 1) {
            Ok(value) => value,
            Err(response) => return response,
        };
        let size = match parse("page_size", 50) {
            Ok(value) => value,
            Err(response) => return response,
        };
        let name = q.get("name").map(|value| value.trim()).unwrap_or("");
        let index = q.get("auth_index").map(|value| value.trim()).unwrap_or("");
        let v8 = request.uri().path().starts_with("/v8/");
        let mut auths = self.application.scheduler.credentials();
        auths.retain(|auth| {
            (name.is_empty() || auth.id.trim() == name || auth.file_name.trim() == name)
                && (index.is_empty() || auth.auth_index.trim() == index)
        });
        auths.sort_by(|a, b| {
            let left = list_name(a);
            let right = list_name(b);
            left.to_lowercase()
                .cmp(&right.to_lowercase())
                .then_with(|| left.cmp(right))
                .then_with(|| a.id.trim().cmp(b.id.trim()))
                .then_with(|| a.auth_index.trim().cmp(b.auth_index.trim()))
        });
        let quota_plugins = self.quota_plugins().await;
        let mut result = json!({"observed_at":chrono::Utc::now()});
        let mut files = Vec::new();
        let start = (page - 1).saturating_mul(size);
        let end = start.saturating_add(size);
        let mut total = 0;
        for auth in &auths {
            if pagination && !(start..end).contains(&total) {
                if auth.file_source().is_some() {
                    total += 1;
                }
                continue;
            }
            if let Some(entry) = self.entry(auth, v8, Some(&quota_plugins), true) {
                files.push(entry);
                total += 1;
            }
        }
        result["files"] = Value::Array(files);
        if pagination {
            result["total"] = json!(total);
            result["page"] = json!(page);
            result["page_size"] = json!(size);
            result["has_more"] = json!(end < total);
        }
        json_response(StatusCode::OK, result)
    }
    fn entry(
        &self,
        auth: &CredentialSnapshot,
        v8: bool,
        plugins: Option<&BTreeMap<String, String>>,
        listing: bool,
    ) -> Option<Value> {
        let source = auth.file_source()?;
        let (runtime_only, path, metadata) = (source.runtime_only, source.path, source.metadata);
        let name = if auth.file_name.is_empty() {
            &auth.id
        } else {
            &auth.file_name
        };
        let observation = self.application.scheduler.auth_observation(
            &auth.id,
            std::time::Instant::now(),
            chrono::Utc::now(),
        )?;
        let mut result = json!({"id":auth.id,"auth_index":auth.auth_index,"name":name,"type":auth.provider,"provider":auth.provider,"label":auth.label,"status":if observation.unavailable && !auth.disabled {"error"} else {&auth.status},"status_message":attr(auth,"status_message"),"disabled":auth.disabled,"unavailable":observation.unavailable || auth.unavailable,"runtime_only":runtime_only,"source":"memory","size":0,"success":observation.success,"failed":observation.failed,"recent_requests":observation.recent_requests,"quota":observation.quota});
        if listing {
            result["cooldowns"] = Value::Array(observation.cooldowns);
        }
        if let Some(plugin_id) =
            plugins.and_then(|ids| ids.get(&auth.provider.trim().to_lowercase()))
        {
            result["supports_quota"] = json!(true);
            result["quota_provider"] = json!(auth.provider);
            if v8 {
                result["quota_plugin_id"] = json!(plugin_id);
            }
        }
        if !observation.model_quotas.is_empty() {
            result["model_quotas"] = json!(observation.model_quotas);
        }
        if let Some(retry) = observation.next_retry_after {
            result["next_retry_after"] = json!(retry);
        }
        if let Some(created) = auth.created_at {
            result["created_at"] = json!(created.with_timezone(&chrono::Local));
        }
        if let Some(updated) = auth.updated_at.max(observation.last_result_at) {
            result["updated_at"] = json!(updated.with_timezone(&chrono::Local));
            result["modtime"] = result["updated_at"].clone();
        }
        if !path.is_empty() {
            result["path"] = json!(path);
        }
        if let Some(info) = metadata {
            result["source"] = json!("file");
            match info {
                Ok(info) => {
                    result["size"] = json!(info.len());
                    if let Ok(time) = info.modified() {
                        result["modtime"] = json!(DateTime::<chrono::Local>::from(time));
                    }
                }
                Err(err) => tracing::warn!(%err, "failed to stat auth file"),
            }
        }
        for (key, sources) in [
            (
                "email",
                [
                    meta(auth, "email"),
                    attr(auth, "email"),
                    attr(auth, "account_email"),
                ],
            ),
            (
                "project_id",
                [meta(auth, "project_id"), attr(auth, "project_id"), ""],
            ),
            ("note", [attr(auth, "note"), meta(auth, "note"), ""]),
            (
                "last_refresh",
                [
                    attr(auth, "last_renewal_verified_at"),
                    meta(auth, "last_refresh"),
                    "",
                ],
            ),
        ] {
            if let Some(value) = sources
                .into_iter()
                .map(str::trim)
                .find(|value| !value.is_empty())
            {
                result[key] = json!(value);
            }
        }
        if auth.provider.trim().eq_ignore_ascii_case("codex") {
            if let Some(claims) = jwt_claims(meta(auth, "id_token")) {
                let mut identity = serde_json::Map::new();
                let info = &claims["https://api.openai.com/auth"];
                for (source, target) in [
                    ("chatgpt_account_id", "chatgpt_account_id"),
                    ("chatgpt_plan_type", "plan_type"),
                ] {
                    if let Some(value) = info[source]
                        .as_str()
                        .map(str::trim)
                        .filter(|value| !value.is_empty())
                    {
                        identity.insert(target.into(), json!(value));
                    }
                }
                for key in [
                    "chatgpt_subscription_active_start",
                    "chatgpt_subscription_active_until",
                ] {
                    if !info[key].is_null() {
                        identity.insert(key.into(), info[key].clone());
                    }
                }
                if !identity.is_empty() {
                    result["id_token"] = Value::Object(identity);
                }
            }
        }
        if let Some((kind, account)) = auth.account_info() {
            result["account_type"] = json!(kind);
            if !account.is_empty() {
                result["account"] = json!(account);
            }
        }
        if let Some(priority) = attr(auth, "priority")
            .trim()
            .parse::<i64>()
            .ok()
            .or_else(|| auth.metadata.get("priority")?.as_f64().map(|v| v as i64))
            .or_else(|| meta(auth, "priority").trim().parse().ok())
        {
            result["priority"] = json!(priority);
        }
        if !attr(auth, "weight").trim().is_empty()
            || auth
                .metadata
                .get("weight")
                .is_some_and(|value| !value.is_null())
        {
            result["weight"] = json!(auth.weight);
        }
        if let Some(enabled) = auth.websocket_override() {
            result["websockets"] = json!(enabled);
        }
        if let Some(retries) = auth.request_retry_override() {
            result["request_retry"] = json!(retries);
        }
        if v8 {
            if let Some(provider) = ["oauth_provider", "portal"]
                .into_iter()
                .flat_map(|key| [attr(auth, key), meta(auth, key)])
                .map(str::trim)
                .find(|value| !value.is_empty())
            {
                result["oauth_provider"] = json!(provider.to_lowercase());
            }
            if auth.provider.trim().eq_ignore_ascii_case("claude") {
                for key in ["organization_type", "rate_limit_tier"] {
                    if let Some(value) = [meta(auth, key), attr(auth, key)]
                        .into_iter()
                        .map(str::trim)
                        .find(|value| !value.is_empty())
                    {
                        result[key] = json!(value);
                    }
                }
            }
            for key in ["tos_appeal_url", "tos_appeal_url_text"] {
                let value = meta(auth, key).trim();
                if !value.is_empty() {
                    result[key] = json!(value);
                }
            }
            if let Some(expiry) = access_expiry(auth).filter(|expiry| expiry.timestamp() > 0) {
                result["access_token_expires_at"] =
                    json!(expiry.to_rfc3339_opts(SecondsFormat::Secs, true));
            }
            if let Some(adopted) = auth.adopted_at {
                result["adopted_at"] = json!(adopted.to_rfc3339_opts(SecondsFormat::Secs, true));
            }
            for key in ["last_inference_verified_at", "last_renewal_verified_at"] {
                if let Ok(timestamp) = DateTime::parse_from_rfc3339(attr(auth, key)) {
                    result[key] = json!(
                        timestamp
                            .to_utc()
                            .to_rfc3339_opts(SecondsFormat::Secs, true)
                    );
                }
            }
            if let Some(timestamp) = DateTime::parse_from_rfc3339(attr(auth, "next_refresh_after"))
                .ok()
                .filter(|timestamp| *timestamp > Utc::now())
            {
                result["next_refresh_after"] = json!(
                    timestamp
                        .to_utc()
                        .to_rfc3339_opts(SecondsFormat::Secs, true)
                );
            }
            result["adopted"] = json!(auth.adopted_at.is_some() || auth.credential_version > 0);
            let stage = recovery_fields(&mut result, auth, observation.quota_blocked, Utc::now());
            result["status_message"] =
                json!(sanitize_renewal_message(attr(auth, "status_message")));
            if let Some(error) = &auth.renewal_error {
                result["refresh_error"] = json!({"code":error.code,"message":error.message,"http_status":error.http_status});
            }
            if stage == "sign_in_required" {
                result["next_action"] = json!("sign_in");
                result["recovery_hint"] = json!(
                    "Re-authenticate this account on this proxy instance via OAuth login; signing in on another machine or a client's separate direct login does not update this instance."
                );
                let mut event = json!({"type":"renewal_sign_in_required","auth_id":auth.id,"provider":auth.provider.trim(),"next_action":"sign_in"});
                if let Some(error) = &auth.renewal_error {
                    event["occurred_at"] =
                        json!(error.occurred_at.to_rfc3339_opts(SecondsFormat::Secs, true));
                }
                if let Some(email) = result.get("email") {
                    event["account"] = email.clone();
                }
                if let Some(expiry) = result.get("access_token_expires_at") {
                    event["access_token_expires_at"] = expiry.clone();
                }
                result["renewal_event"] = event;
            }
            if auth.provider.as_ref() == "codex" {
                result["siwc_bind_supported"] = json!(siwc_eligible(auth));
                result["use_siwc"] = json!(use_siwc(auth));
                result["siwc_status"] = json!(siwc_status(auth));
                let section = auth.metadata.get("siwc").unwrap_or(&Value::Null);
                result["siwc_bound"] = json!(
                    ["access_token", "refresh_token", "client_id"]
                        .iter()
                        .all(|field| section[*field]
                            .as_str()
                            .is_some_and(|value| !value.trim().is_empty()))
                );
                if let Some(expiry) = siwc_expiry(section, false) {
                    result["siwc_expires_at"] =
                        json!(expiry.to_rfc3339_opts(SecondsFormat::Secs, true));
                }
            }
        } else if let Some(probe) = auth
            .metadata
            .get("quota_probe")
            .filter(|probe| !probe.is_null())
        {
            result["supports_quota"] = json!(true);
            result["quota_probe"] = probe.clone();
        }
        Some(result)
    }
    async fn quota_plugins(&self) -> BTreeMap<String, String> {
        use super::super::plugin_operations::invoke;
        let plugins = self
            .application
            .management_plugins()
            .await
            .into_iter()
            .map(|plugin| plugin.adapter)
            .filter(|plugin| {
                plugin.is_active() && plugin.registration.capabilities["quota_provider"] == true
            })
            .collect::<Vec<_>>();
        let mut candidates = BTreeMap::<String, Vec<usize>>::new();
        for (index, plugin) in plugins.iter().enumerate() {
            let identifier = invoke(plugin, "quota.identifier", json!({}))
                .await
                .unwrap_or(Value::Null);
            for id in [
                identifier["identifier"].as_str().unwrap_or(""),
                plugin.native.id(),
            ] {
                let id = id.trim().to_lowercase();
                if !id.is_empty() {
                    candidates.entry(id).or_default().push(index);
                }
            }
            if plugin.is_active() && plugin.registration.capabilities["auth_provider"] == true {
                if let Ok(info) = invoke(plugin, "auth.identifier", json!({})).await {
                    for id in info["identifiers"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(Value::as_str)
                        .chain(info["identifier"].as_str())
                        .chain(
                            info["entries"]
                                .as_array()
                                .into_iter()
                                .flatten()
                                .filter_map(|entry| entry["identifier"].as_str()),
                        )
                        .flat_map(|id| id.split(','))
                    {
                        let id = id.trim().to_lowercase();
                        if !id.is_empty() {
                            candidates.entry(id).or_default().push(index);
                        }
                    }
                }
            }
        }
        // Direct identifiers take precedence over every plugin's supported-provider aliases.
        for (index, plugin) in plugins
            .iter()
            .enumerate()
            .filter(|(_, plugin)| plugin.is_active())
        {
            if let Ok(description) = invoke(
                plugin,
                "quota.describe",
                json!({"plugin":plugin.registration.metadata}),
            )
            .await
            {
                for provider in description["supported_providers"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                {
                    let provider = provider.trim().to_lowercase();
                    if !provider.is_empty() {
                        candidates.entry(provider).or_default().push(index);
                    }
                }
            }
        }
        candidates
            .into_iter()
            .filter_map(|(provider, indices)| {
                let index = indices
                    .into_iter()
                    .find(|index| plugins[*index].is_active())?;
                Some((provider, plugins[index].native.id().to_owned()))
            })
            .collect()
    }
    pub(super) fn models(&self, request: &Request<Body>) -> Response<Body> {
        let q = query(request);
        let name = q.get("name").map(String::as_str).unwrap_or("");
        if name.is_empty() {
            return error(StatusCode::BAD_REQUEST, "name is required");
        }
        let id = self
            .lookup(name, "")
            .map(|auth| auth.id.clone())
            .unwrap_or_else(|| Arc::from(name));
        let models = self
            .application
            .registry
            .models_for_credential(&id)
            .map(|(_, models)| models)
            .unwrap_or_else(|| Arc::from([]));
        let entries = models
            .iter()
            .map(|model| {
                let mut value = json!({"id":model.id});
                for (key, text) in [
                    ("type", model.kind.as_ref()),
                    ("owned_by", model.owned_by.as_ref()),
                ] {
                    if !text.is_empty() {
                        value[key] = json!(text);
                    }
                }
                if let Some(display) = model.metadata.get("display_name") {
                    value["display_name"] = display.clone();
                }
                value
            })
            .collect::<Vec<_>>();
        json_response(StatusCode::OK, json!({"models":entries}))
    }
    pub(super) fn download(&self, request: &Request<Body>) -> Response<Body> {
        let name = query(request).get("name").cloned().unwrap_or_default();
        if !safe_name(&name) {
            return error(StatusCode::BAD_REQUEST, "invalid name");
        }
        if !name.to_ascii_lowercase().ends_with(".json") {
            return error(StatusCode::BAD_REQUEST, "name must end with .json");
        }
        match std::fs::read(self.credentials().directory().join(&name)) {
            Ok(bytes) => Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "application/json")
                .header(
                    header::CONTENT_DISPOSITION,
                    format!("attachment; filename=\"{}\"", name.replace('"', "\\\"")),
                )
                .body(Body::from(bytes))
                .expect("valid download"),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                error(StatusCode::NOT_FOUND, "file not found")
            }
            Err(err) => error(
                StatusCode::INTERNAL_SERVER_ERROR,
                &format!("failed to read file: {err}"),
            ),
        }
    }
    pub(super) async fn upload(&self, v8: bool, request: Request<Body>) -> Response<Body> {
        let name = query(&request).get("name").cloned().unwrap_or_default();
        let content_type = request
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or("")
            .to_owned();
        let multipart = content_type.starts_with("multipart/form-data");
        let mut uploads = Vec::new();
        if multipart {
            let boundary = match multer::parse_boundary(&content_type) {
                Ok(boundary) => boundary,
                Err(err) => {
                    return error(
                        StatusCode::BAD_REQUEST,
                        &format!("invalid multipart form: {err}"),
                    );
                }
            };
            let mut form = multer::Multipart::new(request.into_body().into_data_stream(), boundary);
            loop {
                match form.next_field().await {
                    Ok(Some(field)) => {
                        let key = field.name().unwrap_or("").to_owned();
                        let Some(filename) = field.file_name().map(str::to_owned) else {
                            continue;
                        };
                        let name = Path::new(filename.trim())
                            .file_name()
                            .unwrap_or_default()
                            .to_string_lossy()
                            .into_owned();
                        let bytes = match field.bytes().await {
                            Ok(bytes) => bytes,
                            Err(err) => {
                                return error(
                                    if crate::runtime::http::body_limit::is_too_large(&err) {
                                        StatusCode::PAYLOAD_TOO_LARGE
                                    } else {
                                        StatusCode::BAD_REQUEST
                                    },
                                    &format!("invalid multipart form: {err}"),
                                );
                            }
                        };
                        uploads.push((key, name, bytes));
                    }
                    Ok(None) => break,
                    Err(err) => {
                        return error(
                            if crate::runtime::http::body_limit::is_too_large(&err) {
                                StatusCode::PAYLOAD_TOO_LARGE
                            } else {
                                StatusCode::BAD_REQUEST
                            },
                            &format!("invalid multipart form: {err}"),
                        );
                    }
                }
            }
            uploads.sort_by(|a, b| a.0.cmp(&b.0));
            if uploads.is_empty() {
                return error(StatusCode::BAD_REQUEST, "no files uploaded");
            }
        } else {
            if !safe_name(name.trim()) {
                return error(StatusCode::BAD_REQUEST, "invalid name");
            }
            if !name.trim().to_ascii_lowercase().ends_with(".json") {
                return error(StatusCode::BAD_REQUEST, "name must end with .json");
            }
            let bytes = match to_bytes(request.into_body(), usize::MAX).await {
                Ok(bytes) => bytes,
                Err(failure) => {
                    return error(
                        if crate::runtime::http::body_limit::is_too_large(&failure) {
                            StatusCode::PAYLOAD_TOO_LARGE
                        } else {
                            StatusCode::BAD_REQUEST
                        },
                        "failed to read body",
                    );
                }
            };
            uploads.push((String::new(), name.trim().to_owned(), bytes));
        }
        let count = uploads.len();
        let mut saved = Vec::new();
        let mut failed = Vec::new();
        for (_, name, bytes) in uploads {
            match self.store_upload(&name, &bytes, v8).await {
                Ok(()) => saved.push(name),
                Err((status, message)) => {
                    if count == 1 {
                        return error(status, &message);
                    }
                    failed.push(json!({"name":name,"error":message}));
                }
            }
        }
        if count == 1 {
            return json_response(StatusCode::OK, json!({"status":"ok"}));
        }
        if failed.is_empty() {
            json_response(
                StatusCode::OK,
                json!({"status":"ok","uploaded":saved.len(),"files":saved}),
            )
        } else {
            json_response(
                StatusCode::MULTI_STATUS,
                json!({"status":"partial","uploaded":saved.len(),"files":saved,"failed":failed}),
            )
        }
    }
    async fn store_upload(
        &self,
        name: &str,
        bytes: &[u8],
        v8: bool,
    ) -> Result<(), (StatusCode, String)> {
        if !name.to_ascii_lowercase().ends_with(".json") {
            return Err((StatusCode::BAD_REQUEST, "file must be .json".into()));
        }
        if !safe_name(name) {
            return Err((StatusCode::BAD_REQUEST, "invalid name".into()));
        }
        let mut value: Value = serde_json::from_slice(bytes)
            .map_err(|_| (StatusCode::BAD_REQUEST, "invalid auth file".into()))?;
        normalize(&mut value);
        validate(&value).map_err(|message| {
            (
                StatusCode::BAD_REQUEST,
                format!("invalid auth file: {message}"),
            )
        })?;
        self.application
            .validate_management_auth_file(name, bytes, v8)
            .await
            .map_err(|err| (StatusCode::BAD_REQUEST, err.to_string()))?;
        let _mutation = self.mutation.lock().await;
        self.invalidate_target(name).await;
        self.credentials()
            .save_bytes_authoritative(name, bytes)
            .await
            .map_err(|err| (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()))?;
        self.application.reload().await.map_err(|_| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "post-auth persist hook failed".into(),
            )
        })
    }
    pub(super) async fn delete(&self, request: Request<Body>) -> Response<Body> {
        let q = query(&request);
        let all = q
            .get("all")
            .is_some_and(|value| matches!(value.as_str(), "true" | "1" | "*"));
        let mut names = url::form_urlencoded::parse(request.uri().query().unwrap_or("").as_bytes())
            .filter(|(key, _)| key == "name")
            .map(|(_, value)| value.trim().to_owned())
            .filter(|name| !name.is_empty())
            .collect::<Vec<_>>();
        if all {
            names = match std::fs::read_dir(self.credentials().directory()) {
                Ok(entries) => entries
                    .filter_map(|entry| entry.ok())
                    .filter(|entry| {
                        entry.file_type().is_ok_and(|kind| kind.is_file())
                            && entry
                                .path()
                                .extension()
                                .is_some_and(|extension| extension.eq_ignore_ascii_case("json"))
                    })
                    .map(|entry| entry.file_name().to_string_lossy().into_owned())
                    .collect(),
                Err(err) => {
                    return error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        &format!("failed to read auth dir: {err}"),
                    );
                }
            };
        } else if names.is_empty() {
            let bytes = match to_bytes(request.into_body(), usize::MAX).await {
                Ok(bytes) => bytes,
                Err(failure) if crate::runtime::http::body_limit::is_too_large(&failure) => {
                    return error(
                        StatusCode::PAYLOAD_TOO_LARGE,
                        "http: request body too large",
                    );
                }
                Err(_) => return error(StatusCode::BAD_REQUEST, "failed to read body"),
            };
            if !bytes.iter().all(u8::is_ascii_whitespace) {
                let value: Value = match serde_json::from_slice(&bytes) {
                    Ok(value) => value,
                    Err(_) => return error(StatusCode::BAD_REQUEST, "invalid request body"),
                };
                if let Some(array) = value.as_array() {
                    for value in array {
                        let Some(name) = value.as_str() else {
                            return error(StatusCode::BAD_REQUEST, "invalid request body");
                        };
                        names.push(name.trim().into());
                    }
                } else if value.is_object() {
                    if let Some(name) = value.get("name") {
                        let Some(name) = name.as_str() else {
                            return error(StatusCode::BAD_REQUEST, "invalid request body");
                        };
                        names.push(name.trim().into());
                    }
                    if let Some(array) = value.get("names") {
                        let Some(array) = array.as_array() else {
                            return error(StatusCode::BAD_REQUEST, "invalid request body");
                        };
                        for name in array {
                            let Some(name) = name.as_str() else {
                                return error(StatusCode::BAD_REQUEST, "invalid request body");
                            };
                            names.push(name.trim().into());
                        }
                    }
                } else {
                    return error(StatusCode::BAD_REQUEST, "invalid request body");
                }
            }
        }
        let mut unique = Vec::new();
        for name in names {
            if !name.is_empty() && !unique.contains(&name) {
                unique.push(name);
            }
        }
        let count = unique.len();
        if count == 0 && !all {
            return error(StatusCode::BAD_REQUEST, "invalid name");
        }
        let mut deleted = Vec::new();
        let mut failed = Vec::new();
        for name in unique {
            let result = self.remove_file(&name, all).await;
            match result {
                Ok(true) => deleted.push(name),
                Ok(false) => {}
                Err((status, message)) => {
                    if (all && status == StatusCode::INTERNAL_SERVER_ERROR) || (count == 1 && !all)
                    {
                        return error(status, &message);
                    }
                    failed.push(json!({"name":name,"error":message}));
                }
            }
        }
        if all {
            return json_response(
                StatusCode::OK,
                json!({"status":"ok","deleted":deleted.len()}),
            );
        }
        if count == 1 {
            return json_response(StatusCode::OK, json!({"status":"ok"}));
        }
        if failed.is_empty() {
            json_response(
                StatusCode::OK,
                json!({"status":"ok","deleted":deleted.len(),"files":deleted}),
            )
        } else {
            json_response(
                StatusCode::MULTI_STATUS,
                json!({"status":"partial","deleted":deleted.len(),"files":deleted,"failed":failed}),
            )
        }
    }
    async fn remove_file(&self, name: &str, all: bool) -> Result<bool, (StatusCode, String)> {
        if !safe_name(name) {
            return Err((StatusCode::BAD_REQUEST, "invalid name".into()));
        }
        if let Some(auth) = self.lookup(name, "") {
            if !virtual_source_target(name, &auth) {
                return Err((StatusCode::CONFLICT, virtual_error().into()));
            }
        }
        let _mutation = self.mutation.lock().await;
        self.invalidate_target(name).await;
        if !self.credentials().directory().join(name).is_file() {
            return Err((StatusCode::NOT_FOUND, "auth file not found".into()));
        }
        if let Err(err) = self
            .credentials()
            .remove_management_authoritative(name)
            .await
        {
            // CPA ignores local unlink failures in delete-all, never selected remote authority failures.
            if all
                && matches!(
                    self.application.authority.as_deref(),
                    Some(crate::runtime::backends::Authority::Local(_))
                )
                && matches!(&err, RuntimeError::Io(_))
            {
                return Ok(false);
            }
            return Err((StatusCode::INTERNAL_SERVER_ERROR, err.to_string()));
        }
        self.application
            .reload()
            .await
            .map_err(|_| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "post-auth persist hook failed".into(),
                )
            })
            .map(|()| true)
    }
    pub(super) async fn patch(&self, status: bool, request: Request<Body>) -> Response<Body> {
        let mut value = match json_body(request).await {
            Ok(value) => value,
            Err(response) => return response,
        };
        let mut name = "";
        let mut index = "";
        let mut toggle = None;
        if status {
            for (key, field) in value.as_object().expect("object") {
                if key.eq_ignore_ascii_case("name") || key.eq_ignore_ascii_case("auth_index") {
                    if field.is_null() {
                        continue;
                    }
                    let Some(text) = field.as_str() else {
                        return error(StatusCode::BAD_REQUEST, "invalid request body");
                    };
                    if key.eq_ignore_ascii_case("name") {
                        name = text;
                    } else {
                        index = text;
                    }
                } else if key.eq_ignore_ascii_case("disabled") {
                    toggle = field.as_bool();
                    if toggle.is_none() && !field.is_null() {
                        return error(StatusCode::BAD_REQUEST, "invalid request body");
                    }
                }
            }
        } else {
            name = value["name"].as_str().unwrap_or("");
        }
        let name = name.trim();
        if name.is_empty() {
            return error(StatusCode::BAD_REQUEST, "name is required");
        }
        if status && toggle.is_none() {
            return error(StatusCode::BAD_REQUEST, "disabled is required");
        }
        let Some(auth) = self.lookup(name, index) else {
            return error(StatusCode::NOT_FOUND, "auth file not found");
        };
        if let Some(disabled) = toggle {
            if attr(&auth, "source").starts_with("config:") {
                return match super::super::config_operations::ConfigOperations::new(
                    self.application.clone(),
                )
                .set_auth_disabled(&auth, disabled)
                .await
                {
                    Ok(true) => json_response(
                        StatusCode::OK,
                        json!({"status":"ok","disabled":disabled,"via":"config:excluded-models","excluded_pattern":"*"}),
                    ),
                    Ok(false) => error(StatusCode::NOT_FOUND, "config api key entry not found"),
                    Err(message) => error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        &format!("failed to update config api key: {message}"),
                    ),
                };
            }
            if !virtual_source_target(name, &auth) {
                return error(StatusCode::CONFLICT, virtual_error());
            }
            value = json!({"disabled":disabled});
        } else {
            if attr(&auth, "source").starts_with("config:") {
                return error(StatusCode::NOT_FOUND, "auth file not found");
            }
            if !attr(&auth, "virtual_source").is_empty() {
                return error(StatusCode::CONFLICT, virtual_error());
            }
            value.as_object_mut().expect("object").remove("name");
            if value.as_object().is_none_or(|value| value.is_empty()) {
                return error(StatusCode::BAD_REQUEST, "no fields to update");
            }
        }
        let disabled = value["disabled"].as_bool();
        let _guard = self.mutation.lock().await;
        let source = if !attr(&auth, "virtual_source").is_empty() {
            let source = Path::new(attr(&auth, "virtual_source"))
                .file_name()
                .unwrap_or_default()
                .to_string_lossy();
            self.credentials()
                .snapshot()
                .iter()
                .find(|auth| auth.file_name.as_ref() == source)
                .cloned()
                .unwrap_or_else(|| auth.clone())
        } else {
            auth.clone()
        };
        let result = self
            .credentials()
            .mutate_authoritative(source, |disk| apply_patch(disk, &value))
            .await;
        if let Err(err) = result {
            return error(
                if matches!(err, RuntimeError::Invalid(_)) {
                    StatusCode::BAD_REQUEST
                } else if matches!(err, RuntimeError::StaleCredential) {
                    StatusCode::CONFLICT
                } else {
                    StatusCode::INTERNAL_SERVER_ERROR
                },
                &err.to_string(),
            );
        }
        if self.application.reload().await.is_err() {
            return error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "post-auth persist hook failed",
            );
        }
        if status {
            json_response(StatusCode::OK, json!({"status":"ok","disabled":disabled}))
        } else {
            json_response(StatusCode::OK, json!({"status":"ok"}))
        }
    }
    pub(super) async fn refresh(&self, request: Request<Body>) -> Response<Body> {
        let q = query(&request);
        let v8 = request.uri().path().starts_with("/v8/");
        let body = match json_body(request).await {
            Ok(body) => body,
            Err(response) => return response,
        };
        let all = body["all"].as_bool() == Some(true)
            || q.get("all").is_some_and(|value| value == "true");
        let name = body["name"]
            .as_str()
            .filter(|value| !value.is_empty())
            .or_else(|| q.get("name").map(String::as_str))
            .unwrap_or("")
            .trim();
        let index = body["auth_index"]
            .as_str()
            .filter(|value| !value.is_empty())
            .or_else(|| q.get("auth_index").map(String::as_str))
            .unwrap_or("");
        if all {
            let auths = self
                .application
                .scheduler
                .credentials()
                .into_iter()
                .filter(|auth| {
                    self.application
                        .coordinator
                        .management_refresh_eligible(auth)
                })
                .collect::<Vec<_>>();
            let mut results = stream::iter(auths.into_iter().map(|auth| async move {
                match self
                    .application
                    .coordinator
                    .management_refresh(&auth.id, CancellationToken::new())
                    .await
                {
                    Ok(_) => json!({"id":auth.id,"success":true}),
                    Err(err) => json!({"id":auth.id,"success":false,"error":sanitize_renewal_message(&err.message)}),
                }
            }))
            .buffered(16)
            .collect::<Vec<_>>()
            .await;
            results.sort_by(|a, b| a["id"].as_str().cmp(&b["id"].as_str()));
            return json_response(StatusCode::OK, json!({"ok":true,"results":results}));
        }
        if name.is_empty() {
            return error(StatusCode::BAD_REQUEST, "name or all=true is required");
        }
        let Some(auth) = self.lookup(name, index) else {
            return error(StatusCode::NOT_FOUND, "auth file not found");
        };
        match self
            .application
            .coordinator
            .management_refresh(&auth.id, CancellationToken::new())
            .await
        {
            Ok(auth) => {
                let mut result = json!({"ok":true});
                result["auth"] = if v8 {
                    self.entry(&auth, true, Some(&self.quota_plugins().await), false)
                        .unwrap_or(Value::Null)
                } else {
                    serde_json::to_value(auth.as_ref()).expect("auth snapshot")
                };
                json_response(StatusCode::OK, result)
            }
            Err(err) => error(
                StatusCode::INTERNAL_SERVER_ERROR,
                &sanitize_renewal_message(&err.message),
            ),
        }
    }
    pub(super) async fn verify(&self, request: Request<Body>) -> Response<Body> {
        let q = query(&request);
        let body = match json_body(request).await {
            Ok(body) => body,
            Err(response) => return response,
        };
        for key in ["name", "target_auth_id", "auth_id", "auth_index", "model"] {
            if body
                .get(key)
                .is_some_and(|value| !value.is_null() && !value.is_string())
            {
                return error(StatusCode::BAD_REQUEST, &format!("invalid {key}"));
            }
        }
        let get = |key: &str| {
            q.get(key)
                .map(|value| value.trim())
                .filter(|value| !value.is_empty())
                .or_else(|| body[key].as_str().map(str::trim))
                .unwrap_or("")
        };
        let names = ["name", "target_auth_id", "auth_id"];
        let name = names
            .iter()
            .filter_map(|key| q.get(*key).map(|value| value.trim()))
            .chain(
                names
                    .iter()
                    .filter_map(|key| body[*key].as_str().map(str::trim)),
            )
            .find(|value| !value.is_empty())
            .unwrap_or("");
        let index = get("auth_index");
        if name.is_empty() && index.is_empty() {
            return error(StatusCode::BAD_REQUEST, "name or auth_index is required");
        }
        let Some(auth) = self.lookup(name, index) else {
            return error(StatusCode::NOT_FOUND, "auth file not found");
        };
        let outcome = self
            .application
            .coordinator
            .management_verify(&auth.id, get("model"), CancellationToken::new())
            .await;
        let (status, mut result, updated) = match outcome {
            Ok(updated) => (
                StatusCode::OK,
                json!({"status":"ok","verified":attr(&updated,"inference_verified") == "true"}),
                Some(updated),
            ),
            Err(err) => (
                err.status,
                json!({"status":"error","verified":false,"error":sanitize_renewal_message(&err.message)}),
                self.application.scheduler.credential(&auth.id),
            ),
        };
        if let Some(entry) = updated
            .as_deref()
            .and_then(|updated| self.entry(updated, true, None, false))
        {
            result["recovery_stage"] = entry["recovery_stage"].clone();
            result["renewal_state"] = entry["renewal_state"].clone();
            if status.is_success() {
                result["inference_verified"] = entry["inference_verified"].clone();
            } else {
                result["quota_blocked"] = entry["quota_blocked"].clone();
            }
            result["credential"] = entry;
        }
        json_response(status, result)
    }
    pub(super) async fn import_vertex(&self, request: Request<Body>) -> Response<Body> {
        let q = query(&request);
        let content_type = request
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or("");
        let boundary = match multer::parse_boundary(content_type) {
            Ok(boundary) => boundary,
            Err(_) => return error(StatusCode::BAD_REQUEST, "file required"),
        };
        let mut form = multer::Multipart::new(request.into_body().into_data_stream(), boundary);
        let mut payload = None;
        let mut location = q.get("location").cloned().unwrap_or_default();
        while let Ok(Some(field)) = form.next_field().await {
            let name = field.name().unwrap_or("").to_owned();
            if name == "file" {
                payload = field.bytes().await.ok();
            } else if name == "location" {
                location = field.text().await.unwrap_or_default();
            }
        }
        let Some(bytes) = payload else {
            return error(StatusCode::BAD_REQUEST, "file required");
        };
        let mut account: Value = match serde_json::from_slice(&bytes) {
            Ok(value) => value,
            Err(err) => {
                return json_response(
                    StatusCode::BAD_REQUEST,
                    json!({"error":"invalid json","message":err.to_string()}),
                );
            }
        };
        let Some(key) = account["private_key"].as_str() else {
            return json_response(
                StatusCode::BAD_REQUEST,
                json!({"error":"invalid service account","message":"private_key missing"}),
            );
        };
        let key = key.replace("\\n", "\n");
        let key = match btls::pkey::PKey::private_key_from_pem(key.trim().as_bytes())
            .and_then(|key| key.rsa())
            .and_then(|key| key.private_key_to_pem())
        {
            Ok(key) => key,
            Err(_) => {
                return json_response(
                    StatusCode::BAD_REQUEST,
                    json!({"error":"invalid service account","message":"invalid private_key"}),
                );
            }
        };
        account["private_key"] = json!(String::from_utf8_lossy(&key));
        let project = account["project_id"]
            .as_str()
            .unwrap_or("")
            .trim()
            .to_owned();
        if project.is_empty() {
            return error(StatusCode::BAD_REQUEST, "project_id missing");
        }
        let email = account["client_email"]
            .as_str()
            .unwrap_or("")
            .trim()
            .to_owned();
        if location.trim().is_empty() {
            location = "us-central1".into();
        }
        let name = format!(
            "vertex-{}.json",
            project.replace(['/', '\\', ':'], "_").replace(' ', "-")
        );
        let label = if email.is_empty() {
            project.clone()
        } else {
            format!("{project} ({email})")
        };
        let value = json!({"type":"vertex","project_id":project,"email":email,"location":location,"label":label,"service_account":account});
        let bytes = serde_json::to_vec(&value).expect("JSON value");
        match self.store_upload(&name, &bytes, true).await {
            Ok(()) => json_response(
                StatusCode::OK,
                json!({"status":"ok","auth-file":self.credentials().directory().join(name).to_string_lossy(),"project_id":project,"email":email,"location":location}),
            ),
            Err((status, message)) => {
                json_response(status, json!({"error":"save_failed","message":message}))
            }
        }
    }
    pub(super) fn api_key_usage(&self) -> Response<Body> {
        let now = std::time::Instant::now();
        let wall = chrono::Utc::now();
        let mut groups: BTreeMap<String, BTreeMap<String, crate::scheduler::AuthObservation>> =
            BTreeMap::new();
        for auth in self.application.scheduler.credentials() {
            let key = attr(&auth, "api_key").trim();
            if key.is_empty()
                || crate::scheduler::auth_kind(&auth)
                    != Some(crate::scheduler::CandidateAuthKind::ApiKey)
            {
                continue;
            }
            let base_url = [attr(&auth, "base_url"), attr(&auth, "base-url")]
                .into_iter()
                .map(str::trim)
                .find(|value| !value.is_empty())
                .unwrap_or("");
            let provider = if attr(&auth, "compat_name").trim().is_empty() {
                auth.provider.as_ref()
            } else {
                attr(&auth, "compat_name")
            }
            .trim()
            .to_lowercase();
            let provider = if provider.is_empty() {
                "unknown".into()
            } else {
                provider
            };
            let Some(observation) = self
                .application
                .scheduler
                .auth_observation(&auth.id, now, wall)
            else {
                continue;
            };
            let entry = groups
                .entry(provider)
                .or_default()
                .entry(format!("{base_url}|{key}"));
            match entry {
                std::collections::btree_map::Entry::Vacant(entry) => {
                    entry.insert(observation);
                }
                std::collections::btree_map::Entry::Occupied(mut entry) => {
                    let existing = entry.get_mut();
                    existing.success += observation.success;
                    existing.failed += observation.failed;
                    for (existing, next) in existing
                        .recent_requests
                        .iter_mut()
                        .zip(observation.recent_requests)
                    {
                        existing.success += next.success;
                        existing.failed += next.failed;
                    }
                }
            }
        }
        let groups = groups.into_iter().map(|(provider, entries)| (provider, entries.into_iter().map(|(key, value)| (key, json!({"success":value.success,"failed":value.failed,"recent_requests":value.recent_requests}))).collect::<BTreeMap<_, _>>())).collect::<BTreeMap<_, _>>();
        json_response(StatusCode::OK, json!(groups))
    }
    pub(super) async fn reset_quota(&self, request: Request<Body>) -> Response<Body> {
        let body = match json_body(request).await {
            Ok(body) => body,
            Err(response) => return response,
        };
        let index = body["auth_index"].as_str().unwrap_or("").trim();
        if index.is_empty() {
            return error(StatusCode::BAD_REQUEST, "auth_index is required");
        }
        let Some(auth) = self.lookup("", index) else {
            return error(StatusCode::NOT_FOUND, "auth not found");
        };
        match self.application.management_reset_quota(&auth.id).await {
            Ok(Some(models)) => json_response(
                StatusCode::OK,
                json!({"status":"ok","auth_index":auth.auth_index,"models":models}),
            ),
            Ok(None) => error(StatusCode::NOT_FOUND, "auth not found"),
            Err(_) => error(StatusCode::INTERNAL_SERVER_ERROR, "failed to reset quota"),
        }
    }
}
fn list_name(auth: &CredentialSnapshot) -> &str {
    let name = auth.file_name.trim();
    if name.is_empty() {
        auth.id.trim()
    } else {
        name
    }
}

fn virtual_error() -> &'static str {
    "plugin virtual auth cannot be modified directly; edit or delete the source auth file"
}
fn virtual_source_target(name: &str, auth: &CredentialSnapshot) -> bool {
    let source = attr(auth, "virtual_source");
    source.is_empty()
        || Path::new(source)
            .file_name()
            .is_some_and(|file| file.to_string_lossy().eq_ignore_ascii_case(name))
}
fn canonical(key: &str) -> &str {
    match key {
        "api-key" => "api_key",
        "base-url" => "base_url",
        "disable-cooling" => "disable_cooling",
        "excluded-models" => "excluded_models",
        "fingerprint-profile" => "fingerprint_profile",
        "model-aliases" => "model_aliases",
        "openapi-location" => "openapi_location",
        "openapi-models" => "openapi_models",
        "proxy-url" => "proxy_url",
        "request-retry" => "request_retry",
        "request-scoped-errors" => "request_scoped_errors",
        "tool-prefix-disabled" => "tool_prefix_disabled",
        _ => key,
    }
}
fn validate(value: &Value) -> Result<(), String> {
    if !value.is_object() {
        return Err("credential must be an object".into());
    }
    if let Some(value) = value
        .get("excluded_models")
        .filter(|value| !value.is_null())
    {
        if !value
            .as_array()
            .is_some_and(|items| items.iter().all(Value::is_string))
        {
            return Err("excluded_models must be a string array or null".into());
        }
    }
    if let Some(weight) = value.get("weight").filter(|value| !value.is_null()) {
        if weight
            .as_i64()
            .or_else(|| weight.as_str().and_then(|value| value.parse().ok()))
            .is_none_or(|value| value < 0 || value > i64::from(u32::MAX))
        {
            return Err("weight must be a non-negative integer".into());
        }
    }
    Ok(())
}
fn apply_patch(disk: &mut Value, patch: &Value) -> crate::runtime::Result<()> {
    normalize(disk);
    let mut fields = BTreeMap::<String, (&str, &Value)>::new();
    for (key, value) in patch
        .as_object()
        .ok_or_else(|| RuntimeError::Invalid("invalid request body".into()))?
    {
        let mut parts = key.split('.').map(str::trim).collect::<Vec<_>>();
        if parts.iter().any(|part| part.is_empty()) {
            return Err(RuntimeError::Invalid(format!("invalid field path: {key}")));
        }
        parts[0] = canonical(parts[0]);
        let path = parts.join(".");
        if let Some((prior, _)) = fields.get(&path) {
            if prior.split('.').next() == Some(parts[0]) {
                continue;
            }
            if key.split('.').next() != Some(parts[0]) {
                return Err(RuntimeError::Invalid(format!(
                    "auth file fields {prior:?} and {key:?} refer to the same field"
                )));
            }
        }
        fields.insert(path, (key, value));
    }
    for (path, (_, value)) in fields {
        let parts = path.split('.').collect::<Vec<_>>();
        if matches!(
            parts[0],
            "excluded_models" | "model_aliases" | "weight" | "request_retry"
        ) && parts.len() > 1
        {
            return Err(RuntimeError::Invalid(format!(
                "{} does not support nested fields",
                parts[0]
            )));
        }
        if path == "request_retry" {
            if !value.is_null() && value.as_i64().is_none() {
                return Err(RuntimeError::Invalid(
                    "request_retry must be an integer or null".into(),
                ));
            }
            if value.is_null() || value.as_i64().is_some_and(|value| value < 0) {
                disk.as_object_mut()
                    .expect("credential object")
                    .remove(&path);
            } else {
                disk[&path] = value.clone();
            }
            continue;
        }
        if path == "weight" {
            if value.is_null() {
                disk.as_object_mut()
                    .expect("credential object")
                    .remove(&path);
                continue;
            }
            if value.as_i64().is_none() {
                return Err(RuntimeError::Invalid("weight must be an integer".into()));
            }
        }
        if path == "model_aliases" {
            if value.is_null() {
                disk.as_object_mut()
                    .expect("credential object")
                    .remove("model_aliases");
            } else if let Some(entries) = value.as_array() {
                if !entries.iter().all(Value::is_object) {
                    return Err(RuntimeError::Invalid(
                        "model_aliases must be an object array or null".into(),
                    ));
                }
                let aliases: Vec<_> = entries
                    .iter()
                    .filter_map(|entry| {
                        let name = entry["name"].as_str()?.trim();
                        let alias = entry["alias"].as_str()?.trim();
                        (!name.is_empty() && !alias.is_empty() && name != alias).then(|| {
                            let mut entry = entry.clone();
                            entry["name"] = json!(name);
                            entry["alias"] = json!(alias);
                            entry
                        })
                    })
                    .collect();
                if aliases.is_empty() {
                    disk.as_object_mut()
                        .expect("credential object")
                        .remove("model_aliases");
                } else {
                    disk["model_aliases"] = json!(aliases);
                }
            } else {
                return Err(RuntimeError::Invalid(
                    "model_aliases must be an object array or null".into(),
                ));
            }
            continue;
        }
        if path == "headers"
            && value
                .as_object()
                .is_some_and(|object| object.values().all(Value::is_string))
        {
            let mut headers = disk["headers"].as_object().cloned().unwrap_or_default();
            for (key, value) in value.as_object().expect("object") {
                let key = key.trim();
                let value = value.as_str().expect("string").trim();
                if value.is_empty() {
                    headers.remove(key);
                } else if !key.is_empty() {
                    headers.insert(key.into(), json!(value));
                }
            }
            if headers.is_empty() {
                disk.as_object_mut().expect("object").remove("headers");
            } else {
                disk["headers"] = json!(headers);
            }
            continue;
        }
        let mut target = &mut *disk;
        for part in &parts[..parts.len() - 1] {
            if !target[*part].is_object() {
                target[*part] = json!({});
            }
            target = &mut target[*part];
        }
        target[parts[parts.len() - 1]] = value.clone();
    }
    validate(disk).map_err(RuntimeError::Invalid)
}
pub(super) fn siwc_eligible(auth: &CredentialSnapshot) -> bool {
    auth.provider.as_ref() == "codex"
        && attr(auth, "source_backend") == "file"
        && !attr(auth, "path").is_empty()
        && ["access_token", "refresh_token"]
            .iter()
            .all(|key| !meta(auth, key).trim().is_empty())
}
pub(super) fn use_siwc(auth: &CredentialSnapshot) -> bool {
    auth.metadata.get("use_siwc").is_some_and(|value| {
        value.as_bool() == Some(true)
            || value
                .as_str()
                .is_some_and(|value| matches!(value, "true" | "1" | "TRUE" | "True"))
    })
}
pub(super) fn siwc_status(auth: &CredentialSnapshot) -> &'static str {
    if !use_siwc(auth) {
        return "off";
    }
    let section = auth.metadata.get("siwc").unwrap_or(&Value::Null);
    let expiry = siwc_expiry(section, true);
    if section["access_token"]
        .as_str()
        .is_some_and(|value| !value.trim().is_empty())
        && expiry.is_some_and(|expiry| expiry > chrono::Utc::now())
    {
        "valid"
    } else {
        "invalid"
    }
}

fn jwt_claims(token: &str) -> Option<Value> {
    let mut parts = token.trim().split('.');
    parts.next()?;
    let payload = parts.next()?;
    parts.next()?;
    if parts.next().is_some() {
        return None;
    }
    let bytes = URL_SAFE_NO_PAD
        .decode(payload)
        .or_else(|_| URL_SAFE.decode(payload))
        .ok()?;
    serde_json::from_slice(&bytes).ok()
}

fn parse_time(value: &Value) -> Option<DateTime<Utc>> {
    if let Some(value) = value.as_str() {
        let value = value.trim();
        if let Ok(timestamp) = DateTime::parse_from_rfc3339(value) {
            return Some(timestamp.with_timezone(&Utc));
        }
        for format in ["%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M"] {
            if let Ok(timestamp) = chrono::NaiveDateTime::parse_from_str(value, format) {
                return Some(timestamp.and_utc());
            }
        }
    }
    let timestamp = value
        .as_i64()
        .or_else(|| value.as_f64().map(|value| value as i64))
        .or_else(|| value.as_str()?.trim().parse().ok())?;
    if timestamp <= 0 {
        return None;
    }
    if timestamp > 1_000_000_000_000 {
        DateTime::from_timestamp_millis(timestamp)
    } else {
        DateTime::from_timestamp(timestamp, 0)
    }
}

fn metadata_expiry(metadata: &Value) -> Option<DateTime<Utc>> {
    expiry_fields(|key| metadata.get(key))
}

fn expiry_fields<'a>(get: impl Fn(&str) -> Option<&'a Value>) -> Option<DateTime<Utc>> {
    [
        "expired",
        "expire",
        "expires_at",
        "expiresAt",
        "expiry",
        "expires",
    ]
    .iter()
    .find_map(|key| get(key).and_then(parse_time))
    .or_else(|| relative_expiry(&get, &["timestamp", "issued_at", "issuedAt"]))
    .or_else(|| {
        ["token", "Token"]
            .iter()
            .find_map(|key| get(key).and_then(metadata_expiry))
    })
}

fn relative_expiry<'a>(
    get: impl Fn(&str) -> Option<&'a Value>,
    timestamps: &[&str],
) -> Option<DateTime<Utc>> {
    let seconds = ["expires_in", "expiresIn"]
        .iter()
        .find_map(|key| {
            let value = get(key)?;
            value
                .as_i64()
                .or_else(|| value.as_f64().map(|seconds| seconds as i64))
                .or_else(|| value.as_str()?.trim().parse().ok())
        })
        .filter(|seconds| *seconds > 0)?;
    timestamps
        .iter()
        .find_map(|key| get(key).and_then(parse_time))?
        .checked_add_signed(chrono::Duration::try_seconds(seconds)?)
}

fn token_expiry(token: &str) -> Option<DateTime<Utc>> {
    jwt_claims(token)?.get("exp").and_then(parse_time)
}

fn siwc_expiry(section: &Value, real: bool) -> Option<DateTime<Utc>> {
    if real {
        ["expires_at", "expiresAt"]
            .iter()
            .find_map(|key| section.get(*key).and_then(parse_time))
            .or_else(|| {
                relative_expiry(
                    |key| section.get(key),
                    &[
                        "last_refresh",
                        "lastRefresh",
                        "timestamp",
                        "issued_at",
                        "issuedAt",
                    ],
                )
            })
            .or_else(|| section["access_token"].as_str().and_then(token_expiry))
    } else {
        metadata_expiry(section).or_else(|| section["access_token"].as_str().and_then(token_expiry))
    }
}

pub(super) fn recovery_fields(
    result: &mut Value,
    auth: &CredentialSnapshot,
    quota_blocked: bool,
    now: DateTime<Utc>,
) -> &'static str {
    let requires_sign_in = attr(auth, "requires_sign_in") == "true";
    let inference_verified = attr(auth, "inference_verified") == "true";
    let renewal_verified = attr(auth, "renewal_verified") == "true";
    let stage = if requires_sign_in {
        "sign_in_required"
    } else if quota_blocked {
        "quota_blocked"
    } else if renewal_verified {
        "renewal_verified"
    } else if inference_verified {
        "inference_verified"
    } else {
        "loaded"
    };
    let renewal = if requires_sign_in {
        let has_access = if auth.provider.trim().eq_ignore_ascii_case("codex") && use_siwc(auth) {
            auth.metadata
                .get("siwc")
                .and_then(|section| section["access_token"].as_str())
                .is_some_and(|token| !token.trim().is_empty())
        } else {
            ["access_token", "accessToken"]
                .iter()
                .any(|key| !meta(auth, key).trim().is_empty())
        };
        if !has_access || access_expiry(auth).is_some_and(|expiry| expiry <= now) {
            "expired_sign_in_required"
        } else {
            "sign_in_required"
        }
    } else if !attr(auth, "refresh_error_code").is_empty() {
        "retry_scheduled"
    } else if renewal_verified {
        "renewal_verified"
    } else {
        "awaiting_first_renewal"
    };
    result["recovery_stage"] = json!(stage);
    result["renewal_state"] = json!(renewal);
    result["requires_sign_in"] = json!(requires_sign_in);
    result["inference_verified"] = json!(inference_verified);
    result["renewal_verified"] = json!(renewal_verified);
    result["quota_blocked"] = json!(stage == "quota_blocked");
    stage
}

fn access_expiry(auth: &CredentialSnapshot) -> Option<DateTime<Utc>> {
    if auth.provider.trim().eq_ignore_ascii_case("codex") && use_siwc(auth) {
        let section = auth.metadata.get("siwc")?;
        let token = section["access_token"]
            .as_str()
            .filter(|token| !token.trim().is_empty())?;
        token_expiry(token)
            .or_else(|| siwc_expiry(section, true))
            .or_else(|| siwc_expiry(section, false))
    } else {
        let token = ["access_token", "accessToken"].iter().find_map(|key| {
            auth.metadata
                .get(*key)?
                .as_str()
                .filter(|token| !token.trim().is_empty())
        })?;
        token_expiry(token).or_else(|| expiry_fields(|key| auth.metadata.get(key)))
    }
}
