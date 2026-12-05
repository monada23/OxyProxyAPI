use super::*;
use crate::runtime::RuntimeError;
use futures_util::{StreamExt, stream};

impl AuthOperations {
    pub(super) fn list(&self, request: &Request<Body>) -> Response<Body> {
        let q = query(request);
        let pagination = q.contains_key("page") || q.contains_key("page_size");
        let parse = |key: &str, default: usize| {
            q.get(key).map_or(Ok(default), |value| {
                value
                    .trim()
                    .parse::<usize>()
                    .ok()
                    .filter(|value| *value > 0)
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
            (name.is_empty() || auth.id.as_ref() == name || auth.file_name.as_ref() == name)
                && (index.is_empty() || auth.auth_index.as_ref() == index)
        });
        auths.sort_by(|a, b| {
            let a = if a.file_name.is_empty() {
                &a.id
            } else {
                &a.file_name
            };
            let b = if b.file_name.is_empty() {
                &b.id
            } else {
                &b.file_name
            };
            a.to_lowercase()
                .cmp(&b.to_lowercase())
                .then_with(|| a.cmp(b))
        });
        let mut files = auths
            .iter()
            .filter_map(|auth| self.entry(auth, v8))
            .collect::<Vec<_>>();
        let total = files.len();
        let mut result = json!({"observed_at":chrono::Utc::now(),"files":[]});
        if pagination {
            let start = page.saturating_sub(1).saturating_mul(size).min(total);
            let end = start.saturating_add(size).min(total);
            result["files"] = json!(files.drain(start..end).collect::<Vec<_>>());
            result["total"] = json!(total);
            result["page"] = json!(page);
            result["page_size"] = json!(size);
            result["has_more"] = json!(end < total);
        } else {
            result["files"] = json!(files);
        }
        json_response(StatusCode::OK, result)
    }
    pub(super) fn entry(&self, auth: &CredentialSnapshot, v8: bool) -> Option<Value> {
        let runtime_only = attr(auth, "runtime_only") == "true"
            || attr(auth, "source").starts_with("config:")
            || auth.file_name.is_empty();
        if runtime_only && auth.disabled {
            return None;
        }
        let path = attr(auth, "path");
        if path.is_empty() && !runtime_only {
            return None;
        }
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
        let mut result = json!({"id":auth.id,"auth_index":auth.auth_index,"name":name,"type":auth.provider,"provider":auth.provider,"label":auth.label,"status":if observation.unavailable && !auth.disabled {"error"} else {&auth.status},"status_message":attr(auth,"status_message"),"disabled":auth.disabled,"unavailable":observation.unavailable || auth.unavailable,"runtime_only":runtime_only,"source":"memory","size":0,"success":observation.success,"failed":observation.failed,"recent_requests":observation.recent_requests,"quota":observation.quota,"cooldowns":observation.cooldowns});
        if !observation.model_quotas.is_empty() {
            result["model_quotas"] = json!(observation.model_quotas);
        }
        if let Some(retry) = observation.next_retry_after {
            result["next_retry_after"] = json!(retry);
        }
        if !path.is_empty() {
            result["path"] = json!(path);
            if let Ok(info) = std::fs::metadata(path) {
                result["source"] = json!("file");
                result["size"] = json!(info.len());
                if let Ok(time) = info.modified() {
                    result["modtime"] = json!(chrono::DateTime::<chrono::Utc>::from(time));
                }
            } else if auth.disabled && !runtime_only {
                return None;
            }
        }
        for key in ["email", "project_id", "note", "last_refresh"] {
            let value = meta(auth, key);
            if !value.trim().is_empty() {
                result[key] = json!(value.trim());
            }
        }
        if !meta(auth, "email").is_empty() {
            result["account_type"] = json!("oauth");
            result["account"] = json!(meta(auth, "email"));
        }
        if auth.metadata.contains_key("priority") {
            result["priority"] = json!(auth.priority);
        }
        if auth.metadata.contains_key("weight") {
            result["weight"] = json!(auth.weight);
        }
        for key in ["websockets", "request_retry"] {
            if let Some(value) = auth.metadata.get(key) {
                result[key] = value.clone();
            }
        }
        if v8 {
            for key in [
                "oauth_provider",
                "organization_type",
                "rate_limit_tier",
                "tos_appeal_url",
                "tos_appeal_url_text",
            ] {
                if !meta(auth, key).is_empty() {
                    result[key] = json!(meta(auth, key));
                }
            }
            result["requires_sign_in"] = json!(attr(auth, "requires_sign_in") == "true");
            result["adopted"] = json!(auth.credential_version > 0);
            result["inference_verified"] = json!(attr(auth, "inference_verified") == "true");
            result["renewal_verified"] = json!(attr(auth, "renewal_verified") == "true");
            let stage = if attr(auth, "requires_sign_in") == "true" {
                "sign_in_required"
            } else if observation.quota_blocked {
                "quota_blocked"
            } else if attr(auth, "renewal_verified") == "true" {
                "renewal_verified"
            } else if attr(auth, "inference_verified") == "true" {
                "inference_verified"
            } else {
                "loaded"
            };
            result["recovery_stage"] = json!(stage);
            result["renewal_state"] = json!(if attr(auth, "requires_sign_in") == "true" {
                "sign_in_required"
            } else if attr(auth, "renewal_verified") == "true" {
                "renewal_verified"
            } else {
                "awaiting_first_renewal"
            });
            result["quota_blocked"] = json!(stage == "quota_blocked");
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
            }
        } else if let Some(probe) = auth.metadata.get("quota_probe") {
            result["supports_quota"] = json!(true);
            result["quota_probe"] = probe.clone();
        }
        Some(result)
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
            let result = self.remove_file(&name).await;
            match result {
                Ok(()) => deleted.push(name),
                Err((status, message)) => {
                    if count == 1 && !all {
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
    async fn remove_file(&self, name: &str) -> Result<(), (StatusCode, String)> {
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
        self.credentials()
            .remove_management_authoritative(name)
            .await
            .map_err(|err| (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()))?;
        self.application.reload().await.map_err(|_| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "post-auth persist hook failed".into(),
            )
        })
    }
    pub(super) async fn patch(&self, status: bool, request: Request<Body>) -> Response<Body> {
        let mut value = match json_body(request).await {
            Ok(value) => value,
            Err(response) => return response,
        };
        let Some(name) = value["name"]
            .as_str()
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .map(str::to_owned)
        else {
            return error(StatusCode::BAD_REQUEST, "name is required");
        };
        let index = value["auth_index"].as_str().unwrap_or("");
        let Some(auth) = self.lookup(&name, if status { index } else { "" }) else {
            return error(StatusCode::NOT_FOUND, "auth file not found");
        };
        if status {
            let Some(disabled) = value["disabled"].as_bool() else {
                return error(StatusCode::BAD_REQUEST, "disabled is required");
            };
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
            if !virtual_source_target(&name, &auth) {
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
            .or_else(|| q.get("auth_index").map(String::as_str))
            .unwrap_or("");
        if all {
            let auths = self
                .application
                .scheduler
                .credentials()
                .into_iter()
                .filter(|auth| {
                    !auth.disabled
                        && (!meta(auth, "refresh_token").is_empty()
                            || !attr(auth, "virtual_source").is_empty())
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
                    Err(err) => json!({"id":auth.id,"success":false,"error":err.message}),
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
            Ok(auth) => json_response(
                StatusCode::OK,
                json!({"ok":true,"auth":if v8{self.entry(&auth,true).unwrap_or(Value::Null)}else{serde_json::to_value(auth.as_ref()).expect("auth snapshot")}}),
            ),
            Err(err) => error(StatusCode::INTERNAL_SERVER_ERROR, &err.message),
        }
    }
    pub(super) async fn verify(&self, request: Request<Body>) -> Response<Body> {
        let q = query(&request);
        let body = match json_body(request).await {
            Ok(body) => body,
            Err(response) => return response,
        };
        let get = |key: &str| {
            q.get(key)
                .map(String::as_str)
                .filter(|value| !value.is_empty())
                .or_else(|| body[key].as_str())
                .unwrap_or("")
                .trim()
        };
        let name = [get("name"), get("target_auth_id"), get("auth_id")]
            .into_iter()
            .find(|value| !value.is_empty())
            .unwrap_or("");
        let index = get("auth_index");
        if name.is_empty() && index.is_empty() {
            return error(StatusCode::BAD_REQUEST, "name or auth_index is required");
        }
        let Some(auth) = self.lookup(name, index) else {
            return error(StatusCode::NOT_FOUND, "auth file not found");
        };
        match self
            .application
            .coordinator
            .management_verify(&auth.id, get("model"), CancellationToken::new())
            .await
        {
            Ok(auth) => json_response(
                StatusCode::OK,
                json!({"status":"ok","verified":true,"inference_verified":true,"credential":self.entry(&auth,true)}),
            ),
            Err(err) => json_response(
                err.status,
                json!({"status":"error","verified":false,"error":err.message,"credential":self.entry(&auth,true)}),
            ),
        }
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
            if key.is_empty() || attr(&auth, "auth_kind") == "oauth" {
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
fn normalize(value: &mut Value) {
    if let Some(object) = value.as_object_mut() {
        let keys = object
            .keys()
            .filter(|key| canonical(key) != key.as_str())
            .cloned()
            .collect::<Vec<_>>();
        for key in keys {
            let value = object.remove(&key).expect("existing key");
            object.entry(canonical(&key).to_owned()).or_insert(value);
        }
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
        if path == "model_aliases"
            && !value.is_null()
            && !value
                .as_array()
                .is_some_and(|items| items.iter().all(Value::is_object))
        {
            return Err(RuntimeError::Invalid(
                "model_aliases must be an object array or null".into(),
            ));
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
    let expiry = section["expires_at"]
        .as_str()
        .or_else(|| section["expired"].as_str())
        .and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok());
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
