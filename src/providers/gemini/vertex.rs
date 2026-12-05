use super::*;

pub(super) fn openapi_enabled(
    config: &Value,
    credential: &CredentialSnapshot,
    model: &str,
    requested: &str,
) -> bool {
    if model.to_lowercase().contains("imagen") {
        return false;
    }
    for rules in [
        credential.metadata.get("model_aliases"),
        credential.metadata.get("model-aliases"),
        credential.metadata.get("models"),
        config.pointer("/oauth-model-alias/vertex"),
        config.pointer("/oauth-settings/vertex"),
    ] {
        for rule in rules.and_then(Value::as_array).into_iter().flatten() {
            if ["name", "alias"].iter().any(|key| {
                rule[*key]
                    .as_str()
                    .is_some_and(|name| name == model || name == requested)
            }) {
                if let Some(value) = rule.get("openapi").and_then(Value::as_bool) {
                    return value;
                }
            }
        }
    }
    for key in ["openapi", "open-api", "vertex_openapi"] {
        if let Some(value) = credential
            .attributes
            .get(key)
            .and_then(|s| s.parse::<bool>().ok())
            .or_else(|| credential.metadata.get(key).and_then(Value::as_bool))
        {
            return value;
        }
    }
    let model = model.strip_prefix("publishers/").unwrap_or(model);
    model.split_once('/').is_some_and(|(publisher, tail)| {
        !matches!(
            publisher.to_ascii_lowercase().as_str(),
            "google" | "models" | "publishers"
        ) && !tail.trim_start_matches("models/").contains('/')
    })
}
pub(super) fn normalize_model(model: &str) -> String {
    if let Some(rest) = model.strip_prefix("publishers/") {
        if let Some((publisher, model)) = rest.split_once("/models/") {
            return format!("{}/{model}", publisher.to_lowercase());
        }
    }
    if let Some(model) = model.strip_prefix("models/") {
        return format!("google/{model}");
    }
    if model.contains('/') {
        model.to_owned()
    } else {
        format!("google/{model}")
    }
}
impl GeminiProvider {
    pub(super) async fn prepare_openapi(
        &self,
        mut request: ExecutionRequest,
        credential: Arc<CredentialSnapshot>,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> Result<PreparedExecution, ExecutionError> {
        request.model = normalize_model(&request.model).into();
        let service = credential
            .metadata
            .get("service_account")
            .is_some_and(Value::is_object);
        let key = vertex_api_key(&credential);
        let sa = key.is_empty() || service;
        let base = base_url(&credential, "");
        let mut location = metadata_text(&credential, "openapi_location")
            .or_else(|| metadata_text(&credential, "openapi-location"))
            .or_else(|| metadata_text(&credential, "location"))
            .unwrap_or(if sa { "global" } else { "" });
        if base.contains("/locations/") && metadata_text(&credential, "openapi_location").is_none()
        {
            location = "";
        }
        let bearer = if sa {
            self.vertex_access_token(&credential, cancel).await?
        } else {
            if url::Url::parse(base)
                .ok()
                .and_then(|u| u.host_str().map(str::to_owned))
                .is_some_and(|host| {
                    host == "aiplatform.googleapis.com"
                        || host.ends_with("-aiplatform.googleapis.com")
                        || host.ends_with(".rep.googleapis.com")
                })
            {
                return Err(failure(
                    StatusCode::BAD_REQUEST,
                    "vertex endpoints/openapi on aiplatform.googleapis.com requires service account credentials",
                ));
            }
            key.to_owned()
        };
        let project = metadata_text(&credential, "project_id")
            .or_else(|| metadata_text(&credential, "project"))
            .unwrap_or("");
        if sa && project.is_empty() {
            return Err(failure(
                StatusCode::UNAUTHORIZED,
                "vertex executor: missing project_id in credentials",
            ));
        }
        let endpoint = openapi_endpoint(base, project, location, sa)?;
        crate::providers::openai::prepare_compatible_request(
            request, credential, context, &endpoint, &bearer,
        )
    }
}
pub fn openapi_endpoint(
    base: &str,
    project: &str,
    location: &str,
    service: bool,
) -> Result<String, ExecutionError> {
    let loc = if location.is_empty() {
        "global"
    } else {
        location
    };
    let mut base = if base.is_empty() {
        vertex_base_url(loc)
    } else {
        base.trim_end_matches('/').to_owned()
    };
    if let Some((prefix, _)) = base.split_once("/publishers/") {
        base = prefix.to_owned();
    }
    if !base.ends_with("/endpoints/openapi") {
        if base.contains("/projects/") && base.contains("/locations/") {
            base.push_str("/endpoints/openapi");
        } else {
            if !url::Url::parse(&base)
                .ok()
                .is_some_and(|u| u.path().split('/').any(api_version_suffix))
            {
                base.push_str("/v1");
            }
            if service || !project.is_empty() {
                base.push_str(&format!("/projects/{project}/locations/{loc}"));
            }
            base.push_str("/endpoints/openapi");
        }
    }
    if !location.is_empty() {
        if let Some(start) = base.find("/locations/") {
            let start = start + "/locations/".len();
            let end = base[start..]
                .find('/')
                .map_or(base.len(), |end| start + end);
            base.replace_range(start..end, location);
        }
    }
    Ok(format!("{base}/chat/completions"))
}
