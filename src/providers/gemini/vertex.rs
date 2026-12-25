use super::*;

fn matching_config<'a>(config: &'a Value, credential: &CredentialSnapshot) -> Option<&'a Value> {
    let entries = config["vertex-api-key"].as_array()?;
    let key = credential
        .attributes
        .get("api_key")
        .map_or("", String::as_str)
        .trim();
    let base = credential
        .attributes
        .get("base_url")
        .map_or("", String::as_str)
        .trim();
    let matches = |entry: &&Value| {
        let entry_key = entry["api-key"].as_str().unwrap_or("").trim();
        let entry_base = entry["base-url"].as_str().unwrap_or("").trim();
        if !key.is_empty() && !base.is_empty() {
            entry_key.eq_ignore_ascii_case(key) && entry_base.eq_ignore_ascii_case(base)
        } else if !key.is_empty() {
            entry_key.eq_ignore_ascii_case(key)
                && (entry_base.is_empty() || entry_base.eq_ignore_ascii_case(base))
        } else {
            !base.is_empty() && entry_base.eq_ignore_ascii_case(base)
        }
    };
    credential
        .attributes
        .get("config_index")
        .and_then(|index| index.parse::<usize>().ok())
        .and_then(|index| entries.get(index))
        .filter(matches)
        .or_else(|| {
            entries.iter().find(|entry| {
                matches(entry)
                    && entry["prefix"]
                        .as_str()
                        .unwrap_or("")
                        .trim()
                        .eq_ignore_ascii_case(credential.prefix.trim())
                    && entry["proxy-url"]
                        .as_str()
                        .unwrap_or("")
                        .trim()
                        .eq_ignore_ascii_case(credential.proxy_url.trim())
            })
        })
        .or_else(|| entries.iter().find(matches))
        .or_else(|| {
            entries.iter().find(|entry| {
                !key.is_empty()
                    && entry["api-key"]
                        .as_str()
                        .unwrap_or("")
                        .trim()
                        .eq_ignore_ascii_case(key)
            })
        })
}

fn match_openapi_rules<'a>(
    rules: impl Iterator<Item = &'a Value> + Clone,
    model: &str,
    requested: &str,
    deduplicate: bool,
) -> Option<bool> {
    let exact = |value: &str, rule: &str| {
        !value.trim().is_empty()
            && !rule.trim().is_empty()
            && value.trim().eq_ignore_ascii_case(rule.trim())
    };
    let base = |value: &str, rule: &str| {
        !value.trim().is_empty()
            && !rule.trim().is_empty()
            && thinking::parse_suffix(rule.trim()).value.is_none()
            && thinking::parse_suffix(value.trim())
                .model
                .trim()
                .eq_ignore_ascii_case(thinking::parse_suffix(rule.trim()).model.trim())
    };
    let any = |value: &str, rule: &str| exact(value, rule) || base(value, rule);
    let target = if requested.is_empty() {
        model
    } else {
        requested
    };
    for pass in 0..4 {
        for (index, rule) in rules.clone().enumerate() {
            let name = rule["name"].as_str().unwrap_or("").trim();
            let alias = rule["alias"].as_str().unwrap_or("").trim();
            let setting = rule["openapi"].as_bool();
            let matched = if pass < 2 {
                let consistent =
                    name.is_empty() || model.is_empty() || any(model, alias) || any(model, name);
                consistent
                    && if pass == 0 {
                        exact(target, alias)
                    } else {
                        base(target, alias)
                    }
            } else {
                let allowed = alias.is_empty()
                    || alias.eq_ignore_ascii_case(name)
                    || requested.is_empty()
                    || any(requested, alias)
                    || any(requested, name);
                setting.is_some()
                    && allowed
                    && if pass == 2 {
                        exact(model, name) || exact(requested, name)
                    } else {
                        base(model, name) || base(requested, name)
                    }
            };
            if !matched {
                continue;
            }
            if deduplicate {
                let alias_rule = !alias.is_empty() && !alias.eq_ignore_ascii_case(name);
                if !alias_rule && setting.is_none() {
                    continue;
                }
                if rules.clone().take(index).any(|prior| {
                    let prior_name = prior["name"].as_str().unwrap_or("").trim();
                    let prior_alias = prior["alias"].as_str().unwrap_or("").trim();
                    if alias_rule {
                        !prior_alias.is_empty()
                            && !prior_alias.eq_ignore_ascii_case(prior_name)
                            && prior_alias.eq_ignore_ascii_case(alias)
                    } else {
                        (prior_alias.is_empty() || prior_alias.eq_ignore_ascii_case(prior_name))
                            && prior["openapi"].as_bool().is_some()
                            && prior_name.eq_ignore_ascii_case(name)
                    }
                }) {
                    continue;
                }
            }
            return setting;
        }
    }
    None
}

pub(super) fn openapi_enabled(
    config: &Value,
    credential: &CredentialSnapshot,
    model: &str,
    requested: &str,
) -> bool {
    if model.to_lowercase().contains("imagen") {
        return false;
    }
    let requested = requested.trim();
    let prefix = if credential.prefix.trim().is_empty() {
        credential
            .attributes
            .get("prefix")
            .map_or("", String::as_str)
    } else {
        &credential.prefix
    }
    .trim()
    .trim_matches('/');
    let requested = requested
        .get(..prefix.len() + 1)
        .filter(|head| {
            !prefix.is_empty()
                && head
                    .strip_suffix('/')
                    .is_some_and(|head| head.eq_ignore_ascii_case(prefix))
        })
        .map_or(requested, |_| requested[prefix.len() + 1..].trim());
    let entry = matching_config(config, credential);
    if let Some(setting) = match_openapi_rules(
        entry
            .and_then(|entry| entry["models"].as_array())
            .into_iter()
            .flatten(),
        model,
        requested,
        false,
    ) {
        return setting;
    }
    let kind = [
        credential.attributes.get("auth_kind").map(String::as_str),
        credential.metadata.get("auth_kind").and_then(Value::as_str),
    ]
    .into_iter()
    .flatten()
    .find_map(|kind| {
        let kind = kind.trim();
        if kind.eq_ignore_ascii_case("oauth") || kind.eq_ignore_ascii_case("oauth2") {
            Some(true)
        } else if ["apikey", "api_key", "api-key"]
            .iter()
            .any(|alias| kind.eq_ignore_ascii_case(alias))
        {
            Some(false)
        } else {
            None
        }
    });
    let oauth = credential
        .metadata
        .get("service_account")
        .and_then(Value::as_object)
        .is_some_and(|sa| !sa.is_empty())
        || kind.unwrap_or_else(|| {
            credential
                .attributes
                .get("api_key")
                .is_none_or(|key| key.trim().is_empty())
        });
    let attribute_rules = credential
        .attributes
        .get("vertex_model_openapi")
        .and_then(|rules| serde_json::from_str::<Value>(rules).ok());
    let oauth_attribute_rules = oauth
        .then(|| credential.attributes.get("model_aliases"))
        .flatten()
        .and_then(|rules| serde_json::from_str::<Value>(rules).ok());
    let rules = [
        credential.metadata.get("model_aliases"),
        credential.metadata.get("model-aliases"),
        credential.metadata.get("models"),
        attribute_rules.as_ref(),
        oauth_attribute_rules.as_ref(),
        oauth
            .then(|| config.pointer("/oauth-model-alias/vertex"))
            .flatten(),
    ]
    .into_iter()
    .flatten()
    .flat_map(|rules| rules.as_array().into_iter().flatten());
    if let Some(setting) = match_openapi_rules(rules, model, requested, true) {
        return setting;
    }
    if oauth {
        if let Some(setting) = match_openapi_rules(
            config
                .pointer("/oauth-settings/vertex")
                .and_then(Value::as_array)
                .into_iter()
                .flatten(),
            model,
            requested,
            false,
        ) {
            return setting;
        }
    }
    for value in [
        credential.attributes.get("openapi").map(String::as_str),
        credential.metadata.get("openapi").and_then(Value::as_str),
    ]
    .into_iter()
    .flatten()
    {
        let value = value.trim();
        if value.eq_ignore_ascii_case("true") || value == "1" {
            return true;
        }
        if value.eq_ignore_ascii_case("false") || value == "0" {
            return false;
        }
    }
    if let Some(setting) = credential
        .metadata
        .get("openapi")
        .and_then(Value::as_bool)
        .or_else(|| entry.and_then(|entry| entry["openapi"].as_bool()))
    {
        return setting;
    }
    let model = model.strip_prefix("publishers/").unwrap_or(model);
    model.split_once('/').is_some_and(|(publisher, tail)| {
        !matches!(
            publisher.to_ascii_lowercase().as_str(),
            "google" | "models" | "publishers"
        ) && !tail.trim_start_matches("models/").contains('/')
    })
}
pub(crate) fn normalize_model(model: &str) -> String {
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
        let compatible = crate::providers::openai::OpenAiCompatProvider::new(
            credential.provider.clone(),
            self.transport.clone(),
            None,
            self.config.clone(),
            self.catalogs.clone(),
            self.home.clone(),
        );
        // OpenAPI counting is entirely local, including for incomplete service accounts.
        if request.operation.as_ref() == "count_tokens" {
            request.stream = false;
            return compatible
                .prepare_with_credentials(request, credential, context, cancel, None)
                .await;
        }
        let service = credential
            .metadata
            .get("service_account")
            .is_some_and(Value::is_object);
        let key = vertex_api_key(&credential);
        let sa = key.is_empty() || service;
        let base = base_url(&credential, "");
        let configured_location = ["openapi_location", "openapi-location"]
            .into_iter()
            .filter_map(|key| credential.attributes.get(key).map(String::as_str))
            .chain(
                ["openapi_location", "openapi-location"]
                    .into_iter()
                    .filter_map(|key| credential.metadata.get(key).and_then(Value::as_str)),
            )
            .map(str::trim)
            .find(|location| !location.is_empty())
            .or_else(|| {
                matching_config(&self.config, &credential)
                    .and_then(|entry| entry["openapi-location"].as_str())
                    .map(str::trim)
                    .filter(|location| !location.is_empty())
            });
        let mut location = configured_location.unwrap_or_else(|| {
            if sa {
                metadata_text(&credential, "location").unwrap_or("global")
            } else {
                credential
                    .attributes
                    .get("location")
                    .map(String::as_str)
                    .map(str::trim)
                    .filter(|location| !location.is_empty())
                    .or_else(|| metadata_text(&credential, "location"))
                    .unwrap_or("global")
            }
        });
        if base.contains("/locations/") && configured_location.is_none() {
            location = "";
        }
        let bearer = if sa {
            self.vertex_access_token(&credential, cancel.clone())
                .await?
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
        compatible
            .prepare_with_credentials(
                request,
                credential,
                context,
                cancel,
                Some((&endpoint, &bearer)),
            )
            .await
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
        if let Ok(mut url) = url::Url::parse(&base) {
            if url.host_str().is_some_and(|host| {
                host.eq_ignore_ascii_case("aiplatform.googleapis.com")
                    || host.ends_with("-aiplatform.googleapis.com")
                    || host.ends_with(".aiplatform.googleapis.com")
                    || host
                        .strip_prefix("aiplatform.")
                        .and_then(|host| host.strip_suffix(".rep.googleapis.com"))
                        .is_some_and(|region| !region.is_empty() && !region.contains('.'))
            }) {
                let target = url::Url::parse(&vertex_base_url(location))
                    .map_err(|error| failure(StatusCode::BAD_REQUEST, error.to_string()))?;
                url.set_scheme(target.scheme()).map_err(|()| {
                    failure(StatusCode::BAD_REQUEST, "invalid Vertex endpoint scheme")
                })?;
                url.set_host(target.host_str())
                    .map_err(|error| failure(StatusCode::BAD_REQUEST, error.to_string()))?;
                url.set_port(None).map_err(|()| {
                    failure(StatusCode::BAD_REQUEST, "invalid Vertex endpoint port")
                })?;
                base = url.into();
            }
        }
    }
    Ok(format!("{base}/chat/completions"))
}
