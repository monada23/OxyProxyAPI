use super::*;
use catalog::CatalogSnapshot;

fn field<'a>(value: &'a Value, camel: &str, snake: &str) -> Result<&'a Value, ExecutionError> {
    match (
        value.get(camel).filter(|v| !v.is_null()),
        value.get(snake).filter(|v| !v.is_null()),
    ) {
        (Some(a), Some(b)) if a != b => Err(invalid("conflicting protobuf aliases")),
        (Some(a), _) | (_, Some(a)) => Ok(a),
        _ => Ok(&Value::Null),
    }
}
fn invalid(message: &str) -> ExecutionError {
    failure(
        StatusCode::BAD_GATEWAY,
        format!("aicode fetchConfig: {message}"),
    )
}
fn array(value: &Value) -> Result<&[Value], ExecutionError> {
    if value.is_null() {
        return Ok(&[]);
    }
    value
        .as_array()
        .map(Vec::as_slice)
        .filter(|items| items.len() <= 1024)
        .ok_or_else(|| invalid("invalid list"))
}
fn model_id(value: &Value) -> Result<&str, ExecutionError> {
    let id = field(value, "modelId", "model_id")?
        .as_str()
        .unwrap_or("")
        .trim();
    Ok(id.strip_prefix("models/").unwrap_or(id))
}
fn model_enum(value: &Value) -> bool {
    value.as_str().is_some_and(|name| {
        name.starts_with("MODEL_")
            && name != "MODEL_UNSPECIFIED"
            && name.len() > 6
            && name.len() <= 256
            && name
                .bytes()
                .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == b'_')
    })
}
impl CatalogSnapshot {
    pub fn merge_aicode_config(&mut self, value: &Value) -> Result<(), ExecutionError> {
        if !value.is_object() {
            return Err(invalid("invalid object"));
        }
        let experiments = field(value, "experimentConfig", "experiment_config")?;
        if !experiments.is_null() && !experiments.is_object() {
            return Err(invalid("invalid experimentConfig"));
        }
        let mut flags = BTreeMap::new();
        for flag in array(field(experiments, "experimentFlags", "experiment_flags")?)? {
            if !flag.is_object() {
                return Err(invalid("invalid experiment flag"));
            }
            let name = flag
                .get("name")
                .and_then(Value::as_str)
                .ok_or_else(|| invalid("invalid flag name"))?
                .trim();
            let boolean = field(flag, "boolValue", "bool_value")?;
            let string = field(flag, "stringValue", "string_value")?;
            if !boolean.is_null() && !boolean.is_boolean() && !boolean.is_string()
                || !string.is_null() && !string.is_string()
            {
                return Err(invalid("invalid experiment flag value"));
            }
            let boolean =
                boolean
                    .as_bool()
                    .or_else(|| match boolean.as_str().or_else(|| string.as_str()) {
                        Some("true") => Some(true),
                        Some("false") => Some(false),
                        _ => None,
                    });
            if let Some(boolean) = boolean.filter(|_| !name.is_empty()) {
                if flags
                    .insert(name.to_owned(), boolean)
                    .is_some_and(|old| old != boolean)
                {
                    return Err(invalid("contradictory experiment flag"));
                }
            }
        }
        let surface = field(value, "agySurfaceConfig", "agy_surface_config")?;
        let experiences = array(field(
            value,
            "availableExperiences",
            "available_experiences",
        )?)?;
        let models = array(field(value, "availableModels", "available_models")?)?;
        if !surface.as_object().is_some_and(|s| !s.is_empty()) {
            return Err(invalid("missing agySurfaceConfig"));
        }
        if experiences.is_empty() {
            return Err(invalid("no availableExperiences"));
        }
        let agents = field(surface, "agentExperiences", "agent_experiences")?;
        let mut names: std::collections::BTreeSet<&str> =
            array(field(agents, "experienceNames", "experience_names")?)?
                .iter()
                .map(|v| v.as_str().ok_or_else(|| invalid("invalid experience name")))
                .collect::<Result<_, _>>()?;
        if let Some(default) = field(agents, "defaultExperience", "default_experience")?.as_str() {
            names.insert(default.trim());
        }
        let mut denied = std::collections::BTreeSet::new();
        for model in models
            .iter()
            .chain(experiences.iter().filter_map(|e| e.get("model")))
        {
            if !model.is_object() {
                return Err(invalid("invalid model"));
            }
            if model["disabled"] == true || model["unavailable"] == true {
                denied.insert(model_id(model)?.to_owned());
            }
        }
        for exp in experiences {
            let cfg = field(exp, "surfaceConfig", "surface_config")?;
            if cfg["disabled"] == true {
                denied.insert(model_id(&exp["model"])?.to_owned());
            }
        }
        let valid = experiences.iter().any(|exp| {
            let Ok(cfg) = field(exp, "surfaceConfig", "surface_config") else {
                return false;
            };
            let Ok(id) = model_id(&exp["model"]) else {
                return false;
            };
            cfg.is_object()
                && cfg["disabled"] != true
                && !denied.contains(id)
                && exp["name"]
                    .as_str()
                    .is_some_and(|name| names.contains(name.trim()))
                && field(cfg, "clientModelEnumName", "client_model_enum_name").is_ok_and(model_enum)
        });
        if !valid {
            return Err(invalid(
                "no enabled agent experiences with a valid model enum",
            ));
        }
        let mut next = self.clone();
        for id in &denied {
            next.models.remove(id);
            next.descriptors.remove(id);
            next.aicode_experiences.remove(id);
            next.adaptive_thinking_model_ids.remove(id);
            next.thought_circulation_model_ids.remove(id);
            next.deferred_tool_loading_model_ids.remove(id);
            next.mid_conversation_developer_instructions_model_ids
                .remove(id);
            next.model_thinking_levels.remove(id);
        }
        next.aicode_experiences.clear();
        for (model, cfg, experience) in
            models
                .iter()
                .map(|model| (model, model, ""))
                .chain(experiences.iter().map(|exp| {
                    (
                        &exp["model"],
                        exp.get("surfaceConfig")
                            .or_else(|| exp.get("surface_config"))
                            .unwrap_or(&Value::Null),
                        exp["name"].as_str().unwrap_or(""),
                    )
                }))
        {
            let id = model_id(model)?;
            if id.is_empty() || id.len() > 256 || denied.contains(id) {
                continue;
            }
            next.descriptors
                .entry(id.to_owned())
                .or_insert_with(|| model.clone());
            let model_enum = field(cfg, "clientModelEnumName", "client_model_enum_name")?
                .as_str()
                .unwrap_or("");
            if !model_enum.is_empty() {
                next.models
                    .entry(id.to_owned())
                    .or_insert_with(|| model_enum.to_owned());
            }
            if !experience.is_empty() {
                next.aicode_experiences
                    .insert(id.to_owned(), experience.to_owned());
                if !model_enum.is_empty() {
                    next.aicode_experiences
                        .insert(model_enum.to_ascii_lowercase(), experience.to_owned());
                }
            }
            for (camel, snake, set) in [
                (
                    "supportsAdaptiveThinking",
                    "supports_adaptive_thinking",
                    &mut next.adaptive_thinking_model_ids,
                ),
                (
                    "supportsThoughtCirculation",
                    "supports_thought_circulation",
                    &mut next.thought_circulation_model_ids,
                ),
                (
                    "supportsDeferredToolLoading",
                    "supports_deferred_tool_loading",
                    &mut next.deferred_tool_loading_model_ids,
                ),
                (
                    "supportsMidConversationDeveloperInstructions",
                    "supports_mid_conversation_developer_instructions",
                    &mut next.mid_conversation_developer_instructions_model_ids,
                ),
            ] {
                if field(model, camel, snake)?.as_bool() == Some(true) {
                    set.insert(id.to_owned());
                }
            }
            let generation = field(model, "generationConfig", "generation_config")?;
            if let Some(level) = field(generation, "thinkingLevel", "thinking_level")?.as_str() {
                next.model_thinking_levels
                    .insert(id.to_owned(), level.to_owned());
            }
        }
        next.aicode_experiment_flags = flags;
        next.aicode_flags_loaded = true;
        next.aicode_surface_config = Some(surface.clone());
        *self = next;
        Ok(())
    }
}
impl AntigravityProvider {
    pub(super) async fn probe_aicode(
        &self,
        credential: &CredentialSnapshot,
        snapshot: &mut CatalogSnapshot,
        cancel: &CancellationToken,
    ) -> Result<(), ExecutionError> {
        let mode = self
            .config
            .pointer("/antigravity/aicode-endpoint-mode")
            .and_then(Value::as_str)
            .unwrap_or("v1internal");
        if mode == "v1internal" || meta(credential, "refresh_token").is_empty() {
            return Ok(());
        }
        let explicit = std::env::var("AICODE_ENDPOINT_URL")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .or_else(|| {
                let value = meta(credential, "aicode_base_url");
                (!value.is_empty()).then(|| value.to_owned())
            });
        let mut base = explicit
            .clone()
            .unwrap_or_else(|| "https://aicode.googleapis.com".into());
        let mut bearer = self.aicode_token(credential, cancel).await?;
        let mut refreshed = false;
        let config = loop {
            match self
                .aicode_control(credential, &base, "fetchConfig", &bearer, cancel)
                .await
            {
                Ok(value) => break value,
                Err(error) if error.status == StatusCode::UNAUTHORIZED && !refreshed => {
                    refreshed = true;
                    self.aicode_tokens
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .retain(|_, (_, token)| token != &bearer);
                    let next = self.aicode_token(credential, cancel).await?;
                    if next == bearer {
                        return Err(error);
                    }
                    bearer = next;
                }
                Err(error) => return Err(error),
            }
        };
        let mut next = snapshot.clone();
        next.merge_aicode_config(&config)?;
        if explicit.is_none()
            && next
                .aicode_experiment_flags
                .get("use-aicode-preprod-endpoint")
                == Some(&true)
        {
            base = "https://preprod-aicode.sandbox.googleapis.com".into();
            let config = self
                .aicode_control(credential, &base, "fetchConfig", &bearer, cancel)
                .await?;
            next = snapshot.clone();
            next.merge_aicode_config(&config)?;
            if next
                .aicode_experiment_flags
                .get("use-aicode-preprod-endpoint")
                != Some(&true)
            {
                return Err(invalid("contradictory prod/preprod flag state"));
            }
        }
        if mode == "v1alpha"
            || next
                .aicode_experiment_flags
                .get("use-aicode-fetch-licenses")
                == Some(&true)
        {
            match self
                .aicode_control(credential, &base, "fetchLicenses", &bearer, cancel)
                .await
            {
                Ok(value) => {
                    let tier = array(&value["licenses"])?
                        .iter()
                        .filter_map(|v| {
                            v.get("userTier")
                                .or_else(|| v.get("user_tier"))
                                .and_then(Value::as_str)
                        })
                        .find(|v| !v.trim().is_empty())
                        .or_else(|| {
                            value
                                .get("userTier")
                                .or_else(|| value.get("user_tier"))
                                .and_then(Value::as_str)
                        });
                    if let Some(tier) = tier {
                        next.aicode_user_tier = tier.trim().to_owned();
                        next.aicode_user_tier_endpoint = base.clone();
                    }
                }
                Err(error) if matches!(error.status.as_u16(), 401 | 403 | 429) => {
                    return Err(error);
                }
                Err(_) => {}
            }
        }
        next.aicode_endpoint = base;
        *snapshot = next;
        Ok(())
    }
    async fn aicode_control(
        &self,
        credential: &CredentialSnapshot,
        base: &str,
        action: &str,
        bearer: &str,
        cancel: &CancellationToken,
    ) -> Result<Value, ExecutionError> {
        let request = PreparedRequest {
            method: Method::GET,
            url: url::Url::parse(&format!("{}/v1alpha:{action}", base.trim_end_matches('/')))
                .map_err(|e| invalid(&e.to_string()))?,
            headers: auth_headers(bearer)?,
            body: Bytes::new(),
            proxy_override: None,
        };
        let response = self.send(&request, credential, cancel).await?;
        let status = response.status;
        let headers = response.headers;
        let body = bounded(response.body, cancel, 2 << 20).await?;
        if !status.is_success() {
            return Err(upstream_error(status, headers, body));
        }
        let value = serde_json::from_slice(&body).map_err(|e| invalid(&e.to_string()))?;
        if let Some(error) = rpc_error(&value, &headers) {
            return Err(error);
        }
        Ok(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn config_publication_matches_pinned_go() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/compat/gemini/aicode-config.json"
        ))
        .unwrap();
        for case in fixture["cases"].as_array().unwrap() {
            let mut snapshot = CatalogSnapshot::default();
            let result = snapshot.merge_aicode_config(&case["input"]);
            assert_eq!(
                result.is_ok(),
                case["publish_ok"].as_bool().unwrap(),
                "{}",
                case["input"]
            );
            if result.is_ok() {
                assert_eq!(json!(snapshot.models), case["models"]);
                assert_eq!(json!(snapshot.aicode_experiences), case["experiences"]);
                assert_eq!(json!(snapshot.aicode_experiment_flags), case["flags"]);
            }
        }
    }
    #[tokio::test]
    async fn aicode_control_fetches_fixture_config_and_licenses_over_loopback() {
        use axum::{extract::State, routing::any, Router};
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/compat/gemini/aicode-config.json"
        ))
        .unwrap();
        let input = fixture["cases"][0]["input"].clone();
        let calls = Arc::new(Mutex::new(Vec::<Value>::new()));
        let app = Router::new()
            .fallback(any(
                |State((calls, input)): State<(Arc<Mutex<Vec<Value>>>, Value)>,
                 request: http::Request<Body>| async move {
                    let (parts, _) = request.into_parts();
                    let path = parts.uri.path().to_owned();
                    calls.lock().unwrap().push(json!({
                        "method": parts.method.as_str(),
                        "path": path,
                        "authorization": parts.headers.get(http::header::AUTHORIZATION)
                            .and_then(|value| value.to_str().ok()).unwrap_or("")
                    }));
                    let value = match path.as_str() {
                        "/v1alpha:fetchConfig" => input,
                        "/v1alpha:fetchLicenses" => {
                            json!({"licenses":[{"userTier":"fixture-user-tier"}]})
                        }
                        _ => json!({}),
                    };
                    http::Response::builder()
                        .header(http::header::CONTENT_TYPE, "application/json")
                        .body(Body::from(serde_json::to_vec(&value).unwrap()))
                        .unwrap()
                },
            ))
            .with_state((calls.clone(), input));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let provider = AntigravityProvider::new(
            Arc::new(Transport::new(crate::transport::TransportConfig::default()).unwrap()),
            None,
            Arc::new(json!({"proxy-url": "direct"})),
            Arc::new(Catalogs::embedded().unwrap()),
            None,
        );
        let mut credential = CredentialSnapshot::default();
        credential.id = "aicode-wire-fixture".into();
        let base = format!("http://{address}");
        let bearer = fixture["wire"]["authorization"]
            .as_str()
            .unwrap()
            .strip_prefix("Bearer ")
            .unwrap();
        let cancel = CancellationToken::new();

        let config = provider
            .aicode_control(&credential, &base, "fetchConfig", bearer, &cancel)
            .await
            .unwrap();
        let mut snapshot = CatalogSnapshot::default();
        snapshot.merge_aicode_config(&config).unwrap();
        assert_eq!(
            snapshot.aicode_experiment_flags.get("use-aicode-fetch-licenses"),
            Some(&true)
        );
        let licenses = provider
            .aicode_control(&credential, &base, "fetchLicenses", bearer, &cancel)
            .await
            .unwrap();

        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0]["method"], fixture["wire"]["method"]);
        assert_eq!(calls[0]["path"], fixture["wire"]["path"]);
        assert_eq!(calls[0]["authorization"], fixture["wire"]["authorization"]);
        assert_eq!(calls[1]["method"], "GET");
        assert_eq!(calls[1]["path"], "/v1alpha:fetchLicenses");
        assert_eq!(calls[1]["authorization"], fixture["wire"]["authorization"]);
        assert_eq!(json!(snapshot.models), fixture["cases"][0]["models"]);
        assert_eq!(
            json!(snapshot.aicode_experiences),
            fixture["cases"][0]["experiences"]
        );
        assert_eq!(
            json!(snapshot.aicode_experiment_flags),
            fixture["cases"][0]["flags"]
        );
        assert!(snapshot.aicode_flags_loaded);
        assert_eq!(licenses["licenses"][0]["userTier"], "fixture-user-tier");
        server.abort();
    }

    #[test]
    fn invalid_config_does_not_partially_publish_flags() {
        let mut snapshot = CatalogSnapshot::default();
        snapshot
            .models
            .insert("retained".into(), "MODEL_RETAINED".into());
        assert!(snapshot.merge_aicode_config(&json!({"experimentConfig":{"experimentFlags":[{"name":"use-aicode-jetski-endpoint","boolValue":true}]}})).is_err());
        assert_eq!(
            snapshot.models.get("retained").map(String::as_str),
            Some("MODEL_RETAINED")
        );
        assert!(!snapshot.aicode_flags_loaded);
    }
}
