use crate::core::CredentialSnapshot;
use serde_json::Value;
use std::sync::Arc;

#[derive(Clone, Debug)]
pub(crate) struct Resolution {
    pub(crate) upstream_model: Arc<str>,
    pub(crate) response_model: Option<Arc<str>>,
}

pub(crate) fn resolve(config: &Value, credential: &CredentialSnapshot, model: &str) -> Resolution {
    if let Some(model) = credential.attributes.get("home_upstream_model") {
        let response_model = (credential
            .attributes
            .get("home_force_mapping")
            .map(String::as_str)
            == Some("true"))
        .then(|| credential.attributes.get("home_original_alias"))
        .flatten()
        .map(|alias| Arc::from(alias.trim()))
        .filter(|alias: &Arc<str>| !alias.is_empty());
        return Resolution {
            upstream_model: Arc::from(model.as_str()),
            response_model,
        };
    }

    let requested = model.trim();
    let prefix = credential.prefix.trim();
    let requested = if prefix.is_empty() {
        requested
    } else {
        requested
            .strip_prefix(prefix)
            .and_then(|model| model.strip_prefix('/'))
            .unwrap_or(requested)
    };
    let suffix = crate::translate::common::thinking::parse_suffix(requested);
    let candidates = [requested, suffix.model];
    if crate::scheduler::auth_kind(credential) != Some(crate::scheduler::CandidateAuthKind::ApiKey)
        && !credential.provider.eq_ignore_ascii_case("gemini")
    {
        let per_auth = credential
            .metadata
            .get("model_aliases")
            .or_else(|| credential.metadata.get("model-aliases"))
            .and_then(Value::as_array)
            .filter(|entries| {
                entries.iter().any(|entry| {
                    let name = entry["name"].as_str().unwrap_or("").trim();
                    let alias = entry["alias"].as_str().unwrap_or("").trim();
                    !name.is_empty() && !alias.is_empty() && name != alias
                })
            });
        let file_models = credential.metadata.get("models").and_then(Value::as_array);
        let plugin = per_auth
            .is_none()
            .then(|| {
                credential
                    .attributes
                    .get("plugin_model_aliases")
                    .or_else(|| credential.attributes.get("model_aliases"))
                    .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            })
            .flatten();
        let plugin = plugin.as_ref().and_then(Value::as_array);
        let global = config
            .get("oauth-model-alias")
            .and_then(Value::as_object)
            .and_then(|aliases| {
                aliases
                    .iter()
                    .find(|(name, _)| name.eq_ignore_ascii_case(&credential.provider))
                    .map(|(_, value)| value)
            })
            .and_then(Value::as_array);
        for entries in [per_auth, file_models, plugin, global]
            .into_iter()
            .flatten()
        {
            for candidate in candidates
                .into_iter()
                .filter(|candidate| !candidate.is_empty())
            {
                if let Some(result) = resolve_oauth_alias(entries, candidate, suffix, requested) {
                    return result;
                }
            }
        }
    } else if let Some(aliases) = credential.metadata.get("models").and_then(Value::as_array) {
        for candidate in candidates
            .into_iter()
            .filter(|candidate| !candidate.is_empty())
        {
            if let Some(result) = resolve_oauth_alias(aliases, candidate, suffix, requested) {
                return result;
            }
        }
    }
    Resolution {
        upstream_model: Arc::from(requested),
        response_model: None,
    }
}

fn resolve_oauth_alias(
    entries: &[Value],
    candidate: &str,
    suffix: crate::translate::common::thinking::Suffix<'_>,
    requested_model: &str,
) -> Option<Resolution> {
    let (name, alias, force) = oauth_alias_target(entries, candidate)?;
    if name.eq_ignore_ascii_case(suffix.model) && !force {
        return Some(Resolution {
            upstream_model: Arc::from(requested_model),
            response_model: None,
        });
    }
    Some(Resolution {
        upstream_model: Arc::from(preserve_suffix(name, suffix)),
        response_model: force.then(|| Arc::from(alias)),
    })
}

pub(crate) fn oauth_alias_target<'a>(
    entries: &'a [Value],
    candidate: &str,
) -> Option<(&'a str, &'a str, bool)> {
    for entry in entries {
        let alias = entry
            .get("alias")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        let name = entry
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        if alias.is_empty()
            || name.is_empty()
            || name.eq_ignore_ascii_case(alias)
            || !alias.eq_ignore_ascii_case(candidate)
        {
            continue;
        }
        let force = entry.get("force-mapping").and_then(Value::as_bool) == Some(true);
        return Some((name, alias, force));
    }
    None
}

fn preserve_suffix(target: &str, suffix: crate::translate::common::thinking::Suffix<'_>) -> String {
    let target = target.trim();
    if crate::translate::common::thinking::parse_suffix(target)
        .value
        .is_some()
        || suffix.value.is_none()
    {
        target.to_owned()
    } else {
        format!("{target}({})", suffix.value.unwrap())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn prefix_is_stripped_once_before_aliases_and_never_from_home_authority() {
        let mut credential = CredentialSnapshot {
            prefix: "tenant".into(),
            provider: "claude".into(),
            ..Default::default()
        };
        for (requested, upstream) in [
            ("tenant/raw", "raw"),
            ("tenant/raw(8192)", "raw(8192)"),
            ("tenant/tenant/raw", "tenant/raw"),
            ("other/raw", "other/raw"),
        ] {
            let result = resolve(&Value::Null, &credential, requested);
            assert_eq!(result.upstream_model.as_ref(), upstream);
            assert!(result.response_model.is_none());
        }
        credential.metadata.insert(
            "model_aliases".into(),
            json!([
                {"name":"raw","alias":"raw(8192)"},
                {"name":"native","alias":"public","force-mapping":true}
            ]),
        );
        assert_eq!(
            resolve(&Value::Null, &credential, "tenant/raw(8192)")
                .upstream_model
                .as_ref(),
            "raw(8192)"
        );
        let result = resolve(&Value::Null, &credential, "tenant/public(8192)");
        assert_eq!(result.upstream_model.as_ref(), "native(8192)");
        assert_eq!(result.response_model.as_deref(), Some("public"));
        credential.attributes.insert(
            "home_upstream_model".into(),
            "tenant/home-native(8192)".into(),
        );
        assert_eq!(
            resolve(&Value::Null, &credential, "tenant/public")
                .upstream_model
                .as_ref(),
            "tenant/home-native(8192)"
        );
    }

    #[test]
    fn alias_resolution_prefers_exact_suffix_and_force_mapping_response_name() {
        let credential = CredentialSnapshot {
            provider: "claude".into(),
            attributes: [("auth_kind".into(), "oauth".into())].into(),
            metadata: [(
                "model_aliases".into(),
                json!([
                    {"name":"base", "alias":"friendly"},
                    {"name":"exact(8192)", "alias":"friendly(8192)", "force-mapping":true}
                ]),
            )]
            .into(),
            ..Default::default()
        };
        let result = resolve(&Value::Null, &credential, "friendly(8192)");
        assert_eq!(result.upstream_model.as_ref(), "exact(8192)");
        assert_eq!(result.response_model.as_deref(), Some("friendly(8192)"));
    }

    #[test]
    fn per_auth_case_insensitive_alias_overrides_global_and_default_clear_falls_through() {
        let credential = CredentialSnapshot {
            provider: "claude".into(),
            attributes: [
                ("auth_kind".into(), "oauth".into()),
                (
                    "plugin_model_aliases".into(),
                    json!([{"name":"plugin-native","alias":"shared"}]).to_string(),
                ),
            ]
            .into(),
            metadata: [(
                "model_aliases".into(),
                json!([{"name":"file-native","alias":"SHARED"}]),
            )]
            .into(),
            ..Default::default()
        };
        let config =
            json!({"oauth-model-alias":{"claude":[{"name":"global-native","alias":"shared"}]}});
        assert_eq!(
            resolve(&config, &credential, "shared")
                .upstream_model
                .as_ref(),
            "file-native"
        );
        let mut cleared = credential;
        for aliases in [
            json!([]),
            json!([{"name":" shared ","alias":"shared","force-mapping":true}]),
        ] {
            cleared.metadata.insert("model_aliases".into(), aliases);
            assert_eq!(
                resolve(&config, &cleared, "shared").upstream_model.as_ref(),
                "plugin-native"
            );
        }
        cleared.attributes.remove("plugin_model_aliases");
        assert_eq!(
            resolve(&config, &cleared, "shared").upstream_model.as_ref(),
            "global-native"
        );
    }

    #[test]
    fn global_alias_uses_credential_provider_instead_of_oauth_portal() {
        let credential = CredentialSnapshot {
            provider: "cred".into(),
            prefix: "tenant".into(),
            attributes: [
                ("auth_kind".into(), "oauth".into()),
                ("oauth_provider".into(), "portal".into()),
            ]
            .into(),
            ..Default::default()
        };
        let config = json!({"oauth-model-alias":{
            "cred":[{"name":"upstream","alias":"public"}],
            "portal":[{"name":"wrong-upstream","alias":"public"}]
        }});
        for (requested, upstream) in [
            ("public", "upstream"),
            ("tenant/public", "upstream"),
            ("tenant/public(8192)", "upstream(8192)"),
        ] {
            let result = resolve(&config, &credential, requested);
            assert_eq!(result.upstream_model.as_ref(), upstream);
            assert!(result.response_model.is_none());
        }
    }

    #[test]
    fn api_key_mapping_and_home_authority_keep_response_rewrite_separate() {
        let api_key = CredentialSnapshot {
            attributes: [("api_key".into(), "fixture-key".into())].into(),
            metadata: [(
                "models".into(),
                json!([{"name":"upstream","alias":"friendly"}]),
            )]
            .into(),
            ..Default::default()
        };
        let result = resolve(&Value::Null, &api_key, "Friendly");
        assert_eq!(result.upstream_model.as_ref(), "upstream");
        assert!(result.response_model.is_none());

        let plugin = CredentialSnapshot {
            provider: "custom-plugin".into(),
            attributes: [(
                "plugin_model_aliases".into(),
                json!([{"name":"plugin-native","alias":"plugin-public"}]).to_string(),
            )]
            .into(),
            ..Default::default()
        };
        assert_eq!(
            resolve(&Value::Null, &plugin, "plugin-public")
                .upstream_model
                .as_ref(),
            "plugin-native"
        );

        let home = CredentialSnapshot {
            attributes: [
                ("home_upstream_model".into(), "home-native".into()),
                ("home_force_mapping".into(), "true".into()),
                ("home_original_alias".into(), "home-public".into()),
            ]
            .into(),
            ..Default::default()
        };
        let result = resolve(
            &json!({"oauth-model-alias":{"claude":[{"name":"local","alias":"home-public"}]}}),
            &home,
            "home-public",
        );
        assert_eq!(result.upstream_model.as_ref(), "home-native");
        assert_eq!(result.response_model.as_deref(), Some("home-public"));
    }
}
