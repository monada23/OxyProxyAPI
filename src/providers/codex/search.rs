//! Codex Alpha Search credential policy and selected-relative preparation (CLIProxyAPI MIT).
use super::{auth, request_error};
use crate::core::{CredentialSnapshot, ExecutionError, PreparedRequest};
use bytes::Bytes;
use http::{HeaderMap, HeaderValue, Method, StatusCode};
use serde_json::{Value, value::RawValue};
use std::{collections::BTreeMap, sync::Arc};

fn auth_kind(credential: &CredentialSnapshot) -> &str {
    if auth::use_siwc(credential) {
        return "oauth";
    }
    for kind in [
        credential.attributes.get("auth_kind").map(String::as_str),
        credential.metadata.get("auth_kind").and_then(Value::as_str),
    ]
    .into_iter()
    .flatten()
    {
        match kind.trim().to_ascii_lowercase().as_str() {
            "apikey" | "api_key" | "api-key" => return "apikey",
            "oauth" | "oauth2" => return "oauth",
            _ => {}
        }
    }
    if auth::is_api_key(credential) {
        return "apikey";
    }
    if [
        "access_token",
        "refresh_token",
        "id_token",
        "email",
        "token_type",
        "expires_at",
        "expired",
    ]
    .iter()
    .any(|key| {
        credential
            .metadata
            .get(*key)
            .and_then(Value::as_str)
            .is_some_and(|s| !s.trim().is_empty())
    }) || ["token", "siwc", "service_account"].iter().any(|key| {
        credential
            .metadata
            .get(*key)
            .and_then(Value::as_object)
            .is_some_and(|v| !v.is_empty())
    }) {
        return "oauth";
    }
    ""
}

pub fn alpha_search_allowed(credential: &CredentialSnapshot) -> bool {
    credential.provider.trim().eq_ignore_ascii_case("codex")
        && match auth_kind(credential) {
            "oauth" => true,
            "apikey" => credential
                .attributes
                .get("codex_alpha_search")
                .is_some_and(|v| v.trim().eq_ignore_ascii_case("true")),
            _ => false,
        }
}

pub fn prepare_alpha_search(
    credential: &CredentialSnapshot,
    upstream_model: &str,
    body: Bytes,
    mut headers: HeaderMap,
    proxy_override: Option<Arc<str>>,
) -> Result<PreparedRequest, ExecutionError> {
    if !alpha_search_allowed(credential) {
        return Err(request_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "Codex auth unavailable",
        ));
    }
    let api_key = auth_kind(credential) == "apikey";
    let url = if api_key {
        let base = credential
            .attributes
            .get("base_url")
            .map(|v| v.trim())
            .filter(|v| !v.is_empty())
            .ok_or_else(|| {
                request_error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "Codex Alpha Search API key base URL unavailable",
                )
            })?;
        format!("{}/alpha/search", base.trim_end_matches('/'))
    } else {
        "https://chatgpt.com/backend-api/codex/alpha/search".into()
    };
    let body = if api_key && !upstream_model.trim().is_empty() {
        if let Ok(mut payload) = serde_json::from_slice::<BTreeMap<String, Box<RawValue>>>(&body)
            && let Some(model) = payload.get_mut("model")
        {
            let encoded = serde_json::to_string(upstream_model.trim()).expect("model string");
            if model.get() == encoded {
                body
            } else {
                *model = RawValue::from_string(encoded).expect("encoded model");
                Bytes::from(serde_json::to_vec(&payload).expect("raw JSON object"))
            }
        } else {
            body
        }
    } else {
        body
    };
    if let Some(account) = credential
        .metadata
        .get("account_id")
        .and_then(Value::as_str)
        .filter(|v| !v.trim().is_empty())
    {
        headers.insert(
            "chatgpt-account-id",
            HeaderValue::from_str(account)
                .map_err(|error| request_error(StatusCode::BAD_REQUEST, error.to_string()))?,
        );
    }
    Ok(PreparedRequest {
        method: Method::POST,
        url: url::Url::parse(&url)
            .map_err(|error| request_error(StatusCode::BAD_GATEWAY, error.to_string()))?,
        headers,
        body,
        proxy_override,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn siwc_search_uses_canonical_oauth_and_original_body_model() {
        let credential = CredentialSnapshot {
            provider: "codex".into(),
            attributes: BTreeMap::from([("base_url".into(), "https://ignored.example/v1".into())]),
            metadata: BTreeMap::from([
                ("use_siwc".into(), json!(true)),
                ("access_token".into(), json!("original")),
                ("account_id".into(), json!("original-account")),
                ("siwc".into(), json!({"access_token":"nested"})),
            ]),
            ..Default::default()
        };
        let body = Bytes::from_static(br#"{"model":"public","unknown":1.2300}"#);
        let prepared = prepare_alpha_search(
            &credential,
            "resolved",
            body.clone(),
            HeaderMap::new(),
            None,
        )
        .unwrap();
        assert_eq!(
            prepared.url.as_str(),
            "https://chatgpt.com/backend-api/codex/alpha/search"
        );
        assert_eq!(prepared.body, body);
        assert_eq!(prepared.headers["chatgpt-account-id"], "original-account");
        assert!(!alpha_search_allowed(&CredentialSnapshot {
            provider: "codex".into(),
            ..Default::default()
        }));
    }

    #[test]
    fn search_auth_classification_and_missing_base_match_source() {
        let mut credential = CredentialSnapshot {
            provider: "codex".into(),
            attributes: BTreeMap::from([
                ("api_key".into(), "token".into()),
                ("codex_alpha_search".into(), " TrUe ".into()),
            ]),
            ..Default::default()
        };
        assert!(alpha_search_allowed(&credential));
        let error =
            match prepare_alpha_search(&credential, "", Bytes::new(), HeaderMap::new(), None) {
                Err(error) => error,
                Ok(_) => panic!("API key search must require its configured base URL"),
            };
        assert_eq!(error.status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            error.message.as_ref(),
            "Codex Alpha Search API key base URL unavailable"
        );
        credential.attributes.remove("codex_alpha_search");
        assert!(!alpha_search_allowed(&credential));
        credential.metadata.insert("use_siwc".into(), json!(true));
        assert!(
            alpha_search_allowed(&credential),
            "SIWC overrides API-key shape just like AuthKind"
        );
    }
}
