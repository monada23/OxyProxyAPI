use std::{collections::BTreeMap, sync::Arc};

use axum::{
    extract::{Request, State},
    middleware::Next,
    response::{IntoResponse, Response},
};
use http::{HeaderMap, HeaderValue, StatusCode, header};

use super::common::{authentication_candidates, json_response};
use crate::{
    scheduler::caller_scope,
    store::{Store, StoreError},
};

#[derive(Clone, Debug)]
pub struct ClientIdentity {
    pub key_id: Option<i64>,
    pub principal: Arc<str>,
    pub provider: Arc<str>,
    pub caller_scope: Arc<str>,
    pub metadata: BTreeMap<String, String>,
}

#[derive(Debug, thiserror::Error)]
pub enum AuthenticationError {
    #[error("Missing API key")]
    Missing,
    #[error("Invalid API key")]
    Invalid,
    #[error(transparent)]
    Policy(#[from] StoreError),
}
impl IntoResponse for AuthenticationError {
    fn into_response(self) -> Response {
        match self {
            Self::Policy(error) => error.into_response(),
            error => json_response(
                StatusCode::UNAUTHORIZED,
                &serde_json::json!({"error": error.to_string()}),
            ),
        }
    }
}

/// Standalone native-key authentication; admission is a separate execution boundary.
pub async fn authenticate(
    store: &Store,
    headers: &HeaderMap,
    query: Option<&str>,
    self_usage: bool,
) -> Result<Option<ClientIdentity>, AuthenticationError> {
    let candidates = authentication_candidates(headers, query);
    let missing = candidates.is_empty();
    let now = chrono::Utc::now().timestamp();
    let mut policy_error = None;
    for (secret, source) in candidates {
        match store.authenticate(secret.clone(), now, self_usage).await {
            Ok(Some(identity)) => {
                return Ok(Some(ClientIdentity {
                    key_id: Some(identity.resource.id),
                    caller_scope: Arc::from(caller_scope(&secret)),
                    principal: Arc::from(secret),
                    provider: Arc::from("config-inline"),
                    metadata: BTreeMap::from([("source".into(), source.into())]),
                }));
            }
            Ok(None) => {}
            Err(error @ (StoreError::Disabled | StoreError::Expired)) => {
                policy_error.get_or_insert(error);
            }
            Err(error) => return Err(error.into()),
        }
    }
    if let Some(error) = policy_error {
        return Err(error.into());
    }
    if !self_usage && !store.authentication_required().await? {
        return Ok(None);
    }
    Err(if missing {
        AuthenticationError::Missing
    } else {
        AuthenticationError::Invalid
    })
}

pub async fn authorize(
    State(store): State<Arc<Store>>,
    mut request: Request,
    next: Next,
) -> Response {
    match authenticate(&store, request.headers(), request.uri().query(), false).await {
        Ok(identity) => {
            if let Some(identity) = identity {
                request.extensions_mut().insert(identity);
            }
            next.run(request).await
        }
        Err(error) => {
            let unconsumed = request
                .headers()
                .get(header::CONTENT_LENGTH)
                .is_some_and(|length| length != "0")
                || request.headers().contains_key(header::TRANSFER_ENCODING);
            let mut response = error.into_response();
            if unconsumed {
                response
                    .headers_mut()
                    .insert(header::CONNECTION, HeaderValue::from_static("close"));
            }
            response
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::{KeyCreate, KeyPatch};

    #[tokio::test]
    async fn candidate_selection_preserves_managed_identity_and_readonly_self_access() {
        let directory = tempfile::tempdir().unwrap();
        let store = Store::open(directory.path().join("ledger.sqlite3")).unwrap();
        let now = chrono::Utc::now().timestamp();
        store
            .upsert_config_keys(vec![("legacy-secret".into(), None)], now)
            .await
            .unwrap();
        let legacy = store
            .authenticate("legacy-secret", now, false)
            .await
            .unwrap()
            .unwrap()
            .resource
            .id;
        let managed = store
            .create_key(
                KeyCreate {
                    name: "managed".into(),
                    ..Default::default()
                },
                now,
            )
            .await
            .unwrap();
        let secret = managed.key.unwrap();
        let mut headers = HeaderMap::new();
        headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("BeArEr  legacy-secret  "),
        );
        let identity = authenticate(&store, &headers, None, false)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(identity.key_id, Some(legacy));
        assert_eq!(
            identity.caller_scope.as_ref(),
            caller_scope("legacy-secret")
        );
        assert_eq!(identity.metadata["source"], "authorization");
        store
            .patch_key(
                legacy,
                KeyPatch {
                    status: Some("disabled".into()),
                    ..Default::default()
                },
                now,
            )
            .await
            .unwrap();
        headers.insert("x-goog-api-key", HeaderValue::from_str(&secret).unwrap());
        let identity = authenticate(&store, &headers, None, false)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(identity.key_id, Some(managed.resource.id));
        assert_eq!(identity.metadata["source"], "x-goog-api-key");
        assert_eq!(identity.caller_scope.as_ref(), caller_scope(&secret));
        let self_identity = authenticate(&store, &headers, None, true)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(self_identity.key_id, Some(legacy));
        let identity = authenticate(
            &store,
            &HeaderMap::new(),
            Some(&format!("key={secret}")),
            false,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(identity.key_id, Some(managed.resource.id));
        assert_eq!(identity.metadata["source"], "query-key");
        store.shutdown().await.unwrap();
    }
}
