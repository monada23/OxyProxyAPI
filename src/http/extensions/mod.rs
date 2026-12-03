use crate::store::{
    CredentialGroup, CredentialInfo, KeyCreate, KeyPatch, KeyResource, PriceCreate, PriceResource,
    ProviderGroup, ProviderInfo, Store, StoreError, UsageRecordView, UsageSummary,
};
use axum::{
    Json, Router,
    extract::{FromRequest, FromRequestParts, OriginalUri, Path, Query, Request, State},
    http::{HeaderMap, StatusCode, request::Parts},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use uuid::Uuid;

struct Input<T>(T);
impl<S: Send + Sync, T: DeserializeOwned + Send> FromRequest<S> for Input<T> {
    type Rejection = StoreError;
    async fn from_request(request: Request, state: &S) -> Result<Self, Self::Rejection> {
        Json::<T>::from_request(request, state)
            .await
            .map(|Json(v)| Self(v))
            .map_err(|_| {
                StoreError::Invalid("The JSON body does not match this resource's schema.".into())
            })
    }
}
struct Params<T>(T);
impl<S: Send + Sync, T: DeserializeOwned + Send> FromRequestParts<S> for Params<T> {
    type Rejection = StoreError;
    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        Query::<T>::from_request_parts(parts, state)
            .await
            .map(|Query(v)| Self(v))
            .map_err(|_| StoreError::Invalid("Invalid query parameters.".into()))
    }
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProviderGroupBody {
    name: String,
    #[serde(default)]
    provider_ids: Vec<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CredentialGroupBody {
    name: String,
    #[serde(default)]
    credential_ids: Vec<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProviderPatch {
    #[serde(default, deserialize_with = "present")]
    name: Option<String>,
    #[serde(default, deserialize_with = "present")]
    provider_ids: Option<Vec<String>>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CredentialPatch {
    #[serde(default, deserialize_with = "present")]
    name: Option<String>,
    #[serde(default, deserialize_with = "present")]
    credential_ids: Option<Vec<String>>,
}
fn present<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    d: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(d).map(Some)
}
#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct PageQuery {
    after: Option<String>,
    limit: Option<i64>,
}
#[derive(Serialize)]
struct Items<T> {
    items: Vec<T>,
    next_cursor: Option<Value>,
}
impl PageQuery {
    fn limit(&self) -> Result<i64, StoreError> {
        let limit = self.limit.unwrap_or(100);
        if !(1..=1000).contains(&limit) {
            return Err(StoreError::Invalid("limit must be 1-1000".into()));
        }
        Ok(limit)
    }
    fn after_id(&self) -> Result<Option<i64>, StoreError> {
        self.after
            .as_ref()
            .map(|s| {
                s.parse::<i64>()
                    .map_err(|_| StoreError::Invalid("after must be a positive integer".into()))
                    .and_then(resource_id)
            })
            .transpose()
    }
}
fn page<T>(mut items: Vec<T>, limit: i64, cursor: impl Fn(&T) -> Value) -> Json<Items<T>> {
    let more = items.len() > limit as usize;
    items.truncate(limit as usize);
    let next_cursor = if more { items.last().map(cursor) } else { None };
    Json(Items { items, next_cursor })
}
fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs() as i64)
}
fn resource_id(id: i64) -> Result<i64, StoreError> {
    if id <= 0 {
        Err(StoreError::Invalid("resource ID must be positive".into()))
    } else {
        Ok(id)
    }
}

/// Mount only in standalone mode, beneath the existing management authentication layer.
pub fn routes(store: Arc<Store>) -> Router {
    Router::new()
        .route(
            "/provider-groups",
            get(provider_groups).post(create_provider_group),
        )
        .route(
            "/provider-groups/{id}",
            get(provider_group)
                .patch(patch_provider_group)
                .delete(delete_provider_group),
        )
        .route(
            "/credential-groups",
            get(credential_groups).post(create_credential_group),
        )
        .route(
            "/credential-groups/{id}",
            get(credential_group)
                .patch(patch_credential_group)
                .delete(delete_credential_group),
        )
        .route("/providers", get(providers))
        .route("/credentials", get(credentials))
        .route("/client-keys", get(keys).post(create_key))
        .route(
            "/client-keys/{id}",
            get(key).patch(patch_key).delete(delete_key),
        )
        .route("/client-keys/{id}/reset", post(reset))
        .route("/client-keys/{id}/usage", get(usage))
        .route("/client-keys/{id}/usage/records", get(records))
        .route(
            "/client-keys/{id}/usage/records/{execution_id}/reconcile",
            post(reconcile),
        )
        .route("/prices", get(prices).post(create_price))
        .route(
            "/prices/{id}",
            get(price).put(replace_price).delete(delete_price),
        )
        .fallback(|| async { StoreError::NotFound })
        .layer(axum::middleware::map_response(normalize_rejection))
        .with_state(store)
}
async fn normalize_rejection(response: Response) -> Response {
    if matches!(
        response.status(),
        StatusCode::BAD_REQUEST | StatusCode::UNPROCESSABLE_ENTITY
    ) && !response
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|s| s.starts_with("application/json"))
    {
        StoreError::Invalid("Invalid resource path or request parameters.".into()).into_response()
    } else {
        response
    }
}
/// Mount at the public root, outside the normal quota admission middleware.
pub fn self_usage_routes(store: Arc<Store>) -> Router {
    Router::new()
        .route("/v1/usage", get(self_usage))
        .with_state(store)
}

async fn provider_groups(
    State(s): State<Arc<Store>>,
    Params(q): Params<PageQuery>,
) -> Result<Json<Items<ProviderGroup>>, StoreError> {
    let n = q.limit()?;
    Ok(page(
        s.provider_groups(q.after_id()?, n + 1).await?,
        n,
        |v| v.id.into(),
    ))
}
async fn create_provider_group(
    State(s): State<Arc<Store>>,
    Input(b): Input<ProviderGroupBody>,
) -> Result<impl IntoResponse, StoreError> {
    Ok((
        StatusCode::CREATED,
        Json(s.create_provider_group(b.name, b.provider_ids).await?),
    ))
}
async fn provider_group(
    State(s): State<Arc<Store>>,
    Path(id): Path<i64>,
) -> Result<Json<ProviderGroup>, StoreError> {
    Ok(Json(s.provider_group(resource_id(id)?).await?))
}
async fn patch_provider_group(
    State(s): State<Arc<Store>>,
    Path(id): Path<i64>,
    Input(b): Input<ProviderPatch>,
) -> Result<Json<ProviderGroup>, StoreError> {
    Ok(Json(
        s.patch_provider_group(resource_id(id)?, b.name, b.provider_ids)
            .await?,
    ))
}
async fn delete_provider_group(
    State(s): State<Arc<Store>>,
    Path(id): Path<i64>,
) -> Result<StatusCode, StoreError> {
    s.delete_provider_group(resource_id(id)?).await?;
    Ok(StatusCode::NO_CONTENT)
}
async fn credential_groups(
    State(s): State<Arc<Store>>,
    Params(q): Params<PageQuery>,
) -> Result<Json<Items<CredentialGroup>>, StoreError> {
    let n = q.limit()?;
    Ok(page(
        s.credential_groups(q.after_id()?, n + 1).await?,
        n,
        |v| v.id.into(),
    ))
}
async fn create_credential_group(
    State(s): State<Arc<Store>>,
    Input(b): Input<CredentialGroupBody>,
) -> Result<impl IntoResponse, StoreError> {
    Ok((
        StatusCode::CREATED,
        Json(s.create_credential_group(b.name, b.credential_ids).await?),
    ))
}
async fn credential_group(
    State(s): State<Arc<Store>>,
    Path(id): Path<i64>,
) -> Result<Json<CredentialGroup>, StoreError> {
    Ok(Json(s.credential_group(resource_id(id)?).await?))
}
async fn patch_credential_group(
    State(s): State<Arc<Store>>,
    Path(id): Path<i64>,
    Input(b): Input<CredentialPatch>,
) -> Result<Json<CredentialGroup>, StoreError> {
    Ok(Json(
        s.patch_credential_group(resource_id(id)?, b.name, b.credential_ids)
            .await?,
    ))
}
async fn delete_credential_group(
    State(s): State<Arc<Store>>,
    Path(id): Path<i64>,
) -> Result<StatusCode, StoreError> {
    s.delete_credential_group(resource_id(id)?).await?;
    Ok(StatusCode::NO_CONTENT)
}
async fn providers(
    State(s): State<Arc<Store>>,
    Params(q): Params<PageQuery>,
) -> Result<Json<Items<ProviderInfo>>, StoreError> {
    let n = q.limit()?;
    Ok(page(s.providers(q.after, n + 1).await?, n, |v| {
        v.provider_id.clone().into()
    }))
}
async fn credentials(
    State(s): State<Arc<Store>>,
    Params(q): Params<PageQuery>,
) -> Result<Json<Items<CredentialInfo>>, StoreError> {
    let n = q.limit()?;
    Ok(page(s.credentials(q.after, n + 1).await?, n, |v| {
        v.credential_id.clone().into()
    }))
}
async fn keys(
    State(s): State<Arc<Store>>,
    Params(q): Params<PageQuery>,
) -> Result<Json<Items<KeyResource>>, StoreError> {
    let n = q.limit()?;
    Ok(page(s.keys(q.after_id()?, n + 1).await?, n, |v| {
        v.id.into()
    }))
}
async fn create_key(
    State(s): State<Arc<Store>>,
    Input(b): Input<KeyCreate>,
) -> Result<impl IntoResponse, StoreError> {
    Ok((StatusCode::CREATED, Json(s.create_key(b, now()).await?)))
}
async fn key(
    State(s): State<Arc<Store>>,
    Path(id): Path<i64>,
) -> Result<Json<KeyResource>, StoreError> {
    Ok(Json(s.key(resource_id(id)?).await?))
}
async fn patch_key(
    State(s): State<Arc<Store>>,
    Path(id): Path<i64>,
    Input(b): Input<KeyPatch>,
) -> Result<Json<KeyResource>, StoreError> {
    Ok(Json(s.patch_key(resource_id(id)?, b, now()).await?))
}
async fn delete_key(
    State(s): State<Arc<Store>>,
    Path(id): Path<i64>,
) -> Result<StatusCode, StoreError> {
    s.delete_key(resource_id(id)?, now()).await?;
    Ok(StatusCode::NO_CONTENT)
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ResetBody {
    counters: Vec<String>,
}
async fn reset(
    State(s): State<Arc<Store>>,
    Path(id): Path<i64>,
    Input(b): Input<ResetBody>,
) -> Result<Json<crate::core::ResetResult>, StoreError> {
    Ok(Json(
        s.reset(crate::core::ResetCommand {
            key_id: resource_id(id)?,
            counters: b.counters,
            now: now(),
        })
        .await?,
    ))
}
#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct UsageQuery {
    from: Option<String>,
    to: Option<String>,
}
async fn usage(
    State(s): State<Arc<Store>>,
    Path(id): Path<i64>,
    Params(q): Params<UsageQuery>,
) -> Result<Json<UsageSummary>, StoreError> {
    Ok(Json(s.usage(resource_id(id)?, q.from, q.to, now()).await?))
}
async fn records(
    State(s): State<Arc<Store>>,
    Path(id): Path<i64>,
    Params(q): Params<PageQuery>,
) -> Result<Json<Items<UsageRecordView>>, StoreError> {
    let n = q.limit()?;
    Ok(page(
        s.usage_records(resource_id(id)?, q.after_id()?, n + 1)
            .await?,
        n,
        |v| v.id.into(),
    ))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReconcileBody {
    cost_usd: String,
    reason: String,
}
async fn reconcile(
    State(s): State<Arc<Store>>,
    Path((id, execution)): Path<(i64, Uuid)>,
    Input(b): Input<ReconcileBody>,
) -> Result<Json<UsageRecordView>, StoreError> {
    Ok(Json(
        s.reconcile(resource_id(id)?, execution, b.cost_usd, b.reason, now())
            .await?,
    ))
}
async fn prices(
    State(s): State<Arc<Store>>,
    Params(q): Params<PageQuery>,
) -> Result<Json<Items<PriceResource>>, StoreError> {
    let n = q.limit()?;
    Ok(page(s.prices(q.after_id()?, n + 1).await?, n, |v| {
        v.id.into()
    }))
}
async fn create_price(
    State(s): State<Arc<Store>>,
    Input(b): Input<PriceCreate>,
) -> Result<impl IntoResponse, StoreError> {
    Ok((StatusCode::CREATED, Json(s.create_price(b).await?)))
}
async fn price(
    State(s): State<Arc<Store>>,
    Path(id): Path<i64>,
) -> Result<Json<PriceResource>, StoreError> {
    Ok(Json(s.price(resource_id(id)?).await?))
}
async fn replace_price(
    State(s): State<Arc<Store>>,
    Path(id): Path<i64>,
    Input(b): Input<PriceCreate>,
) -> Result<Json<PriceResource>, StoreError> {
    Ok(Json(s.replace_price(resource_id(id)?, b).await?))
}
async fn delete_price(
    State(s): State<Arc<Store>>,
    Path(id): Path<i64>,
) -> Result<StatusCode, StoreError> {
    s.delete_price(resource_id(id)?).await?;
    Ok(StatusCode::NO_CONTENT)
}
#[derive(Default, Deserialize)]
struct SelfQuery {
    from: Option<String>,
    to: Option<String>,
}
async fn self_usage(
    State(s): State<Arc<Store>>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    Params(q): Params<SelfQuery>,
) -> Result<Json<UsageSummary>, SelfUsageError> {
    let identity = super::access::authenticate(&s, &headers, uri.query(), true)
        .await
        .map_err(|error| match error {
            super::access::AuthenticationError::Policy(error) => SelfUsageError::Store(error),
            _ => SelfUsageError::Unauthorized,
        })?;
    let key = identity
        .and_then(|identity| identity.key_id)
        .ok_or(SelfUsageError::Unauthorized)?;
    Ok(Json(
        s.usage(key, q.from, q.to, now())
            .await
            .map_err(SelfUsageError::Store)?,
    ))
}
enum SelfUsageError {
    Unauthorized,
    Store(StoreError),
}
impl IntoResponse for SelfUsageError {
    fn into_response(self) -> Response {
        match self{Self::Store(e)=>e.into_response(),Self::Unauthorized=>(StatusCode::UNAUTHORIZED,Json(serde_json::json!({"error":{"type":"invalid_request_error","code":"unauthorized","message":"Authentication is required."}}))).into_response()}
    }
}
