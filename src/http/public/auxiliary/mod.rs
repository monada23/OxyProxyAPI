pub(crate) mod models;
mod muse;
use axum::{Router, extract::{Request, State}, response::Response, routing::{get, post, on, MethodFilter}};
use std::sync::Arc;
use crate::{http::public::state::PublicState, runtime::tunnel::Hub};
#[derive(Clone)]
struct Auxiliary { public: Arc<PublicState>, hub: Arc<Hub> }
pub fn routes(public: Arc<PublicState>, hub: Arc<Hub>) -> Router {
    Router::new()
        .route("/muse-code/models", get(muse::models).fallback(||async{http::StatusCode::NOT_FOUND}))
        .route("/muse-code/config", get(muse::relay).fallback(||async{http::StatusCode::NOT_FOUND}))
        .route("/muse-code/search", post(muse::relay).fallback(||async{http::StatusCode::NOT_FOUND}))
        .route("/muse-code/browser_open", post(muse::relay).fallback(||async{http::StatusCode::NOT_FOUND}))
        .route("/v1/tunnel", on(MethodFilter::GET.or(MethodFilter::POST).or(MethodFilter::PUT).or(MethodFilter::PATCH).or(MethodFilter::DELETE).or(MethodFilter::HEAD).or(MethodFilter::TRACE).or(MethodFilter::CONNECT), tunnel).fallback(||async{http::StatusCode::NOT_FOUND}))
        .with_state(Auxiliary { public, hub })
}
async fn tunnel(State(state): State<Auxiliary>, request: Request) -> Response {
    state.hub.handle(request,state.public.coordinator.tasks.clone()).await
}
