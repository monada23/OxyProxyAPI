pub mod auxiliary;
pub mod completions;
pub mod errors;
pub mod gemini;
pub mod inference;
pub mod models;
pub mod media;
pub mod request;
pub mod realtime;
pub mod responses;
pub mod search;
pub mod sse;
pub mod state;

use super::common::json_response;
use axum::{Router, body::Body, response::Response, routing::get};
use http::StatusCode;
use serde_json::json;

pub fn basic_routes() -> Router {
    Router::new()
        .route("/",get(|| async { json_response(StatusCode::OK,&json!({"message":"CLI Proxy API Server","endpoints":["POST /v1/chat/completions","POST /v1/completions","GET /v1/models"]})) }))
        .route("/healthz",get(|| async {json_response(StatusCode::OK,&json!({"status":"ok"}))}).head(|| async { Response::new(Body::empty()) }))
}
