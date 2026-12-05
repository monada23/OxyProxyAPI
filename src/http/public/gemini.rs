use crate::core::execution::ResponseTransform;
use crate::core::stream_preparation::{AttemptStreamPreparation, StreamFailureOrigin, StreamPreparationFailure, StreamPreparationFuture};
use axum::{
    Router,
    body::Body,
    extract::{Path, State},
    response::Response,
    routing::{get, post},
};
use bytes::Bytes;
use futures_util::{StreamExt, stream};
use http::{HeaderValue, StatusCode, header};
use serde_json::{Value, json};
use std::sync::Arc;

use super::{
    errors::gemini_error,
    inference::{direct_json, invalid_request, parse_object, run},
    models::catalog_response,
    request::read_request,
    sse::{SseDecoder, event_data},
    state::PublicState,
};
use crate::core::{ExecutionError, ExecutionResponse};

pub(crate) fn routes() -> Router<Arc<PublicState>> {
    Router::new()
        .route("/v1beta/models", get(models))
        .route(
            "/v1beta/models/{*action}",
            get(model_detail).post(model_action),
        )
        .route("/v1beta/interactions", post(interactions))
}
async fn models(
    State(state): State<Arc<PublicState>>,
    request: axum::extract::Request,
) -> Response {
    let public = match read_request(&state, request).await {
        Ok(v) => v,
        Err(e) => return e.response("gemini"),
    };
    catalog_response(&state, &public, None, "gemini").await
}
async fn model_detail(
    State(state): State<Arc<PublicState>>,
    Path(action): Path<String>,
    request: axum::extract::Request,
) -> Response {
    let public = match read_request(&state, request).await {
        Ok(v) => v,
        Err(e) => return e.response("gemini"),
    };
    catalog_response(
        &state,
        &public,
        Some(action.trim_start_matches('/')),
        "gemini",
    )
    .await
}
async fn model_action(
    State(state): State<Arc<PublicState>>,
    Path(action): Path<String>,
    request: axum::extract::Request,
) -> Response {
    let public = match read_request(&state, request).await {
        Ok(v) => v,
        Err(e) => return e.response("gemini"),
    };
    let Some((model, method)) = action
        .trim_start_matches('/')
        .rsplit_once(':')
        .filter(|(model, method)| !model.is_empty() && !method.is_empty())
    else {
        return direct_json(&state,&public,StatusCode::NOT_FOUND,&json!({"error":{"message":format!("{} not found.",public.path),"type":"invalid_request_error"}})).await;
    };
    let operation=match method {
        "generateContent"|"streamGenerateContent"=>"generate",
        "countTokens"=>"count_tokens",
        _=>return direct_json(&state,&public,StatusCode::NOT_FOUND,&json!({"error":{"message":format!("Unsupported method: {method}"),"type":"invalid_request_error"}})).await,
    };
    let streaming = method == "streamGenerateContent";
    let model = model
        .strip_prefix("models/")
        .filter(|v| !v.is_empty())
        .unwrap_or(model);
    let execution = public.execution(
        Arc::<str>::from(model),
        public.body.clone(),
        "gemini",
        "gemini",
        streaming,
        operation,
    );
    let alt = execution
        .metadata
        .get("alt")
        .and_then(Value::as_str)
        .unwrap_or("");
    let transform = if !streaming {
        None
    } else if alt.is_empty() {
        Some(ResponseTransform::Streaming(transform_gemini_response))
    } else {
        Some(ResponseTransform::Streaming(transform_gemini_raw_response))
    };
    run(&state, &public, execution, model, transform).await
}
async fn interactions(
    State(state): State<Arc<PublicState>>,
    request: axum::extract::Request,
) -> Response {
    let public = match read_request(&state, request).await {
        Ok(v) => v,
        Err(e) => return e.response("interactions"),
    };
    let mut value = match parse_object(&public.body) {
        Ok(v) => v,
        Err(_) => return invalid_request(&state, &public, "invalid JSON body").await,
    };
    let model = value
        .get("model")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|v| !v.is_empty());
    let agent = value
        .get("agent")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|v| !v.is_empty());
    if model.is_some() == agent.is_some() {
        return invalid_request(
            &state,
            &public,
            "request requires exactly one of model or agent",
        )
        .await;
    }
    if value.get("stream").is_some_and(|v| !v.is_boolean()) {
        return invalid_request(&state, &public, "stream must be a boolean").await;
    }
    let streaming = value.get("stream").and_then(Value::as_bool) == Some(true);
    let is_agent = agent.is_some();
    let requested = agent.or(model).unwrap().to_owned();
    let normalized = if is_agent {
        requested.as_str()
    } else {
        requested
            .strip_prefix("models/")
            .filter(|v| !v.is_empty())
            .unwrap_or(&requested)
    };
    let payload = if !is_agent && normalized != requested {
        value["model"] = json!(normalized);
        Bytes::from(value.to_string())
    } else {
        public.body.clone()
    };
    let mut execution = public.execution(
        Arc::<str>::from(normalized),
        payload,
        "interactions",
        "interactions",
        streaming,
        "generate",
    );
    if is_agent {
        execution
            .metadata
            .insert("forced_provider".into(), json!("gemini-interactions"));
        execution
            .metadata
            .insert("auth_selection_model".into(), json!("gemini-2.5-flash"));
    }
    run(
        &state,
        &public,
        execution,
        &requested,
        streaming.then_some(ResponseTransform::Streaming(transform_interactions_response)),
    )
    .await
}

fn transform_gemini_response(preparation: AttemptStreamPreparation) -> StreamPreparationFuture {
    Box::pin(async move {
        preparation.map_response(|response| frame_response(response, true, false)
            .map_err(|error| StreamPreparationFailure::new(error, StreamFailureOrigin::Presentation)))?.bootstrap().await
    })
}
fn transform_gemini_raw_response(preparation: AttemptStreamPreparation) -> StreamPreparationFuture {
    Box::pin(async move {
        preparation.map_response(|response| frame_response(response, false, false)
            .map_err(|error| StreamPreparationFailure::new(error, StreamFailureOrigin::Presentation)))?.bootstrap().await
    })
}
fn transform_interactions_response(preparation: AttemptStreamPreparation) -> StreamPreparationFuture {
    Box::pin(async move {
        preparation.map_response(|response| frame_response(response, true, true)
            .map_err(|error| StreamPreparationFailure::new(error, StreamFailureOrigin::Presentation)))?.bootstrap().await
    })
}
fn frame_response(
    mut response: ExecutionResponse,
    sse: bool,
    interactions: bool,
) -> Result<ExecutionResponse, ExecutionError> {
    response.headers.remove(header::CONTENT_LENGTH);
    if sse {
        response.headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/event-stream"),
        );
        response
            .headers
            .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    }
    if sse {
        response = super::inference::finalize_response(response, true);
    } else {
        response.headers = crate::http::common::filtered_upstream_headers(&response.headers);
        response.headers.entry(header::CONTENT_TYPE)
            .or_insert(HeaderValue::from_static("text/plain; charset=utf-8"));
    }
    let input = response.body.into_data_stream();
    response.body = Body::from_stream(stream::unfold(
        (input, None::<bool>, SseDecoder::default(), false, false, response.headers.clone()),
        move |(mut input, mut framed, mut decoder, mut ended, ready, headers)| async move {
            loop {
                if !sse {
                    if let Some(frame) = decoder
                        .next_frame()
                        .or_else(|| if ended { decoder.finish() } else { None })
                    {
                        let data = event_data(&frame);
                        if !data.is_empty() && data != b"[DONE]" {
                            return Some((
                                Ok::<_, std::io::Error>(Bytes::from(data)),
                                (input, framed, decoder, ended, true, headers),
                            ));
                        }
                        continue;
                    }
                }
                if ended {
                    return None;
                }
                match input.next().await {
                    Some(Ok(bytes)) => {
                        if bytes.is_empty() {
                            continue;
                        }
                        if bytes.trim_ascii().is_empty() && sse {
                            continue;
                        }
                        let framed = *framed.get_or_insert_with(|| {
                            let trimmed = bytes.trim_ascii();
                            trimmed.starts_with(b"data:")
                                || trimmed.starts_with(b"event:")
                                || trimmed.starts_with(b":")
                        });
                        if !sse && framed {
                            if !decoder.push_bounded(&bytes) {
                                return Some((
                                    Err(std::io::Error::other(StreamPreparationFailure::message(
                                        StatusCode::INTERNAL_SERVER_ERROR,
                                        "upstream SSE frame exceeds 8 MiB",
                                        headers.clone(),
                                        StreamFailureOrigin::ProtocolValidation,
                                    ))),
                                    (input, Some(framed), decoder, true, ready, headers),
                                ));
                            }
                            continue;
                        }
                        let bytes = if sse && !framed {
                            Bytes::from(
                                [b"data: ".as_slice(), bytes.as_ref(), b"\n\n".as_slice()].concat(),
                            )
                        } else {
                            bytes
                        };
                        return Some((Ok(bytes), (input, Some(framed), decoder, false, true, headers)));
                    }
                    Some(Err(error)) => {
                        if !ready {
                            return Some((
                                Err(std::io::Error::other(error)),
                                (input, framed, decoder, true, ready, headers),
                            ));
                        }
                        let value = if interactions {
                            crate::http::common::error_body(
                                StatusCode::INTERNAL_SERVER_ERROR,
                                &error.to_string(),
                                false,
                            )
                        } else {
                            gemini_error(StatusCode::INTERNAL_SERVER_ERROR, &error.to_string())
                        };
                        let bytes = Bytes::from(if interactions {
                            format!("event: error\ndata: {value}\n\n")
                        } else {
                            if sse {
                                format!("{value}\n\n")
                            } else {
                                value.to_string()
                            }
                        });
                        ended = true;
                        return Some((Ok(bytes), (input, framed, decoder, ended, ready, headers)));
                    }
                    None => ended = true,
                }
            }
        },
    ));
    Ok(response)
}
