use super::*;
use crate::logging::{AttemptCapture, UpstreamRequest};

pub(crate) fn begin(
    context: &RequestContext,
    request: &PreparedRequest,
    credential: &CredentialSnapshot,
    websocket: bool,
) -> Option<AttemptCapture> {
    let capture = context.request_capture.as_ref()?;
    let info = UpstreamRequest {
        url: request.url.as_str(),
        method: request.method.as_str(),
        headers: &request.headers,
        body: &request.body,
        provider: &credential.provider,
        auth_id: &credential.id,
        auth_label: &credential.label,
        auth_type: if credential.attributes.contains_key("api_key") {
            "api-key"
        } else {
            "oauth"
        },
        auth_value: credential
            .attributes
            .get("api_key")
            .map(String::as_str)
            .or_else(|| {
                credential
                    .metadata
                    .get("access_token")
                    .and_then(Value::as_str)
            })
            .unwrap_or(""),
    };
    if websocket {
        capture.record_api_websocket_request(info).ok().flatten()
    } else {
        capture.record_api_request(info).ok().flatten()
    }
}

pub(crate) fn response(
    capture: Option<AttemptCapture>,
    status: StatusCode,
    headers: &HeaderMap,
    body: Body,
) -> Body {
    let Some(capture) = capture else { return body };
    let _ = capture.response_metadata(status.as_u16(), headers);
    Body::from_stream(stream::unfold(
        (body.into_data_stream(), capture),
        |(mut input, capture)| async move {
            input.next().await.map(|item| {
                match &item {
                    Ok(bytes) => {
                        let _ = capture.append_response_chunk(bytes);
                    }
                    Err(error) => {
                        let _ = capture.record_error(&error.to_string());
                    }
                }
                (item, (input, capture))
            })
        },
    ))
}
