use super::*;

const TPU: &[&str] = &[
    "prefill_queue_overloaded",
    "overloaded prefill queue",
    "prefill_queue_preempted",
    "overloaded local recovery queue",
    "overloaded_too_many_retries_per_request",
    "overloaded_too_many_retries_per_stub",
    "thread is cancelled before we get prefill results",
    "pony address resolution failed",
    "decode_preempted",
    "preempted out of decode queue",
    "tpu device returned error",
    "tpu_execute_error",
    "throttled_task_limit",
    "incomplete envelope: unexpected eof",
    "model unreachable due to incomplete envelope: unexpected eof",
];
const PLAIN_502: &[&str] = &[
    "502 bad gateway",
    "502: bad gateway",
    "http 502",
    "status 502",
    "code 502)",
    "code: 502",
];
pub(super) const HARD: &[&str] = &[
    "MONETIZATION_DENIED",
    "USER_SPEND_CAP_EXCEEDED",
    "USER_SPEND_CAP_EXHAUSTED",
    "PREPAID_BALANCE_EXCEEDED",
    "PREPAID_BALANCE_EXHAUSTED",
    "PROJECT_SPEND_CAP_EXCEEDED",
    "PROJECT_SPEND_CAP_EXHAUSTED",
    "INSUFFICIENT_CREDITS",
    "INSUFFICIENT_G1_CREDITS_BALANCE",
    "GEMINI_ENTERPRISE_USER_QUOTA_EXCEEDED",
    "GEMINI_ENTERPRISE_USER_QUOTA_EXHAUSTED",
    "CREDITS_EXHAUSTED",
    "FREE_TIER_LIMIT_EXCEEDED",
    "FREE_TIER_LIMIT_EXHAUSTED",
    "BILLING_ACCOUNT_SPEND_CAP_EXCEEDED",
    "BILLING_ACCOUNT_SPEND_CAP_EXHAUSTED",
    "BILLING_ACCOUNT_SPEND_LIMIT_EXCEEDED",
    "BILLING_ACCOUNT_SPEND_LIMIT_EXHAUSTED",
];

fn reasons(value: &Value) -> impl Iterator<Item = &str> {
    policy::details(value).filter_map(|detail| detail["reason"].as_str())
}
pub(super) fn delay(headers: &HeaderMap, value: &Value) -> Option<Duration> {
    let mut delay = headers
        .get(http::header::RETRY_AFTER)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok())
        .map(Duration::from_secs);
    for detail in value
        .pointer("/error/details")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        if detail["@type"]
            .as_str()
            .is_some_and(|kind| kind.ends_with("/google.rpc.RetryInfo"))
        {
            if let Some(raw) = detail["retryDelay"]
                .as_str()
                .and_then(|v| v.strip_suffix('s'))
            {
                if let Ok(seconds) = raw.parse::<f64>() {
                    if seconds.is_finite() && seconds >= 0.0 {
                        delay = Duration::try_from_secs_f64(seconds).ok();
                    }
                }
            }
        }
    }
    delay
}
fn retryable(
    status: StatusCode,
    headers: &HeaderMap,
    raw: &[u8],
    continuation: bool,
) -> Option<Option<Duration>> {
    let value: Value = serde_json::from_slice(raw).unwrap_or(Value::Null);
    let policy = policy::classify(&value);
    if policy.credential_terminal || policy.request_terminal {
        return None;
    }
    let value = value.as_array().and_then(|v| v.first()).unwrap_or(&value);
    let delay = delay(headers, value);
    if delay.is_some_and(|v| v > Duration::from_secs(if continuation { 60 } else { 240 })) {
        return None;
    }
    if status == StatusCode::TOO_MANY_REQUESTS
        && reasons(value).any(|reason| {
            !reason.is_empty()
                && reason != "MODEL_CAPACITY_EXHAUSTED"
                && !TPU.iter().any(|marker| marker.eq_ignore_ascii_case(reason))
        })
    {
        return None;
    }
    if reasons(value).any(|reason| {
        HARD.contains(&reason)
            || matches!(
                reason,
                "QUOTA_EXHAUSTED"
                    | "RATE_LIMIT_EXCEEDED"
                    | "TOS_VIOLATION"
                    | "ACCOUNT_SUSPENDED"
                    | "LOCATION_NOT_ELIGIBLE"
            )
    }) {
        return None;
    }
    let lower = String::from_utf8_lossy(raw).to_lowercase();
    if status == StatusCode::TOO_MANY_REQUESTS
        && [
            "per day",
            "billing account",
            "individual quota reached",
            "generate_content_tokens_per_model_per_user",
        ]
        .iter()
        .any(|marker| lower.contains(marker))
    {
        return None;
    }
    let tpu = TPU.iter().any(|marker| lower.contains(marker));
    let plain = PLAIN_502.iter().any(|marker| lower.contains(marker));
    match status.as_u16() {
        503 if continuation => Some(delay),
        429 if reasons(value).any(|reason| reason == "MODEL_CAPACITY_EXHAUSTED") || tpu => {
            Some(None)
        }
        500 | 502 | 503 | 504 if (status.as_u16() != 504 || continuation) && (tpu || plain) => {
            Some(if continuation { delay } else { None })
        }
        400 if lower.contains("incomplete envelope: unexpected eof") => {
            Some(if continuation { delay } else { None })
        }
        _ => None,
    }
}
async fn preflight(
    mut response: TransportResponse,
    cancel: &CancellationToken,
) -> Result<(TransportResponse, Option<Bytes>), ExecutionError> {
    use futures_util::{StreamExt, stream};
    let mut input = response.body.into_data_stream();
    let mut prefix = bytes::BytesMut::new();
    let mut scanned = 0;
    let error = loop {
        while let Some(end) = prefix[scanned..].iter().position(|b| *b == b'\n') {
            let end = scanned + end + 1;
            let line = prefix[scanned..end].trim_ascii();
            scanned = end;
            if !line.starts_with(b"data:") {
                continue;
            }
            let data = crate::translate::gemini::event_data(line);
            if data.is_empty() {
                continue;
            }
            let value = serde_json::from_slice::<Value>(data).unwrap_or(Value::Null);
            let error = rpc_error(&value, &response.headers).map(|_| Bytes::copy_from_slice(data));
            let prefix = prefix.freeze();
            response.body = Body::from_stream(
                stream::once(async move { Ok::<_, axum::Error>(prefix) }).chain(input),
            );
            return Ok((response, error));
        }
        match tokio::select! { biased; _ = cancel.cancelled() => return Err(cancelled()), item = input.next() => item }
        {
            Some(Ok(bytes)) => {
                if prefix.len().saturating_add(bytes.len()) > 256 * 1024 * 1024 {
                    return Err(failure(
                        StatusCode::BAD_GATEWAY,
                        "Antigravity frame exceeds scanner limit",
                    ));
                }
                prefix.extend_from_slice(&bytes);
            }
            Some(Err(error)) => return Err(failure(StatusCode::BAD_GATEWAY, error.to_string())),
            None => {
                let data = crate::translate::gemini::event_data(prefix[scanned..].trim_ascii());
                break serde_json::from_slice::<Value>(data)
                    .ok()
                    .and_then(|value| rpc_error(&value, &response.headers))
                    .map(|_| Bytes::copy_from_slice(data));
            }
        }
    };
    response.body = Body::from(prefix.freeze());
    Ok((response, error))
}

impl AntigravityProvider {
    pub(super) async fn send_leg(
        &self,
        request: &PreparedRequest,
        state: &PreparedState,
        context: &RequestContext,
        observation: Option<&ExecutionObservation>,
        cancel: &CancellationToken,
        continuation: bool,
    ) -> Result<TransportResponse, ExecutionError> {
        let credential = &state.credential;
        self.check_tos_pause(cancel).await?;
        let aicode_request = request.url.path().starts_with("/v1alpha");
        let location_generation = if aicode_request {
            auth::aicode::check_probe(credential)?;
            auth::aicode::location_generation(credential)
        } else {
            0
        };
        let mut request = request.clone();
        let mut credential = credential.clone();
        let mut refreshed = false;
        let mut attempt = 0;
        let error_policy = crate::core::request_scoped::Policy {
            rules: crate::core::request_scoped::resolve_rules(&credential, &self.config),
            refresh_unauthorized: false,
        };
        loop {
            let capture =
                crate::providers::gemini::capture::begin(context, &request, &credential, false);
            let response = match self.send(&request, &credential, cancel).await {
                Ok(mut response) => {
                    if let Some(observation) = observation {
                        observation.observe_response_headers(&response.headers);
                    }
                    response.body = crate::providers::gemini::capture::response(
                        capture.clone(),
                        response.status,
                        &response.headers,
                        response.body,
                    );
                    response
                }
                Err(error)
                    if attempt < 3
                        && TPU
                            .iter()
                            .any(|marker| error.message.to_lowercase().contains(marker))
                        && !cancel.is_cancelled() =>
                {
                    if let Some(capture) = &capture {
                        let _ = capture.record_error(&error.message);
                    }
                    tokio::select! { _ = cancel.cancelled() => return Err(cancelled()), _ = tokio::time::sleep(Duration::from_millis(100 << attempt)) => {} }
                    attempt += 1;
                    continue;
                }
                Err(error) => {
                    if let Some(capture) = &capture {
                        let _ = capture.record_error(&error.message);
                    }
                    return Err(error);
                }
            };
            let streaming = response.status.is_success()
                && request.url.path().ends_with(":streamGenerateContent");
            let (response, first_error) = if streaming {
                preflight(response, cancel).await?
            } else {
                (response, None)
            };
            if streaming && first_error.is_none() {
                if aicode_request {
                    auth::aicode::clear_location(&credential, location_generation);
                }
                return Ok(response);
            }
            let status = response.status;
            let headers = response.headers;
            let body = match first_error {
                Some(error) => error,
                None => bounded(response.body, cancel, 256 * 1024 * 1024).await?,
            };
            let raw: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
            let value = raw.as_array().and_then(|v| v.first()).unwrap_or(&raw);
            let effective = if status.is_success() {
                rpc_error(&raw, &headers)
                    .map(|error| error.status)
                    .unwrap_or(status)
            } else {
                status
            };
            self.invalidate_replay(state, effective, &body, cancel)
                .await;
            self.apply_tos_pause(effective, &body, cancel).await;
            if aicode_request {
                if effective.is_success() {
                    auth::aicode::clear_location(&credential, location_generation);
                } else {
                    auth::aicode::observe_error(
                        &credential,
                        auth::aicode::classify(effective, &body),
                        false,
                        &self.aicode_tokens,
                    );
                }
            }
            let action = error_policy.action(effective.as_u16(), &String::from_utf8_lossy(&body));
            if effective == StatusCode::UNAUTHORIZED
                && !refreshed
                && action.is_none()
                && !policy::classify(&raw).request_terminal
                && !cancel.is_cancelled()
                && value.get("error").is_some_and(Value::is_object)
                && !reasons(&raw).any(|reason| !matches!(reason, "ACCESS_TOKEN_EXPIRED" | ""))
            {
                refreshed = true;
                let rejected = request
                    .headers
                    .get(http::header::AUTHORIZATION)
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.strip_prefix("Bearer "))
                    .unwrap_or("")
                    .to_owned();
                let aicode = request.url.path().starts_with("/v1alpha");
                let next = if aicode {
                    self.aicode_tokens
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .retain(|_, (_, token)| token != &rejected);
                    self.aicode_token(&credential, cancel).await
                } else {
                    match self.refresh(credential.clone(), cancel.clone()).await {
                        Ok(next) => {
                            credential = next;
                            if let Some(observation) = observation {
                                observation.observe_access_token_fingerprint(&credential);
                            }
                            Ok(token(&credential).to_owned())
                        }
                        Err(error) => Err(error),
                    }
                };
                match next {
                    Ok(next) if !next.is_empty() && next != rejected => {
                        request.headers.insert(
                            http::header::AUTHORIZATION,
                            HeaderValue::from_str(&format!("Bearer {next}"))
                                .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?,
                        );
                        continue;
                    }
                    Err(error) if matches!(error.status.as_u16(), 408 | 429) || aicode => {
                        return Err(error);
                    }
                    _ => {}
                }
            }
            if attempt < 3 && !action.is_some_and(|action| !action.continues()) {
                if let Some(hint) = retryable(effective, &headers, &body, continuation) {
                    let base = Duration::from_millis(100 << attempt);
                    let backoff = if continuation {
                        let mut random = [0; 8];
                        getrandom::fill(&mut random).map_err(|e| {
                            failure(StatusCode::INTERNAL_SERVER_ERROR, e.to_string())
                        })?;
                        let half = base.as_nanos() as u64 / 2;
                        Duration::from_nanos(half + u64::from_ne_bytes(random) % (half + 1))
                            .max(hint.unwrap_or_default())
                    } else {
                        base.min(hint.unwrap_or(Duration::MAX))
                    };
                    tokio::select! { _ = cancel.cancelled() => return Err(cancelled()), _ = tokio::time::sleep(backoff) => {} }
                    attempt += 1;
                    continue;
                }
            }
            if !effective.is_success() && !request.url.path().ends_with(":countTokens") {
                self.credits_response(
                    &credential,
                    &context.requested_model,
                    context.antigravity_credits,
                    effective,
                    &headers,
                    &body,
                    cancel,
                )
                .await?;
            }
            return Ok(TransportResponse {
                status: if effective.is_success() {
                    status
                } else {
                    effective
                },
                headers,
                body: Body::from(body),
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn same_auth_retry_is_bounded_by_quota_policy_and_server_delay() {
        let headers = HeaderMap::new();
        assert!(
            retryable(
                StatusCode::SERVICE_UNAVAILABLE,
                &headers,
                br#"{"error":{"message":"TPU_EXECUTE_ERROR"}}"#,
                false
            )
            .is_some()
        );
        assert!(retryable(StatusCode::TOO_MANY_REQUESTS, &headers, br#"{"error":{"message":"TPU_EXECUTE_ERROR","details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"QUOTA_EXHAUSTED"}]}}"#, false).is_none());
        let mut headers = headers;
        headers.insert("retry-after", HeaderValue::from_static("241"));
        assert!(
            retryable(
                StatusCode::SERVICE_UNAVAILABLE,
                &headers,
                br#"{"error":{"message":"TPU_EXECUTE_ERROR"}}"#,
                false
            )
            .is_none()
        );
    }
}

#[cfg(test)]
mod rpc_contract {
    use super::*;
    #[test]
    fn canonical_numeric_codes_match_pinned_go_for_array_and_object_envelopes() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/compat/gemini/rpc-status.json"
        ))
        .unwrap();
        for (index, expected) in fixture["rpc_codes"].as_array().unwrap().iter().enumerate() {
            let error =
                json!({"error":{"code":index + 1,"status":"UNAVAILABLE","message":"fixture"}});
            for envelope in [error.clone(), json!([error])] {
                assert_eq!(
                    rpc_error(&envelope, &HeaderMap::new())
                        .unwrap()
                        .status
                        .as_u16() as u64,
                    expected.as_u64().unwrap()
                );
            }
        }
    }
}

#[cfg(test)]
mod preflight_contract {
    use super::*;
    use futures_util::stream;
    #[tokio::test]
    async fn fragmented_first_error_is_detected_before_headers_and_success_is_lossless() {
        let response = TransportResponse {
            status: StatusCode::OK,
            headers: HeaderMap::new(),
            body: Body::from_stream(stream::iter([
                Ok::<_, std::io::Error>(Bytes::from_static(
                    b": ping\n\ndata: {\"error\":{\"code\":14,",
                )),
                Ok(Bytes::from_static(b"\"status\":\"UNAVAILABLE\"}}\n\n")),
            ])),
        };
        let (_, error) = preflight(response, &CancellationToken::new())
            .await
            .unwrap();
        let value: Value = serde_json::from_slice(&error.unwrap()).unwrap();
        assert_eq!(
            rpc_error(&value, &HeaderMap::new()).unwrap().status,
            StatusCode::SERVICE_UNAVAILABLE
        );
        let bytes = Bytes::from_static(
            b": ping\n\ndata: {\"response\":{\"candidates\":[]}}\n\ndata: trailing\n\n",
        );
        let response = TransportResponse {
            status: StatusCode::OK,
            headers: HeaderMap::new(),
            body: Body::from(bytes.clone()),
        };
        let (response, error) = preflight(response, &CancellationToken::new())
            .await
            .unwrap();
        assert!(error.is_none());
        assert_eq!(
            bounded(response.body, &CancellationToken::new(), 4096)
                .await
                .unwrap(),
            bytes
        );
    }
}
