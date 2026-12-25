use super::*;

impl AntigravityProvider {
    pub async fn execute(
        &self,
        mut prepared: PreparedExecution,
        _credential: Arc<CredentialSnapshot>,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> Result<ExecutionResponse, ExecutionError> {
        self.check_tos_pause(&cancel).await?;
        let state = prepared
            .state
            .as_ref()
            .and_then(|s| {
                if let crate::providers::PreparedState::Antigravity(state) = s {
                    Some(state.clone())
                } else {
                    None
                }
            })
            .ok_or_else(|| {
                failure(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "missing Antigravity prepared state",
                )
            })?;
        if state.compaction.is_some() {
            prepared.stream = false;
        }
        if prepared.stream {
            return self.execute_stream(prepared, state, context, cancel).await;
        }
        let mut request = prepared.request.clone();
        let mut usage = Value::Null;
        let mut observed_usage =
            super::super::gemini::usage::StreamUsage::new(&prepared.translated_payload);
        let mut merged = Value::Null;
        let mut total = 0usize;
        let mut headers = HeaderMap::new();
        let mut terminal = false;
        let mut replay = self.replay.turn(&state, &context);
        let mut continuation_token = None;
        for leg in 0..32 {
            let response = self
                .send_leg(
                    &request,
                    &state,
                    &context,
                    prepared.observation.as_ref(),
                    &cancel,
                    leg > 0,
                )
                .await?;
            let status = response.status;
            headers = response.headers;
            let bytes = bounded(response.body, &cancel, 256 * 1024 * 1024 - total).await?;
            total = total
                .checked_add(bytes.len())
                .ok_or_else(|| failure(StatusCode::BAD_GATEWAY, "response size overflow"))?;
            if !status.is_success() {
                return Err(upstream_error(status, headers, bytes));
            }
            if let Some(obs) = &prepared.observation {
                obs.mark_accepted();
            }
            let raw: Value = serde_json::from_slice(&bytes)
                .map_err(|e| failure(StatusCode::BAD_GATEWAY, e.to_string()))?;
            if let Some(error) = rpc_error(&raw, &headers) {
                self.invalidate_replay(&state, error.status, &error.body, &cancel)
                    .await;
                self.credits_response(
                    &state.credential,
                    &prepared.upstream_model,
                    context.antigravity_credits,
                    error.status,
                    &error.headers,
                    &error.body,
                    &cancel,
                )
                .await?;
                return Err(error);
            }
            if prepared.operation.as_ref() == "count_tokens" {
                let count = raw["totalTokens"].as_i64().ok_or_else(|| {
                    failure(StatusCode::BAD_GATEWAY, "upstream omitted totalTokens")
                })?;
                if let Some(obs) = &prepared.observation {
                    obs.mark_terminal();
                }
                return Ok(ExecutionResponse {
                    status,
                    headers,
                    body: Body::from(antigravity::translate_count(
                        &prepared.source_format,
                        count,
                        bytes,
                    )),
                    incomplete: false,
                    metadata: BTreeMap::new(),
                });
            }
            let mut raw = codec::response(raw);
            self.grounding(&mut raw, &state.credential, &cancel).await;
            if state.compaction.is_none() {
                self.replay
                    .observe(
                        &raw,
                        &state.credential,
                        &prepared.upstream_model,
                        self.home.as_deref(),
                        &cancel,
                    )
                    .await;
            }
            replay.accumulator.push(&raw);
            let root = raw.get("response").unwrap_or(&raw);
            usage = accumulate_usage(&usage, root.get("usageMetadata").unwrap_or(&Value::Null))?;
            if !usage.is_null() {
                raw["response"]["usageMetadata"] = usage.clone();
            }
            if let Some(detail) = observed_usage.observe("antigravity", &raw)
                && let Some(obs) = &prepared.observation
            {
                obs.replace_primary_detail(Value::Object(detail.clone()));
            }
            let token = codec::continuation(&raw)?.map(str::to_owned);
            continuation_token = token.clone();
            merge_response(&mut merged, &raw);
            if state.native_continuation || token.is_none() {
                terminal = token.is_none() && raw.pointer("/response/candidates/0").is_some();
                break;
            }
            if leg == 31 {
                if let Some(candidate) = merged.pointer_mut("/response/candidates/0") {
                    candidate["finishReason"] = json!("MAX_TOKENS");
                }
                terminal = true;
                break;
            }
            request = self
                .continuation(
                    &prepared,
                    &state,
                    &context,
                    token.as_deref().unwrap(),
                    &cancel,
                )
                .await?;
        }
        if !usage.is_null() {
            merged["response"]["usageMetadata"] = usage;
        }
        if let Some(message) =
            super::super::gemini::semantics::check_nonstream(&merged, &prepared.source_format, true)
        {
            return Err(super::super::gemini::semantics::error(message));
        }
        let bytes = super::super::gemini::hooks::before(
            &prepared,
            &context,
            codec::encode(&merged),
            &cancel,
        )
        .await;
        let output =
            if antigravity::Pair::from_format(&prepared.source_format, "antigravity").is_some() {
                antigravity::translate_nonstream(
                    &prepared.source_format,
                    &prepared.upstream_model,
                    prepared.original_payload.clone(),
                    prepared.translated_payload.clone(),
                    bytes,
                    &context,
                    None,
                )?
            } else {
                super::super::gemini::hooks::fallback(&prepared, &context, bytes.clone(), &cancel)
                    .await
                    .unwrap_or(bytes)
            };
        if state.native_continuation
            && let Some(token) = &continuation_token
        {
            self.replay.handoff(&state, &context, token, &mut replay);
        } else if terminal && state.compaction.is_none() {
            self.publish_replay(&mut replay, &context, &cancel).await;
        }
        let output = super::super::gemini::hooks::after(&prepared, &context, output, &cancel).await;
        let output = if let Some(compaction) = &state.compaction {
            if compaction.stream {
                headers.insert(
                    http::header::CONTENT_TYPE,
                    HeaderValue::from_static("text/event-stream"),
                );
            }
            compaction::response(compaction, &output)?
        } else {
            output
        };
        self.credits_response(
            &state.credential,
            &prepared.upstream_model,
            context.antigravity_credits,
            StatusCode::OK,
            &headers,
            &[],
            &cancel,
        )
        .await?;
        if terminal {
            if let Some(obs) = &prepared.observation {
                obs.mark_terminal();
            }
        }
        headers.remove(http::header::CONTENT_LENGTH);
        Ok(ExecutionResponse {
            status: StatusCode::OK,
            headers,
            body: Body::from(output),
            incomplete: !terminal,
            metadata: BTreeMap::new(),
        })
    }
}
pub(super) fn accumulate_usage(previous: &Value, current: &Value) -> Result<Value, ExecutionError> {
    if current.is_null() {
        return Ok(previous.clone());
    }
    if previous.is_null() {
        return Ok(current.clone());
    }
    let mut out = current.clone();
    for field in [
        "promptTokenCount",
        "cachedContentTokenCount",
        "toolUsePromptTokenCount",
    ] {
        if out.get(field).is_none() {
            if let Some(value) = previous.get(field) {
                out[field] = value.clone();
            }
        }
    }
    for field in ["candidatesTokenCount", "thoughtsTokenCount"] {
        if previous.get(field).is_some() || current.get(field).is_some() {
            let value = previous[field]
                .as_i64()
                .unwrap_or_default()
                .checked_add(current[field].as_i64().unwrap_or_default())
                .ok_or_else(|| failure(StatusCode::BAD_GATEWAY, "antigravity usage overflow"))?;
            out[field] = json!(value);
        }
    }
    for field in [
        "promptTokensDetails",
        "cacheTokensDetails",
        "cachedContentTokenDetails",
        "toolUsePromptTokensDetails",
        "candidatesTokensDetails",
    ] {
        if field != "candidatesTokensDetails" {
            if out.get(field).is_none() {
                if let Some(value) = previous.get(field) {
                    out[field] = value.clone();
                }
            }
            continue;
        }
        let mut items = previous[field].as_array().cloned().unwrap_or_default();
        for item in current[field].as_array().into_iter().flatten() {
            if let Some(old) = items
                .iter_mut()
                .find(|old| old["modality"] == item["modality"])
            {
                let count = old["tokenCount"]
                    .as_i64()
                    .unwrap_or_default()
                    .checked_add(item["tokenCount"].as_i64().unwrap_or_default())
                    .ok_or_else(|| {
                        failure(
                            StatusCode::BAD_GATEWAY,
                            "antigravity modality usage overflow",
                        )
                    })?;
                old["tokenCount"] = json!(count);
            } else {
                items.push(item.clone());
            }
        }
        if !items.is_empty() {
            out[field] = json!(items);
        }
    }
    let total = [
        "promptTokenCount",
        "candidatesTokenCount",
        "thoughtsTokenCount",
        "toolUsePromptTokenCount",
    ]
    .iter()
    .try_fold(0i64, |sum, field| {
        sum.checked_add(out[*field].as_i64().unwrap_or_default())
    })
    .ok_or_else(|| failure(StatusCode::BAD_GATEWAY, "antigravity total usage overflow"))?;
    out["totalTokenCount"] = json!(total);
    Ok(out)
}
fn merge_response(merged: &mut Value, next: &Value) {
    if merged.is_null() {
        *merged = next.clone();
        return;
    }
    let old = merged
        .pointer("/response/candidates/0/content/parts")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    *merged = next.clone();
    if !old.is_empty() {
        if merged["response"]["candidates"]
            .as_array()
            .is_none_or(Vec::is_empty)
        {
            merged["response"]["candidates"] = json!([{}]);
        }
        let candidate = &mut merged["response"]["candidates"][0];
        if !candidate["content"].is_object() {
            candidate["content"] = json!({"role": "model"});
        }
        let mut all = old;
        if let Some(parts) = candidate["content"]["parts"].as_array_mut() {
            all.append(parts);
        }
        candidate["content"]["parts"] = json!(all);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn continuation_usage_matches_pinned_go() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/compat/gemini/native-codec.json"
        ))
        .unwrap();
        assert_eq!(
            accumulate_usage(&fixture["usage"]["previous"], &fixture["usage"]["current"]).unwrap(),
            fixture["usage"]["result"]
        );
    }
}
