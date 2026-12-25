use oxyproxy_api::usage::{
    TokenBreakdown, normalize_detail, parse_gemini, parse_interactions, parse_provider,
    sanitize_detail,
};
use serde_json::{Value, json};

#[test]
fn interactions_preserves_independent_cached_and_authoritative_read_counts() {
    for (cache, cached, read) in [
        (json!({"cached_tokens":7,"cache_read_tokens":0}), 7, 0),
        (json!({"cached_tokens":7,"cacheReadTokens":2}), 7, 2),
        (json!({"cache_read_tokens":3}), 0, 3),
        (json!({"cached_tokens":7}), 7, 7),
        (json!({"total_cached_tokens":0}), 0, 0),
        (json!({"cached_tokens":-1}), -1, 0),
    ] {
        let mut usage = json!({"input_tokens":10,"output_tokens":1});
        usage
            .as_object_mut()
            .unwrap()
            .extend(cache.as_object().unwrap().clone());
        let detail = parse_interactions(&json!({"usage":usage})).unwrap();
        assert_eq!(detail["cached_tokens"], cached, "{usage}");
        assert_eq!(detail["cache_read_tokens"], read, "{usage}");
        assert_eq!(
            detail["token_breakdown"]["input"]["cache_read_tokens"],
            read
        );
        assert_eq!(detail["token_breakdown"]["quality"], "complete");
        assert_eq!(detail["total_tokens"], 11);
        let normalized = normalize_detail(&detail, "interactions", "");
        assert_eq!(normalized["cached_tokens"], cached);
        assert_eq!(normalized["cache_read_tokens"], read);
        assert_eq!(normalized["token_breakdown"], detail["token_breakdown"]);
    }
}

#[test]
fn gemini_and_interactions_reject_invalid_component_sums_without_signed_cancellation() {
    for interactions in [false, true] {
        for (prompt, tool, output, reasoning, reported_total, input, total) in [
            (10, -1, 0, 0, Some(9), 0, 9),
            (-1, 10, 0, 0, Some(9), 0, 9),
            (i64::MAX, 1, 0, 0, Some(9), 0, 9),
            (10, -1, 0, 0, None, 0, 0),
            (i64::MAX, 1, 0, 0, None, 0, 0),
            (4, 0, 5, -1, None, 4, 0),
            (4, 0, -1, 5, None, 4, 0),
            (4, 0, 5, -1, Some(8), 4, 8),
            (i64::MAX, 0, 1, 0, None, i64::MAX, 0),
            (0, 0, i64::MAX, 1, None, 0, 0),
            (0, 0, i64::MAX, 1, Some(9), 0, 9),
        ] {
            let mut usage = if interactions {
                json!({"input_tokens":prompt,"tool_use_tokens":tool,"output_tokens":output,"reasoning_tokens":reasoning})
            } else {
                json!({"promptTokenCount":prompt,"toolUsePromptTokenCount":tool,"candidatesTokenCount":output,"thoughtsTokenCount":reasoning})
            };
            if let Some(reported_total) = reported_total {
                usage[if interactions {
                    "total_tokens"
                } else {
                    "totalTokenCount"
                }] = json!(reported_total);
            }
            let detail = if interactions {
                parse_interactions(&json!({"usage":usage}))
            } else {
                parse_gemini(&json!({"usageMetadata":usage}))
            }
            .unwrap();
            assert_eq!(detail["input_tokens"], input, "{usage}");
            assert_eq!(detail["output_tokens"], output, "{usage}");
            assert_eq!(detail["reasoning_tokens"], reasoning, "{usage}");
            assert_eq!(detail["total_tokens"], total, "{usage}");
            let breakdown = &detail["token_breakdown"];
            assert_eq!(breakdown["quality"], "inconsistent", "{usage}");
            assert_eq!(breakdown["total_tokens"], total, "{usage}");
            assert_eq!(breakdown["unclassified_tokens"], total, "{usage}");
            assert_eq!(breakdown["input"]["total_tokens"], 0);
            assert_eq!(breakdown["output"]["total_tokens"], 0);
            assert!(
                serde_json::from_value::<TokenBreakdown>(breakdown.clone())
                    .unwrap()
                    .valid()
            );
            assert_eq!(
                normalize_detail(
                    &detail,
                    if interactions {
                        "interactions"
                    } else {
                        "gemini"
                    },
                    ""
                )["token_breakdown"],
                *breakdown
            );
        }
    }
}

#[test]
fn gemini_and_interactions_keep_accepted_cache_and_separate_reasoning_accounting() {
    for interactions in [false, true] {
        for (prompt, tool, output, reasoning) in [(7, 3, 2, 1), (i64::MAX - 4, 1, 2, 1)] {
            let detail = if interactions {
                parse_interactions(&json!({"usage":{
                    "input_tokens":prompt,"tool_use_tokens":tool,
                    "output_tokens":output,"reasoning_tokens":reasoning,
                    "cached_tokens":2,"cache_read_tokens":2,"cache_creation_tokens":1
                }}))
            } else {
                parse_gemini(&json!({"usageMetadata":{
                    "promptTokenCount":prompt,"toolUsePromptTokenCount":tool,
                    "candidatesTokenCount":output,"thoughtsTokenCount":reasoning,
                    "cachedContentTokenCount":2
                }}))
            }
            .unwrap();
            assert_eq!(detail["input_tokens"], prompt + tool);
            assert_eq!(detail["output_tokens"], output);
            assert_eq!(detail["reasoning_tokens"], reasoning);
            assert_eq!(detail["total_tokens"], prompt + tool + output + reasoning);
            let breakdown = &detail["token_breakdown"];
            assert_eq!(breakdown["quality"], "complete");
            assert_eq!(breakdown["input"]["cache_read_tokens"], 2);
            assert_eq!(
                breakdown["input"]["cache_write_tokens"],
                i64::from(interactions)
            );
            assert_eq!(breakdown["output"]["total_tokens"], output + reasoning);
            assert_eq!(breakdown["output"]["non_reasoning_tokens"], output);
            assert_eq!(breakdown["output"]["reasoning_tokens"], reasoning);
            assert!(
                serde_json::from_value::<TokenBreakdown>(breakdown.clone())
                    .unwrap()
                    .valid()
            );
        }
    }
}

#[test]
fn interactions_uses_nonempty_typed_response_tiers_in_nested_precedence_order() {
    for (response_tier, root_tier, interaction_tier, expected) in [
        (
            json!(" priority "),
            json!("flex"),
            json!("batch"),
            Some("priority"),
        ),
        (json!("  "), json!(" flex "), json!("batch"), Some("flex")),
        (json!(false), json!(7), json!(" batch "), Some("batch")),
        (
            Value::Null,
            Value::Null,
            json!("priority"),
            Some("priority"),
        ),
        (json!(""), json!(" "), json!(true), None),
    ] {
        let detail = parse_interactions(&json!({
            "response":{"service_tier":response_tier},
            "service_tier":root_tier,
            "interaction":{"service_tier":interaction_tier,"usage":{
                "input_tokens":4,"output_tokens":2,"service_tier":"usage-tier"
            }}
        }))
        .unwrap();
        assert_eq!(
            detail.get("response_service_tier").and_then(Value::as_str),
            expected
        );
        assert_eq!(detail["token_breakdown"]["quality"], "complete");
        assert_eq!(detail["total_tokens"], 6);
    }
}

#[test]
fn provider_costs_require_root_cost_and_byok_with_numeric_nested_inference_costs() {
    for provider in ["openai", "claude", "interactions"] {
        for invalid in [
            json!({"cost_details":{"cost":1.25,"cost_in_usd_ticks":9,"is_byok":true}}),
            json!({"cost":"1.25","cost_in_usd_ticks":"9","is_byok":0,
                "cost_details":{"upstream_inference_cost":"0.5","upstream_inference_prompt_cost":false,"upstream_inference_completions_cost":null}}),
        ] {
            let mut usage = json!({"input_tokens":2,"output_tokens":1});
            usage
                .as_object_mut()
                .unwrap()
                .extend(invalid.as_object().unwrap().clone());
            let detail = parse_provider(provider, &json!({"usage":usage})).unwrap();
            assert!(detail.get("cost_details").is_none(), "{provider}: {usage}");
            assert_eq!(detail["token_breakdown"]["quality"], "complete");
            assert_eq!(detail["total_tokens"], 3);
        }
        let detail = parse_provider(
            provider,
            &json!({"usage":{
                "input_tokens":2,"output_tokens":1,"cost":0,"cost_in_usd_ticks":0,"is_byok":false,
                "cost_details":{"cost":99,"is_byok":true,"upstream_inference_cost":0,
                    "upstream_inference_prompt_cost":0.25,"upstream_inference_completions_cost":0.5}
            }}),
        )
        .unwrap();
        assert_eq!(
            detail["cost_details"],
            json!({
                "cost":0,"cost_in_usd_ticks":0,"is_byok":false,"upstream_inference_cost":0,
                "upstream_inference_prompt_cost":0.25,"upstream_inference_completions_cost":0.5
            })
        );
        assert_eq!(
            normalize_detail(&detail, provider, "")["cost_details"],
            detail["cost_details"]
        );
    }
}

#[test]
fn sanitization_enforces_cpa_field_types_while_preserving_optional_zero_values() {
    let sanitized = sanitize_detail(&json!({
        "input_tokens":0,"output_tokens":1.5,"cached_tokens":"2","image_count":false,
        "response_service_tier":false,"upstream_service_tier":"priority",
        "media_counts":{"prompt_media":0,"completion_media":"2","prompt_audio":false,"audio_seconds":0.125},
        "tool_usage_details":{"web_search_calls":0,"file_search_calls":"2","mcp_calls":false,"extra":{"valid":0,"wrong":"1"}},
        "cost_details":{"cost":0,"cost_in_usd_ticks":"3","is_byok":false,
            "upstream_inference_cost":true,"upstream_inference_prompt_cost":0.25},
        "image_details":{"size":"1024x1024","quality":5,"background":false},
        "requested_image_details":{"quality":"high","size":1024},
        "cache_details":{"mode":"auto","ttl":5,"retention":true,"ephemeral_5m_input_tokens":0,
            "ephemeral_1h_input_tokens":"2","by_ttl":{"5m":0,"bad":false}},
        "token_breakdown":{"schema_version":2,"quality":"complete","total_tokens":"5","unclassified_tokens":false,
            "input":{"total_tokens":0,"uncached_tokens":"1"},"output":{"total_tokens":0,"reasoning_tokens":false}},
        "iterations":[{"type":"model","model":false,"input_tokens":0,"output_tokens":"1","thinking_tokens":true,
            "cache_creation":{"mode":"auto","ttl":5,"ephemeral_5m_input_tokens":0}}]
    }));
    assert_eq!(
        sanitized,
        json!({
            "input_tokens":0,"upstream_service_tier":"priority",
            "media_counts":{"prompt_media":0,"audio_seconds":0.125},
            "tool_usage_details":{"web_search_calls":0,"extra":{"valid":0}},
            "cost_details":{"cost":0,"is_byok":false,"upstream_inference_prompt_cost":0.25},
            "image_details":{"size":"1024x1024"},"requested_image_details":{"quality":"high"},
            "cache_details":{"mode":"auto","ephemeral_5m_input_tokens":0,"by_ttl":{"5m":0}},
            "token_breakdown":{"schema_version":2,"quality":"complete","input":{"total_tokens":0},"output":{"total_tokens":0}},
            "iterations":[{"type":"model","input_tokens":0,"cache_creation":{
                "mode":"auto","ephemeral_5m_input_tokens":0,"by_ttl":{"5m":0}
            }}]
        })
    );
}

#[test]
fn numeric_cost_and_duration_observations_keep_raw_decimal_precision() {
    let response: Value = serde_json::from_str(r#"{"usage":{
        "input_tokens":2,"output_tokens":1,
        "cost":0.12345678901234567890123456789,"cost_in_usd_ticks":9223372036854775807,"is_byok":false,
        "cost_details":{"upstream_inference_cost":0.00000000000000000000000000001},
        "media_counts":{"audio_seconds":0.12345678901234567890123456789}
    }}"#).unwrap();
    let detail = parse_provider("openai", &response).unwrap();
    let normalized = normalize_detail(&detail, "openai", "");
    assert_eq!(
        normalized["cost_details"]["cost"].to_string(),
        "0.12345678901234567890123456789"
    );
    assert_eq!(normalized["cost_details"]["cost_in_usd_ticks"], i64::MAX);
    assert_eq!(
        normalized["cost_details"]["upstream_inference_cost"],
        response["usage"]["cost_details"]["upstream_inference_cost"]
    );
    assert_eq!(
        normalized["media_counts"]["audio_seconds"].to_string(),
        "0.12345678901234567890123456789"
    );
    assert_eq!(normalized["token_breakdown"]["quality"], "complete");
}

#[test]
fn interactions_root_usage_presence_wins_over_nested_nonzero_usage() {
    let detail = parse_interactions(&json!({
        "usage":{"input_tokens":0,"output_tokens":0,"cached_tokens":0,"cache_read_tokens":0},
        "total_usage":{"input_tokens":9,"output_tokens":3},
        "interaction":{"service_tier":"priority","usage":{"input_tokens":7,"output_tokens":2}}
    }))
    .unwrap();
    for field in [
        "input_tokens",
        "output_tokens",
        "total_tokens",
        "cached_tokens",
        "cache_read_tokens",
    ] {
        assert_eq!(detail[field], 0, "{field}");
    }
    assert_eq!(detail["token_breakdown"]["quality"], "complete");
    assert_eq!(detail["response_service_tier"], "priority");
}

#[test]
fn gemini_typed_tiers_and_explicit_zero_modalities_survive_normalization() {
    for (service, traffic, response_tier, upstream_tier) in [
        (
            json!(" priority "),
            json!(" ON_DEMAND "),
            Some("priority"),
            Some("ON_DEMAND"),
        ),
        (
            json!(false),
            json!(" ON_DEMAND "),
            Some("ON_DEMAND"),
            Some("ON_DEMAND"),
        ),
        (json!(" "), json!(7), None, None),
    ] {
        let detail = parse_gemini(&json!({"usageMetadata":{
            "promptTokenCount":4,"candidatesTokenCount":2,
            "serviceTier":service,"trafficType":traffic,
            "promptTokensDetails":[{"modality":"IMAGE","tokenCount":0}]
        }}))
        .unwrap();
        let normalized = normalize_detail(&detail, "gemini", "");
        assert_eq!(normalized["image_input_tokens"], 0);
        assert_eq!(
            normalized
                .get("response_service_tier")
                .and_then(Value::as_str),
            response_tier
        );
        assert_eq!(
            normalized
                .get("upstream_service_tier")
                .and_then(Value::as_str),
            upstream_tier
        );
        assert_eq!(normalized["token_breakdown"]["quality"], "complete");
        assert_eq!(normalized["total_tokens"], 6);
    }
}
