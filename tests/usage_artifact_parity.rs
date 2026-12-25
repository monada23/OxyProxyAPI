use oxyproxy_api::usage::{
    AccountingQuality, TokenBreakdown, normalize_detail, parse_codex,
    parse_codex_image_with_context, parse_codex_with_output_items, parse_openai,
    parse_openai_image, parse_provider, parse_token_breakdown, parse_xai_video,
};
use serde_json::{Value, json};

fn breakdown(detail: &Value) -> TokenBreakdown {
    let breakdown = parse_token_breakdown(detail).unwrap().unwrap();
    assert!(breakdown.valid());
    breakdown
}

#[test]
fn responses_artifacts_fill_only_absent_authoritative_tool_counters() {
    let usage = json!({
        "server_side_tool_usage_details": {
            "web_search_calls": 5,
            "web_search_queries": 0,
            "num_sources_used": 8,
            "file_search_calls": 0,
            "code_execution_calls": 7,
            "mcp_calls": 0,
            "image_generation_calls": 9,
            "tool_calls_requested": 0,
            "x_search_calls": 0,
            "document_search_calls": 6
        },
        "image_count": 0,
        "image_details": {"size": "original"}
    });
    let output = json!([
        {"id":"web", "type":"web_search_call", "action":{"query":"rust", "sources":[{}]}},
        {"id":"file", "type":"file_search_call"},
        {"id":"code", "type":"code_interpreter_call"},
        {"id":"mcp", "type":"mcp_call"},
        {"id":"image", "type":"image_generation_call", "size":"new"},
        {"id":"client", "type":"function_call"},
        {"id":"x", "type":"custom_tool_call", "call_id":"xs_1"},
        {"id":"doc", "type":"custom_tool_call", "call_id":"as_1"}
    ]);
    for provider in ["openai", "codex"] {
        let detail = parse_provider(provider, &json!({"usage":usage, "output":output})).unwrap();
        assert_eq!(
            detail["tool_usage_details"],
            usage["server_side_tool_usage_details"]
        );
        assert_eq!(detail["web_search_requests"], 5);
        assert_eq!(detail["image_count"], 0);
        assert_eq!(detail["image_details"], json!({"size":"original"}));
    }
}

#[test]
fn responses_custom_tool_prefixes_and_web_search_alias_survive_normalization() {
    let output = json!([
        {"id":"is_1", "type":"web_search_call", "action":{"queries":[], "query":"rust"}},
        {"id":"is_1", "type":"web_search_call"},
        {"type":"custom_tool_call", "call_id":"xs_1"},
        {"type":"custom_tool_call", "call_id":"as_1"},
        {"type":"custom_tool_call", "call_id":"client_1"},
        {"id":"", "type":"function_call"},
        {"id":"", "type":"function_call"},
        {"id":"failed", "type":"custom_tool_call", "call_id":"xs_failed", "status":" FAILED "}
    ]);
    let expected = json!({
        "web_search_calls":1,
        "web_search_queries":1,
        "x_search_calls":1,
        "document_search_calls":1,
        "tool_calls_requested":3,
        "extra":{"image_search_calls":1}
    });
    for provider in ["openai", "codex"] {
        let parsed = parse_provider(provider, &json!({"output":output})).unwrap();
        let detail = normalize_detail(&parsed, provider, "");
        assert_eq!(detail["tool_usage_details"], expected);
        assert_eq!(detail["web_search_requests"], 1);
    }
    let inferred = parse_codex_with_output_items(
        &json!({"response":{"output":[]}}),
        output.as_array().unwrap(),
    )
    .unwrap();
    assert_eq!(inferred["tool_usage_details"], expected);
    let terminal = parse_codex_with_output_items(
        &json!({"response":{"output":[{"type":"function_call"}]}}),
        output.as_array().unwrap(),
    )
    .unwrap();
    assert_eq!(
        terminal["tool_usage_details"],
        json!({"tool_calls_requested":1})
    );
}

#[test]
fn responses_zero_web_counter_is_filled_without_overwriting_other_explicit_zeros() {
    let detail = parse_codex(&json!({
        "usage":{"server_side_tool_usage_details":{"web_search_calls":0,"file_search_calls":0}},
        "output":[{"id":"is_1","type":"web_search_call"},{"type":"file_search_call"}]
    }))
    .unwrap();
    assert_eq!(detail["web_search_requests"], 1);
    assert_eq!(
        detail["tool_usage_details"],
        json!({
            "web_search_calls":1,"file_search_calls":0,"extra":{"image_search_calls":1}
        })
    );
}

#[test]
fn gemini_counts_logical_calls_per_candidate_not_serialized_payloads() {
    let response = json!({"candidates":[
        {"index":3,"content":{"parts":[
            {"functionCall":{"name":"lookup","args":{}}},
            {"functionCall":{"name":"lookup","args":{}}},
            {"functionCall":{}},
            {"function_call":{"name":"lookup","id":"same","args":{}}},
            {"functionCall":{"name":"lookup","id":"same","args":{}}}
        ]}},
        {"index":4,"content":{"parts":[
            {"functionCall":{"name":"lookup","id":"same","args":{}}},
            {"functionCall":{"args":{}}},
            {"functionCall":{"id":"  ","name":"  "}},
            {"functionCall":null}
        ]}},
        {"index":3,"content":{"parts":[
            {"functionCall":{"name":"lookup","id":"same","args":{}}}
        ]}}
    ]});
    for provider in ["gemini", "vertex", "antigravity"] {
        let detail = parse_provider(provider, &response).unwrap();
        assert_eq!(
            detail["tool_usage_details"]["tool_calls_requested"], 5,
            "{provider}"
        );
    }
}

#[test]
fn gemini_partial_argument_continuations_do_not_create_extra_calls() {
    let response = json!({"candidates":[{"content":{"parts":[
        {"functionCall":{"name":"lookup","partialArgs":[],"willContinue":true}},
        {"functionCall":{"partialArgs":[],"willContinue":false}},
        {"functionCall":{"name":"lookup","args":{}}},
        {"functionCall":{"name":"broken","partialArgs":"invalid","willContinue":true}}
    ]}}]});
    let detail = parse_provider("vertex", &response).unwrap();
    assert_eq!(detail["tool_usage_details"]["tool_calls_requested"], 2);
}

#[test]
fn completed_video_uses_positive_numeric_response_or_requested_duration() {
    for duration in [json!(0), json!(-2), json!("6"), Value::Null] {
        let detail = parse_xai_video(
            &json!({"status":"completed","duration":duration}),
            &json!({"duration":5}),
        )
        .unwrap();
        assert_eq!(
            detail["media_counts"],
            json!({"completion_media":1,"audio_seconds":5})
        );
    }
    let detail =
        parse_xai_video(&json!({"video":{"duration":2.5}}), &json!({"duration":5})).unwrap();
    assert_eq!(
        detail["media_counts"],
        json!({"completion_media":1,"audio_seconds":2.5})
    );
    let absent = parse_xai_video(&json!({"request_id":"pending"}), &json!({"duration":5}));
    assert!(absent.is_none());
    let invalid = parse_xai_video(
        &json!({"status":"completed","duration":0}),
        &json!({"duration":"5"}),
    );
    assert!(invalid.is_none());
}

#[test]
fn completed_video_dimensions_include_first_data_item_with_response_precedence() {
    let detail = parse_xai_video(
        &json!({
            "resolution":" ",
            "video":{"resolution":"1080p"},
            "data":[{"resolution":"720p","aspect_ratio":"16:9"}]
        }),
        &json!({"resolution":"requested","aspect_ratio":"1:1"}),
    )
    .unwrap();
    assert_eq!(
        detail["image_details"],
        json!({"resolution":"1080p","aspect_ratio":"16:9"})
    );
    assert_eq!(
        detail["requested_image_details"],
        json!({"resolution":"requested","aspect_ratio":"1:1"})
    );
    let data_only = parse_xai_video(
        &json!({"data":[{"resolution":"720p","aspect_ratio":"16:9"}]}),
        &Value::Null,
    )
    .unwrap();
    assert_eq!(
        data_only["image_details"],
        json!({"resolution":"720p","aspect_ratio":"16:9"})
    );
}

#[test]
fn root_image_metadata_is_independent_of_data_and_never_copies_image_payloads() {
    let response = json!({"usage":{"input_tokens":4},"size":"1024x1024","quality":"high","url":"secret","b64_json":"bytes"});
    let detail = parse_openai_image(&response, &json!({"quality":"low"})).unwrap();
    assert_eq!(
        detail["image_details"],
        json!({"size":"1024x1024","quality":"high"})
    );
    assert_eq!(detail["requested_image_details"], json!({"quality":"low"}));
    assert!(detail.get("image_count").is_none());
    let merged = parse_openai_image(
        &json!({"size":"root","data":[{"size":"item","quality":"high","url":"secret"}]}),
        &Value::Null,
    )
    .unwrap();
    assert_eq!(
        merged["image_details"],
        json!({"size":"root","quality":"high"})
    );
    assert_eq!(merged["image_count"], 1);
}

#[test]
fn openai_and_codex_preserve_single_known_bucket_without_a_total() {
    for (field, input, output) in [("input_tokens", 10, 0), ("output_tokens", 0, 10)] {
        let mut usage = json!({});
        usage[field] = 10.into();
        for provider in ["openai", "codex"] {
            let parsed = parse_provider(provider, &json!({"usage":usage})).unwrap();
            let detail = normalize_detail(&parsed, provider, "");
            assert_eq!(detail["input_tokens"], input);
            assert_eq!(detail["output_tokens"], output);
            assert_eq!(detail["total_tokens"], 10);
            let b = breakdown(&detail);
            assert_eq!(b.quality, AccountingQuality::Complete);
            assert_eq!(b.input.uncached_tokens, input);
            assert_eq!(b.output.non_reasoning_tokens, output);
            assert_eq!(b.unclassified_tokens, 0);
        }
        let child = parse_codex_image_with_context(
            &json!({"tool_usage":{"image_gen":usage}}),
            &[],
            &Value::Null,
        )
        .unwrap();
        let b = breakdown(&child);
        assert_eq!(child["total_tokens"], 10);
        assert_eq!(b.quality, AccountingQuality::Complete);
        assert_eq!(b.input.total_tokens, input);
        assert_eq!(b.output.total_tokens, output);
    }
}

#[test]
fn explicit_zero_token_buckets_retain_contradictory_cache_and_reasoning_evidence() {
    for (usage, field) in [
        (
            json!({"input_tokens":0,"output_tokens":1,"input_tokens_details":{"cached_tokens":5}}),
            "cache_read_tokens",
        ),
        (
            json!({"input_tokens":0,"output_tokens":1,"input_tokens_details":{"cache_write_tokens":5}}),
            "cache_creation_tokens",
        ),
        (
            json!({"input_tokens":1,"output_tokens":0,"reasoning_tokens":5}),
            "reasoning_tokens",
        ),
    ] {
        for provider in ["openai", "codex"] {
            let detail = parse_provider(provider, &json!({"usage":usage})).unwrap();
            assert_eq!(detail[field], 5);
            assert_eq!(detail["total_tokens"], 1);
            let b = breakdown(&detail);
            assert_eq!(b.quality, AccountingQuality::Inconsistent);
            assert_eq!(b.unclassified_tokens, 1);
        }
    }
    let missing_input = parse_openai(
        &json!({"usage":{"output_tokens":1,"input_tokens_details":{"cached_tokens":5}}}),
    )
    .unwrap();
    assert_eq!(missing_input["cache_read_tokens"], 5);
    assert_eq!(
        breakdown(&missing_input).quality,
        AccountingQuality::Complete
    );
}

#[test]
fn normalization_preserves_auxiliary_lower_bounds_and_backfills_flat_totals() {
    for (provider, detail, total, read, quality, reasoning) in [
        (
            "openai",
            json!({"cached_tokens":13}),
            13,
            13,
            AccountingQuality::Unclassified,
            0,
        ),
        (
            "openai",
            json!({"cache_read_tokens":13}),
            13,
            13,
            AccountingQuality::Unclassified,
            0,
        ),
        (
            "openai",
            json!({"reasoning_tokens":7}),
            7,
            0,
            AccountingQuality::Unclassified,
            0,
        ),
        (
            "gemini",
            json!({"cached_tokens":13}),
            13,
            13,
            AccountingQuality::Unclassified,
            0,
        ),
        (
            "gemini",
            json!({"cache_creation_tokens":3}),
            3,
            0,
            AccountingQuality::Unclassified,
            0,
        ),
        (
            "gemini",
            json!({"reasoning_tokens":7}),
            7,
            0,
            AccountingQuality::Complete,
            7,
        ),
        (
            "claude",
            json!({"cache_read_tokens":13}),
            13,
            13,
            AccountingQuality::Complete,
            0,
        ),
        (
            "unknown",
            json!({"cached_tokens":13}),
            13,
            0,
            AccountingQuality::Unclassified,
            0,
        ),
    ] {
        let normalized = normalize_detail(&detail, provider, "");
        assert_eq!(normalized["total_tokens"], total, "{provider}: {detail}");
        assert_eq!(
            normalized
                .get("cache_read_tokens")
                .and_then(Value::as_i64)
                .unwrap_or(0),
            read
        );
        let b = breakdown(&normalized);
        assert_eq!(b.total_tokens, total);
        assert_eq!(b.quality, quality);
        assert_eq!(b.output.reasoning_tokens, reasoning);
        assert_eq!(normalize_detail(&normalized, provider, ""), normalized);
    }
    let original = parse_openai(&json!({"usage":{"input_tokens":4,"output_tokens":2}})).unwrap();
    for total in [None, Some(json!(0))] {
        let mut detail = original.clone();
        detail.as_object_mut().unwrap().remove("total_tokens");
        if let Some(total) = total {
            detail["total_tokens"] = total;
        }
        let normalized = normalize_detail(&detail, "openai", "");
        assert_eq!(normalized["total_tokens"], 6);
        assert_eq!(normalized["token_breakdown"], original["token_breakdown"]);
    }
}

#[test]
fn normalization_lower_bounds_reject_invalid_sums_without_losing_authoritative_totals() {
    for detail in [
        json!({"cached_tokens":-1}),
        json!({"cache_read_tokens":i64::MAX,"cache_creation_tokens":1}),
    ] {
        let normalized = normalize_detail(&detail, "openai", "");
        assert_eq!(normalized["total_tokens"], 0);
        assert_eq!(
            breakdown(&normalized).quality,
            AccountingQuality::Inconsistent
        );
    }
    let known = normalize_detail(
        &json!({"input_tokens":2,"output_tokens":1}),
        "unknown",
        "OpenAICompatExecutor",
    );
    assert_eq!(known["total_tokens"], 3);
    assert_eq!(breakdown(&known).quality, AccountingQuality::Complete);
    let authoritative =
        normalize_detail(&json!({"input_tokens":-1,"total_tokens":9}), "unknown", "");
    assert_eq!(authoritative["total_tokens"], 9);
    assert_eq!(
        breakdown(&authoritative).quality,
        AccountingQuality::Unclassified
    );
}

#[test]
fn normalization_uses_typed_optional_fields_without_erasing_zero_false_or_decimals() {
    let input: Value = serde_json::from_str(r#"{
        "tool_usage_details":{"file_search_calls":0,"web_search_calls":"3","mcp_calls":false},
        "media_counts":{"completion_media":0,"prompt_media":"1","audio_seconds":0.125},
        "image_details":{"size":"1024x1024","quality":false},
        "cost_details":{"cost":0.123456789012345678,"cost_in_usd_ticks":0,"is_byok":false,"upstream_inference_cost":"1.25"}
    }"#).unwrap();
    let detail = normalize_detail(&input, "openai", "");
    assert_eq!(detail["tool_usage_details"], json!({"file_search_calls":0}));
    assert_eq!(
        detail["media_counts"],
        json!({"completion_media":0,"audio_seconds":0.125})
    );
    assert_eq!(detail["image_details"], json!({"size":"1024x1024"}));
    assert_eq!(
        detail["cost_details"]["cost"],
        input["cost_details"]["cost"]
    );
    assert_eq!(detail["cost_details"]["cost_in_usd_ticks"], 0);
    assert_eq!(detail["cost_details"]["is_byok"], false);
    assert!(
        detail["cost_details"]
            .get("upstream_inference_cost")
            .is_none()
    );
}
