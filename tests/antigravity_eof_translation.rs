use bytes::Bytes;
use oxyproxy_api::{
    core::{RequestContext, ScopeSnapshot},
    translate::{antigravity, gemini},
};
use serde_json::{Value, json};

const MODEL: &str = "gemini-eof";

fn context(source: &str) -> RequestContext {
    RequestContext {
        request_id: uuid::Uuid::nil(),
        trace_id: "eof-translation".into(),
        access: Default::default(),
        client_metadata: Default::default(),
        scope: ScopeSnapshot::default(),
        requested_model: MODEL.into(),
        route: "/translation".into(),
        source_format: source.into(),
        target_format: "antigravity".into(),
        session_id: None,
        parent_session_id: None,
        execution_session_id: None,
        translation_hooks: None,
        caller_scope: "eof-translation".into(),
        client_key_hash: None,
        request_capture: None,
        http_log: None,
        plugin_nested_execution: None,
        antigravity_credits: false,
    }
}

fn translate(source: &str, frame: Bytes, state: &mut antigravity::ResponseState) -> Vec<Value> {
    antigravity::translate_response(
        source,
        MODEL,
        Bytes::from_static(b"{}"),
        Bytes::from_static(b"{}"),
        frame,
        state,
        &context(source),
        None,
    )
    .unwrap()
    .into_iter()
    .map(|chunk| serde_json::from_slice(gemini::event_data(&chunk)).unwrap())
    .collect()
}

fn frame(value: Value, array: bool) -> Bytes {
    let value = json!({"response": value});
    Bytes::from(serde_json::to_vec(&if array { json!([value]) } else { value }).unwrap())
}

#[test]
fn clean_eof_completes_text_and_tool_consumers_with_retained_usage() {
    for source in [
        "gemini",
        "openai",
        "openai-response",
        "openai-responses",
        "codex",
        "claude",
    ] {
        for tool in [false, true] {
            let mut state = antigravity::ResponseState::new(source, MODEL);
            state.native_alt = Some(String::new());
            let first_part = if tool {
                json!({"functionCall":{"id":"call-weather","name":"weather","args":{"city":"Paris"}}})
            } else {
                json!({"text":"hello "})
            };
            let mut events = translate(
                source,
                frame(
                    json!({
                        "responseId":"upstream-42",
                        "modelVersion":"gemini-resolved",
                        "createTime":"2026-01-01T00:00:00Z",
                        "candidates":[{"content":{"role":"model","parts":[first_part]}}],
                        "cpaUsageMetadata":{"promptTokenCount":10,"candidatesTokenCount":1,"totalTokenCount":11}
                    }),
                    false,
                ),
                &mut state,
            );
            if !tool {
                events.extend(translate(
                    source,
                    frame(json!({"candidates":[{"content":{"role":"model","parts":[{"text":"world"}]}}]}), false),
                    &mut state,
                ));
            }
            events.extend(translate(
                source,
                frame(
                    json!({"cpaUsageMetadata":{
                        "promptTokenCount":11,"cachedContentTokenCount":3,
                        "candidatesTokenCount":7,"thoughtsTokenCount":2,"totalTokenCount":20
                    }}),
                    false,
                ),
                &mut state,
            ));
            let terminal = translate(source, Bytes::from_static(b"data: [DONE]\n\n"), &mut state);
            assert!(state.gemini.terminal, "{source}, tool={tool}");
            match source {
                "gemini" => {
                    assert_eq!(
                        terminal,
                        vec![json!({
                            "candidates":[{"content":{"role":"model","parts":[{"text":""}]},"finishReason":"STOP"}],
                            "modelVersion":"gemini-resolved","responseId":"upstream-42",
                            "usageMetadata":{"promptTokenCount":11,"cachedContentTokenCount":3,
                                "candidatesTokenCount":7,"thoughtsTokenCount":2,"totalTokenCount":20}
                        })]
                    );
                    let parts: Vec<_> = events
                        .iter()
                        .flat_map(|event| {
                            event["candidates"][0]["content"]["parts"]
                                .as_array()
                                .into_iter()
                                .flatten()
                        })
                        .collect();
                    if tool {
                        assert_eq!(parts[0]["functionCall"]["args"], json!({"city":"Paris"}));
                    } else {
                        assert_eq!(
                            parts
                                .iter()
                                .filter_map(|part| part["text"].as_str())
                                .collect::<String>(),
                            "hello world"
                        );
                    }
                }
                "openai" => {
                    assert_eq!(
                        terminal,
                        vec![json!({
                            "id":"upstream-42","object":"chat.completion.chunk",
                            "created":1767225600,"model":"gemini-resolved",
                            "choices":[{"index":0,"delta":{},"finish_reason":if tool {"tool_calls"} else {"stop"},"native_finish_reason":"stop"}],
                            "usage":{"prompt_tokens":11,"completion_tokens":9,"total_tokens":20,
                                "prompt_tokens_details":{"cached_tokens":3},"completion_tokens_details":{"reasoning_tokens":2}}
                        })]
                    );
                    if tool {
                        let call = &events[0]["choices"][0]["delta"]["tool_calls"][0];
                        assert_eq!(call["id"], "call-weather");
                        assert_eq!(call["function"]["name"], "weather");
                        assert_eq!(
                            serde_json::from_str::<Value>(
                                call["function"]["arguments"].as_str().unwrap()
                            )
                            .unwrap(),
                            json!({"city":"Paris"})
                        );
                    } else {
                        assert_eq!(events.iter().filter_map(|event| event["choices"][0]["delta"]["content"].as_str()).collect::<String>(), "hello world");
                    }
                }
                "claude" => {
                    let delta = &terminal[terminal.len() - 2];
                    assert_eq!(
                        delta,
                        &json!({"type":"message_delta","delta":{"stop_reason":if tool {"tool_use"} else {"end_turn"},"stop_sequence":null},"usage":{"input_tokens":8,"output_tokens":9,"cache_read_input_tokens":3}})
                    );
                    assert_eq!(terminal.last().unwrap(), &json!({"type":"message_stop"}));
                    events.extend(terminal);
                    if tool {
                        let arguments = events
                            .iter()
                            .filter_map(|event| event["delta"]["partial_json"].as_str())
                            .collect::<String>();
                        assert_eq!(
                            serde_json::from_str::<Value>(&arguments).unwrap(),
                            json!({"city":"Paris"})
                        );
                    } else {
                        assert_eq!(
                            events
                                .iter()
                                .filter_map(|event| event["delta"]["text"].as_str())
                                .collect::<String>(),
                            "hello world"
                        );
                    }
                }
                _ => {
                    let completed = terminal.last().unwrap();
                    assert_eq!(completed["type"], "response.completed");
                    let response = &completed["response"];
                    assert_eq!(response["status"], "completed");
                    assert_eq!(response["id"], "resp_upstream-42");
                    assert_eq!(response["model"], "gemini-resolved");
                    assert_eq!(response["created_at"], 1767225600_i64);
                    assert_eq!(
                        response["usage"],
                        json!({
                            "input_tokens":11,"input_tokens_details":{"cached_tokens":3},
                            "output_tokens":9,"output_tokens_details":{"reasoning_tokens":2},"total_tokens":20
                        })
                    );
                    assert_eq!(response["output"].as_array().unwrap().len(), 1);
                    let item = &response["output"][0];
                    assert_eq!(item["status"], "completed");
                    if tool {
                        assert_eq!(item["type"], "function_call");
                        assert_eq!(item["call_id"], "call-weather");
                        assert_eq!(item["name"], "weather");
                        assert_eq!(
                            serde_json::from_str::<Value>(item["arguments"].as_str().unwrap())
                                .unwrap(),
                            json!({"city":"Paris"})
                        );
                        assert_eq!(
                            events
                                .iter()
                                .find(|event| event["type"]
                                    == "response.function_call_arguments.done")
                                .unwrap()["arguments"],
                            item["arguments"]
                        );
                    } else {
                        assert_eq!(item["type"], "message");
                        assert_eq!(item["content"][0]["text"], "hello world");
                        assert_eq!(
                            terminal
                                .iter()
                                .map(|event| event["type"].as_str().unwrap())
                                .collect::<Vec<_>>(),
                            vec![
                                "response.output_text.done",
                                "response.content_part.done",
                                "response.output_item.done",
                                "response.completed"
                            ]
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn native_array_consumer_receives_terminal_metadata_and_usage() {
    let mut state = antigravity::ResponseState::new("gemini", MODEL);
    state.native_alt = Some("json".into());
    let output = translate(
        "gemini",
        frame(
            json!({
                "responseId":"array-response","modelVersion":"gemini-array",
                "candidates":[{"content":{"role":"model","parts":[{"text":"answer"}]}}],
                "cpaUsageMetadata":{"promptTokenCount":4,"candidatesTokenCount":2,"totalTokenCount":6}
            }),
            true,
        ),
        &mut state,
    );
    assert_eq!(
        output[0][0]["candidates"][0]["content"]["parts"][0]["text"],
        "answer"
    );
    let terminal = translate("gemini", Bytes::from_static(b"[DONE]"), &mut state);
    assert_eq!(
        terminal,
        vec![json!([{
            "candidates":[{"content":{"role":"model","parts":[{"text":""}]},"finishReason":"STOP"}],
            "responseId":"array-response","modelVersion":"gemini-array",
            "usageMetadata":{"promptTokenCount":4,"candidatesTokenCount":2,"totalTokenCount":6}
        }])]
    );
}

#[test]
fn chat_consumer_assembles_tool_arguments_closed_by_clean_eof() {
    let mut state = antigravity::ResponseState::new("openai", MODEL);
    let mut events = translate(
        "openai",
        frame(
            json!({
                "responseId":"partial-call","modelVersion":"gemini-partial",
                "candidates":[{"content":{"parts":[{"functionCall":{
                    "id":"call-weather","name":"weather","willContinue":true,
                    "partialArgs":[{"jsonPath":"$.city","stringValue":"Par","willContinue":true}]
                }}]}}]
            }),
            false,
        ),
        &mut state,
    );
    events.extend(translate("openai", frame(json!({
        "candidates":[{"content":{"parts":[{"functionCall":{
            "id":"call-weather","willContinue":true,
            "partialArgs":[{"jsonPath":"$.city","stringValue":"is","willContinue":false}]
        }}]}}],
        "cpaUsageMetadata":{"promptTokenCount":5,"candidatesTokenCount":3,"totalTokenCount":8}
    }), false), &mut state));
    let terminal = translate("openai", Bytes::from_static(b"[DONE]"), &mut state);
    assert_eq!(terminal.len(), 2);
    assert_eq!(
        terminal[0]["choices"][0]["delta"]["tool_calls"][0]["function"]["arguments"],
        "}"
    );
    assert_eq!(terminal[1]["choices"][0]["finish_reason"], "tool_calls");
    assert_eq!(
        terminal[1]["usage"],
        json!({"prompt_tokens":5,"completion_tokens":3,"total_tokens":8})
    );
    events.extend(terminal);
    let arguments = events
        .iter()
        .filter_map(|event| {
            event["choices"][0]["delta"]["tool_calls"][0]["function"]["arguments"].as_str()
        })
        .collect::<String>();
    assert_eq!(
        serde_json::from_str::<Value>(&arguments).unwrap(),
        json!({"city":"Paris"})
    );
}
