use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use oxyproxy_api::{
    core::RequestContext,
    plugin::{NativePlugin, TranslationHooks, TranslationInput, adapters::PluginAdapter},
    translate::codex::{self, Pair, StreamState},
};
use serde_json::{Value, json};
use std::{
    process::Command,
    sync::{Arc, Mutex},
};
use tokio_util::sync::CancellationToken;

fn context() -> RequestContext {
    RequestContext {
        request_id: uuid::Uuid::nil(),
        trace_id: Arc::from(""),
        access: Default::default(),
        client_metadata: Default::default(),
        scope: Default::default(),
        requested_model: Arc::from("gpt-5"),
        route: Arc::from("/v1/messages"),
        source_format: Arc::from("claude"),
        target_format: Arc::from("codex"),
        session_id: None,
        parent_session_id: None,
        execution_session_id: None,
        translation_hooks: None,
        caller_scope: Arc::from("caller"),
        client_key_hash: None,
        request_capture: None,
        http_log: None,
        plugin_nested_execution: None,
        antigravity_credits: false,
    }
}

fn raw(value: Value) -> Bytes {
    value.to_string().into()
}

fn stream(events: Vec<Value>, visible: bool) -> Vec<Value> {
    let mut state = StreamState::default();
    state.visible_commentary = visible;
    let mut output = Vec::new();
    for event in events {
        for frame in codex::translate_response(
            Pair::Claude,
            "gpt-5",
            Bytes::new(),
            Bytes::new(),
            raw(event),
            &mut state,
        ) {
            // A terminal translation may contain both message_delta and message_stop.
            for frame in frame.split(|byte| *byte == b'\n') {
                if let Some(payload) = frame.strip_prefix(b"data: ") {
                    output.push(serde_json::from_slice(payload).unwrap());
                }
            }
        }
    }
    output
}

#[test]
fn item_completion_text_and_refusal_are_per_item_and_never_duplicate_deltas() {
    let events = stream(
        vec![
            json!({"type":"response.output_item.added","item":{"id":"a","type":"message"}}),
            json!({"type":"response.output_text.delta","item_id":"a","delta":"streamed"}),
            json!({"type":"response.output_item.done","item":{"id":"a","type":"message","content":[{"type":"output_text","text":"streamed"}]}}),
            json!({"type":"response.output_item.done","item":{"id":"b","type":"message","content":[{"type":"refusal","refusal":"declined"}]}}),
            json!({"type":"response.output_item.done","item":{"id":"b","type":"message","content":[{"type":"refusal","refusal":"declined"}]}}),
            json!({"type":"response.output_item.done","item":{"id":"c","type":"message","content":[{"type":"refusal","refusal":"","text":"fallback"}]}}),
            json!({"type":"response.done","response":{"usage":{"output_tokens":3}}}),
        ],
        false,
    );
    let text: Vec<_> = events
        .iter()
        .filter_map(|v| v.pointer("/delta/text").and_then(Value::as_str))
        .collect();
    assert_eq!(text, ["streamed", "declined", "fallback"]);
    assert!(events.iter().any(|v| v["type"] == "message_stop"));
    let starts = events
        .iter()
        .filter(|v| v["type"] == "content_block_start")
        .count();
    let stops = events
        .iter()
        .filter(|v| v["type"] == "content_block_stop")
        .count();
    assert_eq!(starts, stops);
}

#[test]
fn unary_refusal_survives_claude_and_gemini_translation() {
    for pair in [Pair::Claude, Pair::Gemini] {
        let body = codex::translate_nonstream(
            pair,
            "gpt-5",
            Bytes::new(),
            Bytes::new(),
            raw(json!({
                "type":"response.completed", "response":{"output":[{"type":"message","content":[
                    {"type":"refusal","refusal":"no"}, {"type":"refusal","text":"fallback"}
                ]}]}
            })),
        );
        let value: Value = serde_json::from_slice(&body).unwrap();
        let text = if pair == Pair::Claude {
            value["content"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v["text"].as_str().unwrap())
                .collect::<String>()
        } else {
            value["candidates"][0]["content"]["parts"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v["text"].as_str().unwrap())
                .collect::<String>()
        };
        assert_eq!(text, "nofallback");
    }
}

#[test]
fn commentary_is_replayable_thinking_with_opt_in_visible_mirror() {
    for visible in [false, true] {
        let events = stream(
            vec![
                json!({"type":"response.output_item.added","item":{"id":"c","type":"message","phase":"commentary"}}),
                json!({"type":"response.output_text.delta","item_id":"c","delta":"preamble"}),
                json!({"type":"response.content_part.done","item_id":"c"}),
                json!({"type":"response.output_item.done","item":{"id":"c","type":"message","phase":"commentary","content":[{"type":"output_text","text":"preamble"}]}}),
                json!({"type":"response.output_item.done","item":{"id":"f","type":"message","phase":"final_answer","content":[{"type":"output_text","text":"answer"}]}}),
            ],
            visible,
        );
        assert_eq!(
            events
                .iter()
                .filter_map(|v| v.pointer("/delta/thinking").and_then(Value::as_str))
                .collect::<String>(),
            "preamble"
        );
        assert_eq!(
            events
                .iter()
                .filter(|v| v.pointer("/delta/signature").and_then(Value::as_str)
                    == Some("cli-proxy-api:codex-commentary"))
                .count(),
            1
        );
        let visible_text = events
            .iter()
            .filter_map(|v| v.pointer("/delta/text").and_then(Value::as_str))
            .collect::<String>();
        assert_eq!(
            visible_text,
            if visible { "preambleanswer" } else { "answer" }
        );
        let body = codex::translate_nonstream_with_options(
            Pair::Claude,
            "gpt-5",
            Bytes::new(),
            Bytes::new(),
            raw(json!({"output":[
                {"type":"message","phase":"commentary","content":[{"type":"refusal","refusal":"preamble"}]},
                {"type":"reasoning","summary":[{"text":"private"}],"encrypted_content":"encrypted"},
                {"type":"message","content":[{"type":"output_text","text":"answer"}]}
            ]})),
            visible,
        );
        let value: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            value["content"][0],
            json!({"type":"thinking","thinking":"preamble","signature":"cli-proxy-api:codex-commentary"})
        );
        assert_eq!(
            value["content"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|v| v.get("text").and_then(Value::as_str))
                .collect::<String>(),
            visible_text
        );
        let replay = json!({"messages":[{"role":"assistant","content":value["content"].clone()}]});
        let replay = codex::claude::request_with_options(
            "gpt-5",
            &replay,
            replay.to_string().as_bytes(),
            false,
            false,
            visible,
        )
        .unwrap();
        assert_eq!(replay["input"][0]["phase"], "commentary");
        assert_eq!(replay["input"][0]["content"][0]["text"], "preamble");
        assert_eq!(replay["input"].as_array().unwrap().len(), 2);
        assert_eq!(replay["input"][1]["content"][0]["text"], "answer");
    }
}

#[test]
fn opaque_and_empty_thinking_require_explicit_compatibility() {
    let source = json!({"messages":[{"role":"assistant","content":[
        {"type":"thinking","thinking":"opaque", "signature":"third-party-opaque"},
        {"type":"thinking","thinking":"empty", "signature":""},
        {"type":"text","text":"answer"}
    ]}]});
    let raw = source.to_string();
    let normal = codex::claude::request("gpt-5", &source, raw.as_bytes(), false).unwrap();
    assert_eq!(normal["input"].as_array().unwrap().len(), 1);
    let compat =
        codex::claude::request_with_compat("gpt-5", &source, raw.as_bytes(), false, true).unwrap();
    assert_eq!(
        compat["input"][0]["encrypted_content"],
        "third-party-opaque"
    );
    assert_eq!(compat["input"][1]["encrypted_content"], "");
    assert_eq!(compat["input"][2]["type"], "message");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn actual_plugin_abi_normalizes_native_pairs_and_supplies_only_missing_pairs() {
    let directory = tempfile::tempdir().unwrap();
    let library = directory.path().join(if cfg!(target_os = "macos") {
        "hooks.dylib"
    } else {
        "hooks.so"
    });
    let normalized_request = json!({"model":"gpt-5","input":[{"type":"configuration_update","reasoning":{"effort":"high"}}]});
    let normalized_response = json!({"type":"response.completed","response":{"id":"r","model":"gpt-5","output":[{"type":"message","content":[{"type":"refusal","refusal":"normalized refusal"}]}]}});
    let source = r#"
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
typedef struct {void *ptr;size_t len;} buffer;
typedef struct {uint32_t abi;void *ctx;int(*call)(void*,const char*,const uint8_t*,size_t,buffer*);void(*free_buffer)(void*,size_t);} host_api;
typedef struct {uint32_t abi;int(*call)(const char*,const uint8_t*,size_t,buffer*);void(*free_buffer)(void*,size_t);void(*shutdown)(void);} plugin_api;
static const host_api *host;
static int reply(buffer*out,const char*s){out->len=strlen(s);out->ptr=malloc(out->len);memcpy(out->ptr,s,out->len);return 0;}
static void release(void*p,size_t n){(void)n;free(p);}
static void stop(void){}
static int call(const char*method,const uint8_t*request,size_t len,buffer*out){
 if(!strcmp(method,"plugin.register"))return reply(out,"{\"ok\":true,\"result\":{\"schema_version\":11,\"metadata\":{\"name\":\"codex-hooks\",\"version\":\"fixture\",\"author\":\"fixture\",\"githubrepository\":\"https://example.invalid/fixture\"},\"capabilities\":{\"request_normalizer\":true,\"request_translator\":true,\"response_before_translator\":true,\"response_translator\":true,\"response_after_translator\":true,\"thinking_applier\":true}}}");
 if(!strcmp(method,"thinking.identifier"))return reply(out,"{\"ok\":true,\"result\":{\"identifier\":\" CODEx-FIXTURE \"}}");
 buffer observed={0};host->call(host->ctx,method,request,len,&observed);if(observed.ptr)host->free_buffer(observed.ptr,observed.len);
 if(!strcmp(method,"thinking.apply"))return reply(out,"{\"ok\":true,\"result\":{\"Body\":\"eyJwbHVn\\r\\naW4iOnRydWV9\"}}");
 if(!strcmp(method,"request.normalize"))return reply(out,"{\"ok\":true,\"result\":{\"Body\":\"REQUEST_BODY\"}}");
 if(!strcmp(method,"request.translate")||!strcmp(method,"response.translate"))return reply(out,"{\"ok\":true,\"result\":{\"Body\":\"PLUGIN_BODY\"}}");
 char*input=malloc(len+1);memcpy(input,request,len);input[len]=0;
 if(!strcmp(method,"response.normalize_before")){
  int absent=strstr(input,"\"OriginalRequest\":null")!=NULL;
  free(input);
  return reply(out,absent?"{\"ok\":true,\"result\":{\"body\":[123,125]}}":"{\"ok\":true,\"result\":{\"Body\":\"RESPONSE_BODY\"}}");
 }
 char*start=strstr(input,"\"Body\":\"");if(!start){free(input);return 1;}start+=8;char*end=strchr(start,'"');if(!end){free(input);return 1;}*end=0;
 size_t size=strlen(start)+64;char*json=malloc(size);snprintf(json,size,"{\"ok\":true,\"result\":{\"Body\":\"%s\"}}",start);int result=reply(out,json);free(json);free(input);return result;
}
int cliproxy_plugin_init(const host_api*api,plugin_api*out){host=api;out->abi=1;out->call=call;out->free_buffer=release;out->shutdown=stop;return 0;}
"#.replace("REQUEST_BODY", &STANDARD.encode(normalized_request.to_string()))
    .replace("RESPONSE_BODY", &STANDARD.encode(normalized_response.to_string()))
    .replace("PLUGIN_BODY", &STANDARD.encode(br#"{"plugin":true}"#));
    let fixture = directory.path().join("hooks.c");
    std::fs::write(&fixture, source).unwrap();
    let compiled = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
        .args(if cfg!(target_os = "macos") {
            &["-dynamiclib", "-fPIC"][..]
        } else {
            &["-shared", "-fPIC"][..]
        })
        .arg(&fixture)
        .arg("-o")
        .arg(&library)
        .output()
        .unwrap();
    assert!(
        compiled.status.success(),
        "{}",
        String::from_utf8_lossy(&compiled.stderr)
    );
    let observed = Arc::new(Mutex::new(Vec::<(String, Value)>::new()));
    let records = observed.clone();
    let native = NativePlugin::load(
        "codex-hooks",
        &library,
        Arc::new(move |_, method, body| {
            records
                .lock()
                .unwrap()
                .push((method.to_owned(), serde_json::from_slice(body).unwrap()));
            Ok(b"{}".to_vec())
        }),
    )
    .unwrap();
    let adapter = PluginAdapter::register(native.clone(), CancellationToken::new(), b"{}")
        .await
        .unwrap();
    let mut ctx = context();
    ctx.translation_hooks = Some(Arc::new(TranslationHooks::new(Arc::from(
        [adapter.clone()],
    ))));
    let cancel = CancellationToken::new();
    let input = raw(json!({"model":"alias","messages":[{"role":"user","content":"hello"}]}));
    let request = codex::hooks::request(
        "claude",
        "gpt-5",
        input.clone(),
        false,
        &ctx,
        None,
        false,
        &cancel,
    )
    .await
    .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&request.body).unwrap(),
        normalized_request
    );
    assert!(request.configuration_updates_changed);
    let calls = observed.lock().unwrap().clone();
    assert_eq!(
        calls.iter().map(|(m, _)| m.as_str()).collect::<Vec<_>>(),
        ["request.normalize"]
    );
    let native_request: Value = serde_json::from_slice(
        &STANDARD
            .decode(calls[0].1["Body"].as_str().unwrap())
            .unwrap(),
    )
    .unwrap();
    assert_eq!(native_request["input"][0]["role"], "user");
    assert_eq!(native_request["model"], "gpt-5");
    let unchanged = codex::hooks::request(
        "openai-response",
        "gpt-5",
        raw(normalized_request.clone()),
        false,
        &ctx,
        None,
        false,
        &cancel,
    )
    .await
    .unwrap();
    assert!(!unchanged.configuration_updates_changed);
    let mut update_rewrite = normalized_request.clone();
    update_rewrite["input"][0]["reasoning"]["effort"] = json!("low");
    let rewritten = codex::hooks::request(
        "openai-response",
        "gpt-5",
        raw(update_rewrite),
        false,
        &ctx,
        None,
        false,
        &cancel,
    )
    .await
    .unwrap();
    assert!(rewritten.configuration_updates_changed);
    let unary = codex::hooks::response_nonstream(
        "claude",
        Some(Pair::Claude),
        "gpt-5",
        input.clone(),
        request.body.clone(),
        raw(json!({"bad":"upstream"})),
        false,
        &ctx,
        &cancel,
    )
    .await
    .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&unary).unwrap()["content"][0]["text"],
        "normalized refusal"
    );
    assert!(
        !observed
            .lock()
            .unwrap()
            .iter()
            .any(|(m, _)| m == "response.translate")
    );
    let mut state = StreamState::default();
    let frames = codex::hooks::response_event(
        "openai-response",
        Some(Pair::OpenAiResponses),
        "gpt-5",
        input.clone(),
        request.body.clone(),
        raw(json!({"bad":"frame"})),
        &mut state,
        &ctx,
        &cancel,
    )
    .await
    .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&frames[0]).unwrap(),
        normalized_response
    );
    let missing = codex::hooks::request(
        "custom",
        "gpt-5",
        input.clone(),
        false,
        &ctx,
        None,
        false,
        &cancel,
    )
    .await
    .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&missing.body).unwrap(),
        json!({"plugin":true})
    );
    let missing = codex::hooks::response_nonstream(
        "custom",
        None,
        "gpt-5",
        input.clone(),
        request.body.clone(),
        Bytes::new(),
        false,
        &ctx,
        &cancel,
    )
    .await
    .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&missing).unwrap(),
        json!({"plugin":true})
    );
    for (_, body) in observed
        .lock()
        .unwrap()
        .iter()
        .filter(|(method, _)| method.starts_with("response."))
    {
        assert_eq!(
            STANDARD
                .decode(body["OriginalRequest"].as_str().unwrap())
                .unwrap(),
            input
        );
        assert_eq!(
            STANDARD
                .decode(body["TranslatedRequest"].as_str().unwrap())
                .unwrap(),
            request.body
        );
    }
    let empty_response = ctx
        .translation_hooks
        .as_ref()
        .unwrap()
        .normalize_response_before(
            TranslationInput {
                from: "codex",
                to: "custom",
                model: "gpt-5",
                original_request: &[],
                request: &[],
                body: Bytes::new(),
                stream: false,
            },
            cancel.clone(),
        )
        .await;
    assert_eq!(empty_response, Bytes::from_static(b"{}"));
    {
        let calls = observed.lock().unwrap();
        let request = &calls.last().unwrap().1;
        for field in ["Body", "OriginalRequest", "TranslatedRequest"] {
            assert_eq!(request.get(field), Some(&Value::Null));
        }
    }

    use oxyproxy_api::{
        registry::catalog::Catalogs,
        translate::common::{
            summary::SummaryConfig,
            thinking_pipeline::{ThinkingInput, apply_with_plugins},
        },
    };
    let model = Catalogs::embedded()
        .unwrap()
        .lookup_in("gemini-2.5-pro", "gemini")
        .unwrap();
    let mut body = json!({});
    apply_with_plugins(
        &mut body,
        ThinkingInput {
            model: "gemini-2.5-pro(2048)",
            source_format: "gemini",
            target_format: "gemini",
            provider: "codex-fixture",
            model_info: Some(&model),
            source: None,
            summary: SummaryConfig::default(),
            configuration_updates_changed: false,
        },
        ctx.translation_hooks.as_deref(),
        cancel.clone(),
    )
    .await
    .unwrap();
    assert_eq!(body, json!({"plugin":true}));
    {
        let calls = observed.lock().unwrap();
        let model = &calls.last().unwrap().1["Model"];
        assert_eq!(model["InputTokenLimit"], 1048576);
        assert_eq!(model["OutputTokenLimit"], 65536);
        assert_eq!(
            model["SupportedGenerationMethods"],
            json!([
                "generateContent",
                "countTokens",
                "createCachedContent",
                "batchGenerateContent"
            ])
        );
        assert_eq!(
            model["SupportedInputModalities"],
            json!(["text", "image", "audio", "video"])
        );
        assert_eq!(model["SupportedOutputModalities"], json!(["text"]));
        assert_eq!(model["Thinking"].get("Levels"), Some(&Value::Null));
    }

    // Nested execution excludes only the initiating plugin and preserves raw missing-pair fallback.
    ctx.translation_hooks = Some(Arc::new(
        TranslationHooks::new(Arc::from([adapter])).except("codex-hooks"),
    ));
    let fallback = codex::hooks::request(
        "custom",
        "selected",
        input.clone(),
        false,
        &ctx,
        None,
        false,
        &cancel,
    )
    .await
    .unwrap();
    assert!(!fallback.configuration_updates_changed);
    assert_eq!(
        serde_json::from_slice::<Value>(&fallback.body).unwrap()["model"],
        "selected"
    );
    let fallback = codex::hooks::response_nonstream(
        "custom",
        None,
        "gpt-5",
        input,
        request.body,
        raw(json!({"raw":true})),
        false,
        &ctx,
        &cancel,
    )
    .await
    .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&fallback).unwrap(),
        json!({"raw":true})
    );
    native.shutdown();
}
