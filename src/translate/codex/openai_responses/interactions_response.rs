use std::collections::HashMap;

use super::super::util::{encoded, event_data};
use bytes::Bytes;
use serde_json::{Value, json};

#[derive(Clone, Debug, Default)]
pub struct InteractionsResponseState {
    id: String,
    created: bool,
    status_updated: bool,
    completed: bool,
    done: bool,
    next_step: i64,
    active_step: Option<(i64, String)>,
    sent_arguments: HashMap<String, bool>,
}

fn event(name: &str, mut value: Value) -> Bytes {
    value["event_type"] = json!(name);
    format!("event: {name}\ndata: {}\n\n", value).into()
}
fn parse(raw: &[u8]) -> Option<Value> {
    serde_json::from_slice(&event_data(raw)).ok()
}
fn response(v: &Value) -> &Value {
    v.get("response").unwrap_or(v)
}
fn created(st: &mut InteractionsResponseState, model: &str, v: &Value) -> Vec<Bytes> {
    let mut out = Vec::new();
    if !st.created {
        st.id = v
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        out.push(event("interaction.created", json!({"interaction":{"id":st.id,"status":"in_progress","object":"interaction","model":model}})));
        st.created = true;
    }
    if !st.status_updated {
        out.push(event(
            "interaction.status_update",
            json!({"interaction_id":st.id,"status":"in_progress"}),
        ));
        st.status_updated = true;
    }
    out
}
fn stop(st: &mut InteractionsResponseState) -> Option<Bytes> {
    st.active_step
        .take()
        .map(|(index, _)| event("step.stop", json!({"index":index})))
}
fn start(st: &mut InteractionsResponseState, model: &str, step: Value) -> Vec<Bytes> {
    let mut out = created(st, model, &Value::Null);
    let kind = step["type"].as_str().unwrap_or_default().to_owned();
    if st.active_step.as_ref().is_some_and(|(_, old)| old == &kind) {
        return out;
    }
    if let Some(item) = stop(st) {
        out.push(item);
    }
    let index = st.next_step;
    st.next_step += 1;
    st.active_step = Some((index, kind));
    out.push(event("step.start", json!({"index":index,"step":step})));
    out
}
fn usage(v: &Value) -> Value {
    let mut out = json!({});
    for (a, b) in [
        ("input_tokens", "input_tokens"),
        ("input_tokens", "total_input_tokens"),
        ("output_tokens", "output_tokens"),
        ("output_tokens", "total_output_tokens"),
        ("total_tokens", "total_tokens"),
    ] {
        if let Some(n) = v.get(a) {
            out[b] = n.clone();
        }
    }
    if let Some(n) = v.pointer("/input_tokens_details/cached_tokens") {
        out["cached_tokens"] = n.clone();
        out["total_cached_tokens"] = n.clone();
    }
    if let Some(n) = v.pointer("/output_tokens_details/reasoning_tokens") {
        out["reasoning_tokens"] = n.clone();
        out["total_thought_tokens"] = n.clone();
    }
    out
}
fn args(v: &Value) -> Value {
    v.get("arguments").map_or_else(
        || json!({}),
        |v| {
            v.as_str()
                .and_then(|s| serde_json::from_str(s).ok())
                .unwrap_or_else(|| v.clone())
        },
    )
}
fn argument_ids(value: &Value) -> impl Iterator<Item = &str> {
    ["item_id", "call_id", "id"]
        .into_iter()
        .filter_map(|key| value.get(key).and_then(Value::as_str))
        .filter(|id| !id.is_empty())
}

pub fn translate_nonstream(model: &str, raw: Bytes) -> Bytes {
    let Ok(root) = serde_json::from_slice::<Value>(&raw) else {
        return Bytes::new();
    };
    let mut steps = Vec::new();
    for item in root["output"].as_array().into_iter().flatten() {
        match item["type"].as_str().unwrap_or_default() {
            "message" => steps.push(json!({"type":"model_output","content":item["content"].as_array().into_iter().flatten().filter(|part|matches!(part["type"].as_str(),Some("output_text"|"text"))).map(|part|json!({"type":"text","text":part["text"]})).collect::<Vec<_>>() })),
            "reasoning" => steps.push(json!({"type":"thought","content":item["summary"].as_array().into_iter().flatten().filter(|part|part["text"].as_str().is_some_and(|text|!text.is_empty())).map(|part|json!({"type":"text","text":part["text"]})).collect::<Vec<_>>() })),
            "function_call" => {
                let mut step = json!({"type":"function_call","name":item["name"].as_str().unwrap_or_default(),"arguments":args(item)});
                if let Some(id) = ["call_id", "id"].into_iter().filter_map(|key| item[key].as_str()).find(|id| !id.is_empty()) {
                    step["call_id"] = json!(id);
                }
                steps.push(step);
            }
            _ => {}
        }
    }
    let model = [
        model,
        root["model"].as_str().unwrap_or_default(),
        root.pointer("/response/model")
            .and_then(Value::as_str)
            .unwrap_or_default(),
        root.pointer("/interaction/model")
            .and_then(Value::as_str)
            .unwrap_or_default(),
    ]
    .into_iter()
    .find(|value| !value.is_empty())
    .unwrap_or_default();
    let output = json!({
        "id": root["id"].as_str().unwrap_or_default(),
        "object": "interaction",
        "status": root["status"].as_str().filter(|status| !status.is_empty()).unwrap_or("completed"),
        "model": model,
        "steps": steps,
        "usage": usage(&root["usage"]),
    });
    Bytes::from(serde_json::to_vec(&output).expect("JSON value serializes"))
}
pub fn translate_response(
    model: &str,
    raw: Bytes,
    st: &mut InteractionsResponseState,
) -> Vec<Bytes> {
    let payload = event_data(&raw);
    if payload.trim_ascii() == b"[DONE]" {
        if st.done {
            return Vec::new();
        }
        st.done = true;
        return vec![Bytes::from_static(b"event: done\ndata: [DONE]\n\n")];
    }
    let Some(v) = parse(&raw) else {
        return Vec::new();
    };
    let ty = v["type"].as_str().unwrap_or_default();
    let root = response(&v);
    match ty {
        "response.created" => created(st, model, root),
        "response.output_item.added" => {
            let item = &v["item"];
            let step = match item["type"].as_str().unwrap_or_default() {
                "message" => json!({"type":"model_output"}),
                "reasoning" => json!({"type":"thought"}),
                "function_call" => {
                    json!({"type":"function_call","id":item["call_id"],"call_id":item["call_id"],"name":item["name"],"arguments":{}})
                }
                _ => return Vec::new(),
            };
            start(st, model, step)
        }
        "response.output_text.delta" => {
            let mut out = start(st, model, json!({"type":"model_output"}));
            let i = st.active_step.as_ref().map_or(0, |(i, _)| *i);
            out.push(event(
                "step.delta",
                json!({"index":i,"delta":{"text":v["delta"],"type":"text"}}),
            ));
            out
        }
        "response.reasoning_summary_text.delta" => {
            let mut out = start(st, model, json!({"type":"thought"}));
            let i = st.active_step.as_ref().map_or(0, |(i, _)| *i);
            out.push(event("step.delta",json!({"index":i,"delta":{"content":{"text":v["delta"],"type":"text"},"type":"thought_summary"}})));
            out
        }
        "response.function_call_arguments.delta" => {
            let mut out = start(
                st,
                model,
                json!({"type":"function_call","id":v["item_id"],"call_id":v["call_id"],"name":"","arguments":{}}),
            );
            let i = st.active_step.as_ref().map_or(0, |(i, _)| *i);
            out.push(event(
                "step.delta",
                json!({"index":i,"delta":{"arguments":v["delta"],"type":"arguments_delta"}}),
            ));
            for key in argument_ids(&v) {
                st.sent_arguments.insert(key.to_owned(), true);
            }
            out
        }
        "response.output_item.done" => {
            let item = &v["item"];
            let mut out = Vec::new();
            if item["type"] == "function_call" {
                out.extend(start(st,model,json!({"type":"function_call","id":item["call_id"],"call_id":item["call_id"],"name":item["name"],"arguments":{}})));
                let mut arguments_sent = false;
                for key in argument_ids(item) {
                    arguments_sent |= st.sent_arguments.remove(key).unwrap_or(false);
                }
                if !arguments_sent {
                    if let Some(a) = item.get("arguments") {
                        let i = st.active_step.as_ref().map_or(0, |(i, _)| *i);
                        out.push(event("step.delta",json!({"index":i,"delta":{"arguments":encoded(a),"type":"arguments_delta"}})));
                    }
                }
            } else if item["type"] == "reasoning" {
                out.extend(start(st, model, json!({"type":"thought"})));
                let i = st.active_step.as_ref().map_or(0, |(i, _)| *i);
                for summary in item["summary"].as_array().into_iter().flatten() {
                    if let Some(text) = summary["text"].as_str().filter(|text| !text.is_empty()) {
                        out.push(event("step.delta",json!({"index":i,"delta":{"content":{"text":text,"type":"text"},"type":"thought_summary"}})));
                    }
                }
            }
            if let Some(item) = stop(st) {
                out.push(item)
            }
            out
        }
        "response.completed" | "response.incomplete" => {
            let mut out = Vec::new();
            if let Some(item) = stop(st) {
                out.push(item)
            }
            if !st.completed {
                let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
                out.push(event("interaction.completed",json!({"interaction":{"id":st.id,"status":root["status"].as_str().unwrap_or(if ty=="response.incomplete"{"incomplete"}else{"completed"}),"usage":usage(&root["usage"]),"created":now,"updated":now,"service_tier":"standard","object":"interaction","model":model}})));
                st.completed = true;
            }
            if !st.done {
                out.push(Bytes::from_static(b"event: done\ndata: [DONE]\n\n"));
                st.done = true
            }
            out
        }
        _ => Vec::new(),
    }
}
