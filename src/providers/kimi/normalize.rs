use serde_json::{Value, json};
fn text(v: &Value) -> &str {
    v.as_str().unwrap_or("")
}
fn usable(s: &str) -> bool {
    !s.trim().is_empty() && s.trim() != "[reasoning unavailable]"
}
pub(super) fn temperature(body: &mut Value) {
    let Some(value) = body.get("temperature") else {
        return;
    };
    let temp = value
        .as_f64()
        .or_else(|| value.as_str().and_then(|s| s.parse::<f64>().ok()))
        .unwrap_or(0.0);
    let allowed = if body["thinking"]["type"]
        .as_str()
        .is_some_and(|s| s.eq_ignore_ascii_case("disabled"))
    {
        0.6
    } else {
        1.0
    };
    if temp != allowed {
        body.as_object_mut().unwrap().remove("temperature");
    }
}
pub(super) fn tool_links(body: &mut Value) {
    let Some(messages) = body.get_mut("messages").and_then(Value::as_array_mut) else {
        return;
    };
    let mut pending = Vec::new();
    let mut latest = String::new();
    messages.retain(|m| {
        text(&m["role"]).trim() != "assistant"
            || !empty_content(&m["content"])
            || m["tool_calls"].as_array().is_some_and(|a| !a.is_empty())
            || m.get("function_call")
                .is_some_and(|v| !v.is_null() && v.as_object().is_none_or(|o| !o.is_empty()))
            || !text(&m["reasoning_content"]).trim().is_empty()
    });
    for message in messages {
        match text(&message["role"]).trim() {
            "assistant" => {
                let rc = text(&message["reasoning_content"]);
                if usable(rc) {
                    latest = rc.into();
                }
                if message["tool_calls"]
                    .as_array()
                    .is_some_and(|a| !a.is_empty())
                {
                    if !usable(rc) {
                        let fallback = if !latest.is_empty() {
                            latest.clone()
                        } else {
                            let content = &message["content"];
                            if let Some(s) = content.as_str().filter(|s| !s.trim().is_empty()) {
                                s.trim().to_owned()
                            } else if let Some(parts) = content.as_array() {
                                let s = parts
                                    .iter()
                                    .filter_map(|p| {
                                        p["text"].as_str().map(str::trim).filter(|s| !s.is_empty())
                                    })
                                    .collect::<Vec<_>>()
                                    .join("\n");
                                if s.trim().is_empty() {
                                    "[reasoning unavailable]".into()
                                } else {
                                    s
                                }
                            } else {
                                "[reasoning unavailable]".into()
                            }
                        };
                        message["reasoning_content"] = json!(fallback);
                    }
                    for c in message["tool_calls"].as_array().unwrap() {
                        if !text(&c["id"]).trim().is_empty() {
                            pending.push(text(&c["id"]).trim().to_owned());
                        }
                    }
                }
            }
            "tool" => {
                let mut id = text(&message["tool_call_id"]).trim().to_owned();
                if id.is_empty() {
                    id = text(&message["call_id"]).trim().to_owned();
                }
                if id.is_empty() && pending.len() == 1 {
                    id = pending[0].clone();
                }
                if !id.is_empty() {
                    message["tool_call_id"] = json!(id);
                    if let Some(i) = pending.iter().position(|p| p == &id) {
                        pending.remove(i);
                    }
                }
            }
            _ => {}
        }
    }
}
fn empty_content(v: &Value) -> bool {
    if v.is_null() {
        return true;
    }
    if let Some(s) = v.as_str() {
        return s.trim().is_empty();
    }
    if let Some(a) = v.as_array() {
        return a.iter().all(|p| {
            p.is_null()
                || p.as_str().is_some_and(|s| s.trim().is_empty())
                || p.as_object().is_some_and(|o| {
                    o.is_empty()
                        || p.get("text").is_some_and(|v| text(v).trim().is_empty())
                        || text(&p["type"]).trim() == "text" && p.get("text").is_none()
                })
        });
    }
    false
}
fn tool_array(value: &mut Value) {
    let Some(tools) = value.as_array_mut() else {
        return;
    };
    for tool in tools {
        if tool["type"] == "namespace" {
            for key in ["tools", "children"] {
                if let Some(v) = tool.get_mut(key) {
                    tool_array(v);
                }
            }
        }
        let p = if tool.pointer("/function/parameters").is_some() {
            tool.pointer_mut("/function/parameters")
        } else {
            tool.get_mut("parameters")
        };
        if let Some(p) = p.filter(|v| v.is_object()) {
            let original = p.clone();
            *p = super::schema::inline(&original);
            let object = p.as_object_mut().unwrap();
            object.remove("$defs");
            object.remove("definitions");
            object.entry("type").or_insert(json!("object"));
        }
    }
}
pub(super) fn tools(body: &mut Value) {
    for key in ["tools", "functions"] {
        if let Some(v) = body.get_mut(key) {
            tool_array(v);
        }
    }
    if let Some(input) = body.get_mut("input").and_then(Value::as_array_mut) {
        for item in input {
            if matches!(
                item["type"].as_str(),
                Some("additional_tools" | "tool_search_output")
            ) {
                tool_array(&mut item["tools"]);
            }
        }
    }
}
fn call(v: &Value) -> bool {
    matches!(
        v["type"].as_str(),
        Some("function_call" | "custom_tool_call")
    )
}
fn output(v: &Value) -> bool {
    matches!(
        v["type"].as_str(),
        Some("function_call_output" | "custom_tool_call_output")
    )
}
fn id(v: &Value) -> &str {
    for key in ["call_id", "tool_call_id", "callId", "id"] {
        if let Some(s) = v[key].as_str().filter(|s| !s.trim().is_empty()) {
            return s;
        }
    }
    ""
}
pub(super) fn responses_input(body: &mut Value) {
    let Some(items) = body.get_mut("input").and_then(Value::as_array_mut) else {
        return;
    };
    let mut i = 0;
    while i < items.len() {
        if !call(&items[i]) {
            i += 1;
            continue;
        }
        let mut end = i;
        let mut needed = std::collections::HashMap::<String, usize>::new();
        while end < items.len() && call(&items[end]) {
            let id = id(&items[end]);
            if !id.is_empty() {
                *needed.entry(id.into()).or_default() += 1;
            }
            end += 1;
        }
        let mut remaining = needed.values().sum::<usize>();
        let mut last = None;
        for (j, item) in items.iter().enumerate().skip(end) {
            if call(item) {
                break;
            }
            if output(item) {
                if let Some(n) = needed.get_mut(id(item)).filter(|n| **n > 0) {
                    *n -= 1;
                    remaining -= 1;
                    last = Some(j);
                    if remaining == 0 {
                        break;
                    }
                }
            }
        }
        if remaining == 0
            && let Some(last) = last
        {
            let mut outputs = Vec::new();
            let mut other = Vec::new();
            let mut consumed = std::collections::HashMap::<String, usize>::new();
            for item in &items[i..end] {
                let id = id(item);
                if !id.is_empty() {
                    *consumed.entry(id.into()).or_default() += 1;
                }
            }
            for item in items.drain(end..=last) {
                if output(&item) && consumed.get(id(&item)).is_some_and(|n| *n > 0) {
                    *consumed.get_mut(id(&item)).unwrap() -= 1;
                    outputs.push(item);
                } else {
                    other.push(item);
                }
            }
            outputs.append(&mut other);
            items.splice(end..end, outputs);
            i = last + 1;
        } else {
            i = end;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn pinned_go_normalization() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/compat/kimi/native.json"
        ))
        .unwrap();
        for case in fixture["normalization"].as_array().unwrap() {
            let mut body = case["input"].clone();
            tool_links(&mut body);
            tools(&mut body);
            temperature(&mut body);
            assert_eq!(body, case["output"]);
        }
    }
    #[test]
    fn normalization_preserves_ambiguous_tool_links() {
        let mut body = json!({"messages":[{"role":"assistant","tool_calls":[{"id":"a"},{"id":"b"}]},{"role":"tool","content":"x"}],"temperature":0.5});
        tool_links(&mut body);
        temperature(&mut body);
        assert!(body["messages"][1].get("tool_call_id").is_none());
        assert_eq!(
            body["messages"][0]["reasoning_content"],
            "[reasoning unavailable]"
        );
        assert!(body.get("temperature").is_none());
    }
    #[test]
    fn refs_and_response_batches() {
        let mut body = json!({"tools":[{"type":"function","function":{"parameters":{"$defs":{"item":{"type":"string"}},"properties":{"x":{"$ref":"#/$defs/item"}}}}}],"input":[{"type":"function_call","call_id":"a"},{"role":"user","content":"later"},{"type":"function_call_output","call_id":"a","output":"ok"}]});
        tools(&mut body);
        responses_input(&mut body);
        assert_eq!(
            body["tools"][0]["function"]["parameters"]["properties"]["x"]["type"],
            "string"
        );
        assert_eq!(body["input"][1]["type"], "function_call_output");
    }
}
