use super::{array, kind, sanitize_id, sanitize_name, text};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet};

#[derive(Clone)]
struct Tool {
    identity: String,
    namespace: String,
    child: String,
    kind: String,
    source: Value,
}
fn qualify(namespace: &str, name: &str) -> String {
    let name = name.trim();
    if namespace.is_empty()
        || name.is_empty()
        || name.starts_with("mcp__")
        || name == namespace
        || name.starts_with(&format!("{namespace}__"))
    {
        name.into()
    } else if namespace.ends_with("__") {
        format!("{namespace}{name}")
    } else {
        format!("{namespace}__{name}")
    }
}
fn tool_name(tool: &Value) -> &str {
    tool["name"]
        .as_str()
        .filter(|v| !v.trim().is_empty())
        .unwrap_or_else(|| text(&tool["function"]["name"]))
}
fn descriptors(input: &Value, search: bool) -> Vec<Tool> {
    let mut out = Vec::new();
    let mut sources: Vec<(&[Value], u8)> = vec![(array(&input["tools"]), 0)];
    for item in array(&input["input"]) {
        if kind(item) == "additional_tools" {
            sources.push((array(&item["tools"]), 1));
        }
        if search && kind(item) == "tool_search_output" {
            sources.push((array(&item["tools"]), 2));
        }
    }
    for (tools, priority) in sources {
        for tool in tools {
            let ty = kind(tool);
            if ty == "tool_search" {
                if search && tool["execution"] == "client" {
                    out.push(Tool {
                        identity: "tool_search".into(),
                        namespace: String::new(),
                        child: String::new(),
                        kind: ty.into(),
                        source: tool.clone(),
                    });
                }
                continue;
            }
            if ty == "namespace" {
                let namespace = text(&tool["name"]).trim();
                for child in array(&tool["tools"]) {
                    let name = tool_name(child).trim();
                    let child_type = kind(child);
                    if !name.is_empty() && matches!(child_type, "" | "function" | "custom") {
                        out.push(Tool {
                            identity: qualify(namespace, name),
                            namespace: namespace.into(),
                            child: name.into(),
                            kind: if child_type == "custom" {
                                "custom"
                            } else {
                                "function"
                            }
                            .into(),
                            source: child.clone(),
                        });
                    }
                }
                continue;
            }
            if ty == "web_search" {
                if tool["external_web_access"] != false {
                    let name = tool_name(tool);
                    out.push(Tool {
                        identity: if name.is_empty() {
                            "web_search".into()
                        } else {
                            name.into()
                        },
                        namespace: String::new(),
                        child: String::new(),
                        kind: ty.into(),
                        source: tool.clone(),
                    });
                }
                continue;
            }
            if matches!(ty, "" | "function" | "custom") {
                let name = tool_name(tool).trim();
                if !name.is_empty() {
                    out.push(Tool {
                        identity: name.into(),
                        namespace: String::new(),
                        child: String::new(),
                        kind: if ty == "custom" { "custom" } else { "function" }.into(),
                        source: tool.clone(),
                    });
                }
                continue;
            }
            if priority == 0
                && !matches!(
                    ty,
                    "computer"
                        | "file_search"
                        | "code_interpreter"
                        | "image_generation"
                        | "local_shell"
                        | "web_search_preview"
                )
            {
                let name = tool_name(tool).trim();
                if !name.is_empty() {
                    out.push(Tool {
                        identity: name.into(),
                        namespace: String::new(),
                        child: String::new(),
                        kind: ty.into(),
                        source: tool.clone(),
                    });
                }
            }
        }
    }
    out
}
fn hashed_name(identity: &str, used: &mut HashSet<String>) -> String {
    let mut base = sanitize_name(identity);
    if base.len() > 53 {
        base.truncate(53);
    }
    for n in 0u32.. {
        let seed = if n == 0 {
            identity.to_owned()
        } else {
            format!("{identity}\0{n}")
        };
        let digest = Sha256::digest(seed.as_bytes());
        let suffix = digest[..5]
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>();
        let candidate = format!("{base}_{suffix}");
        if used.insert(candidate.clone()) {
            return candidate;
        }
    }
    unreachable!()
}
fn allocate(tools: &[Tool]) -> BTreeMap<String, String> {
    let mut seen = HashSet::new();
    let tools: Vec<&Tool> = tools
        .iter()
        .filter(|t| seen.insert(t.identity.as_str()))
        .collect();
    let mut counts = HashMap::<String, usize>::new();
    for t in &tools {
        *counts.entry(sanitize_name(&t.identity)).or_default() += 1;
    }
    let mut used = HashSet::new();
    let mut names = BTreeMap::new();
    let mut pending = Vec::new();
    for t in tools {
        let base = sanitize_name(&t.identity);
        let valid = t.identity.len() <= 64
            && t.identity
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'));
        if valid && !used.contains(&t.identity) {
            used.insert(t.identity.clone());
            names.insert(t.identity.clone(), t.identity.clone());
        } else if counts[&base] == 1 && used.insert(base.clone()) {
            names.insert(t.identity.clone(), base);
        } else {
            pending.push(t.identity.clone());
        }
    }
    pending.sort();
    for identity in pending {
        let name = hashed_name(&identity, &mut used);
        names.insert(identity, name);
    }
    names
}
pub fn response_name_map(input: &Value) -> BTreeMap<String, String> {
    allocate(&descriptors(input, false))
        .into_iter()
        .map(|(identity, claude)| (claude, identity))
        .collect()
}
fn schema(source: &Value) -> Value {
    let mut v = [
        "parameters",
        "parametersJsonSchema",
        "parameters_json_schema",
        "input_schema",
    ]
    .iter()
    .find_map(|key| {
        source.get(*key).filter(|v| v.is_object()).or_else(|| {
            source
                .pointer(&format!("/function/{key}"))
                .filter(|v| v.is_object())
        })
    })
    .cloned()
    .unwrap_or_else(|| json!({"type":"object","properties":{}}));
    if v.get("type").is_none() {
        v["type"] = json!("object");
    }
    if v["type"] == "object" && v.get("properties").is_none() {
        v["properties"] = json!({});
    }
    v
}
fn apply_patch_description(original: &str, grammar: &str) -> String {
    let original = original.replace(
        "This is a FREEFORM tool, so do not wrap the patch in JSON.",
        "",
    );
    let mut s = String::new();
    if !original.trim().is_empty() {
        s.push_str(original.trim());
        s.push_str("\n\n");
    }
    s.push_str("Call this function with a JSON object whose input field contains the complete patch text.\nUse the Codex apply_patch format, not a conventional git unified diff.\nStart with *** Begin Patch and end with *** End Patch.\nUse *** Add File: path, *** Delete File: path, or *** Update File: path.\nEvery added-file content line starts with +.\nFor updates, use @@; context lines start with one space, removed lines with -, and added lines with +.\nUse *** Move to: path for a rename and *** End of File when required by the patch grammar.\nExample input:\n*** Begin Patch\n*** Update File: src/main.go\n@@\n-old\n+new\n*** End Patch");
    if !grammar.is_empty() {
        s.push_str("\n\nOriginal patch grammar:\n");
        s.push_str(grammar);
    }
    s
}
fn convert_tool(tool: &Tool, name: &str) -> Value {
    let source = &tool.source;
    match tool.kind.as_str() {
        "function" => {
            let mut v = json!({"name":name,"description":source.get("description").or_else(||source.pointer("/function/description")).and_then(Value::as_str).unwrap_or(""),"input_schema":schema(source)});
            if let Some(cache) = source
                .get("cache_control")
                .or_else(|| source.pointer("/function/cache_control"))
            {
                v["cache_control"] = cache.clone();
            }
            v
        }
        "custom" => {
            let mut v = json!({"name":name,"description":source["description"].as_str().unwrap_or(""),"input_schema":{"type":"object","properties":{"input":{"type":"string"}},"required":["input"]}});
            if source["name"] == "apply_patch" {
                v["description"] = json!(apply_patch_description(
                    text(&source["description"]),
                    text(&source["format"]["definition"])
                ));
                v["input_schema"] = json!({"type":"object","properties":{"input":{"type":"string","description":"The complete apply_patch patch text."}},"required":["input"],"additionalProperties":false});
            }
            v
        }
        "web_search" => {
            let mut v = json!({"type":"web_search_20250305","name":if name.is_empty(){"web_search"}else{name}});
            if let Some(x) = source.get("max_uses") {
                v["max_uses"] = x.clone();
            }
            if let Some(x) = source
                .pointer("/filters/allowed_domains")
                .filter(|v| v.is_array())
            {
                v["allowed_domains"] = x.clone();
            }
            if source["user_location"].is_object() {
                v["user_location"] = source["user_location"].clone();
            }
            v
        }
        "tool_search" => {
            let mut schema=source.get("parameters").filter(|v|v.is_object()).cloned().unwrap_or_else(||json!({"type":"object","properties":{"query":{"type":"string","description":"Search query for deferred tools."},"limit":{"type":"number","description":"Maximum number of tools to return."}},"required":["query"],"additionalProperties":false}));
            if schema
                .pointer("/properties/query/type")
                .and_then(Value::as_str)
                != Some("string")
            {
                schema["properties"]["query"] =
                    json!({"type":"string","description":"Search query for deferred tools."});
            }
            if !array(&schema["required"]).iter().any(|v| v == "query") {
                if !schema["required"].is_array() {
                    schema["required"] = json!([]);
                }
                schema["required"]
                    .as_array_mut()
                    .unwrap()
                    .push(json!("query"));
            }
            json!({"name":name,"description":source["description"],"input_schema":schema})
        }
        _ => {
            let mut v = source.clone();
            v["name"] = json!(name);
            v
        }
    }
}
fn arguments(value: &Value) -> Value {
    if value.is_object() {
        return value.clone();
    }
    value
        .as_str()
        .and_then(|s| serde_json::from_str::<Value>(s).ok())
        .filter(Value::is_object)
        .unwrap_or_else(|| json!({}))
}
fn append(messages: &mut Vec<Value>, role: &str, content: Value, merge: bool) {
    if merge
        && messages
            .last()
            .is_some_and(|m| m["role"] == role && m["content"].is_array())
        && content.is_array()
    {
        messages.last_mut().unwrap()["content"]
            .as_array_mut()
            .unwrap()
            .extend(content.as_array().unwrap().iter().cloned());
    } else {
        messages.push(json!({"role":role,"content":content}));
    }
}
pub fn translate(
    input: &Value,
    out: &mut Value,
    search: bool,
) -> (HashMap<String, String>, BTreeMap<String, String>) {
    let all = descriptors(input, search);
    let mut winners = Vec::new();
    let mut identities = HashSet::new();
    for tool in all {
        if identities.insert(tool.identity.clone()) {
            winners.push(tool);
        }
    }
    let names = allocate(&winners);
    let mut by_name = HashMap::new();
    let mut tool_values = Vec::new();
    for tool in &winners {
        let name = names
            .get(&tool.identity)
            .map(String::as_str)
            .unwrap_or(&tool.identity);
        by_name.insert(tool.identity.clone(), name.to_owned());
        tool_values.push(convert_tool(tool, name));
    }
    if search && winners.iter().any(|t| t.kind == "tool_search") {
        for item in array(&input["input"]) {
            if kind(item) != "tool_search_output" {
                continue;
            }
            for found in array(&item["tools"]) {
                let id = tool_name(found).trim();
                if id.is_empty() || by_name.contains_key(id) {
                    continue;
                }
                let discovered = Tool {
                    identity: id.into(),
                    namespace: String::new(),
                    child: String::new(),
                    kind: if kind(found) == "custom" {
                        "custom"
                    } else {
                        "function"
                    }
                    .into(),
                    source: found.clone(),
                };
                let name = names.get(id).cloned().unwrap_or_else(|| sanitize_name(id));
                tool_values.push(convert_tool(&discovered, &name));
                by_name.insert(id.into(), name);
            }
        }
    }
    if !tool_values.is_empty() {
        out["tools"] = json!(tool_values);
    }
    let mut call_ids = HashMap::new();
    let mut used = HashSet::new();
    for item in array(&input["input"]) {
        if matches!(kind(item), "function_call" | "custom_tool_call")
            || (search && kind(item) == "tool_search_call")
        {
            let raw = text(&item["call_id"]).trim();
            if raw.is_empty() {
                continue;
            }
            let base = sanitize_id(raw);
            let mut id = base.clone();
            let mut n = 2;
            while !used.insert(id.clone()) {
                id = format!("{base}_{n}");
                n += 1;
            }
            call_ids.entry(raw.to_owned()).or_insert(id);
        }
    }
    let mut messages = Vec::new();
    let mut system = Vec::new();
    if input["instructions"]
        .as_str()
        .is_some_and(|s| !s.trim().is_empty())
    {
        system.push(json!({"type":"text","text":input["instructions"]}));
    }
    if input["input"].is_string() {
        messages.push(json!({"role":"user","content":input["input"]}));
    }
    let mut used_results = HashSet::new();
    for item in array(&input["input"]) {
        let ty = kind(item);
        let raw = text(&item["call_id"]).trim();
        let id = call_ids
            .get(raw)
            .cloned()
            .unwrap_or_else(|| sanitize_id(raw));
        match ty {
            "function_call" | "custom_tool_call" => {
                let n = text(&item["name"]);
                let identity = if !text(&item["namespace"]).is_empty() {
                    qualify(text(&item["namespace"]), n)
                } else {
                    n.to_owned()
                };
                let name = by_name.get(&identity).cloned().unwrap_or_else(|| {
                    names
                        .get(&identity)
                        .cloned()
                        .unwrap_or_else(|| sanitize_name(&identity))
                });
                let input = if ty == "custom_tool_call" {
                    json!({"input":item["input"]})
                } else {
                    arguments(&item["arguments"])
                };
                append(
                    &mut messages,
                    "assistant",
                    json!([{"type":"tool_use","id":id,"name":name,"input":input}]),
                    true,
                );
            }
            "function_call_output" | "custom_tool_call_output" => {
                if !raw.is_empty() && !used_results.insert(raw.to_owned()) {
                    continue;
                }
                let result = &item["output"];
                let content = if result.is_string() {
                    result.clone()
                } else if result.is_array() {
                    json!(
                        result
                            .as_array()
                            .unwrap()
                            .iter()
                            .filter_map(|v| matches!(kind(v), "input_text" | "output_text")
                                .then(|| json!({"type":"text","text":v["text"]})))
                            .collect::<Vec<_>>()
                    )
                } else {
                    json!(result.to_string())
                };
                append(
                    &mut messages,
                    "user",
                    json!([{"type":"tool_result","tool_use_id":id,"content":content}]),
                    true,
                );
            }
            "tool_search_call" if search => {
                if item["execution"] == "client" && !raw.is_empty() {
                    append(
                        &mut messages,
                        "assistant",
                        json!([{"type":"tool_use","id":id,"name":by_name.get("tool_search").map(String::as_str).unwrap_or("tool_search"),"input":arguments(&item["arguments"])}]),
                        true,
                    );
                }
            }
            "tool_search_output" if search => {
                if !raw.is_empty() && !used_results.insert(raw.to_owned()) {
                    continue;
                }
                let names: Vec<_> = array(&item["tools"])
                    .iter()
                    .map(|t| {
                        let id = tool_name(t);
                        by_name.get(id).map(String::as_str).unwrap_or(id)
                    })
                    .filter(|s| !s.is_empty())
                    .collect();
                let summary = if names.is_empty() {
                    "No matching tools were found.".into()
                } else {
                    format!("Tools now available to call: {}.", names.join(", "))
                };
                if call_ids.contains_key(raw) {
                    append(
                        &mut messages,
                        "user",
                        json!([{"type":"tool_result","tool_use_id":id,"content":{"type":"text","text":summary}}]),
                        true,
                    );
                } else {
                    append(&mut messages, "user", json!(summary), true);
                }
            }
            "reasoning" => {
                if let Some(signature) =
                    item["encrypted_content"].as_str().filter(|s| !s.is_empty())
                {
                    let thinking = array(&item["summary"])
                        .iter()
                        .map(|p| text(&p["text"]))
                        .collect::<Vec<_>>()
                        .join("\n");
                    append(
                        &mut messages,
                        "assistant",
                        json!([{"type":"thinking","thinking":thinking,"signature":signature}]),
                        true,
                    );
                }
            }
            _ => {
                let role = text(&item["role"]);
                if matches!(role, "system" | "developer") {
                    let content = &item["content"];
                    if content.is_string() {
                        system.push(json!({"type":"text","text":content}));
                    } else {
                        system.extend(
                            array(content)
                                .iter()
                                .filter(|p| {
                                    matches!(kind(p), "input_text" | "output_text" | "text")
                                })
                                .map(|p| json!({"type":"text","text":p["text"]})),
                        );
                    }
                    continue;
                }
                let role = if role == "assistant" {
                    "assistant"
                } else {
                    "user"
                };
                let content = &item["content"];
                let content = if let Some(s) = content.as_str() {
                    json!(s)
                } else {
                    json!(array(content).iter().filter_map(|p|match kind(p){"input_text"|"output_text"|"text"=>Some(json!({"type":"text","text":p["text"]})),"input_image"=>Some(json!({"type":"image","source":{"type":"url","url":p.get("image_url").or_else(||p.get("url")).cloned().unwrap_or(Value::Null)}})),_=>None}).collect::<Vec<_>>())
                };
                append(&mut messages, role, content, false);
            }
        }
    }
    for message in &mut messages {
        if let Some(parts) = message["content"].as_array()
            && parts.len() == 1
            && parts[0]["type"] == "text"
            && parts[0].get("cache_control").is_none()
            && parts[0].get("citations").is_none()
        {
            message["content"] = parts[0]["text"].clone();
        }
    }
    if messages.is_empty() && !system.is_empty() {
        messages.push(json!({"role":"user","content":[{"type":"text","text":""}]}));
    }
    out["messages"] = json!(messages);
    if !system.is_empty() {
        out["system"] = json!(system);
    }
    let choice = &input["tool_choice"];
    let ty = if choice.is_string() {
        text(choice)
    } else {
        text(&choice["type"])
    };
    match ty {
        "auto" | "none" => out["tool_choice"] = json!({"type":ty}),
        "required" => out["tool_choice"] = json!({"type":"any"}),
        "function" | "custom" | "tool" => {
            let n = text(&choice["function"]["name"]).to_owned();
            let n = if n.is_empty() {
                text(&choice["name"]).to_owned()
            } else {
                n
            };
            let ns = text(&choice["namespace"]);
            let id = if ns.is_empty() {
                n.clone()
            } else {
                qualify(ns, &n)
            };
            if let Some(name) = by_name.get(&id) {
                out["tool_choice"] = json!({"type":"tool","name":name});
            }
        }
        "allowed_tools" => {
            let entries = array(&choice["tools"])
                .iter()
                .chain(array(&choice["allowed_tools"]["tools"]).iter());
            let allowed: HashSet<String> = entries
                .filter_map(|e| {
                    let n = text(&e["function"]["name"]).to_owned();
                    let n = if n.is_empty() {
                        let c = text(&e["custom"]["name"]);
                        if c.is_empty() {
                            text(&e["name"]).to_owned()
                        } else {
                            c.into()
                        }
                    } else {
                        n
                    };
                    let ns = text(&e["namespace"]);
                    let id = if ns.is_empty() { n } else { qualify(ns, &n) };
                    by_name.get(&id).cloned()
                })
                .collect();
            if let Some(tools) = out["tools"].as_array_mut() {
                tools.retain(|t| allowed.contains(text(&t["name"])));
            }
            let mode = choice["mode"]
                .as_str()
                .or_else(|| {
                    choice
                        .pointer("/allowed_tools/mode")
                        .and_then(Value::as_str)
                })
                .unwrap_or("");
            out["tool_choice"] = json!({"type":if array(&out["tools"]).is_empty(){"none"}else if matches!(mode,"required"|"any"){"any"}else{"auto"}});
        }
        _ => {}
    }
    if input["parallel_tool_calls"] == false
        && !array(&out["tools"]).is_empty()
        && out["tool_choice"]["type"] != "none"
    {
        if !out["tool_choice"].is_object() {
            out["tool_choice"] = json!({"type":"auto"});
        }
        out["tool_choice"]["disable_parallel_tool_use"] = json!(true);
    }
    (call_ids, response_name_map(input))
}
