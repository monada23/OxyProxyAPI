use super::{array, kind, sanitize_id, sanitize_name, text};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet};

#[derive(Clone)]
struct Tool {
    identity: String,
    kind: String,
    source: Value,
    priority: u8,
    direct: bool,
    namespace: String,
}
fn qualify(namespace: &str, name: &str) -> String {
    let namespace = namespace.trim();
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
    let mut sources = vec![(array(&input["tools"]), 0)];
    for item in array(&input["input"]) {
        if kind(item) == "additional_tools" {
            sources.push((array(&item["tools"]), 1));
        }
    }
    if search {
        for item in array(&input["input"]) {
            if kind(item) == "tool_search_output" {
                sources.push((array(&item["tools"]), 2));
            }
        }
    }
    for (tools, priority) in sources {
        for tool in tools {
            let ty = kind(tool).trim();
            if ty == "namespace" {
                let namespace = text(&tool["name"]).trim();
                for child in array(&tool["tools"]) {
                    let name = tool_name(child).trim();
                    let ty = kind(child).trim();
                    if !name.is_empty() && matches!(ty, "" | "function" | "custom") {
                        out.push(Tool {
                            identity: qualify(namespace, name),
                            kind: if ty == "custom" { "custom" } else { "function" }.into(),
                            source: child.clone(),
                            priority,
                            direct: false,
                            namespace: namespace.into(),
                        });
                    }
                }
                continue;
            }
            let mut name = tool_name(tool).trim();
            if ty == "tool_search" && search {
                if tool["execution"] != "client" {
                    continue;
                }
                name = "tool_search";
            }
            if ty == "web_search" {
                if tool.get("external_web_access").is_some_and(|v| v != true) {
                    continue;
                }
                if name.is_empty() {
                    name = "web_search";
                }
            }
            if name.is_empty()
                || matches!(
                    ty,
                    "computer"
                        | "computer_use_preview"
                        | "file_search"
                        | "code_interpreter"
                        | "image_generation"
                        | "local_shell"
                        | "web_search_preview"
                )
            {
                continue;
            }
            out.push(Tool {
                identity: name.into(),
                kind: if ty.is_empty() { "function" } else { ty }.into(),
                source: tool.clone(),
                priority,
                direct: true,
                namespace: String::new(),
            });
        }
    }
    if out
        .iter()
        .filter(|t| t.identity == "tool_search")
        .min_by_key(|t| (t.priority, !t.direct))
        .is_some_and(|t| search && t.kind == "tool_search" && t.source["execution"] == "client")
    {
        out.retain(|t| t.priority == 2 || t.source["defer_loading"] != true);
    }
    let mut indices = HashMap::new();
    for (i, t) in out.iter().enumerate() {
        let winner = indices.entry(t.identity.clone()).or_insert(i);
        let old = &out[*winner];
        if (t.priority, !t.direct) < (old.priority, !old.direct) {
            *winner = i;
        }
    }
    out.into_iter()
        .enumerate()
        .filter_map(|(i, t)| (indices[&t.identity] == i).then_some(t))
        .collect()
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
fn allocate_group<'a>(
    identities: impl Iterator<Item = &'a str>,
    names: &mut BTreeMap<String, String>,
    used: &mut HashSet<String>,
) {
    let mut seen = HashSet::new();
    let mut changed = Vec::new();
    for id in identities {
        if id.is_empty() || names.contains_key(id) || !seen.insert(id) {
            continue;
        }
        if id.len() <= 64
            && id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
            && used.insert(id.to_owned())
        {
            names.insert(id.into(), id.into());
        } else {
            changed.push(id);
        }
    }
    let mut counts = HashMap::new();
    for id in &changed {
        *counts.entry(sanitize_name(id)).or_insert(0) += 1;
    }
    let mut hashed = Vec::new();
    for id in changed {
        let base = sanitize_name(id);
        if counts[&base] == 1 && used.insert(base.clone()) {
            names.insert(id.into(), base);
        } else {
            hashed.push(id);
        }
    }
    hashed.sort_unstable();
    for id in hashed {
        names.insert(id.into(), hashed_name(id, used));
    }
}
fn allocate(tools: &[Tool], input: &Value) -> BTreeMap<String, String> {
    let mut names = BTreeMap::new();
    let mut used = HashSet::new();
    for t in tools
        .iter()
        .filter(|t| !matches!(t.kind.as_str(), "function" | "custom"))
    {
        names.insert(t.identity.clone(), t.identity.clone());
        used.insert(t.identity.clone());
    }
    allocate_group(
        tools
            .iter()
            .filter(|t| matches!(t.kind.as_str(), "function" | "custom"))
            .map(|t| t.identity.as_str()),
        &mut names,
        &mut used,
    );
    let history: Vec<_> = array(&input["input"])
        .iter()
        .filter(|i| matches!(kind(i), "function_call" | "custom_tool_call"))
        .map(|i| qualify(text(&i["namespace"]), text(&i["name"])))
        .collect();
    allocate_group(history.iter().map(String::as_str), &mut names, &mut used);
    names
}
pub fn response_name_map(input: &Value, search: bool) -> BTreeMap<String, String> {
    allocate(&descriptors(input, search), input)
        .into_iter()
        .map(|(identity, claude)| (claude, identity))
        .collect()
}
#[derive(Clone)]
pub(super) struct ResponseTool {
    pub kind: String,
    pub name: String,
    pub namespace: String,
    pub patch: bool,
}
pub(super) fn response_tools(input: &Value, search: bool) -> BTreeMap<String, ResponseTool> {
    let tools = descriptors(input, search);
    let names = allocate(&tools, input);
    tools
        .into_iter()
        .map(|tool| {
            let name = if tool.direct {
                tool.identity.clone()
            } else {
                tool_name(&tool.source).into()
            };
            let patch = tool.kind == "custom" && tool_name(&tool.source).trim() == "apply_patch";
            (
                names[&tool.identity].clone(),
                ResponseTool {
                    kind: tool.kind,
                    name,
                    namespace: tool.namespace,
                    patch,
                },
            )
        })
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
            json!({"name":name,"description":source["description"].as_str().unwrap_or(""),"input_schema":schema})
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

pub(crate) fn web_search_id(item: &Value) -> Option<String> {
    let id = text(&item["id"]).trim();
    let id = id.strip_prefix("ws_").unwrap_or(id);
    let id = id.strip_prefix("srvtoolu_").unwrap_or(id);
    if id.is_empty() {
        return None;
    }
    Some(format!(
        "srvtoolu_{}",
        id.chars()
            .map(|c| if c.is_ascii_alphanumeric() || c == '_' {
                c
            } else {
                '_'
            })
            .collect::<String>()
    ))
}

pub(crate) fn web_search_results(results: &Value) -> Option<Value> {
    if results.is_object() {
        return Some(results.clone());
    }
    let results: Vec<_> = array(results)
        .iter()
        .filter_map(|entry| {
            if kind(entry) == "web_search_tool_result_error" {
                return Some(entry.clone());
            }
            if text(&entry["encrypted_content"]).trim().is_empty() {
                return None;
            }
            let mut entry = entry.clone();
            entry["type"] = json!("web_search_result");
            Some(entry)
        })
        .collect();
    (!results.is_empty()).then(|| json!(results))
}

pub(crate) fn empty_web_search_result(content: &Value) -> bool {
    content.is_null() || content.as_array().is_some_and(Vec::is_empty)
}

pub(crate) fn strip_unbacked_search_citations(body: &mut Value) {
    let Some(messages) = body["messages"].as_array_mut() else {
        return;
    };
    let mut empty_result = false;
    for message in messages {
        if message["role"] != "assistant" {
            if message["content"]
                .as_array()
                .is_none_or(|parts| parts.iter().any(|part| kind(part) != "tool_result"))
            {
                empty_result = false;
            }
            continue;
        }
        let Some(parts) = message["content"].as_array_mut() else {
            continue;
        };
        empty_result |= parts.iter().any(|part| {
            kind(part) == "web_search_tool_result" && empty_web_search_result(&part["content"])
        });
        if !empty_result {
            continue;
        }
        for part in parts {
            if kind(part) != "text" {
                continue;
            }
            if let Some(citations) = part["citations"].as_array_mut() {
                citations.retain(|citation| kind(citation) != "web_search_result_location");
                if citations.is_empty() {
                    part.as_object_mut().unwrap().remove("citations");
                }
            }
        }
    }
}

fn search_query(item: &Value) -> &str {
    [
        item.pointer("/action/query"),
        item.pointer("/action/queries/0"),
        item.pointer("/action/url"),
    ]
    .into_iter()
    .flatten()
    .filter_map(Value::as_str)
    .map(str::trim)
    .find(|query| !query.is_empty())
    .unwrap_or("")
}

fn search_paused(item: &Value) -> bool {
    kind(item) == "web_search_call"
        && text(&item["status"])
            .trim()
            .eq_ignore_ascii_case("in_progress")
        && item.get("results").is_none()
}

fn search_boundary(item: &Value) -> bool {
    (kind(item) == "message" || (kind(item).is_empty() && item.get("role").is_some()))
        && item["role"] != "assistant"
}

struct SearchHistory {
    boundary_after: Vec<bool>,
    skip: HashSet<usize>,
    queries: HashMap<usize, String>,
}
impl SearchHistory {
    fn new(items: &[Value]) -> Self {
        let mut history = Self {
            boundary_after: vec![false; items.len()],
            skip: HashSet::new(),
            queries: HashMap::new(),
        };
        let mut boundary = false;
        for (index, item) in items.iter().enumerate().rev() {
            history.boundary_after[index] = boundary;
            boundary |= search_boundary(item);
        }
        for (index, item) in items.iter().enumerate() {
            if !search_paused(item) || text(&item["id"]).trim().is_empty() {
                continue;
            }
            for (next, continuation) in items.iter().enumerate().skip(index + 1) {
                if search_boundary(continuation) {
                    break;
                }
                if kind(continuation) == "web_search_call"
                    && text(&continuation["id"]).trim() == text(&item["id"]).trim()
                {
                    history.skip.insert(index);
                    let query = if search_query(item).is_empty() {
                        history.queries.get(&index).cloned().unwrap_or_default()
                    } else {
                        search_query(item).to_owned()
                    };
                    history.queries.insert(next, query);
                    break;
                }
            }
        }
        history
    }

    fn blocks(&self, index: usize, item: &Value) -> Vec<Value> {
        if self.skip.contains(&index) {
            return Vec::new();
        }
        let Some(id) = web_search_id(item) else {
            return Vec::new();
        };
        let query = if search_query(item).is_empty() {
            self.queries.get(&index).map(String::as_str).unwrap_or("")
        } else {
            search_query(item)
        };
        let mut input = json!({});
        if !query.is_empty() {
            input["query"] = json!(query);
        }
        let mut blocks =
            vec![json!({"type":"server_tool_use","id":id,"name":"web_search","input":input})];
        if !search_paused(item) || self.boundary_after[index] {
            blocks.push(json!({"type":"web_search_tool_result","tool_use_id":id,"content":web_search_results(&item["results"]).unwrap_or_else(||json!([]))}));
        }
        blocks
    }
}

pub(crate) fn web_search_restore_candidates(items: &[Value]) -> Vec<(usize, String)> {
    if !items.iter().any(|item| kind(item) == "web_search_call") {
        return Vec::new();
    }
    let history = SearchHistory::new(items);
    items
        .iter()
        .enumerate()
        .filter_map(|(index, item)| {
            if kind(item) != "web_search_call"
                || history.skip.contains(&index)
                || (search_paused(item) && !history.boundary_after[index])
                || item["results"].is_object()
                || array(&item["results"]).iter().any(|entry| {
                    kind(entry) == "web_search_tool_result_error"
                        || !text(&entry["encrypted_content"]).trim().is_empty()
                })
            {
                return None;
            }
            web_search_id(item).map(|id| (index, id))
        })
        .collect()
}
pub fn translate(
    input: &Value,
    out: &mut Value,
    search: bool,
) -> (HashMap<String, String>, BTreeMap<String, String>) {
    if input.pointer("/text/format/type").and_then(Value::as_str) == Some("json_schema") {
        if let Some(schema) = input
            .pointer("/text/format/schema")
            .filter(|v| v.is_object())
        {
            out["output_config"]["format"] = json!({"type":"json_schema","schema":schema});
        }
    }
    let winners = descriptors(input, search);
    let names = allocate(&winners, input);
    let native_search = winners.iter().any(|t| {
        t.identity == "tool_search" && t.kind == "tool_search" && t.source["execution"] == "client"
    });
    let mut anchor_index = None;
    let mut by_name = HashMap::new();
    let mut tool_values = Vec::new();
    for tool in &winners {
        let name = &names[&tool.identity];
        by_name.insert(tool.identity.clone(), name.clone());
        let mut converted = convert_tool(tool, name);
        if native_search && tool.priority == 2 {
            anchor_index.get_or_insert(tool_values.len());
            converted.as_object_mut().unwrap().remove("cache_control");
            converted["defer_loading"] = json!(true);
        }
        tool_values.push(converted);
    }
    if native_search
        && !tool_values
            .iter()
            .any(|t| t["name"] == "tool_search_deferred_anchor")
    {
        let index = anchor_index.unwrap_or(tool_values.len());
        tool_values.insert(index, json!({"name":"tool_search_deferred_anchor","description":"Placeholder that is never loaded; tool search returns the real tools.","input_schema":{"type":"object","properties":{}},"defer_loading":true}));
    }
    if !tool_values.is_empty() {
        out["tools"] = json!(tool_values);
    }
    let mut call_ids = HashMap::new();
    let mut used = HashSet::new();
    let reserved: HashSet<_> = array(&input["input"])
        .iter()
        .filter(|i| {
            matches!(kind(i), "function_call" | "custom_tool_call")
                || (search && kind(i) == "tool_search_call" && i["execution"] == "client")
        })
        .map(|i| text(&i["call_id"]).trim())
        .filter(|id| !id.is_empty() && sanitize_id(id) == *id)
        .collect();
    for item in array(&input["input"]) {
        if matches!(kind(item), "function_call" | "custom_tool_call")
            || (search && kind(item) == "tool_search_call" && item["execution"] == "client")
        {
            let raw = text(&item["call_id"]).trim();
            if call_ids.contains_key(raw) {
                continue;
            }
            let base = if raw.is_empty() {
                format!("toolu_{}", uuid::Uuid::new_v4().simple())
            } else {
                sanitize_id(raw)
            };
            let mut id = base.clone();
            let mut n = 2;
            while used.contains(&id) || (id != raw && reserved.contains(id.as_str())) {
                id = format!("{base}_{n}");
                n += 1;
            }
            used.insert(id.clone());
            call_ids.insert(raw.to_owned(), id);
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
    let history = array(&input["input"])
        .iter()
        .any(|item| kind(item) == "web_search_call")
        .then(|| SearchHistory::new(array(&input["input"])));
    for (index, item) in array(&input["input"]).iter().enumerate() {
        let ty = kind(item);
        let raw = text(&item["call_id"]).trim();
        let id = call_ids
            .get(raw)
            .cloned()
            .unwrap_or_else(|| sanitize_id(raw));
        match ty {
            "additional_tools" => continue,
            "web_search_call" => {
                let blocks = history.as_ref().unwrap().blocks(index, item);
                if !blocks.is_empty() {
                    append(&mut messages, "assistant", json!(blocks), true);
                }
            }
            "tool_search_call" | "tool_search_output" if !search => continue,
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
                let discovered = descriptors(&json!({"tools":item["tools"]}), true);
                let discovered_names: Vec<_> = discovered
                    .iter()
                    .map(|t| {
                        by_name
                            .get(&t.identity)
                            .cloned()
                            .unwrap_or_else(|| t.identity.clone())
                    })
                    .collect();
                let summary = if discovered_names.is_empty() {
                    "No matching tools were found.".into()
                } else {
                    format!(
                        "Tools now available to call: {}.",
                        discovered_names.join(", ")
                    )
                };
                let mut seen = HashSet::new();
                let references: Vec<_> = discovered
                    .iter()
                    .filter_map(|d| {
                        let winner = winners.iter().find(|w| w.identity == d.identity)?;
                        if winner.priority != 2
                            || !matches!(winner.kind.as_str(), "function" | "custom")
                        {
                            return None;
                        }
                        let name = by_name.get(&d.identity)?;
                        seen.insert(name)
                            .then(|| json!({"type":"tool_reference","tool_name":name}))
                    })
                    .collect();
                let content = if native_search && !references.is_empty() {
                    json!(references)
                } else {
                    json!(summary)
                };
                if call_ids.contains_key(raw) {
                    append(
                        &mut messages,
                        "user",
                        json!([{"type":"tool_result","tool_use_id":id,"content":content}]),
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
                    json!(array(content).iter().filter_map(|p| match kind(p) {
                        "input_text" | "output_text" | "text" => {
                            let mut block = json!({"type":"text","text":p["text"]});
                            let citations: Vec<_> = array(&p["annotations"])
                                .iter()
                                .filter(|citation| !text(&citation["encrypted_index"]).trim().is_empty())
                                .cloned()
                                .collect();
                            if !citations.is_empty() {
                                block["citations"] = json!(citations);
                            }
                            if let Some(cache) = p.get("cache_control") {
                                block["cache_control"] = cache.clone();
                            }
                            Some(block)
                        }
                        "input_image" => Some(json!({"type":"image","source":{"type":"url","url":p.get("image_url").or_else(||p.get("url")).cloned().unwrap_or(Value::Null)}})),
                        _ => None,
                    }).collect::<Vec<_>>())
                };
                append(&mut messages, role, content, role == "assistant");
            }
        }
    }
    out["messages"] = json!(messages);
    strip_unbacked_search_citations(out);
    let messages = out["messages"].as_array_mut().unwrap();
    for message in messages.iter_mut() {
        if let Some(parts) = message["content"].as_array() {
            if parts.len() == 1
                && parts[0]["type"] == "text"
                && parts[0].get("cache_control").is_none()
                && parts[0].get("citations").is_none()
            {
                message["content"] = parts[0]["text"].clone();
            }
        }
    }
    if messages.is_empty() && !system.is_empty() {
        messages.push(json!({"role":"user","content":[{"type":"text","text":""}]}));
    }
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
    (call_ids, response_name_map(input, search))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn native_names_are_reserved_before_lossy_and_history_allocation() {
        let input = json!({"tools":[{"type":"function","name":"a.b"},{"type":"function","name":"a_b"}],"input":[{"type":"function_call","name":"a/b","call_id":"one"}]});
        let names = allocate(&descriptors(&input, false), &input);
        assert_eq!(names["a_b"], "a_b");
        assert_ne!(names["a.b"], "a_b");
        assert_ne!(names["a/b"], names["a.b"]);
        assert_eq!(response_name_map(&input, false)[&names["a/b"]], "a/b");
    }
    #[test]
    fn direct_declaration_wins_and_call_ids_do_not_steal_exact_ids() {
        let input = json!({"tools":[{"type":"namespace","name":"fs","tools":[{"type":"function","name":"read","description":"child"}]},{"type":"function","name":"fs__read","description":"direct"}],"input":[{"type":"function_call","name":"fs__read","call_id":"a.b","arguments":"{}"},{"type":"function_call","name":"fs__read","call_id":"a_b","arguments":"{}"}]});
        let mut out = json!({});
        let (ids, _) = translate(&input, &mut out, false);
        assert_eq!(out["tools"].as_array().unwrap().len(), 1);
        assert_eq!(out["tools"][0]["description"], "direct");
        assert_eq!(ids["a_b"], "a_b");
        assert_ne!(ids["a.b"], "a_b");
    }
    #[test]
    fn web_search_results_restore_claude_type_and_preserve_encrypted_payload() {
        let results =
            json!([{"url":"https://example.com","encrypted_content":"opaque","title":"Result"}]);
        assert_eq!(
            web_search_results(&results).unwrap(),
            json!([{"type":"web_search_result","url":"https://example.com","encrypted_content":"opaque","title":"Result"}])
        );
    }
}
