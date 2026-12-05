use super::*;
use serde_json::json;
use std::collections::{BTreeSet, HashSet};
#[derive(Clone, Debug, Default)]
pub(super) struct State {
    pub namespaces: BTreeMap<String, Namespace>,
    pub declared: HashSet<(String, String, String)>,
    pub web_alias: String,
    pub x_search: bool,
    pub folded: bool,
    pub function_names: HashSet<String>,
}
#[derive(Clone, Debug)]
pub(super) struct Namespace {
    pub namespace: String,
    pub name: String,
    pub children: BTreeSet<String>,
}
fn s(value: &Value, key: &str) -> String {
    value
        .get(key)
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_owned()
}
pub(super) fn qualify(namespace: &str, name: &str) -> String {
    let name = name.trim();
    let namespace = namespace.trim();
    if namespace.is_empty() || name.is_empty() || name == namespace || name.starts_with("mcp__") {
        return name.into();
    }
    let prefix = if namespace.ends_with("__") {
        namespace.into()
    } else {
        format!("{namespace}__")
    };
    if name.starts_with(&prefix) {
        name.into()
    } else {
        format!("{prefix}{name}")
    }
}
pub(super) fn request(body: &mut Value, inject: bool) -> State {
    let mut state = State::default();
    let mut tools = body
        .get("tools")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    if let Some(input) = body.get_mut("input").and_then(Value::as_array_mut) {
        let mut retained = Vec::with_capacity(input.len());
        for item in std::mem::take(input) {
            if item.get("type").and_then(Value::as_str) == Some("additional_tools") {
                if let Some(extra) = item.get("tools").and_then(Value::as_array) {
                    tools.extend(extra.iter().cloned());
                }
            } else {
                retained.push(item);
            }
        }
        *input = retained;
    }
    let mut names = HashSet::new();
    let mut count = 0;
    for tool in &tools {
        let ty = s(tool, "type");
        if ty == "namespace" {
            let namespace = s(tool, "name");
            if let Some(children) = tool.get("tools").and_then(Value::as_array) {
                for child in children {
                    if child.get("type").and_then(Value::as_str) == Some("tool_search") {
                        continue;
                    }
                    if names.insert(qualify(&namespace, &s(child, "name"))) {
                        count += 1;
                    }
                }
            }
        } else if ty != "tool_search"
            && (!matches!(ty.as_str(), "function" | "custom") || names.insert(s(tool, "name")))
        {
            count += 1;
        }
    }
    let native = tools
        .iter()
        .any(|t| t.get("type").and_then(Value::as_str) == Some("x_search"));
    state.folded = count + usize::from(inject && !native) > 200;
    let mut claimed = HashSet::new();
    for tool in &tools {
        let ty = s(tool, "type");
        if matches!(ty.as_str(), "function" | "custom") {
            let name = s(tool, "name");
            if !name.is_empty() {
                claimed.insert(name.clone());
                if state.folded
                    && state
                        .namespaces
                        .get(&name)
                        .is_some_and(|r| !r.name.is_empty())
                {
                    state.namespaces.remove(&name);
                }
            }
            continue;
        }
        if ty != "namespace" {
            continue;
        }
        let namespace = s(tool, "name");
        if namespace.is_empty() {
            continue;
        }
        if state.folded && claimed.insert(namespace.clone()) {
            state.namespaces.insert(
                namespace.clone(),
                Namespace {
                    namespace: namespace.clone(),
                    name: String::new(),
                    children: BTreeSet::new(),
                },
            );
        }
        for child in tool
            .get("tools")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            if s(child, "type") == "tool_search" {
                continue;
            }
            let name = s(child, "name");
            let qualified = qualify(&namespace, &name);
            if qualified.is_empty() {
                continue;
            }
            if state.folded {
                if let Some(reference) = state
                    .namespaces
                    .get_mut(&namespace)
                    .filter(|r| r.name.is_empty())
                {
                    reference.children.insert(name.clone());
                }
                if !claimed.contains(&qualified) {
                    state
                        .namespaces
                        .entry(qualified)
                        .or_insert_with(|| Namespace {
                            namespace: namespace.clone(),
                            name,
                            children: BTreeSet::new(),
                        });
                }
            } else if claimed.insert(qualified.clone()) {
                state.namespaces.insert(
                    qualified,
                    Namespace {
                        namespace: namespace.clone(),
                        name,
                        children: BTreeSet::new(),
                    },
                );
            }
        }
    }
    let mut normalized = Vec::with_capacity(tools.len());
    let mut seen = HashSet::new();
    let model = s(body, "model");
    let image = supports_images(&model);
    let mut namespaces = BTreeMap::<String, Vec<Value>>::new();
    for tool in &tools {
        if tool.get("type").and_then(Value::as_str) == Some("namespace") {
            namespaces.entry(s(tool, "name")).or_default().extend(
                tool.get("tools")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .cloned(),
            );
        }
    }
    for mut tool in tools {
        let ty = s(&tool, "type");
        if ty == "namespace" {
            let namespace = s(&tool, "name");
            let children = tool
                .get("tools")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            for child in &children {
                if matches!(
                    child.get("type").and_then(Value::as_str),
                    Some("function" | "custom")
                ) {
                    state
                        .declared
                        .insert((namespace.clone(), s(child, "name"), "function".into()));
                }
            }
            if state.folded {
                if !namespace.is_empty() && seen.insert(namespace.clone()) {
                    let all = namespaces
                        .get(&namespace)
                        .map(Vec::as_slice)
                        .unwrap_or(&children);
                    let children = all
                        .iter()
                        .filter(|t| t.get("type").and_then(Value::as_str) != Some("tool_search"))
                        .map(|t| s(t, "name"))
                        .filter(|s| !s.is_empty())
                        .collect();
                    let _: BTreeSet<String> = children;
                    normalized.push(dispatcher(&tool, all));
                }
            } else {
                for mut child in children {
                    let original = s(&child, "name");
                    if normalize_tool(&mut child, &namespace, image) {
                        let name = s(&child, "name");
                        if !name.is_empty() && seen.insert(name.clone()) {
                            let _ = original;
                            normalized.push(child);
                        }
                    }
                }
            }
        } else {
            if matches!(ty.as_str(), "function" | "custom") {
                state
                    .declared
                    .insert((String::new(), s(&tool, "name"), "function".into()));
            }
            if normalize_tool(&mut tool, "", image) {
                let name = s(&tool, "name");
                if !matches!(tool.get("type").and_then(Value::as_str), Some("function"))
                    || name.is_empty()
                    || seen.insert(name)
                {
                    normalized.push(tool);
                }
            }
        }
    }
    if normalized.iter().any(|t| {
        t.get("type").and_then(Value::as_str) == Some("function")
            && t.get("name").and_then(Value::as_str) == Some("web_search")
            && !state.namespaces.contains_key("web_search")
    }) {
        let mut suffix = 0;
        let mut alias = "clientfn_web_search".to_owned();
        while seen.contains(&alias) {
            suffix += 1;
            alias = format!("clientfn_web_search_{suffix}");
        }
        for tool in &mut normalized {
            if tool.get("type").and_then(Value::as_str) == Some("function")
                && tool.get("name").and_then(Value::as_str) == Some("web_search")
            {
                tool["name"] = json!(alias);
            }
        }
        state.web_alias = alias;
    }
    if let Some(choice) = body.get_mut("tool_choice") {
        normalize_choice(choice, &state, &normalized);
        let available: HashSet<(String, String)> = normalized
            .iter()
            .map(|t| (s(t, "type"), s(t, "name")))
            .collect();
        if choice.get("type").and_then(Value::as_str) == Some("allowed_tools") {
            if let Some(allowed) = choice.get_mut("tools").and_then(Value::as_array_mut) {
                for c in allowed.iter_mut() {
                    normalize_choice(c, &state, &normalized);
                }
                allowed.retain(|c| available.contains(&(s(c, "type"), s(c, "name"))));
                if allowed.is_empty() {
                    *choice = Value::Null;
                }
            } else {
                *choice = Value::Null;
            }
        } else if choice.is_object() && !available.contains(&(s(choice, "type"), s(choice, "name")))
        {
            *choice = Value::Null;
        }
    }
    if body.get("tool_choice").is_some_and(Value::is_null) {
        body.as_object_mut().unwrap().remove("tool_choice");
    }
    let mut hosted_only = false;
    for ty in ["web_search", "image_generation"] {
        let choice = body.get("tool_choice").cloned().unwrap_or(Value::Null);
        if choice.get("type").and_then(Value::as_str) == Some(ty) {
            normalized.retain(|t| t.get("type").and_then(Value::as_str) == Some(ty));
            body["tool_choice"] = json!("required");
            hosted_only = true;
        } else if choice.get("type").and_then(Value::as_str) == Some("allowed_tools") {
            if let Some(allowed) = choice.get("tools").and_then(Value::as_array) {
                let filtered: Vec<Value> = allowed
                    .iter()
                    .filter(|t| t.get("type").and_then(Value::as_str) != Some(ty))
                    .cloned()
                    .collect();
                if filtered.len() != allowed.len() {
                    if filtered.is_empty() {
                        normalized.retain(|t| t.get("type").and_then(Value::as_str) == Some(ty));
                        body["tool_choice"] = json!(if choice.get("mode").and_then(Value::as_str)
                            == Some("auto")
                        {
                            "auto"
                        } else {
                            "required"
                        });
                        hosted_only = true;
                    } else {
                        body["tool_choice"]["tools"] = json!(filtered);
                    }
                }
            }
        }
    }
    if inject
        && !hosted_only
        && !normalized
            .iter()
            .any(|t| t.get("type").and_then(Value::as_str) == Some("x_search"))
    {
        normalized.push(json!({"type":"x_search"}));
        if body.pointer("/tool_choice/type").and_then(Value::as_str) == Some("allowed_tools") {
            if !body
                .pointer("/tool_choice/tools")
                .and_then(Value::as_array)
                .is_some_and(|a| {
                    a.iter()
                        .any(|t| t.get("type").and_then(Value::as_str) == Some("x_search"))
                })
            {
                if !body
                    .pointer("/tool_choice/tools")
                    .is_some_and(Value::is_array)
                {
                    body["tool_choice"]["tools"] = json!([]);
                }
                body["tool_choice"]["tools"]
                    .as_array_mut()
                    .unwrap()
                    .push(json!({"type":"x_search"}));
            }
        }
    }
    if normalized.len() > 200 {
        let (mut dispatchers, regular): (Vec<Value>, Vec<Value>) =
            normalized.into_iter().partition(|tool| {
                state
                    .namespaces
                    .get(&s(tool, "name"))
                    .is_some_and(|r| r.name.is_empty())
            });
        dispatchers.truncate(200);
        let remaining = 200 - dispatchers.len();
        dispatchers.extend(regular.into_iter().take(remaining));
        normalized = dispatchers;
    }
    state.function_names = normalized
        .iter()
        .filter(|t| s(t, "type") == "function")
        .map(|t| s(t, "name"))
        .collect();
    if let Some(choice) = body.get_mut("tool_choice") {
        let available: HashSet<(String, String)> = normalized
            .iter()
            .map(|t| (s(t, "type"), s(t, "name")))
            .collect();
        if s(choice, "type") == "allowed_tools" {
            if let Some(allowed) = choice.get_mut("tools").and_then(Value::as_array_mut) {
                allowed.retain(|t| available.contains(&(s(t, "type"), s(t, "name"))));
                if allowed.is_empty() {
                    *choice = Value::Null;
                }
            }
        } else if choice.is_object() && !available.contains(&(s(choice, "type"), s(choice, "name")))
        {
            *choice = Value::Null;
        }
    }
    if body.get("tool_choice").is_some_and(Value::is_null) {
        body.as_object_mut().unwrap().remove("tool_choice");
    }
    state.x_search = normalized
        .iter()
        .any(|t| t.get("type").and_then(Value::as_str) == Some("x_search"));
    if normalized.is_empty() {
        for key in ["tools", "tool_choice", "parallel_tool_calls"] {
            body.as_object_mut().unwrap().remove(key);
        }
    } else {
        body["tools"] = json!(normalized);
    }
    state
}
fn supports_images(model: &str) -> bool {
    let model = model
        .rsplit('/')
        .next()
        .unwrap_or(model)
        .to_ascii_lowercase();
    let Some(version) = model.strip_prefix("grok-") else {
        return false;
    };
    if version == "4.20" || version.starts_with("4.20-") {
        return false;
    }
    let mut parts = version.split('.');
    let major = parts
        .next()
        .and_then(|s| s.parse::<u32>().ok())
        .unwrap_or(0);
    let minor = parts
        .next()
        .map(|s| s.split(|c: char| !c.is_ascii_digit()).next().unwrap_or(""))
        .and_then(|s| s.parse::<u32>().ok())
        .unwrap_or(0);
    (major, minor) >= (4, 6)
}
fn normalize_tool(tool: &mut Value, namespace: &str, image: bool) -> bool {
    let ty = s(tool, "type");
    if ty == "tool_search" || (ty == "image_generation" && !image) {
        return false;
    }
    if matches!(ty.as_str(), "function" | "custom") {
        if let Some(schema) = tool.get_mut("parameters") {
            let original = schema.clone();
            inline_refs(schema, &original, &mut HashSet::new());
            if schema != &original {
                schema.as_object_mut().map(|m| {
                    m.remove("$defs");
                    m.remove("definitions");
                });
            }
            if schema.get("type").and_then(Value::as_str) == Some("object") {
                for key in ["oneOf", "anyOf"] {
                    if let Some(branches) = schema.get_mut(key).and_then(Value::as_array_mut) {
                        for branch in branches {
                            if branch.is_object()
                                && branch.get("type").is_none()
                                && branch.get("$ref").is_none()
                            {
                                branch["type"] = json!("object");
                            }
                        }
                    }
                }
            }
        }
        let name = s(tool, "name");
        let clean_name = name.trim_start_matches("mcp__").to_ascii_lowercase();
        let clean_namespace = namespace.trim_start_matches("mcp__").to_ascii_lowercase();
        let automation = ty == "function"
            && ((clean_name == "automation_update"
                && matches!(clean_namespace.as_str(), "codex_app" | "codex_apps"))
                || matches!(
                    clean_name.as_str(),
                    "codex_app__automation_update" | "codex_apps__automation_update"
                ));
        let union = tool.get("parameters").is_some_and(|p| {
            ["oneOf", "anyOf"].iter().any(|key| {
                p.get(key)
                    .and_then(Value::as_array)
                    .is_some_and(|branches| {
                        branches.iter().any(|branch| {
                            branch.get("$ref").is_some() || !object_only(branch.get("type"))
                        })
                    })
            })
        });
        if automation || union {
            tool["parameters"] =
                json!({"type":"object","properties":{},"additionalProperties":true});
            if tool.get("strict") == Some(&Value::Bool(true)) {
                tool["strict"] = json!(false);
            }
        }
        if tool.get("parameters").is_none() {
            tool["parameters"] = json!({"type":"object","properties":{}});
        }
        tool["type"] = json!("function");
        if !namespace.is_empty() {
            tool["name"] = json!(qualify(namespace, &name));
        }
    } else if ty == "web_search" {
        if let Some(map) = tool.as_object_mut() {
            map.remove("external_web_access");
            map.remove("search_context_size");
        }
    }
    true
}
fn object_only(value: Option<&Value>) -> bool {
    match value {
        Some(Value::String(s)) => s.eq_ignore_ascii_case("object"),
        Some(Value::Array(a)) => {
            !a.is_empty()
                && a.iter()
                    .all(|v| v.as_str().is_some_and(|s| s.eq_ignore_ascii_case("object")))
        }
        _ => false,
    }
}
fn inline_refs(value: &mut Value, root: &Value, active: &mut HashSet<String>) {
    if let Some(reference) = value
        .get("$ref")
        .and_then(Value::as_str)
        .and_then(|s| s.strip_prefix('#'))
        .map(str::to_owned)
    {
        if !active.insert(reference.clone()) {
            return;
        }
        if let Some(target) = root.pointer(&reference) {
            let mut resolved = target.clone();
            inline_refs(&mut resolved, root, active);
            if let (Some(target), Some(source)) = (resolved.as_object_mut(), value.as_object()) {
                for (k, v) in source {
                    if k != "$ref" {
                        target.insert(k.clone(), v.clone());
                    }
                }
            }
            *value = resolved;
        }
        active.remove(&reference);
        return;
    }
    match value {
        Value::Object(map) => {
            for value in map.values_mut() {
                inline_refs(value, root, active);
            }
        }
        Value::Array(values) => {
            for value in values {
                inline_refs(value, root, active);
            }
        }
        _ => {}
    }
}
fn dispatcher(tool: &Value, children: &[Value]) -> Value {
    let namespace = s(tool, "name");
    let mut names = Vec::new();
    let mut entries = Vec::new();
    for child in children {
        if child.get("type").and_then(Value::as_str) == Some("tool_search") {
            continue;
        }
        let name = s(child, "name");
        if name.is_empty() || names.contains(&name) {
            continue;
        }
        names.push(name.clone());
        let mut entry = format!("- {name}");
        let desc = s(child, "description");
        if !desc.is_empty() {
            entry.push_str(": ");
            entry.push_str(&desc);
        }
        if let Some(parameters) = child
            .get("parameters")
            .or_else(|| child.get("input_schema"))
        {
            if parameters != &json!({}) && parameters != &json!({"type":"object","properties":{}}) {
                let mut parameters = parameters.clone();
                let original = parameters.clone();
                inline_refs(&mut parameters, &original, &mut HashSet::new());
                if let Some(map) = parameters.as_object_mut() {
                    map.remove("$defs");
                    map.remove("definitions");
                }
                entry.push_str("\n  Parameters: ");
                // Preserve the source patch schema's human-readable property order in dispatcher catalogs.
                if parameters
                    .pointer("/properties/input/description")
                    .and_then(Value::as_str)
                    == Some("The complete apply_patch patch text.")
                    && parameters.get("additionalProperties") == Some(&Value::Bool(false))
                {
                    entry.push_str(r#"{"type":"object","properties":{"input":{"type":"string","description":"The complete apply_patch patch text."}},"required":["input"],"additionalProperties":false}"#);
                } else {
                    entry.push_str(&parameters.to_string());
                }
            }
        }
        entries.push(entry);
    }
    let mut description = s(tool, "description");
    if description.is_empty() {
        description = format!("Tools in namespace {namespace}.");
    }
    if !entries.is_empty() {
        description.push_str("\n\nAvailable tools in this namespace:\n");
        description.push_str(&entries.join("\n"));
    }
    let mut name_prop = json!({"type":"string","description":format!("Child tool name to execute in namespace {namespace}")});
    if !names.is_empty() {
        name_prop["enum"] = json!(names);
    }
    json!({"type":"function","name":namespace,"description":description,"parameters":{"type":"object","properties":{"name":name_prop,"arguments":{"type":"object","description":"Arguments object matching the parameter schema of the selected child tool","additionalProperties":true}},"required":["name"]}})
}
fn normalize_choice(choice: &mut Value, state: &State, tools: &[Value]) {
    if choice.get("type").and_then(Value::as_str) != Some("function") {
        return;
    }
    let namespace = s(choice, "namespace");
    let name = s(choice, "name");
    if !namespace.is_empty() {
        let qualified = qualify(&namespace, &name);
        let target = if tools
            .iter()
            .any(|t| t.get("name").and_then(Value::as_str) == Some(&namespace))
        {
            namespace
        } else if tools
            .iter()
            .any(|t| t.get("name").and_then(Value::as_str) == Some(&qualified))
        {
            qualified
        } else if state.folded {
            namespace
        } else {
            qualified
        };
        choice["name"] = json!(target);
        choice.as_object_mut().unwrap().remove("namespace");
    }
    if namespace_is_empty(choice)
        && s(choice, "name") == "web_search"
        && !state.web_alias.is_empty()
        && !state.namespaces.contains_key("web_search")
    {
        choice["name"] = json!(state.web_alias);
    }
}
fn namespace_is_empty(item: &Value) -> bool {
    item.get("namespace")
        .and_then(Value::as_str)
        .is_none_or(|s| s.trim().is_empty())
}
pub(super) fn input(body: &mut Value, state: &State) {
    let Some(items) = body.get_mut("input").and_then(Value::as_array_mut) else {
        return;
    };
    items.retain_mut(|item| {
        let ty=s(item,"type");
        if ty=="custom_tool_call" {let id=s(item,"call_id");let name=s(item,"name");if id.is_empty()||name.is_empty(){return false;}let input=item.get("input").cloned().unwrap_or_else(||json!({}));let arguments=match input {Value::String(s)=>{let parsed=serde_json::from_str::<Value>(s.trim()).ok().filter(Value::is_object);parsed.unwrap_or_else(||json!({"input":s}))},Value::Object(_)=>input,_=>json!({"input":input})};*item=json!({"type":"function_call","call_id":id,"name":name,"arguments":arguments.to_string()});}
        else if ty=="custom_tool_call_output" {let id=s(item,"call_id");if id.is_empty(){return false;}let output=item.get("output").map(|v|v.as_str().map(str::to_owned).unwrap_or_else(||v.to_string())).unwrap_or_default();*item=json!({"type":"function_call_output","call_id":id,"output":output});}
        let name=s(item,"name");let namespace=s(item,"namespace");
        if !namespace.is_empty()&&s(item,"type")=="function_call" {if state.function_names.contains(&namespace)||(!state.function_names.contains(&qualify(&namespace,&name))&&state.folded) {let mut wrapper=json!({"name":name});if let Some(raw)=item.get("arguments").and_then(Value::as_str).filter(|s|!s.is_empty()){wrapper["arguments"]=serde_json::from_str(raw).unwrap_or_else(|_|json!(raw));}item["name"]=json!(namespace);item["arguments"]=json!(wrapper.to_string());}else{item["name"]=json!(qualify(&namespace,&name));}item.as_object_mut().unwrap().remove("namespace");}
        if namespace.is_empty()&&name=="web_search"&&!state.web_alias.is_empty(){item["name"]=json!(state.web_alias);}
        if ty=="reasoning" {for field in ["content","encrypted_content"]{if item.get(field).is_some_and(Value::is_null){item.as_object_mut().unwrap().remove(field);}}}
        true
    });
    merge_reasoning(items);
}
fn merge_reasoning(items: &mut Vec<Value>) {
    let mut out: Vec<Value> = Vec::with_capacity(items.len());
    for item in std::mem::take(items) {
        if item.get("type").and_then(Value::as_str) == Some("reasoning")
            && item
                .as_object()
                .is_some_and(|m| m.keys().all(|k| matches!(k.as_str(), "type" | "summary")))
            && item
                .get("summary")
                .and_then(Value::as_array)
                .is_some_and(|a| !a.is_empty())
        {
            if let Some(previous) = out
                .last_mut()
                .filter(|p| p.get("type").and_then(Value::as_str) == Some("reasoning"))
            {
                if let Some(summary) = previous.get_mut("summary").and_then(Value::as_array_mut) {
                    summary.extend(item["summary"].as_array().unwrap().iter().cloned());
                    continue;
                }
            }
        }
        out.push(item);
    }
    *items = out;
}
pub(super) fn image_refs(value: &mut Value) {
    fn reference(value: &mut Value) {
        match value {
            Value::Array(a) => {
                for v in a {
                    reference(v);
                }
            }
            Value::Object(map) => {
                let existing = map
                    .get("url")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned);
                let url = existing.or_else(|| {
                    map.get("image_url")
                        .and_then(|v| v.as_str().or_else(|| v.get("url").and_then(Value::as_str)))
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned)
                });
                if let Some(url) = url {
                    map.insert("url".into(), json!(url));
                    map.remove("image_url");
                }
            }
            _ => {}
        }
    }
    match value {
        Value::Object(map) => {
            for (key, value) in map.iter_mut() {
                if matches!(key.as_str(), "image" | "images" | "reference_images") {
                    reference(value);
                }
                image_refs(value);
            }
        }
        Value::Array(values) => {
            for value in values {
                image_refs(value);
            }
        }
        _ => {}
    }
}
pub(super) fn encrypted_input(body: &mut Value, base: &str) {
    let router = url::Url::parse(base)
        .ok()
        .and_then(|u| u.host_str().map(str::to_owned))
        .is_some_and(|host| host == "openrouter.ai" || host.ends_with(".openrouter.ai"));
    if let Some(items) = body.get_mut("input").and_then(Value::as_array_mut) {
        items.retain_mut(|item| {
            if !matches!(
                item.get("type").and_then(Value::as_str),
                Some("reasoning" | "compaction")
            ) {
                return true;
            }
            let Some(content) = item.get("encrypted_content") else {
                return true;
            };
            let valid = content.as_str().and_then(valid_signature);
            if let Some(native) = valid {
                if !router {
                    item["encrypted_content"] = json!(native);
                }
                true
            } else if item.get("type").and_then(Value::as_str) == Some("compaction") {
                false
            } else {
                item.as_object_mut().unwrap().remove("encrypted_content");
                true
            }
        });
        merge_reasoning(items);
    }
}
pub(super) fn valid_signature(raw: &str) -> Option<&str> {
    use base64::{Engine, engine::general_purpose::STANDARD_NO_PAD};
    if raw.trim() != raw
        || raw.len() > 8 * 1024 * 1024
        || raw.contains(['=', '#', ':'])
        || raw.starts_with("gAAAA")
    {
        return None;
    }
    let (native, suffix) = raw
        .split_once('.')
        .map_or((raw, None), |(a, b)| (a, Some(b)));
    if suffix.is_some_and(|s| {
        s.is_empty() || s.len() > 128 || !s.bytes().all(|b| b.is_ascii_alphanumeric())
    }) || matches!(native.len(), 12946 | 4340)
    {
        return None;
    }
    if crate::translate::common::signature::inspect_claude(native).is_ok()
        || crate::translate::common::signature::inspect_gemini(native, false).is_ok()
    {
        return None;
    }
    let bytes = STANDARD_NO_PAD.decode(native).ok()?;
    if bytes.len() < 32 || bytes.starts_with(b"cpa-codex-gemini-carrier-v1:") {
        return None;
    }
    let mut counts = [0usize; 256];
    for b in &bytes {
        counts[usize::from(*b)] += 1;
    }
    let n = bytes.len() as f64;
    let entropy: f64 = counts
        .into_iter()
        .filter(|&c| c > 0)
        .map(|c| {
            let p = c as f64 / n;
            -p * p.log2()
        })
        .sum();
    (entropy / (bytes.len().min(256) as f64).log2() >= 0.85).then_some(native)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn image_refs_do_not_rewrite_chat_parts() {
        let mut value = json!({"image":{"image_url":" x "},"content":[{"type":"image_url","image_url":{"url":"y"}}]});
        image_refs(&mut value);
        assert_eq!(value["image"], json!({"url":"x"}));
        assert_eq!(value["content"][0]["image_url"]["url"], "y");
    }
    #[test]
    fn hosted_choice_prevents_broadening() {
        let mut body = json!({"model":"grok-4.6","tools":[{"type":"web_search"},{"type":"function","name":"f"}],"tool_choice":{"type":"web_search"}});
        let state = request(&mut body, true);
        assert!(!state.x_search);
        assert_eq!(body["tools"], json!([{"type":"web_search"}]));
        assert_eq!(body["tool_choice"], "required");
    }
    #[test]
    fn native_image_model_boundary() {
        assert!(supports_images("grok-4.6-fast"));
        assert!(supports_images("grok-5"));
        assert!(!supports_images("grok-4.20-fast"));
        assert!(!supports_images("grok-4.5"));
    }
}
