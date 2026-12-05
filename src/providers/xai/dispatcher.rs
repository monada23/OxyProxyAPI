//! xAI namespace-dispatch envelopes; patch syntax and capsules remain owned by Meta's bridge.
use super::*;
use serde_json::json;

#[derive(Default)]
struct Call {
    namespace: String,
    source: String,
    events: Vec<Value>,
    child: String,
    arguments: Option<Value>,
    completed: bool,
    ordinary: bool,
    patch: bool,
    bad: bool,
    item_id: String,
    call_id: String,
    output_index: Option<i64>,
    kind: String,
}
#[derive(Default)]
pub(super) struct Dispatchers {
    aliases: HashMap<String, usize>,
    calls: Vec<Call>,
    sequence: i64,
    response_id: String,
    terminal: bool,
    failure_emitted: bool,
}
fn keys(event: &Value) -> Vec<String> {
    let mut keys = Vec::with_capacity(5);
    for (kind, value) in [
        ("item", event.pointer("/item/id")),
        ("item", event.get("item_id")),
        ("call", event.pointer("/item/call_id")),
        ("call", event.get("call_id")),
        ("index", event.get("output_index")),
    ] {
        if let Some(value) = value.filter(|v| !v.is_null()) {
            let key = value
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| value.to_string());
            if !key.is_empty() {
                keys.push(format!("{kind}:{key}"));
            }
        }
    }
    keys
}
fn item(event: &Value) -> &Value {
    event.get("item").unwrap_or(event)
}
fn arguments(wrapper: &Value) -> Value {
    if let Some(arguments) = wrapper.get("arguments") {
        if let Some(raw) = arguments.as_str() {
            serde_json::from_str(raw).unwrap_or_else(|_| json!(raw))
        } else {
            arguments.clone()
        }
    } else {
        let mut wrapper = wrapper.clone();
        if let Some(map) = wrapper.as_object_mut() {
            map.remove("name");
        }
        wrapper
    }
}
fn fail() -> ExecutionError {
    let mut err = error(
        StatusCode::BAD_GATEWAY,
        "Invalid apply_patch tool arguments received from upstream.",
    );
    err.accepted = true;
    err
}
impl Dispatchers {
    pub fn transform(
        &mut self,
        mut event: Value,
        state: &PreparedState,
    ) -> Result<Vec<Value>, ExecutionError> {
        if state.patch_names.is_empty()
            || !state.normalization.namespaces.values().any(|r| {
                r.name.is_empty()
                    && state
                        .patch_names
                        .contains(&normalize::qualify(&r.namespace, "apply_patch"))
            })
        {
            return Ok(vec![event]);
        }
        if self.terminal {
            return Ok(vec![]);
        }
        self.sequence = self
            .sequence
            .max(event["sequence_number"].as_i64().unwrap_or(0));
        if let Some(id) = event.pointer("/response/id").and_then(Value::as_str) {
            self.response_id = id.to_owned();
        }
        let ty = event
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        if matches!(
            ty.as_str(),
            "response.completed" | "response.incomplete" | "response.done"
        ) {
            let mut preceding = Vec::new();
            if let Some(output) = event
                .pointer_mut("/response/output")
                .and_then(Value::as_array_mut)
            {
                for (index, output) in output.iter_mut().enumerate() {
                    let mut done = json!({"type":"response.output_item.done","output_index":index,"item":output});
                    if !keys(&done).iter().any(|key| self.aliases.contains_key(key))
                        && !state
                            .normalization
                            .namespaces
                            .get(
                                item(&done)
                                    .get("name")
                                    .and_then(Value::as_str)
                                    .unwrap_or(""),
                            )
                            .is_some_and(|r| {
                                r.name.is_empty()
                                    && state
                                        .patch_names
                                        .contains(&normalize::qualify(&r.namespace, "apply_patch"))
                            })
                    {
                        continue;
                    }
                    if let Some(call) = keys(&done)
                        .iter()
                        .find_map(|key| self.aliases.get(key))
                        .copied()
                    {
                        if let Some(index) = self.calls[call]
                            .events
                            .iter()
                            .find_map(|e| e.get("output_index"))
                        {
                            done["output_index"] = index.clone();
                        }
                    }
                    let completed = keys(&done)
                        .iter()
                        .find_map(|key| self.aliases.get(key))
                        .is_some_and(|index| self.calls[*index].completed);
                    let expanded = self.transform(done, state)?;
                    if let Some(last) = expanded.iter().rev().find_map(|e| e.get("item")) {
                        *output = last.clone();
                    }
                    if !completed {
                        preceding.extend(expanded);
                    }
                }
            }
            for call in &mut self.calls {
                if !call.namespace.is_empty() && !call.completed {
                    return Err(fail());
                }
                if call.namespace.is_empty() {
                    preceding.append(&mut call.events);
                }
            }
            preceding.push(event);
            self.terminal = true;
            return Ok(preceding);
        }
        if !matches!(
            ty.as_str(),
            "response.output_item.added"
                | "response.output_item.done"
                | "response.function_call_arguments.delta"
                | "response.function_call_arguments.done"
        ) {
            return Ok(vec![event]);
        }
        let name = item(&event)
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_owned();
        let namespace = state
            .normalization
            .namespaces
            .get(&name)
            .filter(|r| {
                r.name.is_empty()
                    && state
                        .patch_names
                        .contains(&normalize::qualify(&r.namespace, "apply_patch"))
            })
            .map(|r| r.namespace.clone());
        let aliases = keys(&event);
        let found: Vec<usize> = aliases
            .iter()
            .filter_map(|key| self.aliases.get(key).copied())
            .collect();
        if found.is_empty()
            && event
                .get("item")
                .is_some_and(|i| i["type"] != "function_call")
        {
            return Ok(vec![event]);
        }
        let conflicting = found.iter().any(|index| Some(index) != found.first());
        let index = found.first().copied().unwrap_or_else(|| {
            self.calls.push(Call::default());
            self.calls.len() - 1
        });
        for key in aliases {
            self.aliases.entry(key).or_insert(index);
        }
        let call = &mut self.calls[index];
        call.bad |= conflicting;
        for (path, target) in [
            ("/item/id", &mut call.item_id),
            ("/item/call_id", &mut call.call_id),
        ] {
            let fallback = if path == "/item/id" {
                "item_id"
            } else {
                "call_id"
            };
            for value in [event.pointer(path), event.get(fallback)]
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .filter(|s| !s.is_empty())
            {
                if !target.is_empty() && target.as_str() != value {
                    call.bad = true;
                }
                if target.is_empty() {
                    *target = value.into();
                }
            }
        }
        if let Some(output_index) = event.get("output_index").and_then(Value::as_i64) {
            call.bad |= call.output_index.is_some_and(|old| old != output_index);
            call.output_index.get_or_insert(output_index);
        }
        if let Some(kind) = event
            .pointer("/item/type")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        {
            call.bad |= !call.kind.is_empty() && call.kind != kind;
            if call.kind.is_empty() {
                call.kind = kind.into();
            }
        }
        if call.ordinary && namespace.is_none() {
            return Ok(vec![event]);
        }
        if let Some(namespace) = namespace {
            if !call.namespace.is_empty() && call.namespace != namespace {
                return Err(fail());
            }
            call.namespace = namespace;
            call.ordinary = false;
        }
        if call.completed
            && call.patch
            && ty == "response.function_call_arguments.delta"
            && event
                .get("delta")
                .and_then(Value::as_str)
                .is_some_and(|s| !s.is_empty())
        {
            return Err(fail());
        }
        if ty == "response.function_call_arguments.delta" {
            call.source
                .push_str(event.get("delta").and_then(Value::as_str).unwrap_or(""));
        }
        call.events.push(event);
        if call.namespace.is_empty() {
            if !name.is_empty() {
                call.ordinary = true;
                return Ok(std::mem::take(&mut call.events));
            }
            return Ok(Vec::new());
        }
        if ty != "response.output_item.done"
            && !(call.completed
                && matches!(
                    ty.as_str(),
                    "response.function_call_arguments.done" | "response.output_item.added"
                ))
        {
            return Ok(Vec::new());
        }
        let mut wrappers = Vec::new();
        let invalid_source =
            !call.source.is_empty() && serde_json::from_str::<Value>(&call.source).is_err();
        if let Ok(wrapper) = serde_json::from_str::<Value>(&call.source) {
            wrappers.push(wrapper);
        }
        for event in &call.events {
            let supplied_name = item(event)
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or("");
            if event["type"] != "response.function_call_arguments.done"
                && !supplied_name.is_empty()
                && supplied_name != call.namespace
            {
                continue;
            }
            if let Some(raw) = item(event).get("arguments") {
                if let Some(raw) = raw.as_str().filter(|s| !s.is_empty()) {
                    if let Ok(wrapper) = serde_json::from_str::<Value>(raw) {
                        if wrapper.get("name").is_some() {
                            wrappers.push(wrapper);
                        }
                    }
                }
            }
        }
        let wrapper = wrappers.last();
        let child = wrapper
            .and_then(|v| v.get("name"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(&call.child)
            .to_owned();
        let canonical = normalize::qualify(&call.namespace, &child);
        let patch = state.patch_names.iter().any(|name| name == &canonical);
        if patch {
            if call.bad
                || invalid_source
                || wrappers
                    .iter()
                    .any(|wrapper| wrapper.get("arguments").is_none())
            {
                return Err(fail());
            }
            if child.is_empty()
                || state
                    .normalization
                    .namespaces
                    .get(&call.namespace)
                    .is_some_and(|r| !r.children.is_empty() && !r.children.contains(&child))
            {
                return Err(fail());
            }
            for event in &call.events {
                let item = item(event);
                if item.get("arguments").is_some_and(|v| !v.is_string()) {
                    return Err(fail());
                }
                if item
                    .get("namespace")
                    .and_then(Value::as_str)
                    .is_some_and(|n| !n.is_empty() && n != call.namespace)
                {
                    return Err(fail());
                }
                if item.get("name").and_then(Value::as_str).is_some_and(|n| {
                    !n.is_empty()
                        && n != call.namespace
                        && normalize::qualify(&call.namespace, n) != canonical
                }) {
                    return Err(fail());
                }
            }
        }
        let final_arguments = wrapper.map(arguments).or_else(|| call.arguments.clone());
        if patch {
            let Some(arguments) = final_arguments.as_ref() else {
                return Err(fail());
            };
            let parsed = match arguments.as_str() {
                Some(raw) => serde_json::from_str::<Value>(raw).map_err(|_| fail())?,
                None => arguments.clone(),
            };
            if parsed
                .as_object()
                .is_none_or(|object| object.len() != 1 || parsed["input"].as_str().is_none())
            {
                return Err(fail());
            }
        }
        if (patch
            || wrappers.iter().any(|wrapper| {
                wrapper["name"].as_str().is_some_and(|name| {
                    state
                        .patch_names
                        .contains(&normalize::qualify(&call.namespace, name))
                })
            }))
            && wrappers.iter().any(|wrapper| {
                wrapper.get("name").and_then(Value::as_str).map(str::trim) != Some(child.as_str())
                    || Some(arguments(wrapper)) != final_arguments
            })
        {
            return Err(fail());
        }
        if patch && call.completed && (call.child != child || call.arguments != final_arguments) {
            return Err(fail());
        }
        let mut out = Vec::new();
        for mut event in std::mem::take(&mut call.events) {
            let ty = event
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            if patch && ty == "response.function_call_arguments.delta" {
                continue;
            }
            if ty != "response.function_call_arguments.delta" {
                let item = if event.get("item").is_some() {
                    &mut event["item"]
                } else {
                    &mut event
                };
                let original_name = item.get("name").and_then(Value::as_str).unwrap_or("");
                let original = if original_name.is_empty()
                    || original_name == call.namespace
                    || ty == "response.function_call_arguments.done"
                {
                    item.get("arguments")
                        .and_then(Value::as_str)
                        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                } else {
                    None
                };
                item["name"] = json!(child);
                item["namespace"] = json!(call.namespace);
                if let Some(wrapper) = original.filter(|v| v.get("name").is_some()) {
                    let args = arguments(&wrapper);
                    item["arguments"] = json!(
                        args.as_str()
                            .map(str::to_owned)
                            .unwrap_or_else(|| args.to_string())
                    );
                } else if item.get("arguments").is_none() {
                    if let Some(args) = final_arguments.as_ref() {
                        item["arguments"] = json!(
                            args.as_str()
                                .map(str::to_owned)
                                .unwrap_or_else(|| args.to_string())
                        );
                    }
                }
            }
            out.push(event);
        }
        call.completed = true;
        call.patch = patch;
        call.child = child;
        call.arguments = final_arguments;
        Ok(out)
    }
    pub fn finish(&self) -> Result<(), ExecutionError> {
        if self
            .calls
            .iter()
            .any(|call| !call.namespace.is_empty() && !call.completed)
        {
            Err(fail())
        } else {
            Ok(())
        }
    }
    pub fn failure_event(&mut self) -> Option<Value> {
        if self.failure_emitted || self.terminal {
            return None;
        }
        self.failure_emitted = true;
        self.sequence += 1;
        Some(
            json!({"type":"response.failed","sequence_number":self.sequence,"response":{"id":self.response_id,"object":"response","status":"failed","error":{"type":"server_error","code":"invalid_tool_arguments","message":"Invalid apply_patch tool arguments received from upstream.","param":null}}}),
        )
    }
}
