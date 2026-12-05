//! Request-local Responses custom apply_patch bridge (CLIProxyAPI, MIT).
use super::{ExecutionError, error};
use crate::translate::claude::tool_input::PatchInput;
use http::StatusCode;
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap, HashSet};

fn failure() -> ExecutionError {
    let mut err = error(
        StatusCode::BAD_GATEWAY,
        "Invalid apply_patch tool arguments received from upstream.",
    );
    err.accepted = true;
    err
}
fn qualified(namespace: &str, name: &str) -> String {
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
fn declarations(value: &Value, namespace: &str, winners: &mut BTreeMap<String, Value>) {
    let tools = value.as_array().map(Vec::as_slice).unwrap_or_default();
    for tool in tools.iter().filter(|tool| tool["type"] != "namespace") {
        if !matches!(
            tool["type"].as_str(),
            None | Some("" | "function" | "custom")
        ) {
            continue;
        }
        let name = tool["name"]
            .as_str()
            .or_else(|| tool.pointer("/function/name").and_then(Value::as_str))
            .unwrap_or("")
            .trim();
        if !name.is_empty() {
            winners
                .entry(qualified(namespace, name))
                .or_insert_with(|| tool.clone());
        }
    }
    for tool in tools.iter().filter(|tool| tool["type"] == "namespace") {
        declarations(
            tool.get("tools")
                .or_else(|| tool.get("children"))
                .unwrap_or(&Value::Null),
            tool["name"].as_str().unwrap_or(""),
            winners,
        );
    }
}
pub(crate) fn normalize_request(
    body: &mut Value,
    original: &Value,
) -> Result<Vec<String>, ExecutionError> {
    let ordinary: HashSet<&str> = original["tools"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|t| t["type"] == "function")
        .filter_map(|t| t.pointer("/function/name").and_then(Value::as_str))
        .collect();
    if let Some(tools) = body.get_mut("tools").and_then(Value::as_array_mut) {
        let available: HashSet<String> = tools
            .iter()
            .filter(|t| t["type"] == "function")
            .filter_map(|t| t["name"].as_str().map(str::to_owned))
            .collect();
        tools.retain(|t| {
            !(t["type"] == "custom"
                && t["name"] == "apply_patch"
                && ordinary.contains("apply_patch")
                && available.contains("apply_patch"))
        });
    }
    let mut winners = BTreeMap::new();
    declarations(&body["tools"], "", &mut winners);
    for item in body["input"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|i| i["type"] == "additional_tools")
    {
        declarations(&item["tools"], "", &mut winners);
    }
    let names = winners
        .iter()
        .filter(|(_, tool)| {
            tool["type"] == "custom" && tool["name"].as_str().map(str::trim) == Some("apply_patch")
        })
        .map(|(name, _)| name.clone())
        .collect::<Vec<_>>();
    let mut seen = HashSet::new();
    normalize_declarations(body.get_mut("tools"), "", &winners, &mut seen);
    for item in body
        .get_mut("input")
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten()
    {
        if item["type"] == "additional_tools" {
            normalize_declarations(item.get_mut("tools"), "", &winners, &mut seen);
        }
    }
    let mut history = HashSet::new();
    for item in body
        .get_mut("input")
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten()
    {
        if item["type"] == "custom_tool_call"
            && item["name"].as_str().map(str::trim) == Some("apply_patch")
        {
            let input = item["input"]
                .as_str()
                .ok_or_else(|| {
                    error(
                        StatusCode::BAD_REQUEST,
                        "apply_patch history input must be a string",
                    )
                })?
                .to_owned();
            history.insert(item["call_id"].to_string());
            item["type"] = json!("function_call");
            item["arguments"] = json!(json!({"input":input}).to_string());
            item.as_object_mut().unwrap().remove("input");
        }
    }
    for item in body
        .get_mut("input")
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten()
    {
        if item["type"] == "custom_tool_call_output"
            && history.contains(&item["call_id"].to_string())
        {
            item["type"] = json!("function_call_output");
        }
    }
    if let Some(choice) = body.get_mut("tool_choice") {
        normalize_choice(choice, &names);
    }
    Ok(names)
}
fn normalize_declarations(
    tools: Option<&mut Value>,
    namespace: &str,
    winners: &BTreeMap<String, Value>,
    seen: &mut HashSet<String>,
) {
    let Some(tools) = tools.and_then(Value::as_array_mut) else {
        return;
    };
    tools.retain_mut(|tool|{
        if tool["type"]=="namespace"{let ns=tool["name"].as_str().unwrap_or("").to_owned();let key=if tool.get("tools").is_some(){"tools"}else{"children"};normalize_declarations(tool.get_mut(key),&ns,winners,seen);return true;}
        let name=tool["name"].as_str().or_else(||tool.pointer("/function/name").and_then(Value::as_str)).unwrap_or("");let name=qualified(namespace,name);
        let Some(winner)=winners.get(&name)else{return true;};
        let patch_winner=winner["type"]=="custom" && winner["name"].as_str().map(str::trim)==Some("apply_patch");
        if !patch_winner{return !(tool["type"]=="custom" && tool["name"].as_str().map(str::trim)==Some("apply_patch"));}
        if tool!=winner{return false;}
        if !seen.insert(name){return false;}
        tool["type"]=json!("function");
        let original=tool["description"].as_str().unwrap_or("").replace("This is a FREEFORM tool, so do not wrap the patch in JSON.","");
        let mut description=if original.trim().is_empty(){String::new()}else{format!("{original}\n\n")};
        description.push_str("Call this function with a JSON object whose input field contains the complete patch text.\nUse the Codex apply_patch format, not a conventional git unified diff.\nStart with *** Begin Patch and end with *** End Patch.\nUse *** Add File: path, *** Delete File: path, or *** Update File: path.\nEvery added-file content line starts with +.\nFor updates, use @@; context lines start with one space, removed lines with -, and added lines with +.\nUse *** Move to: path for a rename and *** End of File when required by the patch grammar.\nExample input:\n*** Begin Patch\n*** Update File: src/main.go\n@@\n-old\n+new\n*** End Patch");
        if let Some(grammar)=tool.pointer("/format/definition").and_then(Value::as_str).filter(|s|!s.is_empty()){if grammar.contains("*** Environment ID:"){description.push_str("\n\nUse *** Environment ID: as specified by the patch grammar.");}description.push_str("\n\nOriginal patch grammar:\n");description.push_str(grammar);}
        tool["description"]=json!(description);
        tool["parameters"]=json!({"type":"object","properties":{"input":{"type":"string","description":"The complete apply_patch patch text."}},"required":["input"],"additionalProperties":false});tool.as_object_mut().unwrap().remove("format");true
    });
}
fn normalize_choice(choice: &mut Value, names: &[String]) {
    let name = qualified(
        choice["namespace"].as_str().unwrap_or(""),
        choice["name"].as_str().unwrap_or(""),
    );
    if choice["type"] == "custom" && names.contains(&name) {
        choice["type"] = json!("function");
    }
    for child in choice
        .get_mut("tools")
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten()
    {
        normalize_choice(child, names);
    }
}
#[derive(Default)]
struct Call {
    item_id: String,
    call_id: String,
    index: Option<i64>,
    name: String,
    namespace: String,
    kind: String,
    patch: bool,
    named: bool,
    bad: bool,
    decoder: PatchInput,
    source: String,
    snapshot: Option<String>,
    pending: Vec<Value>,
    added: bool,
    input_done: bool,
    item_done: bool,
    completed: Option<Value>,
}
pub(crate) struct Bridge {
    names: HashSet<String>,
    identities: HashMap<String, (String, String)>,
    records: Vec<Call>,
    items: HashMap<String, usize>,
    calls: HashMap<String, usize>,
    indices: HashMap<i64, usize>,
    sequence: i64,
    last_sequence: i64,
    converted: bool,
    terminal: bool,
    failed: bool,
    response_id: String,
    failure_emitted: bool,
}
impl Bridge {
    pub(crate) fn new(names: &[String]) -> Self {
        Self {
            names: names.iter().cloned().collect(),
            identities: HashMap::new(),
            records: vec![],
            items: HashMap::new(),
            calls: HashMap::new(),
            indices: HashMap::new(),
            sequence: 0,
            last_sequence: 0,
            converted: false,
            terminal: false,
            failed: false,
            response_id: String::new(),
            failure_emitted: false,
        }
    }
    pub(crate) fn for_request(names: &[String], request: &[u8]) -> Self {
        let mut bridge = Self::new(names);
        if names.is_empty() {
            return bridge;
        }
        if let Ok(body) = serde_json::from_slice::<Value>(request) {
            fn collect(
                tools: &Value,
                namespace: &str,
                identities: &mut HashMap<String, (String, String)>,
            ) {
                for tool in tools.as_array().into_iter().flatten() {
                    if tool["type"] == "namespace" {
                        collect(
                            tool.get("tools")
                                .or_else(|| tool.get("children"))
                                .unwrap_or(&Value::Null),
                            tool["name"].as_str().unwrap_or("").trim(),
                            identities,
                        );
                    } else if tool["type"] == "custom"
                        && tool["name"].as_str().map(str::trim) == Some("apply_patch")
                    {
                        identities
                            .entry(qualified(namespace, "apply_patch"))
                            .or_insert_with(|| ("apply_patch".into(), namespace.into()));
                    }
                }
            }
            collect(&body["tools"], "", &mut bridge.identities);
            for item in body["input"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|i| i["type"] == "additional_tools")
            {
                collect(&item["tools"], "", &mut bridge.identities);
            }
        }
        bridge
    }
    fn resolve(&mut self, event: &Value, item: &Value) -> Result<usize, ExecutionError> {
        let ids = [
            event["item_id"].as_str().unwrap_or(""),
            item["id"].as_str().unwrap_or(""),
        ];
        let calls = [
            event["call_id"].as_str().unwrap_or(""),
            item["call_id"].as_str().unwrap_or(""),
        ];
        let index = event["output_index"].as_i64();
        let mut matched = HashSet::new();
        for id in ids {
            if let Some(i) = self.items.get(id) {
                matched.insert(*i);
            }
        }
        for id in calls {
            if let Some(i) = self.calls.get(id) {
                matched.insert(*i);
            }
        }
        if let Some(i) = index.and_then(|i| self.indices.get(&i)) {
            matched.insert(*i);
        }
        let i = matched.iter().min().copied().unwrap_or_else(|| {
            self.records.push(Call::default());
            self.records.len() - 1
        });
        let name = item["name"].as_str().unwrap_or("");
        let namespace = item["namespace"].as_str().unwrap_or("");
        let name_key = qualified(namespace, name);
        let patch = self.names.contains(&name_key) && item["type"] != "custom_tool_call";
        let record = &self.records[i];
        let bad = matched.len() > 1
            || ids
                .iter()
                .any(|id| !id.is_empty() && !record.item_id.is_empty() && *id != record.item_id)
            || calls
                .iter()
                .any(|id| !id.is_empty() && !record.call_id.is_empty() && *id != record.call_id)
            || (!ids[0].is_empty() && !ids[1].is_empty() && ids[0] != ids[1])
            || (!calls[0].is_empty() && !calls[1].is_empty() && calls[0] != calls[1])
            || index.zip(record.index).is_some_and(|(a, b)| a != b);
        if bad {
            for m in &matched {
                self.records[*m].bad = true;
            }
            self.records[i].bad = true;
        }
        for id in ids.into_iter().filter(|s| !s.is_empty()) {
            self.items.entry(id.into()).or_insert(i);
            if !bad {
                self.records[i].item_id = id.into();
            }
        }
        for id in calls.into_iter().filter(|s| !s.is_empty()) {
            self.calls.entry(id.into()).or_insert(i);
            if !bad {
                self.records[i].call_id = id.into();
            }
        }
        if let Some(index) = index {
            self.indices.entry(index).or_insert(i);
            if !bad {
                self.records[i].index = Some(index);
            }
        }
        let record = &mut self.records[i];
        let kind = item["type"].as_str().unwrap_or("");
        if !kind.is_empty() {
            if !record.kind.is_empty() && record.kind != kind {
                record.bad = true;
            }
            if record.kind.is_empty() {
                record.kind = kind.into();
            }
        }
        if !name.is_empty() {
            if record.named && qualified(&record.namespace, &record.name) != name_key {
                record.bad = true;
            }
            record.named = true;
            if let Some((local, namespace)) = self.identities.get(&name_key) {
                record.name.clone_from(local);
                record.namespace.clone_from(namespace);
            } else {
                record.name = name.into();
                record.namespace = namespace.into();
            }
        }
        record.patch |= patch;
        if record.bad && (record.patch || matched.iter().any(|m| self.records[*m].patch)) {
            return Err(failure());
        }
        Ok(i)
    }
    fn next(&mut self) -> i64 {
        self.sequence += 1;
        self.sequence
    }
    fn item_event(&mut self, kind: &str, item: Value, index: i64) -> Value {
        json!({"type":kind,"output_index":index,"sequence_number":self.next(),"item":item})
    }
    fn restore(record: &Call, mut item: Value, input: &str) -> Value {
        if !item.is_object() {
            item = json!({});
        }
        item["type"] = json!("custom_tool_call");
        item.as_object_mut().unwrap().remove("arguments");
        item["input"] = json!(input);
        item["id"] = json!(record.item_id);
        item["call_id"] = json!(record.call_id);
        item["name"] = json!(record.name);
        if !record.namespace.is_empty() {
            item["namespace"] = json!(record.namespace);
        } else {
            item.as_object_mut().unwrap().remove("namespace");
        }
        item
    }
    fn snapshot(
        record: &mut Call,
        value: Option<&Value>,
        final_value: bool,
    ) -> Result<(), ExecutionError> {
        let Some(value) = value else { return Ok(()) };
        let value = value.as_str().ok_or_else(failure)?;
        if value.is_empty() && !final_value {
            return Ok(());
        }
        let mut decoder = PatchInput::default();
        let (_, input) = decoder.finish(value).map_err(|_| failure())?;
        if let Some(previous) = &record.snapshot {
            let mut decoder = PatchInput::default();
            let (_, previous) = decoder.finish(previous).map_err(|_| failure())?;
            if previous != input {
                return Err(failure());
            }
        }
        if !input.starts_with(record.decoder.input()) {
            return Err(failure());
        }
        record.snapshot = Some(value.into());
        Ok(())
    }
    fn patch_event(&mut self, i: usize, event: Value) -> Result<Vec<Value>, ExecutionError> {
        let kind = event["type"].as_str().unwrap_or("");
        let mut out = vec![];
        let record = &mut self.records[i];
        if record.item_id.is_empty() || record.call_id.is_empty() || record.index.is_none() {
            return Err(failure());
        }
        if let Some(item) = event.get("item") {
            if item["type"] != "function_call" {
                return Err(failure());
            }
            Self::snapshot(
                record,
                item.get("arguments"),
                kind == "response.output_item.done",
            )?;
        }
        let index = record.index.unwrap();
        if !record.added {
            let item = Self::restore(record, event.get("item").cloned().unwrap_or(json!({})), "");
            record.added = true;
            out.push(self.item_event("response.output_item.added", item, index));
        }
        if kind == "response.function_call_arguments.delta" {
            let fragment = event["delta"].as_str().unwrap_or("");
            let record = &mut self.records[i];
            if record.input_done {
                if !fragment.is_empty() {
                    return Err(failure());
                }
                return Ok(out);
            }
            record.source.push_str(fragment);
            let delta = record.decoder.push(fragment).map_err(|_| failure())?;
            if let Some(snapshot) = &record.snapshot {
                let mut decoder = PatchInput::default();
                let (_, input) = decoder.finish(snapshot).map_err(|_| failure())?;
                if !input.starts_with(record.decoder.input()) {
                    return Err(failure());
                }
            }
            if !delta.is_empty() {
                let id = record.item_id.clone();
                let call_id = record.call_id.clone();
                out.push(json!({"type":"response.custom_tool_call_input.delta","item_id":id,"call_id":call_id,"output_index":index,"delta":delta,"sequence_number":self.next()}));
            }
        } else if matches!(
            kind,
            "response.function_call_arguments.done" | "response.output_item.done"
        ) {
            let record = &mut self.records[i];
            let arguments = event.get("item").unwrap_or(&event).get("arguments");
            Self::snapshot(record, arguments, true)?;
            let final_args = record.snapshot.as_deref().unwrap_or(&record.source);
            let (tail, input) = record.decoder.finish(final_args).map_err(|_| failure())?;
            if !record.input_done {
                let id = record.item_id.clone();
                let call_id = record.call_id.clone();
                let tail_needed = !tail.is_empty() && !record.source.is_empty();
                record.input_done = true;
                if tail_needed {
                    out.push(json!({"type":"response.custom_tool_call_input.delta","item_id":id,"call_id":call_id,"output_index":index,"delta":tail,"sequence_number":self.next()}));
                }
                out.push(json!({"type":"response.custom_tool_call_input.done","item_id":id,"call_id":call_id,"output_index":index,"input":input,"sequence_number":self.next()}));
            }
            let record = &mut self.records[i];
            if kind == "response.output_item.done" && !record.item_done {
                let item = Self::restore(record, event["item"].clone(), &input);
                record.completed = Some(item.clone());
                record.item_done = true;
                out.push(self.item_event(kind, item, index));
            }
        }
        self.converted = true;
        Ok(out)
    }
    fn item(&mut self, event: Value) -> Result<Vec<Value>, ExecutionError> {
        let identity=event.get("item").cloned().unwrap_or_else(||if event.get("name").is_some(){json!({"type":"function_call","name":event["name"],"namespace":event["namespace"],"call_id":event["call_id"]})}else{Value::Null});
        let i = self.resolve(&event, &identity)?;
        let record = &mut self.records[i];
        if (!record.named && (record.kind.is_empty() || record.kind == "function_call"))
            || (record.patch
                && (record.item_id.is_empty()
                    || record.call_id.is_empty()
                    || record.index.is_none()))
        {
            if record.patch {
                Self::snapshot(
                    record,
                    event.get("item").unwrap_or(&event).get("arguments"),
                    matches!(
                        event["type"].as_str(),
                        Some("response.output_item.done" | "response.function_call_arguments.done")
                    ),
                )?;
            }
            record.pending.push(event);
            return Ok(vec![]);
        }
        let pending = std::mem::take(&mut record.pending);
        if record.patch {
            let mut out = vec![];
            for event in pending.into_iter().chain([event]) {
                out.extend(self.patch_event(i, event)?);
            }
            Ok(out)
        } else {
            let mut out = pending;
            out.push(event);
            Ok(out)
        }
    }
    fn envelope(&mut self, mut event: Value) -> Result<Vec<Value>, ExecutionError> {
        let path = if event.get("response").is_some() {
            "/response/output"
        } else {
            "/output"
        };
        let output = event
            .pointer(path)
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let mut converted = Vec::with_capacity(output.len());
        let mut preceding = vec![];
        let mut seen = HashSet::new();
        for (position, item) in output.into_iter().enumerate() {
            let known = item["id"]
                .as_str()
                .and_then(|id| self.items.get(id))
                .or_else(|| item["call_id"].as_str().and_then(|id| self.calls.get(id)))
                .copied();
            let mut index = known
                .and_then(|i| self.records[i].index)
                .unwrap_or(position as i64);
            if known.is_none()
                && (item["id"].as_str().is_some_and(|s| !s.is_empty())
                    || item["call_id"].as_str().is_some_and(|s| !s.is_empty()))
                && self.indices.get(&index).is_some()
            {
                index = self
                    .records
                    .iter()
                    .filter_map(|r| r.index)
                    .max()
                    .map_or(index, |n| n + 1);
            }
            let done = json!({"type":"response.output_item.done","output_index":index,"item":item});
            let i = self.resolve(&done, &item)?;
            seen.insert(i);
            if self.records[i].patch {
                let pending = std::mem::take(&mut self.records[i].pending);
                for event in pending.into_iter().chain([done]) {
                    preceding.extend(self.patch_event(i, event)?);
                }
                converted.push(Self::restore(
                    &self.records[i],
                    item,
                    self.records[i].decoder.input(),
                ));
            } else {
                converted.push(item);
            }
        }
        for i in 0..self.records.len() {
            if seen.contains(&i) {
                continue;
            }
            let record = &mut self.records[i];
            if !record.patch && !self.converted {
                continue;
            }
            if record.input_done && !record.item_done {
                let item = Self::restore(
                    record,
                    json!({"status":"completed"}),
                    record.decoder.input(),
                );
                record.completed = Some(item.clone());
                record.item_done = true;
                let index = record.index.unwrap_or(0);
                preceding.push(self.item_event("response.output_item.done", item, index));
            }
            let record = &self.records[i];
            if let Some(item) = &record.completed {
                converted.insert(
                    record
                        .index
                        .unwrap_or(converted.len() as i64)
                        .max(0)
                        .min(converted.len() as i64) as usize,
                    item.clone(),
                );
            }
        }
        if let Some(output) = event.pointer_mut(path) {
            *output = json!(converted);
        }
        self.finish()?;
        for record in &mut self.records {
            preceding.append(&mut record.pending);
        }
        if self.converted {
            event["sequence_number"] = json!(self.next());
        }
        preceding.push(event);
        self.terminal = true;
        Ok(preceding)
    }
    pub(crate) fn transform(&mut self, event: Value) -> Result<Vec<Value>, ExecutionError> {
        if self.failed || self.terminal {
            return Ok(vec![]);
        }
        if self.names.is_empty() {
            return Ok(vec![event]);
        }
        if let Some(id) = event
            .pointer("/response/id")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
        {
            self.response_id = id.to_owned();
        }
        self.sequence = self
            .sequence
            .max(event["sequence_number"].as_i64().unwrap_or(0));
        let kind = event["type"].as_str().unwrap_or("").to_owned();
        let native = kind.starts_with("response.custom_tool_call_input.")
            || event.pointer("/item/type").and_then(Value::as_str) == Some("custom_tool_call");
        let result = match kind.as_str() {
            "response.output_item.added"
            | "response.output_item.done"
            | "response.function_call_arguments.delta"
            | "response.function_call_arguments.done" => self.item(event),
            "response.completed" | "response.incomplete" | "response.done" => self.envelope(event),
            "response.failed" => {
                self.terminal = true;
                Ok(vec![event])
            }
            _ => Ok(vec![event]),
        };
        let mut output = match result {
            Ok(out) => out,
            Err(err) => {
                self.failed = true;
                return Err(err);
            }
        };
        for event in &mut output {
            let mut sequence = event["sequence_number"].as_i64().unwrap_or(0);
            if self.converted && !native && sequence <= self.last_sequence {
                sequence = self.next();
                event["sequence_number"] = json!(sequence);
            }
            self.last_sequence = self.last_sequence.max(sequence);
        }
        Ok(output)
    }
    pub(crate) fn finish(&mut self) -> Result<(), ExecutionError> {
        if self.failed || self.records.iter().any(|r| r.patch && !r.input_done) {
            return Err(failure());
        }
        Ok(())
    }
    pub(crate) fn failure_event(&mut self) -> Option<Value> {
        if self.failure_emitted || self.terminal {
            return None;
        }
        self.failure_emitted = true;
        self.failed = true;
        let sequence = self.next();
        Some(
            json!({"type":"response.failed","sequence_number":sequence,"response":{"id":self.response_id,"object":"response","status":"failed","error":{"type":"server_error","code":"invalid_tool_arguments","message":"Invalid apply_patch tool arguments received from upstream.","param":null}}}),
        )
    }
    pub(crate) fn finish_stream(&mut self) -> Result<(), ExecutionError> {
        self.finish()?;
        if !self.terminal && !self.names.is_empty() {
            return Err(failure());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn late_identity_unicode_snapshot_and_conflict() {
        let mut bridge = Bridge::new(&["apply_patch".into()]);
        assert!(bridge.transform(json!({"type":"response.function_call_arguments.delta","item_id":"i","output_index":0,"delta":"{\"input\":\"a\\uD83D"})).unwrap().is_empty());
        let events=bridge.transform(json!({"type":"response.output_item.added","output_index":0,"item":{"type":"function_call","id":"i","call_id":"c","name":"apply_patch","arguments":""}})).unwrap();
        assert!(
            events
                .iter()
                .any(|e| e["type"] == "response.custom_tool_call_input.delta" && e["delta"] == "a")
        );
        bridge.transform(json!({"type":"response.function_call_arguments.delta","item_id":"i","output_index":0,"delta":"\\uDE00\"}"})).unwrap();
        let events=bridge.transform(json!({"type":"response.output_item.done","output_index":0,"item":{"type":"function_call","id":"i","call_id":"c","name":"apply_patch","arguments":"{\"input\":\"a😀\"}"}})).unwrap();
        assert!(
            events
                .iter()
                .any(|e| e.pointer("/item/input") == Some(&json!("a😀")))
        );
        bridge.finish().unwrap();
        assert!(bridge.transform(json!({"type":"response.function_call_arguments.delta","item_id":"different","call_id":"c","output_index":0,"delta":"bad"})).is_err());
    }
    #[test]
    fn premature_close_and_invalid_wrapper_fail_closed() {
        let mut bridge = Bridge::new(&["apply_patch".into()]);
        bridge.transform(json!({"type":"response.output_item.added","output_index":0,"item":{"type":"function_call","id":"i","call_id":"c","name":"apply_patch","arguments":""}})).unwrap();
        assert!(bridge.finish().is_err());
        let mut bridge = Bridge::new(&["apply_patch".into()]);
        assert!(bridge.transform(json!({"type":"response.completed","response":{"output":[{"type":"function_call","id":"i","call_id":"c","name":"apply_patch","arguments":"{\"input\":\"x\",\"extra\":true}"}]}})).is_err());
        let request = br#"{"tools":[{"type":"namespace","name":"namespace","tools":[{"type":"custom","name":"apply_patch"}]}]}"#;
        let mut bridge = Bridge::for_request(&["namespace__apply_patch".into()], request);
        let output = bridge.transform(json!({"type":"response.completed","response":{"output":[{"type":"function_call","id":"i","call_id":"c","name":"namespace__apply_patch","arguments":"{\"input\":\"patch\"}"}]}})).unwrap();
        let item = &output.last().unwrap()["response"]["output"][0];
        assert_eq!(item["name"], "apply_patch");
        assert_eq!(item["namespace"], "namespace");
        assert_eq!(item["input"], "patch");
    }
    #[test]
    fn source_namespace_identity_and_events() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/compat/meta/namespace_patch.json"
        ))
        .unwrap();
        let mut bridge = Bridge::for_request(
            &["namespace__apply_patch".into()],
            fixture["request"].to_string().as_bytes(),
        );
        assert_eq!(
            json!(bridge.transform(fixture["input"].clone()).unwrap()),
            fixture["output"]
        );
    }
}
