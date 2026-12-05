// Port of CLIProxyAPI internal/translator/common/vertex_partial_args.go (MIT).
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};

const LIMIT: usize = 4 * 1024 * 1024;
#[derive(Clone, Debug, Eq, PartialEq, Hash)]
enum Segment {
    Key(String),
    Index(usize),
}
#[derive(Default, PartialEq)]
enum Kind {
    #[default]
    Unset,
    Object,
    Array,
    String,
    Scalar,
}
#[derive(Default)]
struct Node {
    kind: Kind,
    keys: Vec<String>,
    children: HashMap<String, usize>,
    elements: BTreeMap<usize, usize>,
    next: usize,
    prefix: bool,
    opened: bool,
    closed: bool,
    value: String,
    emitted: usize,
    string_open: bool,
    held: bool,
}
impl Node {
    fn container(kind: Kind) -> Self {
        Self {
            kind,
            ..Self::default()
        }
    }
}
#[derive(Default)]
pub struct VertexPartialArgs {
    nodes: Vec<Node>,
    root: Option<usize>,
    last_string: Option<usize>,
    output: String,
    buffered: usize,
    error: Option<String>,
    fallback_raw: Option<String>,
    cleaner: Option<ArgumentCleaner>,
    hold_cache: HashMap<Vec<Segment>, bool>,
}
fn field<'a>(value: &'a Value, camel: &str, snake: &str) -> Option<&'a Value> {
    value.get(camel).or_else(|| value.get(snake))
}
pub fn will_continue(value: &Value) -> bool {
    value["willContinue"] == true || value["will_continue"] == true
}
pub fn is_streaming(call: &Value) -> bool {
    if !call.is_object() {
        return false;
    }
    if let Some(partials) = field(call, "partialArgs", "partial_args") {
        return !(partials.as_array().is_some_and(Vec::is_empty)
            && call.get("args").is_some()
            && !will_continue(call));
    }
    (call.get("willContinue").is_some() || call.get("will_continue").is_some())
        && !(call.get("args").is_some() && !will_continue(call))
}
impl VertexPartialArgs {
    pub fn set_cleaner(&mut self, cleaner: Option<ArgumentCleaner>) {
        self.cleaner = cleaner;
    }
    pub fn full_arguments(&self) -> &str {
        if self.output.is_empty() {
            "{}"
        } else {
            &self.output
        }
    }
    pub fn push_raw(&mut self, raw: &str) -> Result<(String, bool), String> {
        let call: Value = serde_json::from_str(raw).map_err(|e| e.to_string())?;
        let args = gjson::get(raw, "args");
        self.fallback_raw = if args.exists() && call["args"].is_object() {
            Some(args.json().into())
        } else {
            None
        };
        let result = self.push(&call);
        self.fallback_raw = None;
        result
    }
    pub fn can_continue(&self, call: &Value) -> bool {
        if self.error.is_some() {
            return false;
        }
        let Some(partials) = field(call, "partialArgs", "partial_args") else {
            return true;
        };
        let Some(partials) = partials.as_array() else {
            return false;
        };
        partials.iter().all(|item| {
            if !item.is_object() {
                return false;
            }
            let Some(raw) = field(item, "jsonPath", "json_path") else {
                return true;
            };
            let Some(path) = parse_path(raw.as_str().unwrap_or_default()) else {
                return true;
            };
            if path.is_empty() {
                return true;
            }
            let Some(node) = self.find(&path) else {
                return true;
            };
            let node = &self.nodes[node];
            if node.kind == Kind::Unset {
                return true;
            }
            let (string, number, boolean, null) = values(item);
            if string.is_none()
                && number.is_none()
                && boolean.is_none()
                && !null
                && !will_continue(item)
            {
                return true;
            }
            (string.is_some() || will_continue(item))
                && node.kind == Kind::String
                && !node.closed
                && node.string_open
        })
    }
    pub fn push(&mut self, call: &Value) -> Result<(String, bool), String> {
        if let Some(error) = &self.error {
            return Err(error.clone());
        }
        let result = self.push_inner(call);
        if let Err(error) = &result {
            self.error = Some(error.clone());
        }
        result
    }
    fn push_inner(&mut self, call: &Value) -> Result<(String, bool), String> {
        let start = self.output.len();
        let final_chunk = !will_continue(call);
        if let Some(partials) = field(call, "partialArgs", "partial_args") {
            let partials = partials
                .as_array()
                .ok_or("vertex partialArgs must be an array")?;
            for item in partials {
                self.insert(item)?;
            }
        }
        if let Some(root) = self.root {
            if final_chunk && self.cleaner.is_some() && self.nodes.iter().any(|node| node.held) {
                let raw = self.serialize(root);
                if let Ok(mut cleaned) = serde_json::from_str::<Value>(&raw) {
                    self.cleaner.as_ref().unwrap().clean(&mut cleaned);
                    self.prune(root, &cleaned);
                } else {
                    for node in &mut self.nodes {
                        node.held = false;
                    }
                }
            }
            self.emit(root, final_chunk)?;
        } else if final_chunk && self.output.is_empty() {
            let mut args = call
                .get("args")
                .filter(|args| args.is_object())
                .cloned()
                .unwrap_or_else(|| json!({}));
            let before = args.clone();
            if let Some(cleaner) = &self.cleaner {
                cleaner.clean(&mut args);
            }
            let raw = if args == before {
                self.fallback_raw.take().unwrap_or_else(|| args.to_string())
            } else {
                args.to_string()
            };
            self.write(&raw)?;
        }
        Ok((self.output[start..].to_owned(), final_chunk))
    }
    fn reserve(&mut self, count: usize) -> Result<(), String> {
        self.buffered = self
            .buffered
            .checked_add(count)
            .filter(|total| *total <= LIMIT)
            .ok_or("vertex partialArgs output size limit exceeded")?;
        Ok(())
    }
    fn write(&mut self, text: &str) -> Result<(), String> {
        if self.output.len() + text.len() > LIMIT {
            return Err("vertex partialArgs output size limit exceeded".into());
        }
        self.output.push_str(text);
        Ok(())
    }
    fn find(&self, path: &[Segment]) -> Option<usize> {
        let mut node = self.root?;
        for segment in path {
            node = match segment {
                Segment::Key(key) if self.nodes[node].kind == Kind::Object => {
                    *self.nodes[node].children.get(key)?
                }
                Segment::Index(index) if self.nodes[node].kind == Kind::Array => {
                    *self.nodes[node].elements.get(index)?
                }
                _ => return None,
            };
        }
        Some(node)
    }
    fn hold_key(&mut self, parent: &[Segment], key: &str) -> bool {
        let Some(cleaner) = &self.cleaner else {
            return false;
        };
        let probe_key = if matches!(key, "reason" | "_") {
            key
        } else {
            "__cpa_probe__"
        };
        let mut cache_path = parent.to_vec();
        cache_path.push(Segment::Key(probe_key.into()));
        if let Some(held) = self.hold_cache.get(&cache_path) {
            return *held;
        }
        let mut probe = json!({probe_key:1});
        for segment in parent.iter().rev() {
            probe = match segment {
                Segment::Key(key) => json!({key:probe}),
                Segment::Index(_) => json!([probe]),
            };
        }
        cleaner.clean(&mut probe);
        let mut current = &probe;
        for segment in parent {
            current = match segment {
                Segment::Key(key) => &current[key],
                Segment::Index(_) => &current[0],
            };
        }
        let held = current.get(probe_key).is_none();
        self.hold_cache.insert(cache_path, held);
        held
    }
    fn child(
        &mut self,
        parent: usize,
        segment: &Segment,
        kind: Kind,
        path: &[Segment],
    ) -> Result<usize, String> {
        if self.nodes[parent].closed {
            return Err("cannot modify closed container in vertex partialArgs".into());
        }
        let existing = match segment {
            Segment::Key(key) => {
                if self.nodes[parent].kind != Kind::Object {
                    return Err("expected object container in vertex partialArgs".into());
                }
                self.nodes[parent].children.get(key).copied()
            }
            Segment::Index(index) => {
                if self.nodes[parent].kind != Kind::Array {
                    return Err("expected array container in vertex partialArgs".into());
                }
                let child = self.nodes[parent].elements.get(index).copied();
                if *index < self.nodes[parent].next && child.is_none() {
                    return Err("array index already emitted in vertex partialArgs".into());
                }
                child
            }
        };
        if let Some(child) = existing {
            return Ok(child);
        }
        let held = match segment {
            Segment::Key(key) => {
                self.reserve(key.len() + 4)?;
                self.hold_key(path, key)
            }
            Segment::Index(_) => {
                self.reserve(4)?;
                false
            }
        };
        let index = self.nodes.len();
        self.nodes.push(Node {
            kind,
            held,
            ..Default::default()
        });
        match segment {
            Segment::Key(key) => {
                let insert_at = if held {
                    None
                } else {
                    self.nodes[parent]
                        .keys
                        .iter()
                        .enumerate()
                        .skip(self.nodes[parent].next)
                        .find(|(_, key)| self.nodes[self.nodes[parent].children[*key]].held)
                        .map(|(i, _)| i)
                };
                self.nodes[parent].children.insert(key.clone(), index);
                if let Some(position) = insert_at {
                    self.nodes[parent].keys.insert(position, key.clone());
                } else {
                    self.nodes[parent].keys.push(key.clone());
                }
            }
            Segment::Index(offset) => {
                self.nodes[parent].elements.insert(*offset, index);
            }
        }
        Ok(index)
    }
    fn insert(&mut self, item: &Value) -> Result<(), String> {
        if !item.is_object() {
            return Err("vertex partialArgs element must be an object".into());
        }
        let path = match field(item, "jsonPath", "json_path") {
            Some(raw) => parse_path(raw.as_str().unwrap_or_default())
                .ok_or("invalid vertex partialArgs jsonPath")?,
            None => Vec::new(),
        };
        let (string, number, boolean, null) = values(item);
        let continues = will_continue(item);
        if string.is_none() && number.is_none() && boolean.is_none() && !null && !continues {
            let node = if path.is_empty() {
                self.last_string
            } else {
                self.find(&path)
            };
            if let Some(node) = node {
                if self.nodes[node].kind == Kind::String {
                    self.nodes[node].string_open = false;
                }
            }
            return Ok(());
        }
        if path.is_empty() {
            return Err("vertex partialArgs value requires non-empty jsonPath".into());
        }
        let root_kind = if matches!(path[0], Segment::Index(_)) {
            Kind::Array
        } else {
            Kind::Object
        };
        let mut current = if let Some(root) = self.root {
            if self.nodes[root].kind != root_kind {
                return Err("conflicting root container type in vertex partialArgs".into());
            }
            root
        } else {
            let index = self.nodes.len();
            self.nodes.push(Node::container(root_kind));
            self.root = Some(index);
            index
        };
        for (offset, segment) in path[..path.len() - 1].iter().enumerate() {
            let kind = if matches!(path[offset + 1], Segment::Index(_)) {
                Kind::Array
            } else {
                Kind::Object
            };
            let child = self.child(current, segment, kind, &path[..offset])?;
            let expected = if matches!(path[offset + 1], Segment::Index(_)) {
                Kind::Array
            } else {
                Kind::Object
            };
            if self.nodes[child].kind != expected {
                return Err("conflicting node type in vertex partialArgs".into());
            }
            current = child;
        }
        let leaf = self.child(
            current,
            path.last().unwrap(),
            Kind::Unset,
            &path[..path.len() - 1],
        )?;
        if string.is_some() || continues {
            if self.nodes[leaf].kind == Kind::Unset {
                self.nodes[leaf].kind = Kind::String;
                self.nodes[leaf].string_open = true;
            }
            if self.nodes[leaf].kind != Kind::String
                || self.nodes[leaf].closed
                || !self.nodes[leaf].string_open
            {
                return Err("cannot append to completed value in vertex partialArgs".into());
            }
            let text = string.and_then(Value::as_str).unwrap_or_default();
            self.reserve(text.len())?;
            let escaped = serde_json::to_string(text).unwrap();
            self.nodes[leaf]
                .value
                .push_str(&escaped[1..escaped.len() - 1]);
            self.nodes[leaf].string_open = continues;
            self.last_string = Some(leaf);
        } else {
            if self.nodes[leaf].kind != Kind::Unset {
                return Err("cannot overwrite existing value in vertex partialArgs".into());
            }
            let raw = if let Some(number) = number {
                match number {
                    Value::Number(number) => number.to_string(),
                    Value::String(raw)
                        if serde_json::from_str::<Value>(raw.trim())
                            .is_ok_and(|v| v.is_number()) =>
                    {
                        raw.trim().into()
                    }
                    _ => "0".into(),
                }
            } else if let Some(boolean) = boolean {
                (boolean == &Value::Bool(true)).to_string()
            } else {
                "null".into()
            };
            if number.is_some() {
                self.reserve(raw.len())?;
            }
            self.nodes[leaf].kind = Kind::Scalar;
            self.nodes[leaf].value = raw;
        }
        Ok(())
    }
    fn serialize(&self, index: usize) -> String {
        let node = &self.nodes[index];
        match node.kind {
            Kind::Object => format!(
                "{{{}}}",
                node.keys
                    .iter()
                    .map(|key| format!(
                        "{}:{}",
                        serde_json::to_string(key).unwrap(),
                        self.serialize(node.children[key])
                    ))
                    .collect::<Vec<_>>()
                    .join(",")
            ),
            Kind::Array => format!(
                "[{}]",
                (0..=node
                    .elements
                    .last_key_value()
                    .map(|(index, _)| *index)
                    .unwrap_or(0))
                    .map(|i| node
                        .elements
                        .get(&i)
                        .map(|child| self.serialize(*child))
                        .unwrap_or_else(|| "null".into()))
                    .collect::<Vec<_>>()
                    .join(",")
            ),
            Kind::String => format!("\"{}\"", node.value),
            Kind::Scalar if !node.value.is_empty() => node.value.clone(),
            _ => "null".into(),
        }
    }
    fn prune(&mut self, index: usize, cleaned: &Value) {
        if self.nodes[index].kind == Kind::Object {
            let keys = self.nodes[index].keys.clone();
            let mut kept = Vec::with_capacity(keys.len());
            for (offset, key) in keys.into_iter().enumerate() {
                let child = self.nodes[index].children[&key];
                if offset < self.nodes[index].next {
                    kept.push(key);
                    continue;
                }
                if self.nodes[child].held && cleaned.get(&key).is_none() {
                    self.nodes[index].children.remove(&key);
                    continue;
                }
                self.nodes[child].held = false;
                self.prune(child, &cleaned[&key]);
                kept.push(key);
            }
            self.nodes[index].keys = kept;
        } else if self.nodes[index].kind == Kind::Array {
            let children: Vec<_> = self.nodes[index]
                .elements
                .iter()
                .map(|(i, c)| (*i, *c))
                .collect();
            for (offset, child) in children {
                self.nodes[child].held = false;
                self.prune(child, &cleaned[offset]);
            }
        }
    }
    fn emit(&mut self, index: usize, final_chunk: bool) -> Result<bool, String> {
        if self.nodes[index].held {
            return Ok(false);
        }
        match self.nodes[index].kind {
            Kind::String => {
                if !self.nodes[index].opened {
                    self.write("\"")?;
                    self.nodes[index].opened = true;
                }
                let emitted = self.nodes[index].emitted;
                if emitted < self.nodes[index].value.len() {
                    let fragment = self.nodes[index].value[emitted..].to_owned();
                    self.write(&fragment)?;
                    self.nodes[index].emitted += fragment.len();
                }
                if self.nodes[index].string_open && !final_chunk {
                    return Ok(false);
                }
                if !self.nodes[index].closed {
                    self.write("\"")?;
                    self.nodes[index].closed = true;
                    self.nodes[index].string_open = false;
                }
                Ok(true)
            }
            Kind::Scalar => {
                if !self.nodes[index].closed {
                    let raw = self.nodes[index].value.clone();
                    self.write(&raw)?;
                    self.nodes[index].closed = true;
                }
                Ok(true)
            }
            Kind::Object | Kind::Array => {
                if self.nodes[index].closed {
                    return Ok(true);
                }
                let object = self.nodes[index].kind == Kind::Object;
                if !self.nodes[index].opened {
                    if object
                        && !final_chunk
                        && self.nodes[index]
                            .keys
                            .first()
                            .is_some_and(|key| self.nodes[self.nodes[index].children[key]].held)
                    {
                        return Ok(false);
                    }
                    self.write(if object { "{" } else { "[" })?;
                    self.nodes[index].opened = true;
                }
                loop {
                    let offset = self.nodes[index].next;
                    let child = if object {
                        let Some(key) = self.nodes[index].keys.get(offset) else {
                            break;
                        };
                        Some(self.nodes[index].children[key])
                    } else {
                        if self.nodes[index]
                            .elements
                            .last_key_value()
                            .is_none_or(|(last, _)| offset > *last)
                        {
                            break;
                        }
                        self.nodes[index].elements.get(&offset).copied()
                    };
                    if child.is_some_and(|child| self.nodes[child].held)
                        || (child.is_none() && !final_chunk)
                    {
                        return Ok(false);
                    }
                    if !self.nodes[index].prefix {
                        if offset > 0 {
                            self.write(",")?;
                        }
                        if object {
                            let key =
                                serde_json::to_string(&self.nodes[index].keys[offset]).unwrap();
                            self.write(&key)?;
                            self.write(":")?;
                        }
                        self.nodes[index].prefix = true;
                    }
                    if let Some(child) = child {
                        if !self.emit(child, final_chunk)? {
                            return Ok(false);
                        }
                    } else {
                        self.write("null")?;
                    }
                    self.nodes[index].next += 1;
                    self.nodes[index].prefix = false;
                }
                if !final_chunk {
                    return Ok(false);
                }
                self.write(if object { "}" } else { "]" })?;
                self.nodes[index].closed = true;
                Ok(true)
            }
            Kind::Unset => Ok(false),
        }
    }
}
fn values(item: &Value) -> (Option<&Value>, Option<&Value>, Option<&Value>, bool) {
    let string = field(item, "stringValue", "string_value").filter(|v| !v.is_null());
    let number = field(item, "numberValue", "number_value").filter(|v| !v.is_null());
    let boolean = field(item, "boolValue", "bool_value").filter(|v| !v.is_null());
    let null = field(item, "nullValue", "null_value").is_some()
        && string.is_none()
        && number.is_none()
        && boolean.is_none();
    (string, number, boolean, null)
}
fn parse_path(raw: &str) -> Option<Vec<Segment>> {
    let raw = raw.trim();
    if raw.is_empty() || raw == "$" {
        return Some(Vec::new());
    }
    let bytes = raw.strip_prefix('$')?.as_bytes();
    let mut i = 0;
    let mut path = Vec::new();
    while i < bytes.len() {
        if path.len() >= 64 {
            return None;
        }
        match bytes[i] {
            b'.' => {
                i += 1;
                let start = i;
                while i < bytes.len() && bytes[i] != b'.' && bytes[i] != b'[' {
                    if bytes[i] < 0x20 {
                        return None;
                    }
                    i += 1;
                }
                if start == i {
                    return None;
                }
                path.push(Segment::Key(
                    std::str::from_utf8(&bytes[start..i]).ok()?.into(),
                ));
            }
            b'[' => {
                i += 1;
                if matches!(bytes.get(i), Some(b'\'' | b'"')) {
                    let quote = bytes[i];
                    i += 1;
                    let mut key = Vec::new();
                    loop {
                        let ch = *bytes.get(i)?;
                        i += 1;
                        if ch == quote {
                            break;
                        }
                        if ch < 0x20 {
                            return None;
                        }
                        if ch != b'\\' {
                            key.push(ch);
                            continue;
                        }
                        let escape = *bytes.get(i)?;
                        i += 1;
                        match escape {
                            b'"' | b'\'' | b'\\' | b'/' => key.push(escape),
                            b'n' => key.push(b'\n'),
                            b'r' => key.push(b'\r'),
                            b't' => key.push(b'\t'),
                            b'b' => key.push(8),
                            b'f' => key.push(12),
                            b'u' => {
                                let first = u16::from_str_radix(
                                    std::str::from_utf8(bytes.get(i..i + 4)?).ok()?,
                                    16,
                                )
                                .ok()?;
                                i += 4;
                                let scalar = if (0xd800..=0xdbff).contains(&first) {
                                    if bytes.get(i..i + 2)? != b"\\u" {
                                        return None;
                                    }
                                    i += 2;
                                    let low = u16::from_str_radix(
                                        std::str::from_utf8(bytes.get(i..i + 4)?).ok()?,
                                        16,
                                    )
                                    .ok()?;
                                    i += 4;
                                    if !(0xdc00..=0xdfff).contains(&low) {
                                        return None;
                                    }
                                    0x10000 + ((u32::from(first) - 0xd800) << 10) + u32::from(low)
                                        - 0xdc00
                                } else {
                                    u32::from(first)
                                };
                                let ch = char::from_u32(scalar)?;
                                let mut buf = [0; 4];
                                key.extend_from_slice(ch.encode_utf8(&mut buf).as_bytes());
                            }
                            _ => return None,
                        }
                    }
                    if *bytes.get(i)? != b']' {
                        return None;
                    }
                    i += 1;
                    path.push(Segment::Key(String::from_utf8(key).ok()?));
                } else {
                    let start = i;
                    let mut index: usize = 0;
                    while bytes.get(i).is_some_and(u8::is_ascii_digit) {
                        index = index
                            .checked_mul(10)?
                            .checked_add(usize::from(bytes[i] - b'0'))?;
                        if index > 1024 {
                            return None;
                        }
                        i += 1;
                    }
                    if start == i || *bytes.get(i)? != b']' {
                        return None;
                    }
                    i += 1;
                    path.push(Segment::Index(index));
                }
            }
            _ => return None,
        }
    }
    Some(path)
}

#[derive(Clone)]
pub struct ArgumentCleaner {
    original: Value,
    translated: Vec<Value>,
}
impl ArgumentCleaner {
    pub fn for_tool(name: &str, original: &Value, translated: &Value) -> Option<Self> {
        let tool = original["tools"]
            .as_array()?
            .iter()
            .find(|tool| tool["name"] == name)?;
        let schema = tool
            .get("input_schema")
            .cloned()
            .unwrap_or_else(|| json!({"type":"object","additionalProperties":false}));
        let translated = translated.get("request").unwrap_or(translated);
        let schemas = translated["tools"]
            .as_array()
            .into_iter()
            .flatten()
            .flat_map(|tool| {
                tool.get("functionDeclarations")
                    .or_else(|| tool.get("function_declarations"))
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
            })
            .filter(|tool| {
                super::super::gemini::sanitize_name(name)
                    == tool["name"].as_str().unwrap_or_default()
            })
            .filter_map(|tool| {
                tool.get("parameters")
                    .or_else(|| tool.get("parametersJsonSchema"))
            })
            .cloned()
            .collect();
        Some(Self {
            original: schema,
            translated: schemas,
        })
    }
    pub fn clean(&self, args: &mut Value) {
        clean_object(
            args,
            &[&self.original],
            &self.translated.iter().collect::<Vec<_>>(),
            &self.original,
            true,
            0,
        );
    }
}

#[derive(Default)]
struct SchemaInfo<'a> {
    properties: BTreeMap<&'a str, Vec<&'a Value>>,
    required: std::collections::HashSet<&'a str>,
    allows: bool,
    forbids: bool,
    patterns: bool,
    complex: bool,
    unsafe_complex: bool,
    object: bool,
    branches: Vec<SchemaInfo<'a>>,
}
impl<'a> SchemaInfo<'a> {
    fn merge(&mut self, other: Self) {
        for (key, schemas) in other.properties {
            for schema in schemas {
                let entry = self.properties.entry(key).or_default();
                if !entry.contains(&schema) {
                    entry.push(schema);
                }
            }
        }
        self.required.extend(other.required);
        self.allows |= other.allows;
        self.forbids |= other.forbids;
        self.patterns |= other.patterns;
        self.complex |= other.complex;
        self.unsafe_complex |= other.unsafe_complex;
        self.object |= other.object;
        self.branches.extend(other.branches);
    }
    fn dynamic(&self) -> bool {
        self.patterns || (self.allows && !self.forbids) || self.branches.iter().any(Self::dynamic)
    }
    fn matches(&self, current: &Value) -> bool {
        self.required.iter().all(|key| current.get(*key).is_some())
    }
    fn may_accept(&self, key: &str, current: &Value) -> bool {
        self.patterns
            || (!self.forbids && self.matches(current))
            || (self.allows && !self.forbids)
            || self.branches.iter().any(|branch| {
                !branch.properties.contains_key(key) && branch.may_accept(key, current)
            })
    }
    fn parent_accepts(&self, key: &str, current: &Value) -> bool {
        self.branches
            .iter()
            .any(|branch| !branch.properties.contains_key(key) && branch.may_accept(key, current))
    }
}
fn analyze<'a>(
    schema: &'a Value,
    root: &'a Value,
    depth: usize,
    refs: &mut Vec<&'a str>,
) -> SchemaInfo<'a> {
    let mut info = SchemaInfo::default();
    if depth > 16 || !schema.is_object() {
        info.complex = true;
        return info;
    }
    info.object = schema["type"] == "object"
        || schema["type"]
            .as_array()
            .is_some_and(|types| types.iter().any(|ty| ty == "object"));
    const KNOWN: &[&str] = &[
        "type",
        "description",
        "title",
        "properties",
        "required",
        "items",
        "additionalProperties",
        "patternProperties",
        "anyOf",
        "oneOf",
        "allOf",
        "$ref",
        "$defs",
        "definitions",
        "nullable",
        "minLength",
        "maxLength",
        "minimum",
        "maximum",
        "exclusiveMinimum",
        "exclusiveMaximum",
        "multipleOf",
        "pattern",
        "format",
        "default",
        "examples",
        "minItems",
        "maxItems",
        "maxProperties",
        "$schema",
        "$id",
        "id",
        "$comment",
        "deprecated",
        "readOnly",
        "writeOnly",
        "example",
        "contentEncoding",
        "contentMediaType",
    ];
    if schema
        .as_object()
        .unwrap()
        .keys()
        .any(|key| !key.starts_with("x-") && !KNOWN.contains(&key.as_str()))
    {
        info.complex = true;
        info.unsafe_complex = true;
        return info;
    }
    let mut branches = Vec::new();
    for key in ["anyOf", "oneOf"] {
        if let Some(union) = schema.get(key) {
            let Some(union) = union.as_array() else {
                info.complex = true;
                return info;
            };
            for branch in union {
                if branch["type"] == "null" || branch["type"] == json!(["null"]) {
                    continue;
                }
                if !branches.contains(&branch) {
                    branches.push(branch);
                }
            }
        }
    }
    let multi = branches.len() > 1;
    if (schema.get("anyOf").is_some() || schema.get("oneOf").is_some()) && branches.is_empty() {
        info.complex = true;
        return info;
    }
    for branch in branches {
        let branch_info = analyze(branch, root, depth + 1, refs);
        if multi {
            info.branches.push(analyze(branch, root, depth + 1, refs));
        }
        info.merge(branch_info);
    }
    if let Some(reference) = schema.get("$ref") {
        let reference = reference.as_str().unwrap_or_default();
        if !refs.contains(&reference) {
            if let Some(target) = reference
                .strip_prefix("#/")
                .and_then(|_| root.pointer(&reference[1..]))
            {
                refs.push(reference);
                info.merge(analyze(target, root, depth + 1, refs));
                refs.pop();
            } else if !multi {
                info.complex = true;
                return info;
            }
        } else if !multi {
            info.complex = true;
            return info;
        }
    }
    if let Some(all) = schema.get("allOf") {
        if let Some(all) = all.as_array() {
            for branch in all {
                info.merge(analyze(branch, root, depth + 1, refs));
            }
        } else if !multi {
            info.complex = true;
        }
    }
    info.patterns |= schema["patternProperties"]
        .as_object()
        .is_some_and(|properties| !properties.is_empty());
    info.allows |= info.patterns
        || schema
            .get("additionalProperties")
            .is_some_and(|value| value != false);
    info.forbids |= schema["additionalProperties"] == false;
    if let Some(properties) = schema.get("properties") {
        if let Some(properties) = properties.as_object() {
            info.object = true;
            for (key, value) in properties {
                let entry = info.properties.entry(key).or_default();
                if !entry.contains(&value) {
                    entry.push(value);
                }
            }
        } else {
            info.complex = true;
        }
    }
    if let Some(required) = schema["required"].as_array() {
        for key in required {
            if let Some(key) = key.as_str() {
                info.required.insert(key);
            }
        }
    }
    info.complex |= multi;
    info
}
fn merged<'a>(schemas: &[&'a Value], root: &'a Value) -> SchemaInfo<'a> {
    let mut info = SchemaInfo::default();
    for schema in schemas {
        info.merge(analyze(schema, root, 0, &mut Vec::new()));
    }
    info
}
fn array_items<'a>(
    schema: &'a Value,
    root: &'a Value,
    depth: usize,
    items: &mut Vec<&'a Value>,
) -> bool {
    if depth > 16 || !schema.is_object() {
        return false;
    }
    if let Some(reference) = schema.get("$ref") {
        let Some(target) = reference.as_str().and_then(|reference| {
            reference
                .strip_prefix("#/")
                .and_then(|_| root.pointer(&reference[1..]))
        }) else {
            return false;
        };
        if !array_items(target, root, depth + 1, items) {
            return false;
        }
    }
    for keyword in ["allOf", "anyOf", "oneOf"] {
        if let Some(branches) = schema.get(keyword) {
            let Some(branches) = branches.as_array() else {
                return false;
            };
            for branch in branches {
                if !array_items(branch, root, depth + 1, items) {
                    return false;
                }
            }
        }
    }
    if let Some(item) = schema.get("items") {
        if !item.is_object() {
            return false;
        }
        if !items.contains(&item) {
            items.push(item);
        }
    }
    true
}
fn clean_object(
    args: &mut Value,
    originals: &[&Value],
    translated: &[&Value],
    root: &Value,
    top: bool,
    depth: usize,
) {
    if originals.is_empty() || depth > 64 {
        return;
    }
    let info = merged(originals, root);
    if info.unsafe_complex {
        return;
    }
    if let Some(array) = args.as_array_mut() {
        let mut original_items = Vec::new();
        for schema in originals {
            let mut items = Vec::new();
            if !array_items(schema, root, 0, &mut items) {
                return;
            }
            if items.is_empty() {
                items.push(schema);
            }
            for item in items {
                if !original_items.contains(&item) {
                    original_items.push(item);
                }
            }
        }
        let mut translated_items = Vec::new();
        for schema in translated {
            if !array_items(schema, schema, 0, &mut translated_items) {
                return;
            }
        }
        if !translated.is_empty() && translated_items.is_empty() {
            return;
        }
        for value in array {
            clean_object(
                value,
                &original_items,
                &translated_items,
                root,
                false,
                depth + 1,
            );
        }
        return;
    }
    if !args.is_object() || !info.object {
        return;
    }
    if info.complex
        && (translated.is_empty()
            || !originals
                .iter()
                .any(|schema| schema["anyOf"].is_array() || schema["oneOf"].is_array()))
    {
        return;
    }
    let candidate_implicit = |current: &Value| {
        originals.len() > 1
            && originals.iter().any(|schema| {
                let candidate = analyze(schema, root, 0, &mut Vec::new());
                !candidate.complex && !candidate.forbids && candidate.matches(current)
            })
    };
    let any_dynamic = info.dynamic()
        || originals
            .iter()
            .any(|schema| analyze(schema, root, 0, &mut Vec::new()).dynamic());
    let all_object = originals
        .iter()
        .all(|schema| analyze(schema, root, 0, &mut Vec::new()).object);
    let empty_closed = !info.complex
        && all_object
        && info.forbids
        && !any_dynamic
        && info.required.is_empty()
        && info.properties.is_empty();
    if translated.is_empty() && empty_closed && !candidate_implicit(args) {
        args.as_object_mut().unwrap().clear();
        return;
    }
    for (key, original_children) in &info.properties {
        if args.get(*key).is_none() || info.parent_accepts(key, args) {
            continue;
        }
        if originals.len() > 1
            && originals.iter().any(|schema| {
                let candidate = analyze(schema, root, 0, &mut Vec::new());
                !candidate.complex
                    && !candidate.properties.contains_key(key)
                    && (candidate.patterns || (!candidate.forbids && candidate.matches(args)))
            })
        {
            continue;
        }
        let mut translated_children = Vec::new();
        for schema in translated {
            if let Some(children) = analyze(schema, schema, 0, &mut Vec::new())
                .properties
                .get(key)
            {
                for child in children {
                    if !translated_children.contains(child) {
                        translated_children.push(*child);
                    }
                }
            }
        }
        if !translated.is_empty() && translated_children.is_empty() {
            continue;
        }
        clean_object(
            &mut args[*key],
            original_children,
            &translated_children,
            root,
            false,
            depth + 1,
        );
    }
    if !any_dynamic && !candidate_implicit(args) {
        for key in ["reason", "_"] {
            if info.properties.contains_key(key)
                || info.required.contains(key)
                || info.parent_accepts(key, args)
            {
                continue;
            }
            let injected = translated.iter().any(|schema| {
                let translated_info = analyze(schema, schema, 0, &mut Vec::new());
                translated_info
                    .properties
                    .get(key)
                    .is_some_and(|properties| {
                        schema["required"]
                            .as_array()
                            .is_some_and(|required| required.iter().any(|value| value == key))
                            || properties.iter().any(|property| {
                                (key == "reason"
                                    && property["description"]
                                        == "Brief explanation of why you are calling this tool")
                                    || (key == "_" && !top && property["type"] == "boolean")
                            })
                    })
                    || ["anyOf", "oneOf"].iter().any(|keyword| {
                        schema[*keyword]
                            .as_array()
                            .into_iter()
                            .flatten()
                            .any(|branch| {
                                branch["properties"].get(key).is_some()
                                    && branch["required"].as_array().is_some_and(|required| {
                                        required.iter().any(|value| value == key)
                                    })
                            })
                    })
            });
            // The executor re-cleans wrapped closed empty schemas, injecting a required underscore.
            let executor_injected = !translated.is_empty()
                && top
                && info.forbids
                && key == "_"
                && translated.iter().any(|schema| {
                    let sent = analyze(schema, schema, 0, &mut Vec::new());
                    sent.object && sent.properties.is_empty() && sent.required.is_empty()
                });
            if translated.is_empty() || injected || executor_injected {
                args.as_object_mut().unwrap().remove(key);
            }
        }
    }
    if empty_closed && !candidate_implicit(args) {
        args.as_object_mut().unwrap().clear();
    }
}
