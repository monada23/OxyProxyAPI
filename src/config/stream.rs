// YAML graph validation and source edits follow CLIProxyAPI's config stream contract (MIT).
use super::{ConfigError, value::decode_yaml};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde_json::{Map, Value};
use serde_saphyr::granit_parser::{Event, Parser, ScalarStyle, StructureStyle};
use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
    ops::Range,
    sync::LazyLock,
};

#[derive(Clone)]
enum Kind {
    Scalar {
        value: String,
        raw: String,
        null: bool,
        string: bool,
        merge: bool,
        json: Value,
        folded: bool,
    },
    Map(Vec<(usize, usize)>),
    Seq(Vec<usize>),
    Alias(usize),
}

#[derive(Clone)]
struct Node {
    kind: Kind,
    span: Range<usize>,
    properties: usize,
    flow: bool,
}

pub(super) struct Stream {
    pub text: String,
    nodes: Vec<Node>,
    roots: Vec<usize>,
    comments: Vec<(Range<usize>, String)>,
    suffix: usize,
}

fn invalid(message: &str) -> ConfigError {
    ConfigError::InvalidYaml(message.to_owned())
}

impl Stream {
    pub fn parse(bytes: &[u8]) -> Result<Self, ConfigError> {
        let text = decode_yaml(bytes)?;
        Self::from_text(text)
    }

    fn from_text(text: String) -> Result<Self, ConfigError> {
        let mut nodes: Vec<Node> = Vec::new();
        let mut roots = Vec::new();
        let mut comments = Vec::new();
        let mut stack: Vec<(usize, Vec<usize>)> = Vec::new();
        let mut anchors = HashMap::new();
        let mut suffix = text.len();
        let mut document = 0;
        for next in Parser::new_from_str_with_options(
            &text,
            serde_saphyr::granit_parser::options! { emit_anchor_events: true },
        ) {
            let (event, span) = next.map_err(|_| invalid("malformed YAML stream"))?;
            let start = span
                .start
                .byte_offset()
                .ok_or_else(|| invalid("missing source offset"))?;
            let end = span
                .end
                .byte_offset()
                .ok_or_else(|| invalid("missing source offset"))?;
            let properties = span
                .tag_start()
                .and_then(|mark| mark.byte_offset())
                .unwrap_or(start)
                .min(start);
            let (kind, anchor, flow) =
                match event {
                    Event::DocumentStart(_, _) => {
                        document += 1;
                        anchors.clear();
                        if document == 2 {
                            suffix = suffix.min(start);
                        }
                        continue;
                    }
                    Event::DocumentEnd => {
                        if document == 1 && text[start..].starts_with("...") {
                            suffix = suffix.min(start);
                        }
                        continue;
                    }
                    Event::Comment(comment, _) => {
                        comments.push((start..end, comment.into_owned()));
                        continue;
                    }
                    Event::Anchor(_, _) => {
                        if let Some(node) = nodes.last_mut() {
                            node.properties = node.properties.min(start);
                        }
                        continue;
                    }
                    Event::Scalar(raw, style, anchor, tag) => {
                        let tag = tag
                            .as_ref()
                            .map(|tag| format!("{}{}", tag.handle(), tag.suffix()));
                        let binary = tag.as_deref() == Some("tag:yaml.org,2002:binary");
                        let value = if binary {
                            let compact: String = raw
                                .chars()
                                .filter(|ch| !matches!(ch, '\r' | '\n'))
                                .collect();
                            String::from_utf8_lossy(
                                &STANDARD
                                    .decode(compact)
                                    .map_err(|_| invalid("invalid binary scalar"))?,
                            )
                            .into_owned()
                        } else {
                            raw.to_string()
                        };
                        let plain = style == ScalarStyle::Plain;
                        let is_string = binary
                            || tag.as_deref() == Some("tag:yaml.org,2002:str")
                            || (!plain && tag.is_none())
                            || tag
                                .as_deref()
                                .is_some_and(|tag| !tag.starts_with("tag:yaml.org,2002:"));
                        let merge = value == "<<"
                            && (tag.as_deref() == Some("tag:yaml.org,2002:merge")
                                || (plain && tag.is_none()));
                        let null = !is_string
                            && matches!(value.as_str(), "" | "~" | "null" | "Null" | "NULL");
                        if tag.as_deref() == Some("tag:yaml.org,2002:null") && !null {
                            return Err(invalid("invalid null scalar"));
                        }
                        let json = if is_string || merge {
                            Value::String(value.clone())
                        } else if null {
                            Value::Null
                        } else {
                            let spelling = match tag.as_deref() {
                                Some("tag:yaml.org,2002:bool") => format!("!!bool {value}"),
                                Some("tag:yaml.org,2002:int") => format!("!!int {value}"),
                                Some("tag:yaml.org,2002:float") => format!("!!float {value}"),
                                _ => value.clone(),
                            };
                            serde_saphyr::from_str::<Value>(&spelling)
                                .map_err(|_| invalid("invalid YAML scalar"))?
                        };
                        let string = is_string || json.is_string();
                        (
                            Kind::Scalar {
                                value,
                                raw: raw.into_owned(),
                                null,
                                string,
                                merge,
                                json,
                                folded: style == ScalarStyle::Folded,
                            },
                            anchor,
                            false,
                        )
                    }
                    Event::MappingStart(style, anchor, _) => {
                        (Kind::Map(Vec::new()), anchor, style == StructureStyle::Flow)
                    }
                    Event::SequenceStart(style, anchor, _) => {
                        (Kind::Seq(Vec::new()), anchor, style == StructureStyle::Flow)
                    }
                    Event::Alias(anchor) => (
                        Kind::Alias(*anchors.get(&anchor).ok_or_else(|| {
                            invalid("alias has no matching anchor in this document")
                        })?),
                        0,
                        false,
                    ),
                    Event::MappingEnd | Event::SequenceEnd => {
                        let (index, children) = stack
                            .pop()
                            .ok_or_else(|| invalid("unbalanced YAML collection"))?;
                        nodes[index].span.end = end;
                        nodes[index].kind = if matches!(nodes[index].kind, Kind::Map(_)) {
                            if children.len() % 2 != 0 {
                                return Err(invalid("unpaired mapping key"));
                            }
                            Kind::Map(
                                children
                                    .chunks_exact(2)
                                    .map(|pair| (pair[0], pair[1]))
                                    .collect(),
                            )
                        } else {
                            Kind::Seq(children)
                        };
                        continue;
                    }
                    Event::StreamStart | Event::StreamEnd => continue,
                    _ => return Err(invalid("unsupported YAML event")),
                };
            let collection = matches!(kind, Kind::Map(_) | Kind::Seq(_));
            let index = nodes.len();
            nodes.push(Node {
                kind,
                span: start..end,
                properties,
                flow,
            });
            if anchor != 0 {
                anchors.insert(anchor, index);
            }
            if let Some((_, children)) = stack.last_mut() {
                children.push(index);
            } else {
                roots.push(index);
            }
            if collection {
                stack.push((index, Vec::new()));
            }
        }
        let stream = Self {
            text,
            nodes,
            roots,
            comments,
            suffix,
        };
        stream.validate()?;
        Ok(stream)
    }

    fn valid_prefix(bytes: &[u8]) -> Result<Self, ConfigError> {
        let text = decode_yaml(bytes)?;
        let mut valid = None;
        for event in Parser::new_from_str(&text) {
            let Ok((event, span)) = event else {
                break;
            };
            if matches!(event, Event::DocumentEnd) {
                let end = span
                    .end
                    .byte_offset()
                    .ok_or_else(|| invalid("missing source offset"))?;
                match Self::from_text(text[..end].to_owned()) {
                    Ok(prefix) => valid = Some(prefix),
                    Err(_) => break,
                }
            }
        }
        valid.ok_or_else(|| invalid("no validated config prefix"))
    }

    fn children(&self, index: usize) -> impl DoubleEndedIterator<Item = usize> + '_ {
        let (pairs, items, alias) = match &self.nodes[index].kind {
            Kind::Map(pairs) => (Some(pairs), None, None),
            Kind::Seq(items) => (None, Some(items), None),
            Kind::Alias(target) => (None, None, Some(*target)),
            Kind::Scalar { .. } => (None, None, None),
        };
        pairs
            .into_iter()
            .flat_map(|pairs| pairs.iter().flat_map(|(key, value)| [*key, *value]))
            .chain(items.into_iter().flatten().copied())
            .chain(alias)
    }

    fn validate(&self) -> Result<(), ConfigError> {
        // Visit physical children even when a merge is overridden; cache expansion cost, not eligibility.
        let mut costs: Vec<Option<(usize, usize, usize)>> = vec![None; self.nodes.len()];
        let mut active = vec![false; self.nodes.len()];
        let mut added_nodes = 0usize;
        let mut added_bytes = 0usize;
        for root in &self.roots {
            let mut work = vec![(*root, false)];
            while let Some((index, exit)) = work.pop() {
                if costs[index].is_some() {
                    continue;
                }
                if !exit {
                    if active[index] {
                        return Err(invalid("cyclic YAML alias"));
                    }
                    active[index] = true;
                    work.push((index, true));
                    for child in self.children(index).rev() {
                        work.push((child, false));
                    }
                    continue;
                }
                let mut cost = (
                    1usize,
                    match &self.nodes[index].kind {
                        Kind::Scalar { raw, .. } => raw.len(),
                        _ => 0,
                    },
                    1usize,
                );
                for child in self.children(index) {
                    let child = costs[child].ok_or_else(|| invalid("cyclic YAML alias"))?;
                    cost.0 = cost.0.saturating_add(child.0);
                    cost.1 = cost.1.saturating_add(child.1);
                    cost.2 = cost.2.max(child.2 + 1);
                }
                if let Kind::Alias(target) = self.nodes[index].kind {
                    let target = costs[target].ok_or_else(|| invalid("cyclic YAML alias"))?;
                    added_nodes = added_nodes.saturating_add(target.0);
                    added_bytes = added_bytes.saturating_add(target.1);
                    if added_nodes > 100_000 || added_bytes > 64 << 20 {
                        return Err(invalid("config YAML exceeds maximum alias expansion size"));
                    }
                }
                if cost.2 > 10_000 {
                    return Err(invalid("config YAML exceeds maximum alias expansion depth"));
                }
                if let Kind::Map(pairs) = &self.nodes[index].kind {
                    let mut keys = HashSet::new();
                    for (key, value) in pairs {
                        let key_value = self
                            .scalar(*key)
                            .ok_or_else(|| invalid("mapping key must be a scalar"))?;
                        if !keys.insert(key_value) {
                            return Err(invalid("mapping key already defined"));
                        }
                        if self.is_merge(*key) {
                            match &self.nodes[self.resolve(*value)].kind {
                                Kind::Map(_) => {}
                                Kind::Seq(items)
                                    if items.iter().all(|item| {
                                        matches!(self.nodes[self.resolve(*item)].kind, Kind::Map(_))
                                    }) => {}
                                _ => return Err(invalid("invalid YAML merge value")),
                            }
                        }
                    }
                }
                active[index] = false;
                costs[index] = Some(cost);
            }
        }
        Ok(())
    }

    fn resolve(&self, mut index: usize) -> usize {
        while let Kind::Alias(target) = self.nodes[index].kind {
            index = target;
        }
        index
    }

    fn scalar(&self, index: usize) -> Option<&str> {
        match &self.nodes[self.resolve(index)].kind {
            Kind::Scalar { value, .. } => Some(value),
            _ => None,
        }
    }

    fn is_merge(&self, index: usize) -> bool {
        matches!(&self.nodes[index].kind, Kind::Scalar { merge: true, .. })
    }

    fn entries(&self, index: usize, name: &str, out: &mut Vec<(usize, usize)>) {
        let Kind::Map(pairs) = &self.nodes[self.resolve(index)].kind else {
            return;
        };
        for (key, value) in pairs {
            if !self.is_merge(*key) && self.scalar(*key) == Some(name) {
                out.push((*key, *value));
            }
        }
        for (key, value) in pairs {
            if !self.is_merge(*key) {
                continue;
            }
            match &self.nodes[self.resolve(*value)].kind {
                Kind::Seq(items) => {
                    for item in items {
                        self.entries(*item, name, out);
                    }
                }
                _ => self.entries(*value, name, out),
            }
        }
    }

    fn effective(&self, mut index: usize, path: &[&str]) -> Option<usize> {
        for name in path {
            index = match &self.nodes[self.resolve(index)].kind {
                Kind::Seq(items) => *items.get(name.parse::<usize>().ok()?)?,
                _ => {
                    let mut entries = Vec::new();
                    self.entries(index, name, &mut entries);
                    entries.first()?.1
                }
            };
        }
        Some(self.resolve(index))
    }

    fn json(&self, index: usize) -> Value {
        match &self.nodes[self.resolve(index)].kind {
            Kind::Scalar { json, .. } => json.clone(),
            Kind::Seq(items) => Value::Array(items.iter().map(|item| self.json(*item)).collect()),
            Kind::Map(pairs) => {
                let mut result = Map::new();
                for (key, value) in pairs {
                    if self.is_merge(*key) {
                        let sources = match &self.nodes[self.resolve(*value)].kind {
                            Kind::Seq(items) => items.clone(),
                            _ => vec![*value],
                        };
                        for source in sources {
                            if let Value::Object(fields) = self.json(source) {
                                for (key, value) in fields {
                                    result.entry(key).or_insert(value);
                                }
                            }
                        }
                    }
                }
                for (key, value) in pairs {
                    if !self.is_merge(*key) {
                        result.insert(
                            self.scalar(*key).unwrap_or_default().to_owned(),
                            self.json(*value),
                        );
                    }
                }
                Value::Object(result)
            }
            Kind::Alias(_) => unreachable!(),
        }
    }

    pub fn first_value(&self) -> Result<Value, ConfigError> {
        let root = *self.roots.first().ok_or(ConfigError::Empty)?;
        if !matches!(self.nodes[self.resolve(root)].kind, Kind::Map(_)) {
            return Err(ConfigError::NotMapping);
        }
        Ok(self.json(root))
    }

    pub fn first_runtime_value(&self) -> Result<Value, ConfigError> {
        let mut value = self.first_value()?;
        if let Some(version) = self.effective(self.roots[0], &["config-version"])
            && !matches!(&self.nodes[version].kind, Kind::Scalar {raw, string: false, json, ..} if raw == "8" && json.as_i64() == Some(8))
        {
            return Err(ConfigError::InvalidConfig(
                "unsupported config-version (expected 8)".into(),
            ));
        }
        self.coerce_runtime_strings(&mut value, &mut Vec::new())?;
        Ok(value)
    }

    fn coerce_runtime_strings(
        &self,
        value: &mut Value,
        path: &mut Vec<String>,
    ) -> Result<(), ConfigError> {
        let schema = super::typed::source_schema(path);
        if schema.is_some_and(|schema| schema["name"] == "PayloadReplacement") {
            let parts: Vec<_> = path.iter().map(String::as_str).collect();
            if let Some(index) = self.effective(self.roots[0], &parts)
                && let Kind::Map(pairs) = &self.nodes[index].kind
                && pairs.iter().any(|(key, _)| {
                    !matches!(
                        &self.nodes[self.resolve(*key)].kind,
                        Kind::Scalar { string: true, .. }
                    )
                })
            {
                return Err(ConfigError::InvalidConfig(
                    "payload replacement keys must be strings".into(),
                ));
            }
            if value
                .as_object()
                .is_some_and(|fields| fields.values().any(|value| !value.is_string()))
            {
                return Err(ConfigError::InvalidConfig(
                    "payload replacement operands must be strings".into(),
                ));
            }
            return Ok(());
        }
        if schema.is_some_and(|schema| schema["name"] == "PayloadReplaceTarget")
            && value
                .get("paths")
                .and_then(Value::as_array)
                .is_some_and(|paths| paths.iter().any(|path| !path.is_string()))
        {
            return Err(ConfigError::InvalidConfig(
                "payload replacement paths must be strings".into(),
            ));
        }
        match value {
            Value::Object(fields) => {
                for (name, value) in fields {
                    path.push(name.clone());
                    self.coerce_runtime_strings(value, path)?;
                    path.pop();
                }
            }
            Value::Array(items) => {
                for (index, value) in items.iter_mut().enumerate() {
                    path.push(index.to_string());
                    self.coerce_runtime_strings(value, path)?;
                    path.pop();
                }
            }
            value
                if !value.is_null()
                    && !value.is_string()
                    && schema.is_some_and(|schema| schema["kind"] == "string") =>
            {
                let parts: Vec<_> = path.iter().map(String::as_str).collect();
                if let Some(raw) = self
                    .effective(self.roots[0], &parts)
                    .and_then(|index| self.scalar(index))
                {
                    *value = Value::from(raw);
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn secrets(&self, strict: bool) -> Result<(HashSet<String>, HashSet<usize>), ConfigError> {
        let mut secrets = HashSet::new();
        let mut exempt = HashSet::new();
        for root in &self.roots {
            for section in ["management", "remote-management"] {
                let mut sections = Vec::new();
                self.entries(*root, section, &mut sections);
                for (key, mapping) in sections {
                    if matches!(&self.nodes[key].kind, Kind::Scalar { string: true, raw, .. } if raw == section)
                    {
                        exempt.insert(key);
                    }
                    let mut entries = Vec::new();
                    self.entries(mapping, "secret-key", &mut entries);
                    for (key, raw) in entries {
                        if matches!(&self.nodes[key].kind, Kind::Scalar { string: true, raw, .. } if raw == "secret-key")
                        {
                            exempt.insert(key);
                        }
                        match &self.nodes[self.resolve(raw)].kind {
                            Kind::Scalar { null: true, .. } => {}
                            Kind::Scalar {
                                value,
                                raw: spelling,
                                string,
                                ..
                            } => {
                                if *string && looks_like_bcrypt(value) {
                                    if matches!(&self.nodes[raw].kind, Kind::Scalar { raw, .. } if raw == value)
                                    {
                                        exempt.insert(raw);
                                    }
                                } else if !value.is_empty() {
                                    secrets.insert(value.clone());
                                    secrets.insert(spelling.clone());
                                }
                            }
                            _ if !strict => {}
                            _ => {
                                return Err(ConfigError::InvalidConfig(
                                    "remote management key in config stream must be a scalar"
                                        .into(),
                                ));
                            }
                        }
                    }
                }
            }
        }
        Ok((secrets, exempt))
    }

    fn contains(&self, candidates: &HashSet<String>, mut exempt: HashSet<usize>) -> bool {
        let mut values = candidates.clone();
        for value in candidates {
            let expanded = expand_env(value);
            if !expanded.is_empty() {
                values.insert(expanded);
            }
        }
        if values.is_empty() {
            return false;
        }
        for index in 0..self.nodes.len() {
            if let Kind::Scalar {
                null, value, raw, ..
            } = &self.nodes[self.resolve(index)].kind
            {
                if *null {
                    exempt.insert(index);
                } else if !exempt.contains(&index)
                    && values.iter().any(|candidate| {
                        value.contains(candidate)
                            || raw.contains(candidate)
                            || expand_env(value).contains(candidate)
                    })
                {
                    return true;
                }
            }
        }
        let comment_values: Vec<String> = values
            .iter()
            .flat_map(|value| [value.clone(), quoted_comment(value), STANDARD.encode(value)])
            .collect();
        let multiline: Vec<String> = values
            .iter()
            .filter(|value| value.contains(['\r', '\n', '\u{85}', '\u{2028}', '\u{2029}']))
            .map(|value| value.chars().filter(|ch| !ch.is_whitespace()).collect())
            .collect();
        let mut archived = String::new();
        let mut expanded_archive = String::new();
        for (_, comment) in &self.comments {
            let expanded = expand_env(comment);
            if comment_values
                .iter()
                .any(|value| comment.contains(value) || expanded.contains(value))
            {
                return true;
            }
            archived.extend(
                comment
                    .chars()
                    .filter(|ch| !ch.is_whitespace() && *ch != '#'),
            );
            expanded_archive.extend(
                expanded
                    .chars()
                    .filter(|ch| !ch.is_whitespace() && *ch != '#'),
            );
        }
        if multiline.iter().any(|value| {
            !value.is_empty() && (archived.contains(value) || expanded_archive.contains(value))
        }) {
            return true;
        }
        if values
            .iter()
            .map(|value| STANDARD.encode(value))
            .any(|value| archived.contains(&value) || expanded_archive.contains(&value))
        {
            return true;
        }
        let spans: Vec<_> = exempt
            .into_iter()
            .filter_map(|index| {
                let node = &self.nodes[index];
                // Only a scalar's lexical value is safe, never its anchor or tag.
                matches!(node.kind, Kind::Scalar { .. }).then_some(node.span.clone())
            })
            .collect();
        for value in values {
            for (offset, _) in self
                .text
                .char_indices()
                .filter(|(offset, _)| self.text[*offset..].starts_with(&value))
            {
                if !spans
                    .iter()
                    .any(|span| span.start <= offset && offset + value.len() <= span.end)
                {
                    return true;
                }
            }
        }
        false
    }

    fn verify(&self, original: &HashSet<String>) -> Result<(), ConfigError> {
        let (remaining, exempt) = self.secrets(true)?;
        if !remaining.is_empty() {
            return Err(ConfigError::InvalidConfig(
                "plaintext remote management key is still set in the config stream".into(),
            ));
        }
        if self.contains(original, exempt) {
            return Err(ConfigError::InvalidConfig(
                "plaintext remote management key is still present elsewhere in the config stream"
                    .into(),
            ));
        }
        Ok(())
    }

    fn mutation(&self, path: &[&str], value: Option<&Value>) -> Result<String, ConfigError> {
        let root = *self.roots.first().ok_or(ConfigError::Empty)?;
        let mut path = path;
        if value.is_none() {
            // Prune ancestors before deleting their last child turns a block mapping into null.
            while path.len() > 1 {
                let length = path.len() - 1;
                let Some(index) = self.effective(root, &path[..length]) else {
                    break;
                };
                let Kind::Map(pairs) = &self.nodes[index].kind else {
                    break;
                };
                if pairs.len() != 1
                    || self.is_merge(pairs[0].0)
                    || self.scalar(pairs[0].0) != Some(path[length])
                {
                    break;
                }
                path = &path[..length];
            }
        }
        let mut changes = Vec::new();
        self.change(root, path, value, &mut changes)?;
        // Changing an anchor must not change any other user of that definition.
        let affected = changes
            .iter()
            .map(|(range, _)| range.clone())
            .collect::<Vec<_>>();
        for node in &self.nodes {
            if let Kind::Alias(target) = node.kind {
                if affected.iter().any(|range| {
                    let target = &self.nodes[target];
                    (range.start < target.span.end && target.properties < range.end)
                        || (range.is_empty()
                            && matches!(target.kind, Kind::Map(_) | Kind::Seq(_))
                            && target.properties <= range.start
                            && range.start <= target.span.end)
                }) && !affected
                    .iter()
                    .any(|range| range.start <= node.span.start && node.span.end <= range.end)
                {
                    changes.push((
                        node.span.clone(),
                        serde_json::to_string(&self.json(target)).expect("JSON value"),
                    ));
                }
            }
        }
        changes.sort_by_key(|(range, _)| range.start);
        for (range, replacement) in &mut changes {
            if !replacement.is_empty() {
                let mut retained = String::new();
                let indent = self.text[line_start(&self.text, range.start)..range.start]
                    .chars()
                    .take_while(|ch| *ch == ' ')
                    .count()
                    + 2;
                for (comment_span, comment) in &self.comments {
                    if range.start <= comment_span.start && comment_span.end <= range.end {
                        retained.push('#');
                        retained.push_str(comment);
                        retained.push('\n');
                        retained.extend(std::iter::repeat_n(' ', indent));
                    }
                }
                if !retained.is_empty() {
                    retained.push_str(replacement);
                    *replacement = retained;
                }
            }
            let previous = &self.text[range.clone()];
            let trimmed = previous
                .trim_end_matches([' ', '\t', '\r', '\n', '\u{85}', '\u{2028}', '\u{2029}']);
            let trailing = &previous[trimmed.len()..];
            if !replacement.is_empty()
                && trailing.contains(['\r', '\n', '\u{85}', '\u{2028}', '\u{2029}'])
            {
                replacement.push_str(trailing);
            }
        }
        let mut text = self.text.clone();
        for (range, value) in changes.into_iter().rev() {
            text.replace_range(range, &value);
        }
        Ok(text)
    }

    fn change(
        &self,
        index: usize,
        path: &[&str],
        value: Option<&Value>,
        changes: &mut Vec<(Range<usize>, String)>,
    ) -> Result<(), ConfigError> {
        let node = &self.nodes[index];
        if path.is_empty() {
            let value = value.ok_or_else(|| invalid("cannot delete configuration root"))?;
            changes.push((
                node.properties..node.span.end,
                serde_json::to_string(value).expect("JSON value"),
            ));
            return Ok(());
        }
        if let Kind::Map(pairs) = &node.kind {
            if let Some((key, child)) = pairs
                .iter()
                .find(|(key, _)| !self.is_merge(*key) && self.scalar(*key) == Some(path[0]))
            {
                if path.len() > 1 {
                    return self.change(*child, &path[1..], value, changes);
                }
                if let Some(value) = value {
                    changes.push((
                        self.nodes[*child].properties..self.nodes[*child].span.end,
                        serde_json::to_string(value).expect("JSON value"),
                    ));
                } else if node.flow {
                    let position = pairs
                        .iter()
                        .position(|pair| pair.0 == *key)
                        .expect("direct key");
                    let range = if position + 1 < pairs.len() {
                        self.nodes[*key].properties..self.nodes[pairs[position + 1].0].properties
                    } else if position > 0 {
                        self.nodes[pairs[position - 1].1].span.end..self.nodes[*child].span.end
                    } else {
                        self.nodes[*key].properties..self.nodes[*child].span.end
                    };
                    changes.push((range, String::new()));
                } else {
                    let start = line_start(&self.text, self.nodes[*key].properties);
                    let end = self.nodes[*child].span.end;
                    // An implicit null's zero-width span can point at the mapping separator.
                    let end = if self.nodes[*child].span.is_empty()
                        && matches!(self.nodes[*child].kind, Kind::Scalar { null: true, .. })
                        && self.text[end..].starts_with(':')
                    {
                        end + 1
                    } else {
                        end
                    };
                    let boundary = line_start(&self.text, end);
                    let end = if boundary > start && self.text[boundary..end].trim().is_empty() {
                        boundary
                    } else {
                        end
                    };
                    let end = if self.text[end..]
                        .trim_start_matches([' ', '\t'])
                        .starts_with(['#', '\r', '\n', '\u{85}', '\u{2028}', '\u{2029}'])
                    {
                        line_end(&self.text, end)
                    } else {
                        end
                    };
                    changes.push((start..end, String::new()));
                }
                return Ok(());
            }
            if value.is_none() {
                return Ok(());
            }
            let mut inherited = self
                .effective(index, &[path[0]])
                .map(|child| self.json(child))
                .unwrap_or(Value::Null);
            update_value(&mut inherited, &path[1..], value);
            let key = serde_json::to_string(path[0]).expect("JSON key");
            let serialized = serde_json::to_string(&inherited).expect("JSON value");
            if node.flow {
                let offset = node
                    .span
                    .end
                    .checked_sub(1)
                    .ok_or_else(|| invalid("invalid flow mapping boundary"))?;
                changes.push((
                    offset..offset,
                    format!(
                        "{}{key}: {serialized}",
                        if pairs.is_empty() { "" } else { ", " }
                    ),
                ));
            } else {
                let offset = if index == self.roots[0] {
                    self.suffix.min(node.span.end)
                } else {
                    let start = line_start(&self.text, node.span.end);
                    if self.text[start..node.span.end].trim().is_empty() {
                        start
                    } else {
                        node.span.end
                    }
                };
                let indent = pairs
                    .first()
                    .map(|(key, _)| {
                        self.nodes[*key].properties
                            - line_start(&self.text, self.nodes[*key].properties)
                    })
                    .unwrap_or(0);
                changes.push((
                    offset..offset,
                    format!(
                        "{}{}{key}: {serialized}\n",
                        if offset > 0 && !self.text[..offset].ends_with('\n') {
                            "\n"
                        } else {
                            ""
                        },
                        " ".repeat(indent)
                    ),
                ));
            }
        } else {
            let mut replacement = self.json(index);
            update_value(&mut replacement, path, value);
            changes.push((
                node.properties..node.span.end,
                serde_json::to_string(&replacement).expect("JSON value"),
            ));
        }
        Ok(())
    }

    fn render_folded_scalars(&self) -> String {
        let mut text = self.text.clone();
        for node in self
            .nodes
            .iter()
            .rev()
            .filter(|node| node.span.start < self.suffix)
        {
            let Kind::Scalar {
                raw: value,
                folded: true,
                ..
            } = &node.kind
            else {
                continue;
            };
            let source = &self.text[node.span.clone()];
            let header_end = line_end(source, 0);
            let header = &source[..header_end];
            let content_indent = source[header_end..]
                .split(['\n', '\r', '\u{85}', '\u{2028}', '\u{2029}'])
                .find(|line| !line.trim().is_empty())
                .map_or(2, |line| line.len() - line.trim_start_matches(' ').len());
            let value_leading =
                value.trim_start_matches(['\n', '\r', '\u{85}', '\u{2028}', '\u{2029}']);
            let indent = content_indent
                .saturating_sub(value_leading.len() - value_leading.trim_start_matches(' ').len());
            let block_allowed = !value.is_empty()
                && !value.ends_with(' ')
                && !value.chars().zip(value.chars().skip(1)).any(|(a, b)| {
                    a == ' ' && matches!(b, '\n' | '\r' | '\u{85}' | '\u{2028}' | '\u{2029}')
                });
            if !block_allowed {
                let mut rendered = format!("\"{}\"", quoted_comment(value));
                if let Some(comment) = header.find('#') {
                    rendered.push(' ');
                    rendered.push_str(
                        header[comment..]
                            .trim_end_matches(['\r', '\n', '\u{85}', '\u{2028}', '\u{2029}']),
                    );
                }
                rendered.push('\n');
                text.replace_range(node.span.clone(), &rendered);
                continue;
            }
            let mut rendered = String::from(">");
            if value.starts_with([' ', '\n', '\r', '\u{85}', '\u{2028}', '\u{2029}']) {
                if let Some(hint) = header[1..]
                    .chars()
                    .take_while(|ch| {
                        !matches!(
                            ch,
                            ' ' | '\t' | '#' | '\r' | '\n' | '\u{85}' | '\u{2028}' | '\u{2029}'
                        )
                    })
                    .find(char::is_ascii_digit)
                {
                    rendered.push(hint);
                }
            }
            let mut tail = value.chars().rev();
            let last = tail.next();
            let is_break =
                |ch: char| matches!(ch, '\n' | '\r' | '\u{85}' | '\u{2028}' | '\u{2029}');
            if !last.is_some_and(is_break) {
                rendered.push('-');
            } else if value.chars().count() == 1 || tail.next().is_some_and(is_break) {
                rendered.push('+');
            }
            if let Some(comment) = header.find('#') {
                rendered.push(' ');
                rendered.push_str(
                    header[comment..]
                        .trim_end_matches(['\r', '\n', '\u{85}', '\u{2028}', '\u{2029}']),
                );
            }
            rendered.push('\n');
            let mut breaks = true;
            let mut leading_spaces = true;
            let initial_content = value.trim_start_matches(is_break);
            for ch in value.chars() {
                if is_break(ch) {
                    // yaml.v3's folded emitter probes the initial content before every LF.
                    if !breaks
                        && !leading_spaces
                        && ch == '\n'
                        && !initial_content.is_empty()
                        && !initial_content.starts_with([' ', '\t'])
                    {
                        rendered.push('\n');
                    }
                    rendered.push(ch);
                    breaks = true;
                } else {
                    if breaks {
                        rendered.extend(std::iter::repeat_n(' ', indent));
                        leading_spaces = matches!(ch, ' ' | '\t');
                    }
                    rendered.push(ch);
                    breaks = false;
                }
            }
            if !rendered.ends_with(['\n', '\r', '\u{85}', '\u{2028}', '\u{2029}']) {
                rendered.push('\n');
            }
            text.replace_range(node.span.clone(), &rendered);
        }
        text
    }
}

fn line_start(text: &str, offset: usize) -> usize {
    text[..offset]
        .rfind(['\r', '\n', '\u{85}', '\u{2028}', '\u{2029}'])
        .map_or(0, |index| {
            index + text[index..].chars().next().expect("line break").len_utf8()
        })
}

fn line_end(text: &str, offset: usize) -> usize {
    let Some(index) = text[offset..].find(['\r', '\n', '\u{85}', '\u{2028}', '\u{2029}']) else {
        return text.len();
    };
    let index = offset + index;
    index
        + if text[index..].starts_with("\r\n") {
            2
        } else {
            text[index..].chars().next().expect("line break").len_utf8()
        }
}

fn update_value(root: &mut Value, path: &[&str], value: Option<&Value>) {
    if path.is_empty() {
        *root = value.cloned().unwrap_or(Value::Null);
        return;
    }
    if !root.is_object() {
        *root = Value::Object(Map::new());
    }
    let object = root.as_object_mut().expect("mapping");
    if path.len() == 1 {
        if let Some(value) = value {
            object.insert(path[0].to_owned(), value.clone());
        } else {
            object.remove(path[0]);
        }
    } else {
        update_value(
            object.entry(path[0]).or_insert(Value::Null),
            &path[1..],
            value,
        );
    }
}

pub(super) fn looks_like_bcrypt(value: &str) -> bool {
    let bytes = value.as_bytes();
    bytes.len() == 60
        && ["$2a$", "$2b$", "$2y$"]
            .iter()
            .any(|prefix| value.starts_with(prefix))
        && bytes[6] == b'$'
        && bytes[7..]
            .iter()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'/'))
        && value[4..6]
            .parse::<u32>()
            .is_ok_and(|cost| (4..=31).contains(&cost))
}

fn quoted_comment(value: &str) -> String {
    use std::{fmt::Write as _, sync::LazyLock};
    static NON_PRINTING: LazyLock<regex::Regex> =
        LazyLock::new(|| regex::Regex::new(r"[\p{C}\p{Z}]").expect("Unicode category regex"));
    let mut result = String::new();
    for ch in value.chars() {
        match ch {
            '\u{7}' => result.push_str("\\a"),
            '\u{8}' => result.push_str("\\b"),
            '\u{c}' => result.push_str("\\f"),
            '\n' => result.push_str("\\n"),
            '\r' => result.push_str("\\r"),
            '\t' => result.push_str("\\t"),
            '\u{b}' => result.push_str("\\v"),
            '\\' => result.push_str("\\\\"),
            '"' => result.push_str("\\\""),
            ' ' => result.push(' '),
            ch if ch.is_ascii_control() => {
                let _ = write!(result, "\\x{:02x}", ch as u32);
            }
            ch => {
                let mut buffer = [0; 4];
                if NON_PRINTING.is_match(ch.encode_utf8(&mut buffer)) {
                    if (ch as u32) <= 0xffff {
                        let _ = write!(result, "\\u{:04x}", ch as u32);
                    } else {
                        let _ = write!(result, "\\U{:08x}", ch as u32);
                    }
                } else {
                    result.push(ch);
                }
            }
        }
    }
    result
}

fn expand_env(value: &str) -> String {
    let mut result = String::new();
    let mut rest = value;
    while let Some(index) = rest.find('$') {
        result.push_str(&rest[..index]);
        rest = &rest[index + 1..];
        let (name, consumed) = if let Some(braced) = rest.strip_prefix('{') {
            if let Some(end) = braced.find('}') {
                (&braced[..end], end + 2)
            } else {
                ("", 1.min(rest.len()))
            }
        } else if rest.starts_with(|ch: char| ch.is_ascii_digit() || "*#$@!?-".contains(ch)) {
            (&rest[..1], 1)
        } else {
            let end = rest
                .find(|ch: char| !ch.is_ascii_alphanumeric() && ch != '_')
                .unwrap_or(rest.len());
            (&rest[..end], end)
        };
        if consumed == 0 {
            result.push('$');
        } else {
            result.push_str(&std::env::var(name).unwrap_or_default());
            rest = &rest[consumed..];
        }
    }
    result.push_str(rest);
    result
}

pub(super) fn encode(text: &str, original: &[u8]) -> Vec<u8> {
    if original.starts_with(&[0xff, 0xfe]) || original.starts_with(&[0xfe, 0xff]) {
        let little = original[0] == 0xff;
        let mut bytes = original[..2].to_vec();
        for unit in text.encode_utf16() {
            bytes.extend_from_slice(&if little {
                unit.to_le_bytes()
            } else {
                unit.to_be_bytes()
            });
        }
        bytes
    } else {
        let mut bytes = if original.starts_with(&[0xef, 0xbb, 0xbf]) {
            vec![0xef, 0xbb, 0xbf]
        } else {
            Vec::new()
        };
        bytes.extend_from_slice(text.as_bytes());
        bytes
    }
}

pub(super) fn strip_auth_indexes(bytes: &[u8]) -> Result<Cow<'_, [u8]>, ConfigError> {
    let stream = Stream::parse(bytes)?;
    stream.first_value()?;
    let Some(providers) = stream.effective(stream.roots[0], &["api-keys"]) else {
        return Ok(Cow::Borrowed(bytes));
    };
    let Kind::Map(providers) = &stream.nodes[providers].kind else {
        return Ok(Cow::Borrowed(bytes));
    };
    let mut changes = Vec::new();
    for (_, groups) in providers {
        let groups = match &stream.nodes[*groups].kind {
            Kind::Seq(groups) => groups.as_slice(),
            Kind::Map(_) => std::slice::from_ref(groups),
            _ => continue,
        };
        for group in groups {
            let Kind::Map(fields) = &stream.nodes[*group].kind else {
                continue;
            };
            for marker in ["auth_index", "auth-index"] {
                if fields
                    .iter()
                    .any(|(key, _)| stream.scalar(*key) == Some(marker))
                {
                    stream.change(*group, &[marker], None, &mut changes)?;
                }
            }
            let Some((_, keys)) = fields
                .iter()
                .find(|(key, _)| stream.scalar(*key) == Some("keys"))
            else {
                continue;
            };
            let Kind::Seq(keys) = &stream.nodes[*keys].kind else {
                continue;
            };
            for key in keys {
                let Kind::Map(fields) = &stream.nodes[*key].kind else {
                    continue;
                };
                for marker in ["auth_index", "auth-index"] {
                    if fields
                        .iter()
                        .any(|(key, _)| stream.scalar(*key) == Some(marker))
                    {
                        stream.change(*key, &[marker], None, &mut changes)?;
                    }
                }
            }
        }
    }
    if changes.is_empty() {
        return Ok(Cow::Borrowed(bytes));
    }
    // Adjacent removed keys in a flow mapping can share their comma range.
    changes.sort_by_key(|(range, _)| range.start);
    let mut merged: Vec<(Range<usize>, String)> = Vec::with_capacity(changes.len());
    for (range, text) in changes {
        if let Some((previous, _)) = merged.last_mut()
            && range.start <= previous.end
        {
            previous.end = previous.end.max(range.end);
        } else {
            merged.push((range, text));
        }
    }
    // Detach unrelated aliases before changing their anchored definition.
    for node in &stream.nodes {
        if let Kind::Alias(target) = node.kind {
            let target_node = &stream.nodes[target];
            if merged.iter().any(|(range, _)| {
                range.start < target_node.span.end && target_node.properties < range.end
            }) && !merged
                .iter()
                .any(|(range, _)| range.start <= node.span.start && node.span.end <= range.end)
            {
                merged.push((
                    node.span.clone(),
                    serde_json::to_string(&stream.json(target)).expect("JSON value"),
                ));
            }
        }
    }
    merged.sort_by_key(|(range, _)| range.start);
    let mut text = stream.text;
    for (range, replacement) in merged.into_iter().rev() {
        text.replace_range(range, &replacement);
    }
    let output = encode(&text, bytes);
    Stream::parse(&output)?.first_value()?;
    validate_save(bytes, &output)?;
    Ok(Cow::Owned(output))
}

pub(super) fn edit(
    bytes: &[u8],
    path: &[String],
    value: Option<&Value>,
    merge: bool,
) -> Result<Vec<u8>, ConfigError> {
    let stream = Stream::parse(bytes)?;
    stream.first_value()?;
    let path: Vec<_> = path.iter().map(String::as_str).collect();
    if value.is_none() && (path.is_empty() || stream.effective(stream.roots[0], &path).is_none()) {
        return Err(ConfigError::InvalidConfig("not_found".into()));
    }
    let text = if merge && value.is_some_and(Value::is_object) {
        let mut text = stream.text;
        for (key, child) in value.and_then(Value::as_object).expect("object") {
            let stream = Stream::from_text(text)?;
            let mut path = path.clone();
            path.push(key);
            text = stream.mutation(&path, Some(child))?;
        }
        text
    } else {
        stream.mutation(&path, value)?
    };
    let output = encode(&text, bytes);
    let updated = Stream::parse(&output)?;
    updated.first_value()?;
    if value.is_none() && updated.effective(updated.roots[0], &path).is_some() {
        return Err(ConfigError::InvalidConfig(
            "cannot remove an inherited setting without editing its source".into(),
        ));
    }
    validate_save(bytes, &output)?;
    Ok(output)
}

pub(super) fn validate_save(original: &[u8], replacement: &[u8]) -> Result<(), ConfigError> {
    if original == replacement {
        return Ok(());
    }
    let original = Stream::parse(original).or_else(|_| Stream::valid_prefix(original));
    let Ok(original) = original else {
        return Ok(());
    };
    let (mut secrets, _) = original.secrets(false)?;
    let updated = Stream::parse(replacement)?;
    let (remaining, exempt) = updated.secrets(false)?;
    secrets.retain(|secret| !remaining.contains(secret));
    if updated.contains(&secrets, exempt) {
        return Err(ConfigError::InvalidConfig(
            "save would leave a plaintext remote management key without its identifying setting"
                .into(),
        ));
    }
    Ok(())
}
pub(super) fn patch_v8(
    mut bytes: Vec<u8>,
    path: &[String],
    before: &Value,
    update: &Value,
) -> Result<Vec<u8>, ConfigError> {
    if let (Some(before), Some(update)) = (before.as_object(), update.as_object()) {
        for (key, value) in update {
            let mut child = path.to_vec();
            child.push(key.clone());
            bytes = patch_v8(
                bytes,
                &child,
                before.get(key).unwrap_or(&Value::Null),
                value,
            )?;
        }
        Ok(bytes)
    } else {
        edit(&bytes, path, Some(update), false)
    }
}

struct V8Layout {
    structs: Vec<(String, String)>,
    children: HashMap<String, HashSet<String>>,
}

static V8_LAYOUT: LazyLock<V8Layout> = LazyLock::new(|| {
    let mut layout = V8Layout {
        structs: Vec::new(),
        children: HashMap::new(),
    };
    fn include_struct(
        layout: &mut V8Layout,
        schema: &Value,
        old: &str,
        current: &str,
        remap: bool,
    ) {
        if schema["kind"] != "struct" || schema["pointer"] == true {
            return;
        }
        let destination;
        let current = if remap && old.contains('.') {
            let candidates: Vec<_> = super::typed::paths("paths")
                .filter_map(|(leaf, target)| {
                    leaf.strip_prefix(&format!("{old}."))
                        .and_then(|suffix| target.strip_suffix(&format!(".{suffix}")))
                })
                .collect();
            destination = candidates
                .first()
                .filter(|first| candidates.iter().all(|candidate| candidate == *first))
                .copied();
            destination.unwrap_or(current)
        } else {
            current
        };
        if remap {
            layout.structs.push((old.to_owned(), current.to_owned()));
        }
        if let Some(fields) = schema["fields"].as_object() {
            for (field, child) in fields {
                let old_child = format!("{old}.{field}");
                let current_child = format!("{current}.{field}");
                if !remap {
                    include_layout_path(&mut layout.children, &current_child);
                }
                include_struct(layout, child, &old_child, &current_child, remap);
            }
        }
    }
    // Struct prefixes from buildV8Paths; leaf mappings remain owned by the pinned field graph.
    for (old, current) in [
        ("tls", "server.tls"),
        ("discovery", "server.discovery"),
        ("kv-store", "server.kv-store"),
        ("remote-management", "management"),
        ("credential-concurrency", "credentials.concurrency"),
        ("credential-in-flight", "credentials.in-flight"),
        ("streaming", "requests.streaming"),
        ("payload", "requests.payload"),
        ("response-compression", "server.response-compression"),
        ("codex", "oauth.providers.codex"),
        (
            "codex-header-defaults",
            "oauth.providers.codex.header-defaults",
        ),
        ("claude", "upstream.claude"),
        ("claude-code", "upstream.claude"),
        ("claude-header-defaults", "upstream.claude.header-defaults"),
        ("antigravity", "oauth.providers.antigravity"),
        ("xai", "upstream.xai"),
        ("devin", "oauth.providers.devin"),
        ("pprof", "observability.pprof"),
    ] {
        include_struct(
            &mut layout,
            &super::typed::SOURCE["schema"]["fields"][old],
            old,
            current,
            true,
        );
    }
    for (old, current) in super::typed::paths("shared") {
        layout.structs.push((old.to_owned(), current.to_owned()));
    }
    for (_, current) in super::typed::paths("paths") {
        include_layout_path(&mut layout.children, current);
    }
    for (_, current) in &layout.structs {
        include_layout_path(&mut layout.children, current);
    }
    for root in [
        "models",
        "config-version",
        "api-keys",
        "plugins",
        "quota-exceeded",
        "client",
    ] {
        include_layout_path(&mut layout.children, root);
    }
    include_layout_path(&mut layout.children, "server.server-id");
    let roots: Vec<_> = layout.children[""].iter().cloned().collect();
    for root in roots {
        include_struct(
            &mut layout,
            &super::typed::SOURCE["schema"]["fields"][&root],
            &root,
            &root,
            false,
        );
    }
    layout
});

pub(crate) fn is_v8_layout(root: &Value) -> bool {
    let Some(fields) = root.as_object() else {
        return false;
    };
    // Startup adds server.server-id even to legacy documents.
    if fields.iter().any(|(key, value)| match key.as_str() {
        "server" => !value
            .as_object()
            .is_some_and(|server| server.len() == 1 && server.contains_key("server-id")),
        "api-keys" => value.is_object(),
        "plugins" | "quota-exceeded" | "routing" | "client" => false,
        _ => V8_LAYOUT.children[""].contains(key),
    }) {
        return true;
    }
    let present = |path: &str| {
        path.split('.')
            .try_fold(root, |node, key| node.get(key))
            .is_some()
    };
    super::typed::paths("paths")
        .chain(super::typed::paths("aliases"))
        .any(|(old, current)| {
            if old.starts_with("providers.") && present(old) {
                return true;
            }
            if old == current {
                return false;
            }
            if let Some(suffix) = current.strip_prefix("routing.") {
                return root["routing"]
                    .get(suffix.split('.').next().unwrap())
                    .is_some();
            }
            present(current)
        })
}

fn include_layout_path(children: &mut HashMap<String, HashSet<String>>, path: &str) {
    let mut parent = String::new();
    for key in path.split('.') {
        children
            .entry(parent.clone())
            .or_default()
            .insert(key.to_owned());
        if !parent.is_empty() {
            parent.push('.');
        }
        parent.push_str(key);
    }
}

fn unknown_v8_fields(value: &Value, path: &[String], out: &mut Vec<(Vec<String>, Value)>) {
    let (Some(fields), Some(allowed)) =
        (value.as_object(), V8_LAYOUT.children.get(&path.join(".")))
    else {
        return;
    };
    for (key, value) in fields {
        let mut child = path.to_vec();
        child.push(key.clone());
        if allowed.contains(key) {
            unknown_v8_fields(value, &child, out);
        } else {
            out.push((child, value.clone()));
        }
    }
}

fn move_layout_path(
    mut stream: Stream,
    old: &str,
    current: &str,
    empty_struct: bool,
) -> Result<Stream, ConfigError> {
    if old == current {
        return Ok(stream);
    }
    let old: Vec<_> = old.split('.').collect();
    let current: Vec<_> = current.split('.').collect();
    let Some(index) = stream.effective(stream.roots[0], &old) else {
        return Ok(stream);
    };
    let value = stream.json(index);
    if old == ["api-keys"] && value.is_object() {
        return Ok(stream);
    }
    if empty_struct && !(value.is_null() || value.as_object().is_some_and(Map::is_empty)) {
        return Ok(stream);
    }
    if stream.effective(stream.roots[0], &current).is_none() {
        let value = if empty_struct {
            Value::Object(Map::new())
        } else {
            value
        };
        stream = Stream::from_text(stream.mutation(&current, Some(&value))?)?;
    }
    Stream::from_text(stream.mutation(&old, None)?)
}

fn preserve_layout_comments(original: &Stream, mut stream: Stream) -> Result<Stream, ConfigError> {
    let mut available = HashMap::<&str, usize>::new();
    for (span, comment) in &stream.comments {
        if span.start < stream.suffix {
            *available.entry(comment).or_default() += 1;
        }
    }
    let mut missing = String::new();
    for (span, comment) in &original.comments {
        if span.start >= original.suffix {
            continue;
        }
        let count = available.entry(comment).or_default();
        if *count > 0 {
            *count -= 1;
        } else {
            missing.push('#');
            missing.push_str(comment);
            missing.push('\n');
        }
    }
    if !missing.is_empty() {
        if stream.suffix > 0 && !stream.text[..stream.suffix].ends_with('\n') {
            missing.insert(0, '\n');
        }
        stream.text.insert_str(stream.suffix, &missing);
        stream = Stream::from_text(stream.text)?;
    }
    Ok(stream)
}

fn expand_layout_aliases(mut stream: Stream) -> Result<Stream, ConfigError> {
    // Only materialize the collections that contain merges or aliases; untouched source stays intact.
    loop {
        let candidate = stream.nodes.iter().enumerate().find(|(_, node)| {
            node.span.start < stream.suffix && matches!(node.kind, Kind::Alias(_))
        }).or_else(|| stream.nodes.iter().enumerate().find(|(_, node)| {
            node.span.start < stream.suffix
                && matches!(&node.kind, Kind::Map(pairs) if pairs.iter().any(|(key, _)| stream.is_merge(*key)))
        }));
        let Some((index, node)) = candidate else {
            return Ok(stream);
        };
        // Block collection spans include the separator before the following sibling.
        let end = node.properties
            + stream.text[node.properties..node.span.end]
                .trim_end_matches([' ', '\t', '\r', '\n', '\u{85}', '\u{2028}', '\u{2029}'])
                .len();
        let range = node.properties..end;
        let replacement = serde_json::to_string(&stream.json(index)).expect("JSON value");
        stream.text.replace_range(range, &replacement);
        stream = Stream::from_text(stream.text)?;
    }
}

pub(super) fn project_v8_layout(bytes: &[u8], path: &[String]) -> Result<Vec<u8>, ConfigError> {
    let original = Stream::parse(bytes)?;
    original.first_value()?;
    let mut stream = expand_layout_aliases(Stream::parse(bytes)?)?;
    let allow = ["codex", "live-media-relay", "allow-private-remote-ips"];
    if let Some(index) = stream.effective(stream.roots[0], &allow) {
        let current = [
            "oauth",
            "providers",
            "codex",
            "live-media-relay",
            "disable-private-remote-ips",
        ];
        if stream.effective(stream.roots[0], &current).is_none()
            && stream
                .effective(
                    stream.roots[0],
                    &["codex", "live-media-relay", "disable-private-remote-ips"],
                )
                .is_none()
        {
            let mut value = stream.json(index);
            super::typed::decode(
                &mut value,
                &serde_json::json!({"kind":"bool"}),
                &Value::Bool(false),
                "allow-private-remote-ips",
            )?;
            stream = Stream::from_text(stream.mutation(
                &current,
                Some(&Value::Bool(!value.as_bool().expect("decoded bool"))),
            )?)?;
        }
        stream = Stream::from_text(stream.mutation(&allow, None)?)?;
    }
    for (old, current) in super::typed::paths("aliases").chain(super::typed::paths("paths")) {
        stream = move_layout_path(stream, old, current, false)?;
    }
    for (old, current) in &V8_LAYOUT.structs {
        stream = move_layout_path(stream, old, current, true)?;
    }
    for (legacy, provider) in super::value::KEY_FAMILIES {
        let Some(index) = stream.effective(stream.roots[0], &[legacy]) else {
            continue;
        };
        if stream
            .effective(stream.roots[0], &["api-keys", provider])
            .is_none()
        {
            let groups = super::value::group_legacy_keys(&stream.json(index), provider);
            stream = Stream::from_text(stream.mutation(&["api-keys", provider], Some(&groups))?)?;
        }
        stream = Stream::from_text(stream.mutation(&[legacy], None)?)?;
    }
    stream = Stream::from_text(stream.mutation(&["config-version"], Some(&Value::from(8)))?)?;
    let mut unknown = Vec::new();
    unknown_v8_fields(&stream.first_value()?, &[], &mut unknown);
    let mut archive = String::new();
    for (section, value) in unknown {
        let line = format!(
            "# {}: {}\n",
            serde_json::to_string(&section.join(".")).expect("JSON key"),
            serde_json::to_string(&value).expect("JSON value")
        );
        for character in line.chars() {
            match character {
                '\u{0085}' => archive.push_str("\\u0085"),
                '\u{2028}' => archive.push_str("\\u2028"),
                '\u{2029}' => archive.push_str("\\u2029"),
                _ => archive.push(character),
            }
        }
        stream = Stream::from_text(stream.mutation(
            &section.iter().map(String::as_str).collect::<Vec<_>>(),
            None,
        )?)?;
    }
    if !archive.is_empty() {
        if stream.suffix > 0 && !stream.text[..stream.suffix].ends_with('\n') {
            archive.insert(0, '\n');
        }
        stream.text.insert_str(stream.suffix, &archive);
        stream = Stream::from_text(stream.text)?;
    }
    let mut stream = preserve_layout_comments(&original, stream)?;
    let requested = path.join(".");
    if !requested.is_empty() {
        for (old, current) in super::typed::paths("aliases").chain(super::typed::paths("shared")) {
            if requested != old
                && !old.starts_with(&format!("{requested}."))
                && !requested.starts_with(&format!("{old}."))
            {
                continue;
            }
            let Some(index) =
                stream.effective(stream.roots[0], &current.split('.').collect::<Vec<_>>())
            else {
                continue;
            };
            let value = stream.json(index);
            if value.as_object().is_some_and(|fields| !fields.is_empty())
                || (value.is_object()
                    && stream
                        .effective(stream.roots[0], &old.split('.').collect::<Vec<_>>())
                        .is_some())
            {
                continue;
            }
            stream = move_layout_path(stream, current, old, false)?;
        }
    }
    Ok(encode(
        &preserve_layout_comments(&original, stream)?.text,
        bytes,
    ))
}

fn normalize_layout_aliases(bytes: &[u8]) -> Result<Vec<u8>, ConfigError> {
    let original = Stream::parse(bytes)?;
    let before = original.first_value()?;
    let mut after = before.clone();
    super::value::normalize_layout_aliases(&mut after);
    fn apply(
        mut stream: Stream,
        before: &Value,
        after: &Value,
        path: &mut Vec<String>,
    ) -> Result<Stream, ConfigError> {
        if before == after {
            return Ok(stream);
        }
        if let (Some(before), Some(after)) = (before.as_object(), after.as_object()) {
            // Add destinations before pruning their sources, including the last root field.
            for (key, next) in after {
                path.push(key.clone());
                stream = if let Some(previous) = before.get(key) {
                    apply(stream, previous, next, path)?
                } else {
                    Stream::from_text(stream.mutation(
                        &path.iter().map(String::as_str).collect::<Vec<_>>(),
                        Some(next),
                    )?)?
                };
                path.pop();
            }
            for key in before.keys().filter(|key| !after.contains_key(*key)) {
                path.push(key.clone());
                stream = Stream::from_text(
                    stream.mutation(&path.iter().map(String::as_str).collect::<Vec<_>>(), None)?,
                )?;
                path.pop();
            }
        } else {
            stream = Stream::from_text(stream.mutation(
                &path.iter().map(String::as_str).collect::<Vec<_>>(),
                Some(after),
            )?)?;
        }
        Ok(stream)
    }
    let updated = apply(Stream::parse(bytes)?, &before, &after, &mut Vec::new())?;
    Ok(encode(
        &preserve_layout_comments(&original, updated)?.text,
        bytes,
    ))
}

fn validate_v8_fields(value: &Value, path: &mut Vec<String>) -> Result<(), ConfigError> {
    let schema = super::typed::source_schema(path);
    if schema.is_some_and(|schema| {
        matches!(
            schema["name"].as_str(),
            Some(
                "PluginInstanceConfig"
                    | "PayloadReplacement"
                    | "PayloadReplaceTarget"
                    | "CodexWebSearchResultCacheConfig"
            )
        )
    }) {
        return Ok(());
    }
    match value {
        Value::Object(fields) => {
            let group = path.len() == 3 && path[0] == "api-keys";
            if let Some(schema) = schema.filter(|schema| schema["kind"] == "struct") {
                let layout_fields = V8_LAYOUT.children.get(&path.join("."));
                for field in fields.keys() {
                    if group && path[1] != "openai-compatibility" {
                        continue;
                    }
                    let field = if group && field == "keys" {
                        "api-key-entries"
                    } else {
                        field.as_str()
                    };
                    if schema["fields"].get(field).is_none()
                        && !layout_fields.is_some_and(|fields| fields.contains(field))
                    {
                        return Err(ConfigError::InvalidConfig(
                            "unknown v8 configuration field".into(),
                        ));
                    }
                }
            }
            for (key, child) in fields {
                path.push(key.clone());
                validate_v8_fields(child, path)?;
                path.pop();
            }
        }
        Value::Array(items) => {
            for (index, child) in items.iter().enumerate() {
                path.push(index.to_string());
                validate_v8_fields(child, path)?;
                path.pop();
            }
        }
        _ => {}
    }
    Ok(())
}

// Convert only flow collections in the first document. Keep scalar spellings, anchors,
// source comments, the original encoding and the remainder of the stream.
pub(super) fn block_collections(bytes: Vec<u8>) -> Result<Vec<u8>, ConfigError> {
    let stream = Stream::parse(&bytes)?;
    let mut changes = Vec::new();
    let mut covered = 0;
    for (index, node) in stream.nodes.iter().enumerate() {
        if node.span.start >= stream.suffix {
            break;
        }
        if node.span.start < covered {
            continue;
        }
        if let Kind::Map(pairs) = &node.kind
            && !node.flow
        {
            for &(key, _) in pairs {
                let key = &stream.nodes[key];
                if let Some(plain) = stream.plain_key(key) {
                    changes.push((key.span.clone(), plain.to_owned()));
                }
            }
        }
        if !stream.block_candidate(index) {
            continue;
        }
        let start = node.span.start;
        let line = &stream.text[line_start(&stream.text, start)..start];
        let prefix = line.trim_end();
        let indent = if prefix.is_empty() || prefix == "-" {
            line.len()
        } else if index == stream.roots[0] {
            0
        } else {
            let mut content = line.trim_start();
            while let Some(rest) = content.strip_prefix("- ") {
                content = rest.trim_start();
            }
            line.len() - content.len() + 2
        };
        let mut replacement = String::new();
        let mut begin = start;
        if !prefix.is_empty() && prefix != "-" {
            begin -= line.len() - prefix.len();
            replacement.push('\n');
            replacement.extend(std::iter::repeat_n(' ', indent));
        }
        stream.write_block(index, indent, &mut replacement);
        changes.push((begin..node.span.end, replacement));
        covered = node.span.end;
    }
    if changes.is_empty() {
        return Ok(bytes);
    }
    changes.sort_by_key(|(range, _)| range.start);
    let mut text = String::with_capacity(stream.text.len());
    let mut offset = 0;
    for (span, replacement) in changes {
        text.push_str(&stream.text[offset..span.start]);
        text.push_str(&replacement);
        offset = span.end;
    }
    text.push_str(&stream.text[offset..]);
    let result = preserve_layout_comments(&stream, Stream::from_text(text)?)?;
    if result.first_value()? != stream.first_value()? {
        return Err(invalid(
            "collection formatting changed configuration values",
        ));
    }
    Ok(encode(&result.text, &bytes))
}

impl Stream {
    fn plain_key<'a>(&'a self, node: &'a Node) -> Option<&'a str> {
        let Kind::Scalar { value, .. } = &node.kind else {
            return None;
        };
        (self.text[node.span.clone()].starts_with('"')
            && value.starts_with(|ch: char| ch.is_ascii_alphabetic() || ch == '_')
            && value
                .bytes()
                .all(|ch| ch.is_ascii_alphanumeric() || b"_-./".contains(&ch))
            && !matches!(
                value.to_ascii_lowercase().as_str(),
                "true" | "false" | "null" | "yes" | "no" | "on" | "off"
            ))
        .then_some(value)
    }

    fn block_candidate(&self, index: usize) -> bool {
        let node = &self.nodes[index];
        node.flow
            && match &node.kind {
                Kind::Map(pairs) => !pairs.is_empty(),
                Kind::Seq(items) => !items.is_empty(),
                _ => false,
            }
    }

    fn write_block(&self, index: usize, indent: usize, out: &mut String) {
        let node = &self.nodes[index];
        let (pairs, items): (&[(usize, usize)], &[usize]) = match &node.kind {
            Kind::Map(pairs) => (pairs, &[]),
            Kind::Seq(items) => (&[], items),
            _ => unreachable!(),
        };
        let entries = pairs
            .iter()
            .map(|&(key, child)| (Some(key), child))
            .chain(items.iter().map(|&child| (None, child)));
        for (pos, (key, child)) in entries.enumerate() {
            if pos != 0 {
                out.push('\n');
                out.extend(std::iter::repeat_n(' ', indent));
            }
            if let Some(key) = key {
                let key = &self.nodes[key];
                out.push_str(
                    self.plain_key(key)
                        .unwrap_or(&self.text[key.properties..key.span.end]),
                );
                out.push(':');
            } else {
                out.push('-');
            }
            let item = &self.nodes[child];
            if self.block_candidate(child) {
                let properties = self.text[item.properties..item.span.start].trim();
                if !properties.is_empty() {
                    out.push(' ');
                    out.push_str(properties);
                }
                if key.is_some() || !properties.is_empty() {
                    out.push('\n');
                    out.extend(std::iter::repeat_n(' ', indent + 2));
                } else {
                    out.push(' ');
                }
                self.write_block(child, indent + 2, out);
            } else {
                out.push(' ');
                out.push_str(&self.text[item.properties..item.span.end]);
            }
        }
    }
}

pub(super) fn prepare_v8_management(bytes: &[u8]) -> Result<Vec<u8>, ConfigError> {
    let bytes = normalize_layout_aliases(bytes)?;
    let bytes = strip_auth_indexes(&bytes)?.into_owned();
    let bytes = ensure_management_server_id(&bytes)
        .map_err(|error| ConfigError::InvalidRuntime(error.to_string()))?;
    super::Config::parse_yaml(&bytes)
        .map_err(|error| ConfigError::InvalidRuntime(error.to_string()))?;
    let stream = Stream::parse(&bytes)?;
    let value = stream.first_value()?;
    let mut unknown = Vec::new();
    unknown_v8_fields(&value, &[], &mut unknown);
    if !unknown.is_empty() {
        return Err(ConfigError::InvalidConfig(
            "unknown v8 configuration field".into(),
        ));
    }
    for (old, _) in super::typed::paths("paths").chain(super::typed::paths("aliases")) {
        if let Some(index) = stream.effective(stream.roots[0], &old.split('.').collect::<Vec<_>>())
            && !(old == "api-keys" && matches!(stream.nodes[index].kind, Kind::Map(_)))
        {
            return Err(ConfigError::InvalidConfig(
                "legacy configuration field is not accepted by v8".into(),
            ));
        }
    }
    if let Some(groups) = value.get("api-keys").and_then(Value::as_object)
        && groups.keys().any(|provider| {
            !super::value::KEY_FAMILIES
                .iter()
                .any(|(_, known)| provider.as_str() == *known)
        })
    {
        return Err(ConfigError::InvalidConfig(
            "unknown API-key provider".into(),
        ));
    }
    validate_v8_fields(&value, &mut Vec::new())?;
    let text = stream.mutation(&["config-version"], Some(&Value::from(8)))?;
    let bytes = encode(&text, &bytes);
    Stream::parse(&bytes)?
        .first_runtime_value()
        .map_err(|error| ConfigError::InvalidRuntime(error.to_string()))?;
    block_collections(bytes)
}

pub(super) fn validate_v8_save(original: &[u8], replacement: &[u8]) -> Result<(), ConfigError> {
    validate_save(original, replacement)?;
    let original = Stream::parse(original)?;
    let (secrets, _) = original.secrets(false)?;
    let updated = Stream::parse(replacement)?;
    let comments = updated
        .comments
        .iter()
        .map(|(_, comment)| format!("#{comment}\n"))
        .collect::<String>();
    if Stream::from_text(comments)?.contains(&secrets, HashSet::new()) {
        return Err(ConfigError::InvalidConfig(
            "save would retain a plaintext management key in archived comments".into(),
        ));
    }
    Ok(())
}

pub(super) fn project_server_id(
    bytes: &[u8],
    fallback: &str,
) -> Result<(Vec<u8>, String), ConfigError> {
    let stream = Stream::parse(bytes)?;
    stream.first_value()?;
    let id = configured_server_id(&stream)?;
    let id = if id.is_empty() {
        fallback.to_owned()
    } else {
        id
    };
    if id.is_empty()
        || stream
            .effective(stream.roots[0], &["server", "server-id"])
            .is_some_and(|index| matches!(&stream.nodes[index].kind, Kind::Scalar { value, string: true, .. } if value == &id))
    {
        return Ok((bytes.to_vec(), id));
    }
    let text = stream.mutation(&["server", "server-id"], Some(&Value::String(id.clone())))?;
    Ok((encode(&text, bytes), id))
}

pub(super) fn ensure_management_server_id(bytes: &[u8]) -> Result<Vec<u8>, ConfigError> {
    let stream = Stream::parse(bytes)?;
    stream.first_value()?;
    if let Some(server) = stream.effective(stream.roots[0], &["server"])
        && !matches!(
            stream.nodes[server].kind,
            Kind::Map(_) | Kind::Scalar { null: true, .. }
        )
    {
        return Err(ConfigError::InvalidConfig(
            "server must be a mapping".into(),
        ));
    }
    let id = configured_server_id(&stream).unwrap_or_default();
    let id = if id.is_empty() {
        uuid::Uuid::new_v4().to_string()
    } else {
        id
    };
    let text = stream.mutation(&["server", "server-id"], Some(&Value::String(id)))?;
    Ok(encode(&text, bytes))
}

fn configured_server_id(stream: &Stream) -> Result<String, ConfigError> {
    let Some(index) = stream.effective(stream.roots[0], &["server", "server-id"]) else {
        return Ok(String::new());
    };
    let value = match &stream.nodes[index].kind {
        Kind::Scalar { null: true, .. } => return Ok(String::new()),
        Kind::Scalar {
            value,
            string: true,
            ..
        } => value.trim(),
        _ => {
            return Err(ConfigError::InvalidConfig(
                "server.server-id must be a UUID string".into(),
            ));
        }
    };
    if value.is_empty() {
        return Ok(String::new());
    }
    match uuid::Uuid::parse_str(value) {
        Ok(id) if value.len() == 36 && !id.is_nil() => Ok(id.to_string()),
        _ => Err(ConfigError::InvalidConfig(
            "server.server-id must be a nonzero hyphenated UUID".into(),
        )),
    }
}

pub(super) fn prepare_upload(bytes: &[u8]) -> Result<Vec<u8>, ConfigError> {
    prepare_upload_optional(bytes, false)?.ok_or(ConfigError::Empty)
}

pub(super) fn prepare_upload_optional(
    bytes: &[u8],
    optional: bool,
) -> Result<Option<Vec<u8>>, ConfigError> {
    prepare_startup_optional(bytes, optional, true, None)
        .map(|prepared| prepared.map(|prepared| prepared.bytes))
}

pub(super) struct PreparedStartup {
    pub bytes: Vec<u8>,
    pub config: super::Config,
    pub generated_id: Option<String>,
}

pub(super) fn prepare_startup_optional(
    bytes: &[u8],
    optional: bool,
    for_upload: bool,
    fallback_id: Option<&str>,
) -> Result<Option<PreparedStartup>, ConfigError> {
    let decoded = Stream::parse(bytes).and_then(|stream| {
        let value = super::value::startup_value(stream.first_runtime_value()?)?;
        Ok((stream, value))
    });
    let (stream, mut value) = match decoded {
        Ok(decoded) => decoded,
        Err(_) if optional => return Ok(None),
        Err(error) => return Err(error),
    };
    super::validation::validate_runtime(&mut value)?;
    super::validation::resolve_plugins(&mut value)?;
    let original = stream.secrets(true);
    let root = stream.roots[0];
    let id = configured_server_id(&stream)?;
    let generated = id.is_empty();
    let id = if generated {
        fallback_id
            .map(str::to_owned)
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string())
    } else {
        id
    };
    let section = if stream
        .effective(root, &["management", "secret-key"])
        .is_some()
    {
        "management"
    } else {
        "remote-management"
    };
    let mut secret =
        stream
            .effective(root, &[section, "secret-key"])
            .and_then(|index| match &stream.nodes[index].kind {
                Kind::Scalar {
                    null: false, value, ..
                } => Some(Value::String(value.clone())),
                _ => None,
            });
    let mut text = stream.text.clone();
    if let Some(plaintext) = secret
        .as_ref()
        .and_then(Value::as_str)
        .filter(|secret| !secret.is_empty() && !looks_like_bcrypt(secret))
    {
        if plaintext.len() > 72 {
            return Err(ConfigError::InvalidConfig(
                "remote management key exceeds bcrypt's 72-byte limit".into(),
            ));
        }
        let hashed = bcrypt::hash_with_result(plaintext, 10)
            .map_err(|_| ConfigError::InvalidConfig("could not hash remote management key".into()))?
            .format_for_version(bcrypt::Version::TwoA);
        secret = Some(Value::String(hashed));
        text = Stream::from_text(text)?.mutation(&[section, "secret-key"], secret.as_ref())?;
    }
    let current = Stream::from_text(text)?;
    if current
        .effective(current.roots[0], &["server", "server-id"])
        .and_then(|index| current.scalar(index))
        != Some(id.as_str())
    {
        text = current.mutation(&["server", "server-id"], Some(&Value::String(id.clone())))?;
    } else {
        text = current.text;
    }
    text = remove_conflicts(text)?;
    if text != stream.text {
        text = Stream::from_text(text)?.render_folded_scalars();
    }
    let prepared = Stream::from_text(text)?;
    if prepared.roots.len() != stream.roots.len()
        || prepared
            .effective(prepared.roots[0], &["server", "server-id"])
            .and_then(|index| prepared.scalar(index))
            != Some(id.as_str())
        || secret
            .as_ref()
            .and_then(Value::as_str)
            .is_some_and(|secret| {
                prepared
                    .effective(prepared.roots[0], &[section, "secret-key"])
                    .and_then(|index| prepared.scalar(index))
                    != Some(secret)
            })
    {
        return Err(ConfigError::InvalidConfig(
            "rewritten config does not contain the expected startup settings".into(),
        ));
    }
    if let Err(error) = original.and_then(|(original, _)| prepared.verify(&original)) {
        if for_upload {
            return Err(error);
        }
        let text = stream.mutation(&["server", "server-id"], Some(&Value::String(id.clone())))?;
        let bytes = encode(&text, bytes);
        let config = super::Config::parse_yaml(&bytes)?;
        return Ok(Some(PreparedStartup {
            bytes,
            config,
            generated_id: generated.then_some(id),
        }));
    }
    let bytes = encode(&prepared.text, bytes);
    let config = super::Config::parse_yaml(&bytes)?;
    Ok(Some(PreparedStartup {
        bytes,
        config,
        generated_id: generated.then_some(id),
    }))
}

fn remove_conflicts(text: String) -> Result<String, ConfigError> {
    let stream = Stream::from_text(text)?;
    let mut conflicts = Vec::new();
    for (old, current) in super::typed::paths("paths").chain(super::typed::paths("aliases")) {
        conflicting_paths(
            &stream,
            stream.roots[0],
            &old.split('.').collect::<Vec<_>>(),
            &current.split('.').collect::<Vec<_>>(),
            &mut conflicts,
        );
    }
    conflicts.sort();
    conflicts.dedup();
    let mut text = stream.text;
    for path in conflicts {
        text = Stream::from_text(text)?
            .mutation(&path.iter().map(String::as_str).collect::<Vec<_>>(), None)?;
    }
    Ok(text)
}

fn conflicting_paths(
    stream: &Stream,
    root: usize,
    old: &[&str],
    current: &[&str],
    out: &mut Vec<Vec<String>>,
) {
    let Some(legacy) = stream.effective(root, old) else {
        return;
    };
    let Some(new) = stream.effective(root, current) else {
        return;
    };
    if let Kind::Map(pairs) = &stream.nodes[legacy].kind {
        if pairs.is_empty() {
            out.push(old.iter().map(|key| (*key).to_owned()).collect());
        }
        for (key, _) in pairs {
            if stream.is_merge(*key) {
                continue;
            }
            let Some(key) = stream.scalar(*key) else {
                continue;
            };
            let mut old = old.to_vec();
            old.push(key);
            let mut current = current.to_vec();
            current.push(key);
            conflicting_paths(stream, root, &old, &current, out);
        }
    } else if !matches!(stream.nodes[new].kind, Kind::Alias(_)) {
        out.push(old.iter().map(|key| (*key).to_owned()).collect());
    }
}
