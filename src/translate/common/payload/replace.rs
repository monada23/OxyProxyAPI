use super::{full, path};
use regex::Regex;
use serde_json::Value;
use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
    sync::{Arc, LazyLock, RwLock},
};

static REGEXES: LazyLock<RwLock<HashMap<String, Arc<Regex>>>> =
    LazyLock::new(|| RwLock::new(HashMap::new()));

enum Step<'a> {
    Literal(&'a str, &'a str),
    Regex(Arc<Regex>, &'a str),
}

fn compile(pattern: &str) -> Option<Arc<Regex>> {
    if let Some(regex) = REGEXES
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .get(pattern)
    {
        return Some(regex.clone());
    }
    let mut normalized = String::with_capacity(pattern.len());
    let mut chars = pattern.chars();
    let mut in_class = false;
    while let Some(ch) = chars.next() {
        if ch == '\\' {
            let escaped = chars.next()?;
            let translated = match escaped {
                'w' => Some("[A-Za-z0-9_]"),
                'W' => Some("[^A-Za-z0-9_]"),
                'd' => Some("[0-9]"),
                'D' => Some("[^0-9]"),
                's' => Some("[\\t\\n\\f\\r ]"),
                'S' => Some("[^\\t\\n\\f\\r ]"),
                'b' if !in_class => Some("(?-u:\\b)"),
                'B' if !in_class => Some("(?-u:\\B)"),
                'b' | 'B' => return None,
                _ => None,
            };
            if let Some(value) = translated {
                normalized.push_str(value);
            } else {
                normalized.push('\\');
                normalized.push(escaped);
            }
        } else {
            if ch == '[' {
                in_class = true;
            } else if ch == ']' {
                in_class = false;
            }
            normalized.push(ch);
        }
    }
    let regex = Arc::new(Regex::new(&normalized).ok()?);
    let mut cache = REGEXES.write().unwrap_or_else(|e| e.into_inner());
    if cache.len() < 512 {
        cache.entry(pattern.into()).or_insert_with(|| regex.clone());
    }
    Some(regex)
}

pub fn apply(body: &mut Value, rule: &Value, protocol: &str, root: &str) -> Vec<String> {
    let Some(target) = rule.get("target") else {
        return Vec::new();
    };
    let Some(replacements) = rule
        .get("replacements")
        .and_then(Value::as_array)
        .filter(|v| !v.is_empty())
    else {
        return Vec::new();
    };
    let mut steps = Vec::with_capacity(replacements.len());
    for replacement in replacements {
        let Some(map) = replacement.as_object() else {
            return Vec::new();
        };
        if map.len() == 1 {
            let (from, to) = map.iter().next().unwrap();
            let Some(to) = to.as_str().filter(|_| !from.is_empty()) else {
                return Vec::new();
            };
            steps.push(Step::Literal(from, to));
        } else if map.len() == 2 {
            let (Some(pattern), Some(replacement)) = (
                map.get("pattern").and_then(Value::as_str),
                map.get("replacement").and_then(Value::as_str),
            ) else {
                return Vec::new();
            };
            if !pattern.is_empty() {
                if let Some(regex) = compile(pattern) {
                    steps.push(Step::Regex(regex, replacement));
                }
            }
        } else {
            return Vec::new();
        }
    }
    let mut paths = Vec::new();
    if let Some(configured) = target.get("paths") {
        let Some(configured) = configured.as_array().filter(|v| !v.is_empty()) else {
            return Vec::new();
        };
        if target
            .get("role")
            .and_then(Value::as_str)
            .is_some_and(|s| !s.is_empty())
            || target.get("all").and_then(Value::as_bool) == Some(true)
            || target
                .get("positions")
                .and_then(Value::as_array)
                .is_some_and(|v| !v.is_empty())
        {
            return Vec::new();
        }
        for value in configured {
            let Some(value) = value.as_str().filter(|v| !v.trim().is_empty()) else {
                return Vec::new();
            };
            paths.extend(path::resolve(body, &full(root, value), true));
        }
    } else {
        let Some(role) = target
            .get("role")
            .and_then(Value::as_str)
            .filter(|v| matches!(*v, "system" | "developer" | "user"))
        else {
            return Vec::new();
        };
        let all = target.get("all").and_then(Value::as_bool) == Some(true);
        let positions = target.get("positions").and_then(Value::as_array);
        if all && positions.is_some_and(|v| !v.is_empty())
            || !all && positions.is_none_or(Vec::is_empty)
        {
            return Vec::new();
        }
        if positions.is_some_and(|v| v.iter().any(|v| v.as_u64().is_none_or(|v| v == 0))) {
            return Vec::new();
        }
        let selected = |position: u64| {
            all || positions
                .is_some_and(|values| values.iter().any(|v| v.as_u64() == Some(position)))
        };
        let protocol = protocol.trim().to_lowercase();
        let gemini = matches!(protocol.as_str(), "gemini" | "antigravity");
        let responses = matches!(
            protocol.as_str(),
            "codex" | "responses" | "response" | "openai-response" | "openai-responses" | "meta"
        );
        let (array, system) = if gemini {
            (
                "contents",
                Some(
                    if path::get(body, &full(root, "systemInstruction")).is_some() {
                        "systemInstruction"
                    } else {
                        "system_instruction"
                    },
                ),
            )
        } else if responses {
            ("input", Some("instructions"))
        } else if protocol == "claude" {
            ("messages", Some("system"))
        } else if protocol == "openai" {
            ("messages", None)
        } else {
            return Vec::new();
        };
        let mut position = 0;
        if let Some(system) = system.filter(|_| role == "system") {
            let location = full(root, system);
            if let Some(system) = path::get(body, &location) {
                position += 1;
                if selected(position) {
                    if gemini {
                        collect_parts(&system, &location, &mut paths);
                    } else {
                        collect_content(&system, &location, responses, &mut paths);
                    }
                }
            }
        }
        let location = full(root, array);
        if let Some(array) = path::get(body, &location) {
            if array.is_string() && responses {
                if role == "user" && selected(1) {
                    paths.push(location);
                }
            } else if let Some(messages) = array.as_array() {
                for (index, message) in messages.iter().enumerate() {
                    if message.get("role").and_then(Value::as_str) != Some(role)
                        || (responses && message.get("type").is_some_and(|v| v != "message"))
                    {
                        continue;
                    }
                    position += 1;
                    if !selected(position) {
                        continue;
                    }
                    if gemini {
                        collect_parts(message, &format!("{location}.{index}"), &mut paths);
                    } else if let Some(content) = message.get("content") {
                        collect_content(
                            content,
                            &format!("{location}.{index}.content"),
                            responses,
                            &mut paths,
                        );
                    }
                }
            }
        }
    }
    let mut seen = HashSet::new();
    let mut changes = Vec::new();
    for location in paths {
        if !seen.insert(location.clone()) {
            continue;
        }
        if let Some(value) = path::get(body, &location) {
            if let Some(text) = value.as_str() {
                let mut result = Cow::Borrowed(text);
                for step in &steps {
                    match step {
                        Step::Literal(from, to) => {
                            if result.contains(from) {
                                result = Cow::Owned(result.replace(from, to));
                            }
                        }
                        Step::Regex(regex, replacement) => {
                            if let Cow::Owned(updated) = regex.replace_all(&result, *replacement) {
                                result = Cow::Owned(updated);
                            }
                        }
                    }
                }
                if result != text {
                    changes.push((location, result.into_owned()));
                }
            }
        }
    }
    let mut modified = Vec::with_capacity(changes.len());
    for (location, text) in changes {
        if path::write(body, &location, Some(Value::from(text))).unwrap_or(false) {
            modified.push(location);
        }
    }
    modified
}

fn collect_content(content: &Value, location: &str, responses: bool, paths: &mut Vec<String>) {
    if content.is_string() {
        paths.push(location.into());
    } else if let Some(blocks) = content.as_array() {
        for (index, block) in blocks.iter().enumerate() {
            if block.get("thought").and_then(Value::as_bool) == Some(true) {
                continue;
            }
            if block
                .get("type")
                .and_then(Value::as_str)
                .is_some_and(|kind| kind == "text" || (responses && kind == "input_text"))
                && block.get("text").is_some_and(Value::is_string)
            {
                paths.push(format!("{location}.{index}.text"));
            }
        }
    }
}

fn collect_parts(message: &Value, location: &str, paths: &mut Vec<String>) {
    if let Some(parts) = message.get("parts").and_then(Value::as_array) {
        for (index, part) in parts.iter().enumerate() {
            if part.get("thought").and_then(Value::as_bool) != Some(true)
                && part.get("functionCall").is_none()
                && part.get("functionResponse").is_none()
                && part.get("text").is_some_and(Value::is_string)
            {
                paths.push(format!("{location}.parts.{index}.text"));
            }
        }
    }
}
