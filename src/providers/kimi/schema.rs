// CLIProxyAPI internal/util/gemini_schema.go InlineLocalRefs (MIT, pinned revision).
use serde_json::{Map, Value, json};
const BUDGET: usize = 256 * 1024;
const MAX_DESCRIPTION: usize = 512;
fn literal(key: &str) -> bool {
    matches!(key, "default" | "example" | "examples" | "const" | "enum")
}
fn names(key: &str) -> bool {
    matches!(
        key,
        "properties"
            | "patternProperties"
            | "dependentSchemas"
            | "dependencies"
            | "$defs"
            | "definitions"
    )
}
fn encoded_size(value: &Value) -> usize {
    fn string_size(value: &str) -> usize {
        2 + value
            .chars()
            .map(|c| match c {
                '\n' | '\r' | '\t' | '"' | '\\' => 2,
                '\u{0000}'..='\u{001f}' | '<' | '>' | '&' | '\u{2028}' | '\u{2029}' => 6,
                _ => c.len_utf8(),
            })
            .sum::<usize>()
    }
    match value {
        Value::Null => 4,
        Value::Bool(_) => 5,
        Value::Number(n) => n.as_str().len(),
        Value::String(s) => string_size(s),
        Value::Array(items) => 2 + items.iter().map(|v| encoded_size(v) + 1).sum::<usize>(),
        Value::Object(object) => {
            2 + object
                .iter()
                .map(|(k, v)| string_size(k) + 1 + encoded_size(v) + 1)
                .sum::<usize>()
        }
    }
}
fn entry(
    root: &Value,
    key: &str,
    value: &Value,
    active: &mut Vec<String>,
    budget: &mut usize,
) -> Value {
    if literal(key) {
        return value.clone();
    }
    if names(key) {
        if let Some(object) = value.as_object() {
            return Value::Object(
                object
                    .iter()
                    .map(|(key, value)| (key.clone(), resolve(root, value, active, budget)))
                    .collect(),
            );
        }
    }
    resolve(root, value, active, budget)
}
fn merge(mut target: Map<String, Value>, mut siblings: Map<String, Value>) -> Value {
    let conflict = !siblings.is_empty()
        && (target
            .get("unevaluatedProperties")
            .is_some_and(|v| !v.is_null())
            || target.get("unevaluatedItems").is_some_and(|v| !v.is_null()))
        || [
            ("additionalProperties", "properties"),
            ("additionalProperties", "patternProperties"),
            ("additionalProperties", "additionalProperties"),
            ("items", "prefixItems"),
            ("contains", "contains"),
            ("contains", "minContains"),
            ("contains", "maxContains"),
        ]
        .iter()
        .any(|(a, b)| {
            let present = |object: &Map<String, Value>, key: &str| {
                object.get(key).is_some_and(|v| !v.is_null())
            };
            present(&target, a) && present(&siblings, b)
                || present(&siblings, a) && present(&target, b)
        })
        || siblings.iter().any(|(key, value)| {
            !matches!(
                key.as_str(),
                "title"
                    | "description"
                    | "default"
                    | "example"
                    | "examples"
                    | "$comment"
                    | "deprecated"
                    | "readOnly"
                    | "writeOnly"
            ) && target.get(key).is_some_and(|v| v != value)
        });
    if conflict {
        let mut branches = vec![Value::Object(target)];
        if let Some(Value::Array(existing)) = siblings.remove("allOf") {
            branches.extend(existing);
        }
        siblings.insert("allOf".into(), json!(branches));
        Value::Object(siblings)
    } else {
        target.extend(siblings);
        Value::Object(target)
    }
}
fn fallback(
    root: &Value,
    node: &Map<String, Value>,
    target: &Value,
    reference: &str,
    active: &mut Vec<String>,
    budget: &mut usize,
) -> Value {
    let mut out = Map::new();
    for key in ["type", "nullable", "description"] {
        if let Some(value) = target.get(key) {
            if key == "description" && value.as_str().is_some_and(|s| s.len() > MAX_DESCRIPTION) {
                continue;
            }
            out.insert(key.into(), value.clone());
        }
    }
    for (key, value) in node {
        if key != "$ref" {
            out.insert(key.clone(), value.clone());
        }
    }
    let name = reference
        .rsplit('/')
        .next()
        .unwrap_or(reference)
        .replace("~1", "/")
        .replace("~0", "~");
    let hint = format!("See: {name}");
    let mut description = out
        .get("description")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    if description.is_empty() {
        description = hint.clone();
    } else if description != hint
        && !description.starts_with(&format!("{hint} ("))
        && !description.contains(&format!("({hint})"))
    {
        description = format!("{description} ({hint})");
    }
    if !node.contains_key("description") {
        if let Some(value) = target.get("description").filter(|v| {
            v.as_str()
                .is_some_and(|s| !s.is_empty() && s.len() <= MAX_DESCRIPTION)
        }) {
            let cost = encoded_size(value);
            if cost > *budget {
                description = hint;
            } else {
                *budget -= cost;
            }
        }
    }
    out.insert("description".into(), json!(description));
    for (key, value) in node {
        if key != "$ref" && key != "description" {
            out.insert(key.clone(), entry(root, key, value, active, budget));
        }
    }
    Value::Object(out)
}
fn resolve(root: &Value, value: &Value, active: &mut Vec<String>, budget: &mut usize) -> Value {
    match value {
        Value::Array(items) => json!(
            items
                .iter()
                .map(|v| resolve(root, v, active, budget))
                .collect::<Vec<_>>()
        ),
        Value::Object(node) => {
            if let Some(reference) = node
                .get("$ref")
                .and_then(Value::as_str)
                .filter(|s| s.starts_with("#/"))
            {
                if let Some(target) = root.pointer(&reference[1..]) {
                    let size = encoded_size(target);
                    if active.iter().any(|s| s == reference) || size > *budget {
                        return fallback(root, node, target, reference, active, budget);
                    }
                    *budget -= size;
                    active.push(reference.into());
                    let resolved = resolve(root, target, active, budget);
                    active.pop();
                    if let Value::Object(target) = resolved {
                        let siblings = node
                            .iter()
                            .filter(|(key, _)| key.as_str() != "$ref")
                            .map(|(key, value)| {
                                (key.clone(), entry(root, key, value, active, budget))
                            })
                            .collect();
                        return merge(target, siblings);
                    }
                }
            }
            Value::Object(
                node.iter()
                    .map(|(key, value)| (key.clone(), entry(root, key, value, active, budget)))
                    .collect(),
            )
        }
        _ => value.clone(),
    }
}
pub(super) fn inline(root: &Value) -> Value {
    let mut budget = BUDGET;
    let mut active = Vec::new();
    let Some(object) = root.as_object() else {
        return resolve(root, root, &mut active, &mut budget);
    };
    let mut out = Map::new();
    for (key, value) in object {
        if matches!(key.as_str(), "$defs" | "definitions") {
            continue;
        }
        out.insert(
            key.clone(),
            if key == "$ref" {
                value.clone()
            } else {
                entry(root, key, value, &mut active, &mut budget)
            },
        );
    }
    if let Some(reference) = object
        .get("$ref")
        .and_then(Value::as_str)
        .filter(|s| s.starts_with("#/"))
    {
        if let Some(target) = root.pointer(&reference[1..]) {
            let size = encoded_size(target);
            if size <= budget {
                budget -= size;
                active.push(reference.into());
                let resolved = resolve(root, target, &mut active, &mut budget);
                active.pop();
                if let Value::Object(target) = resolved {
                    out.remove("$ref");
                    out.remove("$schema");
                    out = merge(target, out).as_object().unwrap().clone();
                    if let Some(dialect) = object.get("$schema") {
                        out.insert("$schema".into(), dialect.clone());
                    }
                } else {
                    out = fallback(root, &out, target, reference, &mut active, &mut budget)
                        .as_object()
                        .unwrap()
                        .clone();
                }
            } else {
                out = fallback(root, &out, target, reference, &mut active, &mut budget)
                    .as_object()
                    .unwrap()
                    .clone();
            }
            out.remove("$ref");
        }
    }
    for key in ["$defs", "definitions"] {
        if let Some(value) = object.get(key) {
            out.insert(
                key.into(),
                entry(root, key, value, &mut active, &mut budget),
            );
        }
    }
    Value::Object(out)
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn cycles_literals_and_conjunctive_siblings() {
        let value = json!({"$defs":{"n":{"type":"object","properties":{"child":{"$ref":"#/$defs/n"}}}},"properties":{"x":{"$ref":"#/$defs/n","type":"string"},"literal":{"default":{"$ref":"#/$defs/n"}}}});
        let result = inline(&value);
        assert_eq!(result["properties"]["x"]["type"], "string");
        assert_eq!(
            result["properties"]["x"]["allOf"][0]["properties"]["child"]["description"],
            "See: n"
        );
        assert_eq!(
            result["properties"]["literal"]["default"]["$ref"],
            "#/$defs/n"
        );
    }
}
