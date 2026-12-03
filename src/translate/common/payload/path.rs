use serde_json::Value;
use std::borrow::Cow;

pub fn split<'a>(path: &'a str, delimiter: &str) -> Vec<&'a str> {
    let mut out = Vec::new();
    let (mut start, mut depth, mut quote, mut escaped) = (0, 0i32, 0u8, false);
    let bytes = path.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let ch = bytes[i];
        if escaped {
            escaped = false;
            i += 1;
            continue;
        }
        if ch == b'\\' {
            escaped = true;
            i += 1;
            continue;
        }
        if quote != 0 {
            if ch == quote {
                quote = 0;
            }
            i += 1;
            continue;
        }
        if ch == b'"' || ch == b'\'' {
            quote = ch;
        } else if matches!(ch, b'(' | b'[' | b'{') {
            depth += 1;
        } else if matches!(ch, b')' | b']' | b'}') {
            depth -= 1;
        } else if depth == 0 && bytes[i..].starts_with(delimiter.as_bytes()) {
            out.push(&path[start..i]);
            i += delimiter.len();
            start = i;
            continue;
        }
        i += 1;
    }
    out.push(&path[start..]);
    out
}

pub fn glob(pattern: &str, text: &str, query: bool) -> bool {
    let (p, s) = (pattern.as_bytes(), text.as_bytes());
    let (mut pi, mut si, mut star, mut retry) = (0, 0, None, 0);
    while si < s.len() {
        if pi < p.len() && p[pi] == b'*' {
            star = Some(pi + 1);
            retry = si;
            pi += 1;
            continue;
        }
        let escape = query && pi + 1 < p.len() && p[pi] == b'\\';
        let at = pi + usize::from(escape);
        if at < p.len() && p[at] == s[si] {
            pi = at + 1;
            si += 1;
            continue;
        }
        if query && !escape && pi < p.len() && p[pi] == b'?' {
            si += text[si..].chars().next().unwrap().len_utf8();
            pi += 1;
            continue;
        }
        if let Some(next) = star {
            if retry == s.len() {
                return false;
            }
            retry += text[retry..].chars().next().unwrap().len_utf8();
            si = retry;
            pi = next;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == b'*' {
        pi += 1;
    }
    pi == p.len()
}

fn key(part: &str) -> Cow<'_, str> {
    if !part.contains('\\') {
        return Cow::Borrowed(part);
    }
    let mut chars = part.chars();
    let mut result = String::with_capacity(part.len());
    while let Some(ch) = chars.next() {
        if ch == '\\' {
            if let Some(ch) = chars.next() {
                result.push(ch);
            }
        } else {
            result.push(ch);
        }
    }
    Cow::Owned(result)
}

fn escape(part: &str) -> String {
    let mut out = String::with_capacity(part.len());
    for ch in part.chars() {
        if matches!(ch, '.' | '\\' | '*' | '?' | ':' | '#') {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}

fn join(base: &str, part: &str) -> String {
    if base.is_empty() {
        part.into()
    } else {
        format!("{base}.{part}")
    }
}

pub fn get<'a>(body: &'a Value, path: &str) -> Option<Cow<'a, Value>> {
    if path.is_empty() || path == "@this" {
        return Some(Cow::Borrowed(body));
    }
    let parts = split(path, ".");
    let mut node = body;
    let mut i = 0;
    while i < parts.len() {
        let part = parts[i];
        if part == "@this" {
            i += 1;
            continue;
        }
        if part == "@reverse" && i + 1 < parts.len() {
            let index: usize = parts[i + 1].parse().ok()?;
            let arr = node.as_array()?;
            node = arr.get(arr.len().checked_sub(index.checked_add(1)?)?)?;
            i += 2;
            continue;
        }
        if part == "#"
            || part.starts_with("#(")
            || part.starts_with('@')
            || part.starts_with('[')
            || part.starts_with('{')
            || part.starts_with('!')
            || part.contains('|')
            || part.contains('*')
            || part.contains('?')
        {
            return computed(body, path);
        }
        let decoded = key(part);
        node = match node {
            Value::Object(map) => map.get(decoded.as_ref())?,
            Value::Array(array) => array.get(decoded.parse::<usize>().ok()?)?,
            _ => return None,
        };
        i += 1;
    }
    Some(Cow::Borrowed(node))
}

fn computed<'a>(body: &'a Value, path: &str) -> Option<Cow<'a, Value>> {
    let source = serde_json::to_string(body).ok()?;
    let value = gjson::get(&source, path);
    if !value.exists() {
        return None;
    }
    serde_json::from_str(value.json()).ok().map(Cow::Owned)
}

pub fn query_matches(item: &Value, query: &str) -> bool {
    split(query, "||").into_iter().any(|or| {
        split(or, "&&")
            .into_iter()
            .all(|term| term_matches(item, term.trim()))
    })
}

fn term_matches(item: &Value, term: &str) -> bool {
    if term.is_empty() {
        return false;
    }
    let (mut depth, mut quote, mut escaped, mut op_at) = (0i32, false, false, None);
    for (i, ch) in term.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        if ch == '\\' {
            escaped = true;
            continue;
        }
        if ch == '"' {
            quote = !quote;
            continue;
        }
        if quote {
            continue;
        }
        if matches!(ch, '(' | '[') {
            depth += 1;
        }
        if matches!(ch, ')' | ']') {
            depth -= 1;
        }
        if depth == 0 && matches!(ch, '=' | '!' | '<' | '>' | '%') {
            op_at = Some(i);
            break;
        }
    }
    let Some(i) = op_at else {
        return get(item, term).is_some();
    };
    let rest = &term[i..];
    let op_len = if ["==", "!=", "<=", ">=", "!%"]
        .iter()
        .any(|op| rest.starts_with(op))
    {
        2
    } else {
        1
    };
    let op = &rest[..op_len];
    let raw = rest[op_len..].trim();
    let val: Cow<'_, str> = if raw.starts_with('"') {
        let Ok(value) = serde_json::from_str::<String>(raw) else {
            return fallback_term(item, term);
        };
        Cow::Owned(value)
    } else {
        Cow::Borrowed(raw)
    };
    let value = get(item, term[..i].trim());
    if let Some(special) = val.strip_prefix('~') {
        let ish = match special {
            "*" => value.is_some(),
            "null" => value.as_deref().is_none_or(Value::is_null),
            "true" => value.as_deref().is_some_and(truthy),
            "false" => value.as_deref().is_none_or(falsy),
            _ => return false,
        };
        return compare_bool(ish, op, "true");
    }
    let Some(value) = value else {
        return false;
    };
    match value.as_ref() {
        Value::String(text) => match op {
            "=" | "==" => text == val.as_ref(),
            "!=" => text != val.as_ref(),
            "<" => text.as_str() < val.as_ref(),
            "<=" => text.as_str() <= val.as_ref(),
            ">" => text.as_str() > val.as_ref(),
            ">=" => text.as_str() >= val.as_ref(),
            "%" => glob(&val, text, true),
            "!%" => !glob(&val, text, true),
            _ => false,
        },
        Value::Number(number) => {
            let a = number.as_f64().unwrap_or(0.0);
            let b = val.parse::<f64>().unwrap_or(0.0);
            match op {
                "=" | "==" => a == b,
                "!=" => a != b,
                "<" => a < b,
                "<=" => a <= b,
                ">" => a > b,
                ">=" => a >= b,
                _ => false,
            }
        }
        Value::Bool(value) => compare_bool(*value, op, &val),
        _ => false,
    }
}

fn fallback_term(item: &Value, term: &str) -> bool {
    let source = format!("[{item}]");
    gjson::get(&source, &format!("#({term})")).exists()
}

fn truthy(value: &Value) -> bool {
    match value {
        Value::Bool(v) => *v,
        Value::Number(v) => v.as_f64().is_some_and(|v| v != 0.0),
        Value::String(v) => matches!(v.as_str(), "1" | "t" | "T" | "TRUE" | "true" | "True"),
        _ => false,
    }
}
fn falsy(value: &Value) -> bool {
    match value {
        Value::Null => true,
        Value::Bool(v) => !*v,
        Value::Number(v) => v.as_f64() == Some(0.0),
        Value::String(v) => matches!(v.as_str(), "0" | "f" | "F" | "FALSE" | "false" | "False"),
        _ => false,
    }
}
fn compare_bool(value: bool, op: &str, other: &str) -> bool {
    match op {
        "=" | "==" => other == if value { "true" } else { "false" },
        "!=" => other != if value { "true" } else { "false" },
        ">" => value && other == "false",
        ">=" => value,
        "<" => !value && other == "true",
        "<=" => !value,
        _ => false,
    }
}

pub fn resolve(body: &Value, path: &str, replacement: bool) -> Vec<String> {
    let parts = split(path.trim(), ".");
    if !replacement {
        let mut paths = vec![String::new()];
        for part in parts {
            if let Some(query) = part.strip_prefix("#(") {
                let (query, all) = if let Some(query) = query.strip_suffix(")#") {
                    (query, true)
                } else if let Some(query) = query.strip_suffix(')') {
                    (query, false)
                } else {
                    for base in &mut paths {
                        *base = join(base, part);
                    }
                    continue;
                };
                let mut selected = Vec::new();
                for base in &paths {
                    if let Some(value) = get(body, base) {
                        if let Some(array) = value.as_array() {
                            for (index, item) in array.iter().enumerate() {
                                if query_matches(item, query) {
                                    selected.push(join(base, &index.to_string()));
                                    if !all {
                                        break;
                                    }
                                }
                            }
                        }
                    }
                }
                paths = selected;
            } else {
                for base in &mut paths {
                    *base = join(base, part);
                }
            }
        }
        return paths;
    }
    let mut out = Vec::new();
    walk(Some(body), &parts, "", replacement, &mut out);
    out
}

fn walk(
    node: Option<&Value>,
    parts: &[&str],
    base: &str,
    replacement: bool,
    out: &mut Vec<String>,
) {
    let Some((part, rest)) = parts.split_first() else {
        if !base.is_empty() {
            out.push(base.into());
        }
        return;
    };
    if *part == "@this" {
        walk(node, rest, base, replacement, out);
        return;
    }
    if *part == "#" || part.starts_with("#(") {
        let Some(array) = node.and_then(Value::as_array) else {
            return;
        };
        let (query, all) = if *part == "#" {
            (None, true)
        } else if let Some(query) = part.strip_prefix("#(").and_then(|p| p.strip_suffix(")#")) {
            (Some(query), true)
        } else if let Some(query) = part.strip_prefix("#(").and_then(|p| p.strip_suffix(')')) {
            (Some(query), false)
        } else {
            return;
        };
        for (index, item) in array.iter().enumerate() {
            if query.is_some_and(|query| !query_matches(item, query)) {
                continue;
            }
            walk(
                Some(item),
                rest,
                &join(base, &index.to_string()),
                replacement,
                out,
            );
            if !all {
                break;
            }
        }
        return;
    }
    if part.starts_with('@')
        || part.contains('|')
        || part.starts_with('[')
        || part.starts_with('{')
        || part.starts_with('!')
    {
        return;
    }
    if let Some(object) = node
        .and_then(Value::as_object)
        .filter(|_| part.contains('*') || part.contains('?'))
    {
        for (name, value) in object {
            if !glob(part, name, true) {
                continue;
            }
            let before = out.len();
            walk(
                Some(value),
                rest,
                &join(base, &escape(name)),
                replacement,
                out,
            );
            if out.len() != before {
                break;
            }
        }
        return;
    }
    let decoded = key(part);
    let child = node.and_then(|value| match value {
        Value::Object(map) => map.get(decoded.as_ref()),
        Value::Array(array) => decoded
            .parse::<usize>()
            .ok()
            .and_then(|index| array.get(index)),
        _ => None,
    });
    if replacement && child.is_none() {
        return;
    }
    walk(child, rest, &join(base, part), replacement, out);
}

pub fn write(body: &mut Value, path: &str, value: Option<Value>) -> Option<bool> {
    let parts = split(path, ".");
    write_parts(body, &parts, value)
}

fn write_parts(node: &mut Value, parts: &[&str], value: Option<Value>) -> Option<bool> {
    let (part, rest) = parts.split_first()?;
    if *part == "#" {
        return Some(false);
    }
    if part.is_empty() || part.starts_with('@') {
        return None;
    }
    let decoded = key(part);
    let force_key = part.starts_with(':');
    let decoded = if force_key {
        &decoded[1..]
    } else {
        decoded.as_ref()
    };
    if node.is_null() && value.is_some() {
        *node = if !force_key && (decoded == "-1" || decoded.parse::<usize>().is_ok()) {
            Value::Array(Vec::new())
        } else {
            Value::Object(Default::default())
        };
    }
    match node {
        Value::Object(map) => {
            if rest.is_empty() {
                return match value {
                    Some(value) => {
                        let changed = map.get(decoded) != Some(&value);
                        if changed {
                            map.insert(decoded.into(), value);
                        }
                        Some(changed)
                    }
                    None => Some(map.remove(decoded).is_some()),
                };
            }
            if value.is_none() && !map.contains_key(decoded) {
                return Some(false);
            }
            let child = map.entry(decoded.to_owned()).or_insert(Value::Null);
            write_parts(child, rest, value)
        }
        Value::Array(array) => {
            let index = if decoded == "-1" {
                array.len()
            } else {
                decoded.parse::<usize>().ok()?
            };
            if value.is_none() && index >= array.len() {
                return Some(false);
            }
            if rest.is_empty() && value.is_none() {
                array.remove(index);
                return Some(true);
            }
            if index >= array.len() {
                array.resize(index.checked_add(1)?, Value::Null);
            }
            if rest.is_empty() {
                let value = value?;
                let changed = array[index] != value;
                if changed {
                    array[index] = value;
                }
                Some(changed)
            } else {
                write_parts(&mut array[index], rest, value)
            }
        }
        _ => None,
    }
}
