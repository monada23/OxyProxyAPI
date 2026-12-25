use serde_json::{Value, json};

pub(super) fn normalize(body: &mut Value) {
    fn tools(value: &mut Value) {
        for tool in value.as_array_mut().into_iter().flatten() {
            match tool["type"].as_str() {
                Some("namespace") => tools(&mut tool["tools"]),
                Some("function" | "custom") => {
                    if let Some(parameters) =
                        tool.get_mut("parameters").filter(|value| value.is_object())
                    {
                        sanitize(parameters);
                        for property in parameters
                            .get_mut("properties")
                            .and_then(Value::as_object_mut)
                            .into_iter()
                            .flat_map(|properties| properties.values_mut())
                        {
                            normalize_union(property);
                        }
                    }
                }
                _ => {}
            }
        }
    }
    if let Some(value) = body.get_mut("tools") {
        tools(value);
    }
}

fn unsupported_pattern(pattern: &str) -> bool {
    let mut bytes = pattern.bytes();
    while let Some(byte) = bytes.next() {
        if byte != b'\\' {
            continue;
        }
        match bytes.next() {
            Some(b'0') => return true,
            Some(b'p' | b'P') if bytes.clone().next() == Some(b'{') => return true,
            _ => {}
        }
    }
    false
}

fn sanitize(schema: &mut Value) {
    let Some(map) = schema.as_object_mut() else {
        if let Some(values) = schema.as_array_mut() {
            for value in values {
                sanitize(value);
            }
        }
        return;
    };
    if map
        .get("pattern")
        .and_then(Value::as_str)
        .is_some_and(unsupported_pattern)
    {
        map.remove("pattern");
    }
    map.remove("uniqueItems");
    for key in ["minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum"] {
        if map
            .get(key)
            .and_then(Value::as_number)
            .is_some_and(|number| {
                let (negative, digits, exponent) = decimal(&number.to_string());
                if digits == "0" || exponent < 0 {
                    return false;
                }
                let width = (digits.len() as i64).saturating_add(exponent);
                if width != 19 {
                    return width > 19;
                }
                let bound = if negative {
                    "9223372036854775808"
                } else {
                    "9223372036854775807"
                };
                digits
                    .bytes()
                    .chain(std::iter::repeat_n(b'0', exponent as usize))
                    .cmp(bound.bytes())
                    .is_gt()
            })
        {
            map.remove(key);
        }
    }
    for key in [
        "properties",
        "patternProperties",
        "$defs",
        "definitions",
        "dependentSchemas",
        "dependencies",
    ] {
        if let Some(children) = map.get_mut(key).and_then(Value::as_object_mut) {
            if key == "patternProperties" {
                children.retain(|pattern, _| !unsupported_pattern(pattern));
            }
            for child in children.values_mut() {
                sanitize(child);
            }
        }
    }
    for key in [
        "items",
        "additionalItems",
        "additionalProperties",
        "contains",
        "propertyNames",
        "not",
        "if",
        "then",
        "else",
        "unevaluatedItems",
        "unevaluatedProperties",
        "allOf",
        "anyOf",
        "oneOf",
        "prefixItems",
        "contentSchema",
    ] {
        if let Some(child) = map.get_mut(key) {
            sanitize(child);
        }
    }
}

fn same_scalar(left: &Value, right: &Value) -> bool {
    if left == right {
        return true;
    }
    match (left.as_number(), right.as_number()) {
        (Some(left), Some(right)) => decimal(&left.to_string()) == decimal(&right.to_string()),
        _ => false,
    }
}

fn decimal(raw: &str) -> (bool, String, i64) {
    let negative = raw.starts_with('-');
    let raw = raw.trim_start_matches('-');
    let (mantissa, exponent) =
        raw.split_once(['e', 'E'])
            .map_or((raw, 0), |(mantissa, exponent)| {
                (
                    mantissa,
                    exponent.parse::<i64>().unwrap_or_else(|_| {
                        if exponent.starts_with('-') {
                            i64::MIN
                        } else {
                            i64::MAX
                        }
                    }),
                )
            });
    let fraction = mantissa
        .split_once('.')
        .map_or(0, |(_, fraction)| fraction.len() as i64);
    let mut digits = mantissa.chars().filter(|ch| *ch != '.').collect::<String>();
    let leading = digits.bytes().take_while(|byte| *byte == b'0').count();
    digits.drain(..leading);
    if digits.is_empty() {
        return (false, "0".into(), 0);
    }
    let zeros = digits
        .bytes()
        .rev()
        .take_while(|byte| *byte == b'0')
        .count();
    digits.truncate(digits.len() - zeros);
    (
        negative,
        digits,
        exponent
            .saturating_sub(fraction)
            .saturating_add(zeros as i64),
    )
}

fn normalize_union(property: &mut Value) {
    let Some(map) = property.as_object_mut() else {
        return;
    };
    let key = match (map.contains_key("oneOf"), map.contains_key("anyOf")) {
        (true, false) => "oneOf",
        (false, true) => "anyOf",
        _ => return,
    };
    let Some(branches) = map
        .get(key)
        .and_then(Value::as_array)
        .filter(|branches| branches.len() >= 8)
    else {
        return;
    };
    let mut values = Vec::with_capacity(branches.len());
    for branch in branches {
        let Some(branch) = branch.as_object() else {
            return;
        };
        if branch
            .keys()
            .any(|key| !matches!(key.as_str(), "const" | "description" | "title"))
        {
            return;
        }
        let Some(value) = branch
            .get("const")
            .filter(|value| !value.is_array() && !value.is_object())
        else {
            return;
        };
        if values.iter().any(|prior| same_scalar(prior, value)) {
            return;
        }
        values.push(value.clone());
    }
    if let Some(existing) = map.get("enum").and_then(Value::as_array) {
        if existing.len() != values.len()
            || existing
                .iter()
                .any(|value| !values.iter().any(|other| same_scalar(value, other)))
        {
            return;
        }
    } else {
        map.insert("enum".into(), json!(values));
    }
    map.remove(key);
}
