// Decoder field graph exported from CLIProxyAPI 1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd (MIT).
use super::ConfigError;
use serde_json::Value;
use std::sync::LazyLock;

pub(super) static SOURCE: LazyLock<Value> = LazyLock::new(|| {
    serde_json::from_str(include_str!("schema.json")).expect("pinned config field graph")
});

pub(super) fn paths(section: &str) -> impl Iterator<Item = (&'static str, &'static str)> {
    SOURCE[section]
        .as_array()
        .expect("config paths")
        .iter()
        .map(|pair| {
            (
                pair[0].as_str().expect("old path"),
                pair[1].as_str().expect("current path"),
            )
        })
}

pub(super) fn zero(schema: &Value) -> Value {
    if schema["pointer"] == true {
        return Value::Null;
    }
    zero_value(schema)
}

fn zero_value(schema: &Value) -> Value {
    if schema["name"] == "DisableImageGenerationMode" {
        return Value::Bool(false);
    }
    match schema["kind"].as_str().unwrap_or("") {
        "struct" => Value::Object(
            schema["fields"]
                .as_object()
                .expect("fields")
                .iter()
                .map(|(name, field)| (name.clone(), zero(field)))
                .collect(),
        ),
        "string" => Value::String(String::new()),
        "bool" => Value::Bool(false),
        "int" | "int8" | "int16" | "int32" | "int64" | "uint" | "uint8" | "uint16" | "uint32"
        | "uint64" | "duration" => Value::from(0),
        "float32" | "float64" => Value::from(0.0),
        _ => Value::Null,
    }
}

pub(super) fn decode(
    value: &mut Value,
    schema: &Value,
    defaults: &Value,
    path: &str,
) -> Result<(), ConfigError> {
    let fail = || ConfigError::InvalidConfig(format!("{path} has an invalid YAML type or value"));
    let generated;
    let defaults = if defaults.is_null() && !value.is_null() {
        generated = zero_value(schema);
        &generated
    } else {
        defaults
    };
    if value.is_null() {
        *value = defaults.clone();
        return Ok(());
    }
    let name = schema["name"].as_str().unwrap_or("");
    if name == "DisableImageGenerationMode" {
        let raw = value
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| value.to_string());
        *value = match raw.trim().to_ascii_lowercase().as_str() {
            "" | "false" | "0" | "off" | "no" => Value::Bool(false),
            "true" | "1" | "on" | "yes" => Value::Bool(true),
            "chat" => Value::from("chat"),
            "passthrough" => Value::from("passthrough"),
            _ => return Err(fail()),
        };
        return Ok(());
    }
    if name == "PluginInstanceConfig" && !value.is_object() {
        return Ok(());
    }
    if name == "PayloadReplacement" {
        let fields = value.as_object().ok_or_else(fail)?;
        if !(fields.len() == 1
            || (fields.len() == 2
                && fields.contains_key("pattern")
                && fields.contains_key("replacement")))
            || fields.values().any(|v| !v.is_string())
        {
            return Err(fail());
        }
        return Ok(());
    }
    if name == "PayloadReplaceTarget" {
        for field in ["paths", "positions"] {
            if let Some(items) = value.get(field).filter(|v| !v.is_null()) {
                let items = items.as_array().ok_or_else(fail)?;
                if items.iter().any(|item| {
                    if field == "paths" {
                        !item.is_string()
                    } else {
                        !item.is_i64() && !item.is_u64()
                    }
                }) {
                    return Err(fail());
                }
            }
        }
    }
    if name == "CodexWebSearchResultCacheConfig" {
        let fields = value.as_object().ok_or_else(fail)?;
        if fields
            .keys()
            .any(|key| !["enabled", "ttl", "limit"].contains(&key.as_str()))
            || fields
                .get("enabled")
                .is_some_and(|v| !v.is_null() && !v.is_boolean())
            || fields
                .get("limit")
                .is_some_and(|v| !v.is_null() && !v.is_i64() && !v.is_u64())
            || fields
                .get("ttl")
                .is_some_and(|v| !v.is_null() && !v.is_string() && !v.is_i64() && !v.is_u64())
        {
            return Err(fail());
        }
    }
    match schema["kind"].as_str().unwrap_or("") {
        "struct" => {
            let fields = value.as_object_mut().ok_or_else(fail)?;
            for (key, field) in schema["fields"].as_object().expect("fields") {
                let fallback = &defaults[key];
                if let Some(item) = fields.get_mut(key) {
                    decode(item, field, fallback, &format!("{path}.{key}"))?;
                } else {
                    fields.insert(key.clone(), fallback.clone());
                }
            }
        }
        "slice" | "array" => {
            for item in value.as_array_mut().ok_or_else(fail)? {
                decode(item, &schema["element"], &zero(&schema["element"]), path)?;
            }
        }
        "map" => {
            for item in value.as_object_mut().ok_or_else(fail)?.values_mut() {
                decode(item, &schema["element"], &zero(&schema["element"]), path)?;
            }
        }
        "string" => {
            if !value.is_string() {
                if value.is_object() || value.is_array() {
                    return Err(fail());
                }
                *value = Value::String(value.to_string());
            }
        }
        "bool" => {
            if let Some(raw) = value.as_str() {
                *value = match raw {
                    "y" | "Y" | "yes" | "Yes" | "YES" | "on" | "On" | "ON" => Value::Bool(true),
                    "n" | "N" | "no" | "No" | "NO" | "off" | "Off" | "OFF" => Value::Bool(false),
                    _ => return Err(fail()),
                };
            } else if !value.is_boolean() {
                return Err(fail());
            }
        }
        "duration" => {
            let duration = value.as_str().and_then(duration_ns).ok_or_else(fail)?;
            *value = Value::from(duration);
        }
        kind @ ("int" | "int8" | "int16" | "int32" | "int64" | "uint" | "uint8" | "uint16"
        | "uint32" | "uint64" | "uintptr") => {
            let unsigned = kind.starts_with("uint");
            let bits = schema["bits"].as_u64().expect("integer width");
            let number = if let Some(n) = value.as_i64() {
                i128::from(n)
            } else if let Some(n) = value.as_u64() {
                i128::from(n)
            } else if let Some(n) = value.as_f64() {
                n.trunc() as i128
            } else {
                return Err(fail());
            };
            let (min, max) = if unsigned {
                (0, (1i128 << bits) - 1)
            } else {
                (-(1i128 << (bits - 1)), (1i128 << (bits - 1)) - 1)
            };
            if number < min || number > max {
                return Err(fail());
            }
            *value = if unsigned {
                Value::from(number as u64)
            } else {
                Value::from(number as i64)
            };
        }
        "float32" | "float64" => {
            if !value.is_number() {
                return Err(fail());
            }
        }
        _ => {}
    }
    if name == "PluginInstanceConfig" && value["enabled"].is_null() {
        value["enabled"] = Value::Bool(false);
    }
    if name == "CodexWebSearchResultCacheConfig" {
        let ttl = value["ttl"].as_str().expect("decoded ttl").trim();
        let valid_ttl = ttl.is_empty()
            || duration_ns(ttl).is_some_and(|n| n >= 0)
            || ttl
                .parse::<i64>()
                .ok()
                .and_then(|n| n.checked_mul(1_000_000_000))
                .is_some_and(|n| n >= 0);
        if !valid_ttl || value["limit"].as_i64().is_some_and(|n| n < 0) {
            return Err(fail());
        }
        value["ttl"] = Value::from(ttl);
    }
    Ok(())
}

// Go time.ParseDuration's unit grammar and nanosecond truncation, without a float round-trip.
pub(super) fn duration_ns(raw: &str) -> Option<i64> {
    let (negative, mut raw) = if let Some(rest) = raw.strip_prefix('-') {
        (true, rest)
    } else {
        (false, raw.strip_prefix('+').unwrap_or(raw))
    };
    if raw == "0" {
        return Some(0);
    }
    if raw.is_empty() {
        return None;
    }
    let mut total = 0i128;
    while !raw.is_empty() {
        let digits = raw.bytes().take_while(u8::is_ascii_digit).count();
        let whole = if digits == 0 {
            0
        } else {
            raw[..digits].parse::<i128>().ok()?
        };
        raw = &raw[digits..];
        let mut fraction = 0i128;
        let mut scale = 1i128;
        let mut fractional_digits = 0;
        if let Some(rest) = raw.strip_prefix('.') {
            fractional_digits = rest.bytes().take_while(u8::is_ascii_digit).count();
            for byte in rest[..fractional_digits].bytes().take(18) {
                fraction = fraction * 10 + i128::from(byte - b'0');
                scale *= 10;
            }
            raw = &rest[fractional_digits..];
        }
        if digits + fractional_digits == 0 {
            return None;
        }
        let unit_end = raw
            .char_indices()
            .find(|(_, ch)| ch.is_ascii_digit() || *ch == '.')
            .map_or(raw.len(), |(i, _)| i);
        let unit = match &raw[..unit_end] {
            "ns" => 1,
            "us" | "µs" | "μs" => 1000,
            "ms" => 1_000_000,
            "s" => 1_000_000_000,
            "m" => 60_000_000_000,
            "h" => 3_600_000_000_000,
            _ => return None,
        };
        total = total.checked_add(
            whole
                .checked_mul(unit)?
                .checked_add(fraction * unit / scale)?,
        )?;
        if total > i128::from(i64::MAX) + i128::from(negative) {
            return None;
        }
        raw = &raw[unit_end..];
    }
    i64::try_from(if negative { -total } else { total }).ok()
}

pub(super) fn source_schema(path: &[String]) -> Option<&'static Value> {
    let mut path = path.join(".");
    if let Some((old, current)) = paths("aliases")
        .filter(|(old, _)| path == *old || path.starts_with(&format!("{old}.")))
        .max_by_key(|(old, _)| old.len())
    {
        path = format!("{current}{}", &path[old.len()..]);
    }
    if let Some((old, current)) = paths("paths")
        .filter(|(_, current)| path == *current || path.starts_with(&format!("{current}.")))
        .max_by_key(|(_, current)| current.len())
    {
        path = format!("{old}{}", &path[current.len()..]);
    }
    let parts: Vec<_> = path.split('.').collect();
    let family;
    let mapped;
    let parts = if parts.first() == Some(&"api-keys")
        && parts.len() > 2
        && parts[1].parse::<usize>().is_err()
    {
        family = match parts[1] {
            "gemini" => "gemini-api-key",
            "interactions" => "interactions-api-key",
            "vertex" => "vertex-api-key",
            "codex" => "codex-api-key",
            "claude" => "claude-api-key",
            "xai" => "xai-api-key",
            "meta" => "meta-api-key",
            "openai-compatibility" => "openai-compatibility",
            _ => return None,
        };
        mapped = if parts.get(3) == Some(&"keys") {
            if family == "openai-compatibility" {
                [
                    vec![family, parts[2], "api-key-entries"],
                    parts[4..].to_vec(),
                ]
                .concat()
            } else {
                [vec![family], parts[4..].to_vec()].concat()
            }
        } else {
            [vec![family], parts[2..].to_vec()].concat()
        };
        &mapped
    } else {
        &parts
    };
    let mut schema = &SOURCE["schema"];
    for part in parts {
        schema = match schema["kind"].as_str() {
            Some("struct") => &schema["fields"][*part],
            Some("slice" | "array" | "map") => &schema["element"],
            _ => return None,
        };
    }
    (!schema.is_null()).then_some(schema)
}
