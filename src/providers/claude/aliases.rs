use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashSet},
    sync::LazyLock,
};
static WORDS: LazyLock<Vec<&'static str>> =
    LazyLock::new(|| include_str!("bip39_words.txt").split_whitespace().collect());
fn digest(secret: &str, purpose: &str, original: &str) -> [u8; 32] {
    let mut key = [0u8; 64];
    if secret.len() > 64 {
        key[..32].copy_from_slice(&Sha256::digest(secret.as_bytes()));
    } else {
        key[..secret.len()].copy_from_slice(secret.as_bytes());
    }
    let mut inner = Sha256::new();
    inner.update(key.map(|b| b ^ 0x36));
    inner.update(b"cpa-claude-mcp-alias-v2\0");
    inner.update(purpose.as_bytes());
    inner.update([0]);
    inner.update(original.as_bytes());
    let mut outer = Sha256::new();
    outer.update(key.map(|b| b ^ 0x5c));
    outer.update(inner.finalize());
    outer.finalize().into()
}
fn valid(name: &str) -> bool {
    name.len() <= 64
        && name.strip_prefix("mcp__").is_some_and(|tail| {
            tail.split_once("__")
                .is_some_and(|(server, tool)| !server.is_empty() && !tool.is_empty())
        })
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}
fn semantic(original: &str, max: usize) -> String {
    let mut out = String::new();
    let mut separator = false;
    for c in original.chars() {
        if !(c.is_ascii_alphanumeric() || c == '_' || c == '-') {
            separator = !out.is_empty();
            continue;
        }
        if separator && out.len() + 1 < max {
            out.push('_');
        }
        separator = false;
        if out.len() >= max {
            break;
        }
        out.push(c);
    }
    let out = out.trim_matches(['_', '-']);
    if out.is_empty() {
        "tool".into()
    } else {
        out.into()
    }
}
fn rewrite(value: &mut Value, names: &BTreeMap<String, String>) {
    match value {
        Value::Object(map) => {
            for key in ["name", "tool_name"] {
                if let Some(Value::String(name)) = map.get_mut(key) {
                    if let Some(alias) = names.get(name) {
                        *name = alias.clone();
                    }
                }
            }
            for v in map.values_mut() {
                rewrite(v, names);
            }
        }
        Value::Array(values) => {
            for v in values {
                rewrite(v, names);
            }
        }
        _ => {}
    }
}
pub fn remap(body: &mut Value, secret: &str) -> BTreeMap<String, String> {
    let mut names = BTreeMap::new();
    let mut reserved: HashSet<String> = body["tools"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|t| t["name"].as_str())
        .map(str::to_owned)
        .collect();
    let server = digest(secret, "server", "");
    let server = format!(
        "{}_{}",
        WORDS[usize::from(u16::from_be_bytes([server[0], server[1]])) % WORDS.len()],
        WORDS[usize::from(u16::from_be_bytes([server[2], server[3]])) % WORDS.len()]
    );
    for tool in body["tools"].as_array().into_iter().flatten() {
        let Some(name) = tool["name"].as_str() else {
            continue;
        };
        let ty = tool["type"].as_str().unwrap_or("");
        if valid(name) || (!ty.is_empty() && ty != "custom") {
            continue;
        }
        let hash = digest(secret, "tool", name);
        let base = usize::from(u16::from_be_bytes([hash[0], hash[1]]));
        for attempt in 0..WORDS.len() {
            let prefix = format!("mcp__{server}__{}_", WORDS[(base + attempt) % WORDS.len()]);
            let alias = format!("{prefix}{}", semantic(name, 64 - prefix.len()));
            if reserved.insert(alias.clone()) {
                names.insert(name.to_owned(), alias);
                break;
            }
        }
    }
    if let Some(tools) = body["tools"].as_array_mut() {
        for tool in tools {
            if names.contains_key(tool["name"].as_str().unwrap_or("")) {
                tool.as_object_mut().unwrap().remove("type");
            }
        }
    }
    rewrite(body, &names);
    names
        .into_iter()
        .map(|(name, alias)| (alias, name))
        .collect()
}
pub fn restore(value: &mut Value, names: &BTreeMap<String, String>) {
    rewrite(value, names);
}
pub fn restore_map(original: &[u8], translated: &[u8]) -> BTreeMap<String, String> {
    let (Ok(original), Ok(translated)) = (
        serde_json::from_slice::<Value>(original),
        serde_json::from_slice::<Value>(translated),
    ) else {
        return BTreeMap::new();
    };
    original["tools"]
        .as_array()
        .into_iter()
        .flatten()
        .zip(translated["tools"].as_array().into_iter().flatten())
        .filter_map(|(a, b)| {
            let a = a["name"].as_str()?;
            let b = b["name"].as_str()?;
            (a != b).then(|| (b.to_owned(), a.to_owned()))
        })
        .collect()
}
