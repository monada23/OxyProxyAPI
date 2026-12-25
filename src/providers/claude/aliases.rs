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
fn rewrite_name(value: &mut Value, path: &str, names: &BTreeMap<String, String>) {
    if let Some(Value::String(name)) = value.pointer_mut(path) {
        if let Some(alias) = names.get(name) {
            *name = alias.clone();
        }
    }
}
fn rewrite_reference(value: &mut Value, names: &BTreeMap<String, String>) {
    if value["type"] == "tool_reference" {
        rewrite_name(value, "/tool_name", names);
    }
}
fn rewrite_block(value: &mut Value, names: &BTreeMap<String, String>, request: bool) {
    match value["type"].as_str().unwrap_or("") {
        "tool_use" => rewrite_name(value, "/name", names),
        "tool_reference" => rewrite_reference(value, names),
        "tool_result" => {
            if let Some(parts) = value.get_mut("content").and_then(Value::as_array_mut) {
                for part in parts {
                    rewrite_reference(part, names);
                }
            }
        }
        "tool_search_tool_result" => {
            if let Some(parts) = value
                .pointer_mut("/content/tool_references")
                .and_then(Value::as_array_mut)
            {
                for part in parts {
                    rewrite_reference(part, names);
                }
            }
        }
        "tool_addition" | "tool_removal" if request => {
            if value["tool"]["type"] == "tool_reference" {
                rewrite_name(value, "/tool/name", names);
            } else if value["type"] == "tool_addition" && value["tool"]["type"] == "tool_definition"
            {
                let ty = value["tool"]["definition"]["type"]
                    .as_str()
                    .unwrap_or("")
                    .trim();
                if ![
                    "advisor_",
                    "agent_toolset_",
                    "bash_",
                    "code_execution_",
                    "computer_",
                    "memory_",
                    "text_editor_",
                    "tool_search_tool_",
                    "web_fetch_",
                    "web_search_",
                ]
                .iter()
                .any(|prefix| {
                    ty.get(..prefix.len())
                        .is_some_and(|head| head.eq_ignore_ascii_case(prefix))
                }) {
                    rewrite_name(value, "/tool/definition/name", names);
                }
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
    if let Some(tools) = body.get_mut("tools").and_then(Value::as_array_mut) {
        for tool in tools {
            if names.contains_key(tool["name"].as_str().unwrap_or("")) {
                tool.as_object_mut().unwrap().remove("type");
            }
            rewrite_name(tool, "/name", &names);
        }
    }
    if body["tool_choice"]["type"] == "tool" {
        rewrite_name(body, "/tool_choice/name", &names);
    }
    if let Some(messages) = body.get_mut("messages").and_then(Value::as_array_mut) {
        for message in messages {
            if let Some(parts) = message.get_mut("content").and_then(Value::as_array_mut) {
                for part in parts {
                    rewrite_block(part, &names, true);
                }
            }
        }
    }
    names
        .into_iter()
        .map(|(name, alias)| (alias, name))
        .collect()
}
pub fn restore(value: &mut Value, names: &BTreeMap<String, String>) {
    if let Some(parts) = value.get_mut("content").and_then(Value::as_array_mut) {
        for part in parts {
            rewrite_block(part, names, false);
        }
    }
    if let Some(block) = value.get_mut("content_block") {
        if matches!(
            block["type"].as_str(),
            Some("tool_use" | "tool_reference" | "tool_search_tool_result")
        ) {
            rewrite_block(block, names, false);
        }
    }
}
