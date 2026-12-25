use super::{ConfigError, typed::duration_ns};
use serde_json::{Map, Value};
use std::{
    collections::HashSet,
    net::IpAddr,
    path::{Component, Path, PathBuf},
};

pub(super) fn validate_runtime(root: &mut Value) -> Result<(), ConfigError> {
    let invalid = |message: &str| ConfigError::InvalidConfig(message.to_owned());
    if let Some(proxies) = root["trusted-proxies"].as_array() {
        for proxy in proxies {
            let proxy = proxy.as_str().expect("decoded proxy");
            let valid = proxy.parse::<IpAddr>().is_ok()
                || proxy.split_once('/').is_some_and(|(ip, prefix)| {
                    ip.parse::<IpAddr>().ok().is_some_and(|ip| {
                        !prefix.is_empty()
                            && prefix.bytes().all(|b| b.is_ascii_digit())
                            && prefix
                                .parse::<u8>()
                                .is_ok_and(|prefix| prefix <= if ip.is_ipv4() { 32 } else { 128 })
                    })
                });
            if proxy.trim() != proxy || !valid {
                return Err(invalid(
                    "invalid trusted-proxies entry: expected IP address or CIDR",
                ));
            }
        }
    }
    let flight = &root["credential-in-flight"];
    let snapshot = duration_ns(flight["snapshot-interval"].as_str().unwrap_or(""));
    let stale = duration_ns(flight["stale-after"].as_str().unwrap_or(""));
    let retention = duration_ns(flight["staging-retention"].as_str().unwrap_or(""));
    if !snapshot.is_some_and(|n| n > 0)
        || !stale.is_some_and(|n| n > 0 && snapshot.is_some_and(|s| s <= n / 3))
        || !retention.is_some_and(|n| n > 0)
    {
        return Err(invalid("credential-in-flight durations are invalid"));
    }
    let part = flight["max-part-bytes"].as_i64().expect("decoded part");
    let count = flight["max-part-count"].as_i64().expect("decoded count");
    let revision = flight["max-revision-bytes"]
        .as_i64()
        .expect("decoded revision");
    if part < 1024
        || !(1..=64).contains(&count)
        || revision < part
        || revision > 16_777_216
        || (i128::from(revision) + i128::from(part) - 1) / i128::from(part) > i128::from(count)
        || !flight["max-aggregate-groups"]
            .as_i64()
            .is_some_and(|n| (1..=100_000).contains(&n))
        || !flight["max-details"]
            .as_i64()
            .is_some_and(|n| (0..=10_000).contains(&n))
        || !flight["max-string-bytes"]
            .as_i64()
            .is_some_and(|n| (1..=256).contains(&n))
    {
        return Err(invalid("credential-in-flight snapshot bounds are invalid"));
    }
    let relay = &root["codex"]["live-media-relay"];
    if relay["enabled"] == true {
        let sessions = relay["max-sessions"].as_i64().expect("decoded sessions");
        let ip = relay["public-ip"].as_str().expect("decoded IP").trim();
        let min = relay["udp-port-min"].as_u64().expect("decoded port");
        let max = relay["udp-port-max"].as_u64().expect("decoded port");
        if sessions < 0
            || (!ip.is_empty() && ip.parse::<IpAddr>().is_err())
            || (min == 0) != (max == 0)
            || min > max
            || (min != 0
                && i128::from(max - min + 1)
                    < i128::from(if sessions == 0 { 32 } else { sessions }) * 2)
        {
            return Err(invalid(
                "codex.live-media-relay session, IP or UDP bounds are invalid",
            ));
        }
        if let Some(servers) = relay["ice-servers"].as_array() {
            for server in servers {
                let urls = server["urls"]
                    .as_array()
                    .filter(|urls| !urls.is_empty())
                    .ok_or_else(|| invalid("live-media-relay ICE server urls are required"))?;
                for raw in urls {
                    let raw = raw.as_str().expect("decoded ICE URL").trim();
                    let (scheme, _) = raw
                        .split_once(':')
                        .ok_or_else(|| invalid("invalid live-media-relay ICE URL"))?;
                    if !["stun", "stuns", "turn", "turns"]
                        .contains(&scheme.to_ascii_lowercase().as_str())
                        || raw.bytes().any(|b| b < 0x20 || b == 0x7f)
                        || raw.as_bytes().windows(3).any(|s| {
                            s[0] == b'%' && (!s[1].is_ascii_hexdigit() || !s[2].is_ascii_hexdigit())
                        })
                        || raw.ends_with('%')
                        || raw.as_bytes().get(raw.len().saturating_sub(2)) == Some(&b'%')
                    {
                        return Err(invalid("invalid live-media-relay ICE URL"));
                    }
                }
            }
        }
    }
    let ant = &root["antigravity"];
    let mode = ant["refresh-mode"].as_str().expect("decoded refresh mode");
    let lead = ant["refresh-lead"].as_str().expect("decoded refresh lead");
    let platform = ant["user-agent-platform"]
        .as_str()
        .expect("decoded platform");
    const PLATFORMS: &[&str] = &[
        "",
        "host",
        "aix/ppc64",
        "android/386",
        "android/amd64",
        "android/arm",
        "android/arm64",
        "darwin/amd64",
        "darwin/arm64",
        "dragonfly/amd64",
        "freebsd/386",
        "freebsd/amd64",
        "freebsd/arm",
        "freebsd/arm64",
        "illumos/amd64",
        "ios/amd64",
        "ios/arm64",
        "js/wasm",
        "linux/386",
        "linux/amd64",
        "linux/arm",
        "linux/arm64",
        "linux/loong64",
        "linux/mips",
        "linux/mips64",
        "linux/mips64le",
        "linux/mipsle",
        "linux/ppc64",
        "linux/ppc64le",
        "linux/riscv64",
        "linux/s390x",
        "netbsd/386",
        "netbsd/amd64",
        "netbsd/arm",
        "netbsd/arm64",
        "openbsd/386",
        "openbsd/amd64",
        "openbsd/arm",
        "openbsd/arm64",
        "openbsd/ppc64",
        "openbsd/riscv64",
        "plan9/386",
        "plan9/amd64",
        "plan9/arm",
        "solaris/amd64",
        "wasip1/wasm",
        "windows/386",
        "windows/amd64",
        "windows/arm64",
    ];
    let pause = ant["tos-pause-window"]
        .as_str()
        .expect("decoded pause")
        .trim();
    let idle = ant["connection-pool"]["idle-conn-timeout"]
        .as_str()
        .expect("decoded idle timeout")
        .trim();
    if !["", "proactive", "lazy"].contains(&mode)
        || (!lead.is_empty() && !duration_ns(lead).is_some_and(|n| n > 0))
        || ant["gzip-request-min-bytes"]
            .as_i64()
            .is_some_and(|n| n < -1)
        || !PLATFORMS.contains(&platform)
        || (!["", "0", "off", "false", "none", "disabled"]
            .contains(&pause.to_ascii_lowercase().as_str())
            && !duration_ns(pause).is_some_and(|n| n > 0))
        || (!idle.is_empty() && !duration_ns(idle).is_some_and(|n| n > 0))
        || !["", "v1internal", "auto", "v1alpha"].contains(
            &ant["aicode-endpoint-mode"]
                .as_str()
                .expect("decoded endpoint mode")
                .trim()
                .to_ascii_lowercase()
                .as_str(),
        )
    {
        return Err(invalid("invalid oauth.providers.antigravity settings"));
    }
    let ttl = root["kv-store"]["thought-signature-ttl"]
        .as_str()
        .expect("decoded TTL")
        .trim();
    if !ttl.is_empty()
        && !duration_ns(ttl).is_some_and(|n| n >= 1_000_000_000 && n % 1_000_000_000 == 0)
    {
        return Err(invalid(
            "server.kv-store.thought-signature-ttl requires a duration of whole seconds, at least 1s",
        ));
    }
    if let Some(secret) = root["remote-management"]["secret-key"].as_str()
        && secret.len() > 72
        && !super::stream::looks_like_bcrypt(secret)
    {
        return Err(invalid(
            "remote management key exceeds bcrypt's 72-byte limit",
        ));
    }
    Ok(())
}

pub(super) fn sanitize(root: &mut Value) {
    for (field, default) in [
        ("logs-max-total-size-mb", 0),
        ("error-logs-max-files", 10),
        ("max-retry-credentials", 0),
    ] {
        if root[field].as_i64().is_some_and(|n| n < 0) {
            root[field] = Value::from(default);
        }
    }
    let retention = root["redis-usage-queue-retention-seconds"]
        .as_i64()
        .expect("decoded retention");
    root["redis-usage-queue-retention-seconds"] = Value::from(if retention <= 0 {
        60
    } else {
        retention.min(3600)
    });
    for (section, field, default) in [
        ("pprof", "addr", "127.0.0.1:8316"),
        ("discovery", "service-type", "_ai-gateway._tcp"),
        (
            "remote-management",
            "panel-github-repository",
            "https://github.com/router-for-me/Cli-Proxy-API-Management-Center",
        ),
    ] {
        let raw = root[section][field].as_str().expect("decoded string");
        // Discovery service-type is defaulted on empty, but unlike pprof is not trimmed.
        let raw = if section == "discovery" {
            raw
        } else {
            raw.trim()
        };
        root[section][field] = Value::from(if raw.is_empty() { default } else { raw });
    }
    if root["discovery"]["subtypes"]
        .as_array()
        .is_none_or(Vec::is_empty)
    {
        root["discovery"]["subtypes"] = serde_json::json!([
            "_chat-completions",
            "_responses",
            "_messages",
            "_generate-content",
            "_interactions"
        ]);
    }
    for field in ["path", "thought-signature-ttl"] {
        let value = root["kv-store"][field]
            .as_str()
            .expect("decoded KV string")
            .trim()
            .to_owned();
        root["kv-store"][field] = Value::from(value);
    }
    for field in ["tos-pause-window", "aicode-endpoint-mode"] {
        let raw = root["antigravity"][field]
            .as_str()
            .expect("decoded antigravity string")
            .trim();
        root["antigravity"][field] = Value::from(if field == "aicode-endpoint-mode" {
            raw.to_ascii_lowercase()
        } else {
            raw.to_owned()
        });
    }
    let raw = root["antigravity"]["connection-pool"]["idle-conn-timeout"]
        .as_str()
        .expect("decoded timeout")
        .trim()
        .to_owned();
    root["antigravity"]["connection-pool"]["idle-conn-timeout"] = Value::from(raw);
    if let Some(sources) = root["plugins"]["store-sources"].as_array_mut() {
        sources.retain_mut(|source| {
            let raw = source.as_str().expect("decoded source").trim().to_owned();
            *source = Value::from(raw.clone());
            !raw.is_empty()
        });
    }
    if root["plugins"]["configs"].is_null() {
        root["plugins"]["configs"] = Value::Object(Map::new());
    }
    normalize_provider_keys(root);
    normalize_oauth(root);
    normalize_claude_and_headers(root);
    normalize_payload(root);
    for section in ["antigravity", "devin"] {
        normalize_sensitive(&mut root[section]);
    }
    if let Some(auth) = root["plugins"]["store-auth"].as_array_mut() {
        auth.retain_mut(|auth| {
            for field in [
                "match",
                "token-env",
                "username-env",
                "password-env",
                "header-name",
                "header-value-env",
            ] {
                auth[field] = Value::from(auth[field].as_str().unwrap_or("").trim());
            }
            let kind = auth["type"]
                .as_str()
                .unwrap_or("")
                .trim()
                .to_ascii_lowercase();
            auth["type"] = Value::from(if kind.is_empty() { "none" } else { &kind });
            normalize_list(&mut auth["apply-to"], true);
            if auth["match"] == "" {
                return false;
            }
            let fields = auth.as_object_mut().expect("decoded plugin store auth");
            for (yaml, json) in [
                ("apply-to", "apply_to"),
                ("token-env", "token_env"),
                ("username-env", "username_env"),
                ("password-env", "password_env"),
                ("header-name", "header_name"),
                ("header-value-env", "header_value_env"),
                ("allow-insecure", "allow_insecure"),
            ] {
                // Only decoded YAML fields can supply the normalized JSON aliases.
                fields.remove(json);
                if let Some(value) = fields.remove(yaml)
                    && !value.is_null()
                    && value != ""
                    && value != false
                    && !value.as_array().is_some_and(Vec::is_empty)
                {
                    fields.insert(json.into(), value);
                }
            }
            true
        });
    }
}

pub(super) fn resolve_plugins(root: &mut Value) -> Result<(), ConfigError> {
    let raw = root["plugins"]["dir"]
        .as_str()
        .expect("decoded plugins dir")
        .trim();
    let raw = if raw.is_empty() { "plugins" } else { raw };
    let path = if let Some(remainder) = raw.strip_prefix('~') {
        match std::env::var_os(if cfg!(windows) { "USERPROFILE" } else { "HOME" }) {
            Some(home) if !home.is_empty() => PathBuf::from(home)
                .join(remainder.trim_start_matches(['/', '\\']).replace('\\', "/")),
            _ if root["plugins"]["enabled"] == true => {
                return Err(ConfigError::InvalidConfig(
                    "could not resolve plugins home directory".into(),
                ));
            }
            _ => {
                root["plugins"]["dir"] = Value::from(raw);
                return Ok(());
            }
        }
    } else {
        PathBuf::from(raw)
    };
    let mut clean = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir if clean.file_name().is_some_and(|name| name != "..") => {
                clean.pop();
            }
            Component::ParentDir if clean.has_root() => {}
            component => clean.push(component.as_os_str()),
        }
    }
    root["plugins"]["dir"] = Value::from(
        if clean.as_os_str().is_empty() {
            Path::new(".")
        } else {
            &clean
        }
        .to_string_lossy()
        .into_owned(),
    );
    Ok(())
}

fn normalize_provider_keys(root: &mut Value) {
    for family in [
        "gemini-api-key",
        "interactions-api-key",
        "vertex-api-key",
        "codex-api-key",
        "xai-api-key",
        "meta-api-key",
        "claude-api-key",
        "openai-compatibility",
    ] {
        let Some(entries) = root[family].as_array_mut() else {
            continue;
        };
        let mut seen = HashSet::new();
        entries.retain_mut(|entry| {
            for field in ["prefix", "base-url"] {
                if family == "claude-api-key" && field == "base-url" {
                    continue;
                }
                let raw = entry[field].as_str().unwrap_or("").trim();
                let raw = if field == "prefix" {
                    raw.trim_matches('/')
                } else {
                    raw
                };
                entry[field] = Value::from(if field == "prefix" && raw.contains('/') {
                    ""
                } else {
                    raw
                });
            }
            if family == "openai-compatibility" {
                entry["name"] = Value::from(entry["name"].as_str().unwrap_or("").trim());
            }
            if [
                "gemini-api-key",
                "interactions-api-key",
                "vertex-api-key",
                "meta-api-key",
            ]
            .contains(&family)
            {
                entry["api-key"] = Value::from(entry["api-key"].as_str().unwrap_or("").trim());
            }
            if ["gemini-api-key", "interactions-api-key", "vertex-api-key"].contains(&family) {
                entry["proxy-url"] = Value::from(entry["proxy-url"].as_str().unwrap_or("").trim());
            }
            if let Some(headers) = entry["headers"].as_object() {
                let clean: Map<_, _> = headers
                    .iter()
                    .filter_map(|(key, value)| {
                        let key = key.trim();
                        let value = value.as_str().unwrap_or("").trim();
                        (!key.is_empty() && !value.is_empty())
                            .then(|| (key.to_owned(), Value::from(value)))
                    })
                    .collect();
                entry["headers"] = if clean.is_empty() {
                    Value::Null
                } else {
                    Value::Object(clean)
                };
            }
            if family != "openai-compatibility" {
                normalize_list(&mut entry["excluded-models"], true);
            }
            let api_key = entry["api-key"].as_str().unwrap_or("");
            let base = entry["base-url"].as_str().unwrap_or("");
            if (["codex-api-key", "xai-api-key", "openai-compatibility"].contains(&family)
                && base.is_empty())
                || (["gemini-api-key", "interactions-api-key"].contains(&family)
                    && api_key.is_empty()
                    && base.is_empty())
                || (family == "vertex-api-key" && api_key.is_empty())
                || (family == "meta-api-key" && (api_key.is_empty() || api_key.starts_with("dca:")))
            {
                return false;
            }
            if family == "meta-api-key" && base.is_empty() {
                entry["base-url"] = Value::from("https://api.meta.ai/v1");
            }
            if ["xai-api-key", "meta-api-key"].contains(&family) {
                entry["alpha-search"] = Value::Bool(false);
            }
            if ["gemini-api-key", "interactions-api-key", "vertex-api-key"].contains(&family) {
                let mut identity = String::new();
                if family == "vertex-api-key" {
                    identity.push_str(entry["api-key"].as_str().unwrap_or(""));
                    identity.push('|');
                    identity.push_str(entry["base-url"].as_str().unwrap_or(""));
                    identity.push('\0');
                } else {
                    for field in ["api-key", "base-url", "proxy-url", "prefix"] {
                        identity.push_str(entry[field].as_str().unwrap_or(""));
                        identity.push('\0');
                    }
                    if let Some(headers) = entry["headers"].as_object() {
                        for (name, value) in headers {
                            identity.push_str(name);
                            identity.push('\0');
                            identity.push_str(value.as_str().unwrap_or(""));
                            identity.push('\0');
                        }
                    }
                    identity.push('\0');
                }
                let pool = &entry["connection-pool"];
                if !pool.is_null() {
                    identity.push_str("pool:");
                    if let Some(enabled) = pool["enabled"].as_bool() {
                        identity.push_str(if enabled { "true" } else { "false" });
                    }
                    identity.push('\0');
                    identity.push_str(pool["idle-conn-timeout"].as_str().unwrap_or("").trim());
                    identity.push('\0');
                    if let Some(max) = pool["max-idle-conns-per-host"].as_i64() {
                        identity.push_str(&max.to_string());
                    }
                }
                if !seen.insert(identity) {
                    return false;
                }
            }
            if family == "vertex-api-key" {
                entry["openapi-location"] =
                    Value::from(entry["openapi-location"].as_str().unwrap_or("").trim());
                if let Some(models) = entry["models"].as_array_mut() {
                    models.retain_mut(|model| {
                        for field in ["name", "alias"] {
                            model[field] = Value::from(model[field].as_str().unwrap_or("").trim());
                        }
                        model["name"] != ""
                    });
                }
                normalize_error_rules(&mut entry["request-scoped-errors"]);
            }
            true
        });
    }
}

fn normalize_list(value: &mut Value, lowercase: bool) {
    if let Some(items) = value.as_array_mut() {
        let mut seen = HashSet::new();
        items.retain_mut(|item| {
            let raw = item.as_str().unwrap_or("").trim();
            let raw = if lowercase {
                raw.to_ascii_lowercase()
            } else {
                raw.to_owned()
            };
            let keep = !raw.is_empty() && seen.insert(raw.clone());
            *item = Value::from(raw);
            keep
        });
        if items.is_empty() {
            *value = Value::Null;
        }
    }
}

fn normalize_error_rules(value: &mut Value) {
    if let Some(rules) = value.as_array_mut() {
        rules.retain_mut(|rule| {
            rule["action"] = Value::from(
                rule["action"]
                    .as_str()
                    .unwrap_or("")
                    .trim()
                    .to_ascii_lowercase(),
            );
            for field in ["match", "match-regexr"] {
                if let Some(items) = rule[field].as_array_mut() {
                    items.retain_mut(|item| {
                        let raw = item.as_str().unwrap_or("").trim().to_owned();
                        let keep = !raw.is_empty();
                        *item = Value::from(raw);
                        keep
                    });
                }
            }
            rule["status"].as_i64().is_some_and(|n| n > 0)
                && rule["action"] != ""
                && ["match", "match-regexr"].iter().any(|field| {
                    rule[field]
                        .as_array()
                        .is_some_and(|items| !items.is_empty())
                })
        });
        if rules.is_empty() {
            *value = Value::Null;
        }
    }
}

fn normalize_oauth(root: &mut Value) {
    for field in [
        "oauth-excluded-models",
        "oauth-model-alias",
        "oauth-settings",
        "oauth-request-scoped-errors",
    ] {
        let Some(channels) = root[field].as_object() else {
            continue;
        };
        let mut clean: Map<String, Value> = Map::new();
        // serde_json's map is sorted, matching the source's explicit raw-channel sort.
        for (channel, entries) in channels {
            let channel = channel.trim().to_ascii_lowercase();
            if channel.is_empty() {
                continue;
            }
            if let Some(entries) = entries.as_array() {
                clean
                    .entry(channel)
                    .or_insert_with(|| Value::Array(Vec::new()))
                    .as_array_mut()
                    .expect("array")
                    .extend(entries.iter().cloned());
            }
        }
        for entries in clean.values_mut() {
            if field == "oauth-excluded-models" {
                normalize_list(entries, true);
            } else if field == "oauth-request-scoped-errors" {
                normalize_error_rules(entries);
            } else if let Some(items) = entries.as_array_mut() {
                let mut seen = HashSet::new();
                if field == "oauth-settings" {
                    items.reverse();
                }
                items.retain_mut(|entry| {
                    for key in ["name", "alias", "display-name"] {
                        if let Some(raw) = entry[key].as_str() {
                            entry[key] = Value::from(raw.trim());
                        }
                    }
                    let name = entry["name"].as_str().unwrap_or("");
                    let alias = entry["alias"].as_str().unwrap_or("");
                    if name.is_empty()
                        || (field == "oauth-model-alias" && (alias.is_empty() || name == alias))
                    {
                        return false;
                    }
                    seen.insert(if field == "oauth-settings" {
                        format!(
                            "{}->{}",
                            name.to_ascii_lowercase(),
                            alias.to_ascii_lowercase()
                        )
                    } else {
                        alias.to_ascii_lowercase()
                    })
                });
                if field == "oauth-settings" {
                    items.reverse();
                }
            }
        }
        clean.retain(|_, entries| {
            entries
                .as_array()
                .is_some_and(|entries| !entries.is_empty())
        });
        root[field] = if clean.is_empty() {
            Value::Null
        } else {
            Value::Object(clean)
        };
    }
}

fn normalize_sensitive(value: &mut Value) {
    if let Some(words) = value["sensitive-words-replace"].as_object() {
        let mut clean = Map::new();
        for (key, replacement) in words {
            let trimmed = key.trim();
            if trimmed.is_empty() || (trimmed != key && clean.contains_key(trimmed)) {
                continue;
            }
            clean.insert(trimmed.to_owned(), replacement.clone());
        }
        value["sensitive-words-replace"] = if clean.is_empty() {
            Value::Null
        } else {
            Value::Object(clean)
        };
    }
    if let Some(patterns) = value["sensitive-patterns-replace"].as_array_mut() {
        patterns.retain(|rule| {
            rule["pattern"].as_str().is_some_and(|pattern| {
                !pattern.trim().is_empty() && regex::Regex::new(pattern).is_ok()
            })
        });
        if patterns.is_empty() {
            value["sensitive-patterns-replace"] = Value::Null;
        }
    }
}

fn normalize_cloak(value: &mut Value) {
    if !value.is_object() {
        return;
    }
    let raw = value["entrypoint"].as_str().unwrap_or("").trim();
    let lower = raw.to_ascii_lowercase();
    value["entrypoint"] = Value::from(if ["", "cli", "sdk-cli"].contains(&lower.as_str()) {
        lower
    } else {
        raw.to_owned()
    });
    if value["system-prompt-prefix"]
        .as_str()
        .is_some_and(|raw| raw.trim().is_empty())
    {
        value["system-prompt-prefix"] = Value::from("");
    }
    value["system-prompt-prefix-file"] = Value::from(
        value["system-prompt-prefix-file"]
            .as_str()
            .unwrap_or("")
            .trim(),
    );
}

fn normalize_claude_and_headers(root: &mut Value) {
    normalize_cloak(&mut root["claude"]["cloak"]);
    if let Some(keys) = root["claude-api-key"].as_array_mut() {
        for key in keys {
            let raw = key["fingerprint-profile"].as_str().unwrap_or("").trim();
            let lower = raw.to_ascii_lowercase();
            key["fingerprint-profile"] = Value::from(
                if ["oauth-cli", "claude-code-cli"].contains(&lower.as_str()) {
                    "claude-code-cli"
                } else {
                    raw
                },
            );
            if key["cloak"].is_object() {
                let cloak = &mut key["cloak"];
                cloak["mode"] = Value::from(cloak["mode"].as_str().unwrap_or("").trim());
                if let Some(words) = cloak["sensitive-words"].as_array_mut() {
                    words.retain_mut(|word| {
                        let raw = word.as_str().unwrap_or("").trim().to_owned();
                        let keep = !raw.is_empty();
                        *word = Value::from(raw);
                        keep
                    });
                    if words.is_empty() {
                        cloak["sensitive-words"] = Value::Null;
                    }
                }
                normalize_sensitive(cloak);
                normalize_cloak(cloak);
            }
        }
    }
    for (section, fields) in [
        (
            "codex-header-defaults",
            &["user-agent", "beta-features"][..],
        ),
        (
            "claude-header-defaults",
            &[
                "user-agent",
                "package-version",
                "runtime-version",
                "os",
                "arch",
                "timeout",
                "timezone",
            ][..],
        ),
    ] {
        for field in fields {
            root[section][field] = Value::from(root[section][field].as_str().unwrap_or("").trim());
        }
    }
    root["codex"]["signin-with-chatgpt-identifier"] = Value::from(
        root["codex"]["signin-with-chatgpt-identifier"]
            .as_str()
            .unwrap_or("")
            .trim(),
    );
    for (field, lower) in [
        ("native-entrypoints", true),
        ("anthropic-beta-strip", false),
        ("anthropic-beta-append", false),
    ] {
        normalize_list(&mut root["claude-header-defaults"][field], lower);
    }
    let mode = root["claude-header-defaults"]["client-request-id"]
        .as_str()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    root["claude-header-defaults"]["client-request-id"] = Value::from(
        if ["", "on", "off", "passthrough"].contains(&mode.as_str()) {
            &mode
        } else {
            ""
        },
    );
}

fn normalize_payload(root: &mut Value) {
    for section in ["default-raw", "override-raw"] {
        if let Some(rules) = root["payload"][section].as_array_mut() {
            rules.retain(|rule| {
                rule["params"].as_object().is_some_and(|params| {
                    !params.is_empty()
                        && params.values().all(|value| {
                            value
                                .as_str()
                                .is_none_or(|raw| serde_json::from_str::<Value>(raw).is_ok())
                        })
                })
            });
        }
    }
    if let Some(rules) = root["payload"]["replace"].as_array_mut() {
        rules.retain_mut(|rule| {
            let target = &rule["target"];
            let role = target["role"].as_str().unwrap_or("");
            let all = target["all"] == true;
            let positions = target["positions"].as_array();
            let valid_target = if let Some(paths) = target["paths"].as_array() {
                !paths.is_empty()
                    && paths
                        .iter()
                        .all(|path| path.as_str().is_some_and(|path| !path.trim().is_empty()))
                    && role.is_empty()
                    && !all
                    && positions.is_none_or(Vec::is_empty)
            } else {
                ["system", "developer", "user"].contains(&role)
                    && if all {
                        positions.is_none_or(Vec::is_empty)
                    } else {
                        positions.is_some_and(|positions| !positions.is_empty())
                    }
                    && positions.is_none_or(|positions| {
                        positions
                            .iter()
                            .all(|position| position.as_i64().is_some_and(|n| n > 0))
                    })
            };
            if !valid_target {
                return false;
            }
            let Some(replacements) = rule["replacements"].as_array_mut() else {
                return false;
            };
            if replacements.iter().any(|replacement| {
                replacement.as_object().is_some_and(|replacement| {
                    replacement.len() == 1 && replacement.contains_key("")
                })
            }) {
                return false;
            }
            replacements.retain(|replacement| {
                replacement.as_object().is_some_and(|replacement| {
                    replacement.len() == 1
                        || replacement
                            .get("pattern")
                            .and_then(Value::as_str)
                            .is_some_and(|pattern| {
                                !pattern.is_empty() && regex::Regex::new(pattern).is_ok()
                            })
                })
            });
            !replacements.is_empty()
        });
    }
}
