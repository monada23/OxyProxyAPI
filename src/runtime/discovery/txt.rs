use super::DiscoveredService;
use crate::runtime::{Result, RuntimeError};
use std::collections::{BTreeMap, HashSet};
#[derive(Clone, Debug)]
pub struct TxtOptions {
    pub path: String,
    pub product: String,
    pub protocols: Vec<String>,
    pub tls: bool,
    pub auth_required: bool,
    pub auth_methods: Vec<String>,
    pub instance_id: String,
    pub node_role: String,
}
impl Default for TxtOptions {
    fn default() -> Self {
        Self {
            path: "/".into(),
            product: "cliproxyapi".into(),
            protocols: [
                "chat-completions",
                "responses",
                "messages",
                "generate-content",
                "interactions",
            ]
            .map(str::to_owned)
            .into(),
            tls: false,
            auth_required: true,
            auth_methods: vec!["api_key".into()],
            instance_id: String::new(),
            node_role: "standalone".into(),
        }
    }
}
fn printable(value: &str) -> bool {
    value.bytes().all(|byte| (0x20..=0x7e).contains(&byte))
}
fn token(value: &str) -> bool {
    !value.is_empty()
        && value.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'_')
        })
}
fn mount(value: &str) -> bool {
    value == "/"
        || (value.len() > 1
            && value.starts_with('/')
            && !value.ends_with('/')
            && value
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"/-._~!$&'()*+,;=:@".contains(&byte))
            && value[1..]
                .split('/')
                .all(|segment| !matches!(segment, "" | "." | "..")))
}
fn route(protocol: &str) -> Option<(&'static str, &'static str, &'static str)> {
    Some(match protocol {
        "chat-completions" => ("/v1", "/chat/completions", "api_openai"),
        "completions" => ("/v1", "/completions", "api_openai"),
        "responses" | "responses-ws" => ("/v1", "/responses", "api_openai"),
        "realtime" => ("/v1", "/realtime", "api_openai"),
        "images" => ("/v1", "/images/generations", "api_openai"),
        "videos" => ("/v1", "/videos", "api_openai"),
        "audio" => ("/v1", "/audio/speech", "api_openai"),
        "search" => ("/v1", "/alpha/search", "api_openai"),
        "messages" => ("/v1", "/messages", "api_anthropic"),
        "count-tokens" => ("/v1", "/messages/count_tokens", "api_anthropic"),
        "generate-content" => ("/v1beta", "/models/{model}:generateContent", "api_gemini"),
        "interactions" => ("/v1beta", "/interactions", "api_gemini"),
        _ => return None,
    })
}
fn list(value: &str, draft: bool) -> Vec<String> {
    let mut seen = HashSet::new();
    value
        .split(',')
        .map(|item| if draft { item } else { item.trim() })
        .filter(|item| {
            !item.is_empty() && (draft || item.len() <= 64) && seen.insert((*item).to_owned())
        })
        .take(32)
        .map(str::to_owned)
        .collect()
}
pub fn build_txt_records(options: &TxtOptions) -> Result<Vec<String>> {
    let path = if options.path.is_empty() {
        "/"
    } else {
        &options.path
    };
    if !mount(path) {
        return Err(RuntimeError::Invalid("discovery: invalid TXT path".into()));
    }
    let mut records = vec![
        "txtvers=1".into(),
        format!("path={path}"),
        format!("tls={}", u8::from(options.tls)),
        format!("auth={}", u8::from(options.auth_required)),
    ];
    let mut total = records.iter().map(|record| record.len() + 1).sum::<usize>();
    if total > 400 || records.iter().any(|record| record.len() > 255) {
        return Err(RuntimeError::Invalid(
            "discovery: required TXT records exceed wire budget".into(),
        ));
    }
    if options
        .protocols
        .iter()
        .chain(&options.auth_methods)
        .any(|value| !token(value))
        || [&options.product, &options.instance_id, &options.node_role]
            .iter()
            .any(|value| !printable(value))
    {
        return Err(RuntimeError::Invalid(
            "discovery: invalid TXT token or value".into(),
        ));
    }
    let unique = |values: &[String]| {
        let mut seen = HashSet::new();
        values
            .iter()
            .filter(|value| seen.insert(value.as_str()))
            .map(String::as_str)
            .collect::<Vec<_>>()
            .join(",")
    };
    for (key, value) in [
        ("protocols", unique(&options.protocols)),
        ("auth_type", unique(&options.auth_methods)),
        ("product", options.product.clone()),
        ("id", options.instance_id.clone()),
        ("role", options.node_role.clone()),
    ] {
        if value.is_empty() {
            continue;
        }
        let record = format!("{key}={value}");
        if record.len() <= 255 && total + record.len() + 1 <= 400 {
            total += record.len() + 1;
            records.push(record);
        }
    }
    Ok(records)
}
pub fn apply_txt_records(service: &mut DiscoveredService, records: &[String]) -> bool {
    if records.len() > 64
        || records.iter().any(|record| record.len() > 255)
        || records.iter().map(|record| record.len() + 1).sum::<usize>() > 16 * 1024
    {
        return false;
    }
    let mut parsed = BTreeMap::new();
    for record in records {
        let (key, value) = record.split_once('=').unwrap_or((record, ""));
        if !key.is_empty() && printable(key) {
            parsed
                .entry(key.to_ascii_lowercase())
                .or_insert_with(|| value.to_owned());
        }
    }
    service.raw_txt = parsed;
    let parsed = &service.raw_txt;
    let get = |key: &str| parsed.get(key).map(String::as_str).unwrap_or_default();
    service.product = get("product").into();
    service.path.clear();
    service.instance_id.clear();
    service.node_role.clear();
    service.protocols.clear();
    service.auth_methods.clear();
    service.endpoints.clear();
    service.auth_required = false;
    service.tls = false;
    let draft = parsed.contains_key("txtvers");
    service.version = get(if draft { "txtvers" } else { "version" }).into();
    if service.version != "1" {
        return false;
    }
    let tls = match get("tls") {
        "1" => true,
        "0" => false,
        _ => return false,
    };
    if draft {
        if records.iter().map(|record| record.len() + 1).sum::<usize>() > 400 {
            return false;
        }
        for key in [
            "txtvers",
            "path",
            "tls",
            "auth",
            "protocols",
            "auth_type",
            "product",
            "id",
            "role",
        ] {
            if parsed
                .get(key)
                .is_some_and(|value| value.is_empty() || !printable(value))
            {
                return false;
            }
        }
        let auth = match get("auth") {
            "1" => true,
            "0" => false,
            _ => return false,
        };
        let path = get("path");
        if !mount(path) {
            return false;
        }
        for key in ["protocols", "auth_type"] {
            if parsed
                .get(key)
                .is_some_and(|value| value.split(',').any(|value| !token(value)))
            {
                return false;
            }
        }
        service.path = path.into();
        service.tls = tls;
        service.auth_required = auth;
        service.instance_id = get("id").into();
        service.node_role = get("role").into();
        service.protocols = list(get("protocols"), true)
            .into_iter()
            .filter(|value| route(value).is_some())
            .collect();
        service.auth_methods = list(get("auth_type"), true)
            .into_iter()
            .filter(|value| matches!(value.as_str(), "api_key" | "oauth"))
            .collect();
        for protocol in &service.protocols {
            let (version, suffix, _) = route(protocol).unwrap();
            service.endpoints.insert(
                protocol.clone(),
                format!("{}{version}{suffix}", if path == "/" { "" } else { path }),
            );
        }
        true
    } else {
        service.auth_required = match get("auth_required") {
            "true" => true,
            "false" => false,
            _ => return false,
        };
        service.tls = tls;
        service.instance_id = get("instance_id").into();
        service.node_role = get("node_role").into();
        service.protocols = list(get("protocols"), false);
        service.auth_methods = list(get("auth_methods"), false);
        if !parsed.contains_key("protocols") {
            for key in ["api_openai", "api_anthropic", "api_gemini"] {
                let base = get(key);
                if mount(base) {
                    service.endpoints.insert(key.into(), base.into());
                }
            }
        }
        for protocol in &service.protocols {
            if let Some((_, suffix, key)) = route(protocol) {
                let base = get(key);
                if mount(base) {
                    service.endpoints.insert(
                        protocol.clone(),
                        format!("{}{suffix}", if base == "/" { "" } else { base }),
                    );
                }
            }
        }
        !service.endpoints.is_empty()
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn schema_and_legacy_routes() {
        let options = TxtOptions {
            path: "/gateway".into(),
            ..Default::default()
        };
        let records = build_txt_records(&options).unwrap();
        let mut service = DiscoveredService::default();
        assert!(apply_txt_records(&mut service, &records));
        assert_eq!(service.endpoints["responses"], "/gateway/v1/responses");
        assert_eq!(service.auth_methods, ["api_key"]);
        assert_eq!(service.node_role, "standalone");
        let legacy = [
            "version=1",
            "tls=0",
            "auth_required=true",
            "api_openai=/v1",
            "protocols=responses",
        ]
        .map(str::to_owned);
        assert!(apply_txt_records(&mut service, &legacy));
        assert_eq!(service.endpoints["responses"], "/v1/responses");
        assert!(service.path.is_empty());
    }
    #[test]
    fn malformed_draft_cannot_become_legacy() {
        let mut service = DiscoveredService::default();
        for records in [
            vec!["txtvers=1", "path=//host", "tls=0", "auth=1"],
            vec![
                "txtvers=2",
                "version=1",
                "path=/",
                "tls=0",
                "auth=1",
                "auth_required=true",
                "api_openai=/v1",
            ],
            vec!["txtvers=1", "path=/", "tls=true", "auth=1"],
            vec![
                "txtvers=1",
                "path=/",
                "tls=0",
                "auth=1",
                "protocols=Responses",
            ],
        ] {
            assert!(!apply_txt_records(
                &mut service,
                &records.into_iter().map(str::to_owned).collect::<Vec<_>>()
            ));
        }
    }
}
