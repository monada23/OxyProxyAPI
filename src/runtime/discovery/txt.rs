use super::DiscoveredService;
use crate::runtime::{Result, RuntimeError};
use std::collections::{BTreeMap, HashSet, btree_map::Entry};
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
pub(super) fn apply_wire_txt(service: &mut DiscoveredService, mut wire: &[u8]) -> bool {
    let mut records = Vec::new();
    while let Some((&length, remaining)) = wire.split_first() {
        let length = usize::from(length);
        if records.len() == 64 || remaining.len() < length {
            return false;
        }
        records.push(&remaining[..length]);
        wire = &remaining[length..];
    }
    apply_txt_bytes(service, records.iter().copied())
}

pub fn apply_txt_records(service: &mut DiscoveredService, records: &[impl AsRef<str>]) -> bool {
    apply_txt_bytes(
        service,
        records.iter().map(|record| record.as_ref().as_bytes()),
    )
}

fn apply_txt_bytes<'a>(
    service: &mut DiscoveredService,
    records: impl ExactSizeIterator<Item = &'a [u8]> + Clone,
) -> bool {
    let draft = records.clone().any(|record| {
        record
            .split(|byte| *byte == b'=')
            .next()
            .is_some_and(|key| key.eq_ignore_ascii_case(b"txtvers"))
    });
    if records.len() > 64
        || records.clone().any(|record| record.len() > 255)
        || records
            .clone()
            .map(|record| record.len() + 1)
            .sum::<usize>()
            > if draft { 400 } else { 16 * 1024 }
    {
        return false;
    }
    let mut parsed = BTreeMap::new();
    for record in records {
        let mut parts = record.splitn(2, |byte| *byte == b'=');
        let key = parts.next().unwrap();
        let value = parts.next().unwrap_or_default();
        let Ok(key) = std::str::from_utf8(key) else {
            continue;
        };
        if !key.is_empty()
            && printable(key)
            && let Entry::Vacant(entry) = parsed.entry(key.to_ascii_lowercase())
        {
            if draft
                && matches!(
                    entry.key().as_str(),
                    "txtvers"
                        | "path"
                        | "tls"
                        | "auth"
                        | "protocols"
                        | "auth_type"
                        | "product"
                        | "id"
                        | "role"
                )
                && (value.is_empty() || !value.iter().all(|byte| (0x20..=0x7e).contains(byte)))
            {
                return false;
            }
            // Raw TXT is a text display; validation and wire budgets use the original bytes.
            entry.insert(String::from_utf8_lossy(value).into_owned());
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

    #[test]
    fn binary_extensions_preserve_valid_services_and_byte_validation() {
        let base = [
            b"txtvers=1".as_slice(),
            b"path=/gateway",
            b"tls=1",
            b"auth=1",
            b"protocols=responses",
            b"x-binary=\xff\0=\x80",
        ];
        let encode = |records: &[&[u8]]| {
            let mut wire = Vec::new();
            for record in records {
                wire.push(u8::try_from(record.len()).unwrap());
                wire.extend_from_slice(record);
            }
            wire
        };
        let mut service = DiscoveredService::default();
        assert!(apply_wire_txt(&mut service, &encode(&base)));
        assert_eq!(service.endpoints["responses"], "/gateway/v1/responses");
        assert!(service.tls && service.auth_required);
        let mut duplicate = base.to_vec();
        duplicate.push(b"path=\xff");
        duplicate.push(b"\xff=ignored");
        assert!(apply_wire_txt(&mut service, &encode(&duplicate)));
        assert_eq!(service.path, "/gateway");
        let mut records = base.to_vec();
        let mut extension = vec![0xff; 255];
        extension[..2].copy_from_slice(b"x=");
        records.push(&extension);
        let mut tail = vec![0xff; 400 - encode(&records).len() - 1];
        tail[..2].copy_from_slice(b"y=");
        records.push(&tail);
        assert_eq!(encode(&records).len(), 400);
        assert!(apply_wire_txt(&mut service, &encode(&records)));
    }
}
