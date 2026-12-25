mod file;
pub(crate) use file::serve_file;

use axum::{body::Body, extract::Request, middleware::Next, response::Response};
use http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
use serde_json::{Value, json};
use std::{borrow::Cow, collections::HashSet, net::IpAddr, sync::Arc};

pub const EXPOSED_HEADERS: &str = "X-CPA-TRACE-ID, X-CPA-VERSION, X-CPA-COMMIT, X-CPA-BUILD-DATE, X-CPA-SUPPORT-PLUGIN, X-CPA-SERVER-ID, X-CPA-HOME-VERSION, X-CPA-HOME-BUILD-DATE, X-SERVER-VERSION, X-SERVER-BUILD-DATE, Location, Retry-After, ETag, X-Request-Id, OpenAI-Request-Id";
const ALLOWED_HEADERS: &str =
    "Authorization, Content-Type, X-Api-Key, X-Goog-Api-Key, Anthropic-Version, Anthropic-Beta";

pub(crate) fn is_codex_client_user_agent(user_agent: &str) -> bool {
    let user_agent = user_agent.trim().to_lowercase();
    [
        "codex-desktop",
        "codex desktop",
        "codex-rs",
        "codex_cli_rs",
        "codex-tui",
        "codex_exec",
        "codex-acp",
        "codex_acp",
    ]
    .iter()
    .any(|marker| user_agent.contains(marker))
}

pub async fn cors(request: Request, next: Next) -> Response {
    let mut allowed = ALLOWED_HEADERS.to_owned();
    let preflight = request.method() == Method::OPTIONS;
    if preflight {
        let mut seen: HashSet<String> = ALLOWED_HEADERS
            .split(", ")
            .map(str::to_ascii_lowercase)
            .collect();
        if let Some(value) = request
            .headers()
            .get("access-control-request-headers")
            .and_then(|v| v.to_str().ok())
        {
            for header in value.split(',').map(str::trim).filter(|h| !h.is_empty()) {
                if seen.insert(header.to_ascii_lowercase()) {
                    allowed.push_str(", ");
                    for (i, part) in header.split('-').enumerate() {
                        if i > 0 {
                            allowed.push('-');
                        }
                        for (n, c) in part.chars().enumerate() {
                            allowed.push(if n == 0 {
                                c.to_ascii_uppercase()
                            } else {
                                c.to_ascii_lowercase()
                            });
                        }
                    }
                }
            }
        }
    }
    let mut response = if preflight {
        Response::builder()
            .status(StatusCode::NO_CONTENT)
            .body(Body::empty())
            .unwrap()
    } else {
        next.run(request).await
    };
    let headers = response.headers_mut();
    headers.insert("access-control-allow-origin", HeaderValue::from_static("*"));
    headers.insert(
        "access-control-allow-methods",
        HeaderValue::from_static("GET, POST, PUT, PATCH, DELETE, OPTIONS"),
    );
    if let Ok(value) = HeaderValue::from_str(&allowed) {
        headers.insert("access-control-allow-headers", value);
    }
    headers.insert(
        "access-control-expose-headers",
        HeaderValue::from_static(EXPOSED_HEADERS),
    );
    if !headers.get_all("vary").iter().any(|v| {
        v.to_str().is_ok_and(|s| {
            s.split(',')
                .any(|p| p.trim().eq_ignore_ascii_case("accept-encoding"))
        })
    }) {
        headers.append("vary", HeaderValue::from_static("Accept-Encoding"));
    }
    response
}

pub fn json_response(status: StatusCode, value: &Value) -> Response {
    let mut response = Response::new(Body::from(value.to_string()));
    *response.status_mut() = status;
    response.headers_mut().insert(
        "content-type",
        HeaderValue::from_static("application/json; charset=utf-8"),
    );
    response
}

pub fn error_body(status: StatusCode, message: &str, terminal_auth: bool) -> Value {
    let message = if message.trim().is_empty() {
        status.canonical_reason().unwrap_or("Internal Server Error")
    } else {
        message
    };
    let parsed = serde_json::from_str::<Value>(message.trim()).ok();
    if terminal_auth {
        let text = parsed
            .as_ref()
            .and_then(|v| {
                v.get("message")
                    .or_else(|| v.get("error").and_then(|v| v.get("message")))
            })
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or(message);
        return json!({"error":{"message":text,"type":"authentication_error","code":"upstream_authentication_required","retryable":false}});
    }
    if let Some(value) = parsed {
        return value;
    }
    let (kind, code) = match status {
        StatusCode::UNAUTHORIZED => ("authentication_error", "invalid_api_key"),
        StatusCode::FORBIDDEN => ("permission_error", "insufficient_quota"),
        StatusCode::TOO_MANY_REQUESTS => ("rate_limit_error", "rate_limit_exceeded"),
        StatusCode::NOT_FOUND => ("invalid_request_error", "model_not_found"),
        StatusCode::REQUEST_TIMEOUT => ("server_error", "request_timeout"),
        s if s.is_server_error() => ("server_error", "internal_server_error"),
        _ => ("invalid_request_error", ""),
    };
    let mut error = json!({"message":message,"type":kind});
    if !code.is_empty() {
        error["code"] = Value::from(code);
    }
    json!({"error":error})
}

pub fn filtered_upstream_headers(source: &HeaderMap) -> HeaderMap {
    let scoped: HashSet<&str> = source
        .get_all("connection")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(',').map(str::trim))
        .collect();
    let mut result = HeaderMap::with_capacity(source.len());
    for (name, value) in source {
        let key = name.as_str();
        if matches!(
            key,
            "connection"
                | "keep-alive"
                | "proxy-authenticate"
                | "proxy-authorization"
                | "te"
                | "trailer"
                | "transfer-encoding"
                | "upgrade"
                | "set-cookie"
                | "content-length"
                | "content-encoding"
                | "access-control-allow-credentials"
                | "access-control-allow-headers"
                | "access-control-allow-methods"
                | "access-control-allow-origin"
                | "access-control-expose-headers"
                | "access-control-max-age"
                | "x-cpa-trace-id"
        ) || scoped.iter().any(|s| s.eq_ignore_ascii_case(key))
            || [
                "x-litellm-",
                "helicone-",
                "x-portkey-",
                "cf-aig-",
                "x-kong-",
                "x-bt-",
            ]
            .iter()
            .any(|prefix| key.starts_with(prefix))
        {
            continue;
        }
        result.append(name.clone(), value.clone());
    }
    result
}

pub fn downstream_headers_after_interceptors(
    base: &HeaderMap,
    current: &HeaderMap,
    passthrough: bool,
) -> HeaderMap {
    let current = filtered_upstream_headers(current);
    if passthrough {
        return current;
    }
    let mut changed = HeaderMap::new();
    for name in current.keys() {
        if base.get_all(name).iter().eq(current.get_all(name).iter()) {
            continue;
        }
        for value in current.get_all(name) {
            changed.append(name.clone(), value.clone());
        }
    }
    changed
}

pub fn authentication_candidates(
    headers: &HeaderMap,
    query: Option<&str>,
) -> Vec<(Vec<u8>, &'static str)> {
    let authorization = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let bearer = match authorization.split_once(' ') {
        Some((scheme, token)) if scheme.eq_ignore_ascii_case("bearer") => token.trim(),
        _ => authorization,
    };
    let mut candidates = Vec::with_capacity(5);
    for (name, value) in [
        ("authorization", bearer),
        (
            "x-goog-api-key",
            headers
                .get("x-goog-api-key")
                .and_then(|v| v.to_str().ok())
                .unwrap_or(""),
        ),
        (
            "x-api-key",
            headers
                .get("x-api-key")
                .and_then(|v| v.to_str().ok())
                .unwrap_or(""),
        ),
    ] {
        if !value.is_empty() {
            candidates.push((value.as_bytes().to_vec(), name));
        }
    }
    let mut query_key = None;
    let mut query_auth = None;
    for pair in query.unwrap_or("").split('&') {
        if pair.contains(';') {
            continue;
        }
        let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
        let Some(name) = decode_auth_query_component(name) else {
            continue;
        };
        match name.as_ref() {
            b"key" if query_key.is_none() => query_key = decode_auth_query_component(value),
            b"auth_token" if query_auth.is_none() => {
                query_auth = decode_auth_query_component(value)
            }
            _ => {}
        }
    }
    for (value, source) in [(query_key, "query-key"), (query_auth, "query-auth-token")] {
        if let Some(value) = value.filter(|s| !s.is_empty()) {
            candidates.push((value.into_owned(), source));
        }
    }
    candidates
}

fn decode_auth_query_component(value: &str) -> Option<std::borrow::Cow<'_, [u8]>> {
    let Some(start) = value.bytes().position(|byte| matches!(byte, b'+' | b'%')) else {
        return Some(std::borrow::Cow::Borrowed(value.as_bytes()));
    };
    let mut decoded = Vec::with_capacity(value.len());
    decoded.extend_from_slice(&value.as_bytes()[..start]);
    let mut bytes = value.as_bytes()[start..].iter().copied();
    while let Some(byte) = bytes.next() {
        decoded.push(match byte {
            b'+' => b' ',
            b'%' => {
                let high = (bytes.next()? as char).to_digit(16)?;
                let low = (bytes.next()? as char).to_digit(16)?;
                ((high << 4) | low) as u8
            }
            _ => byte,
        });
    }
    Some(std::borrow::Cow::Owned(decoded))
}

pub fn write_upstream_headers(destination: &mut HeaderMap, source: &HeaderMap) {
    let filtered = filtered_upstream_headers(source);
    for name in filtered.keys() {
        if !destination.contains_key(name) {
            for value in filtered.get_all(name) {
                destination.append(name.clone(), value.clone());
            }
        }
    }
}

pub fn response_with_body(status: StatusCode, content_type: HeaderValue, body: Body) -> Response {
    let mut response = Response::new(body);
    *response.status_mut() = status;
    response
        .headers_mut()
        .insert(HeaderName::from_static("content-type"), content_type);
    response
}

/// Frozen at listener composition, independently of live configuration reloads.
#[derive(Clone, Default)]
pub(crate) struct TrustedProxies(pub(crate) Arc<[String]>);
impl TrustedProxies {
    pub(crate) fn from_config(config: &Value) -> Self {
        Self(
            config["trusted-proxies"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect(),
        )
    }
}

fn canonical_ip(address: IpAddr) -> IpAddr {
    match address {
        IpAddr::V6(address) => address
            .to_ipv4_mapped()
            .map(IpAddr::V4)
            .unwrap_or(IpAddr::V6(address)),
        address => address,
    }
}
fn trusted_proxy(peer: IpAddr, entries: &[String]) -> bool {
    entries.iter().any(|entry| {
        if let Ok(address) = entry.parse::<IpAddr>() {
            return canonical_ip(address) == peer;
        }
        let Some((address, prefix)) = entry.split_once('/') else {
            return false;
        };
        let Ok(address) = address.parse::<IpAddr>() else {
            return false;
        };
        let Ok(prefix) = prefix.parse::<u8>() else {
            return false;
        };
        match (address, peer) {
            (IpAddr::V4(network), IpAddr::V4(peer)) if prefix <= 32 => {
                let mask = u32::MAX.checked_shl(u32::from(32 - prefix)).unwrap_or(0);
                u32::from(network) & mask == u32::from(peer) & mask
            }
            (IpAddr::V6(network), peer) if prefix <= 128 => {
                let mask = u128::MAX.checked_shl(u32::from(128 - prefix)).unwrap_or(0);
                let network = std::net::Ipv6Addr::from(u128::from(network) & mask);
                match (canonical_ip(IpAddr::V6(network)), peer) {
                    (IpAddr::V4(network), IpAddr::V4(peer)) => {
                        u32::from(network) == u32::from(peer) & mask as u32
                    }
                    (IpAddr::V6(network), IpAddr::V6(peer)) => {
                        u128::from(network) == u128::from(peer) & mask
                    }
                    _ => false,
                }
            }
            _ => false,
        }
    })
}

pub(crate) fn resolve_client_ip<'a>(
    direct: Option<IpAddr>,
    headers: &'a HeaderMap,
    entries: &[String],
) -> Option<Cow<'a, str>> {
    let direct = canonical_ip(direct?);
    if trusted_proxy(direct, entries) {
        for name in ["x-forwarded-for", "x-real-ip"] {
            let Some(value) = headers.get(name).and_then(|value| value.to_str().ok()) else {
                continue;
            };
            let mut hops = value.rsplit(',').peekable();
            while let Some(hop) = hops.next() {
                let text = hop.trim();
                let Ok(address) = text.parse::<IpAddr>() else {
                    break;
                };
                if hops.peek().is_none() || !trusted_proxy(canonical_ip(address), entries) {
                    return Some(Cow::Borrowed(text));
                }
            }
        }
    }
    Some(Cow::Owned(direct.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auth_candidates_keep_valid_query_pairs_and_first_values() {
        for query in [
            "key=%&key=valid&auth_token=token",
            "key=%2&key=valid&auth_token=token",
            "key=%GG&key=valid&auth_token=token",
            "k%ey=ignored&key=valid&auth_token=token",
            "key=ignored;value&key=valid&auth_token=token",
            "key;ignored=ignored&key=valid&auth_token=token",
            "key=valid&auth_token=%GG&auth_token=token",
            "key=valid&key=ignored&auth_token=token&auth_token=ignored",
        ] {
            assert_eq!(
                authentication_candidates(&HeaderMap::new(), Some(query)),
                vec![
                    (b"valid".to_vec(), "query-key"),
                    (b"token".to_vec(), "query-auth-token"),
                ],
                "{query}"
            );
        }
        assert_eq!(
            authentication_candidates(&HeaderMap::new(), Some("key&key=ignored&auth_token=token")),
            vec![(b"token".to_vec(), "query-auth-token")]
        );
        assert_eq!(
            authentication_candidates(
                &HeaderMap::new(),
                Some("key=%FF&key=valid&auth_token=%FE&auth_token=token"),
            ),
            vec![(vec![0xff], "query-key"), (vec![0xfe], "query-auth-token")]
        );
    }

    #[test]
    fn auth_candidates_decode_query_components_in_existing_source_order() {
        let headers = HeaderMap::from_iter([
            (
                HeaderName::from_static("authorization"),
                HeaderValue::from_static("Bearer bearer"),
            ),
            (
                HeaderName::from_static("x-goog-api-key"),
                HeaderValue::from_static("google"),
            ),
            (
                HeaderName::from_static("x-api-key"),
                HeaderValue::from_static("api"),
            ),
        ]);
        assert_eq!(
            authentication_candidates(
                &headers,
                Some("auth%5Ftoken=token%3Dvalue&k%65y=query+key%2B%3B%E2%9C%93")
            ),
            vec![
                (b"bearer".to_vec(), "authorization"),
                (b"google".to_vec(), "x-goog-api-key"),
                (b"api".to_vec(), "x-api-key"),
                ("query key+;✓".as_bytes().to_vec(), "query-key"),
                (b"token=value".to_vec(), "query-auth-token"),
            ]
        );
    }

    #[test]
    fn trusted_chain_ignores_invalid_entries_and_freezes_startup_config() {
        let mut config = json!({"trusted-proxies":["localhost", "bad/33", "10.0.0.0/8", "::1"]});
        let frozen = TrustedProxies::from_config(&config);
        config["trusted-proxies"] = json!(["0.0.0.0/0"]);
        let headers = HeaderMap::from_iter([
            (
                HeaderName::from_static("x-forwarded-for"),
                HeaderValue::from_static("198.51.100.1, 203.0.113.2, 10.0.0.2"),
            ),
            (
                HeaderName::from_static("x-real-ip"),
                HeaderValue::from_static("127.0.0.1"),
            ),
        ]);
        assert_eq!(
            resolve_client_ip(Some("10.0.0.1".parse().unwrap()), &headers, &frozen.0).as_deref(),
            Some("203.0.113.2")
        );
        assert_eq!(
            resolve_client_ip(Some("203.0.113.5".parse().unwrap()), &headers, &frozen.0).as_deref(),
            Some("203.0.113.5")
        );
        assert_eq!(
            resolve_client_ip(Some("10.0.0.1".parse().unwrap()), &headers, &[]).as_deref(),
            Some("10.0.0.1")
        );
    }

    #[test]
    fn forwarded_headers_follow_gin_hop_order_and_preserve_selected_text() {
        let proxies = vec!["10.0.0.0/8".into()];
        for (forwarded, real, expected) in [
            ("garbage, 203.0.113.7, 10.0.0.2", "127.0.0.1", "203.0.113.7"),
            (
                "203.0.113.7, garbage, 10.0.0.2",
                "198.51.100.9, 10.0.0.2",
                "198.51.100.9",
            ),
            ("", "198.51.100.9, 10.0.0.2", "198.51.100.9"),
            (
                " 2001:0DB8:0:0:0:0:0:1 , 10.0.0.2",
                "",
                "2001:0DB8:0:0:0:0:0:1",
            ),
            (" ::ffff:192.0.2.1 , 10.0.0.2", "", "::ffff:192.0.2.1"),
        ] {
            let headers = HeaderMap::from_iter([
                (
                    HeaderName::from_static("x-forwarded-for"),
                    forwarded.parse().unwrap(),
                ),
                (HeaderName::from_static("x-real-ip"), real.parse().unwrap()),
            ]);
            assert_eq!(
                resolve_client_ip(Some("10.0.0.1".parse().unwrap()), &headers, &proxies).as_deref(),
                Some(expected)
            );
        }
    }

    #[test]
    fn mapped_proxy_networks_retain_the_original_mask_width() {
        for (network, peer, trusted) in [
            ("::ffff:10.0.0.0/120", "10.0.0.1", true),
            ("::ffff:10.0.0.0/120", "10.0.1.1", false),
            ("::ffff:10.0.0.1/128", "10.0.0.1", true),
            ("::ffff:10.0.0.1/128", "10.0.0.2", false),
            ("::ffff:10.0.0.0/95", "10.0.0.1", false),
            ("::ffff:10.0.0.0/8", "10.0.0.1", false),
            ("::ffff:10.0.0.0/95", "::fffe:1:1", true),
        ] {
            assert_eq!(
                trusted_proxy(peer.parse().unwrap(), &[network.into()]),
                trusted,
                "{network} contains {peer}"
            );
        }
    }
}
