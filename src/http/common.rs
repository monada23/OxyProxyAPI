mod file;
pub(crate) use file::serve_file;

use axum::{body::Body, extract::Request, middleware::Next, response::Response};
use http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
use serde_json::{Value, json};
use std::{collections::HashSet, net::IpAddr, sync::Arc};

pub const EXPOSED_HEADERS: &str = "X-CPA-TRACE-ID, X-CPA-VERSION, X-CPA-COMMIT, X-CPA-BUILD-DATE, X-CPA-SUPPORT-PLUGIN, X-CPA-SERVER-ID, X-CPA-HOME-VERSION, X-CPA-HOME-BUILD-DATE, X-SERVER-VERSION, X-SERVER-BUILD-DATE, Location, Retry-After, ETag, X-Request-Id, OpenAI-Request-Id";
const ALLOWED_HEADERS: &str =
    "Authorization, Content-Type, X-Api-Key, X-Goog-Api-Key, Anthropic-Version, Anthropic-Beta";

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
    let base = filtered_upstream_headers(base);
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
) -> Vec<(String, &'static str)> {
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
            candidates.push((value.to_owned(), name));
        }
    }
    let mut query_key = None;
    let mut query_auth = None;
    for (name, value) in url::form_urlencoded::parse(query.unwrap_or("").as_bytes()) {
        match name.as_ref() {
            "key" if query_key.is_none() => query_key = Some(value.into_owned()),
            "auth_token" if query_auth.is_none() => query_auth = Some(value.into_owned()),
            _ => {}
        }
    }
    for (value, source) in [(query_key, "query-key"), (query_auth, "query-auth-token")] {
        if let Some(value) = value.filter(|s| !s.is_empty()) {
            candidates.push((value, source));
        }
    }
    candidates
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
        let address = canonical_ip(address);
        match (address, peer) {
            (IpAddr::V4(network), IpAddr::V4(peer)) if prefix <= 32 => {
                let mask = if prefix == 0 {
                    0
                } else {
                    u32::MAX << (32 - prefix)
                };
                u32::from(network) & mask == u32::from(peer) & mask
            }
            (IpAddr::V6(network), IpAddr::V6(peer)) if prefix <= 128 => {
                let mask = if prefix == 0 {
                    0
                } else {
                    u128::MAX << (128 - prefix)
                };
                u128::from(network) & mask == u128::from(peer) & mask
            }
            _ => false,
        }
    })
}

pub(crate) fn resolve_client_ip(
    direct: Option<IpAddr>,
    headers: &HeaderMap,
    entries: &[String],
) -> Option<IpAddr> {
    let direct = canonical_ip(direct?);
    if !trusted_proxy(direct, entries) {
        return Some(direct);
    }
    if let Some(forwarded) = headers
        .get("x-forwarded-for")
        .and_then(|value| value.to_str().ok())
    {
        if let Ok(mut addresses) = forwarded
            .split(',')
            .map(|item| item.trim().parse::<IpAddr>().map(canonical_ip))
            .collect::<Result<Vec<_>, _>>()
        {
            if !addresses.is_empty() {
                addresses.push(direct);
                while addresses.len() > 1
                    && trusted_proxy(*addresses.last().expect("nonempty chain"), entries)
                {
                    addresses.pop();
                }
                return addresses.last().copied();
            }
        }
    }
    headers
        .get("x-real-ip")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse().ok())
        .map(canonical_ip)
        .or(Some(direct))
}

#[cfg(test)]
mod client_ip_tests {
    use super::*;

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
            resolve_client_ip(Some("10.0.0.1".parse().unwrap()), &headers, &frozen.0),
            Some("203.0.113.2".parse().unwrap())
        );
        assert_eq!(
            resolve_client_ip(Some("203.0.113.5".parse().unwrap()), &headers, &frozen.0),
            Some("203.0.113.5".parse().unwrap())
        );
        assert_eq!(
            resolve_client_ip(Some("10.0.0.1".parse().unwrap()), &headers, &[]),
            Some("10.0.0.1".parse().unwrap())
        );
    }
}
