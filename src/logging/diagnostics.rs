use regex::Regex;
use std::sync::LazyLock;

static INLINE: LazyLock<[Regex; 4]> = LazyLock::new(|| {
    [
        Regex::new(
            r#"(?i)(^|[?&\s\"'(=,:;\[]|\\u0026|\\u003f)plt=(?:\[redacted\]|[^\s&\"'<>\\,;)}\]])+"#,
        )
        .unwrap(),
        Regex::new(r"\bya29\.[A-Za-z0-9._-]+").unwrap(),
        Regex::new(r"\b1//[A-Za-z0-9._-]+").unwrap(),
        Regex::new(r"\bsk-[A-Za-z0-9._-]{16,}").unwrap(),
    ]
});
static EXPIRED: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)access token expired").unwrap());
static ASSIGNMENT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"(?i)([\"']?(?:access[\s_-]*token|refresh[\s_-]*token|id[\s_-]*token|api[\s_-]*key|client[\s_-]*secret|private[\s_-]*key|proxy[\s_-]*authorization|authorization|password|credential|token|secret)[\"']?\s*[:=]\s*)(?:(?:bearer|basic)\s+[^\s,;]+|\"(?:\\.|[^\"])*\"|'(?:\\.|[^'])*'|[^\s,;&}\]]+)"#).unwrap()
});
static AUTHORIZATION: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)\b(bearer|basic)\s+[^\s,;]+").unwrap());
static USERINFO: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)([a-z][a-z0-9+.-]*://)[^/\s@]+@").unwrap());
static STATUS: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)\bstatus(?:\s+code)?\s*[:=]?\s*([1-5][0-9]{2})\b").unwrap());

pub fn redact_credential_secrets(message: &str) -> String {
    let mut result = INLINE[0]
        .replace_all(message, "${1}plt=[REDACTED]")
        .into_owned();
    for pattern in &INLINE[1..] {
        result = pattern.replace_all(&result, "[REDACTED]").into_owned();
    }
    result
}

pub fn hide_api_key(key: &str) -> String {
    let bytes = key.as_bytes();
    let n = if bytes.len() > 8 {
        4
    } else if bytes.len() > 4 {
        2
    } else if bytes.len() > 2 {
        1
    } else {
        return key.to_owned();
    };
    format!(
        "{}...{}",
        String::from_utf8_lossy(&bytes[..n]),
        String::from_utf8_lossy(&bytes[bytes.len() - n..])
    )
}
pub fn mask_header(key: &str, value: &str) -> String {
    let key = key.trim().to_ascii_lowercase();
    if key == "copilot-session-token" {
        return "[REDACTED]".into();
    }
    if key.contains("authorization") {
        return match value.trim().split_once(' ') {
            Some((scheme, credential)) => format!("{scheme} {}", hide_api_key(credential)),
            None => hide_api_key(value),
        };
    }
    if ["api-key", "apikey", "token", "secret", "cookie"]
        .iter()
        .any(|p| key.contains(p))
    {
        return hide_api_key(value);
    }
    value.to_owned()
}
pub fn mask_query(url: &str) -> String {
    let Some((path, query)) = url.split_once('?') else {
        return url.to_owned();
    };
    let mut output = String::with_capacity(url.len());
    output.push_str(path);
    output.push('?');
    for (i, part) in query.split('&').enumerate() {
        if i > 0 {
            output.push('&');
        }
        let (key, value) = part.split_once('=').unwrap_or((part, ""));
        let decoded_key = url::form_urlencoded::parse(key.as_bytes())
            .next()
            .map(|(k, _)| k.to_ascii_lowercase())
            .unwrap_or_default();
        let normalized = decoded_key.trim().trim_end_matches("[]");
        if normalized == "key"
            || normalized == "value"
            || ["api-key", "apikey", "api_key", "token", "secret"]
                .iter()
                .any(|part| normalized.contains(part))
        {
            let decoded = url::form_urlencoded::parse(format!("v={value}").as_bytes())
                .next()
                .map(|(_, v)| v.into_owned())
                .unwrap_or_else(|| value.into());
            output.push_str(key);
            output.push('=');
            output.extend(url::form_urlencoded::byte_serialize(
                hide_api_key(decoded.trim()).as_bytes(),
            ));
        } else {
            output.push_str(part);
        }
    }
    output
}
fn prefix(s: &str, count: usize) -> (&str, bool) {
    match s.char_indices().nth(count) {
        Some((index, _)) => (&s[..index], true),
        None => (s, false),
    }
}
pub(super) fn redact_app_text(message: &str) -> String {
    let message = USERINFO.replace_all(message, "${1}[REDACTED]@");
    let message = ASSIGNMENT.replace_all(&message, "${1}\"[REDACTED]\"");
    let message = AUTHORIZATION.replace_all(&message, "${1} [REDACTED]");
    redact_credential_secrets(&message)
}

pub fn safe_diagnostic(message: &str) -> String {
    let (window, truncated) = prefix(message, 856);
    let redacted = redact_credential_secrets(window);
    let (excerpt, excerpt_truncated) = prefix(&redacted, 600);
    let source_truncated = truncated || excerpt_truncated;
    let mut excerpt = excerpt.to_owned();
    if source_truncated
        && !EXPIRED.is_match(&excerpt)
        && let Some(marker) = EXPIRED.find(message)
    {
        excerpt.push_str(" ... ");
        excerpt.push_str(marker.as_str());
    }
    excerpt = excerpt.split_whitespace().collect::<Vec<_>>().join(" ");
    excerpt = redact_app_text(&excerpt);
    let (cut, short) = prefix(&excerpt, 300);
    if !short {
        return if source_truncated && !excerpt.is_empty() {
            format!("{excerpt}...")
        } else {
            excerpt
        };
    }
    let mut output = cut.to_owned();
    if let Some(marker) = EXPIRED.find(&excerpt)
        && marker.end() > cut.len()
    {
        output = format!(
            "{} ... {}",
            prefix(&excerpt, 300 - 5 - marker.as_str().chars().count()).0,
            marker.as_str()
        );
    }
    output.push_str("...");
    output
}

/// Deliberately carries only allowlisted signals, never arbitrary error text.
pub fn safe_error_diagnostic(message: &str) -> String {
    let raw = message.to_lowercase();
    let mut parts = Vec::new();
    if raw.trim() == "eof" {
        parts.push("EOF".to_owned());
    }
    if raw.contains("socks")
        && (raw.contains("authentication failed") || raw.contains("authentication required"))
    {
        parts.push("proxy_authentication_failed".into());
    }
    for (needle, label) in [
        ("socks", "proxy=socks"),
        ("proxyconnect", "proxy_connect_failed"),
        ("proxy connect", "proxy_connect_failed"),
        ("dial ", "dial_failed"),
        ("dial failed", "dial_failed"),
        ("connection refused", "connection_refused"),
        ("connection reset", "connection_reset"),
        ("connection aborted", "connection_aborted"),
        ("stream reset", "stream_reset"),
        ("network is unreachable", "network_unreachable"),
        ("no route to host", "network_unreachable"),
        ("no such host", "dns_not_found"),
        ("server misbehaving", "dns_failure"),
        ("tls handshake timeout", "tls_handshake_timeout"),
        ("i/o timeout", "timeout"),
        ("deadline exceeded", "timeout"),
        ("context canceled", "canceled"),
        ("unexpected eof", "unexpected_EOF"),
        ("certificate", "tls_certificate_error"),
        ("invalid character", "invalid_response_json"),
        ("cannot unmarshal", "invalid_response_json"),
        ("invalid_grant", "oauth_error=invalid_grant"),
        ("refresh_token_expired", "oauth_error=refresh_token_expired"),
        ("refresh_token_revoked", "oauth_error=refresh_token_revoked"),
        ("refresh_token_reused", "oauth_error=refresh_token_reused"),
    ] {
        if raw.contains(needle) && !parts.iter().any(|p| p == label) {
            parts.push(label.to_owned());
        }
    }
    if let Some(status) = STATUS.captures(message) {
        parts.push(format!("status={}", &status[1]));
    }
    if parts.is_empty() {
        parts.push("error_type=*errors.errorString".into());
    }
    parts.join(" ")
}
pub fn summarize_error_body(content_type: &str, bytes: &[u8]) -> String {
    let text = String::from_utf8_lossy(bytes);
    let lower = text.trim().to_lowercase();
    if content_type.to_lowercase().contains("text/html")
        || lower.starts_with("<!doctype html")
        || lower.starts_with("<html")
    {
        let lower = text.to_lowercase();
        if let Some(start) = lower.find("<title")
            && let Some(gt) = lower[start..].find('>')
        {
            let start = start + gt + 1;
            if let Some(end) = lower[start..].find("</title>") {
                let title = decode_html(&text[start..start + end])
                    .split_whitespace()
                    .collect::<Vec<_>>()
                    .join(" ");
                if !title.is_empty() {
                    return redact_credential_secrets(&title);
                }
            }
        }
        return "[html body omitted]".into();
    }
    if let Ok(value) = serde_json::from_slice::<serde_json::Value>(bytes)
        && let Some(message) = value
            .pointer("/error/message")
            .and_then(serde_json::Value::as_str)
            .filter(|v| !v.is_empty())
    {
        return redact_credential_secrets(message);
    }
    redact_credential_secrets(&text)
}
fn decode_html(text: &str) -> String {
    let mut result = String::new();
    let mut rest = text;
    while let Some(start) = rest.find('&') {
        result.push_str(&rest[..start]);
        rest = &rest[start + 1..];
        if let Some(number) = rest.strip_prefix('#') {
            let (number, radix, prefix) = if number.starts_with(['x', 'X']) {
                (&number[1..], 16, 2)
            } else {
                (number, 10, 1)
            };
            let count = number
                .bytes()
                .take_while(|byte| {
                    if radix == 16 {
                        byte.is_ascii_hexdigit()
                    } else {
                        byte.is_ascii_digit()
                    }
                })
                .count();
            if count > 0 {
                let mut code = u32::from_str_radix(&number[..count], radix).unwrap_or(0xfffd);
                if (0x80..=0x9f).contains(&code) {
                    code = [
                        0x20ac, 0x81, 0x201a, 0x192, 0x201e, 0x2026, 0x2020, 0x2021, 0x2c6, 0x2030,
                        0x160, 0x2039, 0x152, 0x8d, 0x17d, 0x8f, 0x90, 0x2018, 0x2019, 0x201c,
                        0x201d, 0x2022, 0x2013, 0x2014, 0x2dc, 0x2122, 0x161, 0x203a, 0x153, 0x9d,
                        0x17e, 0x178,
                    ][(code - 0x80) as usize];
                }
                result.push(if code == 0 {
                    '\u{fffd}'
                } else {
                    char::from_u32(code).unwrap_or('\u{fffd}')
                });
                rest = &rest[prefix + count..];
                if rest.starts_with(';') {
                    rest = &rest[1..];
                }
                continue;
            }
        }
        let length = rest
            .bytes()
            .take_while(|b| b.is_ascii_alphanumeric() || *b == b';')
            .take(33)
            .count();
        let mut matched = false;
        for length in (1..=length).rev() {
            if let Ok(index) = super::html_entities::ENTITIES
                .binary_search_by_key(&&rest[..length], |entry| entry.0)
            {
                result.push_str(super::html_entities::ENTITIES[index].1);
                rest = &rest[length..];
                matched = true;
                break;
            }
        }
        if !matched {
            result.push('&');
        }
    }
    result.push_str(rest);
    result
}

// CPA conductor_cooldown.go: redact full diagnostics before and after truncation.
pub(crate) fn sanitize_renewal_message(raw: &str) -> String {
    if raw.is_empty() {
        return String::new();
    }
    use regex::Regex;
    use std::sync::LazyLock;
    static PATTERNS: LazyLock<[(Regex, &str); 7]> = LazyLock::new(|| {
        [
        (Regex::new(r#"(?i)https?://[^\s\"'<>\\]+"#).unwrap(), "[redacted-url]"),
        (Regex::new(r"\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]+)?\b").unwrap(), "[redacted-token]"),
        (Regex::new(r#"(?i)\bBearer\s+[^\s\"',}\\]+"#).unwrap(), "Bearer [redacted]"),
        (Regex::new(r#"(?i)\b(access_token|refresh_token|id_token|client_secret|code_verifier|code_challenge|authorization)\s*([=:]|\"\s*:\s*\")\s*(?:(?:bearer|basic|token)\s+)?([^\s\"&',}\\]+)"#).unwrap(), "${1}=[redacted]"),
        (Regex::new(r#"(?i)(?:[?&]|\b)(code|state)=([^\s\"&',}\\]+)"#).unwrap(), "${1}=[redacted]"),
        (Regex::new(r#"(?i)(code|state)%3[dD]([^\s\"&',}\\%]+)"#).unwrap(), "${1}=[redacted]"),
        (Regex::new(r#"(?i)(\"state\"\s*:\s*)\"([^\"]*)(?:\"|$)"#).unwrap(), "${1}\"[redacted]\""),
    ]
    });
    static CODE: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r#"(?i)(\"code\"\s*:\s*)\"([^\"]*)(?:\"|$)"#).unwrap());
    let redact = |raw: &str| {
        let mut result = raw.to_owned();
        for (pattern, replacement) in PATTERNS.iter() {
            result = pattern.replace_all(&result, *replacement).into_owned();
        }
        CODE.replace_all(&result, |captures: &regex::Captures<'_>| {
            if captures[0].ends_with('"')
                && matches!(
                    captures[2].trim().to_ascii_lowercase().as_str(),
                    "refresh_outcome_unknown"
                        | "refresh_token_reused"
                        | "refresh_token_expired"
                        | "refresh_token_invalidated"
                        | "token_revoked"
                        | "invalid_grant"
                        | "invalid_client"
                        | "invalid_request"
                        | "invalid_request_error"
                        | "unauthorized"
                        | "rate_limit_exceeded"
                        | "insufficient_quota"
                        | "billing_hard_limit_reached"
                        | "account_deactivated"
                        | "context_length_exceeded"
                        | "server_error"
                        | "service_unavailable"
                        | "bad_gateway"
                        | "model_not_found"
                )
            {
                captures[0].to_owned()
            } else {
                format!("{}\"[redacted]\"", &captures[1])
            }
        })
        .into_owned()
    };
    redact(&safe_diagnostic(&redact(raw)))
}
