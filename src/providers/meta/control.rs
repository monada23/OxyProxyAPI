use super::*;

/// Muse auxiliary requests are origin-relative, not relative to the inference /v1 path.
pub fn control_url(credential: &CredentialSnapshot, path: &str) -> Result<url::Url, ExecutionError> {
    let base = credential.attributes.get("base_url").map(String::as_str).filter(|v| !v.trim().is_empty())
        .or_else(|| credential.metadata.get("base_url").and_then(Value::as_str).filter(|v| !v.trim().is_empty()))
        .or_else(|| credential.metadata.get("api_base_url").and_then(Value::as_str).filter(|v| !v.trim().is_empty()))
        .unwrap_or(auth::DEFAULT_BASE).trim();
    let mut origin = url::Url::parse(base).ok().filter(|url| matches!(url.scheme(), "http" | "https") && url.host_str().is_some())
        .ok_or_else(|| error(StatusCode::BAD_GATEWAY, format!("muse code: invalid Meta base_url {base:?}")))?;
    let route = path.split_once('?').map_or(path, |(path, _)| path);
    if !matches!(route, "/muse-code/config" | "/muse-code/search" | "/muse-code/browser_open") {
        return Err(error(StatusCode::NOT_FOUND, "unknown Muse Code control endpoint"));
    }
    let _ = origin.set_username("");
    let _ = origin.set_password(None);
    origin.set_path("/");
    origin.set_query(None);
    origin.set_fragment(None);
    origin.join(path).map_err(|e| error(StatusCode::BAD_GATEWAY, e.to_string()))
}
