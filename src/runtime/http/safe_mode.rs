//! Template-key safety follows CLIProxyAPI's internal/safemode and server middleware (MIT).
use crate::config::Config;
use axum::{
    Router,
    body::Body,
    extract::State,
    middleware::{self, Next},
    response::{IntoResponse, Response},
};
use http::{Method, Request, StatusCode, header};
use serde_json::json;
use std::sync::{Arc, RwLock};

const EXAMPLE_KEYS: [&str; 3] = ["your-api-key-1", "your-api-key-2", "your-api-key-3"];
const MANAGEMENT_PATH: &str = "/management.html";
const MANAGEMENT_URL: &str = "/management.html?safe-mode=configure";

fn example_keys(config: &Config) -> impl Iterator<Item = &str> {
    let mut seen = [false; 3];
    config
        .get("api-keys")
        .and_then(serde_json::Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(serde_json::Value::as_str)
        .map(str::trim)
        .filter(move |key| {
            EXAMPLE_KEYS
                .iter()
                .position(|example| example == key)
                .is_some_and(|index| !std::mem::replace(&mut seen[index], true))
        })
}

/// Startup opts in only when template keys are present; later reloads can release that gate.
pub fn should_enable(
    config: &Config,
    command_mode: bool,
    tui_mode: bool,
    standalone: bool,
    cloud_config_missing: bool,
    home_mode: bool,
) -> bool {
    !command_mode
        && !home_mode
        && !cloud_config_missing
        && (!tui_mode || standalone)
        && example_keys(config).next().is_some()
}

pub(super) fn protect(router: Router, config: Arc<RwLock<Arc<Config>>>, enabled: bool) -> Router {
    if !enabled {
        return router;
    }
    let keys = {
        let config = config.read().unwrap_or_else(|error| error.into_inner());
        let mut keys = String::new();
        for key in example_keys(&config) {
            if !keys.is_empty() {
                keys.push(',');
            }
            keys.push_str(key);
        }
        keys
    };
    tracing::error!(
        api_keys = keys,
        "unsafe example API key configured; proxy API endpoints disabled until api-keys is updated"
    );
    router.layer(middleware::from_fn_with_state(config, enforce))
}

async fn enforce(
    State(config): State<Arc<RwLock<Arc<Config>>>>,
    request: Request<Body>,
    next: Next,
) -> Response {
    let config = config
        .read()
        .unwrap_or_else(|error| error.into_inner())
        .clone();
    if example_keys(&config).next().is_none() {
        return next.run(request).await;
    }
    let path = request.uri().path();
    if path == MANAGEMENT_PATH
        && url::form_urlencoded::parse(request.uri().query().unwrap_or_default().as_bytes())
            .find(|(name, _)| name == "safe-mode")
            .is_some_and(|(_, value)| value == "configure")
    {
        return next.run(request).await;
    }
    if matches!(path, "/" | MANAGEMENT_PATH)
        && matches!(*request.method(), Method::GET | Method::HEAD)
    {
        return (
            [
                (header::CONTENT_TYPE, "text/html; charset=utf-8"),
                (header::CACHE_CONTROL, "no-store"),
            ],
            if request.method() == Method::HEAD {
                String::new()
            } else {
                warning_page(&config)
            },
        )
            .into_response();
    }
    if [
        "/v1",
        "/v1beta",
        "/openai/v1",
        "/backend-api/codex",
        "/muse-code",
    ]
    .iter()
    .any(|prefix| {
        path == *prefix
            || path
                .strip_prefix(prefix)
                .is_some_and(|suffix| suffix.starts_with('/'))
    }) {
        let mut response = crate::http::common::json_response(
            StatusCode::FORBIDDEN,
            &json!({
                "error": "unsafe_example_api_key",
                "message": "Proxy API endpoints are disabled because api-keys contains template values. Open /management.html?safe-mode=configure, update api-keys in Management, then retry."
            }),
        );
        response.headers_mut().insert(
            "x-cpa-safe-mode",
            http::HeaderValue::from_static("example-api-key"),
        );
        return response;
    }
    next.run(request).await
}

fn warning_page(config: &Config) -> String {
    let mut page = String::from(
        r#"<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>Example API key detected</title><style>body{margin:0;font-family:Arial,sans-serif;background:#f6f8fa;color:#1f2328}.wrap{max-width:760px;margin:12vh auto;padding:0 24px}.panel{background:#fff;border:1px solid #d0d7de;border-radius:8px;padding:28px;box-shadow:0 8px 24px rgba(140,149,159,.2)}h1{margin:0 0 12px;font-size:28px;line-height:1.25}p{font-size:16px;line-height:1.55}code{background:#f6f8fa;border:1px solid #d0d7de;border-radius:4px;padding:2px 5px}.keys{margin:16px 0;padding-left:22px}.actions{margin-top:24px}.button{display:inline-block;border-radius:6px;background:#0969da;color:#fff;text-decoration:none;font-weight:600;padding:10px 16px}.button:hover{background:#0759b8}</style></head><body><main class="wrap"><section class="panel"><h1>Example API key detected</h1><p>Proxy API endpoints are disabled because the top-level <code>api-keys</code> configuration still contains template values.</p>"#,
    );
    let mut keys = example_keys(config).peekable();
    if keys.peek().is_some() {
        page.push_str(r#"<p>Replace these values before using the proxy:</p><ul class="keys">"#);
        for key in keys {
            // Matches are drawn only from EXAMPLE_KEYS, never arbitrary configuration or request text.
            page.push_str("<li><code>");
            page.push_str(key);
            page.push_str("</code></li>");
        }
        page.push_str("</ul>");
    }
    page.push_str(r#"<p>Set strong random API keys, then retry the proxy endpoint.</p><div class="actions"><a class="button" href=""#);
    page.push_str(MANAGEMENT_URL);
    page.push_str(r#"">Open Management</a></div></section></main></body></html>"#);
    page
}
