//! Exact native plugin management/resource routing from pluginhost/management.go.
use super::{
    PluginOperations,
    plugin_operations::{invoke, percent_decode},
};
use crate::{plugin::adapters::PluginAdapter, runtime::plugin_store};
use axum::{
    Router,
    body::{Body, to_bytes},
    extract::State,
    middleware::Next,
    routing::any,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use http::{HeaderMap, HeaderName, HeaderValue, Method, Request, Response, StatusCode};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

const MANAGEMENT: &str = "/v0/management";
const RESOURCES: &str = "/v0/resource/plugins";

#[derive(Default, Deserialize)]
struct Declaration {
    #[serde(default, rename = "Method", alias = "method")]
    method: Option<String>,
    #[serde(default, rename = "Path", alias = "path")]
    path: Option<String>,
    #[serde(default, rename = "Menu", alias = "menu")]
    menu: Option<String>,
    #[serde(default, rename = "Description", alias = "description")]
    description: Option<String>,
}
#[derive(Default, Deserialize)]
struct RegistrationResponse {
    #[serde(default, alias = "Routes")]
    routes: Option<Vec<Declaration>>,
    #[serde(default, alias = "Resources")]
    resources: Option<Vec<Declaration>>,
}
#[derive(Default)]
pub(super) struct ManagementRegistration {
    routes: BTreeMap<String, BTreeSet<String>>,
    resources: BTreeMap<String, (String, String)>,
}
impl ManagementRegistration {
    fn new(id: &str, registration: RegistrationResponse) -> Self {
        let mut result = Self::default();
        for item in registration.routes.into_iter().flatten() {
            let method = item
                .method
                .as_deref()
                .unwrap_or("")
                .trim()
                .to_ascii_uppercase();
            let method = if method.is_empty() { "GET" } else { &method };
            if method.contains([' ', '\t', '\r', '\n']) {
                continue;
            }
            let Some(path) = management_path(item.path.as_deref().unwrap_or("")) else {
                continue;
            };
            if method == "GET" && !item.menu.as_deref().unwrap_or("").trim().is_empty() {
                result.resource(id, item);
            } else if !super::routes::is_builtin_route(&path, method) {
                result
                    .routes
                    .entry(path)
                    .or_default()
                    .insert(method.to_owned());
            }
        }
        for item in registration.resources.into_iter().flatten() {
            result.resource(id, item);
        }
        result
    }
    fn resource(&mut self, id: &str, item: Declaration) {
        if let Some(path) = resource_path(id, item.path.as_deref().unwrap_or("")) {
            self.resources.entry(path).or_insert_with(|| {
                (
                    item.menu.unwrap_or_default().trim().to_owned(),
                    item.description.unwrap_or_default().trim().to_owned(),
                )
            });
        }
    }
    pub(super) fn menus(&self) -> Vec<Value> {
        self.resources.iter().filter(|(_, (menu, _))| !menu.is_empty())
            .map(|(path, (menu, description))| json!({"path":path,"menu":menu,"description":description})).collect()
    }
}
fn management_path(path: &str) -> Option<String> {
    let path = path.trim();
    if path.is_empty() {
        return None;
    }
    let path = if path.starts_with('/') {
        path.to_owned()
    } else {
        format!("/{path}")
    };
    let path = if path.starts_with("/v0/management/") {
        &path[MANAGEMENT.len()..]
    } else {
        &path
    };
    let path = path.trim_end_matches('/');
    if path.is_empty() || path.contains([' ', '\t', '\r', '\n', ':', '*']) {
        return None;
    }
    Some(format!("{MANAGEMENT}{path}"))
}
fn resource_path(id: &str, path: &str) -> Option<String> {
    let id = id.trim();
    let path = path.trim();
    if id.is_empty() || path.is_empty() {
        return None;
    }
    let path = if path.starts_with('/') {
        path.to_owned()
    } else {
        format!("/{path}")
    };
    let base = format!("{RESOURCES}/{id}");
    let legacy = format!("/plugins/{id}");
    let path = if path.starts_with(&format!("{base}/")) {
        &path[base.len()..]
    } else if path.starts_with(&format!("{legacy}/")) {
        &path[legacy.len()..]
    } else {
        &path
    };
    let path = path.trim_end_matches('/');
    if path.is_empty() || path.contains([' ', '\t', '\r', '\n', ':', '*']) || path.contains("..") {
        return None;
    }
    Some(format!("{base}{path}"))
}

impl PluginOperations {
    pub(super) async fn management_registration(
        &self,
        plugin: &Arc<PluginAdapter>,
    ) -> Arc<ManagementRegistration> {
        let mut cache = self.native.lock().await;
        let cached = cache.entry(plugin.native.instance_id()).or_default();
        if let Some(registration) = &cached.management {
            return registration.clone();
        }
        if !plugin.is_active() || plugin.registration.capabilities["management_api"] != true {
            return Arc::new(ManagementRegistration::default());
        }
        let registration = invoke(
            plugin,
            "management.register",
            json!({
                "Plugin":plugin.registration.metadata,
                "BasePath":MANAGEMENT,
                "ResourceBasePath":format!("{RESOURCES}/{}",plugin.native.id()),
            }),
        )
        .await;
        let registration = registration
            .ok()
            .and_then(|value| serde_json::from_value(value).ok())
            .map(|value| ManagementRegistration::new(plugin.native.id(), value))
            .unwrap_or_default();
        let registration = Arc::new(registration);
        cached.management = Some(registration.clone());
        registration
    }

    async fn plugin_http(
        &self,
        request: Request<Body>,
        resource: bool,
    ) -> Result<Response<Body>, Request<Body>> {
        if self.application.home.is_some() || self.application.current_home().is_some() {
            return Err(request);
        }
        let path = percent_decode(request.uri().path());
        if resource {
            if request.method() != Method::GET || !path.starts_with("/v0/resource/plugins/") {
                return Err(request);
            }
        } else if !path.starts_with("/v0/management/")
            || super::routes::is_builtin_route(&path, request.method().as_str())
            || request
                .extensions()
                .get::<super::AuthenticatedManagement>()
                .is_none()
        {
            return Err(request);
        }
        let mut plugins = self.application.management_plugins().await;
        plugins.sort_by(|a, b| {
            b.priority
                .cmp(&a.priority)
                .then_with(|| a.adapter.native.id().cmp(b.adapter.native.id()))
        });
        {
            self.native.lock().await.retain(|instance, _| {
                plugins
                    .iter()
                    .any(|plugin| plugin.adapter.native.instance_id() == *instance)
            });
        }
        let mut selected = None;
        for plugin in plugins {
            let registration = self.management_registration(&plugin.adapter).await;
            let matches = if resource {
                registration.resources.contains_key(&path)
            } else {
                registration
                    .routes
                    .get(&path)
                    .is_some_and(|methods| methods.iter().any(|method| {
                        method.eq_ignore_ascii_case(request.method().as_str())
                    }))
            };
            if matches {
                selected = Some(plugin.adapter);
                break;
            }
        }
        let Some(plugin) = selected else {
            return Err(request);
        };
        if !plugin.is_active() {
            return Err(request);
        }
        let (parts, body) = request.into_parts();
        let body = if resource {
            Value::Null
        } else {
            match to_bytes(body, usize::MAX).await {
                Ok(body) => Value::String(STANDARD.encode(body)),
                Err(error) => {
                    return Ok(plain_error(
                        if crate::runtime::http::body_limit::is_too_large(&error) {
                            413
                        } else {
                            400
                        },
                        "failed to read plugin management request body",
                    ));
                }
            }
        };
        // A declaration belongs to one native instance, never its replacement with the same ID.
        if !plugin.is_active()
            || !self
                .application
                .management_plugins()
                .await
                .iter()
                .any(|current| Arc::ptr_eq(&current.adapter, &plugin))
        {
            return Ok(Response::new(Body::empty()));
        }
        let mut headers: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for (key, value) in &parts.headers {
            let name = key
                .as_str()
                .split('-')
                .map(|word| {
                    let mut word = word.to_owned();
                    if let Some(first) = word.get_mut(..1) {
                        first.make_ascii_uppercase();
                    }
                    word
                })
                .collect::<Vec<_>>()
                .join("-");
            headers
                .entry(name)
                .or_default()
                .push(String::from_utf8_lossy(value.as_bytes()).into_owned());
        }
        let mut query: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for part in parts
            .uri
            .query()
            .unwrap_or("")
            .split('&')
            .filter(|part| !part.is_empty() && !part.contains(';'))
        {
            if part.as_bytes().iter().enumerate().any(|(i, &c)| {
                c == b'%'
                    && (i + 2 >= part.len()
                        || !part.as_bytes()[i + 1..i + 3]
                            .iter()
                            .all(u8::is_ascii_hexdigit))
            }) {
                continue;
            }
            for (key, value) in url::form_urlencoded::parse(part.as_bytes()) {
                query
                    .entry(key.into_owned())
                    .or_default()
                    .push(value.into_owned());
            }
        }
        let request = json!({"Method":parts.method.as_str(),"Path":path,
            "Headers":if headers.is_empty() { None } else { Some(headers) },
            "Query":if query.is_empty() { None } else { Some(query) },"Body":body});
        let failure = if resource {
            "plugin resource handler failed"
        } else {
            "plugin management handler failed"
        };
        let response = match invoke(&plugin, "management.handle", request).await {
            Ok(value) => value,
            Err(_) => return Ok(plain_error(502, failure)),
        };
        Ok(native_response(
            response,
            !resource && plugin.registration.schema_version < 6,
        )
        .unwrap_or_else(|| plain_error(502, failure)))
    }
}

/// Install inside the shared management-auth layer, ahead of legacy wildcard dispatch.
pub async fn management(
    State(plugins): State<Arc<PluginOperations>>,
    request: Request<Body>,
    next: Next,
) -> Response<Body> {
    match plugins.plugin_http(request, false).await {
        Ok(response) => response,
        Err(request) => next.run(request).await,
    }
}
/// Browser resources are GET-only and deliberately have no management-secret dependency.
pub fn resources(plugins: Arc<PluginOperations>) -> Router {
    Router::new()
        .route("/v0/resource/plugins/{*path}", any(resource))
        .with_state(plugins)
}
async fn resource(
    State(plugins): State<Arc<PluginOperations>>,
    request: Request<Body>,
) -> Response<Body> {
    plugins
        .plugin_http(request, true)
        .await
        .unwrap_or_else(|_| Response::builder().status(404).body(Body::empty()).unwrap())
}
#[derive(Deserialize)]
struct NativeResponse {
    #[serde(default, rename = "StatusCode", alias = "statuscode")]
    status: Option<u16>,
    #[serde(default, rename = "Headers", alias = "headers")]
    headers: Option<BTreeMap<String, Vec<String>>>,
    #[serde(default, rename = "Body", alias = "body")]
    body: Option<String>,
}
fn native_response(value: Value, escape: bool) -> Option<Response<Body>> {
    let response: NativeResponse = serde_json::from_value(value).ok()?;
    let status = response.status.filter(|&code| code != 0).unwrap_or(200);
    let status = StatusCode::from_u16(status).ok()?;
    let mut headers = HeaderMap::new();
    for (name, values) in response.headers.into_iter().flatten() {
        let name = HeaderName::from_bytes(name.as_bytes()).ok()?;
        for value in values {
            headers.append(
                name.clone(),
                HeaderValue::from_bytes(value.as_bytes()).ok()?,
            );
        }
    }
    let mut body = STANDARD.decode(response.body.unwrap_or_default()).ok()?;
    let content_type = headers
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    if escape
        && (content_type == "application/json"
            || content_type.ends_with("+json")
            || body
                .iter()
                .find(|byte| !byte.is_ascii_whitespace())
                .is_some_and(|byte| matches!(byte, b'{' | b'[')))
    {
        if let Ok(mut json) = serde_json::from_slice::<Value>(&body) {
            plugin_store::sanitize(&mut json);
            body = serde_json::to_vec(&json).ok()?;
        }
    }
    let mut response = Response::new(Body::from(body));
    *response.status_mut() = status;
    *response.headers_mut() = headers;
    Some(response)
}
fn plain_error(status: u16, message: &str) -> Response<Body> {
    Response::builder()
        .status(status)
        .header("content-type", "text/plain; charset=utf-8")
        .header("x-content-type-options", "nosniff")
        .body(Body::from(format!("{message}\n")))
        .unwrap()
}
