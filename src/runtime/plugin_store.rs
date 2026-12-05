//! Standalone plugin-store catalog and installation, sharing the validated native package path.
//! MIT: internal/pluginstore and management/plugin_store.go at core::UPSTREAM_REVISION.
use super::{Result, RuntimeError, home_plugins};
use crate::transport::Transport;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::sync::{Mutex, Semaphore};
use tokio_util::sync::CancellationToken;
use url::Url;

pub const DEFAULT_REGISTRY: &str =
    "https://raw.githubusercontent.com/router-for-me/CLIProxyAPI-Plugins-Store/main/registry.json";

pub fn text<'a>(value: &'a Value, key: &str) -> &'a str {
    value[key].as_str().unwrap_or("").trim()
}
fn invalid(message: impl std::fmt::Display) -> RuntimeError {
    RuntimeError::Invalid(message.to_string())
}
pub fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id.as_bytes()[0].is_ascii_alphanumeric()
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}
pub fn normalized_version(version: &str) -> &str {
    version
        .trim()
        .strip_prefix(['v', 'V'])
        .unwrap_or(version.trim())
        .trim()
}
fn valid_version(version: &str) -> bool {
    !version.is_empty()
        && version.as_bytes()[0].is_ascii_digit()
        && version
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'+' | b'-'))
}
pub fn install_type(plugin: &Value) -> &str {
    match text(&plugin["install"], "type") {
        "" => "github-release",
        value => value,
    }
}
pub fn source_id(url: &str) -> String {
    format!("source-{:x}", Sha256::digest(url.trim().as_bytes()))[..19].to_owned()
}
pub fn sources(config: &Value, registry: Option<&str>) -> Vec<Value> {
    if let Some(url) = registry {
        return vec![json!({"id":"official","name":"Official","url":url})];
    }
    let mut sources = vec![json!({"id":"official","name":"Official","url":DEFAULT_REGISTRY})];
    let mut seen = BTreeSet::from([DEFAULT_REGISTRY]);
    for url in config["plugins"]["store-sources"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::trim)
        .filter(|url| !url.is_empty())
    {
        if !seen.insert(url) {
            continue;
        }
        let name = Url::parse(url)
            .ok()
            .map(|url| url.authority().to_owned())
            .filter(|name| !name.is_empty())
            .unwrap_or_else(|| url.to_owned());
        sources.push(json!({"id":source_id(url),"name":name,"url":url}));
    }
    sources
}

pub fn discover(config: &Value) -> Result<BTreeMap<String, (String, PathBuf)>> {
    let root = home_plugins::root(config)?;
    let (os, arch, ext) = home_plugins::platform();
    let mut selected: BTreeMap<String, (String, PathBuf)> = BTreeMap::new();
    for directory in [root.join(os).join(arch), root] {
        let entries = match std::fs::read_dir(directory) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error.into()),
        };
        let mut entries = entries.collect::<std::io::Result<Vec<_>>>()?;
        entries.sort_by_key(|entry| entry.file_name());
        for entry in entries {
            if !entry.file_type()?.is_file() {
                continue;
            }
            let path = entry.path();
            if !path
                .extension()
                .is_some_and(|value| value.eq_ignore_ascii_case(ext))
            {
                continue;
            }
            let name = path
                .file_stem()
                .and_then(|value| value.to_str())
                .unwrap_or("");
            let (id, version) = name
                .rsplit_once("-v")
                .filter(|(id, version)| valid_id(id) && valid_version(version))
                .unwrap_or((name, ""));
            if !valid_id(id) {
                continue;
            }
            let store = &config["plugins"]["configs"][id]["store"];
            let desired = desired_version(store);
            let replace = selected.get(id).is_none_or(|(current, _)| {
                if !desired.is_empty() && (version == desired) != (current == desired) {
                    version == desired
                } else {
                    version_newer(version, current)
                }
            });
            if replace {
                selected.insert(id.into(), (version.into(), path));
            }
        }
    }
    selected.retain(|id, (version, _)| {
        let desired = desired_version(&config["plugins"]["configs"][id]["store"]);
        desired.is_empty() || version == desired
    });
    Ok(selected)
}
fn desired_version(store: &Value) -> &str {
    let version = normalized_version(text(store, "version"));
    if version.as_bytes().first().is_some_and(u8::is_ascii_digit) {
        return version;
    }
    let version = normalized_version(text(store, "release-tag"));
    if version.as_bytes().first().is_some_and(u8::is_ascii_digit) {
        version
    } else {
        ""
    }
}
pub fn version_newer(candidate: &str, current: &str) -> bool {
    if candidate.is_empty() {
        return false;
    }
    if current.is_empty() {
        return true;
    }
    let a = candidate
        .split('.')
        .map(str::parse::<i64>)
        .collect::<std::result::Result<Vec<_>, _>>();
    let b = current
        .split('.')
        .map(str::parse::<i64>)
        .collect::<std::result::Result<Vec<_>, _>>();
    if let (Ok(mut a), Ok(mut b)) = (a, b) {
        let n = a.len().max(b.len());
        a.resize(n, 0);
        b.resize(n, 0);
        a > b
    } else {
        candidate > current
    }
}
pub fn update_available(installed: &str, latest: &str) -> bool {
    let installed = normalized_version(installed);
    let latest = normalized_version(latest);
    !installed.is_empty() && !latest.is_empty() && installed != latest && {
        let numeric = installed
            .split('.')
            .chain(latest.split('.'))
            .all(|part| part.parse::<i64>().is_ok_and(|value| value >= 0));
        !numeric || version_newer(latest, installed)
    }
}

pub fn sanitize(value: &mut Value) {
    match value {
        Value::String(value) => {
            *value = value
                .replace('&', "&amp;")
                .replace('\'', "&#39;")
                .replace('<', "&lt;")
                .replace('>', "&gt;")
                .replace('"', "&#34;")
        }
        Value::Array(items) => items.iter_mut().for_each(sanitize),
        Value::Object(items) => items.values_mut().for_each(sanitize),
        _ => {}
    }
}

pub struct CatalogPlugin {
    pub source: Value,
    pub plugin: Value,
}
#[derive(Default)]
struct ReleaseEntry {
    version: String,
    checked: Option<tokio::time::Instant>,
    next: Option<tokio::time::Instant>,
}
pub struct PluginStore {
    entries: Mutex<BTreeMap<String, Arc<Mutex<ReleaseEntry>>>>,
    slots: Semaphore,
    registry: Option<String>,
}
impl Default for PluginStore {
    fn default() -> Self {
        Self {
            entries: Mutex::new(BTreeMap::new()),
            slots: Semaphore::new(2),
            registry: None,
        }
    }
}
impl PluginStore {
    pub fn with_registry(registry: String) -> Self {
        Self {
            registry: Some(registry),
            ..Self::default()
        }
    }
    pub fn sources(&self, config: &Value) -> Vec<Value> {
        sources(config, self.registry.as_deref())
    }
    pub async fn catalog(
        &self,
        config: &Value,
        transport: &Transport,
        sources: &[Value],
        cancel: &CancellationToken,
    ) -> (Vec<CatalogPlugin>, Vec<Value>) {
        let mut plugins = Vec::new();
        let mut errors = Vec::new();
        for source in sources {
            let fetched = async {
                let bytes = home_plugins::download(
                    config,
                    text(source, "url"),
                    "registry",
                    &[],
                    None,
                    transport,
                    0,
                    cancel,
                )
                .await?;
                parse_registry(&bytes)
            }
            .await;
            match fetched {
                Ok(items) => plugins.extend(items.into_iter().map(|plugin|CatalogPlugin{source:source.clone(),plugin})),
                Err(error) => errors.push(json!({"source_id":source["id"],"source_name":source["name"],"source_url":source["url"],"message":error.to_string()})),
            }
        }
        (plugins, errors)
    }
    pub async fn latest(
        &self,
        config: &Value,
        plugin: &Value,
        transport: &Transport,
        force: bool,
        fetch: bool,
        cancel: &CancellationToken,
    ) -> String {
        if install_type(plugin) != "github-release" {
            return String::new();
        }
        let url = match release_url(plugin, None) {
            Ok(url) => url,
            Err(_) => return String::new(),
        };
        let headers = match home_plugins::request_headers(config, &url, "metadata", &[], false) {
            Ok(headers) => headers,
            Err(_) => return String::new(),
        };
        let mut hash = Sha256::new();
        hash.update(text(config, "proxy-url"));
        for (name, value) in &headers {
            hash.update(name.as_str());
            hash.update([0]);
            hash.update(value.as_bytes());
            hash.update([0]);
        }
        hash.update(url.as_str());
        let key = format!("{:x}", hash.finalize());
        let entry = self.entries.lock().await.entry(key).or_default().clone();
        let mut entry = entry.lock().await;
        let now = tokio::time::Instant::now();
        let fresh = if force {
            entry
                .checked
                .is_some_and(|checked| now < checked + Duration::from_secs(10))
        } else {
            entry.next.is_some_and(|next| now < next)
        };
        if !fetch || fresh || cancel.is_cancelled() {
            return entry.version.clone();
        }
        let permit = tokio::select! {_=cancel.cancelled()=>return entry.version.clone(),permit=self.slots.acquire()=>permit};
        let Ok(_permit) = permit else {
            return entry.version.clone();
        };
        let fetched = fetch_release(config, plugin, None, transport, cancel).await;
        if !cancel.is_cancelled() {
            let now = tokio::time::Instant::now();
            entry.checked = Some(now);
            match fetched {
                Ok(release) => {
                    entry.version = normalized_version(text(&release, "tag_name")).into();
                    entry.next = Some(now + Duration::from_secs(3600));
                }
                Err(_) => {
                    entry.next = Some(entry.next.unwrap_or(now).max(now + Duration::from_secs(30)))
                }
            }
        }
        entry.version.clone()
    }
    pub async fn install(
        &self,
        config: &Value,
        source: &Value,
        plugin: &Value,
        requested: &str,
        transport: &Transport,
        busy: bool,
        cancel: &CancellationToken,
    ) -> Result<(Value, PathBuf)> {
        let mut plugin = plugin.clone();
        let kind = install_type(&plugin).to_owned();
        let mut manifest;
        if kind == "direct" {
            let requested = normalized_version(if requested.is_empty() {
                text(&plugin, "version")
            } else {
                requested
            })
            .to_owned();
            if normalized_version(text(&plugin, "version")) != requested {
                let plan = plugin["versions"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .find(|item| normalized_version(text(item, "version")) == requested)
                    .map(|item| item["install"].clone())
                    .ok_or_else(|| {
                        invalid(format!("direct plugin version {requested:?} not found"))
                    })?;
                plugin["install"] = plan;
                if text(&plugin["install"], "type").is_empty() {
                    plugin["install"]["type"] = json!("direct");
                }
            }
            plugin["version"] = json!(requested);
            manifest = build_manifest(source, &plugin);
            manifest["schema_version"] = json!(2);
        } else {
            let release = if requested.is_empty() {
                fetch_release(config, &plugin, None, transport, cancel).await?
            } else {
                let mut result =
                    fetch_release(config, &plugin, Some(requested), transport, cancel).await;
                if result.is_err() && !cancel.is_cancelled() {
                    let alternative = if requested.starts_with(['v', 'V']) {
                        requested[1..].trim().to_owned()
                    } else {
                        format!("v{requested}")
                    };
                    result =
                        fetch_release(config, &plugin, Some(&alternative), transport, cancel).await;
                }
                result?
            };
            manifest = build_manifest(source, &plugin);
            manifest["version"] = json!(normalized_version(text(&release, "tag_name")));
            manifest["release_tag"] = release["tag_name"].clone();
        }
        home_plugins::validate_manifest(&manifest, false)?;
        let root = home_plugins::root(config)?;
        let (path, _, _) = home_plugins::install(
            config,
            &manifest,
            &Value::Null,
            None,
            &root,
            transport,
            busy,
            cancel,
        )
        .await?;
        Ok((manifest, path))
    }
}
fn build_manifest(source: &Value, plugin: &Value) -> Value {
    let mut out = json!({"id":plugin["id"],"version":plugin["version"],"source_id":source["id"],"source_name":source["name"],"source_url":source["url"],"install":plugin["install"]});
    if out["install"].is_null() {
        out["install"] = json!({"type":"github-release"});
    }
    for key in [
        "name",
        "description",
        "author",
        "repository",
        "logo",
        "homepage",
        "license",
        "tags",
        "locales",
    ] {
        if plugin.get(key).is_some_and(|value| {
            !value.is_null()
                && value.as_str() != Some("")
                && value.as_array().is_none_or(|items| !items.is_empty())
                && value.as_object().is_none_or(|items| !items.is_empty())
        }) {
            out[key] = plugin[key].clone();
        }
    }
    out
}
pub fn yaml_manifest(manifest: &Value) -> Value {
    let mut out = manifest.clone();
    let object = out.as_object_mut().unwrap();
    for key in [
        "schema_version",
        "release_tag",
        "source_id",
        "source_name",
        "source_url",
    ] {
        if let Some(value) = object.remove(key) {
            object.insert(key.replace('_', "-"), value);
        }
    }
    out
}
fn release_url(plugin: &Value, tag: Option<&str>) -> Result<Url> {
    let repository = Url::parse(text(plugin, "repository")).map_err(invalid)?;
    let parts: Vec<_> = repository.path().trim_matches('/').split('/').collect();
    if repository.scheme() != "https"
        || repository.host_str() != Some("github.com")
        || parts.len() != 2
        || parts.iter().any(|p| p.is_empty())
        || parts[1].ends_with(".git")
        || !repository.username().is_empty()
        || repository.password().is_some()
        || repository.query().is_some()
        || repository.fragment().is_some()
    {
        return Err(invalid(
            "repository must be https://github.com/{owner}/{repo}",
        ));
    }
    let mut url = Url::parse("https://api.github.com").unwrap();
    url.path_segments_mut()
        .unwrap()
        .extend(["repos", parts[0], parts[1], "releases"]);
    if let Some(tag) = tag {
        url.path_segments_mut().unwrap().extend(["tags", tag]);
    } else {
        url.path_segments_mut().unwrap().push("latest");
    }
    Ok(url)
}
async fn fetch_release(
    config: &Value,
    plugin: &Value,
    tag: Option<&str>,
    transport: &Transport,
    cancel: &CancellationToken,
) -> Result<Value> {
    let url = release_url(plugin, tag)?;
    let bytes = home_plugins::download(
        config,
        url.as_str(),
        "metadata",
        &[],
        None,
        transport,
        0,
        cancel,
    )
    .await?;
    let release: Value = serde_json::from_slice(&bytes)?;
    if !valid_version(normalized_version(text(&release, "tag_name"))) {
        return Err(invalid(format!(
            "invalid release tag {:?}",
            text(&release, "tag_name")
        )));
    }
    Ok(release)
}

pub fn installed_source(config: &Value, sources: &[Value]) -> Option<String> {
    let id = text(config, "source-id");
    let url = text(config, "source-url");
    if !id.is_empty() {
        if sources
            .iter()
            .any(|source| text(source, "id") == id && !url.is_empty() && text(source, "url") != url)
        {
            return None;
        }
        return Some(id.into());
    }
    (!url.is_empty())
        .then(|| {
            sources
                .iter()
                .find(|source| text(source, "url") == url)
                .map(|source| text(source, "id").to_owned())
        })
        .flatten()
}
pub fn source_status(
    config: &Value,
    installed: bool,
    configured: bool,
    sources: &[Value],
    source_id: &str,
    count: usize,
) -> (String, &'static str, bool) {
    if !installed && !configured {
        return (String::new(), "", true);
    }
    if let Some(id) = installed_source(&config["store"], sources) {
        let matched = id == source_id;
        return (id, if matched { "matched" } else { "different" }, matched);
    }
    if config.get("store").is_some() || count > 1 {
        (String::new(), "unknown", false)
    } else {
        (String::new(), "assumed", true)
    }
}
pub fn auth_configured(config: &Value, source: &Value, plugin: &Value) -> bool {
    let mut urls = vec![("registry", text(source, "url").to_owned())];
    if install_type(plugin) == "direct" {
        for artifact in plugin["install"]["artifacts"]
            .as_array()
            .into_iter()
            .flatten()
            .chain(
                plugin["versions"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .flat_map(|version| {
                        version["install"]["artifacts"]
                            .as_array()
                            .into_iter()
                            .flatten()
                    }),
            )
        {
            urls.push(("artifact", text(artifact, "url").to_owned()));
        }
    } else if let Ok(url) = release_url(plugin, None) {
        urls.push(("metadata", url.to_string()));
        urls.push((
            "metadata",
            url.to_string().trim_end_matches("latest").to_owned() + "tags/",
        ));
    }
    urls.iter().any(|(kind, raw)| {
        Url::parse(raw).is_ok_and(|url| {
            home_plugins::request_headers(config, &url, kind, &[], false)
                .is_ok_and(|headers| !headers.is_empty())
        })
    })
}

fn parse_registry(bytes: &[u8]) -> Result<Vec<Value>> {
    let mut registry: Value = serde_json::from_slice(bytes)?;
    let schema = registry["schema_version"].as_i64().unwrap_or(0);
    if !matches!(schema, 1 | 2) {
        return Err(invalid(format!("unsupported schema_version {schema}")));
    }
    let Some(plugins) = registry["plugins"].as_array_mut() else {
        if registry["plugins"].is_null() {
            return Ok(Vec::new());
        }
        return Err(invalid("invalid registry plugins"));
    };
    let mut seen = BTreeSet::new();
    for (index, plugin) in plugins.iter_mut().enumerate() {
        if !plugin.is_object() {
            return Err(invalid(format!(
                "plugins[{index}]: plugin must be an object"
            )));
        }
        for key in [
            "id",
            "name",
            "description",
            "author",
            "version",
            "repository",
            "logo",
            "homepage",
            "license",
        ] {
            if plugin
                .get(key)
                .is_some_and(|value| !value.is_string() && !value.is_null())
            {
                return Err(invalid(format!("plugins[{index}]: invalid {key}")));
            }
            if let Some(value) = plugin[key].as_str() {
                plugin[key] = json!(value.trim());
            }
        }
        if !valid_id(text(plugin, "id")) {
            return Err(invalid(format!("plugins[{index}]: invalid plugin id")));
        }
        if !seen.insert(text(plugin, "id").to_owned()) {
            return Err(invalid(format!(
                "plugins[{index}]: duplicate plugin id {:?}",
                text(plugin, "id")
            )));
        }
        for key in ["name", "description", "author"] {
            if text(plugin, key).is_empty() {
                return Err(invalid(format!(
                    "plugins[{index}]: missing required field {key}"
                )));
            }
        }
        if !text(plugin, "version").is_empty() && !valid_version(text(plugin, "version")) {
            return Err(invalid("invalid plugin version"));
        }
        normalize_plan(&mut plugin["install"])?;
        match install_type(plugin) {
            "github-release" => {
                release_url(plugin, None)?;
            }
            "direct" => {
                if schema == 1 {
                    return Err(invalid("direct install requires schema_version 2"));
                }
                if text(plugin, "version").is_empty() {
                    return Err(invalid("missing required field version"));
                }
                validate_plan(&plugin["install"])?;
                let mut versions = BTreeSet::new();
                let kind = install_type(plugin).to_owned();
                for version in plugin["versions"].as_array_mut().into_iter().flatten() {
                    version["version"] = json!(normalized_version(text(version, "version")));
                    if !valid_version(text(version, "version"))
                        || !versions.insert(text(version, "version").to_owned())
                    {
                        return Err(invalid("invalid or duplicate plugin version"));
                    }
                    normalize_plan(&mut version["install"])?;
                    if text(&version["install"], "type").is_empty() {
                        version["install"]["type"] = json!(kind);
                    }
                    if install_type(version) != kind {
                        return Err(invalid(
                            "version install type does not match plugin install type",
                        ));
                    }
                    validate_plan(&version["install"])?;
                }
            }
            kind => return Err(invalid(format!("unsupported install type {kind:?}"))),
        }
        if let Some(tags) = plugin["tags"].as_array_mut() {
            for tag in tags {
                if let Some(value) = tag.as_str() {
                    *tag = json!(value.trim());
                } else {
                    return Err(invalid("invalid plugin tag"));
                }
            }
        }
        normalize_locales(plugin);
    }
    Ok(std::mem::take(plugins))
}
fn normalize_plan(plan: &mut Value) -> Result<()> {
    if plan.is_null() {
        *plan = json!({});
    }
    if !plan.is_object() {
        return Err(invalid("invalid install plan"));
    }
    if !plan["type"].is_null() && !plan["type"].is_string() {
        return Err(invalid("invalid install type"));
    }
    plan["type"] = json!(text(plan, "type").to_ascii_lowercase());
    for artifact in plan["artifacts"].as_array_mut().into_iter().flatten() {
        for (key, normalized) in [("goos", false), ("goarch", true)] {
            let value = text(artifact, key).to_ascii_lowercase();
            artifact[key] = json!(match (normalized, value.as_str()) {
                (false, "macos" | "osx") => "darwin",
                (true, "aarch64") => "arm64",
                (true, "x86_64" | "x64") => "amd64",
                _ => &value,
            });
        }
        artifact["url"] = json!(text(artifact, "url"));
        artifact["sha256"] = json!(text(artifact, "sha256").to_ascii_lowercase());
    }
    Ok(())
}
fn validate_plan(plan: &Value) -> Result<()> {
    if text(plan, "type") != "direct" {
        return Err(invalid("invalid direct install type"));
    }
    let artifacts = plan["artifacts"]
        .as_array()
        .filter(|items| !items.is_empty())
        .ok_or_else(|| invalid("direct install requires at least one artifact"))?;
    for artifact in artifacts {
        let url = Url::parse(text(artifact, "url")).map_err(|_| invalid("invalid artifact url"))?;
        if !matches!(url.scheme(), "http" | "https")
            || url.host_str().is_none()
            || text(artifact, "goos").is_empty()
            || text(artifact, "goarch").is_empty()
            || text(artifact, "sha256").len() != 64
            || !text(artifact, "sha256")
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit())
            || artifact["size"].as_i64().unwrap_or(0) < 0
        {
            return Err(invalid("invalid plugin artifact"));
        }
        if url.query_pairs().any(|(key, _)| {
            [
                "token",
                "access_token",
                "api_key",
                "apikey",
                "key",
                "signature",
                "sig",
                "password",
                "secret",
                "authorization",
                "auth",
            ]
            .contains(&key.to_ascii_lowercase().as_str())
        }) {
            return Err(invalid("artifact url contains sensitive query parameter"));
        }
    }
    Ok(())
}
fn normalize_locales(plugin: &mut Value) {
    let Some(locales) = plugin["locales"].as_object() else {
        return;
    };
    let mut items: Vec<_> = locales.iter().collect();
    items.sort_by_key(|(key, _)| {
        let normalized = key.trim().replace('_', "-");
        (normalized.to_lowercase(), key.contains('_'), *key)
    });
    let mut out = serde_json::Map::new();
    for (key, item) in items {
        let key = key.trim().replace('_', "-");
        if key.is_empty()
            || key.chars().any(char::is_whitespace)
            || key.split('-').any(str::is_empty)
        {
            continue;
        }
        let key = key
            .split('-')
            .enumerate()
            .map(|(index, part)| {
                if index == 0 {
                    part.to_lowercase()
                } else if part.len() == 2 || part.bytes().all(|b| b.is_ascii_digit()) {
                    part.to_uppercase()
                } else if part.len() == 4 && part.is_ascii() {
                    let mut part = part.to_lowercase();
                    part[..1].make_ascii_uppercase();
                    part
                } else {
                    part.to_lowercase()
                }
            })
            .collect::<Vec<_>>()
            .join("-");
        if out.contains_key(&key) {
            continue;
        }
        let mut item = item.clone();
        for key in ["name", "description", "author", "homepage", "license"] {
            if let Some(value) = item[key].as_str() {
                item[key] = json!(value.trim());
            }
        }
        if let Some(tags) = item["tags"].as_array_mut() {
            for tag in tags {
                if let Some(value) = tag.as_str() {
                    *tag = json!(value.trim());
                }
            }
        }
        if let Some(object) = item.as_object_mut() {
            object.retain(|_, value| {
                !value.is_null()
                    && value.as_str() != Some("")
                    && value.as_array().is_none_or(|items| !items.is_empty())
            });
        }
        if item.as_object().is_some_and(|item| !item.is_empty()) {
            out.insert(key, item);
        }
    }
    plugin["locales"] = Value::Object(out);
}

pub fn plugin_path(config: &Value, id: &str) -> Result<Option<PathBuf>> {
    Ok(discover(config)?.remove(id).map(|(_, path)| path))
}
pub fn directory(config: &Value) -> Result<PathBuf> {
    home_plugins::root(config)
}
pub fn current_platform() -> (&'static str, &'static str, &'static str) {
    home_plugins::platform()
}
pub fn path_text(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}
