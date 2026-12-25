use super::{
    Result, RuntimeError,
    cli::{CliOptions, FlagKind, FlagSpec, flag_specs, normalize_flag_value},
    credentials::{Credentials, validate_file_name},
};
use crate::plugin::adapters::PluginAdapter;
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value, json};
use std::{collections::BTreeMap, io::Write, path::Path, sync::Arc};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
pub struct HostConfigSummary {
    pub auth_dir: String,
    #[serde(rename = "ProxyURL")]
    pub proxy_url: String,
    pub force_model_prefix: bool,
    #[serde(rename = "OAuthModelAlias")]
    pub oauth_model_alias: Option<BTreeMap<String, Vec<ModelAlias>>>,
    pub excluded_models: Option<BTreeMap<String, Option<Vec<String>>>>,
}

impl HostConfigSummary {
    pub(crate) fn from_config(config: &Value, auth_dir: &str) -> Self {
        let mut aliases = BTreeMap::<String, Vec<ModelAlias>>::new();
        if let Some(providers) = config["oauth-model-alias"].as_object() {
            for (provider, entries) in providers {
                let provider = provider.trim().to_lowercase();
                if provider.is_empty() {
                    continue;
                }
                for entry in entries.as_array().into_iter().flatten() {
                    let name = entry["name"].as_str().unwrap_or_default().trim();
                    let alias = entry["alias"].as_str().unwrap_or_default().trim();
                    if !name.is_empty() && !alias.is_empty() {
                        aliases
                            .entry(provider.clone())
                            .or_default()
                            .push(ModelAlias {
                                name: name.into(),
                                alias: alias.into(),
                            });
                    }
                }
            }
        }
        let mut exclusions = BTreeMap::new();
        if let Some(providers) = config["oauth-excluded-models"].as_object() {
            for (provider, entries) in providers {
                let provider = provider.trim().to_lowercase();
                if !provider.is_empty() {
                    let values: Vec<_> = entries
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(Value::as_str)
                        .map(str::to_owned)
                        .collect();
                    exclusions.insert(provider, (!values.is_empty()).then_some(values));
                }
            }
        }
        Self {
            auth_dir: auth_dir.trim().into(),
            proxy_url: config["proxy-url"]
                .as_str()
                .unwrap_or_default()
                .trim()
                .into(),
            force_model_prefix: config["force-model-prefix"] == true,
            oauth_model_alias: (!aliases.is_empty()).then_some(aliases),
            excluded_models: (!exclusions.is_empty()).then_some(exclusions),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct ModelAlias {
    #[serde(alias = "name")]
    pub name: String,
    #[serde(alias = "alias")]
    pub alias: String,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
pub struct CommandLineFlag {
    pub name: String,
    pub usage: String,
    #[serde(rename = "Type")]
    pub kind: String,
    pub default_value: String,
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct CommandLineRegistrationRequest<'a> {
    pub plugin: &'a Value,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
pub struct CommandLineRegistrationResponse {
    pub flags: Option<Vec<CommandLineFlag>>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct CommandLineFlagValue {
    pub name: String,
    #[serde(rename = "Type")]
    pub kind: String,
    pub value: String,
    pub set: bool,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct CommandLineExecutionRequest<'a> {
    pub plugin: &'a Value,
    pub program: &'a str,
    pub args: &'a [String],
    pub config_path: &'a str,
    pub host: &'a HostConfigSummary,
    pub flags: &'a BTreeMap<String, CommandLineFlagValue>,
    pub triggered_flags: BTreeMap<String, CommandLineFlagValue>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
pub struct CommandLineExecutionResponse {
    #[serde(deserialize_with = "decode_bytes")]
    pub stdout: Vec<u8>,
    #[serde(deserialize_with = "decode_bytes")]
    pub stderr: Vec<u8>,
    pub auths: Option<Vec<AuthData>>,
    pub exit_code: i32,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
pub struct AuthData {
    pub provider: String,
    #[serde(rename = "ID")]
    pub id: String,
    pub file_name: String,
    pub label: String,
    pub prefix: String,
    #[serde(rename = "ProxyURL")]
    pub proxy_url: String,
    pub disabled: bool,
    #[serde(rename = "StorageJSON", deserialize_with = "decode_bytes")]
    pub storage_json: Vec<u8>,
    pub metadata: Option<Map<String, Value>>,
    pub attributes: Option<BTreeMap<String, String>>,
    pub next_refresh_after: Option<String>,
}

fn decode_bytes<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Vec<u8>, D::Error> {
    Option::<String>::deserialize(deserializer)?.map_or_else(
        || Ok(Vec::new()),
        |value| STANDARD.decode(value).map_err(serde::de::Error::custom),
    )
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct CommandLineResult {
    pub exit_code: i32,
    pub handled: bool,
}

struct OwnedFlag {
    owner: usize,
    kind: String,
}

pub struct CommandLine {
    specs: BTreeMap<String, FlagSpec>,
    owners: BTreeMap<String, OwnedFlag>,
}

impl CommandLine {
    /// Adapters must be the startup snapshot in host active-record priority order.
    pub async fn register(plugins: &[Arc<PluginAdapter>], cancel: CancellationToken) -> Self {
        let mut registrar = Self {
            specs: BTreeMap::new(),
            owners: BTreeMap::new(),
        };
        let builtins = flag_specs();
        for plugin in plugins {
            if !plugin.is_active()
                || plugin.registration.capabilities["command_line_plugin"].as_bool() != Some(true)
            {
                continue;
            }
            let request = CommandLineRegistrationRequest {
                plugin: &plugin.registration.metadata,
            };
            let response = match serde_json::to_value(request) {
                Ok(request) => {
                    plugin
                        .invoke(cancel.child_token(), "command_line.register", request)
                        .await
                }
                Err(error) => Err(crate::plugin::PluginError::Call(error.to_string())),
            };
            let registration = response.and_then(|response| {
                serde_json::from_value::<CommandLineRegistrationResponse>(response)
                    .map_err(|error| crate::plugin::PluginError::Call(error.to_string()))
            });
            let registration = match registration {
                Ok(registration) => registration,
                Err(error) => {
                    plugin.report_failure(&error);
                    continue;
                }
            };
            let owner = plugin.native.instance_id();
            for flag in registration.flags.unwrap_or_default() {
                let name = flag.name.trim();
                let kind = flag.kind.trim().to_ascii_lowercase();
                let (kind, flag_kind) = match kind.as_str() {
                    "" | "bool" => ("bool", FlagKind::Bool),
                    "string" => ("string", FlagKind::String),
                    "int" => ("int", FlagKind::Int),
                    "int64" => ("int64", FlagKind::Int64),
                    "float64" => ("float64", FlagKind::Float64),
                    "duration" => ("duration", FlagKind::Duration),
                    _ => {
                        tracing::warn!(
                            plugin = plugin.native.id(),
                            name,
                            "unsupported command-line flag type"
                        );
                        continue;
                    }
                };
                let default = normalize_flag_value(&flag_kind, &flag.default_value, true);
                if name.is_empty()
                    || name.starts_with('-')
                    || matches!(name, "help" | "h")
                    || name.chars().any(|c| c.is_whitespace() || c == '=')
                    || default.is_none()
                {
                    tracing::warn!(
                        plugin = plugin.native.id(),
                        name,
                        "invalid command-line flag declaration"
                    );
                    continue;
                }
                if builtins.contains_key(name) || registrar.specs.contains_key(name) {
                    tracing::warn!(
                        plugin = plugin.native.id(),
                        name,
                        "command-line flag collision skipped"
                    );
                    continue;
                }
                registrar.specs.insert(
                    name.into(),
                    FlagSpec {
                        kind: flag_kind,
                        default: default.unwrap(),
                        help: flag.usage,
                    },
                );
                registrar.owners.insert(
                    name.into(),
                    OwnedFlag {
                        owner,
                        kind: kind.into(),
                    },
                );
            }
        }
        registrar
    }

    pub fn flag_specs(&self) -> &BTreeMap<String, FlagSpec> {
        &self.specs
    }
    pub fn has_triggered(&self, options: &CliOptions) -> bool {
        !options.discover_subcommand && self.owners.keys().any(|name| options.is_set(name))
    }

    pub async fn execute(
        &mut self,
        plugins: &[Arc<PluginAdapter>],
        options: &CliOptions,
        program: &str,
        args: &[String],
        config_path: &str,
        host: &HostConfigSummary,
        credentials: Option<&Credentials>,
        cancel: CancellationToken,
        stdout: &mut dyn Write,
        stderr: &mut dyn Write,
    ) -> CommandLineResult {
        self.owners.retain(|_, flag| {
            plugins
                .iter()
                .any(|plugin| plugin.native.instance_id() == flag.owner)
        });
        let mut result = CommandLineResult::default();
        if !self.has_triggered(options) {
            return result;
        }
        let mut flags = BTreeMap::new();
        for (name, spec) in flag_specs().iter().chain(self.specs.iter()) {
            let owned = self.owners.get(name);
            flags.insert(
                name.clone(),
                CommandLineFlagValue {
                    name: name.clone(),
                    kind: owned.map_or_else(String::new, |flag| flag.kind.clone()),
                    value: if spec.kind == FlagKind::Repeated {
                        String::new()
                    } else {
                        options.string(name).into()
                    },
                    set: owned.is_some() && options.is_set(name),
                },
            );
        }
        for plugin in plugins {
            if !plugin.is_active()
                || plugin.registration.capabilities["command_line_plugin"].as_bool() != Some(true)
            {
                continue;
            }
            let triggered_flags: BTreeMap<_, _> = self
                .owners
                .iter()
                .filter(|(name, flag)| {
                    flag.owner == plugin.native.instance_id() && options.is_set(name)
                })
                .filter_map(|(name, _)| flags.get(name).map(|value| (name.clone(), value.clone())))
                .collect();
            if triggered_flags.is_empty() {
                continue;
            }
            result.handled = true;
            let request = CommandLineExecutionRequest {
                plugin: &plugin.registration.metadata,
                program,
                args,
                config_path,
                host,
                flags: &flags,
                triggered_flags,
            };
            let response = match serde_json::to_value(request) {
                Ok(request) => plugin
                    .invoke(cancel.child_token(), "command_line.execute", request)
                    .await
                    .and_then(|response| {
                        serde_json::from_value::<CommandLineExecutionResponse>(response)
                            .map_err(|error| crate::plugin::PluginError::Call(error.to_string()))
                    }),
                Err(error) => Err(crate::plugin::PluginError::Call(error.to_string())),
            };
            let mut response = match response {
                Ok(response) => response,
                Err(error) => {
                    plugin.report_failure(&error);
                    if result.exit_code == 0 {
                        result.exit_code = 1;
                    }
                    continue;
                }
            };
            if response.exit_code == 0
                && response
                    .auths
                    .as_ref()
                    .is_some_and(|auths| !auths.is_empty())
            {
                match persist_auths(credentials, response.auths.take().unwrap()).await {
                    Ok(paths) => {
                        if !paths.is_empty()
                            && !response.stdout.is_empty()
                            && !response.stdout.ends_with(b"\n")
                        {
                            response.stdout.push(b'\n');
                        }
                        for path in paths {
                            response.stdout.extend_from_slice(
                                format!("Authentication saved to {path}\n").as_bytes(),
                            );
                        }
                    }
                    Err(error) => {
                        write_output(stdout, &response.stdout);
                        write_output(stderr, &response.stderr);
                        write_output(stderr, format!("{error}\n").as_bytes());
                        if result.exit_code == 0 {
                            result.exit_code = 1;
                        }
                        continue;
                    }
                }
            }
            write_output(stdout, &response.stdout);
            write_output(stderr, &response.stderr);
            if result.exit_code == 0 && response.exit_code != 0 {
                result.exit_code = response.exit_code;
            }
        }
        result
    }
}

fn write_output(writer: &mut dyn Write, bytes: &[u8]) {
    if let Err(error) = writer.write_all(bytes) {
        tracing::warn!(%error, "failed to write command-line plugin output");
    }
}

async fn persist_auths(
    credentials: Option<&Credentials>,
    auths: Vec<AuthData>,
) -> Result<Vec<String>> {
    let credentials = credentials
        .ok_or_else(|| RuntimeError::Invalid("pluginhost: token store unavailable".into()))?;
    let mut paths = Vec::with_capacity(auths.len());
    for (index, auth) in auths.into_iter().enumerate() {
        let provider = auth.provider.trim().to_ascii_lowercase();
        if provider.is_empty() {
            return Err(RuntimeError::Invalid(format!(
                "pluginhost: command-line auth {} is invalid",
                index + 1
            )));
        }
        let attributes = auth.attributes.unwrap_or_default();
        let name = attributes
            .get("path")
            .map(String::as_str)
            .filter(|name| !name.trim().is_empty())
            .unwrap_or_else(|| {
                if !auth.file_name.trim().is_empty() {
                    &auth.file_name
                } else {
                    &auth.id
                }
            })
            .trim();
        let name = Path::new(name)
            .strip_prefix(credentials.directory())
            .unwrap_or_else(|_| Path::new(name));
        let name = name
            .to_str()
            .ok_or_else(|| RuntimeError::Invalid("invalid credential path".into()))?;
        validate_file_name(name)?;
        let path = credentials.directory().join(name);
        if auth.disabled && !path.exists() {
            continue;
        }
        let mut payload = if auth.storage_json.iter().all(u8::is_ascii_whitespace) {
            Map::new()
        } else {
            serde_json::from_slice::<Option<Map<String, Value>>>(&auth.storage_json)?
                .unwrap_or_default()
        };
        let mut metadata = auth.metadata.unwrap_or_default();
        let hint = ["oauth_provider", "portal"]
            .into_iter()
            .find_map(|key| {
                attributes
                    .get(key)
                    .map(String::as_str)
                    .filter(|hint| !hint.trim().is_empty())
                    .or_else(|| {
                        metadata
                            .get(key)
                            .and_then(Value::as_str)
                            .filter(|hint| !hint.trim().is_empty())
                    })
            })
            .or_else(|| {
                ["oauth_provider", "portal"].into_iter().find_map(|key| {
                    payload
                        .get(key)
                        .and_then(Value::as_str)
                        .filter(|hint| !hint.trim().is_empty())
                })
            })
            .map(|hint| hint.trim().to_ascii_lowercase());
        if let Some(hint) = hint {
            metadata.insert("oauth_provider".into(), json!(hint));
        }
        normalize_metadata(&mut metadata);
        metadata.insert("type".into(), json!(provider));
        metadata.insert("disabled".into(), json!(auth.disabled));
        for (key, value) in metadata {
            payload.insert(key, value);
        }
        normalize_metadata(&mut payload);
        for weight in [
            attributes.get("weight").map(|value| json!(value)),
            payload.get("weight").cloned(),
        ]
        .into_iter()
        .flatten()
        {
            let weight = match weight {
                Value::Null => Some(1),
                Value::String(value) if value.trim().is_empty() => Some(1),
                Value::String(value) => value.trim().parse::<i64>().ok(),
                Value::Number(value) => value.as_i64().or_else(|| {
                    value
                        .as_f64()
                        .filter(|value| {
                            value.is_finite()
                                && value.fract() == 0.0
                                && *value >= i64::MIN as f64
                                && *value < i64::MAX as f64
                        })
                        .map(|value| value as i64)
                }),
                _ => None,
            };
            if weight.is_none_or(|weight| weight > 1_000_000) {
                return Err(RuntimeError::Invalid("invalid credential weight".into()));
            }
        }
        credentials
            .save_authoritative(name, &Value::Object(payload))
            .await
            .map_err(|error| {
                RuntimeError::Storage(format!(
                    "pluginhost: save command-line auth {}: {error}",
                    auth.id
                ))
            })?;
        paths.push(path.to_string_lossy().into_owned());
    }
    Ok(paths)
}

fn normalize_metadata(metadata: &mut Map<String, Value>) {
    for key in [
        "api-key",
        "base-url",
        "disable-cooling",
        "excluded-models",
        "fingerprint-profile",
        "model-aliases",
        "openapi-location",
        "openapi-models",
        "proxy-url",
        "request-retry",
        "request-scoped-errors",
        "tool-prefix-disabled",
    ] {
        if let Some(value) = metadata.remove(key) {
            metadata.entry(key.replace('-', "_")).or_insert(value);
        }
    }
}
