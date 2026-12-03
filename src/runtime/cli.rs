use super::{Result, RuntimeError};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FlagKind {
    Bool,
    String,
    Int,
    Repeated,
}
#[derive(Clone, Debug)]
pub struct FlagSpec {
    pub kind: FlagKind,
    pub default: String,
    pub help: String,
}
#[derive(Clone, Debug, Default)]
pub struct CliOptions {
    pub flags: BTreeMap<String, Vec<String>>,
    pub positional: Vec<String>,
    pub discover_subcommand: bool,
    pub help: bool,
}
impl CliOptions {
    pub fn string(&self, name: &str) -> &str {
        self.flags
            .get(name)
            .and_then(|values| values.last())
            .map(String::as_str)
            .unwrap_or("")
    }
    pub fn boolean(&self, name: &str) -> bool {
        matches!(
            self.string(name),
            "true" | "1" | "t" | "T" | "TRUE" | "True"
        )
    }
    pub fn integer(&self, name: &str) -> i64 {
        self.string(name).parse().unwrap_or_default()
    }
    pub fn parse(
        args: impl IntoIterator<Item = String>,
        plugins: &BTreeMap<String, FlagSpec>,
    ) -> Result<Self> {
        let mut specs = flag_specs();
        specs.extend(plugins.clone());
        let mut out = Self::default();
        let mut args = args.into_iter().peekable();
        if args.peek().is_some_and(|argument| argument == "discover") {
            args.next();
            out.discover_subcommand = true;
            for (name, kind, default) in [
                ("timeout", FlagKind::Int, "3"),
                ("json", FlagKind::Bool, "false"),
                ("service-type", FlagKind::String, ""),
                ("include", FlagKind::Repeated, ""),
                ("exclude", FlagKind::Repeated, ""),
            ] {
                specs.insert(
                    name.into(),
                    FlagSpec {
                        kind,
                        default: default.into(),
                        help: String::new(),
                    },
                );
            }
        }
        for (name, spec) in &specs {
            if spec.kind != FlagKind::Repeated {
                out.flags.insert(name.clone(), vec![spec.default.clone()]);
            }
        }
        while let Some(argument) = args.next() {
            if argument == "--" {
                out.positional.extend(args);
                break;
            }
            if !argument.starts_with('-') || argument == "-" {
                out.positional.push(argument);
                out.positional.extend(args);
                break;
            }
            let argument = argument
                .strip_prefix("--")
                .or_else(|| argument.strip_prefix('-'))
                .unwrap();
            let (name, inline) = argument
                .split_once('=')
                .map(|(name, value)| (name, Some(value)))
                .unwrap_or((argument, None));
            if name == "h" || name == "help" {
                out.help = true;
                break;
            }
            let spec = specs.get(name).ok_or_else(|| {
                RuntimeError::Invalid(format!("flag provided but not defined: -{name}"))
            })?;
            let value = if spec.kind == FlagKind::Bool {
                inline.unwrap_or("true").to_owned()
            } else {
                inline
                    .map(str::to_owned)
                    .or_else(|| args.next())
                    .ok_or_else(|| {
                        RuntimeError::Invalid(format!("flag needs an argument: -{name}"))
                    })?
            };
            if spec.kind == FlagKind::Bool
                && !matches!(
                    value.as_str(),
                    "1" | "0"
                        | "t"
                        | "f"
                        | "T"
                        | "F"
                        | "true"
                        | "false"
                        | "TRUE"
                        | "FALSE"
                        | "True"
                        | "False"
                )
            {
                return Err(RuntimeError::Invalid(format!(
                    "invalid boolean value for -{name}"
                )));
            }
            if spec.kind == FlagKind::Int && value.parse::<i64>().is_err() {
                return Err(RuntimeError::Invalid(format!(
                    "invalid integer value for -{name}"
                )));
            }
            if spec.kind == FlagKind::Repeated {
                out.flags.entry(name.into()).or_default().push(value);
            } else {
                out.flags.insert(name.into(), vec![value]);
            }
        }
        Ok(out)
    }
    pub fn interface_list(&self, name: &str) -> Vec<String> {
        let mut seen = BTreeSet::new();
        self.flags
            .get(name)
            .into_iter()
            .flatten()
            .flat_map(|value| value.split(','))
            .map(str::trim)
            .filter(|value| !value.is_empty() && seen.insert((*value).to_owned()))
            .map(str::to_owned)
            .collect()
    }
}
pub fn flag_specs() -> BTreeMap<String, FlagSpec> {
    let mut specs = BTreeMap::new();
    for (name, help) in [
        ("codex-login", "Login to Codex using OAuth"),
        (
            "codex-device-login",
            "Login to Codex using device code flow",
        ),
        ("claude-login", "Login to Claude using OAuth"),
        ("no-browser", "Don't open browser automatically for OAuth"),
        ("antigravity-login", "Login to Antigravity using OAuth"),
        ("kimi-login", "Login to Kimi (.com) using OAuth"),
        ("kimi-ai-login", "Login to Kimi.ai using OAuth"),
        ("xai-login", "Login to xAI using OAuth"),
        ("copilot-login", "Login to Copilot using device OAuth"),
        ("devin-login", "Login to Devin using OAuth"),
        ("meta-login", "Login to Meta using OAuth"),
        (
            "discover",
            "Discover local AI gateways and CPA instances on the LAN",
        ),
        ("discover-json", "Output discovered gateways in JSON format"),
        (
            "home-disable-cluster-discovery",
            "Disable Home CLUSTER NODES discovery and keep using the configured -home-jwt address",
        ),
        ("tui", "Start with terminal management UI"),
        ("standalone", "In TUI mode, start an embedded local server"),
        (
            "local-model",
            "Use embedded model catalogs unless models.catalog, models.codex-catalog, or models.devin-catalog explicitly overrides the source",
        ),
    ] {
        specs.insert(
            name.into(),
            FlagSpec {
                kind: FlagKind::Bool,
                default: "false".into(),
                help: help.into(),
            },
        );
    }
    for (name, help) in [
        ("config", "Configure File Path"),
        (
            "login-proxy",
            "Proxy URL used for the OAuth login flow and saved as the new credential's proxy_url (http, https, socks5, socks5h)",
        ),
        (
            "discover-service-type",
            "DNS-SD service type for LAN discovery (default _ai-gateway._tcp)",
        ),
        (
            "vertex-import",
            "Import Vertex service account key JSON file",
        ),
        (
            "vertex-import-prefix",
            "Prefix for Vertex model namespacing (use with -vertex-import)",
        ),
        (
            "siwc-bind",
            "Bind Sign in with ChatGPT (SIWC) credentials to a Codex credential file",
        ),
        ("password", ""),
        (
            "home-jwt",
            "Home control plane JWT for mTLS certificate bootstrap and connection",
        ),
        (
            "management-base-url",
            "Base URL of remote management API for TUI client mode (e.g. https://proxy.example.com)",
        ),
    ] {
        specs.insert(
            name.into(),
            FlagSpec {
                kind: FlagKind::String,
                default: String::new(),
                help: help.into(),
            },
        );
    }
    for (name, default, help) in [
        (
            "oauth-callback-port",
            "0",
            "Override OAuth callback port (defaults to provider-specific port)",
        ),
        (
            "discover-timeout",
            "3",
            "Timeout in seconds for LAN discovery (default 3s)",
        ),
    ] {
        specs.insert(
            name.into(),
            FlagSpec {
                kind: FlagKind::Int,
                default: default.into(),
                help: help.into(),
            },
        );
    }
    for (name, help) in [
        (
            "discover-include",
            "Comma-separated interface names to scan during LAN discovery",
        ),
        (
            "discover-exclude",
            "Comma-separated interface names to skip during LAN discovery",
        ),
    ] {
        specs.insert(
            name.into(),
            FlagSpec {
                kind: FlagKind::Repeated,
                default: String::new(),
                help: help.into(),
            },
        );
    }
    specs
}
pub fn usage(program: &str, plugins: &BTreeMap<String, FlagSpec>) -> String {
    let mut specs = flag_specs();
    specs.extend(plugins.clone());
    let mut out = format!("Usage of {program}\n");
    for (name, spec) in specs {
        if name == "password" {
            continue;
        }
        let argument = match spec.kind {
            FlagKind::Bool => "",
            FlagKind::Int => " int",
            _ => " string",
        };
        out.push_str(&format!("  -{name}{argument}\n    {}", spec.help));
        if !spec.default.is_empty() && !matches!(spec.default.as_str(), "false" | "0") {
            out.push_str(&format!(" (default {})", spec.default));
        }
        out.push('\n');
    }
    out
}
