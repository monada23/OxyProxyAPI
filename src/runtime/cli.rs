use super::{Result, RuntimeError};
use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FlagKind {
    Bool,
    String,
    Int,
    Int64,
    Float64,
    Duration,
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
    pub explicit: BTreeSet<String>,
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
    pub fn is_set(&self, name: &str) -> bool {
        self.explicit.contains(name)
    }
    pub fn parse(
        args: impl IntoIterator<Item = String>,
        plugins: &BTreeMap<String, FlagSpec>,
    ) -> Result<Self> {
        let mut specs = flag_specs();
        let plugin_flags: BTreeSet<&str> = plugins
            .keys()
            .filter(|name| !specs.contains_key(*name))
            .map(String::as_str)
            .collect();
        for (name, spec) in plugins {
            specs.entry(name.clone()).or_insert_with(|| spec.clone());
        }
        let mut out = Self::default();
        let mut args = args.into_iter().peekable();
        if args.peek().is_some_and(|argument| argument == "discover") {
            args.next();
            out.discover_subcommand = true;
            specs.clear();
            for (name, kind, default) in [
                ("timeout", FlagKind::Int, "3"),
                ("config", FlagKind::String, ""),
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
            let value = normalize_flag_value(
                &spec.kind,
                &value,
                !out.discover_subcommand && plugin_flags.contains(name),
            )
            .ok_or_else(|| RuntimeError::Invalid(format!("invalid value for -{name}: {value}")))?;
            out.explicit.insert(name.into());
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
    let mut specs: BTreeMap<_, _> = flag_specs()
        .into_iter()
        .map(|(name, spec)| (name, (spec, false)))
        .collect();
    for (name, spec) in plugins {
        specs
            .entry(name.clone())
            .or_insert_with(|| (spec.clone(), true));
    }
    let mut out = format!("Usage of {program}\n");
    for (name, (spec, plugin)) in specs {
        if name == "password" {
            continue;
        }
        let unquoted = spec.help.find('`').and_then(|start| {
            spec.help[start + 1..]
                .find('`')
                .map(|end| (start, start + 1 + end))
        });
        let argument = unquoted.map_or_else(
            || match spec.kind {
                FlagKind::Bool => "",
                _ if plugin => "value",
                FlagKind::Int | FlagKind::Int64 => "int",
                FlagKind::Float64 => "float",
                FlagKind::Duration => "duration",
                FlagKind::Repeated => "value",
                FlagKind::String => "string",
            },
            |(start, end)| &spec.help[start + 1..end],
        );
        let line_start = out.len();
        out.push_str("  -");
        out.push_str(&name);
        if !argument.is_empty() {
            out.push(' ');
            out.push_str(argument);
        }
        if out.len() - line_start <= 4 {
            out.push('\t');
        } else {
            out.push_str("\n    ");
        }
        if let Some((start, end)) = unquoted {
            out.push_str(&spec.help[..start]);
            out.push_str(argument);
            out.push_str(&spec.help[end + 1..]);
        } else {
            out.push_str(&spec.help);
        }
        if !spec.default.is_empty() && !matches!(spec.default.as_str(), "false" | "0") {
            out.push_str(&format!(" (default {})", spec.default));
        }
        out.push('\n');
    }
    out
}

pub(crate) fn normalize_flag_value(kind: &FlagKind, value: &str, plugin: bool) -> Option<String> {
    let value = if plugin && value.trim().is_empty() && *kind != FlagKind::String {
        match kind {
            FlagKind::Bool => "false",
            FlagKind::Duration => "0s",
            _ => "0",
        }
    } else {
        value
    };
    match kind {
        FlagKind::Bool => match value {
            "1" | "t" | "T" | "true" | "TRUE" | "True" => Some("true".into()),
            "0" | "f" | "F" | "false" | "FALSE" | "False" => Some("false".into()),
            _ => None,
        },
        FlagKind::String | FlagKind::Repeated => Some(value.into()),
        FlagKind::Int | FlagKind::Int64 => {
            let parsed = if plugin {
                if value.trim() != value {
                    return None;
                }
                value.parse::<i64>().ok()?
            } else {
                let (negative, digits) = match value.as_bytes().first() {
                    Some(b'-') => (true, &value[1..]),
                    Some(b'+') => (false, &value[1..]),
                    _ => (false, value),
                };
                let (radix, digits) = if let Some(digits) = digits
                    .strip_prefix("0x")
                    .or_else(|| digits.strip_prefix("0X"))
                {
                    (16, digits)
                } else if let Some(digits) = digits
                    .strip_prefix("0b")
                    .or_else(|| digits.strip_prefix("0B"))
                {
                    (2, digits)
                } else if let Some(digits) = digits
                    .strip_prefix("0o")
                    .or_else(|| digits.strip_prefix("0O"))
                {
                    (8, digits)
                } else if digits.len() > 1 && digits.starts_with('0') {
                    (8, &digits[1..])
                } else {
                    (10, digits)
                };
                if (radix == 10 && digits.starts_with('_'))
                    || digits.ends_with('_')
                    || digits.contains("__")
                    || !digits.chars().all(|c| c == '_' || c.is_digit(radix))
                {
                    return None;
                }
                let clean = if digits.contains('_') {
                    Cow::Owned(digits.replace('_', ""))
                } else {
                    Cow::Borrowed(digits)
                };
                let magnitude = i128::from_str_radix(&clean, radix).ok()?;
                i64::try_from(if negative { -magnitude } else { magnitude }).ok()?
            };
            if *kind == FlagKind::Int {
                isize::try_from(parsed).ok()?;
            }
            Some(parsed.to_string())
        }
        FlagKind::Float64 => normalize_float(value),
        FlagKind::Duration => parse_duration(value).map(format_duration),
    }
}

fn normalize_float(raw: &str) -> Option<String> {
    if raw.is_empty() || raw.trim() != raw {
        return None;
    }
    let lower = raw.to_ascii_lowercase();
    match lower.as_str() {
        "nan" => return Some("NaN".into()),
        "inf" | "+inf" | "infinity" | "+infinity" => return Some("+Inf".into()),
        "-inf" | "-infinity" => return Some("-Inf".into()),
        _ => {}
    }
    let unsigned = raw.strip_prefix(['-', '+']).unwrap_or(raw);
    let hex = unsigned.starts_with("0x") || unsigned.starts_with("0X");
    let prefix_end = raw.len() - unsigned.len() + 2;
    let exponent_start = raw.find(['p', 'P']).unwrap_or(raw.len());
    for (i, byte) in raw.bytes().enumerate() {
        if byte != b'_' {
            continue;
        }
        let hex_digit = hex && i < exponent_start;
        let before = i.checked_sub(1).map(|i| raw.as_bytes()[i]);
        let after = raw.as_bytes().get(i + 1).copied();
        if !before.is_some_and(|c| {
            if hex_digit {
                c.is_ascii_hexdigit() || i == prefix_end
            } else {
                c.is_ascii_digit()
            }
        }) || !after.is_some_and(|c| {
            if hex_digit {
                c.is_ascii_hexdigit()
            } else {
                c.is_ascii_digit()
            }
        }) {
            return None;
        }
    }
    let clean = if raw.contains('_') {
        Cow::Owned(raw.replace('_', ""))
    } else {
        Cow::Borrowed(raw)
    };
    let (sign, magnitude) = if let Some(value) = clean.strip_prefix('-') {
        (-1.0, value)
    } else {
        (1.0, clean.strip_prefix('+').unwrap_or(&clean))
    };
    let value = if let Some(hex) = magnitude
        .strip_prefix("0x")
        .or_else(|| magnitude.strip_prefix("0X"))
    {
        sign * parse_hex_float(hex)?
    } else {
        clean.parse::<f64>().ok()?
    };
    if !value.is_finite() {
        return None;
    }
    if value == 0.0 {
        return Some(if value.is_sign_negative() { "-0" } else { "0" }.into());
    }
    let scientific = format!("{value:e}");
    let (mantissa, exponent) = scientific.split_once('e')?;
    let exponent: i32 = exponent.parse().ok()?;
    Some(if !(-4..6).contains(&exponent) {
        format!("{mantissa}e{exponent:+03}")
    } else {
        value.to_string()
    })
}

fn parse_hex_float(raw: &str) -> Option<f64> {
    let (digits, exponent) = raw.split_once(['p', 'P'])?;
    let negative = exponent.starts_with('-');
    let exponent = exponent.strip_prefix(['-', '+']).unwrap_or(exponent);
    if exponent.is_empty() || !exponent.bytes().all(|c| c.is_ascii_digit()) {
        return None;
    }
    let power = exponent.bytes().fold(0i64, |value, c| {
        (value * 10 + i64::from(c - b'0')).min(1_000_000)
    });
    let mut power = if negative { -power } else { power };
    let mut mantissa = 0u64;
    let mut kept = 0;
    let mut has_digit = false;
    let mut fractional = false;
    let mut sticky = false;
    for c in digits.chars() {
        if c == '.' && !fractional {
            fractional = true;
            continue;
        }
        let digit = c.to_digit(16)?;
        has_digit = true;
        if fractional {
            power -= 4;
        }
        if mantissa == 0 && digit == 0 {
            continue;
        }
        if kept < 16 {
            mantissa = mantissa * 16 + u64::from(digit);
            kept += 1;
        } else {
            power += 4;
            sticky |= digit != 0;
        }
    }
    if !has_digit {
        return None;
    }
    if mantissa == 0 {
        return Some(0.0);
    }
    let top = 63 - mantissa.leading_zeros() as i64;
    let mut exponent = top + power;
    if exponent > 1023 {
        return None;
    }
    let shift = if exponent >= -1022 {
        top - 52
    } else {
        -1074 - power
    };
    let mut rounded = if shift <= 0 {
        mantissa << -shift
    } else if shift > 64 {
        0
    } else {
        let (whole, remainder, half) = if shift == 64 {
            (0, mantissa, 1u64 << 63)
        } else {
            (
                mantissa >> shift,
                mantissa & ((1u64 << shift) - 1),
                1u64 << (shift - 1),
            )
        };
        whole + u64::from(remainder > half || (remainder == half && (sticky || whole & 1 != 0)))
    };
    if exponent < -1022 {
        return Some(f64::from_bits(rounded));
    }
    if rounded == 1u64 << 53 {
        rounded >>= 1;
        exponent += 1;
    }
    if exponent > 1023 {
        return None;
    }
    Some(f64::from_bits(
        ((exponent + 1023) as u64) << 52 | (rounded - (1u64 << 52)),
    ))
}

pub(crate) fn parse_duration(raw: &str) -> Option<i64> {
    let (negative, mut rest) = if let Some(rest) = raw.strip_prefix('-') {
        (true, rest)
    } else {
        (false, raw.strip_prefix('+').unwrap_or(raw))
    };
    if rest == "0" {
        return Some(0);
    }
    if rest.is_empty() {
        return None;
    }
    let mut total = 0u64;
    while !rest.is_empty() {
        let integer_len = rest.bytes().take_while(u8::is_ascii_digit).count();
        let mut integer = if integer_len == 0 {
            0
        } else {
            rest[..integer_len].parse::<u64>().ok()?
        };
        rest = &rest[integer_len..];
        let mut fraction = 0u64;
        let mut scale = 1.0;
        let mut has_fraction = false;
        if let Some(tail) = rest.strip_prefix('.') {
            let len = tail.bytes().take_while(u8::is_ascii_digit).count();
            has_fraction = len != 0;
            let mut overflow = false;
            for digit in tail[..len].bytes() {
                if overflow {
                    continue;
                }
                if fraction > (i64::MAX as u64) / 10 {
                    overflow = true;
                    continue;
                }
                let next = fraction * 10 + u64::from(digit - b'0');
                if next > 1u64 << 63 {
                    overflow = true;
                    continue;
                }
                fraction = next;
                scale *= 10.0;
            }
            rest = &tail[len..];
        }
        if integer_len == 0 && !has_fraction {
            return None;
        }
        let unit_len = rest
            .char_indices()
            .find(|(_, c)| c.is_ascii_digit() || *c == '.')
            .map_or(rest.len(), |(i, _)| i);
        let unit = match &rest[..unit_len] {
            "ns" => 1,
            "us" | "µs" | "μs" => 1_000,
            "ms" => 1_000_000,
            "s" => 1_000_000_000,
            "m" => 60_000_000_000,
            "h" => 3_600_000_000_000,
            _ => return None,
        };
        if integer > (1u64 << 63) / unit {
            return None;
        }
        integer *= unit;
        integer = integer.checked_add((fraction as f64 * (unit as f64 / scale)) as u64)?;
        total = total.checked_add(integer)?;
        if total > 1u64 << 63 {
            return None;
        }
        rest = &rest[unit_len..];
    }
    if negative {
        i64::try_from(-(total as i128)).ok()
    } else {
        i64::try_from(total).ok()
    }
}

pub(crate) fn format_duration(value: i64) -> String {
    if value == 0 {
        return "0s".into();
    }
    let mut ns = value.unsigned_abs();
    let sign = if value < 0 { "-" } else { "" };
    if ns < 1_000_000_000 {
        let (scale, unit, width) = if ns < 1_000 {
            (1, "ns", 0)
        } else if ns < 1_000_000 {
            (1_000, "µs", 3)
        } else {
            (1_000_000, "ms", 6)
        };
        let whole = ns / scale;
        let fraction = ns % scale;
        return if fraction == 0 {
            format!("{sign}{whole}{unit}")
        } else {
            format!(
                "{sign}{whole}.{}{unit}",
                format!("{fraction:0width$}").trim_end_matches('0')
            )
        };
    }
    let hours = ns / 3_600_000_000_000;
    ns %= 3_600_000_000_000;
    let minutes = ns / 60_000_000_000;
    ns %= 60_000_000_000;
    let seconds = ns / 1_000_000_000;
    let fraction = ns % 1_000_000_000;
    let mut out = sign.to_owned();
    if hours != 0 {
        out.push_str(&format!("{hours}h"));
    }
    if hours != 0 || minutes != 0 {
        out.push_str(&format!("{minutes}m"));
    }
    out.push_str(&seconds.to_string());
    if fraction != 0 {
        out.push('.');
        out.push_str(format!("{fraction:09}").trim_end_matches('0'));
    }
    out.push('s');
    out
}
