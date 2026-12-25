// Stable credential indices follow CLIProxyAPI sdk/cliproxy/auth/types.go (MIT).
use super::CredentialSnapshot;
use crate::scheduler::{CandidateAuthKind, auth_kind};
use sha2::{Digest, Sha256};
use std::{
    borrow::Cow,
    fs::Metadata,
    io,
    path::{Component, PathBuf},
    sync::Arc,
};

pub(crate) struct FileSource<'a> {
    pub(crate) runtime_only: bool,
    pub(crate) path: &'a str,
    pub(crate) metadata: Option<io::Result<Metadata>>,
}

impl CredentialSnapshot {
    pub(crate) fn attribute(&self, key: &str) -> &str {
        self.attributes.get(key).map_or("", String::as_str)
    }

    pub(crate) fn file_source(&self) -> Option<FileSource<'_>> {
        let runtime_only = self
            .attribute("runtime_only")
            .trim()
            .eq_ignore_ascii_case("true");
        let disabled = self.disabled || self.status.as_ref() == "disabled";
        let path = self.attribute("path").trim();
        if (runtime_only && disabled) || (!runtime_only && path.is_empty()) {
            return None;
        }
        let metadata = if path.is_empty() {
            None
        } else {
            match std::fs::metadata(path) {
                Err(err) if err.kind() == io::ErrorKind::NotFound => {
                    if !runtime_only
                        && (disabled
                            || self
                                .attribute("status_message")
                                .trim()
                                .eq_ignore_ascii_case("removed via management api"))
                    {
                        return None;
                    }
                    None
                }
                info => Some(info),
            }
        };
        Some(FileSource {
            runtime_only,
            path,
            metadata,
        })
    }

    pub(crate) fn account_info(&self) -> Option<(&'static str, &str)> {
        match auth_kind(self)? {
            CandidateAuthKind::ApiKey => Some(("api_key", self.attribute("api_key").trim())),
            CandidateAuthKind::OAuth => {
                let email = self
                    .metadata
                    .get("email")
                    .and_then(|value| value.as_str())
                    .map(str::trim)
                    .filter(|email| !email.is_empty())
                    .or_else(|| {
                        self.metadata
                            .get("service_account")?
                            .get("client_email")?
                            .as_str()
                            .map(str::trim)
                    })
                    .unwrap_or("");
                Some(("oauth", email))
            }
        }
    }

    pub(crate) fn websocket_override(&self) -> Option<bool> {
        let parse = |s: &str| match s.trim() {
            "1" | "t" | "T" | "TRUE" | "true" | "True" => Some(true),
            "0" | "f" | "F" | "FALSE" | "false" | "False" => Some(false),
            _ => None,
        };
        self.attributes
            .get("websockets")
            .and_then(|s| parse(s))
            .or_else(|| {
                let value = self.metadata.get("websockets")?;
                value.as_bool().or_else(|| value.as_str().and_then(parse))
            })
    }

    pub(crate) fn request_retry_override(&self) -> Option<i64> {
        ["request_retry", "request-retry"]
            .into_iter()
            .find_map(|key| {
                let value = self.metadata.get(key)?;
                value
                    .as_i64()
                    .or_else(|| value.as_str()?.trim().parse().ok())
                    .or_else(|| value.as_f64().map(|n| n as i64))
            })
            .filter(|n| *n >= 0)
    }

    pub fn ensure_index(&mut self) -> &str {
        let existing = self.auth_index.trim();
        if !existing.is_empty() {
            if existing.len() != self.auth_index.len() {
                self.auth_index = Arc::from(existing);
            }
            return &self.auth_index;
        }
        let provider = self.provider.trim();
        let provider = if provider.chars().any(char::is_uppercase) {
            Cow::Owned(provider.to_lowercase())
        } else {
            Cow::Borrowed(provider)
        };
        let attr = |key: &str| self.attributes.get(key).map_or("", |value| value.trim());
        let explicit = attr("auth_index_seed");
        let file = [
            attr("path"),
            attr("source"),
            self.file_name.trim(),
            self.id.trim(),
        ]
        .into_iter()
        .find(|value| !value.is_empty())
        .unwrap_or("");
        let auth_type = self
            .metadata
            .get("type")
            .and_then(|value| value.as_str())
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .unwrap_or(&provider);
        let mut digest = Sha256::new();
        if !explicit.is_empty() {
            digest.update(b"auth_index_seed:");
            digest.update(explicit.as_bytes());
        } else if !auth_type.is_empty()
            && file
                .get(file.len().saturating_sub(5)..)
                .is_some_and(|suffix| suffix.eq_ignore_ascii_case(".json"))
        {
            let path = std::path::absolute(file).unwrap_or_else(|_| PathBuf::from(file));
            let mut clean = PathBuf::new();
            for component in path.components() {
                match component {
                    Component::CurDir => {}
                    Component::ParentDir if clean.file_name().is_some_and(|name| name != "..") => {
                        clean.pop();
                    }
                    Component::ParentDir if clean.has_root() => {}
                    component => clean.push(component.as_os_str()),
                }
            }
            if auth_type.chars().any(char::is_uppercase) {
                digest.update(auth_type.to_lowercase().as_bytes());
            } else {
                digest.update(auth_type.as_bytes());
            }
            digest.update(b":");
            digest.update(clean.to_string_lossy().as_bytes());
        } else {
            let key = attr("api_key");
            let prefix = if key.is_empty() {
                ""
            } else if !attr("compat_name").is_empty() || provider == "openai-compatibility" {
                "openai-compatibility"
            } else {
                match provider.as_ref() {
                    "gemini" => "gemini-api-key",
                    "gemini-interactions" => "interactions-api-key",
                    "codex" => "codex-api-key",
                    "xai" => "xai-api-key",
                    "claude" => "claude-api-key",
                    "meta" => "meta-api-key",
                    _ => "",
                }
            };
            if prefix.is_empty() {
                if self.id.trim().is_empty() {
                    return "";
                }
                digest.update(b"id:");
                digest.update(self.id.trim().as_bytes());
            } else {
                digest.update(prefix.as_bytes());
                digest.update(b":");
                digest.update(attr("base_url").as_bytes());
                digest.update(b"+");
                digest.update(key.as_bytes());
                if let Some(pool) = &self.proxy_connection_pool {
                    digest.update(b"\0pool:");
                    if let Some(enabled) = pool.enabled {
                        digest.update(if enabled {
                            b"true".as_slice()
                        } else {
                            b"false".as_slice()
                        });
                    }
                    digest.update(b"\0");
                    digest.update(pool.idle_conn_timeout.trim().as_bytes());
                    digest.update(b"\0");
                    if let Some(max) = pool.max_idle_conns_per_host {
                        digest.update(max.to_string().as_bytes());
                    }
                }
            }
        }
        let digest = digest.finalize();
        let mut hex = [0u8; 16];
        const DIGITS: &[u8; 16] = b"0123456789abcdef";
        for (index, byte) in digest[..8].iter().enumerate() {
            hex[index * 2] = DIGITS[usize::from(byte >> 4)];
            hex[index * 2 + 1] = DIGITS[usize::from(byte & 15)];
        }
        self.auth_index = Arc::from(std::str::from_utf8(&hex).expect("ASCII credential index"));
        &self.auth_index
    }
}
