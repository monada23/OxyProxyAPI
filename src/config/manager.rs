use super::{Config, ConfigError, edit::edit_yaml};
use serde_json::Value;
use sha2::Digest;
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
    sync::Arc,
};
use thiserror::Error;

#[derive(Clone, Debug)]
pub struct ConfigSnapshot {
    pub config: Config,
    pub bytes: Arc<[u8]>,
    /// Lowercase SHA-256 of the exact file bytes; HTTP adapters add quotes.
    pub etag: String,
}

#[derive(Debug, Error)]
pub enum ConfigWriteError {
    #[error(transparent)]
    Invalid(#[from] ConfigError),
    #[error("configuration precondition failed")]
    PreconditionFailed,
    #[error("configuration changed during update")]
    Conflict,
    #[error(transparent)]
    Io(#[from] io::Error),
}

#[derive(Clone, Debug)]
pub struct ConfigManager {
    path: PathBuf,
}

impl ConfigManager {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, ConfigError> {
        let manager = Self {
            path: path.as_ref().to_path_buf(),
        };
        manager.snapshot()?;
        Ok(manager)
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn snapshot(&self) -> Result<ConfigSnapshot, ConfigError> {
        let bytes = fs::read(&self.path)?;
        let config = Config::parse_yaml(&bytes)?;
        let etag = config.source_hash().to_owned();
        Ok(ConfigSnapshot {
            config,
            bytes: Arc::from(bytes),
            etag,
        })
    }

    pub fn edit(
        &self,
        expected_etag: Option<&str>,
        path: &str,
        value: Option<&Value>,
        merge: bool,
    ) -> Result<ConfigSnapshot, ConfigWriteError> {
        let current = self.snapshot()?;
        if expected_etag.is_some_and(|expected| !etag_matches(expected, &current.etag)) {
            return Err(ConfigWriteError::PreconditionFailed);
        }
        let mut parts = Vec::new();
        if !path.trim_matches('/').is_empty() {
            for part in path.trim_matches('/').split('/') {
                if part.is_empty() {
                    return Err(ConfigError::InvalidConfig("invalid path".into()).into());
                }
                parts.push(part.to_owned());
            }
        }
        let bytes = edit_yaml(&current.bytes, &parts, value, merge)
            .map_err(|error| ConfigWriteError::Invalid(ConfigError::InvalidConfig(error)))?;
        self.replace(Some(&current.etag), &bytes).map_err(|error| {
            if expected_etag.is_none() && matches!(error, ConfigWriteError::PreconditionFailed) {
                ConfigWriteError::Conflict
            } else {
                error
            }
        })
    }

    pub(crate) fn validate_replace(
        &self,
        expected_etag: Option<&str>,
        bytes: &[u8],
    ) -> Result<(), ConfigWriteError> {
        let current = self.snapshot()?;
        if expected_etag.is_some_and(|expected| !etag_matches(expected, &current.etag)) {
            return Err(ConfigWriteError::PreconditionFailed);
        }
        super::stream::validate_save(&current.bytes, bytes)?;
        Config::parse_yaml(bytes)?;
        Ok(())
    }

    /// Validate the complete YAML stream, then atomically replace the file.
    pub fn replace(
        &self,
        expected_etag: Option<&str>,
        bytes: &[u8],
    ) -> Result<ConfigSnapshot, ConfigWriteError> {
        let config = Config::parse_yaml(bytes)?;
        let parent = self
            .path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let lock = open_lock(&lock_path(&self.path))?;
        lock.lock()?;
        let before = fs::read(&self.path)?;
        let before_hash = config_hash(&before);
        if expected_etag.is_some_and(|expected| !etag_matches(expected, &before_hash)) {
            return Err(ConfigWriteError::PreconditionFailed);
        }
        super::stream::validate_save(&before, bytes)?;
        if let Err(error) = atomic_replace(&self.path, parent, &before, bytes) {
            return if error.kind() == io::ErrorKind::WouldBlock {
                Err(ConfigWriteError::Conflict)
            } else {
                Err(error.into())
            };
        }
        let etag = config.source_hash().to_owned();
        Ok(ConfigSnapshot {
            config,
            bytes: Arc::from(bytes),
            etag,
        })
    }
}

fn lock_path(path: &Path) -> PathBuf {
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(".oxyproxy.lock");
    path.with_file_name(name)
}

#[cfg(unix)]
fn open_lock(path: &Path) -> io::Result<File> {
    use std::os::unix::fs::OpenOptionsExt;
    OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .mode(0o600)
        .open(path)
}

#[cfg(not(unix))]
fn open_lock(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .open(path)
}

fn atomic_replace(path: &Path, parent: &Path, before: &[u8], replacement: &[u8]) -> io::Result<()> {
    let now = fs::read(path)?;
    if now != before {
        return Err(io::Error::new(
            io::ErrorKind::WouldBlock,
            "configuration changed during update",
        ));
    }
    let mut temp_path = path.to_path_buf();
    let suffix = format!(
        ".oxyproxy-{}-{}.tmp",
        std::process::id(),
        uuid::Uuid::new_v4()
    );
    temp_path.as_mut_os_string().push(suffix);
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(existing_mode(path).unwrap_or(0o600));
    }
    let mut file = options.open(&temp_path)?;
    let result = (|| {
        file.write_all(replacement)?;
        file.sync_all()?;
        fs::rename(&temp_path, path)?;
        File::open(parent)?.sync_all()?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temp_path);
    }
    result
}

#[cfg(unix)]
fn existing_mode(path: &Path) -> Option<u32> {
    use std::os::unix::fs::PermissionsExt;
    fs::metadata(path)
        .ok()
        .map(|metadata| metadata.permissions().mode() & 0o777)
}

#[cfg(not(unix))]
fn existing_mode(_: &Path) -> Option<u32> {
    None
}

fn config_hash(bytes: &[u8]) -> String {
    let digest = sha2::Sha256::digest(bytes);
    let mut result = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write;
        let _ = write!(result, "{byte:02x}");
    }
    result
}

fn etag_matches(header: &str, current: &str) -> bool {
    let mut quoted = false;
    let mut start = 0;
    let field = header.trim();
    if field == "*" {
        return true;
    }
    if field == current {
        return true;
    }
    for (index, byte) in field.bytes().enumerate() {
        if byte == b'"' {
            quoted = !quoted;
        }
        if byte == b',' && !quoted {
            if valid_etag(&field[start..index], current) {
                return true;
            }
            start = index + 1;
        }
    }
    valid_etag(&field[start..], current)
}

fn valid_etag(tag: &str, current: &str) -> bool {
    let tag = tag.trim();
    tag.len() >= 2
        && tag.starts_with('"')
        && tag.ends_with('"')
        && !tag[1..tag.len() - 1].contains('"')
        && &tag[1..tag.len() - 1] == current
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn snapshots_hash_exact_bytes_and_conditional_replacements_conflict() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.yaml");
        fs::write(&path, b"port: 8317\n# retained\n").unwrap();
        let manager = ConfigManager::open(&path).unwrap();
        let before = manager.snapshot().unwrap();
        assert_eq!(before.etag, config_hash(&before.bytes));
        let updated = manager
            .replace(Some(&format!("\"{}\"", before.etag)), b"port: 8318\n")
            .unwrap();
        assert_eq!(updated.config.port(), 8318);
        assert!(matches!(
            manager.replace(Some(&before.etag), b"port: 8319\n"),
            Err(ConfigWriteError::PreconditionFailed)
        ));
    }
}
