use super::{Result, RuntimeError};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};

/// A startup snapshot avoids mutating the process environment after native plugins start threads.
#[derive(Clone, Debug)]
pub struct Environment(pub BTreeMap<String, String>);
impl Environment {
    pub fn load(directory: &Path) -> Self {
        let mut values: BTreeMap<_, _> = std::env::vars().collect();
        match dotenvy::from_path_iter(directory.join(".env")) {
            Ok(iter) => {
                for entry in iter {
                    match entry {
                        Ok((key, value)) => {
                            values.entry(key).or_insert(value);
                        }
                        Err(error) => {
                            eprintln!("failed to load .env file: {error}");
                            break;
                        }
                    }
                }
            }
            Err(error) if error.not_found() => {}
            Err(error) => eprintln!("failed to load .env file: {error}"),
        }
        Self(values)
    }
    pub fn lookup(&self, name: &str) -> Option<String> {
        [name.to_owned(), name.to_ascii_lowercase()]
            .iter()
            .filter_map(|name| self.0.get(name))
            .map(|value| value.trim())
            .find(|value| !value.is_empty())
            .map(str::to_owned)
    }
    pub fn resolve_auth_dir(&self, value: &str) -> Result<PathBuf> {
        let value = if value.is_empty() {
            "~/.cli-proxy-api"
        } else {
            value
        };
        if let Some(rest) = value.strip_prefix('~') {
            Ok(home_directory()?.join(rest.trim_start_matches(['/', '\\'])))
        } else {
            Ok(PathBuf::from(value))
        }
    }
}

pub fn home_directory() -> Result<PathBuf> {
    #[allow(deprecated)]
    std::env::home_dir()
        .ok_or_else(|| RuntimeError::Invalid("home directory is unavailable".into()))
}
