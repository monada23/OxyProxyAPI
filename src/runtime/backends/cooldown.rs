use super::*;
use crate::runtime::{atomic_write, private_directory};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Component, PathBuf},
    sync::{LazyLock, Mutex},
};

static MUTATION: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));

fn files(directory: &Path, out: &mut Vec<PathBuf>) -> Result<()> {
    let entries = match std::fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    for entry in entries {
        let entry = entry?;
        let kind = entry.file_type()?;
        if kind.is_dir() {
            files(&entry.path(), out)?;
        } else if kind.is_file()
            && entry
                .path()
                .extension()
                .is_some_and(|ext| ext.eq_ignore_ascii_case("cds"))
        {
            out.push(entry.path());
        }
    }
    out.sort();
    Ok(())
}

fn state_path(root: &Path, record: &Value) -> Result<PathBuf> {
    let auth_file = record["auth_file"].as_str().unwrap_or("").trim();
    let identity = record["auth_id"].as_str().unwrap_or("").trim();
    let file = Path::new(if auth_file.is_empty() {
        identity
    } else {
        auth_file
    });
    let relative = if auth_file.is_empty() {
        file.to_path_buf()
    } else if file.is_absolute() {
        file.strip_prefix(root)
            .map(Path::to_path_buf)
            .unwrap_or_else(|_| PathBuf::from(file.file_name().unwrap_or_default()))
    } else {
        file.to_path_buf()
    };
    if !auth_file.is_empty()
        && relative.components().any(|part| {
            matches!(
                part,
                Component::ParentDir | Component::RootDir | Component::Prefix(_)
            )
        })
    {
        return Err(RuntimeError::Invalid("invalid cooldown state path".into()));
    }
    let name = if auth_file.is_empty() {
        identity
    } else {
        relative
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("")
            .trim()
    };
    let stem = name
        .rsplit_once('.')
        .filter(|(base, _)| !base.is_empty())
        .map_or(name, |(base, _)| base);
    let mut safe = String::new();
    let mut unsafe_run = false;
    for ch in stem.chars() {
        if ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | '-') {
            safe.push(ch);
            unsafe_run = false;
        } else if !unsafe_run {
            safe.push('_');
            unsafe_run = true;
        }
    }
    let safe = safe.trim_matches(['.', '_', '-']);
    if safe.is_empty() {
        return Err(RuntimeError::Invalid(
            "cooldown state path: missing auth identity".into(),
        ));
    }
    let parent = if auth_file.is_empty() {
        Path::new("")
    } else {
        relative.parent().unwrap_or(Path::new(""))
    };
    Ok(root.join(parent).join(format!("{safe}.cds")))
}

pub(super) fn load(root: &Path) -> Result<Vec<Value>> {
    let _guard = MUTATION.lock().unwrap_or_else(|error| error.into_inner());
    let mut paths = Vec::new();
    files(root, &mut paths)?;
    let mut records = Vec::new();
    for path in paths {
        let bytes = std::fs::read(path)?;
        if bytes.iter().all(u8::is_ascii_whitespace) {
            continue;
        }
        let envelope: Value = serde_json::from_slice(&bytes)?;
        if let Some(next) = envelope["records"].as_array() {
            records.extend(next.iter().cloned());
        } else if !envelope["records"].is_null() {
            return Err(RuntimeError::Invalid(
                "invalid cooldown state records".into(),
            ));
        }
    }
    Ok(records)
}

pub(super) fn save(root: &Path, records: &[Value]) -> Result<()> {
    let _guard = MUTATION.lock().unwrap_or_else(|error| error.into_inner());
    let mut groups: BTreeMap<PathBuf, Vec<&Value>> = BTreeMap::new();
    for record in records {
        if record["auth_id"].as_str().unwrap_or("").trim().is_empty() {
            continue;
        }
        groups
            .entry(state_path(root, record)?)
            .or_default()
            .push(record);
    }
    let desired: BTreeSet<_> = groups.keys().cloned().collect();
    for (path, mut group) in groups {
        group.sort_by_key(|record| record["model"].as_str().unwrap_or(""));
        private_directory(path.parent().expect("cooldown parent"))?;
        let mut bytes = serde_json::to_vec_pretty(
            &serde_json::json!({"version":1,"auth_id":group[0]["auth_id"],"provider":group[0]["provider"],"updated_at":chrono::Utc::now(),"records":group}),
        )?;
        bytes.push(b'\n');
        atomic_write(&path, &bytes)?;
    }
    let mut existing = Vec::new();
    files(root, &mut existing)?;
    for path in existing {
        if !desired.contains(&path) {
            std::fs::remove_file(path)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn per_auth_envelope_nested_paths_and_stale_removal() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let record = serde_json::json!({"provider":"codex","auth_id":"opaque-id","auth_file":root.join("nested/account.json"),"model":"m","next_retry_after":"2099-01-01T00:00:00Z"});
        save(root, std::slice::from_ref(&record)).unwrap();
        let envelope: Value =
            serde_json::from_slice(&std::fs::read(root.join("nested/account.cds")).unwrap())
                .unwrap();
        assert_eq!(envelope["version"], 1);
        assert_eq!(envelope["records"], serde_json::json!([record]));
        assert_eq!(load(root).unwrap(), vec![record]);
        save(root, &[]).unwrap();
        assert!(load(root).unwrap().is_empty());
        assert!(
            state_path(
                root,
                &serde_json::json!({"auth_id":"x","auth_file":"../escape.json"})
            )
            .is_err()
        );
    }
}
