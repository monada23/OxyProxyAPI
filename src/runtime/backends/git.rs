use super::Mirror;
use crate::runtime::{Result, RuntimeError, atomic_write, private_directory, secure_options};
use git2::{
    Cred, Direction, FetchOptions, Oid, PushOptions, RemoteCallbacks, Repository, Signature,
};
use serde_json::Value;
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

pub struct GitConfig {
    pub url: String,
    pub username: String,
    pub token: String,
    pub branch: String,
    pub local_path: PathBuf,
}
struct State {
    repo: Repository,
    branch: String,
    base: Option<Oid>,
}
pub struct GitStore {
    pub mirror: Mirror,
    config: GitConfig,
    state: Mutex<State>,
    claims: Mutex<HashMap<String, Oid>>,
}
fn error(error: git2::Error) -> RuntimeError {
    RuntimeError::Storage(error.to_string())
}
impl GitStore {
    pub fn open(config: GitConfig) -> Result<Arc<Self>> {
        private_directory(&config.local_path)?;
        let lock = secure_options()
            .create(true)
            .read(true)
            .write(true)
            .open(config.local_path.join(".cliproxy-store.lock"))?;
        lock.lock()?;
        let repo = if config.local_path.join(".git").exists() {
            Repository::open(&config.local_path).map_err(error)?
        } else {
            Repository::init(&config.local_path).map_err(error)?
        };
        if repo.is_bare()
            || repo.workdir() != Some(config.local_path.as_path())
                && repo.workdir().and_then(|path| path.canonicalize().ok())
                    != config.local_path.canonicalize().ok()
        {
            return Err(RuntimeError::Invalid(
                "expected standalone Git worktree".into(),
            ));
        }
        match repo.find_remote("origin") {
            Ok(remote) => {
                if remote.url().map_err(error)? != config.url.as_str() {
                    return Err(RuntimeError::Invalid(
                        "Git origin differs from configured remote".into(),
                    ));
                }
            }
            Err(_) => {
                repo.remote("origin", &config.url).map_err(error)?;
            }
        }
        let branch = if !config.branch.trim().is_empty() {
            config.branch.trim().to_owned()
        } else {
            repo.head()
                .ok()
                .and_then(|head| head.shorthand().ok().map(str::to_owned))
                .unwrap_or_else(|| "main".into())
        };
        if !git2::Reference::is_valid_name(&format!("refs/heads/{branch}")) {
            return Err(RuntimeError::Invalid("invalid Git branch".into()));
        }
        let mirror = Mirror::open(config.local_path.clone())?;
        let store = Arc::new(Self {
            mirror,
            config,
            state: Mutex::new(State {
                repo,
                branch,
                base: None,
            }),
            claims: Mutex::new(HashMap::new()),
        });
        drop(lock);
        store.sync()?;
        Ok(store)
    }
    fn callbacks(&self) -> RemoteCallbacks<'_> {
        let mut callbacks = RemoteCallbacks::new();
        callbacks.credentials(|_url, username, allowed| {
            if allowed.contains(git2::CredentialType::USER_PASS_PLAINTEXT)
                && !self.config.token.is_empty()
            {
                Cred::userpass_plaintext(
                    if self.config.username.is_empty() {
                        username.unwrap_or("git")
                    } else {
                        &self.config.username
                    },
                    &self.config.token,
                )
            } else if allowed.contains(git2::CredentialType::SSH_KEY) {
                Cred::ssh_key_from_agent(username.unwrap_or("git"))
            } else if allowed.contains(git2::CredentialType::USERNAME) {
                Cred::username(username.unwrap_or("git"))
            } else {
                Cred::default()
            }
        });
        callbacks.push_update_reference(|_, status| match status {
            Some(status) => Err(git2::Error::from_str(status)),
            None => Ok(()),
        });
        callbacks
    }
    fn lock_file(&self) -> Result<std::fs::File> {
        let file = secure_options()
            .create(true)
            .read(true)
            .write(true)
            .open(self.mirror.root.join(".cliproxy-store.lock"))?;
        file.lock()?;
        Ok(file)
    }
    fn remote_ref(&self, repo: &Repository, name: &str) -> Result<Option<Oid>> {
        let mut remote = repo.find_remote("origin").map_err(error)?;
        let connection = remote
            .connect_auth(Direction::Fetch, Some(self.callbacks()), None)
            .map_err(error)?;
        Ok(connection
            .list()
            .map_err(error)?
            .iter()
            .find(|head| head.name() == name)
            .map(|head| head.oid()))
    }
    pub fn sync(&self) -> Result<()> {
        let _lock = self.lock_file()?;
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if self.config.branch.trim().is_empty() {
            let selected = {
                let mut remote = state.repo.find_remote("origin").map_err(error)?;
                let connection = remote
                    .connect_auth(Direction::Fetch, Some(self.callbacks()), None)
                    .map_err(error)?;
                connection
                    .list()
                    .map_err(error)?
                    .iter()
                    .find(|head| head.name() == "HEAD")
                    .and_then(|head| head.symref_target())
                    .map(str::to_owned)
            };
            if let Some(selected) =
                selected.and_then(|name| name.strip_prefix("refs/heads/").map(str::to_owned))
            {
                state.branch = selected;
            }
        }
        let branch_ref = format!("refs/heads/{}", state.branch);
        let advertised = self.remote_ref(&state.repo, &branch_ref)?;
        if let Some(oid) = advertised {
            let mut options = FetchOptions::new();
            options.remote_callbacks(self.callbacks());
            state
                .repo
                .find_remote("origin")
                .map_err(error)?
                .fetch(
                    &[&format!(
                        "{branch_ref}:refs/remotes/origin/{}",
                        state.branch
                    )],
                    Some(&mut options),
                    None,
                )
                .map_err(error)?;
            let head = state
                .repo
                .find_reference(&branch_ref)
                .ok()
                .and_then(|head| head.target());
            let switching = state
                .repo
                .head()
                .ok()
                .and_then(|head| head.name().ok().map(str::to_owned))
                .as_deref()
                != Some(branch_ref.as_str());
            if head != Some(oid) || switching {
                if let Some(head) = head {
                    if !switching && state.repo.graph_descendant_of(head, oid).map_err(error)? {
                        state.base = Some(oid);
                        return Ok(());
                    }
                    if !state.repo.graph_descendant_of(oid, head).map_err(error)? {
                        return Err(RuntimeError::Storage(
                            "Git branch diverged from remote".into(),
                        ));
                    }
                }
                let target = state.repo.find_object(oid, None).map_err(error)?;
                let mut checkout = git2::build::CheckoutBuilder::new();
                checkout.safe();
                state
                    .repo
                    .checkout_tree(&target, Some(&mut checkout))
                    .map_err(error)?;
                state
                    .repo
                    .reference(&branch_ref, oid, true, "synchronize remote branch")
                    .map_err(error)?;
                state.repo.set_head(&branch_ref).map_err(error)?;
            }
            state.base = Some(oid);
        } else {
            let has_branches = {
                let mut remote = state.repo.find_remote("origin").map_err(error)?;
                let connection = remote
                    .connect_auth(Direction::Fetch, Some(self.callbacks()), None)
                    .map_err(error)?;
                connection
                    .list()
                    .map_err(error)?
                    .iter()
                    .any(|head| head.name().starts_with("refs/heads/"))
            };
            if has_branches {
                return Err(RuntimeError::Storage(
                    "configured remote branch does not exist".into(),
                ));
            }
            state.repo.set_head(&branch_ref).map_err(error)?;
        }
        if self.mirror.config_path.is_file() {
            let bytes = std::fs::read(&self.mirror.config_path)?;
            *self
                .mirror
                .config_seen
                .lock()
                .unwrap_or_else(|poison| poison.into_inner()) = Some(bytes);
        }
        Ok(())
    }
    fn save_paths(&self, changes: &[(PathBuf, Option<Vec<u8>>)], message: &str) -> Result<()> {
        let _lock = self.lock_file()?;
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let branch_ref = format!("refs/heads/{}", state.branch);
        if self.remote_ref(&state.repo, &branch_ref)? != state.base {
            return Err(RuntimeError::Storage("remote Git branch changed".into()));
        }
        let head = state.repo.head().ok().and_then(|head| head.target());
        if head != state.base {
            return Err(RuntimeError::Storage("local Git branch changed".into()));
        }
        let mut index = git2::Index::new().map_err(error)?;
        if let Some(base) = state.base {
            index
                .read_tree(
                    &state
                        .repo
                        .find_commit(base)
                        .map_err(error)?
                        .tree()
                        .map_err(error)?,
                )
                .map_err(error)?;
        }
        let mut original_index = state.repo.index().map_err(error)?;
        let dirty = state
            .repo
            .diff_tree_to_workdir_with_index(
                state
                    .base
                    .and_then(|oid| state.repo.find_commit(oid).ok())
                    .and_then(|commit| commit.tree().ok())
                    .as_ref(),
                None,
            )
            .map_err(error)?;
        for (relative, _) in changes {
            if relative.is_absolute()
                || relative
                    .components()
                    .any(|part| !matches!(part, std::path::Component::Normal(_)))
            {
                return Err(RuntimeError::Invalid("invalid Git managed path".into()));
            }
            if dirty.deltas().any(|delta| {
                delta.new_file().path() == Some(relative.as_path())
                    || delta.old_file().path() == Some(relative.as_path())
            }) {
                return Err(RuntimeError::Storage(
                    "managed Git file has local changes".into(),
                ));
            }
        }
        drop(dirty);
        let mut previous = Vec::new();
        for (relative, bytes) in changes {
            let path = self.mirror.root.join(relative);
            previous.push((path.clone(), std::fs::read(&path).ok(), bytes.as_deref()));
            match bytes {
                Some(bytes) => {
                    atomic_write(&path, bytes)?;
                    let id = state.repo.blob(bytes).map_err(error)?;
                    let entry = git2::IndexEntry {
                        ctime: git2::IndexTime::new(0, 0),
                        mtime: git2::IndexTime::new(0, 0),
                        dev: 0,
                        ino: 0,
                        mode: 0o100644,
                        uid: 0,
                        gid: 0,
                        file_size: u32::try_from(bytes.len()).map_err(|_| {
                            RuntimeError::Invalid("Git managed file too large".into())
                        })?,
                        id,
                        flags: 0,
                        flags_extended: 0,
                        path: relative.to_string_lossy().as_bytes().to_vec(),
                    };
                    index.add(&entry).map_err(error)?;
                }
                None => {
                    match std::fs::remove_file(&path) {
                        Ok(()) => {}
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                        Err(error) => return Err(error.into()),
                    }
                    if index.get_path(relative, 0).is_some() {
                        index.remove_path(relative).map_err(error)?;
                    }
                }
            }
        }
        let tree_oid = index.write_tree_to(&state.repo).map_err(error)?;
        let commit_result = (|| {
            let tree = state.repo.find_tree(tree_oid).map_err(error)?;
            if let Some(base) = state.base {
                if state.repo.find_commit(base).map_err(error)?.tree_id() == tree_oid {
                    return Ok(base);
                }
            }
            let signature = Signature::now("CLIProxyAPI", "cliproxyapi@local").map_err(error)?;
            let parent = state
                .base
                .map(|oid| state.repo.find_commit(oid))
                .transpose()
                .map_err(error)?;
            let parents: Vec<_> = parent.iter().collect();
            let oid = state
                .repo
                .commit(None, &signature, &signature, message, &tree, &parents)
                .map_err(error)?;
            let transient = format!("refs/cliproxy/push/{}", uuid::Uuid::new_v4());
            state
                .repo
                .reference(&transient, oid, false, "managed save")
                .map_err(error)?;
            let mut options = PushOptions::new();
            options.remote_callbacks(self.callbacks());
            let result = state
                .repo
                .find_remote("origin")
                .map_err(error)?
                .push(&[&format!("{transient}:{branch_ref}")], Some(&mut options))
                .map_err(error);
            if let Ok(mut reference) = state.repo.find_reference(&transient) {
                let _ = reference.delete();
            }
            result?;
            state
                .repo
                .reference(&branch_ref, oid, true, message)
                .map_err(error)?;
            state.repo.set_head(&branch_ref).map_err(error)?;
            for (relative, bytes) in changes {
                if bytes.is_some() {
                    let entry = index.get_path(relative, 0).ok_or_else(|| {
                        RuntimeError::Storage("Git managed index entry missing".into())
                    })?;
                    original_index.add(&entry).map_err(error)?;
                } else if original_index.get_path(relative, 0).is_some() {
                    original_index.remove_path(relative).map_err(error)?;
                }
            }
            original_index.write().map_err(error)?;
            Ok(oid)
        })();
        match commit_result {
            Ok(oid) => {
                state.base = Some(oid);
                Ok(())
            }
            Err(error) => {
                for (path, bytes, installed) in previous {
                    if std::fs::read(&path).ok().as_deref() != installed {
                        continue;
                    }
                    match bytes {
                        Some(bytes) => {
                            atomic_write(&path, &bytes)?;
                        }
                        None => {
                            let _ = std::fs::remove_file(path);
                        }
                    }
                }
                drop(original_index);
                Err(error)
            }
        }
    }
    pub fn save_auth(&self, name: &str, value: &Value) -> Result<()> {
        self.mirror.auth_path(name)?;
        if !value.is_object() {
            return Err(RuntimeError::Invalid("credential must be an object".into()));
        }
        self.save_paths(
            &[(
                Path::new("auths").join(name),
                Some(serde_json::to_vec(value)?),
            )],
            "Update auth credentials",
        )
    }
    pub fn save_auth_bytes(&self, name: &str, bytes: &[u8]) -> Result<()> {
        self.mirror.auth_path(name)?;
        let value: Value = serde_json::from_slice(bytes)?;
        if !value.is_object() {
            return Err(RuntimeError::Invalid("credential must be an object".into()));
        }
        self.save_paths(
            &[(Path::new("auths").join(name), Some(bytes.to_vec()))],
            "Update auth credentials",
        )
    }
    pub fn delete_auth(&self, name: &str) -> Result<()> {
        self.mirror.auth_path(name)?;
        self.save_paths(
            &[(Path::new("auths").join(name), None)],
            "Delete auth credentials",
        )
    }
    pub fn save_config(&self, bytes: &[u8]) -> Result<()> {
        let bytes = crate::config::Config::prepare_upload(bytes)
            .map_err(|error| RuntimeError::Invalid(error.to_string()))?;
        self.save_paths(
            &[(PathBuf::from("config/config.yaml"), Some(bytes.to_vec()))],
            "Update config",
        )?;
        *self
            .mirror
            .config_seen
            .lock()
            .unwrap_or_else(|poison| poison.into_inner()) = Some(bytes.to_vec());
        Ok(())
    }
    fn journal_ref(key: &str, kind: &str) -> Result<String> {
        if key.len() != 64 || !key.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(RuntimeError::Invalid("invalid refresh journal key".into()));
        }
        Ok(format!("refs/tags/cliproxy-refresh/{kind}/{key}"))
    }
    fn publish_journal(&self, state: &State, name: &str, message: &str) -> Result<Oid> {
        let tree = state
            .repo
            .treebuilder(None)
            .map_err(error)?
            .write()
            .map_err(error)?;
        let tree = state.repo.find_tree(tree).map_err(error)?;
        let signature = Signature::now("CLIProxyAPI", "cliproxyapi@local").map_err(error)?;
        let oid = state
            .repo
            .commit(None, &signature, &signature, message, &tree, &[])
            .map_err(error)?;
        let transient = format!("refs/cliproxy/journal/{}", uuid::Uuid::new_v4());
        state
            .repo
            .reference(&transient, oid, false, "refresh journal")
            .map_err(error)?;
        let mut options = PushOptions::new();
        options.remote_callbacks(self.callbacks());
        let result = state
            .repo
            .find_remote("origin")
            .map_err(error)?
            .push(&[&format!("{transient}:{name}")], Some(&mut options))
            .map_err(error);
        if let Ok(mut reference) = state.repo.find_reference(&transient) {
            let _ = reference.delete();
        }
        result?;
        Ok(oid)
    }
    pub fn refresh_claim(&self, key: &str) -> Result<bool> {
        let _lock = self.lock_file()?;
        let state = self
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let name = Self::journal_ref(key, "claim")?;
        if self.remote_ref(&state.repo, &name)?.is_some() {
            return Ok(false);
        }
        match self.publish_journal(
            &state,
            &name,
            &format!("refresh claim {}", uuid::Uuid::new_v4()),
        ) {
            Ok(oid) => {
                self.claims
                    .lock()
                    .unwrap_or_else(|poison| poison.into_inner())
                    .insert(key.into(), oid);
                Ok(true)
            }
            Err(error) => {
                if self.remote_ref(&state.repo, &name)?.is_some() {
                    Ok(false)
                } else {
                    Err(error)
                }
            }
        }
    }
    pub fn refresh_read(&self, key: &str) -> Result<Option<Vec<u8>>> {
        let _lock = self.lock_file()?;
        let state = self
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        for kind in ["receipt", "dispatch"] {
            let name = Self::journal_ref(key, kind)?;
            if let Some(oid) = self.remote_ref(&state.repo, &name)? {
                let mut options = FetchOptions::new();
                options.remote_callbacks(self.callbacks());
                state
                    .repo
                    .find_remote("origin")
                    .map_err(error)?
                    .fetch(&[&format!("{name}:{name}")], Some(&mut options), None)
                    .map_err(error)?;
                return Ok(Some(
                    state
                        .repo
                        .find_commit(oid)
                        .map_err(error)?
                        .message_bytes()
                        .to_vec(),
                ));
            }
        }
        Ok(self
            .remote_ref(&state.repo, &Self::journal_ref(key, "claim")?)?
            .map(|_| b"{\"stage\":\"pending\"}".to_vec()))
    }
    pub fn refresh_mark_dispatched(&self, key: &str) -> Result<()> {
        let mut claims = self
            .claims
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if !claims.contains_key(key) {
            return Err(RuntimeError::Invalid("refresh claim is not owned".into()));
        }
        let _lock = self.lock_file()?;
        let state = self
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let name = Self::journal_ref(key, "dispatch")?;
        if self.remote_ref(&state.repo, &name)?.is_some() {
            return Err(RuntimeError::Storage(
                "refresh dispatch marker already exists".into(),
            ));
        }
        self.publish_journal(&state, &name, "{\"stage\":\"dispatched\"}")?;
        Ok(())
    }
    pub fn refresh_complete(&self, key: &str, receipt: &[u8]) -> Result<()> {
        let mut claims = self
            .claims
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if !claims.contains_key(key) {
            return Err(RuntimeError::Invalid("refresh claim is not owned".into()));
        }
        let _lock = self.lock_file()?;
        let state = self
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let dispatch = Self::journal_ref(key, "dispatch")?;
        if self.remote_ref(&state.repo, &dispatch)?.is_none() {
            return Err(RuntimeError::Storage(
                "refresh claim was not dispatched".into(),
            ));
        }
        let name = Self::journal_ref(key, "receipt")?;
        if self.remote_ref(&state.repo, &name)?.is_some() {
            return Err(RuntimeError::Storage(
                "refresh receipt already exists".into(),
            ));
        }
        self.publish_journal(
            &state,
            &name,
            std::str::from_utf8(receipt)
                .map_err(|_| RuntimeError::Invalid("receipt is not UTF-8".into()))?,
        )?;
        claims.remove(key);
        Ok(())
    }
    pub fn refresh_release_before_send(&self, key: &str) -> Result<()> {
        let mut claims = self
            .claims
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let owned = *claims
            .get(key)
            .ok_or_else(|| RuntimeError::Invalid("refresh claim is not owned".into()))?;
        let _lock = self.lock_file()?;
        let state = self
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if self
            .remote_ref(&state.repo, &Self::journal_ref(key, "receipt")?)?
            .is_some()
        {
            return Err(RuntimeError::Storage(
                "refresh claim already completed".into(),
            ));
        }
        let name = Self::journal_ref(key, "claim")?;
        if self.remote_ref(&state.repo, &name)? != Some(owned) {
            return Err(RuntimeError::Storage(
                "refresh claim ownership changed".into(),
            ));
        }
        let mut options = PushOptions::new();
        options.remote_callbacks(self.callbacks());
        let dispatch = Self::journal_ref(key, "dispatch")?;
        let mut removals = vec![format!(":{name}")];
        if self.remote_ref(&state.repo, &dispatch)?.is_some() {
            removals.insert(0, format!(":{dispatch}"));
        }
        state
            .repo
            .find_remote("origin")
            .map_err(error)?
            .push(
                &removals.iter().map(String::as_str).collect::<Vec<_>>(),
                Some(&mut options),
            )
            .map_err(error)?;
        claims.remove(key);
        Ok(())
    }
}
