use super::Mirror;
use crate::runtime::{Result, RuntimeError, atomic_write, private_directory, secure_options};
use git2::{
    Cred, Direction, FetchOptions, Oid, PushOptions, RemoteCallbacks, Repository, Signature,
};
use serde_json::Value;
use std::{
    collections::{BTreeMap, HashMap},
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
    observed: Option<Oid>,
}
pub struct GitStore {
    pub mirror: Mirror,
    config: GitConfig,
    state: Mutex<State>,
    claims: Mutex<HashMap<String, Oid>>,
    #[cfg(test)]
    test_hook: Mutex<Option<Arc<dyn Fn(&str) + Send + Sync>>>,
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
                observed: None,
            }),
            claims: Mutex::new(HashMap::new()),
            #[cfg(test)]
            test_hook: Mutex::new(None),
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
    #[cfg(test)]
    fn test_point(&self, point: &str) {
        let hook = self.test_hook.lock().unwrap().clone();
        if let Some(hook) = hook {
            hook(point);
        }
    }
    fn lock_file(&self) -> Result<std::fs::File> {
        #[cfg(test)]
        self.test_point("before-file-lock");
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
    fn lock_config(&self) -> Result<std::fs::File> {
        let file = secure_options().create(true).read(true).write(true).open(
            self.mirror
                .config_path
                .with_file_name("config.yaml.oxyproxy.lock"),
        )?;
        file.lock()?;
        Ok(file)
    }
    pub(super) fn bootstrap_optional(&self, seed: Option<&[u8]>, optional: bool) -> Result<()> {
        let _lock = self.lock_file()?;
        let _config_lock = self.lock_config()?;
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        for _ in 0..5 {
            self.sync_locked(&mut state)?;
            let local = match std::fs::read(&self.mirror.config_path) {
                Ok(bytes) => Some(bytes),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
                Err(error) if optional && error.kind() == std::io::ErrorKind::IsADirectory => {
                    return Ok(());
                }
                Err(error) => return Err(error.into()),
            };
            let input = local.as_deref().or(seed).unwrap_or_default();
            let Some(prepared) = crate::config::Config::prepare_upload_optional(input, optional)
                .map_err(|error| RuntimeError::Invalid(error.to_string()))?
            else {
                return Ok(());
            };
            #[cfg(test)]
            self.test_point("startup-prepared");
            if self.mirror.config_snapshot()? != local {
                return Err(RuntimeError::Storage(
                    "local configuration changed during synchronization".into(),
                ));
            }
            if local.as_deref() == Some(prepared.as_slice()) {
                if self.remote_ref(&state.repo, &format!("refs/heads/{}", state.branch))?
                    == state.base
                {
                    return Ok(());
                }
                continue;
            }
            // Automatic rewrites belong to this synchronized snapshot, not the next one.
            match self.save_paths_locked(
                &mut state,
                &[(PathBuf::from("config/config.yaml"), Some(prepared))],
                "Update config",
                false,
                None,
                None,
            ) {
                Ok(()) => return Ok(()),
                Err(error) => {
                    if state.repo.head().ok().and_then(|head| head.target()) != state.base
                        || self.remote_ref(&state.repo, &format!("refs/heads/{}", state.branch))?
                            == state.base
                    {
                        return Err(error);
                    }
                }
            }
        }
        Err(RuntimeError::Storage(
            "remote configuration changed during synchronization".into(),
        ))
    }
    pub fn sync(&self) -> Result<()> {
        let _lock = self.lock_file()?;
        let _config_lock = self.lock_config()?;
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        self.sync_locked(&mut state)
    }
    fn sync_locked(&self, state: &mut State) -> Result<()> {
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
                        "+{branch_ref}:refs/remotes/origin/{}",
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
                        return self.observe_tree(state);
                    }
                    if !state.repo.graph_descendant_of(oid, head).map_err(error)? {
                        let synchronized = state
                            .repo
                            .find_reference(&format!("refs/cliproxy/synced/{}", state.branch))
                            .ok()
                            .and_then(|reference| reference.target());
                        if synchronized != Some(head) {
                            return Err(RuntimeError::Storage(
                                "Git branch diverged from remote".into(),
                            ));
                        }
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
            state
                .repo
                .reference(
                    &format!("refs/cliproxy/synced/{}", state.branch),
                    oid,
                    true,
                    "record synchronized replica tip",
                )
                .map_err(error)?;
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
            if state
                .repo
                .head()
                .ok()
                .and_then(|head| head.target())
                .is_some()
            {
                return Err(RuntimeError::Storage(
                    "remote Git branch does not exist".into(),
                ));
            }
            state.repo.set_head(&branch_ref).map_err(error)?;
        }
        self.observe_tree(state)
    }
    fn observe_tree(&self, state: &mut State) -> Result<()> {
        if state.observed == state.base {
            return Ok(());
        }
        let tree = state
            .base
            .map(|oid| state.repo.find_commit(oid).and_then(|commit| commit.tree()))
            .transpose()
            .map_err(error)?;
        let config = tree
            .as_ref()
            .and_then(|tree| tree.get_path(Path::new("config/config.yaml")).ok())
            .map(|entry| state.repo.find_blob(entry.id()))
            .transpose()
            .map_err(error)?;
        *self
            .mirror
            .config_seen
            .lock()
            .unwrap_or_else(|poison| poison.into_inner()) =
            config.as_ref().map(|blob| blob.content().to_vec());
        let mut observed = BTreeMap::new();
        if let Some(entry) = tree
            .as_ref()
            .and_then(|tree| tree.get_path(Path::new("auths")).ok())
        {
            let auths = state.repo.find_tree(entry.id()).map_err(error)?;
            for entry in &auths {
                let Ok(name) = entry.name() else { continue };
                if !name.to_ascii_lowercase().ends_with(".json")
                    || entry.kind() != Some(git2::ObjectType::Blob)
                {
                    continue;
                }
                let blob = state.repo.find_blob(entry.id()).map_err(error)?;
                observed.insert(name.to_owned(), blob.content().to_vec());
            }
        }
        self.mirror.replace_observed_auths(observed);
        state.observed = state.base;
        Ok(())
    }
    fn check_watched(
        &self,
        state: &State,
        changes: &[(PathBuf, Option<Vec<u8>>)],
        expected: Option<&[u8]>,
    ) -> Result<()> {
        let tree = state
            .base
            .map(|oid| state.repo.find_commit(oid).and_then(|commit| commit.tree()))
            .transpose()
            .map_err(error)?;
        for (relative, bytes) in changes {
            let entry = tree.as_ref().map(|tree| tree.get_path(relative));
            let blob = match entry {
                Some(Ok(entry)) => Some(state.repo.find_blob(entry.id()).map_err(error)?),
                Some(Err(failure)) if failure.code() != git2::ErrorCode::NotFound => {
                    return Err(error(failure));
                }
                _ => None,
            };
            let baseline = blob.as_ref().map(|blob| blob.content());
            if bytes.is_none() && baseline.is_some() {
                return Err(RuntimeError::Storage(
                    "refusing watcher-originated removal of tracked auth; use an explicit delete"
                        .into(),
                ));
            }
            if baseline != expected && baseline != bytes.as_deref() {
                return Err(RuntimeError::Storage("watched Git baseline changed".into()));
            }
            let local = match std::fs::read(self.mirror.root.join(relative)) {
                Ok(bytes) => Some(bytes),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
                Err(error) => return Err(error.into()),
            };
            if local.as_deref() != bytes.as_deref() {
                return Err(RuntimeError::Storage("watched Git file changed".into()));
            }
        }
        Ok(())
    }
    fn save_paths(
        &self,
        changes: &[(PathBuf, Option<Vec<u8>>)],
        message: &str,
        watched: bool,
        expected: Option<&[u8]>,
        replacement_expected: Option<&[u8]>,
    ) -> Result<()> {
        let _lock = self.lock_file()?;
        let _config_lock = self.lock_config()?;
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if let Some(expected) = replacement_expected {
            if changes.len() != 1
                || changes[0].0 != Path::new("config/config.yaml")
                || std::fs::read(&self.mirror.config_path).ok().as_deref() != Some(expected)
            {
                return Err(RuntimeError::Storage(
                    "managed Git configuration changed during update".into(),
                ));
            }
        }
        if watched {
            self.check_watched(&state, changes, expected)?;
        }
        self.sync_locked(&mut state)?;
        self.save_paths_locked(
            &mut state,
            changes,
            message,
            watched,
            expected,
            replacement_expected,
        )
    }
    fn save_paths_locked(
        &self,
        state: &mut State,
        changes: &[(PathBuf, Option<Vec<u8>>)],
        message: &str,
        watched: bool,
        expected: Option<&[u8]>,
        replacement_expected: Option<&[u8]>,
    ) -> Result<()> {
        if let Some(expected) = replacement_expected {
            if std::fs::read(&self.mirror.config_path).ok().as_deref() != Some(expected) {
                return Err(RuntimeError::Storage(
                    "managed Git configuration changed during update".into(),
                ));
            }
        }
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
        for (relative, bytes) in changes {
            if relative.is_absolute()
                || relative
                    .components()
                    .any(|part| !matches!(part, std::path::Component::Normal(_)))
            {
                return Err(RuntimeError::Invalid("invalid Git managed path".into()));
            }
            let authorized_config_replacement = replacement_expected.is_some_and(|expected| {
                relative == Path::new("config/config.yaml")
                    && std::fs::read(self.mirror.root.join(relative))
                        .ok()
                        .as_deref()
                        == Some(expected)
            });
            if !watched
                && !authorized_config_replacement
                && dirty.deltas().any(|delta| {
                    (delta.new_file().path() == Some(relative.as_path())
                        || delta.old_file().path() == Some(relative.as_path()))
                        && !(bytes.is_none()
                            && delta.status() == git2::Delta::Deleted
                            && original_index
                                .get_path(relative, 0)
                                .map(|entry| (entry.id, entry.mode))
                                == index
                                    .get_path(relative, 0)
                                    .map(|entry| (entry.id, entry.mode)))
                })
            {
                return Err(RuntimeError::Storage(
                    "managed Git file has local changes".into(),
                ));
            }
        }
        if replacement_expected.is_some()
            && dirty.deltas().any(|delta| {
                let path = delta.new_file().path().or_else(|| delta.old_file().path());
                path != Some(Path::new("config/config.yaml"))
            })
        {
            return Err(RuntimeError::Storage(
                "managed Git file has local changes".into(),
            ));
        }
        drop(dirty);
        if replacement_expected.is_some() {
            let staged = state
                .repo
                .diff_tree_to_index(
                    state
                        .base
                        .and_then(|oid| state.repo.find_commit(oid).ok())
                        .and_then(|commit| commit.tree().ok())
                        .as_ref(),
                    Some(&original_index),
                    None,
                )
                .map_err(error)?;
            if staged.deltas().next().is_some() {
                return Err(RuntimeError::Storage(
                    "managed Git index has local changes".into(),
                ));
            }
        }
        if watched {
            self.check_watched(&state, changes, expected)?;
            let staged = state
                .repo
                .diff_tree_to_index(
                    state
                        .base
                        .and_then(|oid| state.repo.find_commit(oid).ok())
                        .and_then(|commit| commit.tree().ok())
                        .as_ref(),
                    Some(&original_index),
                    None,
                )
                .map_err(error)?;
            for (relative, _) in changes {
                if staged.deltas().any(|delta| {
                    delta.new_file().path() == Some(relative.as_path())
                        || delta.old_file().path() == Some(relative.as_path())
                }) {
                    return Err(RuntimeError::Storage(
                        "managed Git index has local changes".into(),
                    ));
                }
            }
        }
        let prepared =
            if watched && changes.len() == 1 && changes[0].0 == Path::new("config/config.yaml") {
                Some([(
                    changes[0].0.clone(),
                    changes[0]
                        .1
                        .as_deref()
                        .map(crate::config::Config::prepare_upload)
                        .transpose()
                        .map_err(|error| RuntimeError::Invalid(error.to_string()))?,
                )])
            } else {
                None
            };
        let changes = prepared
            .as_ref()
            .map_or(changes, |changes| changes.as_slice());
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
            let current = state.repo.head().ok();
            if current.as_ref().and_then(|head| head.target()) != state.base
                || current.as_ref().and_then(|head| head.name().ok()) != Some(branch_ref.as_str())
                    && state.base.is_some()
            {
                return Err(RuntimeError::Storage("local Git branch changed".into()));
            }
            for (relative, bytes) in changes {
                if std::fs::read(self.mirror.root.join(relative))
                    .ok()
                    .as_deref()
                    != bytes.as_deref()
                {
                    return Err(RuntimeError::Storage("managed Git file changed".into()));
                }
            }
            #[cfg(test)]
            self.test_point("before-push");
            state
                .repo
                .reference(&transient, oid, false, "managed save")
                .map_err(error)?;
            let mut options = PushOptions::new();
            let mut callbacks = self.callbacks();
            let expected = state.base.unwrap_or(Oid::ZERO_SHA1);
            callbacks.push_negotiation(move |updates| {
                if updates.iter().any(|update| update.src() != expected) {
                    return Err(git2::Error::from_str("remote Git branch changed"));
                }
                Ok(())
            });
            options.remote_callbacks(callbacks);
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
            if let Some(base) = state.base {
                state
                    .repo
                    .reference_matching(&branch_ref, oid, true, base, message)
                    .map_err(error)?;
            } else {
                state
                    .repo
                    .reference(&branch_ref, oid, false, message)
                    .map_err(error)?;
            }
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
                state
                    .repo
                    .reference(
                        &format!("refs/cliproxy/synced/{}", state.branch),
                        oid,
                        true,
                        "record published replica tip",
                    )
                    .map_err(error)?;
                for (relative, bytes) in changes {
                    if relative == Path::new("config/config.yaml") {
                        *self
                            .mirror
                            .config_seen
                            .lock()
                            .unwrap_or_else(|poison| poison.into_inner()) = bytes.clone();
                    } else if let Some(name) = relative.file_name().and_then(|name| name.to_str()) {
                        match bytes {
                            Some(bytes) => self.mirror.record_auth(name, bytes),
                            None => self.mirror.forget_auth(name),
                        }
                    }
                }
                state.observed = state.base;
                Ok(())
            }
            Err(error) => {
                if state.repo.head().ok().and_then(|head| head.target()) != state.base {
                    return Err(error);
                }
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
            false,
            None,
            None,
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
            false,
            None,
            None,
        )
    }
    pub fn delete_auth(&self, name: &str) -> Result<()> {
        self.mirror.auth_path(name)?;
        self.save_paths(
            &[(Path::new("auths").join(name), None)],
            "Delete auth credentials",
            false,
            None,
            None,
        )
    }
    pub fn save_config(&self, bytes: &[u8]) -> Result<()> {
        let bytes = crate::config::Config::prepare_upload(bytes)
            .map_err(|error| RuntimeError::Invalid(error.to_string()))?;
        self.save_paths(
            &[(PathBuf::from("config/config.yaml"), Some(bytes.to_vec()))],
            "Update config",
            false,
            None,
            None,
        )?;
        Ok(())
    }
    pub fn replace_management_config(&self, expected: &[u8], bytes: &[u8]) -> Result<()> {
        let bytes = crate::config::Config::prepare_upload(bytes)
            .map_err(|error| RuntimeError::Invalid(error.to_string()))?;
        self.save_paths(
            &[(PathBuf::from("config/config.yaml"), Some(bytes.to_vec()))],
            "Update config",
            false,
            None,
            Some(expected),
        )
    }
    pub fn persist_auth_file(
        &self,
        name: &str,
        expected: Option<&[u8]>,
        bytes: Option<&[u8]>,
    ) -> Result<()> {
        self.mirror.auth_path(name)?;
        self.save_paths(
            &[(Path::new("auths").join(name), bytes.map(<[u8]>::to_vec))],
            "Sync watched auth credentials",
            true,
            expected,
            None,
        )
    }
    pub fn persist_config_file(&self, expected: Option<&[u8]>, bytes: &[u8]) -> Result<()> {
        // Preparation happens after checking the raw local snapshot under the config lock.
        self.save_paths(
            &[(PathBuf::from("config/config.yaml"), Some(bytes.to_vec()))],
            "Sync watched config",
            true,
            expected,
            None,
        )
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
        let mut claims = self
            .claims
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
                #[cfg(test)]
                self.test_point("claim-published");
                claims.insert(key.into(), oid);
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
        let _lock = self.lock_file()?;
        let state = self
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let claims = self
            .claims
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if !claims.contains_key(key) {
            return Err(RuntimeError::Invalid("refresh claim is not owned".into()));
        }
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
        let _lock = self.lock_file()?;
        let state = self
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let mut claims = self
            .claims
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if !claims.contains_key(key) {
            return Err(RuntimeError::Invalid("refresh claim is not owned".into()));
        }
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
        let _lock = self.lock_file()?;
        let state = self
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let mut claims = self
            .claims
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let owned = *claims
            .get(key)
            .ok_or_else(|| RuntimeError::Invalid("refresh claim is not owned".into()))?;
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::{sync::mpsc, thread, time::Duration};

    #[test]
    fn claim_publication_overlaps_another_grants_dispatch_without_deadlock() {
        let root = tempfile::tempdir().unwrap();
        let remote = root.path().join("remote.git");
        Repository::init_bare(&remote).unwrap();
        let store = GitStore::open(GitConfig {
            url: remote.to_string_lossy().into_owned(),
            username: String::new(),
            token: String::new(),
            branch: "main".into(),
            local_path: root.path().join("mirror"),
        })
        .unwrap();
        let old = "a".repeat(64);
        let new = "b".repeat(64);
        assert!(store.refresh_claim(&old).unwrap());
        let (published_tx, published_rx) = mpsc::channel();
        let (resume_tx, resume_rx) = mpsc::channel();
        let resume_rx = Mutex::new(resume_rx);
        *store.test_hook.lock().unwrap() = Some(Arc::new(move |point| {
            if point == "claim-published" {
                published_tx.send(()).unwrap();
                resume_rx
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(3))
                    .unwrap();
            }
        }));
        let (done_tx, done_rx) = mpsc::channel();
        let claimant = thread::spawn({
            let store = store.clone();
            let key = new.clone();
            let done = done_tx.clone();
            move || {
                let result = (|| {
                    assert!(store.refresh_claim(&key)?);
                    store.refresh_mark_dispatched(&key)?;
                    store.refresh_complete(&key, b"{\"value\":\"new-grant\"}")
                })();
                done.send(result).unwrap();
            }
        });
        published_rx.recv_timeout(Duration::from_secs(3)).unwrap();
        let (locking_tx, locking_rx) = mpsc::channel();
        *store.test_hook.lock().unwrap() = Some(Arc::new(move |point| {
            if point == "before-file-lock" {
                locking_tx.send(()).unwrap();
            }
        }));
        let dispatcher = thread::spawn({
            let store = store.clone();
            let key = old.clone();
            move || {
                let result = (|| {
                    store.refresh_mark_dispatched(&key)?;
                    store.refresh_complete(&key, b"{\"value\":\"old-grant\"}")
                })();
                done_tx.send(result).unwrap();
            }
        });
        locking_rx.recv_timeout(Duration::from_secs(3)).unwrap();
        resume_tx.send(()).unwrap();
        for _ in 0..2 {
            done_rx
                .recv_timeout(Duration::from_secs(3))
                .expect("concurrent refresh journal operation deadlocked")
                .unwrap();
        }
        claimant.join().unwrap();
        dispatcher.join().unwrap();
        *store.test_hook.lock().unwrap() = None;
        assert_eq!(
            store.refresh_read(&old).unwrap().unwrap(),
            b"{\"value\":\"old-grant\"}"
        );
        assert_eq!(
            store.refresh_read(&new).unwrap().unwrap(),
            b"{\"value\":\"new-grant\"}"
        );
        assert!(store.refresh_release_before_send(&old).is_err());
        assert!(store.refresh_complete(&new, b"{}").is_err());
    }

    #[test]
    fn save_rejects_peer_publication_after_sync_and_recovers_without_losing_winner() {
        let root = tempfile::tempdir().unwrap();
        let remote = root.path().join("remote.git");
        Repository::init_bare(&remote).unwrap();
        let config = |name: &str| GitConfig {
            url: remote.to_string_lossy().into_owned(),
            username: String::new(),
            token: String::new(),
            branch: "main".into(),
            local_path: root.path().join(name),
        };
        let store = GitStore::open(config("one")).unwrap();
        store
            .save_auth("seed.json", &json!({"type":"codex"}))
            .unwrap();
        let peer = GitStore::open(config("two")).unwrap();
        let before = Repository::open(&store.mirror.root)
            .unwrap()
            .head()
            .unwrap()
            .target();
        *store.test_hook.lock().unwrap() = Some(Arc::new(move |point| {
            if point == "before-push" {
                peer.save_auth(
                    "winner.json",
                    &json!({"type":"codex","access_token":"winner"}),
                )
                .unwrap();
            }
        }));
        assert!(
            store
                .save_auth("loser.json", &json!({"type":"codex"}))
                .is_err()
        );
        assert!(!store.mirror.auth_dir.join("loser.json").exists());
        assert_eq!(
            Repository::open(&store.mirror.root)
                .unwrap()
                .head()
                .unwrap()
                .target(),
            before
        );
        *store.test_hook.lock().unwrap() = None;
        store
            .save_auth("recovery.json", &json!({"type":"codex"}))
            .unwrap();
        let recovered = GitStore::open(config("recovered")).unwrap();
        assert!(recovered.mirror.auth_dir.join("winner.json").exists());
        assert!(recovered.mirror.auth_dir.join("recovery.json").exists());
        assert!(!recovered.mirror.auth_dir.join("loser.json").exists());
    }

    #[test]
    fn save_cas_rejects_a_remote_rewind_that_would_otherwise_fast_forward() {
        let root = tempfile::tempdir().unwrap();
        let remote = root.path().join("remote.git");
        Repository::init_bare(&remote).unwrap();
        let store = GitStore::open(GitConfig {
            url: remote.to_string_lossy().into_owned(),
            username: String::new(),
            token: String::new(),
            branch: "main".into(),
            local_path: root.path().join("mirror"),
        })
        .unwrap();
        store
            .save_auth("seed.json", &json!({"type":"codex"}))
            .unwrap();
        let first = Repository::open(&store.mirror.root)
            .unwrap()
            .head()
            .unwrap()
            .target()
            .unwrap();
        store
            .save_auth("second.json", &json!({"type":"codex"}))
            .unwrap();
        let before = Repository::open(&store.mirror.root)
            .unwrap()
            .head()
            .unwrap()
            .target();
        *store.test_hook.lock().unwrap() = Some(Arc::new({
            let remote = remote.clone();
            move |point| {
                if point == "before-push" {
                    Repository::open_bare(&remote)
                        .unwrap()
                        .reference("refs/heads/main", first, true, "Concurrent remote rewind")
                        .unwrap();
                }
            }
        }));
        assert!(
            store
                .save_auth("loser.json", &json!({"type":"codex"}))
                .is_err()
        );
        assert!(!store.mirror.auth_dir.join("loser.json").exists());
        assert_eq!(
            Repository::open(&store.mirror.root)
                .unwrap()
                .head()
                .unwrap()
                .target(),
            before
        );
        assert_eq!(
            Repository::open_bare(&remote)
                .unwrap()
                .find_reference("refs/heads/main")
                .unwrap()
                .target(),
            Some(first)
        );
    }

    #[test]
    fn startup_preparation_uses_the_peer_winner_after_each_publication_race() {
        for point in ["startup-prepared", "before-push"] {
            let root = tempfile::tempdir().unwrap();
            let remote = root.path().join("remote.git");
            let repo = Repository::init_bare(&remote).unwrap();
            let raw = b"port: 8317\nremote-management:\n  secret-key: startup-secret\n";
            let mut config_tree = repo.treebuilder(None).unwrap();
            config_tree
                .insert("config.yaml", repo.blob(raw).unwrap(), 0o100644)
                .unwrap();
            let mut root_tree = repo.treebuilder(None).unwrap();
            root_tree
                .insert("config", config_tree.write().unwrap(), 0o040000)
                .unwrap();
            let tree = repo.find_tree(root_tree.write().unwrap()).unwrap();
            let signature = Signature::now("CPA peer", "peer@example.test").unwrap();
            repo.commit(
                Some("refs/heads/main"),
                &signature,
                &signature,
                "Initial config",
                &tree,
                &[],
            )
            .unwrap();
            let config = |name: &str| GitConfig {
                url: remote.to_string_lossy().into_owned(),
                username: String::new(),
                token: String::new(),
                branch: "main".into(),
                local_path: root.path().join(name),
            };
            let store = GitStore::open(config("one")).unwrap();
            let peer = GitStore::open(config("two")).unwrap();
            let published = Arc::new(std::sync::atomic::AtomicBool::new(false));
            *store.test_hook.lock().unwrap() = Some(Arc::new({
                let published = published.clone();
                move |at| {
                    if at == point && !published.swap(true, std::sync::atomic::Ordering::SeqCst) {
                        peer.save_config(
                            b"port: 8320\nremote-management:\n  secret-key: peer-secret\n",
                        )
                        .unwrap();
                        peer.save_auth("peer.json", &json!({"type":"codex"}))
                            .unwrap();
                    }
                }
            }));
            store.bootstrap_optional(None, false).unwrap();
            assert!(published.load(std::sync::atomic::Ordering::SeqCst));
            let winner = GitStore::open(config("winner")).unwrap();
            let bytes = std::fs::read(&winner.mirror.config_path).unwrap();
            assert_eq!(std::fs::read(&store.mirror.config_path).unwrap(), bytes);
            assert_eq!(store.mirror.observed_config().unwrap(), bytes);
            let config = crate::config::Config::parse_yaml(&bytes).unwrap();
            assert_eq!(config.port(), 8320);
            assert!(
                bcrypt::verify(
                    "peer-secret",
                    config.value["remote-management"]["secret-key"]
                        .as_str()
                        .unwrap()
                )
                .unwrap()
            );
            assert!(store.mirror.auth_dir.join("peer.json").exists());
        }
    }

    #[test]
    fn startup_preparation_preserves_a_concurrently_created_local_config() {
        let root = tempfile::tempdir().unwrap();
        let remote = root.path().join("remote.git");
        let repo = Repository::init_bare(&remote).unwrap();
        let store = GitStore::open(GitConfig {
            url: remote.to_string_lossy().into_owned(),
            username: String::new(),
            token: String::new(),
            branch: "main".into(),
            local_path: root.path().join("mirror"),
        })
        .unwrap();
        let path = store.mirror.config_path.clone();
        *store.test_hook.lock().unwrap() = Some(Arc::new(move |point| {
            if point == "startup-prepared" {
                std::fs::write(&path, b"port: 8399\n").unwrap();
            }
        }));
        assert!(
            store
                .bootstrap_optional(Some(b"port: 8317\n"), false)
                .is_err()
        );
        assert_eq!(
            std::fs::read(&store.mirror.config_path).unwrap(),
            b"port: 8399\n"
        );
        assert!(repo.find_reference("refs/heads/main").is_err());
    }
}
