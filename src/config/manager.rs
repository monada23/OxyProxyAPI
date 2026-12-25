use super::{Config, ConfigError, edit::edit_yaml};
use serde_json::Value;
use sha2::Digest;
use std::{
    collections::HashMap,
    fs::{self, File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{Arc, LazyLock, Mutex},
};
use thiserror::Error;

#[derive(Clone, Debug)]
pub struct ConfigFileSnapshot {
    pub bytes: Arc<[u8]>,
    pub etag: String,
}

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

    pub(crate) fn prepare_startup(
        path: &Path,
        optional: bool,
    ) -> Result<Option<Config>, ConfigError> {
        let mut identities = STARTUP_IDENTITIES
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let mut file = match StartupFile::open(path) {
            Ok(file) => file,
            Err(error)
                if optional
                    && matches!(
                        error.kind(),
                        io::ErrorKind::NotFound | io::ErrorKind::IsADirectory
                    ) =>
            {
                return Ok(None);
            }
            Err(error) => return Err(error.into()),
        };
        file.prepare(optional, &mut identities)
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn file_snapshot(&self) -> Result<ConfigFileSnapshot, ConfigError> {
        let bytes = fs::read(&self.path)?;
        let etag = config_hash(&bytes);
        Ok(ConfigFileSnapshot {
            bytes: Arc::from(bytes),
            etag,
        })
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
        let current = self.file_snapshot()?;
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
    ) -> Result<ConfigFileSnapshot, ConfigWriteError> {
        let current = self.file_snapshot()?;
        if expected_etag.is_some_and(|expected| !etag_matches(expected, &current.etag)) {
            return Err(ConfigWriteError::PreconditionFailed);
        }
        super::stream::validate_save(&current.bytes, bytes)?;
        Config::parse_yaml(bytes)?;
        Ok(current)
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

// Serialize identity allocation through descriptor close, including read-only loads of the same inode.
static STARTUP_IDENTITIES: LazyLock<Mutex<HashMap<FileIdentity, String>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct FileIdentity {
    device: u64,
    inode: u64,
}

#[cfg(unix)]
fn file_identity(file: &File) -> io::Result<FileIdentity> {
    use std::os::unix::fs::MetadataExt;
    let metadata = file.metadata()?;
    Ok(FileIdentity {
        device: metadata.dev(),
        inode: metadata.ino(),
    })
}

#[cfg(unix)]
fn path_identity(path: &Path) -> io::Result<FileIdentity> {
    use std::os::unix::fs::MetadataExt;
    let metadata = fs::metadata(path)?;
    Ok(FileIdentity {
        device: metadata.dev(),
        inode: metadata.ino(),
    })
}

#[cfg(windows)]
fn file_identity(file: &File) -> io::Result<FileIdentity> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Storage::FileSystem::{
        BY_HANDLE_FILE_INFORMATION, GetFileInformationByHandle,
    };
    let mut info = std::mem::MaybeUninit::<BY_HANDLE_FILE_INFORMATION>::uninit();
    // The live file owns the handle; Windows initializes the complete structure on success.
    if unsafe { GetFileInformationByHandle(file.as_raw_handle(), info.as_mut_ptr()) } == 0 {
        return Err(io::Error::last_os_error());
    }
    let info = unsafe { info.assume_init() };
    Ok(FileIdentity {
        device: u64::from(info.dwVolumeSerialNumber),
        inode: (u64::from(info.nFileIndexHigh) << 32) | u64::from(info.nFileIndexLow),
    })
}

#[cfg(windows)]
fn path_identity(path: &Path) -> io::Result<FileIdentity> {
    file_identity(&File::open(path)?)
}

fn check_startup_path(path: &Path, identity: FileIdentity) -> io::Result<()> {
    match path_identity(path) {
        Ok(current) if current == identity => Ok(()),
        Ok(_) => Err(io::Error::new(
            io::ErrorKind::WouldBlock,
            "configuration file changed",
        )),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Err(io::Error::new(
            io::ErrorKind::WouldBlock,
            "configuration file disappeared",
        )),
        Err(error) => Err(error),
    }
}

fn is_read_only(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::PermissionDenied | io::ErrorKind::ReadOnlyFilesystem
    ) || cfg!(windows) && error.raw_os_error() == Some(19) // ERROR_WRITE_PROTECT
}

#[cfg(unix)]
fn lock_startup(file: &File, writable: bool) -> io::Result<()> {
    if writable {
        file.lock()
    } else {
        file.lock_shared()
    }
}

#[cfg(windows)]
fn lock_startup(file: &File, writable: bool) -> io::Result<()> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::{
        Storage::FileSystem::{LOCKFILE_EXCLUSIVE_LOCK, LockFileEx},
        System::IO::OVERLAPPED,
    };
    let mut overlap = OVERLAPPED::default();
    // Match CPA's distant byte lock so external editors can still read and write the config.
    unsafe {
        overlap.Anonymous.Anonymous.OffsetHigh = 1 << 30;
    }
    let flags = if writable { LOCKFILE_EXCLUSIVE_LOCK } else { 0 };
    // The handle and initialized OVERLAPPED remain valid throughout this synchronous call.
    if unsafe { LockFileEx(file.as_raw_handle(), flags, 0, 1, 0, &mut overlap) } == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

struct StartupFile<'a> {
    path: &'a Path,
    file: File,
    identity: FileIdentity,
    bytes: Vec<u8>,
    write_error: Option<io::Error>,
}

impl<'a> StartupFile<'a> {
    fn open(path: &'a Path) -> io::Result<Self> {
        let metadata = fs::metadata(path)?;
        if metadata.is_dir() {
            return Err(io::Error::new(
                io::ErrorKind::IsADirectory,
                "configuration file is a directory",
            ));
        }
        if !metadata.is_file() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "configuration must be a regular file",
            ));
        }
        #[cfg(unix)]
        let expected = {
            use std::os::unix::fs::MetadataExt;
            FileIdentity {
                device: metadata.dev(),
                inode: metadata.ino(),
            }
        };
        #[cfg(windows)]
        let expected = path_identity(path)?;
        let (mut file, write_error) = match OpenOptions::new().read(true).write(true).open(path) {
            Ok(file) => (file, None),
            Err(error) if is_read_only(&error) => (File::open(path)?, Some(error)),
            Err(error) => return Err(error),
        };
        let identity = file_identity(&file)?;
        if identity != expected {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "configuration file changed while opening",
            ));
        }
        lock_startup(&file, write_error.is_none())?;
        check_startup_path(path, identity)?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;
        check_startup_path(path, identity)?;
        Ok(Self {
            path,
            file,
            identity,
            bytes,
            write_error,
        })
    }

    fn prepare(
        &mut self,
        optional: bool,
        identities: &mut HashMap<FileIdentity, String>,
    ) -> Result<Option<Config>, ConfigError> {
        let Some(mut prepared) = super::stream::prepare_startup_optional(
            &self.bytes,
            optional,
            false,
            identities.get(&self.identity).map(String::as_str),
        )?
        else {
            return Ok(None);
        };
        match self.replace(&prepared.bytes) {
            Ok(()) => {
                identities.remove(&self.identity);
            }
            Err(error) if self.write_error.is_some() && is_read_only(&error) => {
                if let Some(id) = prepared.generated_id {
                    identities.insert(self.identity, id);
                } else {
                    identities.remove(&self.identity);
                }
                tracing::debug!(%error, "configuration is read-only; startup rewrites were not persisted");
                prepared.config.set_source_hash(&self.bytes);
            }
            Err(error) => return Err(error.into()),
        };
        Ok(Some(prepared.config))
    }

    fn replace(&mut self, replacement: &[u8]) -> io::Result<()> {
        check_startup_path(self.path, self.identity)?;
        self.file.seek(SeekFrom::Start(0))?;
        let mut current = Vec::new();
        self.file.read_to_end(&mut current)?;
        if current != self.bytes {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "configuration contents changed",
            ));
        }
        if replacement == current {
            return Ok(());
        }
        if let Some(error) = &self.write_error {
            return Err(match error.raw_os_error() {
                Some(code) => io::Error::from_raw_os_error(code),
                None => io::Error::new(error.kind(), error.to_string()),
            });
        }
        check_startup_path(self.path, self.identity)?;
        let path = self.path;
        let identity = self.identity;
        replace_startup_contents(&mut self.file, &self.bytes, replacement, || {
            check_startup_path(path, identity)
        })
    }
}

fn overwrite_startup_contents(file: &mut File, bytes: &[u8]) -> io::Result<()> {
    file.seek(SeekFrom::Start(0))?;
    file.write_all(bytes)?;
    file.set_len(bytes.len() as u64)?;
    file.sync_all()
}

fn replace_startup_contents(
    file: &mut File,
    original: &[u8],
    replacement: &[u8],
    check: impl FnOnce() -> io::Result<()>,
) -> io::Result<()> {
    if let Err(error) = overwrite_startup_contents(file, replacement).and_then(|()| check()) {
        if let Err(restore) = overwrite_startup_contents(file, original) {
            return Err(io::Error::new(
                error.kind(),
                format!("{error}; restore configuration snapshot: {restore}"),
            ));
        }
        return Err(error);
    }
    Ok(())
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

    fn read_only_startup(path: &Path, identities: &mut HashMap<FileIdentity, String>) -> Config {
        let mut file = File::open(path).unwrap();
        lock_startup(&file, false).unwrap();
        let identity = file_identity(&file).unwrap();
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes).unwrap();
        // Use a genuinely read-only descriptor, independent of chmod or privileged test users.
        StartupFile {
            path,
            file,
            identity,
            bytes,
            write_error: Some(io::ErrorKind::PermissionDenied.into()),
        }
        .prepare(false, identities)
        .unwrap()
        .unwrap()
    }

    #[test]
    fn startup_read_only_identity_reuse_promotion_and_explicit_retirement() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.yaml");
        let alias = dir.path().join("hardlink.yaml");
        let original = b"port: 8317\n";
        fs::write(&path, original).unwrap();
        fs::hard_link(&path, &alias).unwrap();
        let mut identities = HashMap::new();
        let initial = read_only_startup(&path, &mut identities);
        let id = initial.value["server"]["server-id"]
            .as_str()
            .unwrap()
            .to_owned();
        assert!(!uuid::Uuid::parse_str(&id).unwrap().is_nil());
        assert_eq!(initial.source_hash(), config_hash(original));
        assert_eq!(fs::read(&path).unwrap(), original);
        let reused = read_only_startup(&alias, &mut identities);
        assert_eq!(reused.value["server"]["server-id"], id);
        assert_eq!(reused.source_hash(), initial.source_hash());

        let promoted = StartupFile::open(&path)
            .unwrap()
            .prepare(false, &mut identities)
            .unwrap()
            .unwrap();
        let saved = fs::read(&path).unwrap();
        assert_eq!(promoted.value["server"]["server-id"], id);
        assert_eq!(
            Config::document_value(&saved).unwrap()["server"]["server-id"],
            id
        );
        assert_eq!(promoted.source_hash(), config_hash(&saved));
        assert!(identities.is_empty());

        fs::write(&path, original).unwrap();
        let temporary = read_only_startup(&path, &mut identities);
        assert_ne!(temporary.value["server"]["server-id"], id);
        let explicit = "8237fe4a-1419-4a20-8b39-77dbc44168cc";
        let rotated = format!(
            "port: 8317\nserver: {{server-id: ' {} '}}\n",
            explicit.to_uppercase()
        );
        fs::write(&path, &rotated).unwrap();
        let accepted = read_only_startup(&path, &mut identities);
        assert_eq!(accepted.value["server"]["server-id"], explicit);
        assert_eq!(accepted.source_hash(), config_hash(rotated.as_bytes()));
        assert_eq!(fs::read(&path).unwrap(), rotated.as_bytes());
        assert!(identities.is_empty());
        fs::write(&path, original).unwrap();
        let regenerated = read_only_startup(&path, &mut identities);
        assert_ne!(
            regenerated.value["server"]["server-id"],
            temporary.value["server"]["server-id"]
        );
        assert_ne!(regenerated.value["server"]["server-id"], explicit);

        let displaced = dir.path().join("displaced.yaml");
        fs::rename(&path, &displaced).unwrap();
        fs::write(&path, original).unwrap();
        let replacement = read_only_startup(&path, &mut identities);
        assert_ne!(
            replacement.value["server"]["server-id"],
            regenerated.value["server"]["server-id"]
        );
        let same_inode = read_only_startup(&alias, &mut identities);
        assert_eq!(
            same_inode.value["server"]["server-id"],
            regenerated.value["server"]["server-id"]
        );
    }

    #[test]
    fn startup_fences_content_and_identical_bytes_on_a_replaced_inode() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.yaml");
        let original = b"port: 8317\n";
        fs::write(&path, original).unwrap();
        let mut transaction = StartupFile::open(&path).unwrap();
        fs::write(&path, b"port: 9000\n").unwrap();
        let error = transaction.prepare(true, &mut HashMap::new()).unwrap_err();
        assert!(
            matches!(error, ConfigError::Io(error) if error.kind() == io::ErrorKind::WouldBlock)
        );
        assert_eq!(fs::read(&path).unwrap(), b"port: 9000\n");
        drop(transaction);

        fs::write(&path, original).unwrap();
        let mut transaction = StartupFile::open(&path).unwrap();
        let replacement = dir.path().join("replacement.yaml");
        fs::write(&replacement, original).unwrap();
        fs::rename(&replacement, &path).unwrap();
        let error = transaction.prepare(true, &mut HashMap::new()).unwrap_err();
        assert!(
            matches!(error, ConfigError::Io(error) if error.kind() == io::ErrorKind::WouldBlock)
        );
        assert_eq!(fs::read(&path).unwrap(), original);
    }

    #[test]
    fn startup_write_failure_restores_the_same_descriptor_contents() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.yaml");
        let original = b"port: 8317\n# original bytes\n";
        fs::write(&path, original).unwrap();
        let mut transaction = StartupFile::open(&path).unwrap();
        let identity = transaction.identity;
        let error = replace_startup_contents(&mut transaction.file, original, b"port: 9\n", || {
            assert_eq!(fs::read(&path).unwrap(), b"port: 9\n");
            Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "path changed after write",
            ))
        })
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
        assert_eq!(fs::read(&path).unwrap(), original);
        assert_eq!(file_identity(&transaction.file).unwrap(), identity);
    }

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
