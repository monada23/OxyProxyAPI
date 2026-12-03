use super::PluginError;
use libloading::Library;
use std::{path::Path, sync::Arc};

pub(super) fn load_image(source: &Path) -> Result<Arc<Library>, PluginError> {
    // dlopen caches by image identity; each logical instance needs its own native
    // globals or a second init would replace the first instance's host context.
    let directory = std::env::temp_dir().join(format!(
        "oxyproxy-plugin-{}-{}",
        std::process::id(),
        uuid::Uuid::new_v4()
    ));
    let mut builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder
        .create(&directory)
        .map_err(|error| PluginError::Load(error.to_string()))?;
    let name = source
        .file_name()
        .ok_or_else(|| PluginError::Load("plugin path has no filename".into()))?;
    let destination = directory.join(name);
    if let Err(error) = std::fs::copy(source, &destination) {
        let _ = std::fs::remove_dir(&directory);
        return Err(PluginError::Load(error.to_string()));
    }
    let loaded = unsafe { Library::new(&destination) }
        .map(Arc::new)
        .map_err(|error| PluginError::Load(error.to_string()));
    // POSIX retains the mapping after unlink. Windows keeps the private image
    // until process exit, matching its resident Go runtime/late callback lifetime.
    #[cfg(unix)]
    {
        let _ = std::fs::remove_file(&destination);
        let _ = std::fs::remove_dir(&directory);
    }
    #[cfg(not(unix))]
    if loaded.is_err() {
        let _ = std::fs::remove_file(&destination);
        let _ = std::fs::remove_dir(&directory);
    }
    loaded
}
