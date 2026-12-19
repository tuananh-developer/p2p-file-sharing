use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use serde_json::Value;
use uuid::Uuid;

const STORE_VERSION: u8 = 1;
const MAX_DIRECTORIES: usize = 12;

/// Remembers recent download folders so resume scans do not require users to
/// select the same location every time the desktop app starts.
pub struct DownloadDirectoryStore {
    path: PathBuf,
    directories: Mutex<Vec<PathBuf>>,
}

impl DownloadDirectoryStore {
    pub fn new(path: PathBuf) -> Self {
        Self { path, directories: Mutex::new(Vec::new()) }
    }

    pub fn load(&self) -> Result<(), String> {
        let directories = match fs::read(&self.path) {
            Ok(bytes) => serde_json::from_slice::<Value>(&bytes)
                .ok()
                .and_then(|value| {
                    if value.get("version").and_then(Value::as_u64) != Some(STORE_VERSION as u64) {
                        return None;
                    }
                    value.get("directories").and_then(Value::as_array).cloned()
                })
                .unwrap_or_default(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(error) => return Err(error.to_string()),
        };

        let mut seen = std::collections::HashSet::new();
        let normalized = directories.into_iter()
            .filter_map(|value| value.as_str().map(PathBuf::from))
            .filter_map(|path| fs::canonicalize(path).ok())
            .filter(|path| seen.insert(path.clone()))
            .take(MAX_DIRECTORIES)
            .collect::<Vec<_>>();
        *self.directories.lock().map_err(|_| "Download directory store lock was poisoned.".to_owned())? = normalized;
        Ok(())
    }

    pub fn list(&self) -> Result<Vec<PathBuf>, String> {
        let mut directories = self.directories.lock()
            .map_err(|_| "Download directory store lock was poisoned.".to_owned())?;
        let previous_len = directories.len();
        directories.retain(|path| {
            fs::symlink_metadata(path)
                .is_ok_and(|metadata| !metadata.file_type().is_symlink() && metadata.is_dir())
        });
        if directories.len() != previous_len {
            self.persist_locked(&directories)?;
        }
        Ok(directories.clone())
    }

    pub fn remember(&self, directory: &Path) -> Result<PathBuf, String> {
        let metadata = fs::symlink_metadata(directory).map_err(|error| error.to_string())?;
        if metadata.file_type().is_symlink() || !metadata.is_dir() {
            return Err("The download destination must be a real directory.".to_owned());
        }
        let canonical = fs::canonicalize(directory).map_err(|error| error.to_string())?;
        let mut directories = self.directories.lock()
            .map_err(|_| "Download directory store lock was poisoned.".to_owned())?;
        directories.retain(|item| item != &canonical);
        directories.insert(0, canonical.clone());
        directories.truncate(MAX_DIRECTORIES);
        self.persist_locked(&directories)?;
        Ok(canonical)
    }

    fn persist_locked(&self, directories: &[PathBuf]) -> Result<(), String> {
        let parent = self.path.parent().ok_or_else(|| "Download directory store path is unavailable.".to_owned())?;
        fs::create_dir_all(parent).map_err(|error| error.to_string())?;
        let temporary = self.path.with_extension(format!("{}.tmp", Uuid::new_v4()));
        let values = directories.iter()
            .map(|path| path.to_string_lossy().to_string())
            .collect::<Vec<_>>();
        let payload = serde_json::to_vec(&serde_json::json!({
            "version": STORE_VERSION,
            "directories": values,
        })).map_err(|error| error.to_string())?;

        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(&temporary).map_err(|error| error.to_string())?;
        file.write_all(&payload).map_err(|error| error.to_string())?;
        file.sync_all().map_err(|error| error.to_string())?;
        drop(file);

        #[cfg(windows)]
        if self.path.exists() {
            let backup = self.path.with_extension(format!("{}.bak", Uuid::new_v4()));
            fs::rename(&self.path, &backup).map_err(|error| error.to_string())?;
            if let Err(error) = fs::rename(&temporary, &self.path) {
                let _ = fs::rename(&backup, &self.path);
                let _ = fs::remove_file(&temporary);
                return Err(error.to_string());
            }
            let _ = fs::remove_file(backup);
            return Ok(());
        }

        if let Err(error) = fs::rename(&temporary, &self.path) {
            let _ = fs::remove_file(&temporary);
            return Err(error.to_string());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn remembers_recent_directories_and_restores_them_after_restart() {
        let root = tempfile::tempdir().unwrap();
        let first = root.path().join("first");
        let second = root.path().join("second");
        fs::create_dir_all(&first).unwrap();
        fs::create_dir_all(&second).unwrap();
        let store_path = root.path().join("settings/download-directories.json");

        let store = DownloadDirectoryStore::new(store_path.clone());
        store.load().unwrap();
        store.remember(&first).unwrap();
        store.remember(&second).unwrap();
        store.remember(&first).unwrap();
        assert_eq!(store.list().unwrap(), vec![fs::canonicalize(&first).unwrap(), fs::canonicalize(&second).unwrap()]);

        let recovered = DownloadDirectoryStore::new(store_path);
        recovered.load().unwrap();
        assert_eq!(recovered.list().unwrap(), vec![fs::canonicalize(&first).unwrap(), fs::canonicalize(&second).unwrap()]);
    }

 

    #[test]
    fn removes_download_directories_that_were_deleted() {
        let root = tempfile::tempdir().unwrap();
        let destination = root.path().join("downloads");
        fs::create_dir(&destination).unwrap();
        let store = DownloadDirectoryStore::new(root.path().join("settings/download-directories.json"));
        store.load().unwrap();
        store.remember(&destination).unwrap();
        fs::remove_dir(&destination).unwrap();
        assert!(store.list().unwrap().is_empty());
    }

    #[test]
    fn rejects_symlink_destinations() {
        let root = tempfile::tempdir().unwrap();
        let target = root.path().join("real");
        let link = root.path().join("link");
        fs::create_dir(&target).unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(&target, &link).unwrap();

        let store = DownloadDirectoryStore::new(root.path().join("dirs.json"));
        store.load().unwrap();
        #[cfg(unix)]
        assert!(store.remember(&link).is_err());
    }
}
