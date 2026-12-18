use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Seek, SeekFrom},
    path::{Path, PathBuf},
    time::SystemTime,
};

#[cfg(unix)]
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};

use sha2::{Digest, Sha256};

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SharedDirectorySnapshot {
    pub configured: bool,
    pub path: Option<String>,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SharedFileSnapshot {
    pub file_name: String,
    pub size: u64,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SharedFileMetadata {
    pub file_name: String,
    pub size: u64,
    pub sha256: String,
}

const MAX_SHARED_FILE_BYTES: u64 = 50 * 1024 * 1024 * 1024;
const MAX_FILE_CHUNK_BYTES: usize = 24 * 1024;
const HASH_BUFFER_BYTES: usize = 1024 * 1024;

#[derive(Debug, Default)]
pub struct SharedDirectoryService {
    root: Option<PathBuf>,
    settings_file: Option<PathBuf>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct SharedDirectoryPreferences {
    version: u8,
    path: String,
}

impl SharedDirectoryService {
    /// Opens the shared-directory store and restores the last valid directory.
    /// Invalid, stale, or unreadable settings are treated as an unconfigured
    /// share; they never prevent the desktop application from starting.
    pub fn open(settings_file: impl Into<PathBuf>) -> Self {
        let settings_file = settings_file.into();
        let mut service = Self {
            root: None,
            settings_file: Some(settings_file.clone()),
        };

        let stored = fs::symlink_metadata(&settings_file)
            .ok()
            .filter(|metadata| metadata.is_file() && !metadata.file_type().is_symlink())
            .and_then(|_| fs::read(&settings_file).ok())
            .and_then(|bytes| serde_json::from_slice::<SharedDirectoryPreferences>(&bytes).ok());

        if let Some(preferences) = stored.filter(|value| value.version == 1) {
            if let Ok(root) = canonical_directory(&preferences.path) {
                service.root = Some(root);
            }
        }

        service
    }

    pub fn set_directory(&mut self, raw_path: String) -> Result<SharedDirectorySnapshot, String> {
        if raw_path.trim().is_empty() {
            return Err("A non-empty shared directory path is required.".to_owned());
        }

        let canonical = canonical_directory(raw_path.trim())?;

        // Persist first so a failed settings write cannot make the UI believe
        // the selected share is durable when only the in-memory state changed.
        if let Some(settings_file) = &self.settings_file {
            persist_directory_setting(settings_file, &canonical)?;
        }

        self.root = Some(canonical);
        Ok(self.snapshot())
    }

    pub fn snapshot(&self) -> SharedDirectorySnapshot {
        SharedDirectorySnapshot {
            configured: self.root.is_some(),
            path: self
                .root
                .as_ref()
                .map(|path| path.to_string_lossy().into_owned()),
        }
    }

    pub fn list_files(&self) -> Result<Vec<SharedFileSnapshot>, String> {
        let root = self
            .root
            .as_ref()
            .ok_or_else(|| "No shared directory has been configured.".to_owned())?;

        let entries = fs::read_dir(root)
            .map_err(|_| "The shared directory is no longer readable.".to_owned())?;
        let mut files = Vec::new();

        for entry in entries {
            let entry = entry.map_err(|_| {
                "The shared directory changed while it was being listed.".to_owned()
            })?;
            let path = entry.path();

            // symlink_metadata does not follow a symbolic link. Only direct,
            // regular child files are visible; directories are never traversed.
            let metadata = match fs::symlink_metadata(&path) {
                Ok(metadata) if metadata.file_type().is_file() => metadata,
                Ok(_) => continue,
                Err(_) => continue,
            };

            let Some(file_name) = path.file_name().and_then(|name| name.to_str()) else {
                continue;
            };
            if !is_safe_file_name(file_name) {
                continue;
            }

            files.push(SharedFileSnapshot {
                file_name: file_name.to_owned(),
                size: metadata.len(),
            });
        }

        files.sort_by(|left, right| {
            left.file_name
                .to_lowercase()
                .cmp(&right.file_name.to_lowercase())
                .then_with(|| left.file_name.cmp(&right.file_name))
        });
        Ok(files)
    }

    pub fn file_size(&self, file_name: &str) -> Result<u64, String> {
        let file = self.open_regular_file(file_name)?;
        let metadata = file
            .metadata()
            .map_err(|_| "The selected shared file cannot be inspected.".to_owned())?;
        validate_shared_file_size(metadata.len())?;
        Ok(metadata.len())
    }

    pub fn file_metadata(&self, file_name: &str) -> Result<SharedFileMetadata, String> {
        let mut file = self.open_regular_file(file_name)?;
        let before = file
            .metadata()
            .map_err(|_| "The selected shared file cannot be inspected.".to_owned())?;
        validate_shared_file_size(before.len())?;

        let mut hash = Sha256::new();
        let mut buffer = vec![0_u8; HASH_BUFFER_BYTES];
        loop {
            let read = file
                .read(&mut buffer)
                .map_err(|_| "The shared file became unreadable while hashing.".to_owned())?;
            if read == 0 {
                break;
            }
            hash.update(&buffer[..read]);
        }

        let after = file
            .metadata()
            .map_err(|_| "The selected shared file cannot be inspected.".to_owned())?;
        ensure_file_unchanged(&before, &after)?;

        Ok(SharedFileMetadata {
            file_name: file_name.to_owned(),
            size: after.len(),
            sha256: format!("{:x}", hash.finalize()),
        })
    }

    pub fn read_file_range(
        &self,
        file_name: &str,
        offset: u64,
        length: usize,
    ) -> Result<Vec<u8>, String> {
        if length == 0 || length > MAX_FILE_CHUNK_BYTES {
            return Err(format!(
                "File range length must be between 1 and {MAX_FILE_CHUNK_BYTES} bytes."
            ));
        }

        let mut file = self.open_regular_file(file_name)?;
        let before = file
            .metadata()
            .map_err(|_| "The selected shared file cannot be inspected.".to_owned())?;
        validate_shared_file_size(before.len())?;

        let end = offset
            .checked_add(length as u64)
            .ok_or_else(|| "File range offset overflowed.".to_owned())?;
        if end > before.len() {
            return Err("The requested file range extends beyond the shared file.".to_owned());
        }

        file.seek(SeekFrom::Start(offset))
            .map_err(|_| "Could not seek to the requested file range.".to_owned())?;
        let mut bytes = vec![0_u8; length];
        file.read_exact(&mut bytes).map_err(|_| {
            "The shared file changed or became unreadable during transfer.".to_owned()
        })?;

        let after = file
            .metadata()
            .map_err(|_| "The selected shared file cannot be inspected.".to_owned())?;
        ensure_file_unchanged(&before, &after)?;
        Ok(bytes)
    }

    fn open_regular_file(&self, file_name: &str) -> Result<File, String> {
        if !is_safe_file_name(file_name) {
            return Err("The requested file name is invalid.".to_owned());
        }
        let root = self
            .root
            .as_ref()
            .ok_or_else(|| "No shared directory has been configured.".to_owned())?;
        let path = root.join(file_name);
        let entry_metadata = fs::symlink_metadata(&path).map_err(|_| {
            "The requested file is not available in the shared directory.".to_owned()
        })?;
        if !entry_metadata.file_type().is_file() {
            return Err("Only regular files directly inside the shared directory can be shared.".to_owned());
        }

        let canonical = path
            .canonicalize()
            .map_err(|_| "The requested shared file cannot be resolved.".to_owned())?;
        if canonical.parent() != Some(root.as_path())
            || canonical.file_name().and_then(|name| name.to_str()) != Some(file_name)
        {
            return Err("The requested file resolves outside the shared directory.".to_owned());
        }

        let mut options = OpenOptions::new();
        options.read(true);
        #[cfg(unix)]
        options.custom_flags(libc::O_NOFOLLOW);

        let file = options
            .open(&canonical)
            .map_err(|_| "The requested shared file cannot be opened safely.".to_owned())?;
        let opened_metadata = file
            .metadata()
            .map_err(|_| "The requested shared file cannot be inspected.".to_owned())?;
        if !opened_metadata.is_file() {
            return Err("The requested shared path is not a regular file.".to_owned());
        }

        #[cfg(unix)]
        if entry_metadata.dev() != opened_metadata.dev()
            || entry_metadata.ino() != opened_metadata.ino()
        {
            return Err("The shared file changed while it was being opened.".to_owned());
        }

        validate_shared_file_size(opened_metadata.len())?;
        Ok(file)
    }

    pub fn canonical_root(&self) -> Option<&Path> {
        self.root.as_deref()
    }
}

fn canonical_directory(raw_path: &str) -> Result<PathBuf, String> {
    if raw_path.trim().is_empty() || raw_path.contains('\0') {
        return Err("A non-empty shared directory path is required.".to_owned());
    }
    let requested = PathBuf::from(raw_path.trim());
    let canonical = requested
        .canonicalize()
        .map_err(|_| "The selected shared directory cannot be accessed.".to_owned())?;

    let metadata = fs::metadata(&canonical)
        .map_err(|_| "The selected shared directory cannot be inspected.".to_owned())?;
    if !metadata.is_dir() {
        return Err("The selected path is not a directory.".to_owned());
    }

    fs::read_dir(&canonical)
        .map_err(|_| "The selected shared directory cannot be read.".to_owned())?;
    Ok(canonical)
}

fn persist_directory_setting(settings_file: &Path, directory: &Path) -> Result<(), String> {
    use std::io::Write;

    let parent = settings_file.parent().ok_or_else(|| {
        "The shared-directory settings file has no parent directory.".to_owned()
    })?;
    fs::create_dir_all(parent)
        .map_err(|error| format!("Could not create the application settings directory: {error}"))?;

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(parent, fs::Permissions::from_mode(0o700))
            .map_err(|error| format!("Could not secure the application settings directory: {error}"))?;
    }

    if let Ok(metadata) = fs::symlink_metadata(settings_file) {
        if metadata.file_type().is_symlink() || !metadata.is_file() {
            return Err("The shared-directory settings path is not a regular file.".to_owned());
        }
    }

    let preferences = SharedDirectoryPreferences {
        version: 1,
        path: directory.to_string_lossy().into_owned(),
    };
    let bytes = serde_json::to_vec(&preferences)
        .map_err(|error| format!("Could not encode shared-directory settings: {error}"))?;
    let mut temporary = tempfile::NamedTempFile::new_in(parent)
        .map_err(|error| format!("Could not create temporary settings file: {error}"))?;

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        temporary
            .as_file()
            .set_permissions(fs::Permissions::from_mode(0o600))
            .map_err(|error| format!("Could not secure temporary settings file: {error}"))?;
    }

    temporary
        .write_all(&bytes)
        .map_err(|error| format!("Could not write shared-directory settings: {error}"))?;
    temporary
        .as_file()
        .sync_all()
        .map_err(|error| format!("Could not flush shared-directory settings: {error}"))?;
    temporary
        .persist(settings_file)
        .map_err(|error| format!("Could not commit shared-directory settings: {}", error.error))?;
    Ok(())
}

fn validate_shared_file_size(size: u64) -> Result<(), String> {
    if size > MAX_SHARED_FILE_BYTES {
        return Err("The shared file exceeds the 50 GiB transfer limit.".to_owned());
    }
    Ok(())
}

fn ensure_file_unchanged(
    before: &std::fs::Metadata,
    after: &std::fs::Metadata,
) -> Result<(), String> {
    let before_modified = before.modified().unwrap_or(SystemTime::UNIX_EPOCH);
    let after_modified = after.modified().unwrap_or(SystemTime::UNIX_EPOCH);
    if before.len() != after.len() || before_modified != after_modified {
        return Err("The shared file changed while it was being read.".to_owned());
    }

    #[cfg(unix)]
    if before.dev() != after.dev() || before.ino() != after.ino() {
        return Err("The shared file identity changed while it was being read.".to_owned());
    }

    Ok(())
}

pub fn is_safe_file_name(file_name: &str) -> bool {
    !file_name.trim().is_empty()
        && file_name.chars().count() <= 255
        && file_name != "."
        && file_name != ".."
        && !file_name.contains("..")
        && !file_name.contains('/')
        && !file_name.contains('\\')
        && !file_name.chars().any(char::is_control)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn lists_only_safe_top_level_regular_files() {
        let temporary = tempfile::tempdir().expect("temporary directory");
        let root = temporary.path().join("shared");
        let nested = root.join("nested");
        fs::create_dir_all(&nested).expect("create shared directories");

        fs::write(root.join("report.txt"), b"hello").expect("write top-level file");
        fs::write(root.join("unsafe..txt"), b"not shared").expect("write unsafe filename");
        fs::write(nested.join("nested.txt"), b"not recursively shared").expect("write nested file");

        let outside = temporary.path().join("outside.txt");
        fs::write(&outside, b"outside").expect("write outside file");
        #[cfg(unix)]
        std::os::unix::fs::symlink(&outside, root.join("linked.txt")).expect("create symlink");

        let mut service = SharedDirectoryService::default();
        let selected = service
            .set_directory(root.to_string_lossy().into_owned())
            .expect("select shared directory");
        let files = service.list_files().expect("list files");

        assert!(selected.configured);
        assert_eq!(
            selected.path,
            Some(root.canonicalize().unwrap().to_string_lossy().into_owned())
        );
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].file_name, "report.txt");
        assert_eq!(files[0].size, 5);
    }

    #[test]
    fn rejects_a_file_path_and_preserves_previous_directory() {
        let temporary = tempfile::tempdir().expect("temporary directory");
        let root = temporary.path().join("shared");
        fs::create_dir(&root).expect("create shared directory");
        let not_a_directory = temporary.path().join("file.txt");
        fs::write(&not_a_directory, b"file").expect("write regular file");

        let mut service = SharedDirectoryService::default();
        service
            .set_directory(root.to_string_lossy().into_owned())
            .expect("select valid directory");

        assert!(
            service
                .set_directory(not_a_directory.to_string_lossy().into_owned())
                .is_err()
        );
        assert_eq!(
            service.snapshot().path,
            Some(root.canonicalize().unwrap().to_string_lossy().into_owned())
        );
    }

    #[test]
    fn requires_a_directory_before_listing() {
        let service = SharedDirectoryService::default();
        assert!(service.list_files().is_err());
        assert!(!service.snapshot().configured);
    }

    #[test]
    fn rejects_path_traversal_and_control_characters() {
        assert!(is_safe_file_name("report-final.pdf"));
        assert!(!is_safe_file_name("../secret.txt"));
        assert!(!is_safe_file_name("folder\\secret.txt"));
        assert!(!is_safe_file_name("report..txt"));
        assert!(!is_safe_file_name("bad\nname.txt"));
        assert!(!is_safe_file_name(""));
    }
    #[test]
    fn persists_and_restores_the_last_valid_shared_directory() {
        let temporary = tempfile::tempdir().expect("temporary directory");
        let shared = temporary.path().join("shared");
        fs::create_dir(&shared).expect("create shared directory");
        let settings = temporary.path().join("settings").join("shared-directory.json");

        let mut service = SharedDirectoryService::open(&settings);
        assert!(!service.snapshot().configured);
        let selected = service
            .set_directory(shared.to_string_lossy().into_owned())
            .expect("persist selected directory");
        assert!(selected.configured);
        assert!(settings.is_file());

        let restored = SharedDirectoryService::open(&settings);
        assert_eq!(
            restored.snapshot().path,
            Some(shared.canonicalize().unwrap().to_string_lossy().into_owned())
        );
    }

    #[test]
    fn ignores_stale_or_invalid_persisted_shared_directory_settings() {
        let temporary = tempfile::tempdir().expect("temporary directory");
        let settings = temporary.path().join("shared-directory.json");
        fs::write(
            &settings,
            br#"{"version":1,"path":"/path/that/does/not/exist"}"#,
        )
        .expect("write stale settings");

        let restored = SharedDirectoryService::open(&settings);
        assert!(!restored.snapshot().configured);
        assert!(restored.list_files().is_err());
    }

    #[test]
    fn computes_file_metadata_and_reads_only_bounded_ranges() {
        let temporary = tempfile::tempdir().expect("temporary directory");
        let root = temporary.path().join("shared");
        fs::create_dir(&root).expect("create shared directory");
        fs::write(root.join("hello.txt"), b"hello world").expect("write shared file");

        let mut service = SharedDirectoryService::default();
        service
            .set_directory(root.to_string_lossy().into_owned())
            .expect("select shared directory");

        let metadata = service
            .file_metadata("hello.txt")
            .expect("read file metadata");
        assert_eq!(metadata.file_name, "hello.txt");
        assert_eq!(metadata.size, 11);
        assert_eq!(
            metadata.sha256,
            "b94d27b9934d3e08a52e52d7da7dabfac484efe37a5380ee9088f7ace2efcde9"
        );

        assert_eq!(service.read_file_range("hello.txt", 6, 5).unwrap(), b"world");
        assert!(service.read_file_range("hello.txt", 10, 2).is_err());
        assert!(service.read_file_range("hello.txt", 0, MAX_FILE_CHUNK_BYTES + 1).is_err());
        assert!(service.read_file_range("../outside.txt", 0, 1).is_err());
    }

    #[test]
    fn does_not_follow_a_symlink_when_reading_a_file_range() {
        let temporary = tempfile::tempdir().expect("temporary directory");
        let root = temporary.path().join("shared");
        fs::create_dir(&root).expect("create shared directory");
        let outside = temporary.path().join("outside.txt");
        fs::write(&outside, b"outside").expect("write outside file");

        #[cfg(unix)]
        std::os::unix::fs::symlink(&outside, root.join("linked.txt")).expect("create symlink");

        let mut service = SharedDirectoryService::default();
        service
            .set_directory(root.to_string_lossy().into_owned())
            .expect("select shared directory");

        #[cfg(unix)]
        assert!(service.read_file_range("linked.txt", 0, 1).is_err());
    }
}
