use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom};
use std::path::{Component, Path, PathBuf};
use std::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};

use sha2::{Digest, Sha256};

use crate::model::{SharedDirectorySnapshot, SharedFileSnapshot};

use super::{SharedFileSource, SharingError};

/// Manages the user-approved shared directory for the lifetime of the core.
///
/// Only readable regular files directly inside the configured directory are
/// published. Child directories and symbolic links are never followed.
#[derive(Default)]
pub struct SharedDirectoryService {
    shared_directory: RwLock<Option<PathBuf>>,
}

impl SharedDirectoryService {
    pub fn new() -> Self {
        Self::default()
    }

    /// Validates and selects a directory. A failed selection never replaces the
    /// previously valid directory.
    pub fn set_directory(&self, raw_path: &str) -> Result<SharedDirectorySnapshot, SharingError> {
        if is_java_blank(raw_path) {
            return Err(SharingError::new(
                "INVALID_DIRECTORY",
                "A non-empty shared directory path is required.",
            ));
        }

        // Java String.trim() removes characters <= U+0020; preserve that detail
        // rather than using Rust's broader Unicode trim() behavior.
        let trimmed = raw_path.trim_matches(|character: char| character <= '\u{20}');
        let requested = PathBuf::from(trimmed);
        let absolute = if requested.is_absolute() {
            requested
        } else {
            let current = std::env::current_dir().map_err(|error| {
                SharingError::with_cause(
                    "INVALID_DIRECTORY",
                    "The shared directory path is invalid.",
                    error,
                )
            })?;
            current.join(requested)
        };
        let normalized = normalize_lexically(&absolute);

        let requested_metadata = fs::metadata(&normalized).map_err(|error| {
            if error.kind() == io::ErrorKind::PermissionDenied {
                SharingError::with_cause(
                    "PERMISSION_DENIED",
                    "The selected directory cannot be accessed.",
                    error,
                )
            } else {
                SharingError::with_cause(
                    "INVALID_DIRECTORY",
                    "The selected directory path is invalid or unavailable.",
                    error,
                )
            }
        })?;
        if !requested_metadata.is_dir() {
            return Err(SharingError::new(
                "INVALID_DIRECTORY",
                "The selected path is not an existing directory.",
            ));
        }

        let canonical = fs::canonicalize(&normalized).map_err(|error| {
            if error.kind() == io::ErrorKind::PermissionDenied {
                SharingError::with_cause(
                    "PERMISSION_DENIED",
                    "The selected directory cannot be accessed.",
                    error,
                )
            } else {
                SharingError::with_cause(
                    "INVALID_DIRECTORY",
                    format!(
                        "Could not access the selected directory: {}",
                        error
                    ),
                    error,
                )
            }
        })?;

        // Opening the iterator validates directory access before changing state.
        // Listing is intentionally deferred until list_files().
        drop(fs::read_dir(&canonical).map_err(|error| {
            if error.kind() == io::ErrorKind::PermissionDenied {
                SharingError::with_cause(
                    "PERMISSION_DENIED",
                    "The selected directory cannot be read.",
                    error,
                )
            } else {
                SharingError::with_cause(
                    "INVALID_DIRECTORY",
                    format!(
                        "Could not access the selected directory: {}",
                        error
                    ),
                    error,
                )
            }
        })?);

        *write_unpoisoned(&self.shared_directory) = Some(canonical);
        Ok(self.snapshot())
    }

    pub fn snapshot(&self) -> SharedDirectorySnapshot {
        let current = read_unpoisoned(&self.shared_directory);
        SharedDirectorySnapshot {
            configured: current.is_some(),
            path: current.as_ref().map(|path| path.to_string_lossy().into_owned()),
        }
    }

    /// Lists safe, readable regular files at the top level of the selected directory.
    pub fn list_files(&self) -> Result<Vec<SharedFileSnapshot>, SharingError> {
        let root = read_unpoisoned(&self.shared_directory)
            .clone()
            .ok_or_else(|| {
                SharingError::new(
                    "NOT_SHARING",
                    "No shared directory has been configured.",
                )
            })?;

        let entries = fs::read_dir(&root).map_err(|error| {
            if error.kind() == io::ErrorKind::PermissionDenied {
                SharingError::with_cause(
                    "PERMISSION_DENIED",
                    "The shared directory is no longer readable.",
                    error,
                )
            } else {
                SharingError::with_cause(
                    "SHARED_DIRECTORY_UNAVAILABLE",
                    "Could not list the shared directory.",
                    error,
                )
            }
        })?;

        let mut files = Vec::new();
        for result in entries {
            let entry = result.map_err(|error| {
                SharingError::with_cause(
                    "SHARED_DIRECTORY_UNAVAILABLE",
                    "The shared directory changed or became unavailable while being listed.",
                    error,
                )
            })?;

            // DirEntry::file_type() does not follow symbolic links.
            match entry.file_type() {
                Ok(file_type) if file_type.is_file() => {}
                _ => continue,
            }
            let Some(file_name) = entry.file_name().to_str().map(str::to_owned) else {
                // Non-UTF-8 names cannot be represented by the JSON protocol.
                continue;
            };
            if !Self::is_safe_file_name(&file_name) {
                continue;
            }

            // Open the entry without following the final path component. Besides
            // checking readability, metadata from this handle avoids trusting a
            // stale directory-entry size if the path was replaced during listing.
            let file = match open_read_nofollow(&entry.path()) {
                Ok(file) => file,
                Err(_) => continue,
            };
            let metadata = match file.metadata() {
                Ok(metadata) if is_regular_file_metadata(&metadata) => metadata,
                _ => continue,
            };
            let Ok(size) = i64::try_from(metadata.len()) else {
                continue;
            };
            files.push(SharedFileSnapshot { file_name, size });
        }

        files.sort_by(|left, right| {
            left.file_name
                .to_lowercase()
                .cmp(&right.file_name.to_lowercase())
                .then_with(|| left.file_name.cmp(&right.file_name))
        });
        Ok(files)
    }

    /// Opens a validated shared file and calculates SHA-256 for metadata/full transfers.
    pub fn open_file(&self, file_name: &str) -> Result<SharedFileSource, SharingError> {
        self.open_file_internal(file_name, None, true)
    }

    /// Opens a validated source for one range request without hashing the entire file.
    ///
    /// The receiver verifies the complete reassembled file against the hash obtained
    /// from request_file_info, so a changed source cannot be accepted.
    pub fn open_file_range(
        &self,
        file_name: &str,
        expected_size: i64,
    ) -> Result<SharedFileSource, SharingError> {
        if expected_size < 0 {
            return Err(SharingError::new(
                "INVALID_REQUEST",
                "A non-negative source size is required.",
            ));
        }
        self.open_file_internal(file_name, Some(expected_size), false)
    }

    /// D-02 filename validation shared by local publication and remote metadata validation.
    /// Network peers may send names, never filesystem paths.
    pub fn is_safe_file_name(file_name: &str) -> bool {
        if is_java_blank(file_name)
            || file_name == "."
            || file_name == ".."
            || file_name.contains("..")
            || file_name.contains('/')
            || file_name.contains('\\')
        {
            return false;
        }

        !file_name.chars().any(is_iso_control)
    }

    fn open_file_internal(
        &self,
        file_name: &str,
        expected_size: Option<i64>,
        calculate_hash: bool,
    ) -> Result<SharedFileSource, SharingError> {
        let root = read_unpoisoned(&self.shared_directory)
            .clone()
            .ok_or_else(|| {
                SharingError::new(
                    "NOT_SHARING",
                    "No shared directory has been configured.",
                )
            })?;

        if !Self::is_safe_file_name(file_name) || file_name.encode_utf16().count() > 255 {
            return Err(file_unavailable());
        }

        let candidate = root.join(file_name);
        if candidate.parent() != Some(root.as_path()) {
            return Err(file_unavailable());
        }

        let path_metadata = fs::symlink_metadata(&candidate).map_err(|_| file_unavailable())?;
        if path_metadata.file_type().is_symlink() || !path_metadata.is_file() {
            return Err(file_unavailable());
        }

        let canonical = fs::canonicalize(&candidate).map_err(|_| file_unavailable())?;
        if canonical.parent() != Some(root.as_path()) {
            return Err(file_unavailable());
        }

        // O_NOFOLLOW / FILE_FLAG_OPEN_REPARSE_POINT closes the race between
        // canonical-path validation and opening the actual file handle.
        let mut file = open_read_nofollow(&candidate).map_err(|_| file_unavailable())?;
        let metadata = file.metadata().map_err(|_| file_unavailable())?;
        if !is_regular_file_metadata(&metadata) {
            return Err(file_unavailable());
        }

        let actual_size = i64::try_from(metadata.len()).map_err(|_| file_unavailable())?;
        if let Some(expected_size) = expected_size {
            if actual_size != expected_size {
                return Err(SharingError::new(
                    "FILE_CHANGED",
                    "The source file size changed after metadata discovery.",
                ));
            }
        }

        let sha256 = if calculate_hash {
            let mut digest = Sha256::new();
            let mut buffer = [0_u8; 64 * 1024];
            let mut hashed_bytes = 0_u64;

            loop {
                let read = file.read(&mut buffer).map_err(|_| file_unavailable())?;
                if read == 0 {
                    break;
                }
                hashed_bytes += read as u64;
                digest.update(&buffer[..read]);
            }

            if hashed_bytes != metadata.len()
                || file.metadata().map_err(|_| file_unavailable())?.len() != metadata.len()
            {
                return Err(SharingError::new(
                    "FILE_CHANGED",
                    "The requested file changed while preparing the transfer.",
                ));
            }

            file.seek(SeekFrom::Start(0)).map_err(|_| file_unavailable())?;
            let digest = digest.finalize();
            let mut encoded = String::with_capacity(64);
            for byte in digest {
                use std::fmt::Write as _;
                let _ = write!(&mut encoded, "{byte:02x}");
            }
            encoded
        } else {
            String::new()
        };

        Ok(SharedFileSource::new(
            file_name.to_owned(),
            actual_size,
            sha256,
            file,
        ))
    }
}

fn read_unpoisoned<T>(lock: &RwLock<T>) -> RwLockReadGuard<'_, T> {
    lock.read().unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn write_unpoisoned<T>(lock: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
    lock.write().unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn normalize_lexically(path: &Path) -> PathBuf {
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Prefix(prefix) => normalized.push(prefix.as_os_str()),
            Component::RootDir => normalized.push(component.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                if normalized.file_name().is_some() {
                    normalized.pop();
                }
            }
            Component::Normal(part) => normalized.push(part),
        }
    }
    normalized
}

/// Mirrors Java Character.isWhitespace(), excluding non-breaking spaces.
fn is_java_whitespace(character: char) -> bool {
    let code = character as u32;
    matches!(
        code,
        0x0009..=0x000D
            | 0x001C..=0x0020
            | 0x1680
            | 0x2000..=0x2006
            | 0x2008..=0x200A
            | 0x2028
            | 0x2029
            | 0x205F
            | 0x3000
    )
}

fn is_java_blank(value: &str) -> bool {
    value.chars().all(is_java_whitespace)
}

/// Mirrors Character.isISOControl(), covering C0 and C1 control characters.
fn is_iso_control(character: char) -> bool {
    let code = character as u32;
    code <= 0x1f || (0x7f..=0x9f).contains(&code)
}

fn file_unavailable() -> SharingError {
    SharingError::new("FILE_UNAVAILABLE", "The requested file is unavailable.")
}

#[cfg(unix)]
fn open_read_nofollow(path: &Path) -> io::Result<File> {
    use std::os::unix::fs::OpenOptionsExt;

    let mut options = OpenOptions::new();
    options
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    options.open(path)
}

#[cfg(windows)]
fn open_read_nofollow(path: &Path) -> io::Result<File> {
    use std::os::windows::fs::OpenOptionsExt;

    const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
    let mut options = OpenOptions::new();
    options
        .read(true)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT);
    options.open(path)
}

#[cfg(not(any(unix, windows)))]
fn open_read_nofollow(path: &Path) -> io::Result<File> {
    OpenOptions::new().read(true).open(path)
}

#[cfg(unix)]
fn is_regular_file_metadata(metadata: &fs::Metadata) -> bool {
    metadata.file_type().is_file()
}

#[cfg(windows)]
fn is_regular_file_metadata(metadata: &fs::Metadata) -> bool {
    use std::os::windows::fs::MetadataExt;

    const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0000_0400;
    metadata.is_file() && metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT == 0
}

#[cfg(not(any(unix, windows)))]
fn is_regular_file_metadata(metadata: &fs::Metadata) -> bool {
    metadata.is_file()
}
