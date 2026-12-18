use std::{
    fs,
    path::{Path, PathBuf},
};

use serde::Serialize;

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

#[derive(Debug, Default)]
pub struct SharedDirectoryService {
    root: Option<PathBuf>,
}

impl SharedDirectoryService {
    pub fn set_directory(&mut self, raw_path: String) -> Result<SharedDirectorySnapshot, String> {
        if raw_path.trim().is_empty() {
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

        // Validate read access before replacing the previous valid selection.
        fs::read_dir(&canonical)
            .map_err(|_| "The selected shared directory cannot be read.".to_owned())?;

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

    pub fn canonical_root(&self) -> Option<&Path> {
        self.root.as_deref()
    }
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
}
