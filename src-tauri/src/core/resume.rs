use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tempfile::NamedTempFile;
use uuid::Uuid;

const FORMAT_VERSION: u32 = 1;
const MAX_FILE_BYTES: u64 = 50 * 1024 * 1024 * 1024;
const MAX_CHUNKS: u64 = 1_000_000;
const MAX_MANIFEST_BYTES: u64 = 4 * 1024 * 1024;

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ResumableDownloadSnapshot {
    pub task_id: String,
    pub file_name: String,
    pub target_file_name: String,
    pub total_bytes: u64,
    pub received_bytes: u64,
    pub total_chunks: u64,
    pub completed_chunks: u64,
    pub destination_dir: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ResumeManifest {
    version: u32,
    task_id: String,
    file_name: String,
    target_file_name: String,
    total_bytes: u64,
    sha256: String,
    chunk_bytes: u64,
    chunk_hashes: Vec<Option<String>>,
}

pub struct ResumableDownloadStore {
    file: File,
    part_path: PathBuf,
    manifest_path: PathBuf,
    target_path: PathBuf,
    manifest: ResumeManifest,
}

impl ResumableDownloadStore {
    pub fn create(
        raw_directory: &str,
        task_id: &str,
        file_name: &str,
        target_file_name: &str,
        total_bytes: u64,
        sha256: &str,
        chunk_bytes: u64,
    ) -> Result<Self, String> {
        let directory = canonical_directory(raw_directory)?;
        validate_identity(task_id, file_name, target_file_name, total_bytes, sha256, chunk_bytes)?;

        let target_path = directory.join(target_file_name);
        if path_exists(&target_path)? {
            return Err("The destination file already exists; it will not be overwritten.".to_owned());
        }

        let part_path = part_path(&directory, target_file_name);
        let manifest_path = manifest_path(&directory, target_file_name);
        if path_exists(&part_path)? || path_exists(&manifest_path)? {
            return Err(
                "A partial download already exists for this filename. Scan for partials and continue it instead."
                    .to_owned(),
            );
        }

        let chunks = chunk_count(total_bytes, chunk_bytes)?;
        let file = create_private_file(&part_path)?;
        if let Err(error) = file.set_len(total_bytes) {
            drop(file);
            let detail = match fs::remove_file(&part_path) {
                Ok(()) => format!("Could not reserve the partial download file: {error}"),
                Err(cleanup) => format!(
                    "Could not reserve the partial download file: {error}. The incomplete staging file could not be removed: {cleanup}"
                ),
            };
            return Err(detail);
        }
        if let Err(error) = file.sync_all() {
            drop(file);
            let detail = match fs::remove_file(&part_path) {
                Ok(()) => format!("Could not flush the partial download file: {error}"),
                Err(cleanup) => format!(
                    "Could not flush the partial download file: {error}. The incomplete staging file could not be removed: {cleanup}"
                ),
            };
            return Err(detail);
        }

        let manifest = ResumeManifest {
            version: FORMAT_VERSION,
            task_id: task_id.to_owned(),
            file_name: file_name.to_owned(),
            target_file_name: target_file_name.to_owned(),
            total_bytes,
            sha256: sha256.to_ascii_lowercase(),
            chunk_bytes,
            chunk_hashes: vec![None; chunks as usize],
        };
        if let Err(error) = save_manifest(&manifest_path, &manifest) {
            drop(file);
            let cleanup = fs::remove_file(&part_path);
            return Err(match cleanup {
                Ok(()) => error,
                Err(cleanup) => format!(
                    "{error}. The incomplete staging file could not be removed: {cleanup}"
                ),
            });
        }

        Ok(Self {
            file,
            part_path,
            manifest_path,
            target_path,
            manifest,
        })
    }

    pub fn open_by_task_id(raw_directory: &str, task_id: &str) -> Result<Self, String> {
        Uuid::parse_str(task_id).map_err(|_| "A valid transfer task ID is required.".to_owned())?;
        let directory = canonical_directory(raw_directory)?;
        let entries = fs::read_dir(&directory)
            .map_err(|error| format!("Could not scan the download directory: {error}"))?;

        for entry in entries {
            let entry = entry.map_err(|error| format!("Could not inspect a partial download: {error}"))?;
            let path = entry.path();
            let name = entry.file_name();
            if !name.to_string_lossy().ends_with(".part.resume.json") {
                continue;
            }
            match Self::open_manifest_path(&directory, &path) {
                Ok(store) if store.manifest.task_id == task_id => return Ok(store),
                Ok(_) => {}
                Err(_) => continue,
            }
        }

        Err("No valid interrupted download with this task ID exists in the selected folder.".to_owned())
    }

    pub fn list(raw_directory: &str) -> Result<Vec<ResumableDownloadSnapshot>, String> {
        let directory = canonical_directory(raw_directory)?;
        let entries = fs::read_dir(&directory)
            .map_err(|error| format!("Could not scan the download directory: {error}"))?;
        let mut snapshots = Vec::new();

        for entry in entries {
            let entry = match entry {
                Ok(entry) => entry,
                Err(_) => continue,
            };
            let path = entry.path();
            if !entry.file_name().to_string_lossy().ends_with(".part.resume.json") {
                continue;
            }

            if let Ok(store) = Self::open_manifest_path(&directory, &path) {
                if !path_exists(&store.target_path)? {
                    snapshots.push(store.snapshot());
                }
            }
        }

        snapshots.sort_by(|left, right| left.task_id.cmp(&right.task_id));
        Ok(snapshots)
    }

    fn open_manifest_path(directory: &Path, manifest_path: &Path) -> Result<Self, String> {
        let mut manifest_file = open_existing_regular_file(manifest_path, false)?;
        let manifest_size = manifest_file
            .metadata()
            .map_err(|error| format!("Could not inspect the resume manifest: {error}"))?
            .len();
        if manifest_size > MAX_MANIFEST_BYTES {
            return Err("The resume manifest exceeds the allowed size.".to_owned());
        }

        let mut contents = String::new();
        manifest_file
            .read_to_string(&mut contents)
            .map_err(|error| format!("Could not read the resume manifest: {error}"))?;
        let manifest: ResumeManifest = serde_json::from_str(&contents)
            .map_err(|_| "The resume manifest is malformed.".to_owned())?;

        validate_identity(
            &manifest.task_id,
            &manifest.file_name,
            &manifest.target_file_name,
            manifest.total_bytes,
            &manifest.sha256,
            manifest.chunk_bytes,
        )?;
        let expected_manifest_name = format!("{}.part.resume.json", manifest.target_file_name);
        if manifest_path.file_name().and_then(|name| name.to_str()) != Some(expected_manifest_name.as_str())
            || manifest.version != FORMAT_VERSION
            || manifest.chunk_hashes.len() as u64 != chunk_count(manifest.total_bytes, manifest.chunk_bytes)?
        {
            return Err("The resume manifest does not match this application version.".to_owned());
        }

        let part_path = part_path(directory, &manifest.target_file_name);
        let target_path = directory.join(&manifest.target_file_name);
        let file = open_existing_regular_file(&part_path, true)?;
        let actual_size = file
            .metadata()
            .map_err(|error| format!("Could not inspect the partial download: {error}"))?
            .len();
        if actual_size > manifest.total_bytes {
            return Err("The partial download is larger than the expected source file.".to_owned());
        }

        let mut store = Self {
            file,
            part_path,
            manifest_path: manifest_path.to_path_buf(),
            target_path,
            manifest,
        };
        store.revalidate_completed_ranges(actual_size)?;
        store
            .file
            .set_len(store.manifest.total_bytes)
            .map_err(|error| format!("Could not restore the partial download length: {error}"))?;
        Ok(store)
    }

    fn revalidate_completed_ranges(&mut self, actual_size: u64) -> Result<(), String> {
        let mut changed = false;
        for index in 0..self.manifest.chunk_hashes.len() {
            let Some(expected_hash) = self.manifest.chunk_hashes[index].clone() else {
                continue;
            };
            let offset = index as u64 * self.manifest.chunk_bytes;
            let length = self.range_length(index as u64);
            if offset.saturating_add(length) > actual_size {
                self.manifest.chunk_hashes[index] = None;
                changed = true;
                continue;
            }

            let actual_hash = hash_range(&self.file, offset, length)?;
            if !actual_hash.eq_ignore_ascii_case(&expected_hash) {
                self.manifest.chunk_hashes[index] = None;
                changed = true;
            }
        }
        if changed {
            save_manifest(&self.manifest_path, &self.manifest)?;
        }
        Ok(())
    }

    pub fn file_name(&self) -> &str {
        &self.manifest.file_name
    }

    pub fn target_file_name(&self) -> &str {
        &self.manifest.target_file_name
    }

    pub fn total_bytes(&self) -> u64 {
        self.manifest.total_bytes
    }

    pub fn sha256(&self) -> &str {
        &self.manifest.sha256
    }

    pub fn total_chunks(&self) -> u64 {
        self.manifest.chunk_hashes.len() as u64
    }

    pub fn completed_chunks(&self) -> u64 {
        self.manifest
            .chunk_hashes
            .iter()
            .filter(|hash| hash.is_some())
            .count() as u64
    }

    pub fn completed_bytes(&self) -> u64 {
        self.manifest
            .chunk_hashes
            .iter()
            .enumerate()
            .filter(|(_, hash)| hash.is_some())
            .map(|(index, _)| self.range_length(index as u64))
            .sum()
    }

    pub fn pending_indices(&self) -> Vec<u64> {
        self.manifest
            .chunk_hashes
            .iter()
            .enumerate()
            .filter_map(|(index, hash)| hash.is_none().then_some(index as u64))
            .collect()
    }

    pub fn write_at(&mut self, offset: u64, bytes: &[u8]) -> Result<(), String> {
        let end = offset
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| "The partial download offset overflowed.".to_owned())?;
        if bytes.is_empty() || end > self.manifest.total_bytes {
            return Err("The partial download write is outside the expected file range.".to_owned());
        }
        self.file
            .seek(SeekFrom::Start(offset))
            .map_err(|error| format!("Could not seek in the partial download: {error}"))?;
        self.file
            .write_all(bytes)
            .map_err(|error| format!("Could not write partial download data: {error}"))
    }

    pub fn mark_range_complete(&mut self, index: u64) -> Result<(), String> {
        if index as usize >= self.manifest.chunk_hashes.len() {
            return Err("The completed range index is invalid.".to_owned());
        }
        self.file
            .sync_data()
            .map_err(|error| format!("Could not flush a completed range: {error}"))?;
        let offset = index * self.manifest.chunk_bytes;
        let length = self.range_length(index);
        let digest = hash_range(&self.file, offset, length)?;
        self.manifest.chunk_hashes[index as usize] = Some(digest);
        save_manifest(&self.manifest_path, &self.manifest)
    }

    pub fn publish(self) -> Result<PathBuf, String> {
        if self.completed_chunks() != self.total_chunks()
            || !self.verify_manifest_coverage()
        {
            return Err("The saved ranges do not cover the complete file.".to_owned());
        }

        let expected_hash = self.manifest.sha256.clone();
        let mut verification_file = self
            .file
            .try_clone()
            .map_err(|error| format!("Could not duplicate the partial file for verification: {error}"))?;
        let actual_hash = hash_file(&mut verification_file)?;
        if !actual_hash.eq_ignore_ascii_case(&expected_hash) {
            return Err("The assembled file SHA-256 does not match the source metadata.".to_owned());
        }

        let Self {
            file,
            part_path,
            manifest_path,
            target_path,
            manifest: _,
        } = self;
        file.sync_all()
            .map_err(|error| format!("Could not flush the completed download: {error}"))?;
        drop(file);

        fs::hard_link(&part_path, &target_path).map_err(|error| {
            if error.kind() == std::io::ErrorKind::AlreadyExists {
                "The destination file appeared during download; it was not overwritten.".to_owned()
            } else {
                format!("Could not publish the completed download safely: {error}")
            }
        })?;
        fs::remove_file(&part_path)
            .map_err(|error| format!("Could not remove the completed partial file: {error}"))?;
        fs::remove_file(&manifest_path)
            .map_err(|error| format!("Could not remove the completed resume manifest: {error}"))?;
        Ok(target_path)
    }

    pub fn snapshot(&self) -> ResumableDownloadSnapshot {
        ResumableDownloadSnapshot {
            task_id: self.manifest.task_id.clone(),
            file_name: self.manifest.file_name.clone(),
            target_file_name: self.manifest.target_file_name.clone(),
            total_bytes: self.manifest.total_bytes,
            received_bytes: self.completed_bytes(),
            total_chunks: self.total_chunks(),
            completed_chunks: self.completed_chunks(),
            destination_dir: self
                .part_path
                .parent()
                .unwrap_or_else(|| Path::new(""))
                .to_string_lossy()
                .into_owned(),
        }
    }

    fn verify_manifest_coverage(&self) -> bool {
        self.manifest.chunk_hashes.iter().all(Option::is_some)
    }

    fn range_length(&self, index: u64) -> u64 {
        let offset = index * self.manifest.chunk_bytes;
        self.manifest.total_bytes.saturating_sub(offset).min(self.manifest.chunk_bytes)
    }
}

fn validate_identity(
    task_id: &str,
    file_name: &str,
    target_file_name: &str,
    total_bytes: u64,
    sha256: &str,
    chunk_bytes: u64,
) -> Result<(), String> {
    Uuid::parse_str(task_id).map_err(|_| "A valid transfer task ID is required.".to_owned())?;
    if !crate::core::shared_directory::is_safe_file_name(file_name)
        || !crate::core::shared_directory::is_safe_file_name(target_file_name)
    {
        return Err("A safe file name is required for a resumable download.".to_owned());
    }
    if total_bytes > MAX_FILE_BYTES || chunk_bytes == 0 || chunk_bytes > 16 * 1024 * 1024 {
        return Err("The resumable download size or range size is invalid.".to_owned());
    }
    if sha256.len() != 64 || !sha256.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err("A valid SHA-256 digest is required for a resumable download.".to_owned());
    }
    chunk_count(total_bytes, chunk_bytes)?;
    Ok(())
}

fn chunk_count(total_bytes: u64, chunk_bytes: u64) -> Result<u64, String> {
    let count = total_bytes / chunk_bytes + u64::from(total_bytes % chunk_bytes != 0);
    if count > MAX_CHUNKS {
        return Err("The file requires too many resumable ranges.".to_owned());
    }
    Ok(count)
}

fn canonical_directory(raw_directory: &str) -> Result<PathBuf, String> {
    let directory = Path::new(raw_directory.trim())
        .canonicalize()
        .map_err(|_| "The download directory cannot be accessed.".to_owned())?;
    if !fs::metadata(&directory)
        .map(|metadata| metadata.is_dir())
        .unwrap_or(false)
    {
        return Err("The download destination must be an existing directory.".to_owned());
    }
    Ok(directory)
}

fn part_path(directory: &Path, target_file_name: &str) -> PathBuf {
    directory.join(format!("{target_file_name}.part"))
}

fn manifest_path(directory: &Path, target_file_name: &str) -> PathBuf {
    directory.join(format!("{target_file_name}.part.resume.json"))
}

fn path_exists(path: &Path) -> Result<bool, String> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(format!("Could not inspect a download path: {error}")),
    }
}

fn create_private_file(path: &Path) -> Result<File, String> {
    let mut options = OpenOptions::new();
    options.read(true).write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
    }
    options
        .open(path)
        .map_err(|error| format!("Could not create a private partial download: {error}"))
}

fn open_existing_regular_file(path: &Path, write: bool) -> Result<File, String> {
    let before = fs::symlink_metadata(path)
        .map_err(|_| "A saved partial download file is missing.".to_owned())?;
    if before.file_type().is_symlink() || !before.is_file() {
        return Err("A saved partial download path is not a regular file.".to_owned());
    }

    let mut options = OpenOptions::new();
    options.read(true).write(write);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW);
    }
    let file = options
        .open(path)
        .map_err(|_| "A saved partial download file cannot be opened safely.".to_owned())?;
    let after = file
        .metadata()
        .map_err(|_| "A saved partial download file cannot be inspected.".to_owned())?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if before.dev() != after.dev() || before.ino() != after.ino() {
            return Err("A saved partial download file changed while it was opened.".to_owned());
        }
    }
    if !after.is_file() {
        return Err("A saved partial download path is not a regular file.".to_owned());
    }
    Ok(file)
}

fn save_manifest(path: &Path, manifest: &ResumeManifest) -> Result<(), String> {
    let parent = path
        .parent()
        .ok_or_else(|| "The resume manifest has no parent directory.".to_owned())?;
    let mut temporary = NamedTempFile::new_in(parent)
        .map_err(|error| format!("Could not create a temporary resume manifest: {error}"))?;
    let encoded = serde_json::to_vec(manifest)
        .map_err(|error| format!("Could not encode resume metadata: {error}"))?;
    temporary
        .as_file_mut()
        .write_all(&encoded)
        .map_err(|error| format!("Could not write resume metadata: {error}"))?;
    temporary
        .as_file()
        .sync_all()
        .map_err(|error| format!("Could not flush resume metadata: {error}"))?;
    temporary
        .persist(path)
        .map_err(|error| format!("Could not commit resume metadata: {}", error.error))?;
    Ok(())
}

fn hash_range(file: &File, offset: u64, length: u64) -> Result<String, String> {
    let mut reader = file
        .try_clone()
        .map_err(|error| format!("Could not duplicate the partial file handle: {error}"))?;
    reader
        .seek(SeekFrom::Start(offset))
        .map_err(|error| format!("Could not seek to a saved range: {error}"))?;
    let mut remaining = length;
    let mut buffer = vec![0_u8; 256 * 1024];
    let mut digest = Sha256::new();
    while remaining > 0 {
        let requested = remaining.min(buffer.len() as u64) as usize;
        let read = reader
            .read(&mut buffer[..requested])
            .map_err(|error| format!("Could not verify a saved range: {error}"))?;
        if read == 0 {
            return Err("A saved range ended before its expected length.".to_owned());
        }
        digest.update(&buffer[..read]);
        remaining -= read as u64;
    }
    Ok(format!("{:x}", digest.finalize()))
}

fn hash_file(file: &mut File) -> Result<String, String> {
    file.seek(SeekFrom::Start(0))
        .map_err(|error| format!("Could not seek to verify the completed download: {error}"))?;
    let mut digest = Sha256::new();
    let mut buffer = vec![0_u8; 256 * 1024];
    loop {
        let read = file
            .read(&mut buffer)
            .map_err(|error| format!("Could not read the completed download for verification: {error}"))?;
        if read == 0 {
            break;
        }
        digest.update(&buffer[..read]);
    }
    Ok(format!("{:x}", digest.finalize()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn digest(bytes: &[u8]) -> String {
        format!("{:x}", Sha256::digest(bytes))
    }

    #[test]
    fn persists_and_restores_verified_ranges() {
        let directory = tempfile::tempdir().expect("temporary download directory");
        let bytes = b"abcdefghij";
        let task_id = Uuid::new_v4().to_string();
        let mut store = ResumableDownloadStore::create(
            directory.path().to_str().unwrap(),
            &task_id,
            "report.bin",
            "report.bin",
            bytes.len() as u64,
            &digest(bytes),
            4,
        )
        .expect("create resumable download");

        store.write_at(0, b"abcd").expect("write first range");
        store.mark_range_complete(0).expect("checkpoint first range");
        drop(store);

        let restored = ResumableDownloadStore::open_by_task_id(
            directory.path().to_str().unwrap(),
            &task_id,
        )
        .expect("restore resumable download");
        assert_eq!(restored.completed_chunks(), 1);
        assert_eq!(restored.completed_bytes(), 4);
        assert_eq!(restored.pending_indices(), vec![1, 2]);
    }

    #[test]
    fn invalidates_a_saved_range_when_its_bytes_change() {
        let directory = tempfile::tempdir().expect("temporary download directory");
        let bytes = b"abcdefgh";
        let task_id = Uuid::new_v4().to_string();
        let mut store = ResumableDownloadStore::create(
            directory.path().to_str().unwrap(),
            &task_id,
            "image.png",
            "image.png",
            bytes.len() as u64,
            &digest(bytes),
            4,
        )
        .expect("create resumable download");
        store.write_at(0, b"abcd").expect("write first range");
        store.mark_range_complete(0).expect("checkpoint first range");
        let part_path = store.part_path.clone();
        drop(store);

        let mut part = OpenOptions::new()
            .write(true)
            .open(part_path)
            .expect("open partial file");
        part.seek(SeekFrom::Start(0)).expect("seek");
        part.write_all(b"xxxx").expect("modify saved bytes");
        drop(part);

        let restored = ResumableDownloadStore::open_by_task_id(
            directory.path().to_str().unwrap(),
            &task_id,
        )
        .expect("open manifest after data modification");
        assert_eq!(restored.completed_chunks(), 0);
        assert_eq!(restored.pending_indices(), vec![0, 1]);
    }

    #[test]
    fn never_overwrites_a_destination_file() {
        let directory = tempfile::tempdir().expect("temporary download directory");
        let destination = directory.path().join("report.bin");
        fs::write(&destination, b"existing").expect("write destination");
        let task_id = Uuid::new_v4().to_string();
        assert!(ResumableDownloadStore::create(
            directory.path().to_str().unwrap(),
            &task_id,
            "report.bin",
            "report.bin",
            0,
            &digest(b""),
            4,
        )
        .is_err());
        assert_eq!(fs::read(destination).unwrap(), b"existing");
    }
}
