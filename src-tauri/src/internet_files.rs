use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::SystemTime;
use std::sync::Mutex;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

const FORMAT_VERSION: u8 = 1;
const MAX_FILE_BYTES: u64 = 50 * 1024 * 1024 * 1024;
const MAX_CHUNK_BYTES: usize = 48 * 1024;
const CHECKPOINT_BYTES: u64 = (MAX_CHUNK_BYTES * 4) as u64;
const MAX_MANIFEST_BYTES: u64 = 16 * 1024;

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InternetSharedFileHandle {
    pub handle_id: String,
    pub file_name: String,
    pub size: u64,
    pub sha256: String,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InternetReceiveHandle {
    pub handle_id: String,
    pub file_name: String,
    pub size: u64,
    pub offset: u64,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InternetReceiveWriteResult {
    pub next_offset: u64,
    pub committed_offset: u64,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InternetReceiveCompleteResult {
    pub file_name: String,
    pub size: u64,
    pub sha256: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ResumeManifest {
    version: u8,
    transfer_id: String,
    file_name: String,
    size: u64,
    sha256: String,
    received_bytes: u64,
}

struct OutgoingFile {
    file: File,
    file_name: String,
    size: u64,
    sha256: String,
    modified: Option<SystemTime>,
}

struct ActiveReceive {
    transfer_id: String,
    file_name: String,
    size: u64,
    sha256: String,
    target_path: PathBuf,
    part_path: PathBuf,
    manifest_path: PathBuf,
    file: File,
    next_offset: u64,
    persisted_offset: u64,
    hash: Sha256,
}

#[derive(Default)]
struct ReceiveState {
    by_handle: HashMap<String, ActiveReceive>,
    by_transfer: HashMap<String, String>,
}

pub struct InternetFileStore {
    staging_directory: PathBuf,
    outgoing: Mutex<HashMap<String, OutgoingFile>>,
    receives: Mutex<ReceiveState>,
}

impl InternetFileStore {
    pub fn new(staging_directory: PathBuf) -> Self {
        Self {
            staging_directory,
            outgoing: Mutex::new(HashMap::new()),
            receives: Mutex::new(ReceiveState::default()),
        }
    }

    pub fn open_shared_file(
        &self,
        shared_directory: Option<String>,
        file_name: &str,
    ) -> Result<InternetSharedFileHandle, String> {
        validate_file_name(file_name)?;
        let configured = shared_directory
            .filter(|path| !path.trim().is_empty())
            .ok_or_else(|| "Choose a shared directory before sending files over the Internet.".to_owned())?;
        let directory = fs::canonicalize(&configured).map_err(io_message)?;
        let directory_info = fs::symlink_metadata(&configured).map_err(io_message)?;
        if directory_info.file_type().is_symlink() || !directory_info.is_dir() {
            return Err("The configured shared directory is not a real directory.".to_owned());
        }

        let file_path = directory.join(file_name);
        if file_path.parent() != Some(directory.as_path()) {
            return Err("The requested shared file is outside the configured directory.".to_owned());
        }
        let entry = fs::symlink_metadata(&file_path).map_err(io_message)?;
        if entry.file_type().is_symlink() || !entry.is_file() {
            return Err("Only regular files directly inside the shared directory can be sent.".to_owned());
        }
        let canonical_file = fs::canonicalize(&file_path).map_err(io_message)?;
        if canonical_file.parent() != Some(directory.as_path())
            || canonical_file.file_name().and_then(|name| name.to_str()) != Some(file_name) {
            return Err("The requested shared file resolves outside the configured directory.".to_owned());
        }

        let mut file = open_no_follow(&canonical_file, true, false, false).map_err(io_message)?;
        let before = file.metadata().map_err(io_message)?;
        if !same_file(&entry, &before) || !before.is_file()
            || before.len() > MAX_FILE_BYTES {
            return Err("The selected file is not a stable regular file or exceeds the 50 GiB limit.".to_owned());
        }

        let mut hash = Sha256::new();
        let mut buffer = vec![0_u8; 1024 * 1024];
        let mut offset = 0_u64;
        while offset < before.len() {
            let requested = (before.len() - offset).min(buffer.len() as u64) as usize;
            let count = file.read(&mut buffer[..requested]).map_err(io_message)?;
            if count != requested {
                return Err("The shared file changed or became unreadable while hashing.".to_owned());
            }
            hash.update(&buffer[..count]);
            offset += count as u64;
        }
        let after = file.metadata().map_err(io_message)?;
        if after.len() != before.len() || after.modified().ok() != before.modified().ok() {
            return Err("The shared file changed while its SHA-256 digest was calculated.".to_owned());
        }

        let handle = InternetSharedFileHandle {
            handle_id: Uuid::new_v4().to_string(),
            file_name: file_name.to_owned(),
            size: before.len(),
            sha256: hex::encode(hash.finalize()),
        };
        self.outgoing.lock().map_err(|_| "Outgoing file lock was poisoned.".to_owned())?.insert(handle.handle_id.clone(), OutgoingFile {
            file,
            file_name: handle.file_name.clone(),
            size: handle.size,
            sha256: handle.sha256.clone(),
            modified: after.modified().ok(),
        });
        Ok(handle)
    }

    pub fn read_shared_file_chunk(
        &self,
        handle_id: &str,
        offset: u64,
        length: usize,
    ) -> Result<Vec<u8>, String> {
        validate_uuid(handle_id, "handleId")?;
        if length == 0 || length > MAX_CHUNK_BYTES {
            return Err("The requested file chunk must contain between 1 byte and 48 KiB.".to_owned());
        }
        let mut outgoing = self.outgoing.lock().map_err(|_| "Outgoing file lock was poisoned.".to_owned())?;
        let source = outgoing.get_mut(handle_id)
            .ok_or_else(|| "The shared file handle is no longer available.".to_owned())?;
        if offset.checked_add(length as u64).is_none_or(|end| end > source.size) {
            return Err("The requested file chunk has an invalid offset or length.".to_owned());
        }
        let metadata = source.file.metadata().map_err(io_message)?;
        if metadata.len() != source.size || metadata.modified().ok() != source.modified {
            return Err(format!("The shared file {} changed during transfer.", source.file_name));
        }
        source.file.seek(SeekFrom::Start(offset)).map_err(io_message)?;
        let mut buffer = vec![0_u8; length];
        source.file.read_exact(&mut buffer).map_err(io_message)?;
        Ok(buffer)
    }

    pub fn close_shared_file(&self, handle_id: &str) {
        if validate_uuid(handle_id, "handleId").is_err() { return; }
        if let Ok(mut outgoing) = self.outgoing.lock() { outgoing.remove(handle_id); }
    }

    pub fn close_all_shared_files(&self) {
        if let Ok(mut outgoing) = self.outgoing.lock() { outgoing.clear(); }
    }

    pub fn get_resume_offset(
        &self,
        transfer_id: &str,
        file_name: &str,
        size: u64,
        sha256: &str,
    ) -> Result<u64, String> {
        let identity = validate_identity(transfer_id, file_name, size, sha256)?;
        self.ensure_staging_directory()?;
        let (_, manifest_path) = self.paths(&identity.0);
        let Some(manifest) = self.read_manifest(&manifest_path)? else { return Ok(0); };
        assert_manifest_matches(&manifest, &identity)?;
        let (part_path, _) = self.paths(&identity.0);
        let info = fs::symlink_metadata(&part_path).map_err(io_message)?;
        if info.file_type().is_symlink() || !info.is_file() || info.len() < manifest.received_bytes {
            return Err("The saved partial Internet transfer is missing or invalid.".to_owned());
        }
        Ok(manifest.received_bytes)
    }

    pub fn begin_receive(
        &self,
        transfer_id: &str,
        file_name: &str,
        size: u64,
        sha256: &str,
        target_path: &str,
    ) -> Result<InternetReceiveHandle, String> {
        let identity = validate_identity(transfer_id, file_name, size, sha256)?;
        let requested_target = PathBuf::from(target_path);
        if !requested_target.is_absolute() {
            return Err("A valid absolute destination file path is required.".to_owned());
        }
        let target_name = requested_target.file_name()
            .and_then(|name| name.to_str())
            .filter(|name| !name.is_empty())
            .ok_or_else(|| "A destination filename is required.".to_owned())?;
        validate_file_name(target_name)?;
        let parent = requested_target.parent()
            .ok_or_else(|| "A destination directory is required.".to_owned())?;
        fs::create_dir_all(parent).map_err(io_message)?;
        let parent = fs::canonicalize(parent).map_err(io_message)?;
        let target_path = parent.join(target_name);

        self.ensure_staging_directory()?;
        let mut state = self.receives.lock().map_err(|_| "Internet receive lock was poisoned.".to_owned())?;
        if state.by_transfer.contains_key(&identity.0) {
            return Err("This Internet transfer is already active in this application.".to_owned());
        }
        let (part_path, manifest_path) = self.paths(&identity.0);
        let mut manifest = self.read_manifest(&manifest_path)?;
        let mut file;

        if let Some(saved) = manifest.as_ref() {
            assert_manifest_matches(saved, &identity)?;
            let info = fs::symlink_metadata(&part_path).map_err(io_message)?;
            if info.file_type().is_symlink() || !info.is_file() {
                return Err("The saved partial Internet transfer is not a regular file.".to_owned());
            }
            file = open_no_follow(&part_path, true, true, false).map_err(io_message)?;
            let opened = file.metadata().map_err(io_message)?;
            if !same_file(&info, &opened) || opened.len() < saved.received_bytes {
                return Err("The saved partial Internet transfer changed or is shorter than its checkpoint.".to_owned());
            }
            file.set_len(saved.received_bytes).map_err(io_message)?;
        } else {
            match fs::symlink_metadata(&part_path) {
                Ok(info) if info.file_type().is_symlink() || !info.is_file() => {
                    return Err("An invalid file occupies the Internet-transfer staging path.".to_owned());
                }
                Ok(_) => fs::remove_file(&part_path).map_err(io_message)?,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(io_message(error)),
            }
            file = open_no_follow(&part_path, true, true, true).map_err(io_message)?;
            manifest = Some(ResumeManifest {
                version: FORMAT_VERSION,
                transfer_id: identity.0.clone(),
                file_name: identity.1.clone(),
                size: identity.2,
                sha256: identity.3.clone(),
                received_bytes: 0,
            });
            self.save_manifest(&manifest_path, manifest.as_ref().expect("new manifest"))?;
        }

        let offset = manifest.as_ref().map(|value| value.received_bytes).unwrap_or(0);
        let hash = hash_file_prefix(&mut file, offset)?;
        let handle_id = Uuid::new_v4().to_string();
        let handle = InternetReceiveHandle {
            handle_id: handle_id.clone(),
            file_name: target_name.to_owned(),
            size: identity.2,
            offset,
        };
        state.by_transfer.insert(identity.0.clone(), handle_id.clone());
        state.by_handle.insert(handle_id, ActiveReceive {
            transfer_id: identity.0,
            file_name: identity.1,
            size: identity.2,
            sha256: identity.3,
            target_path,
            part_path,
            manifest_path,
            file,
            next_offset: offset,
            persisted_offset: offset,
            hash,
        });
        Ok(handle)
    }

    pub fn write_received_chunk(
        &self,
        handle_id: &str,
        offset: u64,
        chunk: &[u8],
    ) -> Result<InternetReceiveWriteResult, String> {
        validate_uuid(handle_id, "handleId")?;
        if chunk.is_empty() || chunk.len() > MAX_CHUNK_BYTES {
            return Err("An incoming chunk must contain between 1 byte and 48 KiB.".to_owned());
        }
        let mut state = self.receives.lock().map_err(|_| "Internet receive lock was poisoned.".to_owned())?;
        let receive = state.by_handle.get_mut(handle_id)
            .ok_or_else(|| "The incoming file handle is no longer available.".to_owned())?;
        if offset != receive.next_offset || offset.checked_add(chunk.len() as u64).is_none_or(|end| end > receive.size) {
            return Err("Incoming file chunks must be sequential and within the advertised file size.".to_owned());
        }
        let previous_offset = receive.next_offset;
        if let Err(error) = receive.file.seek(SeekFrom::Start(previous_offset)).and_then(|_| receive.file.write_all(chunk)) {
            let _ = receive.file.set_len(previous_offset);
            return Err(io_message(error));
        }
        receive.hash.update(chunk);
        receive.next_offset += chunk.len() as u64;
        let should_commit = receive.next_offset - receive.persisted_offset >= CHECKPOINT_BYTES
            || receive.next_offset == receive.size;
        if should_commit {
            receive.file.sync_all().map_err(io_message)?;
            self.save_manifest(&receive.manifest_path, &ResumeManifest {
                version: FORMAT_VERSION,
                transfer_id: receive.transfer_id.clone(),
                file_name: receive.file_name.clone(),
                size: receive.size,
                sha256: receive.sha256.clone(),
                received_bytes: receive.next_offset,
            })?;
            receive.persisted_offset = receive.next_offset;
        }
        Ok(InternetReceiveWriteResult {
            next_offset: receive.next_offset,
            committed_offset: receive.persisted_offset,
        })
    }

    pub fn suspend_receive(&self, handle_id: &str) -> Result<(), String> {
        validate_uuid(handle_id, "handleId")?;
        let mut state = self.receives.lock().map_err(|_| "Internet receive lock was poisoned.".to_owned())?;
        let Some(mut receive) = state.by_handle.remove(handle_id) else { return Ok(()); };
        state.by_transfer.remove(&receive.transfer_id);
        drop(state);
        if receive.next_offset > receive.persisted_offset {
            receive.file.sync_all().map_err(io_message)?;
            self.save_manifest(&receive.manifest_path, &ResumeManifest {
                version: FORMAT_VERSION,
                transfer_id: receive.transfer_id.clone(),
                file_name: receive.file_name.clone(),
                size: receive.size,
                sha256: receive.sha256.clone(),
                received_bytes: receive.next_offset,
            })?;
            receive.persisted_offset = receive.next_offset;
        }
        Ok(())
    }

    pub fn abort_receive(&self, handle_id: &str) -> Result<(), String> {
        validate_uuid(handle_id, "handleId")?;
        let mut state = self.receives.lock().map_err(|_| "Internet receive lock was poisoned.".to_owned())?;
        let Some(receive) = state.by_handle.remove(handle_id) else { return Ok(()); };
        state.by_transfer.remove(&receive.transfer_id);
        let transfer_id = receive.transfer_id.clone();
        drop(state);
        drop(receive);
        let (part_path, manifest_path) = self.paths(&transfer_id);
        remove_if_exists(&part_path)?;
        remove_if_exists(&manifest_path)?;
        Ok(())
    }

    pub fn complete_receive(
        &self,
        handle_id: &str,
        expected_hash: &str,
    ) -> Result<InternetReceiveCompleteResult, String> {
        validate_uuid(handle_id, "handleId")?;
        if !valid_sha256(expected_hash) {
            return Err("The expected SHA-256 is invalid.".to_owned());
        }
        let mut state = self.receives.lock().map_err(|_| "Internet receive lock was poisoned.".to_owned())?;
        let receive = state.by_handle.remove(handle_id)
            .ok_or_else(|| "The incoming file handle is no longer available.".to_owned())?;
        state.by_transfer.remove(&receive.transfer_id);
        if expected_hash.to_ascii_lowercase() != receive.sha256 {
            let transfer_id = receive.transfer_id.clone();
            drop(state);
            drop(receive);
            let (part_path, manifest_path) = self.paths(&transfer_id);
            let _ = remove_if_exists(&part_path);
            let _ = remove_if_exists(&manifest_path);
            return Err("The expected SHA-256 does not match the accepted file offer.".to_owned());
        }
        if receive.next_offset != receive.size || receive.persisted_offset != receive.size {
            let transfer_id = receive.transfer_id.clone();
            state.by_handle.insert(handle_id.to_owned(), receive);
            state.by_transfer.insert(transfer_id, handle_id.to_owned());
            return Err("The incoming file is incomplete or its final checkpoint is not durable.".to_owned());
        }
        let actual_hash = hex::encode(receive.hash.clone().finalize());
        if actual_hash != receive.sha256 {
            let transfer_id = receive.transfer_id.clone();
            drop(state);
            drop(receive);
            let (part_path, manifest_path) = self.paths(&transfer_id);
            let _ = remove_if_exists(&part_path);
            let _ = remove_if_exists(&manifest_path);
            return Err("The received file failed SHA-256 verification.".to_owned());
        }
        drop(state);
        let receive = receive;
        receive.file.sync_all().map_err(io_message)?;
        drop(receive.file);

        let parent = receive.target_path.parent().ok_or_else(|| "Destination directory is unavailable.".to_owned())?;
        let target_name = receive.target_path.file_name().and_then(|name| name.to_str())
            .ok_or_else(|| "Destination filename is invalid.".to_owned())?;
        let temporary = parent.join(format!(".{target_name}.{}.{}.part", receive.transfer_id, Uuid::new_v4()));
        let result = (|| -> Result<PathBuf, String> {
            let part_info = fs::symlink_metadata(&receive.part_path).map_err(io_message)?;
            if part_info.file_type().is_symlink() || !part_info.is_file() {
                return Err("The staged Internet transfer is not a regular file.".to_owned());
            }
            let mut source = open_no_follow(&receive.part_path, true, false, false).map_err(io_message)?;
            let opened = source.metadata().map_err(io_message)?;
            if !same_file(&part_info, &opened) {
                return Err("The staged Internet transfer changed while it was opened.".to_owned());
            }
            let mut destination = open_no_follow(&temporary, false, true, true).map_err(io_message)?;
            let mut buffer = vec![0_u8; 1024 * 1024];
            let mut offset = 0_u64;
            while offset < receive.size {
                let requested = (receive.size - offset).min(buffer.len() as u64) as usize;
                let count = source.read(&mut buffer[..requested]).map_err(io_message)?;
                if count == 0 {
                    return Err("The staged Internet transfer ended before its verified size.".to_owned());
                }
                destination.write_all(&buffer[..count]).map_err(io_message)?;
                offset += count as u64;
            }
            destination.sync_all().map_err(io_message)?;
            drop(destination);
            drop(source);
            publish_without_overwrite(&temporary, &receive.target_path)
        })();
        let _ = remove_if_exists(&temporary);
        let published_path = result?;
        let _ = remove_if_exists(&receive.part_path);
        let _ = remove_if_exists(&receive.manifest_path);
        let published_name = published_path.file_name().and_then(|name| name.to_str())
            .unwrap_or(target_name)
            .to_owned();
        Ok(InternetReceiveCompleteResult {
            file_name: published_name,
            size: receive.size,
            sha256: actual_hash,
        })
    }

    pub fn suspend_all(&self) -> Result<(), String> {
        let handles = self.receives.lock().map_err(|_| "Internet receive lock was poisoned.".to_owned())?.by_handle.keys().cloned().collect::<Vec<_>>();
        for handle in handles { self.suspend_receive(&handle)?; }
        Ok(())
    }

    fn ensure_staging_directory(&self) -> Result<(), String> {
        fs::create_dir_all(&self.staging_directory).map_err(io_message)?;
        let metadata = fs::symlink_metadata(&self.staging_directory).map_err(io_message)?;
        if metadata.file_type().is_symlink() || !metadata.is_dir() {
            return Err("Internet receive storage is not a private directory.".to_owned());
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&self.staging_directory, fs::Permissions::from_mode(0o700)).map_err(io_message)?;
        }
        Ok(())
    }

    fn paths(&self, transfer_id: &str) -> (PathBuf, PathBuf) {
        (
            self.staging_directory.join(format!("{transfer_id}.part")),
            self.staging_directory.join(format!("{transfer_id}.json")),
        )
    }

    fn read_manifest(&self, path: &Path) -> Result<Option<ResumeManifest>, String> {
        let info = match fs::symlink_metadata(path) {
            Ok(info) => info,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(io_message(error)),
        };
        if info.file_type().is_symlink() || !info.is_file() || info.len() > MAX_MANIFEST_BYTES {
            return Err("The saved Internet-transfer manifest is not a valid regular file.".to_owned());
        }
        let mut file = open_no_follow(path, true, false, false).map_err(io_message)?;
        let opened = file.metadata().map_err(io_message)?;
        if !same_file(&info, &opened) {
            return Err("The saved Internet-transfer manifest changed while it was opened.".to_owned());
        }
        let mut contents = String::new();
        file.read_to_string(&mut contents).map_err(io_message)?;
        let manifest: ResumeManifest = serde_json::from_str(&contents)
            .map_err(|_| "The saved Internet-transfer manifest is malformed.".to_owned())?;
        validate_identity(&manifest.transfer_id, &manifest.file_name, manifest.size, &manifest.sha256)?;
        if manifest.version != FORMAT_VERSION || manifest.received_bytes > manifest.size {
            return Err("The saved Internet-transfer manifest is malformed.".to_owned());
        }
        Ok(Some(manifest))
    }

    fn save_manifest(&self, path: &Path, manifest: &ResumeManifest) -> Result<(), String> {
        let temporary = path.with_extension(format!("{}.tmp", Uuid::new_v4()));
        let bytes = serde_json::to_vec(manifest).map_err(|error| error.to_string())?;
        let mut file = open_no_follow(&temporary, false, true, true).map_err(io_message)?;
        file.write_all(&bytes).map_err(io_message)?;
        file.sync_all().map_err(io_message)?;
        drop(file);
        #[cfg(windows)]
        {
            if path.exists() {
                let backup = path.with_extension(format!("{}.bak", Uuid::new_v4()));
                fs::rename(path, &backup).map_err(io_message)?;
                if let Err(error) = fs::rename(&temporary, path) {
                    let _ = fs::rename(&backup, path);
                    let _ = remove_if_exists(&temporary);
                    return Err(io_message(error));
                }
                let _ = remove_if_exists(&backup);
                return Ok(());
            }
        }
        if let Err(error) = fs::rename(&temporary, path) {
            let _ = remove_if_exists(&temporary);
            return Err(io_message(error));
        }
        Ok(())
    }
}


fn publish_without_overwrite(source: &Path, desired: &Path) -> Result<PathBuf, String> {
    for suffix in 0..10_000 {
        let candidate = if suffix == 0 {
            desired.to_path_buf()
        } else {
            let original = desired.file_name().and_then(|name| name.to_str())
                .ok_or_else(|| "Destination filename is invalid.".to_owned())?;
            let name = match original.rfind('.') {
                Some(dot) if dot > 0 => format!("{} ({suffix}){}", &original[..dot], &original[dot..]),
                _ => format!("{original} ({suffix})"),
            };
            desired.with_file_name(name)
        };
        match fs::hard_link(source, &candidate) {
            Ok(()) => return Ok(candidate),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(io_message(error)),
        }
    }
    Err("Could not allocate a unique destination filename for the received file.".to_owned())
}

fn validate_identity(transfer_id: &str, file_name: &str, size: u64, sha256: &str) -> Result<(String, String, u64, String), String> {
    validate_uuid(transfer_id, "transferId")?;
    validate_file_name(file_name)?;
    if size > MAX_FILE_BYTES {
        return Err("The incoming file size is invalid or exceeds the 50 GiB transfer limit.".to_owned());
    }
    if !valid_sha256(sha256) {
        return Err("sha256 must be a 64-character hexadecimal digest.".to_owned());
    }
    Ok((transfer_id.to_ascii_lowercase(), file_name.to_owned(), size, sha256.to_ascii_lowercase()))
}

fn validate_uuid(value: &str, label: &str) -> Result<(), String> {
    Uuid::parse_str(value).map(|_| ()).map_err(|_| format!("{label} must be a valid UUID."))
}

fn validate_file_name(value: &str) -> Result<(), String> {
    if value.trim().is_empty() || value.len() > 255 || value == "." || value == ".."
        || value.contains("..") || value.contains('/') || value.contains('\\')
        || value.chars().any(char::is_control) {
        return Err("fileName must be a plain file name, not a path.".to_owned());
    }
    Ok(())
}

fn valid_sha256(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn assert_manifest_matches(manifest: &ResumeManifest, identity: &(String, String, u64, String)) -> Result<(), String> {
    if manifest.transfer_id != identity.0 || manifest.file_name != identity.1
        || manifest.size != identity.2 || manifest.sha256 != identity.3 {
        return Err("A saved partial transfer with this ID has different file metadata; refusing to mix data.".to_owned());
    }
    Ok(())
}

fn hash_file_prefix(file: &mut File, length: u64) -> Result<Sha256, String> {
    let mut hash = Sha256::new();
    file.seek(SeekFrom::Start(0)).map_err(io_message)?;
    let mut buffer = vec![0_u8; 256 * 1024];
    let mut offset = 0_u64;
    while offset < length {
        let requested = (length - offset).min(buffer.len() as u64) as usize;
        let count = file.read(&mut buffer[..requested]).map_err(io_message)?;
        if count == 0 {
            return Err("The saved partial transfer ended before its checkpoint.".to_owned());
        }
        hash.update(&buffer[..count]);
        offset += count as u64;
    }
    Ok(hash)
}

fn open_no_follow(path: &Path, read: bool, write: bool, create_new: bool) -> std::io::Result<File> {
    let mut options = OpenOptions::new();
    options.read(read).write(write).create_new(create_new);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW);
        if create_new { options.mode(0o600); }
    }
    options.open(path)
}

fn same_file(before: &fs::Metadata, after: &fs::Metadata) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        before.dev() == after.dev() && before.ino() == after.ino()
    }
    #[cfg(not(unix))]
    {
        before.len() == after.len() && before.modified().ok() == after.modified().ok()
    }
}

fn remove_if_exists(path: &Path) -> Result<(), String> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(io_message(error)),
    }
}

fn io_message(error: std::io::Error) -> String {
    error.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn internet_receive_can_checkpoint_resume_and_publish_verified_file() {
        let temporary = tempfile::tempdir().unwrap();
        let staging = temporary.path().join("staging");
        let destination = temporary.path().join("received.bin");
        fs::write(&destination, b"existing file").unwrap();
        let payload: Vec<u8> = (0..70 * 1024).map(|index| (index % 239) as u8).collect();
        let digest = hex::encode(Sha256::digest(&payload));
        let transfer_id = Uuid::new_v4().to_string();

        let first_store = InternetFileStore::new(staging.clone());
        let first = first_store.begin_receive(
            &transfer_id, "source.bin", payload.len() as u64, &digest,
            destination.to_str().unwrap(),
        ).unwrap();
        let first_chunk = &payload[..MAX_CHUNK_BYTES];
        let checkpoint = first_store.write_received_chunk(&first.handle_id, 0, first_chunk).unwrap();
        assert_eq!(checkpoint.next_offset, MAX_CHUNK_BYTES as u64);
        assert_eq!(checkpoint.committed_offset, 0);
        first_store.suspend_receive(&first.handle_id).unwrap();
        assert_eq!(first_store.get_resume_offset(
            &transfer_id, "source.bin", payload.len() as u64, &digest,
        ).unwrap(), MAX_CHUNK_BYTES as u64);

        let resumed_store = InternetFileStore::new(staging);
        let resumed = resumed_store.begin_receive(
            &transfer_id, "source.bin", payload.len() as u64, &digest,
            destination.to_str().unwrap(),
        ).unwrap();
        assert_eq!(resumed.offset, MAX_CHUNK_BYTES as u64);
        resumed_store.write_received_chunk(
            &resumed.handle_id,
            resumed.offset,
            &payload[resumed.offset as usize..],
        ).unwrap();
        let completed = resumed_store.complete_receive(&resumed.handle_id, &digest).unwrap();
        assert_eq!(completed.file_name, "received (1).bin");
        assert_eq!(completed.size, payload.len() as u64);
        assert_eq!(fs::read(&destination).unwrap(), b"existing file");
        assert_eq!(fs::read(temporary.path().join("received (1).bin")).unwrap(), payload);
        assert_eq!(resumed_store.get_resume_offset(
            &transfer_id, "source.bin", completed.size, &digest,
        ).unwrap(), 0);
    }

    #[test]
    fn outgoing_shared_file_rejects_symlinks() {
        let temporary = tempfile::tempdir().unwrap();
        let shared = temporary.path().join("shared");
        fs::create_dir(&shared).unwrap();
        let outside = temporary.path().join("outside.txt");
        fs::write(&outside, b"secret").unwrap();
        fs::write(shared.join("safe.txt"), b"safe content").unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(&outside, shared.join("link.txt")).unwrap();

        let store = InternetFileStore::new(temporary.path().join("staging"));
        let handle = store.open_shared_file(Some(shared.to_string_lossy().into_owned()), "safe.txt").unwrap();
        assert_eq!(handle.size, 12);
        assert_eq!(
            store.read_shared_file_chunk(&handle.handle_id, 0, 12).unwrap(),
            b"safe content",
        );
        store.close_shared_file(&handle.handle_id);
        assert!(store.read_shared_file_chunk(&handle.handle_id, 0, 1).is_err());
        #[cfg(unix)]
        assert!(store.open_shared_file(Some(shared.to_string_lossy().into_owned()), "link.txt").is_err());
    }
}
