use std::{
    collections::HashMap,
    fs::{self, File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Instant,
};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tempfile::NamedTempFile;
use uuid::Uuid;

const FORMAT_VERSION: u32 = 1;
const MAX_FILE_BYTES: u64 = 50 * 1024 * 1024 * 1024;
const MAX_CHUNK_BYTES: usize = 16 * 1024;
const CHECKPOINT_BYTES: u64 = 1024 * 1024;
const CHECKPOINT_INTERVAL_SECS: u64 = 1;
const MAX_MANIFEST_BYTES: u64 = 64 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct InternetReceiveIdentity {
    pub transfer_id: String,
    pub file_name: String,
    pub size: u64,
    pub sha256: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReceiveManifest {
    version: u32,
    transfer_id: String,
    file_name: String,
    size: u64,
    sha256: String,
    received_bytes: u64,
    prefix_sha256: String,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct InternetReceiveHandle {
    pub handle_id: String,
    pub file_name: String,
    pub size: u64,
    pub offset: u64,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct InternetReceiveWriteResult {
    pub next_offset: u64,
    pub committed_offset: u64,
}

struct ActiveReceive {
    identity: InternetReceiveIdentity,
    target_path: PathBuf,
    part_path: PathBuf,
    manifest_path: PathBuf,
    file: File,
    next_offset: u64,
    persisted_offset: u64,
    hash: Sha256,
    last_checkpoint: Instant,
}

#[derive(Default)]
struct ReceiveState {
    active: HashMap<String, ActiveReceive>,
    active_transfers: HashMap<String, String>,
}

/// Private, crash-safe staging for native WebRTC receives.
///
/// The staging directory is private to the current user. A checkpoint is only
/// advanced after the partial file has been synced. On reopen, the file is
/// truncated to that durable checkpoint and its SHA-256 prefix is rebuilt.
#[derive(Clone)]
pub struct InternetReceiveStore {
    root: PathBuf,
    state: Arc<Mutex<ReceiveState>>,
}

impl InternetReceiveStore {
    pub fn in_user_home() -> Result<Self, String> {
        let home = dirs::home_dir()
            .ok_or_else(|| "Could not resolve the current user's home directory.".to_owned())?;
        Self::open(home.join(".p2p-file-sharing").join("internet-receives"))
    }

    pub fn open(root: impl Into<PathBuf>) -> Result<Self, String> {
        let root = root.into();
        fs::create_dir_all(&root)
            .map_err(|error| format!("Could not create private Internet receive storage: {error}"))?;
        let metadata = fs::symlink_metadata(&root)
            .map_err(|error| format!("Could not inspect Internet receive storage: {error}"))?;
        if metadata.file_type().is_symlink() || !metadata.is_dir() {
            return Err("Internet receive storage must be a real directory, not a symbolic link.".to_owned());
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&root, fs::Permissions::from_mode(0o700))
                .map_err(|error| format!("Could not secure Internet receive storage permissions: {error}"))?;
        }
        let root = root.canonicalize()
            .map_err(|error| format!("Could not resolve Internet receive storage: {error}"))?;
        Ok(Self { root, state: Arc::new(Mutex::new(ReceiveState::default())) })
    }

    pub fn inspect(&self, identity: &InternetReceiveIdentity) -> Result<u64, String> {
        validate_identity(identity)?;
        let manifest_path = self.manifest_path(&identity.transfer_id);
        let Some(manifest) = read_manifest(&manifest_path)? else {
            return Ok(0);
        };
        validate_manifest(&manifest)?;
        if !manifest_matches(&manifest, identity) {
            return Err("A saved partial transfer with this ID has different file metadata; refusing to mix data.".to_owned());
        }
        let part_path = self.part_path(&identity.transfer_id);
        let file = open_existing_regular_file(&part_path, false)?;
        let actual_size = file.metadata()
            .map_err(|error| format!("Could not inspect the saved partial file: {error}"))?
            .len();
        if actual_size < manifest.received_bytes {
            return Err("The saved partial file is shorter than its durable checkpoint.".to_owned());
        }
        let actual_hash = hash_prefix_hex(&file, manifest.received_bytes)?;
        if !actual_hash.eq_ignore_ascii_case(&manifest.prefix_sha256) {
            return Err("The saved Internet receive checkpoint failed its SHA-256 verification.".to_owned());
        }
        Ok(manifest.received_bytes)
    }

    pub fn begin(
        &self,
        identity: InternetReceiveIdentity,
        target_path: impl AsRef<Path>,
    ) -> Result<InternetReceiveHandle, String> {
        validate_identity(&identity)?;
        let target_path = canonical_target_path(target_path.as_ref())?;
        let mut state = self.state.lock()
            .map_err(|_| "Internet receive state lock is poisoned.".to_owned())?;
        if state.active_transfers.contains_key(&identity.transfer_id) {
            return Err("This Internet transfer is already active in this application.".to_owned());
        }
        if path_exists(&target_path)? {
            return Err("The destination file already exists; it will not be overwritten.".to_owned());
        }

        let part_path = self.part_path(&identity.transfer_id);
        let manifest_path = self.manifest_path(&identity.transfer_id);
        let mut manifest = read_manifest(&manifest_path)?;
        let mut file;
        if let Some(saved) = manifest.as_ref() {
            validate_manifest(saved)?;
            if !manifest_matches(saved, &identity) {
                return Err("A saved partial transfer with this ID has different file metadata; refusing to mix data.".to_owned());
            }
            file = open_existing_regular_file(&part_path, true)?;
            if file.metadata().map_err(|error| error.to_string())?.len() < saved.received_bytes {
                return Err("The saved partial file is shorter than its durable checkpoint.".to_owned());
            }
            let saved_prefix = hash_prefix_hex(&file, saved.received_bytes)?;
            if !saved_prefix.eq_ignore_ascii_case(&saved.prefix_sha256) {
                return Err("The saved Internet receive checkpoint failed its SHA-256 verification.".to_owned());
            }
            file.set_len(saved.received_bytes)
                .map_err(|error| format!("Could not discard uncommitted receive data: {error}"))?;
        } else {
            if path_exists(&part_path)? {
                return Err("An orphaned partial file exists without valid metadata; it was left untouched.".to_owned());
            }
            file = create_private_file(&part_path)?;
            manifest = Some(ReceiveManifest {
                version: FORMAT_VERSION,
                transfer_id: identity.transfer_id.clone(),
                file_name: identity.file_name.clone(),
                size: identity.size,
                sha256: identity.sha256.clone(),
                received_bytes: 0,
                prefix_sha256: hex_sha256(&[]),
            });
            if let Err(error) = save_manifest(
                &manifest_path,
                manifest.as_ref().expect("new manifest"),
            ) {
                drop(file);
                let manifest_cleanup = remove_regular_file_if_present(&manifest_path);
                let part_cleanup = remove_regular_file_if_present(&part_path);
                let cleanup_detail = manifest_cleanup.err()
                    .or_else(|| part_cleanup.err());
                return Err(match cleanup_detail {
                    Some(cleanup_error) => format!(
                        "{error}. Could not clean up the incomplete receive staging files: {cleanup_error}"
                    ),
                    None => error,
                });
            }
        }

        let offset = manifest.as_ref().map(|item| item.received_bytes).unwrap_or(0);
        let hash = hash_prefix(&file, offset)?;
        file.seek(SeekFrom::Start(offset))
            .map_err(|error| format!("Could not seek to the receive checkpoint: {error}"))?;
        let handle_id = Uuid::new_v4().to_string();
        let handle = InternetReceiveHandle {
            handle_id: handle_id.clone(),
            file_name: target_path.file_name().and_then(|name| name.to_str())
                .ok_or_else(|| "The selected destination filename is invalid.".to_owned())?
                .to_owned(),
            size: identity.size,
            offset,
        };
        state.active_transfers.insert(identity.transfer_id.clone(), handle_id.clone());
        state.active.insert(handle_id.clone(), ActiveReceive {
            identity,
            target_path,
            part_path,
            manifest_path,
            file,
            next_offset: offset,
            persisted_offset: offset,
            hash,
            last_checkpoint: Instant::now(),
        });
        Ok(handle)
    }

    pub fn write(
        &self,
        handle_id: &str,
        offset: u64,
        chunk: &[u8],
    ) -> Result<InternetReceiveWriteResult, String> {
        if chunk.is_empty() || chunk.len() > MAX_CHUNK_BYTES {
            return Err("The received chunk is empty or exceeds the protocol limit.".to_owned());
        }
        let mut state = self.state.lock()
            .map_err(|_| "Internet receive state lock is poisoned.".to_owned())?;
        let receive = state.active.get_mut(handle_id)
            .ok_or_else(|| "The incoming file handle is no longer available.".to_owned())?;
        if offset != receive.next_offset
            || offset.checked_add(chunk.len() as u64).is_none_or(|end| end > receive.identity.size)
        {
            return Err("The received file chunk is out of order or outside the expected file size.".to_owned());
        }
        receive.file.write_all(chunk)
            .map_err(|error| format!("Could not write received file bytes: {error}"))?;
        receive.hash.update(chunk);
        receive.next_offset += chunk.len() as u64;
        let should_checkpoint = receive.next_offset.saturating_sub(receive.persisted_offset) >= CHECKPOINT_BYTES
            || receive.next_offset == receive.identity.size
            || receive.last_checkpoint.elapsed().as_secs() >= CHECKPOINT_INTERVAL_SECS;
        if should_checkpoint {
            receive.file.sync_all()
                .map_err(|error| format!("Could not flush received file bytes: {error}"))?;
            save_manifest(&receive.manifest_path, &ReceiveManifest {
                version: FORMAT_VERSION,
                transfer_id: receive.identity.transfer_id.clone(),
                file_name: receive.identity.file_name.clone(),
                size: receive.identity.size,
                sha256: receive.identity.sha256.clone(),
                received_bytes: receive.next_offset,
                prefix_sha256: hex_sha256_from_digest(receive.hash.clone()),
            })?;
            receive.persisted_offset = receive.next_offset;
            receive.last_checkpoint = Instant::now();
        }
        Ok(InternetReceiveWriteResult {
            next_offset: receive.next_offset,
            committed_offset: receive.persisted_offset,
        })
    }

    pub fn suspend(&self, handle_id: &str) -> Result<(), String> {
        let mut state = self.state.lock()
            .map_err(|_| "Internet receive state lock is poisoned.".to_owned())?;
        let Some(mut receive) = state.active.remove(handle_id) else { return Ok(()); };
        state.active_transfers.remove(&receive.identity.transfer_id);
        if receive.next_offset > receive.persisted_offset {
            receive.file.sync_all()
                .map_err(|error| format!("Could not flush the partial Internet receive: {error}"))?;
            save_manifest(&receive.manifest_path, &ReceiveManifest {
                version: FORMAT_VERSION,
                transfer_id: receive.identity.transfer_id.clone(),
                file_name: receive.identity.file_name.clone(),
                size: receive.identity.size,
                sha256: receive.identity.sha256.clone(),
                received_bytes: receive.next_offset,
                prefix_sha256: hex_sha256_from_digest(receive.hash.clone()),
            })?;
            receive.persisted_offset = receive.next_offset;
        }
        receive.file.sync_all()
            .map_err(|error| format!("Could not close the partial Internet receive safely: {error}"))?;
        Ok(())
    }

    pub fn abort(&self, handle_id: &str) -> Result<(), String> {
        let mut state = self.state.lock()
            .map_err(|_| "Internet receive state lock is poisoned.".to_owned())?;
        let Some(receive) = state.active.remove(handle_id) else { return Ok(()); };
        state.active_transfers.remove(&receive.identity.transfer_id);
        drop(receive.file);
        remove_regular_file_if_present(&receive.part_path)?;
        remove_regular_file_if_present(&receive.manifest_path)?;
        Ok(())
    }

    pub fn complete(
        &self,
        handle_id: &str,
        expected_sha256: &str,
    ) -> Result<(String, u64, String), String> {
        let mut state = self.state.lock()
            .map_err(|_| "Internet receive state lock is poisoned.".to_owned())?;
        let receive = state.active.get_mut(handle_id)
            .ok_or_else(|| "The incoming file handle is no longer available.".to_owned())?;
        if !expected_sha256.eq_ignore_ascii_case(&receive.identity.sha256) {
            return Err("The expected SHA-256 does not match the accepted file offer.".to_owned());
        }
        if receive.next_offset != receive.identity.size || receive.persisted_offset != receive.identity.size {
            return Err("The incoming file is incomplete or its final checkpoint is not durable.".to_owned());
        }
        receive.file.sync_all()
            .map_err(|error| format!("Could not flush the completed Internet transfer: {error}"))?;
        let actual_hash = format!("{:x}", receive.hash.clone().finalize());
        if actual_hash != receive.identity.sha256 {
            return Err("The received file failed SHA-256 verification.".to_owned());
        }
        if path_exists(&receive.target_path)? {
            return Err("The destination file appeared during the transfer; it was not overwritten.".to_owned());
        }

        let target_parent = receive.target_path.parent()
            .ok_or_else(|| "The destination file has no parent directory.".to_owned())?;
        let mut temporary = NamedTempFile::new_in(target_parent)
            .map_err(|error| format!("Could not stage the verified file beside its destination: {error}"))?;
        let mut source = receive.file.try_clone()
            .map_err(|error| format!("Could not reopen the received file for publication: {error}"))?;
        source.seek(SeekFrom::Start(0))
            .map_err(|error| format!("Could not rewind the received file: {error}"))?;
        std::io::copy(&mut source, temporary.as_file_mut())
            .map_err(|error| format!("Could not copy the verified file to its destination: {error}"))?;
        temporary.as_file().sync_all()
            .map_err(|error| format!("Could not flush the destination staging file: {error}"))?;
        temporary.persist_noclobber(&receive.target_path)
            .map_err(|error| {
                if error.error.kind() == std::io::ErrorKind::AlreadyExists {
                    "The destination file appeared during publication; it was not overwritten.".to_owned()
                } else {
                    format!("Could not publish the verified Internet file: {}", error.error)
                }
            })?;

        let file_name = receive.target_path.file_name().and_then(|name| name.to_str())
            .unwrap_or(&receive.identity.file_name).to_owned();
        let size = receive.identity.size;
        let sha256 = actual_hash;
        let transfer_id = receive.identity.transfer_id.clone();
        let part_path = receive.part_path.clone();
        let manifest_path = receive.manifest_path.clone();
        state.active.remove(handle_id);
        state.active_transfers.remove(&transfer_id);
        // The destination is already atomically published. A failure to
        // remove private staging artifacts must not turn a successful receive
        // into a FAILED result after the user-visible file exists.
        if let Err(error) = remove_regular_file_if_present(&part_path) {
            eprintln!("Could not remove completed Internet receive staging file: {error}");
        }
        if let Err(error) = remove_regular_file_if_present(&manifest_path) {
            eprintln!("Could not remove completed Internet receive manifest: {error}");
        }
        Ok((file_name, size, sha256))
    }

    fn part_path(&self, transfer_id: &str) -> PathBuf {
        self.root.join(format!("{transfer_id}.part"))
    }

    fn manifest_path(&self, transfer_id: &str) -> PathBuf {
        self.root.join(format!("{transfer_id}.json"))
    }
}

fn validate_identity(identity: &InternetReceiveIdentity) -> Result<(), String> {
    Uuid::parse_str(&identity.transfer_id)
        .map_err(|_| "transferId must be a valid UUID.".to_owned())?;
    if identity.transfer_id.len() != 36 || identity.file_name.trim().is_empty()
        || identity.file_name.len() > 255
        || !crate::core::shared_directory::is_safe_file_name(&identity.file_name)
        || identity.file_name == "." || identity.file_name == ".."
        || identity.file_name.contains("..")
    {
        return Err("fileName must be a safe plain file name, not a path.".to_owned());
    }
    if identity.size > MAX_FILE_BYTES || identity.sha256.len() != 64
        || !identity.sha256.bytes().all(|byte| byte.is_ascii_hexdigit())
    {
        return Err("The Internet file size or SHA-256 digest is invalid.".to_owned());
    }
    Ok(())
}

fn validate_manifest(manifest: &ReceiveManifest) -> Result<(), String> {
    validate_identity(&InternetReceiveIdentity {
        transfer_id: manifest.transfer_id.clone(),
        file_name: manifest.file_name.clone(),
        size: manifest.size,
        sha256: manifest.sha256.clone(),
    })?;
    if manifest.version != FORMAT_VERSION
        || manifest.received_bytes > manifest.size
        || manifest.prefix_sha256.len() != 64
        || !manifest.prefix_sha256.bytes().all(|byte| byte.is_ascii_hexdigit())
    {
        return Err("The saved Internet receive manifest is malformed.".to_owned());
    }
    Ok(())
}

fn manifest_matches(manifest: &ReceiveManifest, identity: &InternetReceiveIdentity) -> bool {
    manifest.version == FORMAT_VERSION
        && manifest.transfer_id == identity.transfer_id
        && manifest.file_name == identity.file_name
        && manifest.size == identity.size
        && manifest.sha256.eq_ignore_ascii_case(&identity.sha256)
}

fn canonical_target_path(path: &Path) -> Result<PathBuf, String> {
    if !path.is_absolute() {
        return Err("The selected destination path must be absolute.".to_owned());
    }
    let file_name = path.file_name().and_then(|name| name.to_str())
        .ok_or_else(|| "The selected destination filename is invalid.".to_owned())?;
    if !crate::core::shared_directory::is_safe_file_name(file_name) {
        return Err("The selected destination filename is not safe.".to_owned());
    }
    let parent = path.parent().ok_or_else(|| "The selected destination has no parent directory.".to_owned())?
        .canonicalize().map_err(|_| "The selected destination directory cannot be accessed.".to_owned())?;
    if !fs::metadata(&parent).map(|metadata| metadata.is_dir()).unwrap_or(false) {
        return Err("The selected destination must be an existing directory.".to_owned());
    }
    Ok(parent.join(file_name))
}

fn path_exists(path: &Path) -> Result<bool, String> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(format!("Could not inspect a receive path: {error}")),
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
    options.open(path)
        .map_err(|error| format!("Could not create a private partial Internet receive: {error}"))
}

fn open_existing_regular_file(path: &Path, write: bool) -> Result<File, String> {
    let before = fs::symlink_metadata(path)
        .map_err(|_| "The saved partial Internet file is missing.".to_owned())?;
    if before.file_type().is_symlink() || !before.is_file() {
        return Err("The saved partial Internet file is not a regular file.".to_owned());
    }
    let mut options = OpenOptions::new();
    options.read(true).write(write);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW);
    }
    let file = options.open(path)
        .map_err(|_| "The saved partial Internet file cannot be opened safely.".to_owned())?;
    let after = file.metadata().map_err(|_| "Could not inspect the saved partial Internet file.".to_owned())?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if before.dev() != after.dev() || before.ino() != after.ino() {
            return Err("The saved partial Internet file changed while it was opened.".to_owned());
        }
    }
    if !after.is_file() {
        return Err("The saved partial Internet file is not a regular file.".to_owned());
    }
    Ok(file)
}

fn read_manifest(path: &Path) -> Result<Option<ReceiveManifest>, String> {
    if !path_exists(path)? { return Ok(None); }
    let metadata = fs::symlink_metadata(path)
        .map_err(|_| "Could not inspect the Internet receive manifest.".to_owned())?;
    if metadata.file_type().is_symlink() || !metadata.is_file() || metadata.len() > MAX_MANIFEST_BYTES {
        return Err("The Internet receive manifest is not a valid regular file.".to_owned());
    }
    let mut file = open_existing_regular_file(path, false)?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)
        .map_err(|_| "Could not read the Internet receive manifest.".to_owned())?;
    let manifest = serde_json::from_slice::<ReceiveManifest>(&bytes)
        .map_err(|_| "The Internet receive manifest is malformed.".to_owned())?;
    validate_manifest(&manifest)?;
    Ok(Some(manifest))
}

fn save_manifest(path: &Path, manifest: &ReceiveManifest) -> Result<(), String> {
    let parent = path.parent().ok_or_else(|| "The Internet receive manifest has no parent directory.".to_owned())?;
    let mut temporary = NamedTempFile::new_in(parent)
        .map_err(|error| format!("Could not create a temporary receive manifest: {error}"))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        temporary.as_file().set_permissions(fs::Permissions::from_mode(0o600))
            .map_err(|error| format!("Could not secure receive manifest permissions: {error}"))?;
    }
    serde_json::to_writer(temporary.as_file_mut(), manifest)
        .map_err(|error| format!("Could not encode receive manifest: {error}"))?;
    temporary.as_file().sync_all()
        .map_err(|error| format!("Could not flush receive manifest: {error}"))?;
    temporary.persist(path)
        .map_err(|error| format!("Could not commit receive manifest: {}", error.error))?;
    Ok(())
}

fn hex_sha256(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn hex_sha256_from_digest(digest: Sha256) -> String {
    format!("{:x}", digest.finalize())
}

fn hash_prefix_hex(file: &File, length: u64) -> Result<String, String> {
    Ok(hex_sha256_from_digest(hash_prefix(file, length)?))
}

fn hash_prefix(file: &File, length: u64) -> Result<Sha256, String> {
    let mut reader = file.try_clone()
        .map_err(|error| format!("Could not duplicate the partial file handle: {error}"))?;
    reader.seek(SeekFrom::Start(0))
        .map_err(|error| format!("Could not rewind the partial Internet file: {error}"))?;
    let mut remaining = length;
    let mut buffer = vec![0_u8; 256 * 1024];
    let mut digest = Sha256::new();
    while remaining > 0 {
        let wanted = remaining.min(buffer.len() as u64) as usize;
        let read = reader.read(&mut buffer[..wanted])
            .map_err(|error| format!("Could not verify the partial Internet file: {error}"))?;
        if read == 0 {
            return Err("The saved partial Internet file ended before its checkpoint.".to_owned());
        }
        digest.update(&buffer[..read]);
        remaining -= read as u64;
    }
    Ok(digest)
}

fn remove_regular_file_if_present(path: &Path) -> Result<(), String> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => {
            if metadata.file_type().is_symlink() || !metadata.is_file() {
                return Err("Refusing to remove a non-regular Internet receive path.".to_owned());
            }
            fs::remove_file(path)
                .map_err(|error| format!("Could not remove a completed partial Internet receive: {error}"))
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(format!("Could not inspect an Internet receive path: {error}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn identity(bytes: &[u8], name: &str) -> InternetReceiveIdentity {
        InternetReceiveIdentity {
            transfer_id: Uuid::new_v4().to_string(),
            file_name: name.to_owned(),
            size: bytes.len() as u64,
            sha256: format!("{:x}", Sha256::digest(bytes)),
        }
    }

    #[test]
    fn checkpoints_restore_prefix_and_finalize_without_overwrite() {
        let root = tempfile::tempdir().unwrap();
        let destination = tempfile::tempdir().unwrap();
        let bytes = vec![b'x'; (CHECKPOINT_BYTES as usize) + 123];
        let identity = identity(&bytes, "native-transfer.bin");
        let target = destination.path().join("renamed.bin");
        let store = InternetReceiveStore::open(root.path()).unwrap();
        let handle = store.begin(identity.clone(), &target).unwrap();
        let first = store.write(&handle.handle_id, 0, &bytes[..MAX_CHUNK_BYTES]).unwrap();
        assert_eq!(first.committed_offset, 0);
        store.suspend(&handle.handle_id).unwrap();

        let resumed = store.begin(identity.clone(), &target).unwrap();
        assert_eq!(resumed.offset, MAX_CHUNK_BYTES as u64);
        assert_eq!(store.inspect(&identity).unwrap(), MAX_CHUNK_BYTES as u64);
        let mut offset = resumed.offset as usize;
        while offset < bytes.len() {
            let end = (offset + MAX_CHUNK_BYTES).min(bytes.len());
            store.write(&resumed.handle_id, offset as u64, &bytes[offset..end]).unwrap();
            offset = end;
        }
        let (name, size, digest) = store.complete(&resumed.handle_id, &identity.sha256).unwrap();
        assert_eq!(name, "renamed.bin");
        assert_eq!(size, bytes.len() as u64);
        assert_eq!(digest, identity.sha256);
        assert_eq!(fs::read(target).unwrap(), bytes);
        assert_eq!(store.inspect(&identity).unwrap(), 0);
    }

    #[test]
    fn rejects_mismatched_identity_and_never_overwrites_destination() {
        let root = tempfile::tempdir().unwrap();
        let destination = tempfile::tempdir().unwrap();
        let bytes = b"private bytes";
        let identity = identity(bytes, "report.bin");
        let target = destination.path().join("report.bin");
        fs::write(&target, b"existing").unwrap();
        let store = InternetReceiveStore::open(root.path()).unwrap();
        assert!(store.begin(identity.clone(), &target).is_err());
        assert_eq!(fs::read(&target).unwrap(), b"existing");

        let absent = destination.path().join("new-report.bin");
        let handle = store.begin(identity.clone(), &absent).unwrap();
        store.write(&handle.handle_id, 0, bytes).unwrap();
        store.suspend(&handle.handle_id).unwrap();
        let changed = InternetReceiveIdentity { file_name: "other.bin".to_owned(), ..identity };
        assert!(store.begin(changed, &absent).is_err());
    }

    #[test]
    fn rejects_symlinked_staging_files() {
        #[cfg(unix)]
        {
            use std::os::unix::fs::symlink;
            let root = tempfile::tempdir().unwrap();
            let outside = tempfile::tempdir().unwrap();
            let id = Uuid::new_v4().to_string();
            fs::write(outside.path().join("victim"), b"leave alone").unwrap();
            symlink(outside.path().join("victim"), root.path().join(format!("{id}.part"))).unwrap();
            let store = InternetReceiveStore::open(root.path()).unwrap();
            let identity = InternetReceiveIdentity {
                transfer_id: id,
                file_name: "victim.bin".to_owned(),
                size: 10,
                sha256: format!("{:x}", Sha256::digest(b"1234567890")),
            };
            assert!(store.begin(identity, outside.path().join("out.bin")).is_err());
            assert_eq!(fs::read(outside.path().join("victim")).unwrap(), b"leave alone");
        }
    }
}
