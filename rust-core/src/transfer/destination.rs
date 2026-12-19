use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};

use super::TransferError;

/// Owns a destination name and its adjacent partial file until finalization.
pub struct DestinationReservation {
    target_path: PathBuf,
    part_path: PathBuf,
    reservation_path: PathBuf,
    expected_bytes: u64,
    expected_sha256: String,
    file: Option<File>,
    finalized: bool,
}

impl DestinationReservation {
    /// Reserve a new destination without overwriting an existing file.
    pub fn create(
        directory: &Path,
        target_file_name: &str,
        expected_bytes: u64,
        expected_sha256: &str,
    ) -> Result<Self, TransferError> {
        Self::open(directory, target_file_name, expected_bytes, expected_sha256, false)
    }

    /// Reopen an existing partial file for a previously validated resume manifest.
    pub fn resume(
        directory: &Path,
        target_file_name: &str,
        expected_bytes: u64,
        expected_sha256: &str,
    ) -> Result<Self, TransferError> {
        Self::open(directory, target_file_name, expected_bytes, expected_sha256, true)
    }

    fn open(
        directory: &Path,
        target_file_name: &str,
        expected_bytes: u64,
        expected_sha256: &str,
        resume: bool,
    ) -> Result<Self, TransferError> {
        if !safe_name(target_file_name) || !valid_sha256(expected_sha256) {
            return Err(TransferError::new("INVALID_ARGUMENT", "A safe target filename and SHA-256 are required."));
        }
        let metadata = fs::symlink_metadata(directory)
            .map_err(|error| io_error("The destination directory is unavailable.", error))?;
        if metadata.file_type().is_symlink() || !metadata.is_dir() {
            return Err(TransferError::new("INVALID_DESTINATION", "The destination must be a real directory."));
        }
        let directory = fs::canonicalize(directory)
            .map_err(|error| io_error("Could not resolve the destination directory.", error))?;
        let part_path = directory.join(format!("{target_file_name}.part"));
        let (target_path, reservation_path) = if resume {
            reserve_resume_target(&directory, target_file_name)?
        } else {
            let target = directory.join(target_file_name);
            let reservation = directory.join(format!(".{target_file_name}.reserve"));
            let reservation_file = OpenOptions::new().write(true).create_new(true).open(&reservation)
                .map_err(|error| {
                    if error.kind() == io::ErrorKind::AlreadyExists {
                        TransferError::new("DESTINATION_CONFLICT", "The destination is already reserved by another transfer.")
                    } else {
                        io_error("Could not reserve the destination filename.", error)
                    }
                })?;
            drop(reservation_file);
            (target, reservation)
        };

        let result = (|| {
            match fs::symlink_metadata(&target_path) {
                Ok(_) if !resume => return Err(TransferError::new("DESTINATION_CONFLICT", "The destination file already exists.")),
                // A resumed task may outlive the original destination becoming
                // occupied. Keep the existing file and let finalize() publish
                // to the next conflict-free name.
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(io_error("Could not inspect the destination file.", error)),
            }
            let part_metadata = fs::symlink_metadata(&part_path);
            let file = match (resume, part_metadata) {
                (false, Err(error)) if error.kind() == io::ErrorKind::NotFound => {
                    OpenOptions::new().read(true).write(true).create_new(true).open(&part_path)
                        .map_err(|error| io_error("Could not create the partial download file.", error))?
                }
                (true, Ok(metadata)) if metadata.is_file() && !metadata.file_type().is_symlink()
                    && metadata.len() <= expected_bytes => {
                    OpenOptions::new().read(true).write(true).open(&part_path)
                        .map_err(|error| io_error("Could not reopen the partial download file.", error))?
                }
                (false, Ok(_)) => return Err(TransferError::new("DESTINATION_CONFLICT", "A partial download already exists; resume it instead of overwriting it.")),
                (true, Ok(_)) => return Err(TransferError::new("RESUME_METADATA_INVALID", "The partial download is not a valid regular file.")),
                (_, Err(error)) => return Err(io_error("Could not access the partial download file.", error)),
            };
            Ok(file)
        })();

        match result {
            Ok(file) => Ok(Self {
                target_path, part_path, reservation_path, expected_bytes,
                expected_sha256: expected_sha256.to_ascii_lowercase(), file: Some(file), finalized: false,
            }),
            Err(error) => {
                let _ = fs::remove_file(&reservation_path);
                Err(error)
            }
        }
    }

    pub fn part_path(&self) -> &Path { &self.part_path }
    pub fn target_path(&self) -> &Path { &self.target_path }

    fn reserve_alternate_target(&mut self, original_name: &str, start_suffix: usize) -> Result<(), TransferError> {
        let directory = self.target_path.parent()
            .ok_or_else(|| TransferError::new("INVALID_DESTINATION", "The destination directory is unavailable."))?;
        for suffix in start_suffix..10_000 {
            let candidate = candidate_name(original_name, suffix);
            let target = directory.join(&candidate);
            let candidate_part = directory.join(format!("{candidate}.part"));
            let candidate_manifest = directory.join(format!("{candidate}.part.resume"));
            if path_exists(&target)? || path_exists(&candidate_part)? || path_exists(&candidate_manifest)? {
                continue;
            }
            let reservation = directory.join(format!(".{candidate}.reserve"));
            match OpenOptions::new().write(true).create_new(true).open(&reservation) {
                Ok(file) => drop(file),
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(io_error("Could not reserve an alternate destination filename.", error)),
            }
            // Recheck after acquiring the lock to close the check/create race.
            let occupied = match path_exists(&target)
                .and_then(|target_exists| {
                    if target_exists { return Ok(true); }
                    path_exists(&candidate_part)
                })
                .and_then(|part_exists| {
                    if part_exists { return Ok(true); }
                    path_exists(&candidate_manifest)
                }) {
                Ok(occupied) => occupied,
                Err(error) => {
                    let _ = fs::remove_file(&reservation);
                    return Err(error);
                }
            };
            if occupied {
                let _ = fs::remove_file(&reservation);
                continue;
            }
            let old_reservation = std::mem::replace(&mut self.reservation_path, reservation);
            self.target_path = target;
            let _ = fs::remove_file(old_reservation);
            return Ok(());
        }
        Err(TransferError::new("DESTINATION_NAME_EXHAUSTED", "Could not allocate a unique destination filename during finalization."))
    }

    /// Write one already-validated range at its absolute offset.
    pub fn write_range(&mut self, offset: u64, bytes: &[u8]) -> Result<(), TransferError> {
        let end = offset.checked_add(bytes.len() as u64)
            .ok_or_else(|| TransferError::new("INVALID_RANGE", "The downloaded range exceeds the target file."))?;
        if end > self.expected_bytes {
            return Err(TransferError::new("INVALID_RANGE", "The downloaded range exceeds the target file."));
        }
        let file = self.file.as_mut()
            .ok_or_else(|| TransferError::new("TRANSFER_INTERNAL", "The destination file is already closed."))?;
        file.seek(SeekFrom::Start(offset))
            .and_then(|_| file.write_all(bytes))
            .map_err(|error| io_error("Could not write downloaded bytes.", error))
    }

    pub fn sync(&self) -> Result<(), TransferError> {
        self.file.as_ref()
            .ok_or_else(|| TransferError::new("TRANSFER_INTERNAL", "The destination file is already closed."))?
            .sync_all()
            .map_err(|error| io_error("Could not flush downloaded bytes to disk.", error))
    }

    /// Discard a newly-created partial file when its initial resume manifest
    /// could not be persisted. Normal task drops intentionally keep partials.
    pub fn discard(mut self) -> Result<(), TransferError> {
        drop(self.file.take());
        self.finalized = true;
        let result = match fs::remove_file(&self.part_path) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(io_error("Could not remove an unresumable partial download.", error)),
        };
        let _ = fs::remove_file(&self.reservation_path);
        result
    }

    /// Verify complete size and SHA-256, then publish atomically without replacement.
    pub fn finalize(self) -> Result<PathBuf, TransferError> {
        self.finalize_with_cancel_check(|| false)
    }

    /// Finalizes a verified partial file while checking cancellation immediately
    /// before the atomic no-overwrite publication point. Once the hard link is
    /// created, publication wins and the caller must report the transfer as
    /// completed rather than attempting to roll back a visible target.
    pub(super) fn finalize_with_cancel_check<F>(mut self, mut is_cancelled: F) -> Result<PathBuf, TransferError>
    where
        F: FnMut() -> bool,
    {
        self.sync()?;
        let file = self.file.as_mut()
            .ok_or_else(|| TransferError::new("TRANSFER_INTERNAL", "The destination file is already closed."))?;
        let metadata = file.metadata().map_err(|error| io_error("Could not inspect the partial download.", error))?;
        if metadata.len() != self.expected_bytes {
            return Err(TransferError::new("FILE_SIZE_MISMATCH", "The downloaded file size does not match the source."));
        }
        file.seek(SeekFrom::Start(0)).map_err(|error| io_error("Could not rewind the partial download.", error))?;
        let mut digest = Sha256::new();
        let mut buffer = [0_u8; 64 * 1024];
        loop {
            let count = file.read(&mut buffer).map_err(|error| io_error("Could not verify the downloaded file.", error))?;
            if count == 0 { break; }
            digest.update(&buffer[..count]);
        }
        if hex::encode(digest.finalize()) != self.expected_sha256 {
            return Err(TransferError::new("FILE_HASH_MISMATCH", "The downloaded file failed SHA-256 verification."));
        }
        // Close the handle before unlinking the partial path (required on Windows).
        drop(self.file.take());

        // A different process may create the reserved target while the transfer
        // is running. Never overwrite it: atomically reserve the next available
        // name and retry publication while keeping the verified partial bytes.
        let original_name = self.target_path.file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| TransferError::new("INVALID_DESTINATION", "The destination filename is not valid UTF-8."))?
            .to_owned();
        let mut suffix = 1;
        loop {
            if is_cancelled() {
                return Err(TransferError::new(
                    "TRANSFER_CANCELLED",
                    "The transfer was cancelled before the verified file could be published.",
                ));
            }
            match fs::hard_link(&self.part_path, &self.target_path) {
                Ok(()) => break,
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                    self.reserve_alternate_target(&original_name, suffix)?;
                    suffix += 1;
                }
                Err(error) => return Err(io_error("Could not publish the verified download.", error)),
            }
        }

        // Publication is already committed. Cleanup failures must not report
        // a failed download after the verified target became visible.
        self.finalized = true;
        let _ = fs::remove_file(&self.part_path);
        let _ = fs::remove_file(&self.reservation_path);
        Ok(self.target_path.clone())
    }
}

impl Drop for DestinationReservation {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.reservation_path);
        if !self.finalized {
            // Keep the partial file: it is the input to resumable-download recovery.
            if let Some(file) = self.file.as_mut() {
                let _ = file.flush();
            }
        }
    }
}

fn reserve_resume_target(directory: &Path, original_name: &str) -> Result<(PathBuf, PathBuf), TransferError> {
    for suffix in 0..10_000 {
        let candidate = if suffix == 0 {
            original_name.to_owned()
        } else {
            candidate_name(original_name, suffix)
        };
        let target = directory.join(&candidate);
        let part = directory.join(format!("{candidate}.part"));
        let manifest = directory.join(format!("{candidate}.part.resume"));
        let reservation = directory.join(format!(".{candidate}.reserve"));

        let occupied = if suffix == 0 {
            path_exists(&target)? || path_exists(&reservation)?
        } else {
            path_exists(&target)? || path_exists(&part)? || path_exists(&manifest)? || path_exists(&reservation)?
        };
        if occupied {
            continue;
        }

        match OpenOptions::new().write(true).create_new(true).open(&reservation) {
            Ok(file) => drop(file),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(io_error("Could not reserve the resume destination filename.", error)),
        }

        let appeared = if suffix == 0 {
            path_exists(&target)
        } else {
            path_exists(&target).and_then(|target_exists| {
                if target_exists { return Ok(true); }
                path_exists(&part)
            }).and_then(|part_exists| {
                if part_exists { return Ok(true); }
                path_exists(&manifest)
            })
        };
        let appeared = match appeared {
            Ok(appeared) => appeared,
            Err(error) => {
                let _ = fs::remove_file(&reservation);
                return Err(error);
            }
        };
        if appeared {
            let _ = fs::remove_file(&reservation);
            continue;
        }
        return Ok((target, reservation));
    }
    Err(TransferError::new("DESTINATION_NAME_EXHAUSTED", "Could not reserve a unique destination for the resumed download."))
}

fn path_exists(path: &Path) -> Result<bool, TransferError> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(io_error("Could not inspect an alternate destination path.", error)),
    }
}

fn candidate_name(original: &str, suffix: usize) -> String {
    match original.rfind('.') {
        Some(dot) if dot > 0 => format!("{} ({suffix}){}", &original[..dot], &original[dot..]),
        _ => format!("{original} ({suffix})"),
    }
}

fn safe_name(name: &str) -> bool {
    !name.trim().is_empty() && name != "." && name != ".." && !name.contains("..")
        && !name.contains('/') && !name.contains('\\')
        && !name.chars().any(char::is_control)
}

fn valid_sha256(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn io_error(message: &str, error: io::Error) -> TransferError {
    TransferError::with_cause("FILE_IO_ERROR", message, error)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn temp_dir() -> PathBuf {
        let id = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
        let path = std::env::temp_dir().join(format!("p2p-transfer-destination-{id}"));
        fs::create_dir_all(&path).unwrap();
        path
    }

    #[test]
    fn writes_and_finalizes_only_after_full_hash_verification() {
        let directory = temp_dir();
        let bytes = b"destination writer contract";
        let hash = hex::encode(Sha256::digest(bytes));
        let mut target = DestinationReservation::create(&directory, "result.bin", bytes.len() as u64, &hash).unwrap();
        target.write_range(10, &bytes[10..]).unwrap();
        target.write_range(0, &bytes[..10]).unwrap();
        let path = target.finalize().unwrap();
        assert_eq!(fs::read(path).unwrap(), bytes);
        assert!(!directory.join("result.bin.part").exists());
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn discard_removes_partial_file_and_reservation() {
        let directory = temp_dir();
        let bytes = b"unresumable partial";
        let hash = hex::encode(Sha256::digest(bytes));
        let mut target = DestinationReservation::create(&directory, "discard.bin", bytes.len() as u64, &hash).unwrap();
        target.write_range(0, bytes).unwrap();
        target.discard().unwrap();
        assert!(!directory.join("discard.bin.part").exists());
        assert!(!directory.join(".discard.bin.reserve").exists());
        assert!(!directory.join("discard.bin").exists());
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn refuses_to_overwrite_existing_destination() {
        let directory = temp_dir();
        fs::write(directory.join("result.bin"), b"keep").unwrap();
        let error = DestinationReservation::create(&directory, "result.bin", 4, &hex::encode(Sha256::digest(b"data"))).err().unwrap();
        assert_eq!(error.code(), "DESTINATION_CONFLICT");
        assert_eq!(fs::read(directory.join("result.bin")).unwrap(), b"keep");
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn finalization_retries_with_next_name_if_target_appears_during_download() {
        let directory = temp_dir();
        let bytes = b"verified download";
        let hash = hex::encode(Sha256::digest(bytes));
        let mut target = DestinationReservation::create(&directory, "result.bin", bytes.len() as u64, &hash).unwrap();
        target.write_range(0, bytes).unwrap();

        // Simulate another process creating the target after our reservation.
        fs::write(directory.join("result.bin"), b"external file one").unwrap();
        fs::write(directory.join("result (1).bin"), b"external file two").unwrap();

        let published = target.finalize().unwrap();
        assert_eq!(published.file_name().unwrap(), "result (2).bin");
        assert_eq!(fs::read(&published).unwrap(), bytes);
        assert_eq!(fs::read(directory.join("result.bin")).unwrap(), b"external file one");
        assert_eq!(fs::read(directory.join("result (1).bin")).unwrap(), b"external file two");
        assert!(!directory.join("result.bin.part").exists());
        assert!(!directory.join(".result.bin.reserve").exists());
        assert!(!directory.join(".result (2).bin.reserve").exists());
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn resume_renames_when_original_target_was_created_while_paused() {
        let directory = temp_dir();
        let bytes = b"resumable bytes";
        let hash = hex::encode(Sha256::digest(bytes));
        let mut partial = DestinationReservation::create(&directory, "result.bin", bytes.len() as u64, &hash).unwrap();
        partial.write_range(0, bytes).unwrap();
        drop(partial);

        fs::write(directory.join("result.bin"), b"new external file").unwrap();
        let resumed = DestinationReservation::resume(&directory, "result.bin", bytes.len() as u64, &hash)
            .expect("resume despite a newly occupied target");
        let published = resumed.finalize().unwrap();

        assert_eq!(published.file_name().unwrap(), "result (1).bin");
        assert_eq!(fs::read(&published).unwrap(), bytes);
        assert_eq!(fs::read(directory.join("result.bin")).unwrap(), b"new external file");
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn cancellation_during_finalization_keeps_verified_partial_unpublished() {
        let directory = temp_dir();
        let bytes = b"verified but cancelled before publication";
        let hash = hex::encode(Sha256::digest(bytes));
        let mut target = DestinationReservation::create(
            &directory,
            "cancelled.bin",
            bytes.len() as u64,
            &hash,
        ).unwrap();
        target.write_range(0, bytes).unwrap();

        // This callback runs after the full-file size/hash verification and
        // immediately before the atomic publication operation.
        let error = target.finalize_with_cancel_check(|| true).unwrap_err();

        assert_eq!(error.code(), "TRANSFER_CANCELLED");
        assert!(!directory.join("cancelled.bin").exists());
        assert!(directory.join("cancelled.bin.part").exists());
        assert!(!directory.join(".cancelled.bin.reserve").exists());
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn hash_mismatch_never_publishes_partial_file() {
        let directory = temp_dir();
        let mut target = DestinationReservation::create(&directory, "result.bin", 4, &hex::encode(Sha256::digest(b"good"))).unwrap();
        target.write_range(0, b"evil").unwrap();
        let error = target.finalize().err().unwrap();
        assert_eq!(error.code(), "FILE_HASH_MISMATCH");
        assert!(!directory.join("result.bin").exists());
        assert!(directory.join("result.bin.part").exists());
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn rejects_symlink_destination_directory() {
        let directory = temp_dir();
        let link = directory.with_extension("link");
        #[cfg(unix)] std::os::unix::fs::symlink(&directory, &link).unwrap();
        #[cfg(unix)] {
            let error = DestinationReservation::create(&link, "result.bin", 0, &hex::encode(Sha256::digest([]))).err().unwrap();
            assert_eq!(error.code(), "INVALID_DESTINATION");
            fs::remove_file(link).unwrap();
        }
        fs::remove_dir_all(directory).unwrap();
    }
}
