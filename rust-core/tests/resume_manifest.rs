use std::fs;
use std::io::{Seek, SeekFrom, Write};

use p2p_core::{ResumeManifestStore, TransferError};
use sha2::{Digest, Sha256};
use uuid::Uuid;

fn hash(bytes: &[u8]) -> String { hex::encode(Sha256::digest(bytes)) }

#[test]
fn reloads_only_ranges_whose_hashes_still_match() -> Result<(), TransferError> {
    let directory = std::env::temp_dir().join(format!("p2p-resume-{}", Uuid::new_v4()));
    fs::create_dir_all(&directory).map_err(|error| TransferError::with_cause("TEST_IO", "mkdir", error))?;
    let result = (|| {
        let part = directory.join("download.bin.part");
        let manifest_path = ResumeManifestStore::manifest_path(&part);
        let content = b"abcdefghijkl";
        fs::write(&part, content).map_err(|error| TransferError::with_cause("TEST_IO", "write", error))?;
        let mut manifest = ResumeManifestStore::create(Uuid::new_v4(), "source.bin", "download.bin", 12, hash(content), 4)?;
        manifest.chunk_hashes[0] = Some(hash(&content[0..4]));
        manifest.chunk_hashes[2] = Some(hash(&content[8..12]));
        ResumeManifestStore::save(&manifest_path, &manifest)?;
        let restored = ResumeManifestStore::load_and_verify(&manifest_path)?;
        assert_eq!(restored.completed_chunks(), 2);
        assert_eq!(restored.completed_bytes(), 8);

        let mut file = fs::OpenOptions::new().write(true).open(&part)
            .map_err(|error| TransferError::with_cause("TEST_IO", "open", error))?;
        file.seek(SeekFrom::Start(0)).map_err(|error| TransferError::with_cause("TEST_IO", "seek", error))?;
        file.write_all(b"X").map_err(|error| TransferError::with_cause("TEST_IO", "corrupt", error))?;
        file.sync_all().map_err(|error| TransferError::with_cause("TEST_IO", "sync", error))?;
        let repaired = ResumeManifestStore::load_and_verify(&manifest_path)?;
        assert!(!repaired.is_completed(0));
        assert!(repaired.is_completed(2));
        assert_eq!(repaired.completed_chunks(), 1);
        assert_eq!(repaired.completed_bytes(), 4);
        Ok(())
    })();
    let _ = fs::remove_dir_all(directory);
    result
}

#[cfg(unix)]
#[test]
fn rejects_symbolic_link_as_partial_download() -> Result<(), TransferError> {
    use std::os::unix::fs::symlink;
    let directory = std::env::temp_dir().join(format!("p2p-resume-link-{}", Uuid::new_v4()));
    fs::create_dir_all(&directory).map_err(|error| TransferError::with_cause("TEST_IO", "mkdir", error))?;
    let result = (|| {
        let outside = directory.join("outside.bin");
        fs::write(&outside, b"not a part file").map_err(|error| TransferError::with_cause("TEST_IO", "write", error))?;
        let part = directory.join("linked.bin.part");
        symlink(&outside, &part).map_err(|error| TransferError::with_cause("TEST_IO", "symlink", error))?;
        let manifest_path = ResumeManifestStore::manifest_path(&part);
        let manifest = ResumeManifestStore::create(Uuid::new_v4(), "source.bin", "linked.bin", 0, hash(b""), 4)?;
        ResumeManifestStore::save(&manifest_path, &manifest)?;
        assert!(ResumeManifestStore::load_and_verify(&manifest_path).is_err());
        Ok(())
    })();
    let _ = fs::remove_dir_all(directory);
    result
}

#[test]
fn rejects_manifest_filename_that_does_not_match_target() -> Result<(), TransferError> {
    let directory = std::env::temp_dir().join(format!("p2p-resume-name-{}", Uuid::new_v4()));
    fs::create_dir_all(&directory).map_err(|error| TransferError::with_cause("TEST_IO", "mkdir", error))?;
    let result = (|| {
        let part = directory.join("other.bin.part");
        fs::write(&part, b"").map_err(|error| TransferError::with_cause("TEST_IO", "write", error))?;
        let path = ResumeManifestStore::manifest_path(&part);
        let manifest = ResumeManifestStore::create(Uuid::new_v4(), "source.bin", "target.bin", 0, hash(b""), 4)?;
        ResumeManifestStore::save(&path, &manifest)?;
        assert!(ResumeManifestStore::load_and_verify(&path).is_err());
        Ok(())
    })();
    let _ = fs::remove_dir_all(directory);
    result
}
