use std::fs::{self, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use p2p_core::peer::{PeerSecurityContext, PeerService};
use uuid::Uuid;

struct TestDirectory(PathBuf);

impl TestDirectory {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("p2p-transfer-fault-{}", Uuid::new_v4()));
        fs::create_dir_all(&path).expect("create temporary test directory");
        Self(path)
    }

    fn child(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TestDirectory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn source_mutation_during_range_is_reported_to_the_receiver() {
    const RANGE_BYTES: usize = 4 * 1024 * 1024;

    let temp = TestDirectory::new();
    let first_security = Arc::new(
        PeerSecurityContext::new(temp.child("first-security"))
            .expect("create first peer identity"),
    );
    let second_security = Arc::new(
        PeerSecurityContext::new(temp.child("second-security"))
            .expect("create second peer identity"),
    );
    let first = PeerService::with_security(Uuid::new_v4(), first_security);
    let second = PeerService::with_security(Uuid::new_v4(), second_security);

    let shared_directory = temp.child("shared");
    let receiver_directory = temp.child("receiver");
    fs::create_dir(&shared_directory).unwrap();
    fs::create_dir(&receiver_directory).unwrap();
    let source_path = shared_directory.join("mutable.bin");
    let source_bytes: Vec<u8> = (0..RANGE_BYTES)
        .map(|index| (index % 239) as u8)
        .collect();
    fs::write(&source_path, &source_bytes).unwrap();

    let first_started = first
        .start_peer(Some("127.0.0.1"), 0)
        .await
        .expect("start source peer");
    second
        .start_peer(Some("127.0.0.1"), 0)
        .await
        .expect("start receiver peer");

    first
        .trust_peer_fingerprint(&second.get_security_snapshot().local_fingerprint)
        .expect("source trusts receiver");
    second
        .trust_peer_fingerprint(&first.get_security_snapshot().local_fingerprint)
        .expect("receiver trusts source");
    first
        .set_shared_directory(shared_directory.to_str().unwrap())
        .expect("configure source directory");
    second
        .set_shared_directory(receiver_directory.to_str().unwrap())
        .expect("configure receiver directory");

    second
        .connect_peer("127.0.0.1", first_started.port)
        .await
        .expect("establish trusted TLS peer connection");

    let metadata = second
        .request_file_info(first.peer_id(), "mutable.bin")
        .await
        .expect("read source metadata before mutation");
    assert_eq!(metadata["size"].as_i64(), Some(RANGE_BYTES as i64));

    let mutated = Arc::new(AtomicBool::new(false));
    let mutation_flag = Arc::clone(&mutated);
    let mutation_path = source_path.clone();
    let result = second
        .download_file_range(
            first.peer_id(),
            "mutable.bin",
            RANGE_BYTES as i64,
            metadata["sha256"].as_str().unwrap(),
            0,
            RANGE_BYTES as i64,
            move |_chunk| {
                if !mutation_flag.swap(true, Ordering::AcqRel) {
                    // Truncate the already-open source file after the first
                    // transport chunk. The serving peer must detect the
                    // changed file instead of reporting a successful range.
                    let source = OpenOptions::new()
                        .write(true)
                        .open(&mutation_path)
                        .expect("reopen source file for mutation");
                    source.set_len(1).expect("truncate source during transfer");
                }
                Ok(())
            },
        )
        .await;

    let error = result.expect_err("a source modified mid-range must not be accepted");
    assert!(mutated.load(Ordering::Acquire), "the mutation callback must run");
    assert_eq!(error.code(), "FILE_CHANGED");
    assert_eq!(fs::metadata(&source_path).unwrap().len(), 1);

    second.disconnect_peer(first.peer_id()).await.unwrap();
    second.close().await.unwrap();
    first.close().await.unwrap();
    assert!(temp.path().exists());
}
