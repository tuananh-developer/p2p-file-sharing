use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use p2p_core::model::ConnectionStatus;
use p2p_core::peer::{PeerSecurityContext, PeerService};
use p2p_core::transfer::{ResumeManifestStore, TransferManager, TransferService, DEFAULT_CHUNK_BYTES};
use sha2::{Digest, Sha256};
use uuid::Uuid;

struct TestDirectory(PathBuf);

impl TestDirectory {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("p2p-peer-runtime-{}", Uuid::new_v4()));
        fs::create_dir_all(&path).expect("create temporary test directory");
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }

    fn child(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for TestDirectory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_peers_establish_mutual_tls_and_exchange_shared_file_metadata() {
    let temp = TestDirectory::new();
    let first_security = Arc::new(
        PeerSecurityContext::new(temp.child("first-security"))
            .expect("create first persistent peer identity"),
    );
    let second_security = Arc::new(
        PeerSecurityContext::new(temp.child("second-security"))
            .expect("create second persistent peer identity"),
    );

    let first = PeerService::with_security(first_security.local_peer_id(), Arc::clone(&first_security));
    let second = PeerService::with_security(second_security.local_peer_id(), Arc::clone(&second_security));

    let first_share = temp.child("first-share");
    fs::create_dir(&first_share).unwrap();
    fs::write(first_share.join("Report-Q4.pdf"), b"quarterly-report").unwrap();
    fs::write(first_share.join("photo.png"), b"png-data").unwrap();
    let large_payload: Vec<u8> = (0..5 * 1024 * 1024 + 70 * 1024).map(|index| (index % 251) as u8).collect();
    fs::write(first_share.join("large.bin"), &large_payload).unwrap();
    let nested = first_share.join("nested");
    fs::create_dir(&nested).unwrap();
    fs::write(nested.join("hidden.txt"), b"not-shared").unwrap();

    let first_started = first
        .start_peer(Some("127.0.0.1"), 0)
        .await
        .expect("start first peer on an ephemeral port");
    second
        .start_peer(Some("127.0.0.1"), 0)
        .await
        .expect("start second peer on an ephemeral port");

    first
        .set_shared_directory(first_share.to_str().unwrap())
        .expect("configure first peer shared directory");
    let second_share = temp.child("second-share");
    fs::create_dir(&second_share).unwrap();
    second
        .set_shared_directory(second_share.to_str().unwrap())
        .expect("configure second peer with an empty shared directory");

    let remote = second
        .connect_peer("127.0.0.1", first_started.port)
        .await
        .expect("perform TCP, TLS 1.3 and first-use identity handshake");
    assert!(first.get_security_snapshot().trusted_peer_ids.contains(&second.peer_id()));
    assert!(second.get_security_snapshot().trusted_peer_ids.contains(&first.peer_id()));
    assert_eq!(remote.peer_id, first.peer_id());
    assert_eq!(remote.status, ConnectionStatus::Connected);

    wait_for_peer_status(&first, second.peer_id(), ConnectionStatus::Connected).await;

    let mut remote_events = second.subscribe_events();
    let status_task_id = Uuid::new_v4();
    first.notify_transfer_status(
        second.peer_id(), status_task_id, "large.bin", "COMPLETED",
        "Transfer status notification contract test.",
    ).await.expect("notify remote peer about transfer status");
    let remote_status = tokio::time::timeout(Duration::from_secs(2), remote_events.recv())
        .await.expect("receive remote transfer status event").expect("event channel remains open");
    assert_eq!(remote_status.name, "transferStatusReceived");
    assert_eq!(remote_status.data["transferId"], status_task_id.to_string());
    assert_eq!(remote_status.data["status"], "COMPLETED");

    // Incoming file-info/range requests create and update an upload session
    // on the serving peer, keyed by the receiver's task ID.
    let mut upload_events = first.subscribe_events();
    let upload_id = Uuid::new_v4();
    let upload_info = second.request_file_info_for_transfer(
        first.peer_id(), "large.bin", Some(upload_id),
    ).await.expect("request upload metadata with transfer ID");
    let upload_started = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let event = upload_events.recv().await.unwrap();
            if event.name == "uploadTransferStatusChanged" { break event; }
        }
    }).await.expect("receive upload start event");
    assert_eq!(upload_started.data["transferId"], upload_id.to_string());
    assert_eq!(upload_started.data["status"], "TRANSFERRING");
    let upload_size = upload_info["size"].as_i64().unwrap();
    let upload_hash = upload_info["sha256"].as_str().unwrap();
    let mut upload_bytes = Vec::new();
    let (_upload_cancel_tx, upload_cancel_rx) = tokio::sync::watch::channel(false);
    second.download_file_range_for_transfer_with_cancel(
        first.peer_id(), "large.bin", upload_size, upload_hash, 0, 16,
        Some(upload_id), upload_cancel_rx,
        |chunk| { upload_bytes.extend_from_slice(chunk); Ok(()) },
    ).await.expect("download tracked upload range");
    assert_eq!(upload_bytes.len(), 16);
    let upload_progress = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let event = upload_events.recv().await.unwrap();
            if event.name == "uploadTransferProgress" { break event; }
        }
    }).await.expect("receive upload progress event");
    assert_eq!(upload_progress.data["sentBytes"], 16);

    second.notify_transfer_status(
        first.peer_id(), upload_id, "large.bin", "COMPLETED",
        "Upload monitoring contract test completed.",
    ).await.expect("send terminal transfer status to uploader");
    let upload_finished = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let event = upload_events.recv().await.unwrap();
            if event.name == "uploadTransferStatusChanged"
                && event.data["status"] == "COMPLETED" { break event; }
        }
    }).await.expect("receive upload completion event");
    assert_eq!(upload_finished.data["transferId"], upload_id.to_string());

    let cancelled_upload_id = Uuid::new_v4();
    second.request_file_info_for_transfer(
        first.peer_id(), "large.bin", Some(cancelled_upload_id),
    ).await.expect("start upload session to cancel");
    let cancelled_upload = first.cancel_upload_transfer(second.peer_id(), cancelled_upload_id)
        .await.expect("cancel outgoing upload session");
    assert_eq!(cancelled_upload["status"], "CANCELLED");

    let mut remote_cancel_events = first.subscribe_events();
    let remote_cancelled_upload_id = Uuid::new_v4();
    second.request_file_info_for_transfer(
        first.peer_id(), "large.bin", Some(remote_cancelled_upload_id),
    ).await.expect("start upload session for remote cancellation");
    second.notify_transfer_status(
        first.peer_id(), remote_cancelled_upload_id, "large.bin", "CANCELLED",
        "Receiver cancelled this download.",
    ).await.expect("notify uploader that receiver cancelled");
    let remote_cancelled = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let event = remote_cancel_events.recv().await.unwrap();
            if event.name == "uploadTransferStatusChanged"
                && event.data["transferId"] == remote_cancelled_upload_id.to_string()
                && event.data["status"] == "CANCELLED" {
                break event;
            }
        }
    }).await.expect("receive remote cancellation at uploader");
    assert_eq!(remote_cancelled.data["status"], "CANCELLED");
    let already_stopped = first.cancel_upload_transfer(second.peer_id(), remote_cancelled_upload_id)
        .await.expect_err("a remotely cancelled upload must be terminal");
    assert_eq!(already_stopped.code(), "UPLOAD_ALREADY_FINISHED");

    // Requests can be active in both directions over the same full-duplex connection.
    let (second_sees_first, first_sees_second) = tokio::join!(
        second.list_remote_files(first.peer_id()),
        first.list_remote_files(second.peer_id())
    );
    assert_eq!(second_sees_first.unwrap().len(), 3);
    assert!(first_sees_second.unwrap().is_empty());

    let files = second
        .list_remote_files(first.peer_id())
        .await
        .expect("request remote file list");
    assert_eq!(files.len(), 3);
    assert!(files.iter().any(|file| file.file_name == "Report-Q4.pdf"));
    assert!(!files.iter().any(|file| file.file_name == "hidden.txt"));

    let metadata = second
        .request_file_info(first.peer_id(), "Report-Q4.pdf")
        .await
        .expect("request full-file metadata");
    assert_eq!(metadata["fileName"], "Report-Q4.pdf");
    assert_eq!(metadata["size"], 16);
    assert_eq!(
        metadata["sha256"],
        "628e535b0d00f3f6b63e4c0ff710fd79bdfd8dc327e8717119de98ec1b89df06"
    );

    let mut received_range = Vec::new();
    second
        .download_file_range(
            first.peer_id(),
            "Report-Q4.pdf",
            16,
            "628e535b0d00f3f6b63e4c0ff710fd79bdfd8dc327e8717119de98ec1b89df06",
            0,
            16,
            |chunk| {
                received_range.extend_from_slice(chunk);
                Ok(())
            },
        )
        .await
        .expect("stream the shared file range over FILE_CHUNK frames");
    assert_eq!(received_range, b"quarterly-report");

    let large_metadata = second
        .request_file_info(first.peer_id(), "large.bin")
        .await
        .expect("request metadata for multi-frame file");
    let mut received_large_range = Vec::new();
    second
        .download_file_range(
            first.peer_id(),
            "large.bin",
            large_metadata["size"].as_i64().unwrap(),
            large_metadata["sha256"].as_str().unwrap(),
            7_123,
            61 * 1024,
            |chunk| {
                received_large_range.extend_from_slice(chunk);
                Ok(())
            },
        )
        .await
        .expect("stream a range spanning multiple file chunks");
    assert_eq!(received_large_range, large_payload[7_123..7_123 + 61 * 1024]);

    let download_directory = temp.child("downloads");
    fs::create_dir(&download_directory).unwrap();
    fs::write(download_directory.join("large.bin"), b"pre-existing file").unwrap();
    let transfer = TransferService::new(second.clone());
    let completed = transfer
        .download_from_peers(&[first.peer_id()], "large.bin", &download_directory)
        .await
        .expect("orchestrate a verified download using peer ranges");
    assert_eq!(completed.total_bytes, large_payload.len() as u64);
    assert_eq!(completed.target_file_name, "large (1).bin");
    assert_eq!(fs::read(&completed.target_path).unwrap(), large_payload);
    assert_eq!(fs::read(download_directory.join("large.bin")).unwrap(), b"pre-existing file");
    assert!(!download_directory.join("large (1).bin.part").exists());
    assert!(!download_directory.join("large (1).bin.part.resume").exists());

    // An unavailable candidate must not prevent a healthy peer from serving
    // the same file during metadata grouping.
    let metadata_failover_directory = temp.child("metadata-failover");
    fs::create_dir(&metadata_failover_directory).unwrap();
    let missing_peer_id = Uuid::new_v4();
    let metadata_failover = transfer
        .download_from_peers(&[missing_peer_id, first.peer_id()], "large.bin", &metadata_failover_directory)
        .await
        .expect("continue metadata selection after one candidate is disconnected");
    assert_eq!(metadata_failover.source_peer_ids, vec![first.peer_id()]);
    assert_eq!(fs::read(&metadata_failover.target_path).unwrap(), large_payload);

    // Resume with the first 4 MiB already persisted and verified.
    let resume_directory = temp.child("resume-downloads");
    fs::create_dir(&resume_directory).unwrap();
    let resume_part = resume_directory.join("large-resume.bin.part");
    let chunk_bytes = DEFAULT_CHUNK_BYTES as usize;
    fs::write(&resume_part, &large_payload[..chunk_bytes]).unwrap();
    let resume_manifest_path = ResumeManifestStore::manifest_path(&resume_part);
    let whole_hash = hex::encode(Sha256::digest(&large_payload));
    let mut resume_manifest = ResumeManifestStore::create(
        Uuid::new_v4(),
        "large.bin",
        "large-resume.bin",
        large_payload.len() as u64,
        whole_hash,
        DEFAULT_CHUNK_BYTES as u32,
    ).unwrap();
    resume_manifest.chunk_hashes[0] = Some(hex::encode(Sha256::digest(&large_payload[..chunk_bytes])));
    ResumeManifestStore::save(&resume_manifest_path, &resume_manifest).unwrap();
    fs::write(resume_directory.join("large-resume.bin"), b"created while download was paused").unwrap();
    let resumable = TransferService::list_resumable_downloads(&resume_directory).unwrap();
    assert_eq!(resumable.len(), 1);
    assert_eq!(resumable[0].task_id, resume_manifest.task_id);
    let resumed = transfer
        .resume_download(&[first.peer_id()], &resume_manifest_path)
        .await
        .expect("resume a download after verifying its completed range");
    assert_eq!(resumed.target_file_name, "large-resume (1).bin");
    assert_eq!(fs::read(&resumed.target_path).unwrap(), large_payload);
    assert_eq!(fs::read(resume_directory.join("large-resume.bin")).unwrap(), b"created while download was paused");
    assert!(!resume_manifest_path.exists());

    // Cancel at the last completed range, immediately before finalization.
    // The verified partial must remain resumable instead of being published.
    let cancel_directory = temp.child("cancel-before-finalize");
    fs::create_dir(&cancel_directory).unwrap();
    let cancel_task_id = Uuid::new_v4();
    let (cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);
    let progress_cancel = cancel_tx.clone();
    let progress_received = Arc::new(AtomicU64::new(0));
    let progress_counter = Arc::clone(&progress_received);
    let cancel_progress: Arc<dyn Fn(u64, u64, u64) + Send + Sync> = Arc::new(move |range_bytes, total, _| {
        let received = progress_counter.fetch_add(range_bytes, Ordering::AcqRel) + range_bytes;
        if received >= total {
            let _ = progress_cancel.send(true);
        }
    });
    let cancelled_result = transfer
        .download_from_peers_with_task_id_and_cancel(
            cancel_task_id,
            &[first.peer_id()],
            "large.bin",
            &cancel_directory,
            cancel_progress,
            Arc::new(|_| {}),
            Arc::new(|_| {}),
            cancel_rx,
        )
        .await;
    assert_eq!(cancelled_result.unwrap_err().code(), "TRANSFER_CANCELLED");
    let cancel_part = cancel_directory.join("large.bin.part");
    let cancel_manifest = ResumeManifestStore::manifest_path(&cancel_part);
    let saved = ResumeManifestStore::load_and_verify(&cancel_manifest).unwrap();
    assert_eq!(saved.completed_bytes(), large_payload.len() as u64);
    assert!(!cancel_directory.join("large.bin").exists());
    let completed_after_cancel = transfer
        .resume_download(&[first.peer_id()], &cancel_manifest)
        .await
        .expect("resume verified ranges after cancellation at finalization boundary");
    assert_eq!(fs::read(&completed_after_cancel.target_path).unwrap(), large_payload);
    assert!(!cancel_manifest.exists());

    // The task manager must cooperatively stop range workers and remove
    // partial state when the user cancels a queued download.
    let managed_directory = temp.child("managed-cancel");
    fs::create_dir(&managed_directory).unwrap();
    fs::write(managed_directory.join("large.bin"), b"preserve existing target").unwrap();
    let manager = TransferManager::new(transfer.clone());
    let accepted = manager
        .start_download(&[first.peer_id()], "large.bin", &managed_directory)
        .expect("queue managed download");
    assert_eq!(accepted.target_file_name, "large (1).bin");
    let cancelled = manager.cancel(accepted.task_id).await.expect("cancel managed download");
    assert_eq!(cancelled.status, p2p_core::model::TransferStatus::Cancelled);
    assert_eq!(fs::read(managed_directory.join("large.bin")).unwrap(), b"preserve existing target");
    assert!(!managed_directory.join("large (1).bin").exists());
    assert!(!managed_directory.join("large (1).bin.part").exists());
    assert!(!managed_directory.join("large (1).bin.part.resume").exists());
    assert!(manager.list_transfers().unwrap().iter().any(|task| task.task_id == accepted.task_id));

    let bulk_directory = temp.child("managed-bulk-cancel");
    fs::create_dir(&bulk_directory).unwrap();
    let bulk_manager = TransferManager::new(transfer.clone());
    let bulk_task = bulk_manager
        .download(first.peer_id(), "large.bin", &bulk_directory)
        .expect("queue task for cancel-all");
    assert!(bulk_manager
        .cancel_all_and_await(Duration::from_secs(5))
        .await
        .expect("cancel all active tasks"));
    let bulk_snapshot = bulk_manager.list_transfers().unwrap().into_iter()
        .find(|task| task.task_id == bulk_task.task_id).unwrap();
    assert_eq!(bulk_snapshot.status, p2p_core::model::TransferStatus::Cancelled);

    let pause_directory = temp.child("managed-pause");
    fs::create_dir(&pause_directory).unwrap();
    let pause_manager = TransferManager::new(transfer.clone());
    let pause_part = pause_directory.join("large.bin.part");
    let chunk_bytes = DEFAULT_CHUNK_BYTES as usize;
    fs::write(&pause_part, &large_payload[..chunk_bytes]).unwrap();
    let pause_manifest_path = ResumeManifestStore::manifest_path(&pause_part);
    let pause_task_id = Uuid::new_v4();
    let whole_hash = hex::encode(Sha256::digest(&large_payload));
    let mut pause_manifest = ResumeManifestStore::create(
        pause_task_id,
        "large.bin",
        "large.bin",
        large_payload.len() as u64,
        whole_hash,
        DEFAULT_CHUNK_BYTES as u32,
    ).unwrap();
    pause_manifest.chunk_hashes[0] = Some(hex::encode(Sha256::digest(&large_payload[..chunk_bytes])));
    ResumeManifestStore::save(&pause_manifest_path, &pause_manifest).unwrap();
    let queued = pause_manager
        .start_resume(&[first.peer_id()], &pause_manifest_path)
        .expect("queue a resumable download to pause");
    assert!(pause_manager
        .pause_all_and_await(Duration::from_secs(5))
        .await
        .expect("pause active downloads"));
    let paused = pause_manager.list_transfers().unwrap()
        .into_iter().find(|task| task.task_id == queued.task_id).unwrap();
    assert_eq!(paused.status, p2p_core::model::TransferStatus::Paused);
    fs::write(pause_directory.join("large.bin"), b"created while transfer was paused").unwrap();
    let resumable = pause_manager.list_resumable_downloads(&pause_directory).unwrap();
    assert_eq!(resumable.len(), 1);
    assert_eq!(resumable[0].task_id, queued.task_id);
    let resumed_task = pause_manager
        .resume(queued.task_id, &[first.peer_id()], &pause_directory)
        .expect("resume paused managed task by task ID");
    assert_eq!(resumed_task.task_id, queued.task_id);
    assert_eq!(resumed_task.target_file_name, "large (1).bin");
    let completed = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let snapshot = pause_manager.list_transfers().unwrap().into_iter()
                .find(|task| task.task_id == queued.task_id).unwrap();
            if snapshot.status == p2p_core::model::TransferStatus::Completed
                || snapshot.status == p2p_core::model::TransferStatus::Failed {
                break snapshot;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }).await.expect("resumed transfer finishes");
    assert_eq!(completed.status, p2p_core::model::TransferStatus::Completed);
    assert_eq!(completed.source_peer_ids, vec![first.peer_id()]);
    assert_eq!(fs::read(pause_directory.join("large (1).bin")).unwrap(), large_payload);
    assert_eq!(fs::read(pause_directory.join("large.bin")).unwrap(), b"created while transfer was paused");

    assert!(pause_manager.close().await.expect("close pauses and drains active work"));
    let closed_error = pause_manager
        .download(first.peer_id(), "large.bin", &pause_directory)
        .expect_err("a closed transfer manager must reject new downloads");
    assert_eq!(closed_error.code(), "PEER_NOT_RUNNING");

    let search = second
        .search_files(Some("REPORT"), None)
        .await
        .expect("search all connected peers");
    assert_eq!(search.results.len(), 1);
    assert_eq!(search.results[0].file_name, "Report-Q4.pdf");
    assert!(search.errors.is_empty());

    second
        .disconnect_peer(first.peer_id())
        .await
        .expect("disconnect remote peer");
    wait_for_peer_status(&first, second.peer_id(), ConnectionStatus::Disconnected).await;

    second.close().await.unwrap();
    first.close().await.unwrap();

    // stop_peer must await listener shutdown so the same port can be rebound.
    let rebound = tokio::net::TcpListener::bind(("127.0.0.1", first_started.port as u16))
        .await
        .expect("peer listener released its port");
    drop(rebound);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn simultaneous_connect_attempts_converge_to_one_preferred_connection() {
    let temp = TestDirectory::new();
    let first_security = Arc::new(PeerSecurityContext::new(temp.child("sim-first")).unwrap());
    let second_security = Arc::new(PeerSecurityContext::new(temp.child("sim-second")).unwrap());
    let first = PeerService::with_security(first_security.local_peer_id(), Arc::clone(&first_security));
    let second = PeerService::with_security(second_security.local_peer_id(), Arc::clone(&second_security));

    let first_started = first.start_peer(Some("127.0.0.1"), 0).await.unwrap();
    let second_started = second.start_peer(Some("127.0.0.1"), 0).await.unwrap();

    let (first_result, second_result) = tokio::join!(
        first.connect_peer("127.0.0.1", second_started.port),
        second.connect_peer("127.0.0.1", first_started.port)
    );
    assert!(first_result.is_ok(), "first simultaneous connect failed: {first_result:?}");
    assert!(second_result.is_ok(), "second simultaneous connect failed: {second_result:?}");

    wait_for_peer_status(&first, second.peer_id(), ConnectionStatus::Connected).await;
    wait_for_peer_status(&second, first.peer_id(), ConnectionStatus::Connected).await;

    let first_peers = first.list_peers().await;
    let second_peers = second.list_peers().await;
    assert_eq!(first_peers.len(), 1);
    assert_eq!(second_peers.len(), 1);

    if first.peer_id().to_string() < second.peer_id().to_string() {
        assert_eq!(first_peers[0].direction, p2p_core::model::ConnectionDirection::Outgoing);
        assert_eq!(second_peers[0].direction, p2p_core::model::ConnectionDirection::Incoming);
    } else {
        assert_eq!(first_peers[0].direction, p2p_core::model::ConnectionDirection::Incoming);
        assert_eq!(second_peers[0].direction, p2p_core::model::ConnectionDirection::Outgoing);
    }

    first.close().await.unwrap();
    second.close().await.unwrap();
}

async fn wait_for_peer_status(
    service: &PeerService,
    peer_id: Uuid,
    expected: ConnectionStatus,
) {
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            if service
                .list_peers()
                .await
                .iter()
                .any(|peer| peer.peer_id == peer_id && peer.status == expected)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("remote peer did not reach the expected connection state");
}


#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn disconnect_keeps_trust_and_forget_removes_pin_without_blocking_reconnect() {
    let temp = TestDirectory::new();
    let first_security = Arc::new(PeerSecurityContext::new(temp.child("forget-first")).unwrap());
    let second_security = Arc::new(PeerSecurityContext::new(temp.child("forget-second")).unwrap());
    let first = PeerService::with_security(first_security.local_peer_id(), Arc::clone(&first_security));
    let second = PeerService::with_security(second_security.local_peer_id(), Arc::clone(&second_security));

    let first_started = first.start_peer(Some("127.0.0.1"), 0).await.unwrap();
    let second_started = second.start_peer(Some("127.0.0.1"), 0).await.unwrap();
    second.connect_peer("127.0.0.1", first_started.port).await.unwrap();

    wait_for_peer_status(&first, second.peer_id(), ConnectionStatus::Connected).await;
    wait_for_peer_status(&second, first.peer_id(), ConnectionStatus::Connected).await;

    // Disconnect only closes the active session; both public-key pins remain.
    second.disconnect_peer(first.peer_id()).await.unwrap();
    wait_for_peer_status(&first, second.peer_id(), ConnectionStatus::Disconnected).await;
    assert!(first.get_security_snapshot().trusted_peer_ids.contains(&second.peer_id()));
    assert!(second.get_security_snapshot().trusted_peer_ids.contains(&first.peer_id()));

    // Forget removes only this device's pin and closes the active session.
    // It does not add the peer to the blocked list.
    first.connect_peer("127.0.0.1", second_started.port).await.unwrap();
    wait_for_peer_status(&first, second.peer_id(), ConnectionStatus::Connected).await;
    first.forget_trusted_peer(second.peer_id()).await.unwrap();
    let forgotten = first.get_security_snapshot();
    assert!(!forgotten.trusted_peer_ids.contains(&second.peer_id()));
    assert!(!forgotten.revoked_peer_ids.contains(&second.peer_id()));
    wait_for_peer_status(&first, second.peer_id(), ConnectionStatus::Disconnected).await;
    wait_for_peer_status(&second, first.peer_id(), ConnectionStatus::Disconnected).await;

    // The next valid handshake is a normal first-use TOFU, not a block.
    first.connect_peer("127.0.0.1", second_started.port).await.unwrap();
    wait_for_peer_status(&first, second.peer_id(), ConnectionStatus::Connected).await;
    assert!(first.get_security_snapshot().trusted_peer_ids.contains(&second.peer_id()));
    assert!(!first.get_security_snapshot().revoked_peer_ids.contains(&second.peer_id()));

    first.close().await.unwrap();
    second.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn revoking_a_peer_closes_its_session_and_blocks_reconnection() {
    let temp = TestDirectory::new();
    let first_security = Arc::new(PeerSecurityContext::new(temp.child("revoke-first")).unwrap());
    let second_security = Arc::new(PeerSecurityContext::new(temp.child("revoke-second")).unwrap());
    let first = PeerService::with_security(first_security.local_peer_id(), Arc::clone(&first_security));
    let second = PeerService::with_security(second_security.local_peer_id(), Arc::clone(&second_security));

    let first_started = first.start_peer(Some("127.0.0.1"), 0).await.unwrap();
    second.start_peer(Some("127.0.0.1"), 0).await.unwrap();
    second.connect_peer("127.0.0.1", first_started.port).await.unwrap();

    wait_for_peer_status(&first, second.peer_id(), ConnectionStatus::Connected).await;
    wait_for_peer_status(&second, first.peer_id(), ConnectionStatus::Connected).await;

    let snapshot = first.revoke_trusted_peer(second.peer_id()).await.unwrap();
    assert!(snapshot.revoked_peer_ids.contains(&second.peer_id()));
    assert!(!snapshot.trusted_peer_ids.contains(&second.peer_id()));

    wait_for_peer_status(&second, first.peer_id(), ConnectionStatus::Disconnected).await;
    assert!(second.connect_peer("127.0.0.1", first_started.port).await.is_err());

    first.close().await.unwrap();
    second.close().await.unwrap();
}
