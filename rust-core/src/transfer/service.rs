use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::sync::watch;
use tokio::task::JoinSet;
use uuid::Uuid;

use crate::peer::{PeerError, PeerService};

use super::{
    DEFAULT_CHUNK_BYTES, DestinationReservation, RangeScheduler, ResumeManifest,
    ResumeManifestStore, TransferError,
};

const MAX_PARALLEL_RANGES: usize = 8;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransferSource {
    pub peer_id: Uuid,
    pub file_size: u64,
    pub sha256: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransferResult {
    pub task_id: Uuid,
    pub source_peer_ids: Vec<Uuid>,
    pub file_name: String,
    pub target_file_name: String,
    pub target_path: PathBuf,
    pub total_bytes: u64,
    pub sha256: String,
}

/// Coordinates verified multi-source downloads on top of the peer range API.
///
/// The manager deliberately owns no desktop/UI state. Tauri can subscribe to
/// its lifecycle in a later integration layer without coupling the core to it.
#[derive(Clone)]
pub struct TransferService {
    peer: PeerService,
}

impl TransferService {
    pub fn new(peer: PeerService) -> Self {
        Self { peer }
    }

    pub async fn notify_remote_transfer_status(
        &self,
        peer_id: Uuid,
        task_id: Uuid,
        file_name: &str,
        status: &str,
        detail: &str,
    ) -> Result<(), TransferError> {
        self.peer.notify_transfer_status(peer_id, task_id, file_name, status, detail)
            .await
            .map_err(peer_error)
    }

    /// Returns only crash-recoverable manifests whose partial files and saved
    /// range hashes still validate. Invalid/stale entries are ignored.
    pub fn list_resumable_downloads(directory: &Path) -> Result<Vec<ResumeManifest>, TransferError> {
        let metadata = std::fs::symlink_metadata(directory)
            .map_err(|error| TransferError::with_cause("FILE_IO_ERROR", "Could not inspect the download directory.", error))?;
        if metadata.file_type().is_symlink() || !metadata.is_dir() {
            return Err(TransferError::new("INVALID_DESTINATION", "The download path must be a real directory."));
        }
        let entries = std::fs::read_dir(directory)
            .map_err(|error| TransferError::with_cause("FILE_IO_ERROR", "Could not list resumable downloads.", error))?;
        let mut manifests = Vec::new();
        for entry in entries {
            let entry = entry.map_err(|error| TransferError::with_cause("FILE_IO_ERROR", "Could not read a download directory entry.", error))?;
            let name = entry.file_name();
            if !name.to_string_lossy().ends_with(".part.resume") {
                continue;
            }
            if let Ok(manifest) = ResumeManifestStore::load_and_verify(&entry.path()) {
                if manifest.chunk_bytes as u64 != DEFAULT_CHUNK_BYTES as u64 {
                    continue;
                }
                // A target may have been created by another process while
                // this task was paused. It is still resumable; finalization
                // will atomically choose the next available filename.
                manifests.push(manifest);
            }
        }
        manifests.sort_by_key(|manifest| manifest.task_id);
        Ok(manifests)
    }

    /// Resumes a previously interrupted download after validating every
    /// persisted completed range against the partial file on disk.
    pub async fn resume_download(
        &self,
        candidate_peer_ids: &[Uuid],
        manifest_path: &Path,
    ) -> Result<TransferResult, TransferError> {
        self.resume_download_with_progress(candidate_peer_ids, manifest_path, Arc::new(|_, _, _| {})).await
    }

    pub async fn resume_download_with_progress(
        &self,
        candidate_peer_ids: &[Uuid],
        manifest_path: &Path,
        on_range_completed: Arc<dyn Fn(u64, u64, u64) + Send + Sync>,
    ) -> Result<TransferResult, TransferError> {
        let (_cancel_tx, cancel_rx) = watch::channel(false);
        self.resume_download_with_progress_and_cancel(candidate_peer_ids, manifest_path, on_range_completed, Arc::new(|_| {}), Arc::new(|_| {}), cancel_rx).await
    }

    pub async fn resume_download_with_progress_and_cancel(
        &self,
        candidate_peer_ids: &[Uuid],
        manifest_path: &Path,
        on_range_completed: Arc<dyn Fn(u64, u64, u64) + Send + Sync>,
        on_sources_selected: Arc<dyn Fn(Vec<Uuid>) + Send + Sync>,
        on_target_selected: Arc<dyn Fn(String) + Send + Sync>,
        mut cancellation: watch::Receiver<bool>,
    ) -> Result<TransferResult, TransferError> {
        if candidate_peer_ids.is_empty() || candidate_peer_ids.len() > 16 {
            return Err(TransferError::new("INVALID_ARGUMENT", "Between 1 and 16 source peers are required."));
        }
        let manifest = ResumeManifestStore::load_and_verify(manifest_path)?;
        if manifest.chunk_bytes as u64 != DEFAULT_CHUNK_BYTES as u64 {
            return Err(TransferError::new("RESUME_METADATA_INVALID", "This transfer uses an unsupported range size."));
        }
        if manifest.total_bytes > i64::MAX as u64 {
            return Err(TransferError::new("FILE_TOO_LARGE", "The source file exceeds the supported protocol size."));
        }

        let mut peers = candidate_peer_ids.to_vec();
        peers.sort_by_key(|peer| peer.to_string());
        peers.dedup();
        if *cancellation.borrow() {
            return Err(TransferError::new("TRANSFER_CANCELLED", "The resume operation was cancelled."));
        }
        let mut metadata_requests = JoinSet::new();
        for peer_id in peers {
            let peer = self.peer.clone();
            let file_name = manifest.file_name.clone();
            let task_id = manifest.task_id;
            let request_cancellation = cancellation.clone();
            metadata_requests.spawn(async move {
                let info = peer.request_file_info_for_transfer_with_cancel(
                    peer_id,
                    &file_name,
                    Some(task_id),
                    request_cancellation,
                ).await;
                (peer_id, info)
            });
        }
        let mut metadata_results = Vec::new();
        let mut cancelled = false;
        while !metadata_requests.is_empty() {
            tokio::select! {
                changed = cancellation.changed() => {
                    let _ = changed;
                    cancelled = true;
                    while let Some(result) = metadata_requests.join_next().await {
                        if let Ok(value) = result {
                            metadata_results.push(value);
                        }
                    }
                }
                result = metadata_requests.join_next() => {
                    if let Some(Ok(value)) = result {
                        metadata_results.push(value);
                    }
                }
            }
        }
        if cancelled || *cancellation.borrow() {
            return Err(TransferError::new("TRANSFER_CANCELLED", "The resume operation was cancelled."));
        }
        metadata_results.sort_by_key(|(peer_id, _)| peer_id.to_string());
        let mut matching = Vec::new();
        for (peer_id, info) in metadata_results {
            if let Ok(info) = info {
                if info.get("size").and_then(Value::as_u64) == Some(manifest.total_bytes)
                    && info.get("sha256").and_then(Value::as_str)
                        .is_some_and(|hash| hash.eq_ignore_ascii_case(&manifest.sha256)) {
                    matching.push(peer_id);
                }
            }
        }
        if matching.is_empty() {
            return Err(TransferError::new(
                "SOURCE_MISMATCH",
                "No connected peer has the same file size and SHA-256 as the saved download.",
            ));
        }
        on_sources_selected(matching.clone());

        if *cancellation.borrow() {
            return Err(TransferError::new("TRANSFER_CANCELLED", "The resume operation was cancelled."));
        }
        let directory = manifest_path.parent()
            .ok_or_else(|| TransferError::new("RESUME_METADATA_INVALID", "Resume directory is unavailable."))?;
        let destination = DestinationReservation::resume(
            directory,
            &manifest.target_file_name,
            manifest.total_bytes,
            &manifest.sha256,
        )?;
        let reserved_target_file_name = destination.target_path().file_name()
            .and_then(|name| name.to_str())
            .unwrap_or(&manifest.target_file_name)
            .to_owned();
        on_target_selected(reserved_target_file_name.clone());
        let completed_bytes = manifest.completed_bytes();
        if completed_bytes > 0 {
            on_range_completed(completed_bytes, manifest.total_bytes, manifest.completed_chunks());
        }
        let completed: Vec<usize> = manifest.chunk_hashes.iter().enumerate()
            .filter_map(|(index, hash)| hash.as_ref().map(|_| index))
            .collect();
        let mut scheduler = RangeScheduler::new(
            manifest.total_bytes,
            manifest.chunk_bytes as u64,
            &matching,
            completed,
        )?;
        let total_bytes = manifest.total_bytes;
        let file_name = manifest.file_name.clone();
        let target_file_name = reserved_target_file_name;
        let sha256 = manifest.sha256.clone();
        let task_id = manifest.task_id;
        let destination = Arc::new(Mutex::new(destination));
        let manifest = Arc::new(Mutex::new(manifest));
        let mut running = JoinSet::new();

        for range in scheduler.pending_ranges() {
            let service = self.clone();
            let progress = Arc::clone(&on_range_completed);
            let destination = Arc::clone(&destination);
            let manifest = Arc::clone(&manifest);
            let peers_for_range = rotate_peers(&matching, range.peer_id);
            let manifest_path = manifest_path.to_path_buf();
            let range_cancellation = cancellation.clone();
            running.spawn(async move {
                download_one_range(
                    service, task_id, range, peers_for_range, destination, manifest, manifest_path,
                    progress,
                    range_cancellation,
                ).await
            });
            if running.len() >= MAX_PARALLEL_RANGES {
                if *cancellation.borrow() {
                    drain_cancelled_workers(&mut running).await;
                    return Err(TransferError::new("TRANSFER_CANCELLED", "The download was cancelled or paused."));
                }
                tokio::select! {
                    changed = cancellation.changed() => {
                        let _ = changed;
                        drain_cancelled_workers(&mut running).await;
                        return Err(TransferError::new("TRANSFER_CANCELLED", "The download was cancelled or paused."));
                    }
                    result = collect_range_result(&mut running, &mut scheduler) => result?,
                }
            }
        }
        while !running.is_empty() {
            if *cancellation.borrow() {
                drain_cancelled_workers(&mut running).await;
                return Err(TransferError::new("TRANSFER_CANCELLED", "The download was cancelled or paused."));
            }
            tokio::select! {
                changed = cancellation.changed() => {
                    let _ = changed;
                    drain_cancelled_workers(&mut running).await;
                    return Err(TransferError::new("TRANSFER_CANCELLED", "The download was cancelled or paused."));
                }
                result = collect_range_result(&mut running, &mut scheduler) => result?,
            }
        }

        let destination = Arc::try_unwrap(destination)
            .map_err(|_| TransferError::new("TRANSFER_INTERNAL", "Download workers did not release the destination."))?
            .into_inner()
            .map_err(|_| TransferError::new("TRANSFER_INTERNAL", "Destination lock was poisoned."))?;
        if *cancellation.borrow() {
            return Err(TransferError::new("TRANSFER_CANCELLED", "The download was cancelled or paused."));
        }
        let target_path = destination.finalize_with_cancel_check(|| *cancellation.borrow())?;
        let target_file_name = target_path.file_name()
            .and_then(|name| name.to_str())
            .unwrap_or(&target_file_name)
            .to_owned();
        let _ = std::fs::remove_file(manifest_path);
        Ok(TransferResult {
            task_id,
            source_peer_ids: matching,
            file_name,
            target_file_name,
            target_path,
            total_bytes,
            sha256,
        })
    }

    /// Downloads a file from one or more connected peers that advertise the
    /// exact same size and SHA-256. Conflicting source groups are rejected.
    pub async fn download_from_peers(
        &self,
        candidate_peer_ids: &[Uuid],
        file_name: &str,
        destination_directory: &Path,
    ) -> Result<TransferResult, TransferError> {
        let (_cancel_tx, cancel_rx) = watch::channel(false);
        self.download_from_peers_with_task_id_and_cancel(
            Uuid::new_v4(), candidate_peer_ids, file_name, destination_directory,
            Arc::new(|_, _, _| {}), Arc::new(|_| {}), Arc::new(|_| {}), cancel_rx,
        ).await
    }

    pub async fn download_from_peers_with_task_id(
        &self,
        task_id: Uuid,
        candidate_peer_ids: &[Uuid],
        file_name: &str,
        destination_directory: &Path,
        on_range_completed: Arc<dyn Fn(u64, u64, u64) + Send + Sync>,
    ) -> Result<TransferResult, TransferError> {
        let (_cancel_tx, cancel_rx) = watch::channel(false);
        self.download_from_peers_with_task_id_and_cancel(
            task_id, candidate_peer_ids, file_name, destination_directory,
            on_range_completed, Arc::new(|_| {}), Arc::new(|_| {}), cancel_rx,
        ).await
    }

    pub async fn download_from_peers_with_task_id_and_cancel(
        &self,
        task_id: Uuid,
        candidate_peer_ids: &[Uuid],
        file_name: &str,
        destination_directory: &Path,
        on_range_completed: Arc<dyn Fn(u64, u64, u64) + Send + Sync>,
        on_sources_selected: Arc<dyn Fn(Vec<Uuid>) + Send + Sync>,
        on_target_selected: Arc<dyn Fn(String) + Send + Sync>,
        mut cancellation: watch::Receiver<bool>,
    ) -> Result<TransferResult, TransferError> {
        if candidate_peer_ids.is_empty() || candidate_peer_ids.len() > 16 || !safe_name(file_name) {
            return Err(TransferError::new(
                "INVALID_ARGUMENT",
                "A safe filename and between 1 and 16 source peers are required.",
            ));
        }

        let mut peers = candidate_peer_ids.to_vec();
        peers.sort_by_key(|peer| peer.to_string());
        peers.dedup();
        if peers.is_empty() {
            return Err(TransferError::new("INVALID_ARGUMENT", "At least one source peer is required."));
        }

        if *cancellation.borrow() {
            return Err(TransferError::new("TRANSFER_CANCELLED", "The download was cancelled or paused."));
        }

        // Request metadata concurrently, as the Java transfer executor does.
        // Each request has its own cancellation receiver so pause/cancel drains
        // pending requests instead of waiting for their network timeout.
        let mut metadata_requests = JoinSet::new();
        for peer_id in peers.iter().copied() {
            let peer = self.peer.clone();
            let requested_name = file_name.to_owned();
            let request_cancellation = cancellation.clone();
            metadata_requests.spawn(async move {
                let result = peer.request_file_info_for_transfer_with_cancel(
                    peer_id,
                    &requested_name,
                    Some(task_id),
                    request_cancellation,
                ).await;
                (peer_id, result)
            });
        }

        let mut metadata_results = Vec::with_capacity(peers.len());
        let mut cancelled = false;
        while !metadata_requests.is_empty() {
            tokio::select! {
                changed = cancellation.changed() => {
                    let _ = changed;
                    cancelled = true;
                    // Child requests observe the same watch update and remove
                    // their pending request IDs before these tasks are joined.
                    while let Some(result) = metadata_requests.join_next().await {
                        if let Ok(value) = result {
                            metadata_results.push(value);
                        }
                    }
                }
                result = metadata_requests.join_next() => {
                    if let Some(result) = result {
                        match result {
                            Ok(value) => metadata_results.push(value),
                            Err(error) => {
                                // Keep draining the remaining metadata requests.
                                let _ = error;
                            }
                        }
                    }
                }
            }
        }
        if cancelled || *cancellation.borrow() {
            return Err(TransferError::new("TRANSFER_CANCELLED", "The download was cancelled or paused."));
        }

        metadata_results.sort_by_key(|(peer_id, _)| peer_id.to_string());
        let mut groups: HashMap<(u64, String), Vec<Uuid>> = HashMap::new();
        let mut last_error = None;
        for (peer_id, info) in metadata_results {
            match info {
                Ok(info) => {
                    let size = info.get("size").and_then(Value::as_u64);
                    let sha256 = info.get("sha256").and_then(Value::as_str);
                    match (size, sha256) {
                        (Some(size), Some(hash)) if valid_sha256(hash) => {
                            groups.entry((size, hash.to_ascii_lowercase())).or_default().push(peer_id);
                        }
                        _ => last_error = Some(TransferError::new(
                            "INVALID_PEER_RESPONSE",
                            "A source returned invalid file size or SHA-256 metadata.",
                        )),
                    }
                }
                Err(error) => last_error = Some(peer_error(error)),
            }
        }

        let mut candidates: Vec<_> = groups.into_iter().collect();
        candidates.sort_by(|left, right| right.1.len().cmp(&left.1.len()));
        let Some(((total_bytes, sha256), source_peers)) = candidates.first().cloned() else {
            return Err(last_error.unwrap_or_else(|| TransferError::new(
                "FILE_NOT_FOUND",
                "No connected source provides the requested file.",
            )));
        };
        if total_bytes > i64::MAX as u64 {
            return Err(TransferError::new("FILE_TOO_LARGE", "The source file exceeds the supported protocol size."));
        }
        if candidates.get(1).is_some_and(|second| second.1.len() == source_peers.len()) {
            return Err(TransferError::new(
                "SOURCE_CONFLICT",
                "Connected peers disagree about the file and no source group has a clear majority.",
            ));
        }
        on_sources_selected(source_peers.clone());

        if *cancellation.borrow() {
            return Err(TransferError::new("TRANSFER_CANCELLED", "The download was cancelled or paused."));
        }
        let (target_file_name, destination) = reserve_unique_destination(
            destination_directory,
            file_name,
            total_bytes,
            &sha256,
        )?;
        on_target_selected(target_file_name.clone());
        let part_path = destination.part_path().to_path_buf();
        let manifest_path = ResumeManifestStore::manifest_path(&part_path);
        let manifest = match ResumeManifestStore::create(
            task_id,
            file_name,
            target_file_name.clone(),
            total_bytes,
            &sha256,
            DEFAULT_CHUNK_BYTES as u32,
        ) {
            Ok(manifest) => manifest,
            Err(error) => {
                let _ = destination.discard();
                return Err(error);
            }
        };
        if let Err(error) = ResumeManifestStore::save(&manifest_path, &manifest) {
            let _ = destination.discard();
            return Err(error);
        }

        let mut scheduler = RangeScheduler::new(
            total_bytes,
            DEFAULT_CHUNK_BYTES as u64,
            &source_peers,
            [],
        )?;
        let destination = Arc::new(Mutex::new(destination));
        let manifest = Arc::new(Mutex::new(manifest));
        let mut running = JoinSet::new();

        for range in scheduler.pending_ranges() {
            let service = self.clone();
            let progress = Arc::clone(&on_range_completed);
            let destination = Arc::clone(&destination);
            let manifest = Arc::clone(&manifest);
            let peers_for_range = rotate_peers(&source_peers, range.peer_id);
            let manifest_path = manifest_path.clone();
            let range_cancellation = cancellation.clone();
            running.spawn(async move {
                download_one_range(
                    service,
                    task_id,
                    range,
                    peers_for_range,
                    destination,
                    manifest,
                    manifest_path,
                    progress,
                    range_cancellation,
                ).await
            });

            if running.len() >= MAX_PARALLEL_RANGES {
                if *cancellation.borrow() {
                    drain_cancelled_workers(&mut running).await;
                    return Err(TransferError::new("TRANSFER_CANCELLED", "The download was cancelled or paused."));
                }
                tokio::select! {
                    changed = cancellation.changed() => {
                        let _ = changed;
                        drain_cancelled_workers(&mut running).await;
                        return Err(TransferError::new("TRANSFER_CANCELLED", "The download was cancelled or paused."));
                    }
                    result = collect_range_result(&mut running, &mut scheduler) => result?,
                }
            }
        }
        while !running.is_empty() {
            if *cancellation.borrow() {
                drain_cancelled_workers(&mut running).await;
                return Err(TransferError::new("TRANSFER_CANCELLED", "The download was cancelled or paused."));
            }
            tokio::select! {
                changed = cancellation.changed() => {
                    let _ = changed;
                    drain_cancelled_workers(&mut running).await;
                    return Err(TransferError::new("TRANSFER_CANCELLED", "The download was cancelled or paused."));
                }
                result = collect_range_result(&mut running, &mut scheduler) => result?,
            }
        }

        let destination = Arc::try_unwrap(destination)
            .map_err(|_| TransferError::new("TRANSFER_INTERNAL", "Download workers did not release the destination."))?
            .into_inner()
            .map_err(|_| TransferError::new("TRANSFER_INTERNAL", "Destination lock was poisoned."))?;
        if *cancellation.borrow() {
            return Err(TransferError::new("TRANSFER_CANCELLED", "The download was cancelled or paused."));
        }
        let target_path = destination.finalize_with_cancel_check(|| *cancellation.borrow())?;
        let target_file_name = target_path.file_name()
            .and_then(|name| name.to_str())
            .unwrap_or(&target_file_name)
            .to_owned();
        let _ = std::fs::remove_file(&manifest_path);

        Ok(TransferResult {
            task_id,
            source_peer_ids: source_peers.clone(),
            file_name: file_name.to_owned(),
            target_file_name,
            target_path,
            total_bytes,
            sha256,
        })
    }
}

async fn drain_cancelled_workers(running: &mut JoinSet<Result<usize, TransferError>>) {
    while running.join_next().await.is_some() {}
}

async fn collect_range_result(
    running: &mut JoinSet<Result<usize, TransferError>>,
    scheduler: &mut RangeScheduler,
) -> Result<(), TransferError> {
    let result = running.join_next().await
        .ok_or_else(|| TransferError::new("TRANSFER_INTERNAL", "No transfer worker was running."))?
        .map_err(|error| TransferError::with_cause("TRANSFER_WORKER_FAILED", "A transfer worker terminated unexpectedly.", error))??;
    scheduler.mark_completed(result)?;
    Ok(())
}

async fn download_one_range(
    service: TransferService,
    task_id: Uuid,
    range: super::TransferRange,
    peer_order: Vec<Uuid>,
    destination: Arc<Mutex<DestinationReservation>>,
    manifest: Arc<Mutex<ResumeManifest>>,
    manifest_path: PathBuf,
    on_range_completed: Arc<dyn Fn(u64, u64, u64) + Send + Sync>,
    cancellation: watch::Receiver<bool>,
) -> Result<usize, TransferError> {
    let mut last_error = None;
    for peer_id in peer_order {
        let mut bytes = Vec::with_capacity(range.length as usize);
        let (file_name, total_bytes, sha256) = {
            let state = manifest.lock().map_err(|_| TransferError::new("TRANSFER_INTERNAL", "Resume manifest lock was poisoned."))?;
            (state.file_name.clone(), state.total_bytes, state.sha256.clone())
        };
        let result = service.peer.download_file_range_for_transfer_with_cancel(
            peer_id,
            &file_name,
            total_bytes as i64,
            &sha256,
            range.offset as i64,
            range.length as i64,
            Some(task_id),
            cancellation.clone(),
            |chunk| {
                bytes.extend_from_slice(chunk);
                Ok(())
            },
        ).await;

        match result {
            Ok(()) if bytes.len() as u64 == range.length => {
                let hash = hex::encode(Sha256::digest(&bytes));
                {
                    let mut output = destination.lock()
                        .map_err(|_| TransferError::new("TRANSFER_INTERNAL", "Destination lock was poisoned."))?;
                    output.write_range(range.offset, &bytes)?;
                    output.sync()?;
                }
                {
                    let mut state = manifest.lock()
                        .map_err(|_| TransferError::new("TRANSFER_INTERNAL", "Resume manifest lock was poisoned."))?;
                    state.chunk_hashes[range.index] = Some(hash);
                    ResumeManifestStore::save(&manifest_path, &state)?;
                }
                on_range_completed(range.length, total_bytes, 1);
                return Ok(range.index);
            }
            Ok(()) => last_error = Some(TransferError::new(
                "RANGE_LENGTH_MISMATCH",
                "A source completed a range with an unexpected byte count.",
            )),
            Err(error) if error.code() == "TRANSFER_CANCELLED" => {
                return Err(TransferError::new("TRANSFER_CANCELLED", "The download was cancelled or paused."));
            }
            Err(error) if error.code() == "FILE_IO_ERROR" => {
                return Err(peer_error(error));
            }
            Err(error) => last_error = Some(peer_error(error)),
        }
    }
    Err(last_error.unwrap_or_else(|| TransferError::new(
        "PEER_NOT_CONNECTED",
        "No eligible source could provide the requested range.",
    )))
}


fn reserve_unique_destination(
    directory: &Path,
    original_name: &str,
    total_bytes: u64,
    sha256: &str,
) -> Result<(String, DestinationReservation), TransferError> {
    for suffix in 0..10_000 {
        let candidate = candidate_name(original_name, suffix);
        match DestinationReservation::create(directory, &candidate, total_bytes, sha256) {
            Ok(reservation) => return Ok((candidate, reservation)),
            Err(error) if error.code() == "DESTINATION_CONFLICT" => continue,
            Err(error) => return Err(error),
        }
    }
    Err(TransferError::new(
        "DESTINATION_NAME_EXHAUSTED",
        "Could not allocate a unique destination filename.",
    ))
}

fn candidate_name(original: &str, suffix: usize) -> String {
    if suffix == 0 {
        return original.to_owned();
    }
    match original.rfind('.') {
        Some(dot) if dot > 0 => format!("{} ({suffix}){}", &original[..dot], &original[dot..]),
        _ => format!("{original} ({suffix})"),
    }
}

fn rotate_peers(peers: &[Uuid], first: Uuid) -> Vec<Uuid> {
    let mut ordered = Vec::with_capacity(peers.len());
    ordered.push(first);
    ordered.extend(peers.iter().copied().filter(|peer| *peer != first));
    ordered
}

fn peer_error(error: PeerError) -> TransferError {
    TransferError::new(error.code(), error.to_string())
}

fn safe_name(name: &str) -> bool {
    !name.trim().is_empty()
        && name != "."
        && name != ".."
        && !name.contains("..")
        && !name.contains('/')
        && !name.contains('\\')
        && !name.chars().any(char::is_control)
        && name.encode_utf16().count() <= 255
}

fn valid_sha256(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}
