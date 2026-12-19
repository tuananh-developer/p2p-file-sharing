use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use tokio::sync::{broadcast, watch};
use tokio::task::{JoinHandle, JoinSet};
use uuid::Uuid;

use crate::model::{DownloadAccepted, ResumableDownloadSnapshot, TransferSnapshot, TransferStatus};

use super::{DEFAULT_CHUNK_BYTES, ResumeManifestStore, TransferError, TransferService};

const MAX_TASKS: usize = 64;
const EVENT_BUFFER: usize = 256;
const MAX_HISTORY: usize = 100;

#[derive(Clone, Debug, PartialEq, serde::Serialize)]
#[serde(tag = "type", content = "data", rename_all = "camelCase", rename_all_fields = "camelCase")]
pub enum TransferEvent {
    #[serde(rename = "transferStatusChanged")]
    StatusChanged(TransferSnapshot),
    #[serde(rename = "transferProgress")]
    Progress { task_id: Uuid, received_bytes: i64, total_bytes: i64, completed_chunks: i64, total_chunks: i64, percent: f64 },
    #[serde(rename = "activityLogged")]
    ActivityLogged { id: Uuid, timestamp: String, category: String, message: String, level: String },
}

struct ManagedTask {
    snapshot: TransferSnapshot,
    destination: PathBuf,
    handle: Option<JoinHandle<()>>,
    cancellation: watch::Sender<bool>,
    worker_running: Arc<AtomicBool>,
    events: broadcast::Sender<TransferEvent>,
    created_at: Instant,
}

/// Asynchronous lifecycle manager for Rust downloads.
///
/// Cancellation aborts active range workers and removes partial state. Pausing
/// aborts active workers but deliberately keeps the verified resume manifest
/// and partial file so the same task ID can be resumed later.
#[derive(Clone)]
pub struct TransferManager {
    service: TransferService,
    tasks: Arc<Mutex<HashMap<Uuid, ManagedTask>>>,
    closed: Arc<Mutex<bool>>,
    events: broadcast::Sender<TransferEvent>,
}

impl TransferManager {
    pub fn new(service: TransferService) -> Self {
        let (events, _) = broadcast::channel(EVENT_BUFFER);
        Self {
            service,
            tasks: Arc::new(Mutex::new(HashMap::new())),
            closed: Arc::new(Mutex::new(false)),
            events,
        }
    }

    /// Subscribe to transfer status, progress, and activity events.
    pub fn subscribe(&self) -> broadcast::Receiver<TransferEvent> {
        self.events.subscribe()
    }

    pub fn download(
        &self,
        peer_id: Uuid,
        file_name: &str,
        destination: &Path,
    ) -> Result<DownloadAccepted, TransferError> {
        self.start_download(&[peer_id], file_name, destination)
    }

    pub fn download_from_peers(
        &self,
        peer_ids: &[Uuid],
        file_name: &str,
        destination: &Path,
    ) -> Result<DownloadAccepted, TransferError> {
        self.start_download(peer_ids, file_name, destination)
    }

    pub fn start_download(
        &self,
        peer_ids: &[Uuid],
        file_name: &str,
        destination: &Path,
    ) -> Result<DownloadAccepted, TransferError> {
        self.ensure_can_start(peer_ids)?;
        if !safe_file_name(file_name) {
            return Err(TransferError::new("INVALID_FILE_NAME", "A safe file name is required."));
        }
        let destination = resolve_destination(destination)?;
        let target_file_name = available_target_file_name(&destination, file_name)?;
        let task_id = Uuid::new_v4();
        let snapshot = TransferSnapshot {
            task_id,
            peer_id: peer_ids[0],
            file_name: file_name.to_owned(),
            target_file_name: target_file_name.clone(),
            status: TransferStatus::Queued,
            received_bytes: 0,
            total_bytes: 0,
            detail: "Download queued.".to_owned(),
            source_peer_ids: peer_ids.to_vec(),
            total_chunks: 0,
            completed_chunks: 0,
        };
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let worker_running = Arc::new(AtomicBool::new(true));
        self.insert_task(snapshot.clone(), destination.to_path_buf(), cancel_tx.clone(), Arc::clone(&worker_running))?;

        let tasks = Arc::clone(&self.tasks);
        let service = self.service.clone();
        let peers = peer_ids.to_vec();
        let name = file_name.to_owned();
        let directory = destination.clone();
        let progress = progress_callback(Arc::clone(&tasks), task_id);
        let source_tasks = Arc::clone(&tasks);
        let source_update: Arc<dyn Fn(Vec<Uuid>) + Send + Sync> = Arc::new(move |source_ids| {
            if let Ok(mut registry) = source_tasks.lock() {
                if let Some(task) = registry.get_mut(&task_id) {
                    task.snapshot.source_peer_ids = source_ids;
                    let _ = task.events.send(TransferEvent::StatusChanged(task.snapshot.clone()));
                }
            }
        });
        let target_tasks = Arc::clone(&tasks);
        let target_update: Arc<dyn Fn(String) + Send + Sync> = Arc::new(move |selected_name| {
            if let Ok(mut registry) = target_tasks.lock() {
                if let Some(task) = registry.get_mut(&task_id) {
                    task.snapshot.target_file_name = selected_name;
                    let _ = task.events.send(TransferEvent::StatusChanged(task.snapshot.clone()));
                }
            }
        });
        let handle = tokio::spawn(async move {
            let _worker_guard = WorkerRunningGuard(worker_running);
            set_status(&tasks, task_id, TransferStatus::Connecting, "Checking source metadata.");
            match service.download_from_peers_with_task_id_and_cancel(
                task_id, &peers, &name, &directory, progress, source_update, target_update, cancel_rx,
            ).await {
                Ok(result) => {
                    update_finished(&tasks, task_id, result.total_bytes, result.total_bytes,
                        result.target_file_name, result.source_peer_ids.clone(), TransferStatus::Completed,
                        "Download completed and SHA-256 verified.");
                    notify_remote_status_for_candidates(
                        service.clone(),
                        &peers,
                        task_id,
                        &name,
                        &result.source_peer_ids,
                        "COMPLETED",
                        "Download completed and SHA-256 verified.",
                    ).await;
                }
                Err(error) => {
                    set_stopped_or_failed(&tasks, task_id, &error);
                    let status = task_status(&tasks, task_id);
                    let selected = task_source_peers(&tasks, task_id);
                    notify_remote_status_for_candidates(
                        service.clone(),
                        &peers,
                        task_id,
                        &name,
                        &selected,
                        status_name(status),
                        &error.to_string(),
                    ).await;
                }
            }
        });
        self.set_handle(task_id, handle)?;
        self.prune_history()?;
        Ok(DownloadAccepted {
            task_id,
            target_file_name,
            status: TransferStatus::Queued,
        })
    }

    /// Finds a validated resume manifest by task ID in the selected directory
    /// and queues it using the same task identity.
    pub fn resume(
        &self,
        task_id: Uuid,
        peer_ids: &[Uuid],
        directory: &Path,
    ) -> Result<DownloadAccepted, TransferError> {
        if peer_ids.is_empty() || peer_ids.len() > 16 {
            return Err(TransferError::new("INVALID_ARGUMENT", "Between 1 and 16 candidate peers are required."));
        }
        let metadata = std::fs::symlink_metadata(directory)
            .map_err(|error| TransferError::with_cause("INVALID_DESTINATION", "The resume directory is unavailable.", error))?;
        if metadata.file_type().is_symlink() || !metadata.is_dir() {
            return Err(TransferError::new("INVALID_DESTINATION", "The resume path must be a real directory."));
        }
        for entry in std::fs::read_dir(directory)
            .map_err(|error| TransferError::with_cause("RESUME_SCAN_FAILED", "Could not scan for resumable downloads.", error))? {
            let entry = entry.map_err(|error| TransferError::with_cause("RESUME_SCAN_FAILED", "Could not inspect a resume entry.", error))?;
            if !entry.file_name().to_string_lossy().ends_with(".part.resume") { continue; }
            if let Ok(manifest) = ResumeManifestStore::load_and_verify(&entry.path()) {
                if manifest.task_id == task_id {
                    return self.start_resume(peer_ids, &entry.path());
                }
            }
        }
        Err(TransferError::new("RESUME_NOT_FOUND", "No valid interrupted download with this task ID exists in the selected folder."))
    }

    pub fn start_resume(
        &self,
        peer_ids: &[Uuid],
        manifest_path: &Path,
    ) -> Result<DownloadAccepted, TransferError> {
        self.ensure_can_start(peer_ids)?;
        let manifest = ResumeManifestStore::load_and_verify(manifest_path)?;
        let task_id = manifest.task_id;
        {
            let tasks = self.tasks.lock().map_err(|_| internal_error("Task registry lock was poisoned."))?;
            if tasks.get(&task_id).is_some_and(task_is_running) {
                return Err(TransferError::new("TASK_ALREADY_ACTIVE", "This download is already active."));
            }
        }
        let destination = manifest_path.parent()
            .ok_or_else(|| TransferError::new("INVALID_DESTINATION", "Resume directory is unavailable."))?
            .to_path_buf();
        let resumed_target_name = available_resume_target_file_name(&destination, &manifest.target_file_name)?;
        let snapshot = TransferSnapshot {
            task_id,
            peer_id: peer_ids[0],
            file_name: manifest.file_name.clone(),
            target_file_name: resumed_target_name.clone(),
            status: TransferStatus::Queued,
            received_bytes: 0,
            total_bytes: manifest.total_bytes as i64,
            detail: "Resume queued; validating source metadata.".to_owned(),
            source_peer_ids: peer_ids.to_vec(),
            total_chunks: manifest.total_chunks() as i64,
            completed_chunks: 0,
        };
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let worker_running = Arc::new(AtomicBool::new(true));
        self.insert_or_replace_task(snapshot, destination, cancel_tx.clone(), Arc::clone(&worker_running))?;
        let tasks = Arc::clone(&self.tasks);
        let service = self.service.clone();
        let peers = peer_ids.to_vec();
        let file_name = manifest.file_name.clone();
        let path = manifest_path.to_path_buf();
        let progress = progress_callback(Arc::clone(&tasks), task_id);
        let source_tasks = Arc::clone(&tasks);
        let source_update: Arc<dyn Fn(Vec<Uuid>) + Send + Sync> = Arc::new(move |source_ids| {
            if let Ok(mut registry) = source_tasks.lock() {
                if let Some(task) = registry.get_mut(&task_id) {
                    task.snapshot.source_peer_ids = source_ids;
                    let _ = task.events.send(TransferEvent::StatusChanged(task.snapshot.clone()));
                }
            }
        });
        let target_tasks = Arc::clone(&tasks);
        let target_update: Arc<dyn Fn(String) + Send + Sync> = Arc::new(move |selected_name| {
            if let Ok(mut registry) = target_tasks.lock() {
                if let Some(task) = registry.get_mut(&task_id) {
                    task.snapshot.target_file_name = selected_name;
                    let _ = task.events.send(TransferEvent::StatusChanged(task.snapshot.clone()));
                }
            }
        });
        let handle = tokio::spawn(async move {
            let _worker_guard = WorkerRunningGuard(worker_running);
            set_status(&tasks, task_id, TransferStatus::Connecting, "Revalidating source metadata.");
            match service.resume_download_with_progress_and_cancel(&peers, &path, progress, source_update, target_update, cancel_rx).await {
                Ok(result) => {
                    update_finished(&tasks, task_id, result.total_bytes, result.total_bytes,
                        result.target_file_name, result.source_peer_ids.clone(), TransferStatus::Completed,
                        "Resumed download completed and SHA-256 verified.");
                    notify_remote_status_for_candidates(
                        service.clone(),
                        &peers,
                        task_id,
                        &result.file_name,
                        &result.source_peer_ids,
                        "COMPLETED",
                        "Resumed download completed and SHA-256 verified.",
                    ).await;
                }
                Err(error) => {
                    set_stopped_or_failed(&tasks, task_id, &error);
                    let status = task_status(&tasks, task_id);
                    let selected = task_source_peers(&tasks, task_id);
                    notify_remote_status_for_candidates(
                        service.clone(),
                        &peers,
                        task_id,
                        &file_name,
                        &selected,
                        status_name(status),
                        &error.to_string(),
                    ).await;
                }
            }
        });
        self.set_handle(task_id, handle)?;
        self.prune_history()?;
        Ok(DownloadAccepted {
            task_id,
            target_file_name: resumed_target_name,
            status: TransferStatus::Queued,
        })
    }

    pub fn list_transfers(&self) -> Result<Vec<TransferSnapshot>, TransferError> {
        let tasks = self.tasks.lock().map_err(|_| internal_error("Task registry lock was poisoned."))?;
        let mut snapshots: Vec<_> = tasks.values().map(|task| task.snapshot.clone()).collect();
        snapshots.sort_by_key(|snapshot| snapshot.task_id);
        Ok(snapshots)
    }

    pub fn list_resumable_downloads(
        &self,
        directory: &Path,
    ) -> Result<Vec<ResumableDownloadSnapshot>, TransferError> {
        let manifests = TransferService::list_resumable_downloads(directory)?;
        let tasks = self.tasks.lock().map_err(|_| internal_error("Task registry lock was poisoned."))?;
        Ok(manifests.into_iter().filter_map(|manifest| {
            if tasks.get(&manifest.task_id)
                .is_some_and(task_is_running) {
                return None;
            }
            let completed_bytes = manifest.completed_bytes();
            Some(ResumableDownloadSnapshot {
                task_id: manifest.task_id,
                file_name: manifest.file_name.clone(),
                target_file_name: manifest.target_file_name.clone(),
                total_bytes: manifest.total_bytes as i64,
                received_bytes: completed_bytes as i64,
                total_chunks: manifest.total_chunks() as i64,
                completed_chunks: manifest.completed_chunks() as i64,
            })
        }).collect())
    }

    pub async fn cancel(&self, task_id: Uuid) -> Result<TransferSnapshot, TransferError> {
        let (handle, cancellation, worker_running) = {
            let mut tasks = self.tasks.lock().map_err(|_| internal_error("Task registry lock was poisoned."))?;
            let task = tasks.get_mut(&task_id)
                .ok_or_else(|| TransferError::new("UNKNOWN_TASK", "No transfer task exists with this ID."))?;
            if task.snapshot.status.is_terminal() {
                return Err(TransferError::new("TASK_ALREADY_FINISHED", "The transfer task has already finished."));
            }
            task.snapshot.detail = "Cancellation requested.".to_owned();
            let _ = task.events.send(TransferEvent::StatusChanged(task.snapshot.clone()));
            (task.handle.take(), task.cancellation.clone(), Arc::clone(&task.worker_running))
        };
        let _ = cancellation.send(true);
        if let Some(handle) = handle {
            let _ = handle.await;
        } else {
            while worker_running.load(Ordering::Acquire) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
        let current = self.snapshot(task_id)?;
        if current.status != TransferStatus::Completed && current.status != TransferStatus::Paused {
            if !current.status.is_terminal() {
                set_status(&self.tasks, task_id, TransferStatus::Cancelled, "Cancelled by user.");
            }
            self.cleanup_task_files(task_id)?;
        }
        self.snapshot(task_id)
    }

    pub async fn cancel_all_and_await(&self, timeout: Duration) -> Result<bool, TransferError> {
        let (task_ids, pending) = {
            let mut tasks = self.tasks.lock().map_err(|_| internal_error("Task registry lock was poisoned."))?;
            let mut ids = Vec::new();
            let mut pending = Vec::new();
            for (id, task) in tasks.iter_mut() {
                if !task_is_running(task) { continue; }
                ids.push(*id);
                if !task.snapshot.status.is_terminal() {
                    task.snapshot.detail = "Cancellation requested because the local peer is stopping.".to_owned();
                    let _ = task.events.send(TransferEvent::StatusChanged(task.snapshot.clone()));
                }
                pending.push((*id, task.handle.take(), task.cancellation.clone(), Arc::clone(&task.worker_running)));
            }
            (ids, pending)
        };
        for (_, _, cancellation, _) in &pending {
            let _ = cancellation.send(true);
        }

        let deadline = Instant::now() + timeout;
        for (_, handle, _, worker_running) in pending {
            if let Some(handle) = handle {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() || tokio::time::timeout(remaining, handle).await.is_err() {
                    return Ok(false);
                }
            }
            if !wait_for_worker(worker_running, deadline).await {
                return Ok(false);
            }
        }
        for task_id in task_ids {
            let current = self.snapshot(task_id)?;
            if current.status != TransferStatus::Completed && current.status != TransferStatus::Paused {
                if !current.status.is_terminal() {
                    set_status(&self.tasks, task_id, TransferStatus::Cancelled, "Cancelled because the local peer is stopping.");
                }
                self.cleanup_task_files(task_id)?;
            }
        }
        Ok(self.active_task_ids()?.is_empty())
    }

    pub async fn pause_all_and_await(&self, timeout: Duration) -> Result<bool, TransferError> {
        let (handles, task_ids) = {
            let mut tasks = self.tasks.lock().map_err(|_| internal_error("Task registry lock was poisoned."))?;
            let mut ids = Vec::new();
            let handles = tasks.iter_mut().filter_map(|(id, task)| {
                if !task_is_running(task) {
                    return None;
                }
                ids.push(*id);
                if !task.snapshot.status.is_terminal() {
                    task.snapshot.status = TransferStatus::Paused;
                    task.snapshot.detail = "Paused; verified ranges are available to resume.".to_owned();
                    let _ = task.events.send(TransferEvent::StatusChanged(task.snapshot.clone()));
                }
                Some((task.cancellation.clone(), task.handle.take(), Arc::clone(&task.worker_running)))
            }).collect::<Vec<_>>();
            (handles, ids)
        };
        for (cancellation, _, _) in &handles {
            let _ = cancellation.send(true);
        }
        let deadline = Instant::now() + timeout;
        for (_, handle, worker_running) in handles {
            if let Some(handle) = handle {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() || tokio::time::timeout(remaining, handle).await.is_err() {
                    return Ok(false);
                }
            }
            if !wait_for_worker(worker_running, deadline).await {
                return Ok(false);
            }
        }
        for task_id in task_ids {
            if self.snapshot(task_id)?.status == TransferStatus::Paused
                && !self.has_valid_manifest(task_id)? {
                set_status(&self.tasks, task_id, TransferStatus::Cancelled,
                    "Stopped before resumable metadata was saved.");
                self.cleanup_task_files(task_id)?;
            }
        }
        Ok(true)
    }

    pub fn prune_history(&self) -> Result<(), TransferError> {
        let mut tasks = self.tasks.lock().map_err(|_| internal_error("Task registry lock was poisoned."))?;
        if tasks.len() <= MAX_HISTORY {
            return Ok(());
        }
        let mut finished: Vec<_> = tasks.iter()
            .filter(|(_, task)| !task_is_running(task))
            .map(|(id, task)| (*id, task.created_at))
            .collect();
        finished.sort_by_key(|(_, created)| *created);
        for (id, _) in finished {
            if tasks.len() <= MAX_HISTORY { break; }
            tasks.remove(&id);
        }
        Ok(())
    }

    /// Mirrors Java AutoCloseable.close(): reject new work, pause active
    /// downloads, and wait up to five seconds for workers to persist resume state.
    pub async fn close(&self) -> Result<bool, TransferError> {
        *self.closed.lock().map_err(|_| internal_error("Transfer manager state lock was poisoned."))? = true;
        self.pause_all_and_await(Duration::from_secs(5)).await
    }

    pub async fn shutdown(&self, timeout: Duration) -> Result<bool, TransferError> {
        *self.closed.lock().map_err(|_| internal_error("Transfer manager state lock was poisoned."))? = true;
        self.pause_all_and_await(timeout).await
    }

    fn ensure_can_start(&self, peer_ids: &[Uuid]) -> Result<(), TransferError> {
        if *self.closed.lock().map_err(|_| internal_error("Transfer manager state lock was poisoned."))? {
            return Err(TransferError::new("PEER_NOT_RUNNING", "The transfer service is shutting down."));
        }
        if peer_ids.is_empty() || peer_ids.len() > 16 {
            return Err(TransferError::new("INVALID_ARGUMENT", "Between 1 and 16 candidate peers are required."));
        }
        let tasks = self.tasks.lock().map_err(|_| internal_error("Task registry lock was poisoned."))?;
        if tasks.values().filter(|task| task_is_running(task)).count() >= MAX_TASKS {
            return Err(TransferError::new("TRANSFER_LIMIT_REACHED", "Too many active transfer tasks."));
        }
        Ok(())
    }

    fn insert_task(&self, snapshot: TransferSnapshot, destination: PathBuf, cancellation: watch::Sender<bool>, worker_running: Arc<AtomicBool>) -> Result<(), TransferError> {
        let mut tasks = self.tasks.lock().map_err(|_| internal_error("Task registry lock was poisoned."))?;
        if tasks.values().filter(|task| task_is_running(task)).count() >= MAX_TASKS {
            return Err(TransferError::new("TRANSFER_LIMIT_REACHED", "Too many active transfer tasks."));
        }
        tasks.insert(snapshot.task_id, ManagedTask { snapshot: snapshot.clone(), destination, handle: None, cancellation, worker_running, events: self.events.clone(), created_at: Instant::now() });
        let _ = self.events.send(TransferEvent::StatusChanged(snapshot.clone()));
        let _ = self.events.send(activity_event(
            format!("Download queued: {}", snapshot.target_file_name),
            "INFO",
        ));
        Ok(())
    }

    fn insert_or_replace_task(&self, snapshot: TransferSnapshot, destination: PathBuf, cancellation: watch::Sender<bool>, worker_running: Arc<AtomicBool>) -> Result<(), TransferError> {
        let mut tasks = self.tasks.lock().map_err(|_| internal_error("Task registry lock was poisoned."))?;
        let replacing_active = tasks.get(&snapshot.task_id)
            .is_some_and(task_is_running);
        let active_count = tasks.values().filter(|task| task_is_running(task)).count();
        if !replacing_active && active_count >= MAX_TASKS {
            return Err(TransferError::new("TRANSFER_LIMIT_REACHED", "Too many active transfer tasks."));
        }
        tasks.insert(snapshot.task_id, ManagedTask { snapshot: snapshot.clone(), destination, handle: None, cancellation, worker_running, events: self.events.clone(), created_at: Instant::now() });
        let _ = self.events.send(TransferEvent::StatusChanged(snapshot.clone()));
        let _ = self.events.send(activity_event(
            format!("Resuming download: {}", snapshot.target_file_name),
            "INFO",
        ));
        Ok(())
    }

    fn set_handle(&self, task_id: Uuid, handle: JoinHandle<()>) -> Result<(), TransferError> {
        let mut tasks = self.tasks.lock().map_err(|_| internal_error("Task registry lock was poisoned."))?;
        let task = tasks.get_mut(&task_id).ok_or_else(|| internal_error("Queued task disappeared."))?;
        task.handle = Some(handle);
        Ok(())
    }

    fn snapshot(&self, task_id: Uuid) -> Result<TransferSnapshot, TransferError> {
        let tasks = self.tasks.lock().map_err(|_| internal_error("Task registry lock was poisoned."))?;
        tasks.get(&task_id).map(|task| task.snapshot.clone())
            .ok_or_else(|| TransferError::new("UNKNOWN_TASK", "No transfer task exists with this ID."))
    }

    fn active_task_ids(&self) -> Result<Vec<Uuid>, TransferError> {
        let tasks = self.tasks.lock().map_err(|_| internal_error("Task registry lock was poisoned."))?;
        Ok(tasks.iter().filter(|(_, task)| task_is_running(task)).map(|(id, _)| *id).collect())
    }

    fn has_valid_manifest(&self, task_id: Uuid) -> Result<bool, TransferError> {
        let directory = {
            let tasks = self.tasks.lock().map_err(|_| internal_error("Task registry lock was poisoned."))?;
            tasks.get(&task_id).map(|task| task.destination.clone())
                .ok_or_else(|| TransferError::new("UNKNOWN_TASK", "No transfer task exists with this ID."))?
        };
        for entry in std::fs::read_dir(directory)
            .map_err(|error| TransferError::with_cause("FILE_IO_ERROR", "Could not inspect paused transfer files.", error))? {
            let entry = entry.map_err(|error| TransferError::with_cause("FILE_IO_ERROR", "Could not inspect a transfer file.", error))?;
            if !entry.file_name().to_string_lossy().ends_with(".part.resume") { continue; }
            if let Ok(manifest) = ResumeManifestStore::load_and_verify(&entry.path()) {
                if manifest.task_id == task_id { return Ok(true); }
            }
        }
        Ok(false)
    }

    fn cleanup_task_files(&self, task_id: Uuid) -> Result<(), TransferError> {
        let directory = {
            let tasks = self.tasks.lock().map_err(|_| internal_error("Task registry lock was poisoned."))?;
            tasks.get(&task_id).map(|task| task.destination.clone())
                .ok_or_else(|| TransferError::new("UNKNOWN_TASK", "No transfer task exists with this ID."))?
        };
        let manifests = std::fs::read_dir(&directory)
            .map_err(|error| TransferError::with_cause("FILE_IO_ERROR", "Could not inspect cancelled transfer files.", error))?;
        for entry in manifests {
            let entry = entry.map_err(|error| TransferError::with_cause("FILE_IO_ERROR", "Could not inspect a transfer file.", error))?;
            if !entry.file_name().to_string_lossy().ends_with(".part.resume") { continue; }
            let manifest_path = entry.path();
            if ResumeManifestStore::task_id_from_file(&manifest_path).is_ok_and(|owner| owner == task_id) {
                let part = ResumeManifestStore::part_path_for(&manifest_path)?;
                let target_name = entry.file_name().to_string_lossy()
                    .strip_suffix(".part.resume").unwrap_or_default().to_owned();
                let reservation = directory.join(format!(".{target_name}.reserve"));
                // These are exact task-owned paths derived from the manifest
                // filename. remove_file unlinks symlinks rather than following them.
                let _ = std::fs::remove_file(part);
                let _ = std::fs::remove_file(manifest_path);
                let _ = std::fs::remove_file(reservation);
            }
        }
        Ok(())
    }
}


fn task_source_peers(tasks: &Arc<Mutex<HashMap<Uuid, ManagedTask>>>, task_id: Uuid) -> Vec<Uuid> {
    tasks.lock().ok()
        .and_then(|registry| registry.get(&task_id).map(|task| task.snapshot.source_peer_ids.clone()))
        .unwrap_or_default()
}

fn task_status(tasks: &Arc<Mutex<HashMap<Uuid, ManagedTask>>>, task_id: Uuid) -> TransferStatus {
    tasks.lock().ok()
        .and_then(|registry| registry.get(&task_id).map(|task| task.snapshot.status))
        .unwrap_or(TransferStatus::Failed)
}

fn status_name(status: TransferStatus) -> &'static str {
    match status {
        TransferStatus::Queued => "QUEUED",
        TransferStatus::Connecting => "CONNECTING",
        TransferStatus::Transferring => "TRANSFERRING",
        TransferStatus::Verifying => "VERIFYING",
        TransferStatus::Completed => "COMPLETED",
        TransferStatus::Failed => "FAILED",
        TransferStatus::Cancelled => "CANCELLED",
        TransferStatus::Paused => "PAUSED",
    }
}

fn progress_callback(
    tasks: Arc<Mutex<HashMap<Uuid, ManagedTask>>>,
    task_id: Uuid,
) -> Arc<dyn Fn(u64, u64, u64) + Send + Sync> {
    Arc::new(move |bytes, total_bytes, completed_chunks| {
        if let Ok(mut tasks) = tasks.lock() {
            if let Some(task) = tasks.get_mut(&task_id) {
                if task.snapshot.status.is_terminal() { return; }
                let previous_status = task.snapshot.status;
                task.snapshot.received_bytes = (task.snapshot.received_bytes as u64).saturating_add(bytes).min(total_bytes) as i64;
                task.snapshot.status = if total_bytes > 0 && task.snapshot.received_bytes as u64 >= total_bytes {
                    TransferStatus::Verifying
                } else {
                    TransferStatus::Transferring
                };
                task.snapshot.total_bytes = total_bytes as i64;
                task.snapshot.total_chunks = if total_bytes == 0 { 0 } else {
                    ((total_bytes + DEFAULT_CHUNK_BYTES as u64 - 1) / DEFAULT_CHUNK_BYTES as u64) as i64
                };
                task.snapshot.completed_chunks = task.snapshot.completed_chunks.saturating_add(completed_chunks as i64);
                task.snapshot.detail = "Receiving verified file ranges.".to_owned();
                let percent = if total_bytes == 0 { 100.0 } else { (task.snapshot.received_bytes as f64 * 100.0 / total_bytes as f64).min(100.0) };
                if previous_status != task.snapshot.status {
                    let _ = task.events.send(TransferEvent::StatusChanged(task.snapshot.clone()));
                }
                let _ = task.events.send(TransferEvent::Progress {
                    task_id, received_bytes: task.snapshot.received_bytes, total_bytes: total_bytes as i64,
                    completed_chunks: task.snapshot.completed_chunks, total_chunks: task.snapshot.total_chunks,
                    percent,
                });
            }
        }
    })
}


fn set_stopped_or_failed(
    tasks: &Arc<Mutex<HashMap<Uuid, ManagedTask>>>,
    task_id: Uuid,
    error: &TransferError,
) {
    let directory = tasks.lock().ok()
        .and_then(|registry| registry.get(&task_id).map(|task| task.destination.clone()));
    let resumable = directory.as_ref()
        .is_some_and(|directory| has_valid_manifest_in_directory(directory, task_id));
    let next_status = if error.code() == "TRANSFER_CANCELLED" {
        TransferStatus::Cancelled
    } else if [
        "INTEGRITY_CHECK_FAILED",
        "FILE_IO_ERROR",
        "TRANSFER_SIZE_MISMATCH",
        "FILE_SIZE_MISMATCH",
        "FILE_HASH_MISMATCH",
    ].contains(&error.code()) || !resumable {
        TransferStatus::Failed
    } else {
        TransferStatus::Paused
    };

    if let Ok(mut registry) = tasks.lock() {
        if let Some(task) = registry.get_mut(&task_id) {
            if task.snapshot.status == TransferStatus::Paused && error.code() == "TRANSFER_CANCELLED" {
                return;
            }
            if task.snapshot.status.is_terminal()
                && !(task.snapshot.status == TransferStatus::Paused && next_status == TransferStatus::Failed) {
                return;
            }
            task.snapshot.status = next_status;
            task.snapshot.detail = error.to_string();
            let _ = task.events.send(TransferEvent::StatusChanged(task.snapshot.clone()));
            let level = if matches!(next_status, TransferStatus::Cancelled | TransferStatus::Paused) { "WARN" } else { "ERROR" };
            let message = if next_status == TransferStatus::Paused {
                format!("Download paused: {}", task.snapshot.target_file_name)
            } else {
                format!("Transfer stopped: {}", task.snapshot.target_file_name)
            };
            let _ = task.events.send(activity_event(message, level));
        }
    }
    if next_status == TransferStatus::Failed {
        if let Some(directory) = directory {
            cleanup_manifest_for_task(&directory, task_id);
        }
    }
}


fn has_valid_manifest_in_directory(directory: &Path, task_id: Uuid) -> bool {
    let Ok(entries) = std::fs::read_dir(directory) else { return false; };
    entries.filter_map(Result::ok).any(|entry| {
        if !entry.file_name().to_string_lossy().ends_with(".part.resume") { return false; }
        ResumeManifestStore::load_and_verify(&entry.path())
            .is_ok_and(|manifest| manifest.task_id == task_id)
    })
}

fn cleanup_manifest_for_task(directory: &Path, task_id: Uuid) {
    let Ok(entries) = std::fs::read_dir(directory) else { return; };
    for entry in entries.filter_map(Result::ok) {
        if !entry.file_name().to_string_lossy().ends_with(".part.resume") { continue; }
        let manifest_path = entry.path();
        if ResumeManifestStore::task_id_from_file(&manifest_path).is_ok_and(|owner| owner == task_id) {
            if let Ok(part) = ResumeManifestStore::part_path_for(&manifest_path) {
                let _ = std::fs::remove_file(part);
            }
            let target_name = entry.file_name().to_string_lossy()
                .strip_suffix(".part.resume").unwrap_or_default().to_owned();
            let _ = std::fs::remove_file(manifest_path);
            let _ = std::fs::remove_file(directory.join(format!(".{target_name}.reserve")));
            break;
        }
    }
}

fn set_status(
    tasks: &Arc<Mutex<HashMap<Uuid, ManagedTask>>>,
    task_id: Uuid,
    status: TransferStatus,
    detail: &str,
) {
    if let Ok(mut tasks) = tasks.lock() {
        if let Some(task) = tasks.get_mut(&task_id) {
            if task.snapshot.status.is_terminal()
                && !(task.snapshot.status == TransferStatus::Paused && status == TransferStatus::Cancelled) {
                return;
            }
            task.snapshot.status = status;
            task.snapshot.detail = detail.to_owned();
            let _ = task.events.send(TransferEvent::StatusChanged(task.snapshot.clone()));
        }
    }
}

fn update_finished(
    tasks: &Arc<Mutex<HashMap<Uuid, ManagedTask>>>,
    task_id: Uuid,
    received: u64,
    total: u64,
    target_name: String,
    source_peer_ids: Vec<Uuid>,
    status: TransferStatus,
    detail: &str,
) {
    if let Ok(mut tasks) = tasks.lock() {
        if let Some(task) = tasks.get_mut(&task_id) {
            if task.snapshot.status.is_terminal()
                && !(task.snapshot.status == TransferStatus::Paused && status == TransferStatus::Completed) {
                return;
            }
            task.snapshot.status = status;
            task.snapshot.received_bytes = received as i64;
            task.snapshot.total_bytes = total as i64;
            task.snapshot.target_file_name = target_name;
            task.snapshot.source_peer_ids = source_peer_ids;
            task.snapshot.detail = detail.to_owned();
            let _ = task.events.send(TransferEvent::StatusChanged(task.snapshot.clone()));
            let (message, level) = match status {
                TransferStatus::Completed => (format!("Download completed: {}", task.snapshot.target_file_name), "INFO"),
                TransferStatus::Cancelled => (format!("Download cancelled: {}", task.snapshot.target_file_name), "WARN"),
                TransferStatus::Paused => (format!("Download paused: {}", task.snapshot.target_file_name), "WARN"),
                TransferStatus::Failed => (format!("Download failed: {}", task.snapshot.target_file_name), "ERROR"),
                _ => return,
            };
            let _ = task.events.send(activity_event(message, level));
        }
    }
}

async fn notify_remote_status_for_candidates(
    service: TransferService,
    peer_ids: &[Uuid],
    task_id: Uuid,
    file_name: &str,
    selected_peer_ids: &[Uuid],
    selected_status: &str,
    selected_detail: &str,
) {
    let mut notifications = JoinSet::new();
    for peer_id in peer_ids.iter().copied() {
        let service = service.clone();
        let file_name = file_name.to_owned();
        let selected = selected_peer_ids.contains(&peer_id);
        let status = if selected { selected_status.to_owned() } else { "CANCELLED".to_owned() };
        let detail = if selected {
            selected_detail.to_owned()
        } else {
            "This peer was not selected as a source.".to_owned()
        };
        notifications.spawn(async move {
            let _ = service.notify_remote_transfer_status(peer_id, task_id, &file_name, &status, &detail).await;
        });
    }
    while notifications.join_next().await.is_some() {}
}

async fn wait_for_worker(worker_running: Arc<AtomicBool>, deadline: Instant) -> bool {
    while worker_running.load(Ordering::Acquire) {
        if Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    true
}

fn task_is_running(task: &ManagedTask) -> bool {
    !task.snapshot.status.is_terminal()
        || task.worker_running.load(Ordering::Acquire)
        || task.handle.as_ref().is_some_and(|handle| !handle.is_finished())
}

struct WorkerRunningGuard(Arc<AtomicBool>);

impl Drop for WorkerRunningGuard {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

fn activity_event(message: String, level: &str) -> TransferEvent {
    use time::format_description::well_known::Rfc3339;
    let timestamp = time::OffsetDateTime::now_utc()
        .format(&Rfc3339)
        .unwrap_or_default();
    TransferEvent::ActivityLogged {
        id: Uuid::new_v4(),
        timestamp,
        category: "TRANSFER".to_owned(),
        message,
        level: level.to_owned(),
    }
}

fn internal_error(message: &str) -> TransferError {
    TransferError::new("TRANSFER_INTERNAL", message)
}


#[cfg(test)]
mod tests {
    use super::*;

    fn snapshot(task_id: Uuid) -> TransferSnapshot {
        TransferSnapshot {
            task_id,
            peer_id: Uuid::new_v4(),
            file_name: "archive.bin".to_owned(),
            target_file_name: "archive.bin".to_owned(),
            status: TransferStatus::Queued,
            received_bytes: 0,
            total_bytes: 0,
            detail: "queued".to_owned(),
            source_peer_ids: Vec::new(),
            total_chunks: 0,
            completed_chunks: 0,
        }
    }

    #[test]
    fn progress_callback_tracks_bytes_and_chunks() {
        let task_id = Uuid::new_v4();
        let (events, _) = broadcast::channel(EVENT_BUFFER);
        let mut receiver = events.subscribe();
        let mut tasks = HashMap::new();
        tasks.insert(task_id, ManagedTask {
            snapshot: snapshot(task_id),
            destination: PathBuf::from("/tmp"),
            handle: None,
            cancellation: watch::channel(false).0,
            worker_running: Arc::new(AtomicBool::new(false)),
            events: events.clone(),
            created_at: Instant::now(),
        });
        let tasks = Arc::new(Mutex::new(tasks));
        let callback = progress_callback(Arc::clone(&tasks), task_id);
        callback(4 * 1024 * 1024, 10 * 1024 * 1024, 1);
        callback(2 * 1024 * 1024, 10 * 1024 * 1024, 1);
        let mut latest_percent = None;
        while let Ok(event) = receiver.try_recv() {
            if let TransferEvent::Progress { percent, .. } = event {
                latest_percent = Some(percent);
            }
        }
        assert_eq!(latest_percent, Some(60.0));
        let registry = tasks.lock().unwrap();
        let current = &registry.get(&task_id).unwrap().snapshot;
        assert_eq!(current.status, TransferStatus::Transferring);
        assert_eq!(current.received_bytes, 6 * 1024 * 1024);
        assert_eq!(current.total_bytes, 10 * 1024 * 1024);
        assert_eq!(current.completed_chunks, 2);
    }

    #[test]
    fn transfer_events_serialize_with_camel_case_payloads() {
        let event = TransferEvent::Progress {
            task_id: Uuid::new_v4(),
            received_bytes: 10,
            total_bytes: 20,
            completed_chunks: 1,
            total_chunks: 2,
            percent: 50.0,
        };
        let value = serde_json::to_value(event).unwrap();
        assert_eq!(value["type"], "transferProgress");
        assert_eq!(value["data"]["receivedBytes"], 10);
        assert_eq!(value["data"]["totalChunks"], 2);
        assert!(value["data"].get("received_bytes").is_none());

        let activity = serde_json::to_value(activity_event("Download queued: archive.bin".to_owned(), "INFO")).unwrap();
        assert_eq!(activity["type"], "activityLogged");
        assert_eq!(activity["data"]["category"], "TRANSFER");
        assert_eq!(activity["data"]["level"], "INFO");
        assert!(!activity["data"]["id"].as_str().unwrap().is_empty());
        assert!(!activity["data"]["timestamp"].as_str().unwrap().is_empty());
    }

    #[test]
    fn whole_file_hash_mismatch_is_failed_and_not_resumable() {
        use sha2::{Digest, Sha256};

        let directory = std::env::temp_dir().join(format!("p2p-transfer-integrity-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&directory).unwrap();
        let task_id = Uuid::new_v4();
        let part = directory.join("archive.bin.part");
        let manifest_path = ResumeManifestStore::manifest_path(&part);
        let bad_bytes = b"evil";
        std::fs::write(&part, bad_bytes).unwrap();
        let mut manifest = ResumeManifestStore::create(
            task_id,
            "archive.bin",
            "archive.bin",
            bad_bytes.len() as u64,
            hex::encode(Sha256::digest(b"good")),
            bad_bytes.len() as u32,
        ).unwrap();
        // The completed range is internally valid, but the whole-file digest
        // disagrees with the expected source digest.
        manifest.chunk_hashes[0] = Some(hex::encode(Sha256::digest(bad_bytes)));
        ResumeManifestStore::save(&manifest_path, &manifest).unwrap();

        let (events, _) = broadcast::channel(EVENT_BUFFER);
        let mut task_snapshot = snapshot(task_id);
        task_snapshot.status = TransferStatus::Verifying;
        let mut registry = HashMap::new();
        registry.insert(task_id, ManagedTask {
            snapshot: task_snapshot,
            destination: directory.clone(),
            handle: None,
            cancellation: watch::channel(false).0,
            worker_running: Arc::new(AtomicBool::new(false)),
            events,
            created_at: Instant::now(),
        });
        let tasks = Arc::new(Mutex::new(registry));

        set_stopped_or_failed(
            &tasks,
            task_id,
            &TransferError::new("FILE_HASH_MISMATCH", "Whole-file SHA-256 did not match."),
        );

        let current = tasks.lock().unwrap().get(&task_id).unwrap().snapshot.clone();
        assert_eq!(current.status, TransferStatus::Failed);
        assert!(!part.exists());
        assert!(!manifest_path.exists());
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn cleanup_removes_only_the_task_owned_partial_even_if_manifest_is_damaged() {
        let directory = std::env::temp_dir().join(format!("p2p-transfer-cleanup-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&directory).unwrap();
        let task_id = Uuid::new_v4();
        let other_task_id = Uuid::new_v4();

        let owned_part = directory.join("owned.bin.part");
        let owned_manifest = directory.join("owned.bin.part.resume");
        let owned_reservation = directory.join(".owned.bin.reserve");
        std::fs::write(&owned_part, b"partial owned bytes").unwrap();
        // The task ID is still parseable, but the version is invalid so a
        // normal resume validation must reject this manifest.
        std::fs::write(&owned_manifest, format!("taskId={task_id}\nversion=broken\n")).unwrap();
        std::fs::write(&owned_reservation, b"lock").unwrap();

        let other_part = directory.join("other.bin.part");
        let other_manifest = directory.join("other.bin.part.resume");
        std::fs::write(&other_part, b"other task bytes").unwrap();
        std::fs::write(&other_manifest, format!("taskId={other_task_id}\nversion=broken\n")).unwrap();

        cleanup_manifest_for_task(&directory, task_id);

        assert!(!owned_part.exists());
        assert!(!owned_manifest.exists());
        assert!(!owned_reservation.exists());
        assert!(other_part.exists());
        assert!(other_manifest.exists());
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn terminal_task_stays_active_until_worker_guard_drops() {
        let task_id = Uuid::new_v4();
        let (events, _) = broadcast::channel(EVENT_BUFFER);
        let mut terminal = snapshot(task_id);
        terminal.status = TransferStatus::Completed;
        let running = Arc::new(AtomicBool::new(true));
        let task = ManagedTask {
            snapshot: terminal,
            destination: PathBuf::from("/tmp"),
            handle: None,
            cancellation: watch::channel(false).0,
            worker_running: Arc::clone(&running),
            events,
            created_at: Instant::now(),
        };
        assert!(task_is_running(&task));
        drop(WorkerRunningGuard(Arc::clone(&running)));
        assert!(!task_is_running(&task));
    }

    #[test]
    fn progress_callback_does_not_reopen_terminal_tasks() {
        let task_id = Uuid::new_v4();
        let mut terminal = snapshot(task_id);
        terminal.status = TransferStatus::Cancelled;
        let mut tasks = HashMap::new();
        tasks.insert(task_id, ManagedTask {
            snapshot: terminal,
            destination: PathBuf::from("/tmp"),
            handle: None,
            cancellation: watch::channel(false).0,
            worker_running: Arc::new(AtomicBool::new(false)),
            events: broadcast::channel(EVENT_BUFFER).0,
            created_at: Instant::now(),
        });
        let tasks = Arc::new(Mutex::new(tasks));
        let callback = progress_callback(Arc::clone(&tasks), task_id);
        callback(1024, 4096, 1);
        let registry = tasks.lock().unwrap();
        let current = &registry.get(&task_id).unwrap().snapshot;
        assert_eq!(current.status, TransferStatus::Cancelled);
        assert_eq!(current.received_bytes, 0);
    }
}


fn resolve_destination(directory: &Path) -> Result<PathBuf, TransferError> {
    let metadata = std::fs::metadata(directory)
        .map_err(|error| TransferError::with_cause("INVALID_DESTINATION", "The destination directory cannot be accessed.", error))?;
    if !metadata.is_dir() {
        return Err(TransferError::new("INVALID_DESTINATION", "The destination must be an existing directory."));
    }
    let canonical = std::fs::canonicalize(directory)
        .map_err(|error| TransferError::with_cause("INVALID_DESTINATION", "The destination directory cannot be accessed.", error))?;
    let permissions = std::fs::metadata(&canonical)
        .map_err(|error| TransferError::with_cause("INVALID_DESTINATION", "The destination directory cannot be accessed.", error))?
        .permissions();
    if permissions.readonly() {
        return Err(TransferError::new("PERMISSION_DENIED", "The destination directory is not writable."));
    }
    Ok(canonical)
}

fn available_target_file_name(directory: &Path, original: &str) -> Result<String, TransferError> {
    for suffix in 0..10_000 {
        let candidate = if suffix == 0 {
            original.to_owned()
        } else {
            match original.rfind('.') {
                Some(dot) if dot > 0 => format!("{} ({suffix}){}", &original[..dot], &original[dot..]),
                _ => format!("{original} ({suffix})"),
            }
        };
        let paths = [
            directory.join(&candidate),
            directory.join(format!("{candidate}.part")),
            directory.join(format!("{candidate}.part.resume")),
            directory.join(format!(".{candidate}.reserve")),
        ];
        let mut occupied = false;
        for path in paths {
            match std::fs::symlink_metadata(path) {
                Ok(_) => { occupied = true; break; }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(TransferError::with_cause(
                    "INVALID_DESTINATION",
                    "Could not inspect a candidate destination filename.",
                    error,
                )),
            }
        }
        if !occupied {
            return Ok(candidate);
        }
    }
    Err(TransferError::new("DESTINATION_NAME_EXHAUSTED", "Could not allocate a unique destination filename."))
}

fn available_resume_target_file_name(directory: &Path, original: &str) -> Result<String, TransferError> {
    for suffix in 0..10_000 {
        let candidate = if suffix == 0 {
            original.to_owned()
        } else {
            match original.rfind('.') {
                Some(dot) if dot > 0 => format!("{} ({suffix}){}", &original[..dot], &original[dot..]),
                _ => format!("{original} ({suffix})"),
            }
        };
        let mut paths = vec![
            directory.join(&candidate),
            directory.join(format!(".{candidate}.reserve")),
        ];
        // The original .part and manifest belong to the task being resumed;
        // alternate names must be completely unused.
        if suffix > 0 {
            paths.push(directory.join(format!("{candidate}.part")));
            paths.push(directory.join(format!("{candidate}.part.resume")));
        }
        let mut occupied = false;
        for path in paths {
            match std::fs::symlink_metadata(path) {
                Ok(_) => { occupied = true; break; }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(TransferError::with_cause(
                    "INVALID_DESTINATION",
                    "Could not inspect a candidate resume filename.",
                    error,
                )),
            }
        }
        if !occupied {
            return Ok(candidate);
        }
    }
    Err(TransferError::new("DESTINATION_NAME_EXHAUSTED", "Could not allocate a unique resume destination filename."))
}

fn safe_file_name(name: &str) -> bool {
    !name.trim().is_empty()
        && name != "."
        && name != ".."
        && !name.contains("..")
        && !name.contains('/')
        && !name.contains('\\')
        && !name.chars().any(char::is_control)
        && name.encode_utf16().count() <= 255
}
