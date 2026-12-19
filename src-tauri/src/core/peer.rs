use std::{
    collections::HashMap,
    fs,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    path::{Path, PathBuf},
    sync::{Arc, Mutex as StdMutex},
    time::{Duration, Instant},
};

use base64::{Engine, engine::general_purpose::STANDARD as BASE64};
use chrono::{SecondsFormat, Utc};
use if_addrs::{IfAddr, get_if_addrs};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadHalf, WriteHalf, split},
    net::{TcpListener, TcpStream},
    sync::{Mutex, RwLock, Semaphore, broadcast, mpsc, oneshot, watch},
    task::{JoinHandle, JoinSet},
    time::timeout,
};
use tokio_rustls::{TlsAcceptor, TlsConnector};
use uuid::Uuid;

use crate::core::{
    resume::{ResumableDownloadSnapshot, ResumableDownloadStore},
    protocol::{
        self, CLOSE_ACKNOWLEDGED, CLOSE_CONNECTION, FILE_CHUNK, FILE_END,
        PROTOCOL_VERSION, REQUEST, REQUEST_FILE,
        REQUEST_FILE_INFO, REQUEST_FILE_LIST, REQUEST_FILE_RANGE, RESPONSE, TRANSFER_STATUS,
    },
    shared_directory::SharedDirectoryService,
};

const DEFAULT_LISTENING_PORT: u16 = 37_611;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_ACTIVE_REQUESTS: usize = 8;
const MAX_FILE_CHUNK_BYTES: usize = 24 * 1024;
const MAX_FILE_RANGE_BYTES: u64 = 4 * 1024 * 1024;
const MAX_PARALLEL_FILE_RANGES: usize = 8;
const MAX_MULTI_SOURCE_PEERS: usize = 16;

trait AsyncPeerStream: AsyncRead + AsyncWrite {}
impl<T> AsyncPeerStream for T where T: AsyncRead + AsyncWrite {}

type BoxedPeerStream = Box<dyn AsyncPeerStream + Send + Unpin>;
type PeerReader = ReadHalf<BoxedPeerStream>;
type PeerWriter = WriteHalf<BoxedPeerStream>;

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PeerSnapshot {
    pub peer_id: String,
    pub status: String,
    pub bind_address: String,
    pub port: u16,
    pub addresses: Vec<String>,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct RemotePeerSnapshot {
    pub peer_id: String,
    pub host: String,
    pub port: u16,
    pub direction: String,
    pub status: String,
    pub connected_at: String,
    pub device_name: String,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct RemoteFileSearchResult {
    pub peer_id: String,
    pub host: String,
    pub port: u16,
    pub file_name: String,
    pub size: u64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerFileSearchResponse {
    pub results: Vec<RemoteFileSearchResult>,
    pub errors: Vec<PeerFileSearchError>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerFileSearchError {
    pub peer_id: String,
    pub code: String,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct DownloadedFileSnapshot {
    pub peer_id: String,
    pub file_name: String,
    pub path: String,
    pub size: u64,
    pub sha256: String,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct DownloadProgressSnapshot {
    pub task_id: String,
    pub peer_id: String,
    pub file_name: String,
    pub status: String,
    pub received_bytes: u64,
    pub total_bytes: u64,
    pub detail: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct UploadTransferSnapshot {
    pub transfer_id: String,
    pub peer_id: String,
    pub peer_name: String,
    pub peer_host: String,
    pub file_name: String,
    pub sent_bytes: u64,
    pub total_bytes: u64,
    pub status: String,
    pub detail: String,
    pub started_at: String,
    pub updated_at: String,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PersistedUploadHistory {
    version: u32,
    transfers: Vec<UploadTransferSnapshot>,
}

#[derive(Clone)]
struct UploadTransferHistory {
    path: Option<PathBuf>,
    transfers: Arc<StdMutex<HashMap<String, UploadTransferSnapshot>>>,
}

impl UploadTransferHistory {
    fn in_user_home() -> Self {
        let path = dirs::home_dir().map(|home| home.join(".p2p-file-sharing").join("upload-history.json"));
        Self::open(path)
    }

    fn open(path: Option<PathBuf>) -> Self {
        let mut transfers = HashMap::new();
        if let Some(path) = &path {
            let safe_history_file = fs::symlink_metadata(path)
                .ok()
                .filter(|metadata| metadata.is_file() && !metadata.file_type().is_symlink() && metadata.len() <= 4 * 1024 * 1024)
                .is_some();
            if safe_history_file {
                if let Ok(bytes) = fs::read(path) {
                    if let Ok(document) = serde_json::from_slice::<PersistedUploadHistory>(&bytes) {
                        if document.version == 1 {
                            for mut snapshot in document.transfers.into_iter().take(500) {
                                if Uuid::parse_str(&snapshot.peer_id).is_err()
                                    || snapshot.transfer_id.trim().is_empty()
                                    || snapshot.transfer_id.len() > 128
                                    || snapshot.file_name.trim().is_empty()
                                    || snapshot.file_name.len() > 255
                                    || !crate::core::shared_directory::is_safe_file_name(&snapshot.file_name)
                                    || snapshot.peer_name.len() > 64
                                    || snapshot.peer_host.len() > 255
                                    || snapshot.detail.len() > 2048
                                    || snapshot.started_at.len() > 64
                                    || snapshot.updated_at.len() > 64
                                    || !matches!(snapshot.status.as_str(), "TRANSFERRING" | "COMPLETED" | "FAILED" | "CANCELLED" | "PAUSED" | "INTERRUPTED")
                                {
                                    continue;
                                }
                                if snapshot.status == "TRANSFERRING" {
                                    snapshot.status = "INTERRUPTED".to_owned();
                                    snapshot.detail = "The previous application session ended before this upload completed.".to_owned();
                                    snapshot.updated_at = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
                                }
                                transfers.insert(upload_history_key(&snapshot.transfer_id, &snapshot.peer_id), snapshot);
                            }
                        }
                    }
                }
            }
        }
        let store = Self { path, transfers: Arc::new(StdMutex::new(transfers)) };
        store.persist_current();
        store
    }

    fn upsert(&self, snapshot: UploadTransferSnapshot) {
        let Ok(mut transfers) = self.transfers.lock() else { return; };
        transfers.insert(upload_history_key(&snapshot.transfer_id, &snapshot.peer_id), snapshot);
        if transfers.len() > 500 {
            let mut oldest = transfers.values().cloned().collect::<Vec<_>>();
            oldest.sort_by(|left, right| left.updated_at.cmp(&right.updated_at));
            let remove_count = transfers.len() - 500;
            for item in oldest.into_iter().take(remove_count) {
                transfers.remove(&upload_history_key(&item.transfer_id, &item.peer_id));
            }
        }
        let mut snapshots = transfers.values().cloned().collect::<Vec<_>>();
        snapshots.sort_by(|left, right| right.updated_at.cmp(&left.updated_at));
        drop(transfers);
        self.persist(&snapshots);
    }

    fn list(&self) -> Vec<UploadTransferSnapshot> {
        let Ok(transfers) = self.transfers.lock() else { return Vec::new(); };
        let mut snapshots = transfers.values().cloned().collect::<Vec<_>>();
        snapshots.sort_by(|left, right| right.updated_at.cmp(&left.updated_at));
        snapshots
    }

    fn persist_current(&self) {
        let snapshots = self.list();
        self.persist(&snapshots);
    }

    fn persist(&self, snapshots: &[UploadTransferSnapshot]) {
        let Some(path) = &self.path else { return; };
        let Some(parent) = path.parent() else { return; };
        if fs::create_dir_all(parent).is_err() { return; }
        let safe_parent = fs::symlink_metadata(parent)
            .ok()
            .filter(|metadata| metadata.is_dir() && !metadata.file_type().is_symlink())
            .is_some();
        if !safe_parent { return; }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if fs::set_permissions(parent, fs::Permissions::from_mode(0o700)).is_err() {
                return;
            }
        }
        let Ok(mut temporary) = tempfile::NamedTempFile::new_in(parent) else { return; };
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if temporary.as_file().set_permissions(fs::Permissions::from_mode(0o600)).is_err() {
                return;
            }
        }
        let document = PersistedUploadHistory { version: 1, transfers: snapshots.to_vec() };
        if serde_json::to_writer(temporary.as_file_mut(), &document).is_err()
            || temporary.as_file().sync_all().is_err()
        {
            return;
        }
        if temporary.persist(path).is_ok() {
            #[cfg(unix)]
            if let Ok(directory) = fs::File::open(parent) {
                let _ = directory.sync_all();
            }
        }
    }
}

fn upload_history_key(transfer_id: &str, peer_id: &str) -> String {
    format!("{}:{}", peer_id.to_ascii_lowercase(), transfer_id)
}

struct UploadTransferEntry {
    snapshot: UploadTransferSnapshot,
    cancellation: watch::Sender<bool>,
    active_requests: u32,
    completion_requested: bool,
    failure: Option<(String, String)>,
    last_persisted_bytes: u64,
    last_persisted_at: Instant,
}

struct DownloadProgressContext<'a> {
    task_id: &'a str,
    peer_id: &'a str,
    file_name: &'a str,
}

fn publish_download_progress(
    events: Option<&broadcast::Sender<DownloadProgressSnapshot>>,
    context: &DownloadProgressContext<'_>,
    status: &str,
    received_bytes: u64,
    total_bytes: u64,
    detail: impl Into<String>,
) {
    if let Some(events) = events {
        let _ = events.send(DownloadProgressSnapshot {
            task_id: context.task_id.to_owned(),
            peer_id: context.peer_id.to_owned(),
            file_name: context.file_name.to_owned(),
            status: status.to_owned(),
            received_bytes,
            total_bytes,
            detail: detail.into(),
        });
    }
}

struct ActivePeer {
    snapshot: RwLock<RemotePeerSnapshot>,
    writer: Mutex<PeerWriter>,
    pending: Mutex<HashMap<String, oneshot::Sender<Value>>>,
    cancelled_transfers: Mutex<HashMap<String, watch::Sender<bool>>>,
    incoming_transfers: Mutex<HashMap<String, mpsc::Sender<Value>>>,
    upload_transfers: Mutex<HashMap<String, UploadTransferEntry>>,
    upload_events: broadcast::Sender<UploadTransferSnapshot>,
    upload_history: UploadTransferHistory,
    request_slots: Arc<Semaphore>,
}

impl ActivePeer {
    fn new(
        snapshot: RemotePeerSnapshot,
        writer: PeerWriter,
        upload_events: broadcast::Sender<UploadTransferSnapshot>,
        upload_history: UploadTransferHistory,
    ) -> Self {
        Self {
            snapshot: RwLock::new(snapshot),
            writer: Mutex::new(writer),
            pending: Mutex::new(HashMap::new()),
            cancelled_transfers: Mutex::new(HashMap::new()),
            incoming_transfers: Mutex::new(HashMap::new()),
            upload_transfers: Mutex::new(HashMap::new()),
            upload_events,
            upload_history,
            request_slots: Arc::new(Semaphore::new(MAX_ACTIVE_REQUESTS)),
        }
    }

    async fn begin_upload(&self, transfer_id: &str, file_name: &str, total_bytes: u64, complete_after_request: bool) -> Result<watch::Receiver<bool>, String> {
        if transfer_id.trim().is_empty() || transfer_id.len() > 128 {
            return Err("Invalid upload transfer ID.".to_owned());
        }
        let peer = self.snapshot().await;
        let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
        let mut transfers = self.upload_transfers.lock().await;
        let entry = transfers.entry(transfer_id.to_owned()).or_insert_with(|| {
            let (cancellation, _) = watch::channel(false);
            UploadTransferEntry {
                snapshot: UploadTransferSnapshot {
                    transfer_id: transfer_id.to_owned(),
                    peer_id: peer.peer_id.clone(),
                    peer_name: peer.device_name.clone(),
                    peer_host: peer.host.clone(),
                    file_name: file_name.to_owned(),
                    sent_bytes: 0,
                    total_bytes,
                    status: "TRANSFERRING".to_owned(),
                    detail: "Sending shared file to the connected peer.".to_owned(),
                    started_at: now.clone(),
                    updated_at: now.clone(),
                },
                cancellation,
                active_requests: 0,
                completion_requested: complete_after_request,
                failure: None,
                last_persisted_bytes: 0,
                last_persisted_at: Instant::now(),
            }
        });
        if entry.snapshot.file_name != file_name || entry.snapshot.total_bytes != total_bytes {
            return Err("The transfer ID is already associated with different file metadata.".to_owned());
        }
        if entry.snapshot.status != "TRANSFERRING" {
            return Err("This upload transfer ID has already reached a terminal state.".to_owned());
        }
        entry.completion_requested |= complete_after_request;
        entry.active_requests = entry.active_requests.saturating_add(1);
        entry.snapshot.updated_at = now;
        let snapshot = entry.snapshot.clone();
        let receiver = entry.cancellation.subscribe();
        drop(transfers);
        self.upload_history.upsert(snapshot.clone());
        let _ = self.upload_events.send(snapshot);
        Ok(receiver)
    }

    async fn record_upload_progress(&self, transfer_id: &str, sent_bytes: u64) {
        let (snapshot, persist) = {
            let mut transfers = self.upload_transfers.lock().await;
            let Some(entry) = transfers.get_mut(transfer_id) else { return; };
            if entry.snapshot.status != "TRANSFERRING" { return; }
            entry.snapshot.sent_bytes = entry.snapshot.sent_bytes.saturating_add(sent_bytes).min(entry.snapshot.total_bytes);
            entry.snapshot.updated_at = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
            let persist = entry.snapshot.sent_bytes.saturating_sub(entry.last_persisted_bytes) >= 1024 * 1024
                || entry.last_persisted_at.elapsed() >= Duration::from_secs(2);
            if persist {
                entry.last_persisted_bytes = entry.snapshot.sent_bytes;
                entry.last_persisted_at = Instant::now();
            }
            (entry.snapshot.clone(), persist)
        };
        if persist { self.upload_history.upsert(snapshot.clone()); }
        let _ = self.upload_events.send(snapshot);
    }

    async fn finish_upload(&self, transfer_id: &str, error: Option<(String, String)>) {
        let snapshot = {
            let mut transfers = self.upload_transfers.lock().await;
            let Some(entry) = transfers.get_mut(transfer_id) else { return; };
            entry.active_requests = entry.active_requests.saturating_sub(1);
            if let Some(error) = error {
                if entry.failure.is_none() {
                    entry.failure = Some(error);
                }
                let _ = entry.cancellation.send(true);
            }
            if entry.active_requests == 0 && entry.snapshot.status == "TRANSFERRING" {
                if let Some((code, message)) = entry.failure.take() {
                    entry.snapshot.status = if code == "TRANSFER_CANCELLED" { "CANCELLED" } else { "FAILED" }.to_owned();
                    entry.snapshot.detail = message;
                } else if entry.completion_requested {
                    entry.snapshot.status = "COMPLETED".to_owned();
                    entry.snapshot.detail = "The receiver verified and completed the whole file transfer.".to_owned();
                } else {
                    entry.snapshot.detail = "This range finished. Waiting for the receiver to confirm the complete file.".to_owned();
                }
            }
            entry.snapshot.updated_at = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
            entry.snapshot.clone()
        };
        self.upload_history.upsert(snapshot.clone());
        let _ = self.upload_events.send(snapshot);
    }

    async fn complete_upload(&self, transfer_id: &str) -> Result<(), String> {
        let snapshot = {
            let mut transfers = self.upload_transfers.lock().await;
            let Some(entry) = transfers.get_mut(transfer_id) else {
                // A source may have been selected but never needed for any range.
                return Ok(());
            };
            if entry.snapshot.status != "TRANSFERRING" {
                return Ok(());
            }
            entry.completion_requested = true;
            if entry.active_requests == 0 {
                if let Some((code, message)) = entry.failure.take() {
                    entry.snapshot.status = if code == "TRANSFER_CANCELLED" { "CANCELLED" } else { "FAILED" }.to_owned();
                    entry.snapshot.detail = message;
                } else {
                    entry.snapshot.status = "COMPLETED".to_owned();
                    entry.snapshot.detail = "The receiver verified and completed the whole file transfer.".to_owned();
                }
            } else {
                entry.snapshot.detail = "The receiver verified the file; waiting for active ranges to close.".to_owned();
            }
            entry.snapshot.updated_at = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
            entry.snapshot.clone()
        };
        self.upload_history.upsert(snapshot.clone());
        let _ = self.upload_events.send(snapshot);
        Ok(())
    }

    async fn list_uploads(&self) -> Vec<UploadTransferSnapshot> {
        let transfers = self.upload_transfers.lock().await;
        let mut snapshots = transfers.values().map(|entry| entry.snapshot.clone()).collect::<Vec<_>>();
        snapshots.sort_by(|left, right| right.updated_at.cmp(&left.updated_at));
        snapshots
    }

    async fn cancel_upload(&self, transfer_id: &str) -> Result<UploadTransferSnapshot, String> {
        let snapshot = {
            let mut transfers = self.upload_transfers.lock().await;
            let entry = transfers.get_mut(transfer_id).ok_or_else(|| "The requested outgoing upload is not active.".to_owned())?;
            if entry.snapshot.status != "TRANSFERRING" {
                return Err("The requested outgoing upload has already stopped.".to_owned());
            }
            let _ = entry.cancellation.send(true);
            entry.snapshot.status = "CANCELLED".to_owned();
            entry.snapshot.detail = "Upload cancelled from this device.".to_owned();
            entry.snapshot.updated_at = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
            entry.snapshot.clone()
        };
        self.upload_history.upsert(snapshot.clone());
        let _ = self.upload_events.send(snapshot.clone());
        Ok(snapshot)
    }

    async fn interrupt_uploads(&self) {
        let snapshots = {
            let mut transfers = self.upload_transfers.lock().await;
            let mut snapshots = Vec::new();
            for entry in transfers.values_mut() {
                if entry.snapshot.status == "TRANSFERRING" {
                    let _ = entry.cancellation.send(true);
                    entry.snapshot.status = "INTERRUPTED".to_owned();
                    entry.snapshot.detail = "The peer connection closed before the upload completed.".to_owned();
                    entry.snapshot.updated_at = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
                    snapshots.push(entry.snapshot.clone());
                }
            }
            snapshots
        };
        for snapshot in snapshots {
            self.upload_history.upsert(snapshot.clone());
            let _ = self.upload_events.send(snapshot);
        }
    }

    async fn snapshot(&self) -> RemotePeerSnapshot {
        self.snapshot.read().await.clone()
    }

    async fn send_request(&self, operation: &str, payload: Value) -> Result<Value, String> {
        let request_id = Uuid::new_v4().to_string();
        let frame = protocol::request(&request_id, operation, payload)
            .map_err(|error| error.to_string())?;
        let (sender, receiver) = oneshot::channel();
        self.pending.lock().await.insert(request_id.clone(), sender);

        let write_result = {
            let mut writer = self.writer.lock().await;
            protocol::write_frame(&mut *writer, &frame).await
        };
        if let Err(error) = write_result {
            self.pending.lock().await.remove(&request_id);
            return Err(format!("Could not send peer request: {error}"));
        }

        let response = match timeout(REQUEST_TIMEOUT, receiver).await {
            Ok(Ok(response)) => response,
            Ok(Err(_)) => {
                self.pending.lock().await.remove(&request_id);
                return Err("The peer disconnected before returning a response.".to_owned());
            }
            Err(_) => {
                self.pending.lock().await.remove(&request_id);
                return Err(format!("Peer request '{operation}' timed out."));
            }
        };

        if response.get("protocolVersion").and_then(Value::as_u64)
            != Some(PROTOCOL_VERSION)
        {
            return Err("Peer returned an unsupported protocol response version.".to_owned());
        }
        match response.get("success").and_then(Value::as_bool) {
            Some(true) => response
                .get("data")
                .filter(|data| data.is_object())
                .cloned()
                .ok_or_else(|| "Peer returned malformed response data.".to_owned()),
            Some(false) => {
                let error = response.get("error").and_then(Value::as_object);
                let code = error
                    .and_then(|value| value.get("code"))
                    .and_then(Value::as_str)
                    .unwrap_or("PEER_REQUEST_FAILED");
                let message = error
                    .and_then(|value| value.get("message"))
                    .and_then(Value::as_str)
                    .unwrap_or("Peer request failed.");
                Err(format!("{code}: {message}"))
            }
            None => Err("Peer returned a response without a success flag.".to_owned()),
        }
    }

    async fn notify_upload_complete(&self, transfer_id: &str) -> Result<(), String> {
        let request_id = Uuid::new_v4().to_string();
        let frame = protocol::request(
            &request_id,
            TRANSFER_STATUS,
            json!({ "transferId": transfer_id, "status": "COMPLETED" }),
        )
        .map_err(|error| error.to_string())?;
        // This is an advisory finalization signal. Do not wait for a response:
        // peers that do not yet implement upload history can safely ignore it.
        self.write_value(&frame).await
    }

    async fn write_value(&self, frame: &Value) -> Result<(), String> {
        let mut writer = self.writer.lock().await;
        protocol::write_frame(&mut *writer, frame)
            .await
            .map_err(|error| format!("Could not write to peer: {error}"))
    }

    async fn shutdown(&self) {
        let _ = self.write_value(&protocol::close_connection()).await;
        let mut writer = self.writer.lock().await;
        let _ = tokio::io::AsyncWriteExt::shutdown(&mut *writer).await;
    }
}

pub struct PeerService {
    local_snapshot: Option<PeerSnapshot>,
    device_name: Arc<RwLock<String>>,
    shutdown: Option<watch::Sender<bool>>,
    accept_task: Option<JoinHandle<()>>,
    connections: Arc<RwLock<HashMap<Uuid, Arc<ActivePeer>>>>,
    shared_directory: Arc<RwLock<SharedDirectoryService>>,
    active_downloads: Mutex<HashMap<String, watch::Sender<bool>>>,
    upload_events: broadcast::Sender<UploadTransferSnapshot>,
    upload_history: UploadTransferHistory,
}

impl PeerService {
    pub fn new(shared_directory: Arc<RwLock<SharedDirectoryService>>) -> Self {
        Self {
            local_snapshot: None,
            device_name: Arc::new(RwLock::new("Unknown device".to_owned())),
            shutdown: None,
            accept_task: None,
            connections: Arc::new(RwLock::new(HashMap::new())),
            shared_directory,
            active_downloads: Mutex::new(HashMap::new()),
            upload_events: broadcast::channel(256).0,
            upload_history: UploadTransferHistory::in_user_home(),
        }
    }

    pub fn default_port() -> u16 {
        DEFAULT_LISTENING_PORT
    }

    pub fn upload_event_sender(&self) -> broadcast::Sender<UploadTransferSnapshot> {
        self.upload_events.clone()
    }

    pub async fn list_upload_transfers(&self) -> Vec<UploadTransferSnapshot> {
        let mut by_key = self.upload_history.list().into_iter()
            .map(|item| (upload_history_key(&item.transfer_id, &item.peer_id), item))
            .collect::<HashMap<_, _>>();
        let peers = self.connections.read().await;
        for peer in peers.values() {
            for item in peer.list_uploads().await {
                by_key.insert(upload_history_key(&item.transfer_id, &item.peer_id), item);
            }
        }
        let mut snapshots = by_key.into_values().collect::<Vec<_>>();
        snapshots.sort_by(|left, right| right.updated_at.cmp(&left.updated_at));
        snapshots
    }

    pub async fn cancel_upload_transfer(&self, transfer_id: &str, peer_id: &str) -> Result<UploadTransferSnapshot, String> {
        if transfer_id.trim().is_empty() || transfer_id.len() > 128 {
            return Err("A valid upload transfer ID is required.".to_owned());
        }
        let peer_id = Uuid::parse_str(peer_id).map_err(|_| "A valid peer ID is required.".to_owned())?;
        let peer = self.connections.read().await.get(&peer_id).cloned()
            .ok_or_else(|| "The peer for this upload is no longer connected.".to_owned())?;
        peer.cancel_upload(transfer_id).await
    }

    pub async fn set_device_name(&self, value: String) -> Result<String, String> {
        let device_name = value.trim();
        if device_name.is_empty()
            || device_name.encode_utf16().count() > 64
            || device_name.chars().any(char::is_control)
        {
            return Err("Device name must contain 1 to 64 printable characters.".to_owned());
        }

        *self.device_name.write().await = device_name.to_owned();
        Ok(device_name.to_owned())
    }

    pub fn local_peer_id(&self) -> Option<String> {
        self.local_snapshot.as_ref()
            .filter(|snapshot| snapshot.status == "RUNNING")
            .map(|snapshot| snapshot.peer_id.clone())
    }

    pub async fn device_name(&self) -> String {
        self.device_name.read().await.clone()
    }

    pub async fn start(
        &mut self,
        bind_address: Option<String>,
        port: u16,
        device_name: String,
        server_config: Arc<rustls::ServerConfig>,
    ) -> Result<PeerSnapshot, String> {
        if let Some(snapshot) = &self.local_snapshot {
            if snapshot.status == "RUNNING" {
                return Ok(snapshot.clone());
            }
        }
        let bind_address = bind_address
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| "0.0.0.0".to_owned());
        let ip = bind_address
            .parse::<IpAddr>()
            .map_err(|_| "A valid IPv4 or IPv6 bind address is required.".to_owned())?;
        let device_name = device_name.trim().to_owned();
        if device_name.is_empty()
            || device_name.encode_utf16().count() > 64
            || device_name.chars().any(char::is_control)
        {
            return Err("Device name must contain 1 to 64 printable characters.".to_owned());
        }

        let listener = TcpListener::bind(SocketAddr::new(ip, port))
            .await
            .map_err(|error| {
                if error.kind() == std::io::ErrorKind::AddrInUse {
                    format!("TCP port {port} is already in use.")
                } else {
                    format!("Could not bind peer listener to {bind_address}:{port}: {error}")
                }
            })?;
        let actual_port = listener
            .local_addr()
            .map_err(|error| format!("Could not inspect the peer listener address: {error}"))?
            .port();
        let peer_id = Uuid::new_v4();
        let (shutdown, shutdown_rx) = watch::channel(false);
        *self.device_name.write().await = device_name;

        let listener_context = IncomingPeerContext {
            acceptor: TlsAcceptor::from(server_config),
            local_peer_id: peer_id,
            local_port: actual_port,
            device_name: Arc::clone(&self.device_name),
            connections: Arc::clone(&self.connections),
            shared_directory: Arc::clone(&self.shared_directory),
            upload_events: self.upload_events.clone(),
            upload_history: self.upload_history.clone(),
        };

        let task = tokio::spawn(async move {
            accept_loop(listener, listener_context, shutdown_rx).await;
        });

        let snapshot = PeerSnapshot {
            peer_id: peer_id.to_string(),
            status: "RUNNING".to_owned(),
            bind_address: bind_address.clone(),
            port: actual_port,
            addresses: local_peer_addresses(ip),
        };
        self.shutdown = Some(shutdown);
        self.accept_task = Some(task);
        self.local_snapshot = Some(snapshot.clone());
        Ok(snapshot)
    }

    pub async fn cancel_active_downloads(&self) {
        let active = self.active_downloads.lock().await;
        for cancellation in active.values() {
            let _ = cancellation.send(true);
        }
    }

    pub async fn stop(&mut self) -> Result<PeerSnapshot, String> {
        self.cancel_active_downloads().await;

        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(true);
        }

        // Close established sockets before awaiting the accept loop. Otherwise
        // its connection tasks would either keep the JoinSet alive forever or
        // be force-aborted before upload bookkeeping can record interruption.
        let connections = {
            let mut peers = self.connections.write().await;
            std::mem::take(&mut *peers)
        };
        for peer in connections.values() {
            peer.shutdown().await;
        }

        if let Some(task) = self.accept_task.take() {
            timeout(Duration::from_secs(7), task)
                .await
                .map_err(|_| "Peer listener and incoming connection tasks did not stop within seven seconds.".to_owned())?
                .map_err(|error| format!("Peer listener task failed: {error}"))?;
        }

        let mut snapshot = self.local_snapshot.clone().unwrap_or(PeerSnapshot {
            peer_id: String::new(),
            status: "STOPPED".to_owned(),
            bind_address: "0.0.0.0".to_owned(),
            port: DEFAULT_LISTENING_PORT,
            addresses: Vec::new(),
        });
        snapshot.status = "STOPPED".to_owned();
        self.local_snapshot = Some(snapshot.clone());
        Ok(snapshot)
    }

    pub fn status(&self) -> PeerSnapshot {
        self.local_snapshot.clone().unwrap_or(PeerSnapshot {
            peer_id: String::new(),
            status: "STOPPED".to_owned(),
            bind_address: "0.0.0.0".to_owned(),
            port: DEFAULT_LISTENING_PORT,
            addresses: Vec::new(),
        })
    }

    pub async fn list(&self) -> Vec<RemotePeerSnapshot> {
        let peers = self.connections.read().await;
        let mut result = Vec::with_capacity(peers.len());
        for peer in peers.values() {
            result.push(peer.snapshot().await);
        }
        result.sort_by(|left, right| {
            left.device_name
                .to_lowercase()
                .cmp(&right.device_name.to_lowercase())
                .then_with(|| left.host.cmp(&right.host))
        });
        result
    }

    pub async fn connect(
        &self,
        host: String,
        port: u16,
        expected_peer_id: Option<String>,
        client_config: Arc<rustls::ClientConfig>,
    ) -> Result<RemotePeerSnapshot, String> {
        if self.local_snapshot.as_ref().is_none_or(|peer| peer.status != "RUNNING") {
            return Err("Start the local peer before connecting to another device.".to_owned());
        }
        let host = host.trim().to_owned();
        if host.is_empty() || host.len() > 253 || port == 0 {
            return Err("A valid remote peer host and TCP port are required.".to_owned());
        }

        for peer in self.connections.read().await.values() {
            let snapshot = peer.snapshot().await;
            if snapshot.status == "CONNECTED"
                && snapshot.host.eq_ignore_ascii_case(&host)
                && snapshot.port == port
            {
                return Ok(snapshot);
            }
        }

        let tcp = timeout(CONNECT_TIMEOUT, TcpStream::connect((host.as_str(), port)))
            .await
            .map_err(|_| "TCP connection to the peer timed out.".to_owned())?
            .map_err(|error| format!("Could not connect to {host}:{port}: {error}"))?;
        let connector = TlsConnector::from(client_config);
        let server_name = rustls::pki_types::ServerName::try_from("p2p-peer".to_owned())
            .map_err(|error| format!("Could not create peer TLS server name: {error}"))?;
        let mut tls = timeout(HANDSHAKE_TIMEOUT, connector.connect(server_name, tcp))
            .await
            .map_err(|_| "TLS 1.3 mutual authentication timed out.".to_owned())?
            .map_err(|error| format!("TLS 1.3 peer authentication failed: {error}"))?;

        let local = self.local_snapshot.as_ref().expect("checked local peer");
        let local_device_name = self.device_name.read().await.clone();
        let handshake = protocol::handshake(
            Uuid::parse_str(&local.peer_id).map_err(|error| error.to_string())?,
            local.port,
            &local_device_name,
        )
        .map_err(|error| error.to_string())?;
        protocol::write_frame(&mut tls, &handshake)
            .await
            .map_err(|error| format!("Could not send peer handshake: {error}"))?;
        let response = timeout(HANDSHAKE_TIMEOUT, protocol::read_frame(&mut tls))
            .await
            .map_err(|_| "Peer protocol handshake timed out.".to_owned())?
            .map_err(|error| format!("Could not read peer handshake response: {error}"))?
            .ok_or_else(|| "Remote peer closed the connection during handshake.".to_owned())?;
        let remote = protocol::parse_handshake_accepted(&response)
            .map_err(|error| format!("Peer handshake failed: {error}"))?;
        if remote.peer_id == Uuid::parse_str(&local.peer_id).map_err(|error| error.to_string())? {
            return Err("A peer cannot connect to itself.".to_owned());
        }
        if let Some(expected) = expected_peer_id {
            let expected = Uuid::parse_str(&expected)
                .map_err(|_| "Discovered peer announcement contained an invalid peer ID.".to_owned())?;
            if expected != remote.peer_id {
                return Err("TLS-authenticated peer ID does not match the LAN discovery announcement.".to_owned());
            }
        }

        let remote_address = tls
            .get_ref()
            .0
            .peer_addr()
            .map_err(|error| format!("Could not inspect remote peer address: {error}"))?;
        let (reader, writer) = split(Box::new(tls) as BoxedPeerStream);
        let connection = Arc::new(ActivePeer::new(
            RemotePeerSnapshot {
                peer_id: remote.peer_id.to_string(),
                host: remote_address.ip().to_string(),
                port: remote.listening_port,
                direction: "OUTGOING".to_owned(),
                status: "CONNECTED".to_owned(),
                connected_at: Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
                device_name: remote.device_name,
            },
            writer,
            self.upload_events.clone(),
            self.upload_history.clone(),
        ));
        let snapshot = connection.snapshot().await;
        let inserted = {
            let mut peers = self.connections.write().await;
            match peers.entry(remote.peer_id) {
                std::collections::hash_map::Entry::Vacant(entry) => {
                    entry.insert(Arc::clone(&connection));
                    true
                }
                std::collections::hash_map::Entry::Occupied(_) => false,
            }
        };
        if !inserted {
            let existing = self.connections.read().await.get(&remote.peer_id).cloned();
            if let Some(existing) = existing {
                return Ok(existing.snapshot().await);
            }
            return Err("A peer connection was created concurrently.".to_owned());
        }

        let connections = Arc::clone(&self.connections);
        let shared_directory = Arc::clone(&self.shared_directory);
        tokio::spawn(async move {
            read_loop(reader, connection, remote.peer_id, connections, shared_directory).await;
        });
        Ok(snapshot)
    }

    pub async fn disconnect(&self, peer_id: &str) -> Result<RemotePeerSnapshot, String> {
        let peer_id = Uuid::parse_str(peer_id).map_err(|_| "A valid peer ID is required.".to_owned())?;
        let peer = self
            .connections
            .write()
            .await
            .remove(&peer_id)
            .ok_or_else(|| "The requested peer is not connected.".to_owned())?;
        let snapshot = peer.snapshot().await;
        peer.shutdown().await;
        Ok(snapshot)
    }

    pub async fn list_remote_files(&self, peer_id: &str) -> Result<Vec<RemoteFileSearchResult>, String> {
        let peer_id = Uuid::parse_str(peer_id).map_err(|_| "A valid peer ID is required.".to_owned())?;
        let peer = self
            .connections
            .read()
            .await
            .get(&peer_id)
            .cloned()
            .ok_or_else(|| "The requested peer is not connected.".to_owned())?;
        let response = peer.send_request(REQUEST_FILE_LIST, json!({})).await?;
        let files = response
            .get("files")
            .and_then(Value::as_array)
            .ok_or_else(|| "Peer returned an invalid file list.".to_owned())?;
        let snapshot = peer.snapshot().await;
        let mut results = Vec::with_capacity(files.len());
        let mut seen = std::collections::HashSet::new();
        for item in files {
            let file_name = item
                .get("fileName")
                .and_then(Value::as_str)
                .filter(|name| crate::core::shared_directory::is_safe_file_name(name))
                .ok_or_else(|| "Peer returned malformed or unsafe file metadata.".to_owned())?;
            let size = item
                .get("size")
                .and_then(Value::as_u64)
                .ok_or_else(|| "Peer returned an invalid file size.".to_owned())?;
            if !seen.insert(file_name.to_owned()) {
                return Err("Peer returned duplicate file names.".to_owned());
            }
            results.push(RemoteFileSearchResult {
                peer_id: snapshot.peer_id.clone(),
                host: snapshot.host.clone(),
                port: snapshot.port,
                file_name: file_name.to_owned(),
                size,
            });
        }
        results.sort_by(|left, right| {
            left.file_name
                .to_lowercase()
                .cmp(&right.file_name.to_lowercase())
                .then_with(|| left.file_name.cmp(&right.file_name))
        });
        Ok(results)
    }

    pub async fn download_file(
        &self,
        peer_id: &str,
        file_name: &str,
        destination_directory: &str,
    ) -> Result<DownloadedFileSnapshot, String> {
        self.download_files_with_progress(
            Uuid::new_v4().to_string(),
            vec![peer_id.to_owned()],
            file_name,
            destination_directory,
            None,
        )
        .await
    }

    pub async fn download_file_with_progress(
        &self,
        task_id: String,
        peer_id: &str,
        file_name: &str,
        destination_directory: &str,
        progress_events: Option<broadcast::Sender<DownloadProgressSnapshot>>,
    ) -> Result<DownloadedFileSnapshot, String> {
        self.download_files_with_progress(
            task_id,
            vec![peer_id.to_owned()],
            file_name,
            destination_directory,
            progress_events,
        )
        .await
    }

    pub async fn download_files_with_progress(
        &self,
        task_id: String,
        peer_ids: Vec<String>,
        file_name: &str,
        destination_directory: &str,
        progress_events: Option<broadcast::Sender<DownloadProgressSnapshot>>,
    ) -> Result<DownloadedFileSnapshot, String> {
        self.download_files_with_progress_mode(
            task_id,
            peer_ids,
            file_name,
            destination_directory,
            progress_events,
            false,
        )
        .await
    }

    pub async fn resume_download_with_progress(
        &self,
        task_id: String,
        peer_ids: Vec<String>,
        destination_directory: &str,
        progress_events: Option<broadcast::Sender<DownloadProgressSnapshot>>,
    ) -> Result<DownloadedFileSnapshot, String> {
        let store = ResumableDownloadStore::open_by_task_id(destination_directory, &task_id)?;
        let file_name = store.file_name().to_owned();
        drop(store);
        self.download_files_with_progress_mode(
            task_id,
            peer_ids,
            &file_name,
            destination_directory,
            progress_events,
            true,
        )
        .await
    }

    pub fn list_resumable_downloads(
        &self,
        destination_directory: &str,
    ) -> Result<Vec<ResumableDownloadSnapshot>, String> {
        ResumableDownloadStore::list(destination_directory)
    }

    async fn download_files_with_progress_mode(
        &self,
        task_id: String,
        peer_ids: Vec<String>,
        file_name: &str,
        destination_directory: &str,
        progress_events: Option<broadcast::Sender<DownloadProgressSnapshot>>,
        resume_existing: bool,
    ) -> Result<DownloadedFileSnapshot, String> {
        Uuid::parse_str(&task_id).map_err(|_| "A valid transfer task ID is required.".to_owned())?;
        if !crate::core::shared_directory::is_safe_file_name(file_name) {
            return Err("The requested file name is invalid.".to_owned());
        }

        let mut candidates = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for peer_id in peer_ids {
            let parsed = Uuid::parse_str(&peer_id)
                .map_err(|_| "A selected source contains an invalid peer ID.".to_owned())?;
            if seen.insert(parsed) {
                candidates.push((peer_id, parsed));
            }
        }
        if candidates.is_empty() || candidates.len() > MAX_MULTI_SOURCE_PEERS {
            return Err(format!(
                "Select between 1 and {MAX_MULTI_SOURCE_PEERS} connected source peers."
            ));
        }

        let (cancel_sender, cancel_receiver) = watch::channel(false);
        {
            let mut active = self.active_downloads.lock().await;
            if active.contains_key(&task_id) {
                return Err("A download with this task ID is already active.".to_owned());
            }
            if active.len() >= 32 {
                return Err("Too many active downloads. Wait for another transfer to finish.".to_owned());
            }
            active.insert(task_id.clone(), cancel_sender);
        }

        let result = self
            .run_multi_source_download(DownloadRequest {
                task_id: task_id.clone(),
                candidates,
                file_name: file_name.to_owned(),
                destination_directory: destination_directory.to_owned(),
                progress_events,
                cancel: cancel_receiver,
                resume_existing,
            })
            .await;

        self.active_downloads.lock().await.remove(&task_id);
        result
    }

    pub async fn cancel_download(&self, task_id: &str) -> Result<(), String> {
        Uuid::parse_str(task_id).map_err(|_| "A valid transfer task ID is required.".to_owned())?;
        let cancellation = self
            .active_downloads
            .lock()
            .await
            .get(task_id)
            .cloned()
            .ok_or_else(|| "The requested download is not active.".to_owned())?;
        cancellation
            .send(true)
            .map_err(|_| "The download has already stopped.".to_owned())
    }

    async fn run_multi_source_download(
        &self,
        request: DownloadRequest,
    ) -> Result<DownloadedFileSnapshot, String> {
        let DownloadRequest {
            task_id,
            candidates,
            file_name,
            destination_directory,
            progress_events,
            mut cancel,
            resume_existing,
        } = request;
        let first_peer_id = candidates
            .first()
            .map(|(peer_id, _)| peer_id.as_str())
            .unwrap_or_default();
        let progress_context = DownloadProgressContext {
            task_id: &task_id,
            peer_id: first_peer_id,
            file_name: &file_name,
        };
        let mut total_bytes = 0_u64;
        let mut completed_bytes = 0_u64;
        // Separate the UI's resumable task ID from this one network attempt.
        // A resumed attempt must not accidentally reuse a cancelled upload ID.
        let remote_transfer_id = Uuid::new_v4().to_string();

        publish_download_progress(
            progress_events.as_ref(),
            &progress_context,
            "CONNECTING",
            0,
            0,
            "Checking file metadata on connected source peers.",
        );

        let result = async {
            let mut groups: HashMap<(u64, String), Vec<RangeSource>> = HashMap::new();
            let peers = self.connections.read().await;
            let connected: Vec<(String, Arc<ActivePeer>)> = candidates
                .iter()
                .filter_map(|(peer_id, parsed_id)| {
                    peers.get(parsed_id).cloned().map(|peer| (peer_id.clone(), peer))
                })
                .collect();
            drop(peers);

            if connected.is_empty() {
                return Err("None of the selected source peers is connected.".to_owned());
            }

            for (peer_id, peer) in connected {
                if *cancel.borrow() {
                    return Err("TRANSFER_CANCELLED: The download was cancelled.".to_owned());
                }
                let metadata = match peer
                    .send_request(REQUEST_FILE_INFO, json!({ "fileName": file_name }))
                    .await
                {
                    Ok(metadata) => metadata,
                    Err(_) => continue,
                };
                let returned_name = metadata.get("fileName").and_then(Value::as_str);
                let size = metadata.get("size").and_then(Value::as_u64);
                let sha256 = metadata
                    .get("sha256")
                    .and_then(Value::as_str)
                    .filter(|value| {
                        value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
                    })
                    .map(str::to_ascii_lowercase);
                let (Some(returned_name), Some(size), Some(sha256)) =
                    (returned_name, size, sha256)
                else {
                    continue;
                };
                if returned_name != file_name || size > 50 * 1024 * 1024 * 1024 {
                    continue;
                }

                groups
                    .entry((size, sha256))
                    .or_default()
                    .push(RangeSource { peer_id, peer });
            }

            if groups.is_empty() {
                return Err(format!(
                    "No selected peer could provide valid metadata for '{file_name}'."
                ));
            }

            let mut matching_groups: Vec<((u64, String), Vec<RangeSource>)> = groups.into_iter().collect();
            matching_groups.sort_by_key(|group| std::cmp::Reverse(group.1.len()));
            if matching_groups.len() > 1
                && matching_groups[0].1.len() == matching_groups[1].1.len()
            {
                return Err(
                    "Selected peers advertise different file contents. Choose a source explicitly."
                        .to_owned(),
                );
            }
            let ((expected_size, expected_sha256), mut sources) = matching_groups.remove(0);
            sources.sort_by(|left, right| left.peer_id.cmp(&right.peer_id));
            total_bytes = expected_size;

            let destination = Path::new(destination_directory.trim())
                .canonicalize()
                .map_err(|_| "The download directory cannot be accessed.".to_owned())?;
            if !fs::metadata(&destination)
                .map(|metadata| metadata.is_dir())
                .unwrap_or(false)
            {
                return Err("The download destination must be an existing directory.".to_owned());
            }

            let resume_store = if resume_existing {
                ResumableDownloadStore::open_by_task_id(
                    &destination.to_string_lossy(),
                    &task_id,
                )?
            } else {
                ResumableDownloadStore::create(
                    &destination.to_string_lossy(),
                    &task_id,
                    &file_name,
                    &file_name,
                    expected_size,
                    &expected_sha256,
                    MAX_FILE_RANGE_BYTES,
                )?
            };
            if resume_store.file_name() != file_name
                || resume_store.total_bytes() != expected_size
                || !resume_store.sha256().eq_ignore_ascii_case(&expected_sha256)
            {
                return Err(
                    "The connected peers do not have the exact file version saved for this partial download."
                        .to_owned(),
                );
            }
            let final_path = destination.join(resume_store.target_file_name());
            if path_exists_for_download(&final_path)? {
                return Err(
                    "The original destination filename now exists; refusing to overwrite it."
                        .to_owned(),
                );
            }

            let total_chunks = resume_store.total_chunks();
            let pending_chunks = resume_store.pending_indices();
            completed_bytes = resume_store.completed_bytes();
            let output = Arc::new(Mutex::new(resume_store));

            publish_download_progress(
                progress_events.as_ref(),
                &progress_context,
                "TRANSFERRING",
                completed_bytes,
                expected_size,
                format!(
                    "Downloading {} remaining of {total_chunks} verified ranges from {} matching peer(s).",
                    pending_chunks.len(),
                    sources.len()
                ),
            );

            let mut next_pending = 0_usize;
            let mut join_set = JoinSet::new();
            let (worker_cancel_sender, worker_cancel_receiver) = watch::channel(false);
            while next_pending < pending_chunks.len() || !join_set.is_empty() {
                if *cancel.borrow() {
                    let _ = worker_cancel_sender.send(true);
                    while join_set.join_next().await.is_some() {}
                    return Err("TRANSFER_CANCELLED: The download was cancelled.".to_owned());
                }

                while next_pending < pending_chunks.len() && join_set.len() < MAX_PARALLEL_FILE_RANGES {
                    let chunk_index = pending_chunks[next_pending];
                    let offset = chunk_index * MAX_FILE_RANGE_BYTES;
                    let length = (expected_size - offset).min(MAX_FILE_RANGE_BYTES);
                    let range_context = RangeDownloadContext {
                        sources: sources.clone(),
                        request: RangeRequestContext {
                            transfer_id: remote_transfer_id.clone(),
                            file_name: file_name.clone(),
                            expected_size,
                            expected_sha256: expected_sha256.clone(),
                            store: Arc::clone(&output),
                            cancel: cancel.clone(),
                            stop_cancel: worker_cancel_receiver.clone(),
                        },
                    };

                    join_set.spawn(async move {
                        download_range_with_failover(
                            range_context,
                            offset,
                            length,
                            chunk_index,
                        )
                        .await
                    });
                    next_pending += 1;
                }

                let joined = tokio::select! {
                    changed = cancel.changed() => {
                        if changed.is_ok() && *cancel.borrow() {
                            let _ = worker_cancel_sender.send(true);
                            while join_set.join_next().await.is_some() {}
                            return Err("TRANSFER_CANCELLED: The download was cancelled.".to_owned());
                        }
                        continue;
                    }
                    joined = join_set.join_next() => joined,
                };

                match joined {
                    Some(Ok(Ok(bytes))) => {
                        completed_bytes = completed_bytes.saturating_add(bytes);
                        publish_download_progress(
                            progress_events.as_ref(),
                            &progress_context,
                            "TRANSFERRING",
                            completed_bytes,
                            expected_size,
                            format!("Received {completed_bytes} of {expected_size} bytes."),
                        );
                    }
                    Some(Ok(Err(error))) => {
                        let _ = worker_cancel_sender.send(true);
                        while join_set.join_next().await.is_some() {}
                        return Err(error);
                    }
                    Some(Err(error)) => {
                        let _ = worker_cancel_sender.send(true);
                        while join_set.join_next().await.is_some() {}
                        return Err(format!("A file-range worker stopped unexpectedly: {error}"));
                    }
                    None => {}
                }
            }

            if *cancel.borrow() {
                return Err("TRANSFER_CANCELLED: The download was cancelled.".to_owned());
            }

            publish_download_progress(
                progress_events.as_ref(),
                &progress_context,
                "VERIFYING",
                completed_bytes,
                expected_size,
                "Verifying the assembled file with SHA-256.",
            );

            if completed_bytes != expected_size
                || output.lock().await.completed_chunks() != total_chunks
            {
                return Err("The verified ranges do not cover the complete source file.".to_owned());
            }

            publish_download_progress(
                progress_events.as_ref(),
                &progress_context,
                "VERIFYING",
                completed_bytes,
                expected_size,
                "Verifying the assembled file with SHA-256.",
            );

            let store = Arc::try_unwrap(output)
                .map_err(|_| "The range workers did not release the partial download file.".to_owned())?
                .into_inner();
            let published_path = store.publish()?;

            // A peer may have served several disjoint ranges with idle gaps
            // between requests. Tell every matching source that the assembled
            // file has passed final SHA-256 verification before marking its
            // logical upload complete.
            let completion_requests = sources.iter().map(|source| {
                source.peer.notify_upload_complete(&remote_transfer_id)
            });
            let _ = futures::future::join_all(completion_requests).await;

            completed_bytes = expected_size;
            Ok(DownloadedFileSnapshot {
                peer_id: sources[0].peer_id.clone(),
                file_name: file_name.clone(),
                path: published_path.to_string_lossy().into_owned(),
                size: expected_size,
                sha256: expected_sha256.clone(),
            })
        }
        .await;

        let cancelled = *cancel.borrow()
            || matches!(&result, Err(error) if error.starts_with("TRANSFER_CANCELLED"));
        let (status, detail) = match &result {
            Ok(downloaded) => (
                "COMPLETED",
                format!("SHA-256 verified. Saved to {}.", downloaded.path),
            ),
            Err(error) if cancelled => ("CANCELLED", "Download cancelled by the user.".to_owned()),
            Err(error) => ("FAILED", error.clone()),
        };
        publish_download_progress(
            progress_events.as_ref(),
            &progress_context,
            status,
            completed_bytes,
            total_bytes,
            detail,
        );

        result
    }

    pub async fn search_files(&self, keyword: &str) -> PeerFileSearchResponse {
        let normalized = keyword.trim().to_lowercase();
        let peers = self.list().await;
        let mut results = Vec::new();
        let mut errors = Vec::new();

        for peer in peers {
            match self.list_remote_files(&peer.peer_id).await {
                Ok(files) => {
                    results.extend(files.into_iter().filter(|file| {
                        normalized.is_empty() || file.file_name.to_lowercase().contains(&normalized)
                    }));
                }
                Err(error) => errors.push(PeerFileSearchError {
                    peer_id: peer.peer_id,
                    code: "PEER_SEARCH_FAILED".to_owned(),
                    message: error,
                }),
            }
        }

        results.sort_by(|left, right| {
            left.file_name
                .to_lowercase()
                .cmp(&right.file_name.to_lowercase())
                .then_with(|| left.host.cmp(&right.host))
                .then_with(|| left.port.cmp(&right.port))
                .then_with(|| left.peer_id.cmp(&right.peer_id))
        });
        errors.sort_by(|left, right| left.peer_id.cmp(&right.peer_id));
        PeerFileSearchResponse { results, errors }
    }
}

fn path_exists_for_download(path: &Path) -> Result<bool, String> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(_) => Err("The destination path cannot be inspected safely.".to_owned()),
    }
}

fn local_peer_addresses(bind_ip: IpAddr) -> Vec<String> {
    if !bind_ip.is_unspecified() {
        return vec![bind_ip.to_string()];
    }

    let mut addresses = get_if_addrs()
        .unwrap_or_default()
        .into_iter()
        .filter(|interface| !interface.is_loopback())
        .filter_map(|interface| match (bind_ip, interface.addr) {
            (IpAddr::V4(_), IfAddr::V4(address)) => Some(address.ip.to_string()),
            (IpAddr::V6(_), IfAddr::V6(address)) => Some(address.ip.to_string()),
            _ => None,
        })
        .collect::<Vec<_>>();
    addresses.sort();
    addresses.dedup();

    if addresses.is_empty() {
        addresses.push(match bind_ip {
            IpAddr::V4(_) => Ipv4Addr::UNSPECIFIED.to_string(),
            IpAddr::V6(_) => Ipv6Addr::UNSPECIFIED.to_string(),
        });
    }
    addresses
}

#[derive(Clone)]
struct IncomingPeerContext {
    acceptor: TlsAcceptor,
    local_peer_id: Uuid,
    local_port: u16,
    device_name: Arc<RwLock<String>>,
    connections: Arc<RwLock<HashMap<Uuid, Arc<ActivePeer>>>>,
    shared_directory: Arc<RwLock<SharedDirectoryService>>,
    upload_events: broadcast::Sender<UploadTransferSnapshot>,
    upload_history: UploadTransferHistory,
}

async fn accept_loop(
    listener: TcpListener,
    context: IncomingPeerContext,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut tasks = JoinSet::new();
    loop {
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
            accepted = listener.accept() => {
                match accepted {
                    Ok((stream, address)) => {
                        let context = context.clone();
                        tasks.spawn(async move {
                            let _ = handle_incoming(stream, address, context).await;
                        });
                    }
                    Err(error) => {
                        eprintln!("Peer TCP accept failed: {error}");
                        break;
                    }
                }
            }
            Some(_) = tasks.join_next(), if !tasks.is_empty() => {}
        }
    }
    // Allow established handlers and their read loops to observe socket
    // shutdown and persist interrupted upload states before force-aborting any
    // unauthenticated or otherwise stuck handshake tasks.
    let graceful_shutdown = timeout(Duration::from_secs(5), async {
        while tasks.join_next().await.is_some() {}
    }).await;
    if graceful_shutdown.is_err() {
        tasks.abort_all();
        while tasks.join_next().await.is_some() {}
    }
}

async fn handle_incoming(
    stream: TcpStream,
    remote_address: SocketAddr,
    context: IncomingPeerContext,
) -> Result<(), String> {
    let mut tls = timeout(HANDSHAKE_TIMEOUT, context.acceptor.accept(stream))
        .await
        .map_err(|_| "Incoming TLS handshake timed out.".to_owned())?
        .map_err(|error| format!("Incoming TLS authentication failed: {error}"))?;

    let first = timeout(HANDSHAKE_TIMEOUT, protocol::read_frame(&mut tls))
        .await
        .map_err(|_| "Incoming protocol handshake timed out.".to_owned())?
        .map_err(|error| format!("Could not read incoming peer handshake: {error}"))?
        .ok_or_else(|| "Peer disconnected before sending a handshake.".to_owned())?;
    let remote = match protocol::parse_handshake(&first) {
        Ok(remote) => remote,
        Err(error) => {
            let rejection = protocol::handshake_rejected("INVALID_HANDSHAKE");
            let _ = protocol::write_frame(&mut tls, &rejection).await;
            return Err(error.to_string());
        }
    };

    if remote.peer_id == context.local_peer_id {
        let _ = protocol::write_frame(&mut tls, &protocol::handshake_rejected("SELF_CONNECTION")).await;
        return Err("Rejected a connection from this device's own peer ID.".to_owned());
    }

    if context.connections.read().await.contains_key(&remote.peer_id) {
        let _ = protocol::write_frame(
            &mut tls,
            &protocol::handshake_rejected("DUPLICATE_CONNECTION"),
        )
        .await;
        return Err("Rejected a duplicate peer connection.".to_owned());
    }

    let device_name = context.device_name.read().await.clone();
    let accepted = protocol::handshake_accepted(
        context.local_peer_id,
        context.local_port,
        &device_name,
    )
        .map_err(|error| error.to_string())?;
    protocol::write_frame(&mut tls, &accepted)
        .await
        .map_err(|error| format!("Could not send handshake response: {error}"))?;

    let (reader, writer) = split(Box::new(tls) as BoxedPeerStream);
    let connection = Arc::new(ActivePeer::new(
        RemotePeerSnapshot {
            peer_id: remote.peer_id.to_string(),
            host: remote_address.ip().to_string(),
            port: remote.listening_port,
            direction: "INCOMING".to_owned(),
            status: "CONNECTED".to_owned(),
            connected_at: Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
            device_name: remote.device_name,
        },
        writer,
        context.upload_events.clone(),
        context.upload_history.clone(),
    ));

    {
        let mut peers = context.connections.write().await;
        match peers.entry(remote.peer_id) {
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(Arc::clone(&connection));
            }
            std::collections::hash_map::Entry::Occupied(_) => {
                return Err("A connection to this peer was established concurrently.".to_owned());
            }
        }
    }

    read_loop(
        reader,
        connection,
        remote.peer_id,
        Arc::clone(&context.connections),
        Arc::clone(&context.shared_directory),
    )
    .await;
    Ok(())
}

async fn read_loop(
    mut reader: PeerReader,
    connection: Arc<ActivePeer>,
    peer_id: Uuid,
    connections: Arc<RwLock<HashMap<Uuid, Arc<ActivePeer>>>>,
    shared_directory: Arc<RwLock<SharedDirectoryService>>,
) {
    loop {
        let frame = match protocol::read_frame(&mut reader).await {
            Ok(Some(frame)) => frame,
            Ok(None) => break,
            Err(error) => {
                eprintln!("Peer {peer_id} protocol stream closed: {error}");
                break;
            }
        };

        // Copy the type before matching so branches can move the owned frame.
        let frame_type = frame.get("type").and_then(Value::as_str).map(str::to_owned);
        match frame_type.as_deref() {
            Some(RESPONSE) => {
                let Some(request_id) = frame
                    .get("requestId")
                    .and_then(Value::as_str)
                    .filter(|value| !value.trim().is_empty() && value.len() <= 128)
                else {
                    continue;
                };
                if let Some(pending) = connection.pending.lock().await.remove(request_id) {
                    let _ = pending.send(frame);
                }
            }
            Some(REQUEST) => {
                let request_id = frame
                    .get("requestId")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned();
                let operation = frame
                    .get("operation")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned();
                let payload = frame.get("payload").cloned().unwrap_or(Value::Null);
                let valid = frame.get("protocolVersion").and_then(Value::as_u64)
                    == Some(PROTOCOL_VERSION)
                    && !request_id.trim().is_empty()
                    && request_id.len() <= 128
                    && !operation.trim().is_empty()
                    && operation.len() <= 64
                    && payload.is_object();

                if !valid {
                    let _ = send_error(
                        &connection,
                        &request_id,
                        "INVALID_REQUEST",
                        "A valid protocol v1 request is required.",
                    )
                    .await;
                    continue;
                }

                let permit = match Arc::clone(&connection.request_slots).try_acquire_owned() {
                    Ok(permit) => permit,
                    Err(_) => {
                        let _ = send_error(
                            &connection,
                            &request_id,
                            "PEER_BUSY",
                            "The peer cannot accept another request.",
                        )
                        .await;
                        continue;
                    }
                };

                let connection = Arc::clone(&connection);
                let shared_directory = Arc::clone(&shared_directory);
                tokio::spawn(async move {
                    let _permit = permit;
                    process_request(connection, shared_directory, request_id, operation, payload).await;
                });
            }
            Some(CLOSE_CONNECTION) => {
                let _ = connection.write_value(&protocol::close_acknowledged()).await;
                break;
            }
            Some(CLOSE_ACKNOWLEDGED) => break,
            Some(protocol::CANCEL_TRANSFER) => {
                if let Some(request_id) = frame.get("requestId").and_then(Value::as_str) {
                    if let Some(cancellation) = connection.cancelled_transfers.lock().await.get(request_id) {
                        let _ = cancellation.send(true);
                    }
                }
            }
            Some(FILE_CHUNK | FILE_END) => {
                let Some(request_id) = frame
                    .get("requestId")
                    .and_then(Value::as_str)
                    .filter(|value| !value.trim().is_empty() && value.len() <= 128)
                    .map(str::to_owned)
                else {
                    continue;
                };
                let sender = connection
                    .incoming_transfers
                    .lock()
                    .await
                    .get(&request_id)
                    .cloned();
                if let Some(sender) = sender {
                    if sender.send(frame).await.is_err() {
                        connection.incoming_transfers.lock().await.remove(&request_id);
                    }
                }
            }
            _ => break,
        }
    }

    connection.interrupt_uploads().await;
    let mut peers = connections.write().await;
    if peers.get(&peer_id).is_some_and(|active| Arc::ptr_eq(active, &connection)) {
        peers.remove(&peer_id);
    }
}

async fn send_error(
    peer: &ActivePeer,
    request_id: &str,
    code: &str,
    message: &str,
) -> Result<(), String> {
    let frame = protocol::error_response(request_id, code, Some(message))
        .map_err(|error| error.to_string())?;
    peer.write_value(&frame).await
}

async fn process_request(
    connection: Arc<ActivePeer>,
    shared_directory: Arc<RwLock<SharedDirectoryService>>,
    request_id: String,
    operation: String,
    payload: Value,
) {
    match operation.as_str() {
        REQUEST_FILE_LIST => {
            let keyword = payload
                .get("keyword")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .trim()
                .to_lowercase();
            if keyword.chars().count() > 256 {
                let _ = send_error(&connection, &request_id, "INVALID_ARGUMENT", "Search keyword is too long.").await;
                return;
            }

            let files = match shared_directory.read().await.list_files() {
                Ok(files) => files
                    .into_iter()
                    .filter(|file| {
                        keyword.is_empty() || file.file_name.to_lowercase().contains(&keyword)
                    })
                    .collect::<Vec<_>>(),
                Err(error) => {
                    let _ = send_error(&connection, &request_id, "SHARED_DIRECTORY_UNAVAILABLE", &error).await;
                    return;
                }
            };
            let frame = match protocol::success_response(
                &request_id,
                json!({ "files": files }),
            ) {
                Ok(frame) => frame,
                Err(error) => {
                    let _ = send_error(&connection, &request_id, "INTERNAL_ERROR", &error.to_string()).await;
                    return;
                }
            };
            if connection.write_value(&frame).await.is_err() {
                // Connection teardown is handled by the reader task.
            }
        }
        REQUEST_FILE_INFO => {
            let Some(file_name) = payload.get("fileName").and_then(Value::as_str) else {
                let _ = send_error(&connection, &request_id, "INVALID_REQUEST", "A file name is required.").await;
                return;
            };
            let metadata = match shared_directory.read().await.file_metadata(file_name) {
                Ok(metadata) => metadata,
                Err(error) => {
                    let _ = send_error(&connection, &request_id, "FILE_UNAVAILABLE", &error).await;
                    return;
                }
            };
            let frame = protocol::success_response(&request_id, json!(metadata));
            match frame {
                Ok(frame) => {
                    let _ = connection.write_value(&frame).await;
                }
                Err(error) => {
                    let _ = send_error(&connection, &request_id, "INTERNAL_ERROR", &error.to_string()).await;
                }
            }
        }
        REQUEST_FILE | REQUEST_FILE_RANGE => {
            stream_shared_file(
                connection,
                shared_directory,
                request_id,
                operation == REQUEST_FILE_RANGE,
                payload,
            )
            .await;
        }
        TRANSFER_STATUS => {
            if let Some(transfer_id) = payload.get("transferId").and_then(Value::as_str) {
                if transfer_id.trim().is_empty() || transfer_id.len() > 128 {
                    let _ = send_error(&connection, &request_id, "INVALID_TRANSFER", "A valid transfer ID is required.").await;
                    return;
                }
                match payload.get("status").and_then(Value::as_str) {
                    Some("COMPLETED") => {
                        if let Err(error) = connection.complete_upload(transfer_id).await {
                            let _ = send_error(&connection, &request_id, "TRANSFER_STATUS_FAILED", &error).await;
                            return;
                        }
                    }
                    Some(_) => {
                        let _ = send_error(&connection, &request_id, "INVALID_TRANSFER_STATUS", "Only a completed transfer status is accepted.").await;
                        return;
                    }
                    None => {}
                }
            }
            let response = protocol::success_response(&request_id, json!({ "accepted": true }));
            if let Ok(response) = response {
                let _ = connection.write_value(&response).await;
            }
        }
        _ => {
            let _ = send_error(&connection, &request_id, "UNKNOWN_OPERATION", "Unsupported peer request operation.").await;
        }
    }
}

async fn stream_shared_file(
    connection: Arc<ActivePeer>,
    shared_directory: Arc<RwLock<SharedDirectoryService>>,
    request_id: String,
    is_range: bool,
    payload: Value,
) {
    let Some(file_name) = payload.get("fileName").and_then(Value::as_str) else {
        let _ = send_error(&connection, &request_id, "INVALID_REQUEST", "A safe file name is required.").await;
        return;
    };

    let (metadata, offset, length) = if is_range {
        let expected_size = payload.get("size").and_then(Value::as_u64);
        let expected_hash = payload.get("sha256").and_then(Value::as_str);
        let offset = payload.get("offset").and_then(Value::as_u64);
        let length = payload.get("length").and_then(Value::as_u64);
        let actual_size = match shared_directory.read().await.file_size(file_name) {
            Ok(size) => size,
            Err(error) => {
                let _ = send_error(&connection, &request_id, "FILE_UNAVAILABLE", &error).await;
                return;
            }
        };
        if expected_size != Some(actual_size)
            || expected_hash.is_none_or(|hash| {
                hash.len() != 64 || !hash.bytes().all(|byte| byte.is_ascii_hexdigit())
            })
            || offset.is_none()
            || length.is_none()
            || length.unwrap_or(0) == 0
            || length.unwrap_or(0) > MAX_FILE_RANGE_BYTES
            || offset.unwrap_or(u64::MAX) > actual_size
            || length.unwrap_or(u64::MAX) > actual_size.saturating_sub(offset.unwrap_or(0))
        {
            let _ = send_error(&connection, &request_id, "FILE_CHANGED", "The source metadata no longer matches the requested range.").await;
            return;
        }
        (
            crate::core::shared_directory::SharedFileMetadata {
                file_name: file_name.to_owned(),
                size: actual_size,
                sha256: expected_hash.unwrap_or_default().to_ascii_lowercase(),
            },
            offset.unwrap_or(0),
            length.unwrap_or(0),
        )
    } else {
        let metadata = match shared_directory.read().await.file_metadata(file_name) {
            Ok(metadata) => metadata,
            Err(error) => {
                let _ = send_error(&connection, &request_id, "FILE_UNAVAILABLE", &error).await;
                return;
            }
        };
        let length = metadata.size;
        (metadata, 0, length)
    };

    let response_data = if is_range {
        json!({
            "fileName": metadata.file_name,
            "size": metadata.size,
            "sha256": metadata.sha256,
            "offset": offset,
            "length": length,
        })
    } else {
        json!({
            "fileName": metadata.file_name,
            "size": metadata.size,
            "sha256": metadata.sha256,
        })
    };
    let response = match protocol::success_response(&request_id, response_data) {
        Ok(response) => response,
        Err(error) => {
            let _ = send_error(&connection, &request_id, "INTERNAL_ERROR", &error.to_string()).await;
            return;
        }
    };
    let explicit_transfer_id = payload.get("transferId")
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty() && value.len() <= 128);
    let complete_after_request = explicit_transfer_id.is_none();
    let transfer_id = explicit_transfer_id.unwrap_or(&request_id).to_owned();
    let upload_cancel = match connection.begin_upload(
        &transfer_id,
        &metadata.file_name,
        metadata.size,
        complete_after_request,
    ).await {
        Ok(receiver) => receiver,
        Err(error) => {
            let _ = send_error(&connection, &request_id, "INVALID_TRANSFER", &error).await;
            return;
        }
    };

    let (cancel_tx, cancel_rx) = watch::channel(false);
    connection
        .cancelled_transfers
        .lock()
        .await
        .insert(request_id.clone(), cancel_tx);

    if connection.write_value(&response).await.is_err() {
        connection.cancelled_transfers.lock().await.remove(&request_id);
        connection.finish_upload(
            &transfer_id,
            Some(("PEER_IO_ERROR".to_owned(), "Could not send file metadata to the peer.".to_owned())),
        ).await;
        return;
    }

    let mut sent = 0_u64;
    let mut sequence = 0_u64;
    let result: Result<(), (String, String)> = async {
        while sent < length {
            if *cancel_rx.borrow() || *upload_cancel.borrow() {
                return Err(("TRANSFER_CANCELLED".to_owned(), "The transfer was cancelled.".to_owned()));
            }
            let chunk_length = (length - sent).min(MAX_FILE_CHUNK_BYTES as u64) as usize;
            let chunk = shared_directory
                .read()
                .await
                .read_file_range(file_name, offset + sent, chunk_length)
                .map_err(|error| ("FILE_CHANGED".to_owned(), error))?;
            let frame = protocol::file_chunk(&request_id, sequence, &BASE64.encode(&chunk));
            connection
                .write_value(&frame)
                .await
                .map_err(|error| ("PEER_IO_ERROR".to_owned(), error))?;
            sent += chunk.len() as u64;
            connection.record_upload_progress(&transfer_id, chunk.len() as u64).await;
            sequence += 1;
        }
        Ok(())
    }
    .await;

    connection.cancelled_transfers.lock().await.remove(&request_id);
    let upload_failure = result.as_ref().err().map(|(code, message)| (code.clone(), message.clone()));
    connection.finish_upload(&transfer_id, upload_failure).await;
    match result {
        Ok(()) => {
            let frame = protocol::file_end(&request_id, true, sent, None, None);
            let _ = connection.write_value(&frame).await;
        }
        Err((code, message)) => {
            let frame = protocol::file_end(&request_id, false, sent, Some(&code), Some(&message));
            let _ = connection.write_value(&frame).await;
        }
    }
}



#[derive(Clone)]
struct DownloadRequest {
    task_id: String,
    candidates: Vec<(String, Uuid)>,
    file_name: String,
    destination_directory: String,
    progress_events: Option<broadcast::Sender<DownloadProgressSnapshot>>,
    cancel: watch::Receiver<bool>,
    resume_existing: bool,
}

#[derive(Clone)]
struct RangeSource {
    peer_id: String,
    peer: Arc<ActivePeer>,
}

#[derive(Clone)]
struct RangeRequestContext {
    transfer_id: String,
    file_name: String,
    expected_size: u64,
    expected_sha256: String,
    store: Arc<Mutex<ResumableDownloadStore>>,
    cancel: watch::Receiver<bool>,
    stop_cancel: watch::Receiver<bool>,
}

#[derive(Clone)]
struct RangeDownloadContext {
    sources: Vec<RangeSource>,
    request: RangeRequestContext,
}

async fn download_range_with_failover(
    context: RangeDownloadContext,
    offset: u64,
    length: u64,
    chunk_index: u64,
) -> Result<u64, String> {
    if context.sources.is_empty() {
        return Err("No verified peer source is available for this range.".to_owned());
    }
    let start_index = (chunk_index as usize) % context.sources.len();
    let mut failures = Vec::new();

    for attempt in 0..context.sources.len() {
        let source = &context.sources[(start_index + attempt) % context.sources.len()];
        if *context.request.cancel.borrow() {
            return Err("TRANSFER_CANCELLED: The download was cancelled.".to_owned());
        }
        if *context.request.stop_cancel.borrow() {
            return Err("TRANSFER_ABORTED: Another range failed; stopping this worker.".to_owned());
        }
        match download_range_from_peer(
            Arc::clone(&source.peer),
            context.request.clone(),
            offset,
            length,
        )
        .await
        {
            Ok(bytes) => {
                context
                    .request
                    .store
                    .lock()
                    .await
                    .mark_range_complete(chunk_index)?;
                return Ok(bytes);
            },
            Err(error) if error.starts_with("TRANSFER_CANCELLED") => return Err(error),
            Err(error) if error.starts_with("TRANSFER_ABORTED") => return Err(error),
            Err(error) => failures.push(format!("{}: {error}", source.peer_id)),
        }
    }

    Err(format!(
        "No matching peer could provide range at offset {offset}. {}",
        failures.join(" | ")
    ))
}

async fn download_range_from_peer(
    peer: Arc<ActivePeer>,
    context: RangeRequestContext,
    offset: u64,
    length: u64,
) -> Result<u64, String> {
    let mut cancel = context.cancel.clone();
    let mut stop_cancel = context.stop_cancel.clone();
    let request_id = Uuid::new_v4().to_string();
    if *cancel.borrow() {
        return Err("TRANSFER_CANCELLED: The download was cancelled.".to_owned());
    }
    if *stop_cancel.borrow() {
        return Err("TRANSFER_ABORTED: Another range failed; stopping this worker.".to_owned());
    }
    let request = protocol::request(
        &request_id,
        REQUEST_FILE_RANGE,
        json!({
            "transferId": context.transfer_id,
            "fileName": context.file_name,
            "size": context.expected_size,
            "sha256": context.expected_sha256,
            "offset": offset,
            "length": length,
        }),
    )
    .map_err(|error| error.to_string())?;
    let (response_sender, response_receiver) = oneshot::channel();
    let (chunk_sender, mut chunk_receiver) = mpsc::channel::<Value>(8);
    peer.pending
        .lock()
        .await
        .insert(request_id.clone(), response_sender);
    peer.incoming_transfers
        .lock()
        .await
        .insert(request_id.clone(), chunk_sender);

    let result = async {
        peer.write_value(&request).await?;

        let response = tokio::select! {
            response = timeout(REQUEST_TIMEOUT, response_receiver) => {
                match response {
                    Ok(Ok(response)) => response,
                    Ok(Err(_)) => return Err("Peer disconnected before acknowledging a file range.".to_owned()),
                    Err(_) => return Err("Peer did not acknowledge a file range in time.".to_owned()),
                }
            }
            changed = cancel.changed() => {
                if changed.is_ok() && *cancel.borrow() {
                    return Err("TRANSFER_CANCELLED: The download was cancelled.".to_owned());
                }
                return Err("The download cancellation channel closed unexpectedly.".to_owned());
            }
            changed = stop_cancel.changed() => {
                if changed.is_ok() && *stop_cancel.borrow() {
                    return Err("TRANSFER_ABORTED: Another range failed; stopping this worker.".to_owned());
                }
                return Err("The worker cancellation channel closed unexpectedly.".to_owned());
            }
        };

        if response.get("protocolVersion").and_then(Value::as_u64) != Some(PROTOCOL_VERSION) {
            return Err("Peer returned an unsupported file-range response version.".to_owned());
        }
        if response.get("success").and_then(Value::as_bool) != Some(true) {
            let error = response.get("error").and_then(Value::as_object);
            let code = error
                .and_then(|value| value.get("code"))
                .and_then(Value::as_str)
                .unwrap_or("PEER_REQUEST_FAILED");
            let message = error
                .and_then(|value| value.get("message"))
                .and_then(Value::as_str)
                .unwrap_or("Peer rejected the file-range request.");
            return Err(format!("{code}: {message}"));
        }

        let data = response
            .get("data")
            .filter(|value| value.is_object())
            .ok_or_else(|| "Peer returned malformed file-range metadata.".to_owned())?;
        if data.get("fileName").and_then(Value::as_str) != Some(context.file_name.as_str())
            || data.get("size").and_then(Value::as_u64) != Some(context.expected_size)
            || data.get("sha256").and_then(Value::as_str)
                != Some(context.expected_sha256.as_str())
            || data.get("offset").and_then(Value::as_u64) != Some(offset)
            || data.get("length").and_then(Value::as_u64) != Some(length)
        {
            return Err("Peer returned metadata for a different file version or byte range.".to_owned());
        }

        let mut received = 0_u64;
        let mut expected_sequence = 0_u64;
        loop {
            if *cancel.borrow() {
                return Err("TRANSFER_CANCELLED: The download was cancelled.".to_owned());
            }
            let frame = tokio::select! {
                frame = timeout(Duration::from_secs(30), chunk_receiver.recv()) => {
                    frame
                        .map_err(|_| "No file-range data arrived for 30 seconds.".to_owned())?
                        .ok_or_else(|| "Peer disconnected while sending a file range.".to_owned())?
                }
                changed = cancel.changed() => {
                    if changed.is_ok() && *cancel.borrow() {
                        return Err("TRANSFER_CANCELLED: The download was cancelled.".to_owned());
                    }
                    return Err("The download cancellation channel closed unexpectedly.".to_owned());
                }
                changed = stop_cancel.changed() => {
                    if changed.is_ok() && *stop_cancel.borrow() {
                        return Err("TRANSFER_ABORTED: Another range failed; stopping this worker.".to_owned());
                    }
                    return Err("The worker cancellation channel closed unexpectedly.".to_owned());
                }
            };

            if frame.get("protocolVersion").and_then(Value::as_u64) != Some(PROTOCOL_VERSION) {
                return Err("Peer sent an unsupported file-range frame version.".to_owned());
            }

            match frame.get("type").and_then(Value::as_str) {
                Some(FILE_CHUNK) => {
                    let sequence = frame
                        .get("sequence")
                        .and_then(Value::as_u64)
                        .ok_or_else(|| "Peer sent a range chunk without a valid sequence.".to_owned())?;
                    if sequence != expected_sequence {
                        return Err("Peer sent range chunks out of order.".to_owned());
                    }
                    let encoded = frame
                        .get("data")
                        .and_then(Value::as_str)
                        .ok_or_else(|| "Peer sent a range chunk without data.".to_owned())?;
                    let bytes = BASE64
                        .decode(encoded)
                        .map_err(|_| "Peer sent invalid base64 range data.".to_owned())?;
                    if bytes.is_empty()
                        || bytes.len() > MAX_FILE_CHUNK_BYTES
                        || received.saturating_add(bytes.len() as u64) > length
                    {
                        return Err("Peer sent an empty, oversized or out-of-range chunk.".to_owned());
                    }
                    context
                        .store
                        .lock()
                        .await
                        .write_at(offset + received, &bytes)?;
                    received += bytes.len() as u64;
                    expected_sequence += 1;
                }
                Some(FILE_END) => {
                    let succeeded = frame
                        .get("success")
                        .and_then(Value::as_bool)
                        .ok_or_else(|| "Peer sent an invalid file-range end status.".to_owned())?;
                    let total_bytes = frame
                        .get("totalBytes")
                        .and_then(Value::as_u64)
                        .ok_or_else(|| "Peer sent an invalid file-range byte count.".to_owned())?;
                    if !succeeded {
                        let error = frame.get("error").and_then(Value::as_object);
                        let code = error
                            .and_then(|value| value.get("code"))
                            .and_then(Value::as_str)
                            .unwrap_or("TRANSFER_FAILED");
                        let message = error
                            .and_then(|value| value.get("message"))
                            .and_then(Value::as_str)
                            .unwrap_or("Peer could not finish the requested range.");
                        return Err(format!("{code}: {message}"));
                    }
                    if total_bytes != received || received != length {
                        return Err("Peer sent an incomplete file range.".to_owned());
                    }
                    return Ok(received);
                }
                _ => return Err("Peer sent an unexpected file-range frame.".to_owned()),
            }
        }
    }
    .await;

    peer.pending.lock().await.remove(&request_id);
    peer.incoming_transfers.lock().await.remove(&request_id);
    if result.is_err() {
        let _ = peer.write_value(&protocol::cancel_transfer(&request_id)).await;
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::security::SecurityContext;
    use std::fs;
    use tempfile::tempdir;

    fn shared_service(_directory: &std::path::Path) -> Arc<RwLock<SharedDirectoryService>> {
        Arc::new(RwLock::new(SharedDirectoryService::default()))
    }

    #[test]
    fn download_progress_events_keep_the_frontend_task_identity() {
        let (events, mut receiver) = broadcast::channel(4);
        let context = DownloadProgressContext {
            task_id: "task-123",
            peer_id: "peer-456",
            file_name: "archive.zip",
        };

        publish_download_progress(
            Some(&events),
            &context,
            "TRANSFERRING",
            512 * 1024,
            2 * 1024 * 1024,
            "Receiving file data.",
        );

        let progress = receiver.try_recv().expect("download progress event");
        assert_eq!(progress.task_id, "task-123");
        assert_eq!(progress.peer_id, "peer-456");
        assert_eq!(progress.file_name, "archive.zip");
        assert_eq!(progress.status, "TRANSFERRING");
        assert_eq!(progress.received_bytes, 512 * 1024);
        assert_eq!(progress.total_bytes, 2 * 1024 * 1024);
    }

    #[test]
    fn local_address_listing_respects_specific_bind_and_filters_unspecified_interfaces() {
        assert_eq!(
            local_peer_addresses(IpAddr::V4(Ipv4Addr::LOCALHOST)),
            vec!["127.0.0.1".to_owned()]
        );
        assert_eq!(
            local_peer_addresses(IpAddr::V6(Ipv6Addr::LOCALHOST)),
            vec!["::1".to_owned()]
        );

        let ipv4 = local_peer_addresses(IpAddr::V4(Ipv4Addr::UNSPECIFIED));
        let mut sorted = ipv4.clone();
        sorted.sort();
        sorted.dedup();
        assert_eq!(ipv4, sorted);
        assert!(!ipv4.iter().any(|address| address == "127.0.0.1"));
    }

    #[tokio::test]
    async fn two_rust_peers_connect_with_mtls_and_search_each_others_files() {
        let directory_a = tempdir().expect("peer A temp directory");
        let directory_b = tempdir().expect("peer B temp directory");
        let shared_a = directory_a.path().join("shared");
        let shared_b = directory_b.path().join("shared");
        fs::create_dir(&shared_a).expect("create peer A share");
        fs::create_dir(&shared_b).expect("create peer B share");
        fs::write(shared_a.join("a-report.txt"), b"from peer A").expect("write A file");
        fs::write(shared_b.join("b-image.png"), b"from peer B").expect("write B file");

        let service_a = shared_service(&shared_a);
        service_a
            .write()
            .await
            .set_directory(shared_a.to_string_lossy().into_owned())
            .expect("select peer A share");
        let service_b = shared_service(&shared_b);
        service_b
            .write()
            .await
            .set_directory(shared_b.to_string_lossy().into_owned())
            .expect("select peer B share");

        let mut security_a =
            SecurityContext::open(directory_a.path().join("security")).expect("create A identity");
        let mut security_b =
            SecurityContext::open(directory_b.path().join("security")).expect("create B identity");
        security_a
            .trust_fingerprint(security_b.local_fingerprint())
            .expect("A trusts B");
        security_b
            .trust_fingerprint(security_a.local_fingerprint())
            .expect("B trusts A");

        let server_a = security_a.server_tls_config().expect("A TLS server config");
        let server_b = security_b.server_tls_config().expect("B TLS server config");
        let client_a = security_a.client_tls_config().expect("A TLS client config");

        let mut peer_a = PeerService::new(service_a);
        let mut peer_b = PeerService::new(service_b);
        let snapshot_a = peer_a
            .start(Some("127.0.0.1".to_owned()), 0, "Rust peer A".to_owned(), server_a)
            .await
            .expect("start peer A");
        let snapshot_b = peer_b
            .start(Some("127.0.0.1".to_owned()), 0, "Rust peer B".to_owned(), server_b)
            .await
            .expect("start peer B");

        peer_a
            .connect(
                "127.0.0.1".to_owned(),
                snapshot_b.port,
                Some(snapshot_b.peer_id.clone()),
                client_a,
            )
            .await
            .expect("A connects to B with mutual TLS");
        let files_on_b = peer_a
            .list_remote_files(&snapshot_b.peer_id)
            .await
            .expect("A lists B's shared files");
        assert_eq!(files_on_b.len(), 1);
        assert_eq!(files_on_b[0].file_name, "b-image.png");
        assert_eq!(files_on_b[0].size, 11);

        // The accepted TCP session is bidirectional; B can issue requests on
        // the incoming connection without opening a second TCP connection.
        let files_on_a = peer_b
            .list_remote_files(&snapshot_a.peer_id)
            .await
            .expect("B lists A's shared files");
        assert_eq!(files_on_a.len(), 1);
        assert_eq!(files_on_a[0].file_name, "a-report.txt");
        assert_eq!(files_on_a[0].size, 11);

        let downloads = directory_a.path().join("downloads");
        fs::create_dir(&downloads).expect("create download destination");
        let downloaded = peer_a
            .download_file(&snapshot_b.peer_id, "b-image.png", &downloads.to_string_lossy())
            .await
            .expect("download and verify a file from peer B");
        assert_eq!(downloaded.file_name, "b-image.png");
        assert_eq!(downloaded.size, 11);
        assert_eq!(fs::read(&downloaded.path).unwrap(), b"from peer B");

        let uploads = peer_b.list_upload_transfers().await;
        let upload = uploads.iter().find(|item| item.file_name == "b-image.png")
            .expect("peer B records its outgoing upload");
        assert_eq!(upload.peer_id, snapshot_a.peer_id);
        assert_eq!(upload.status, "COMPLETED");
        assert_eq!(upload.sent_bytes, upload.total_bytes);

        let duplicate = peer_a
            .download_file(&snapshot_b.peer_id, "b-image.png", &downloads.to_string_lossy())
            .await;
        assert!(duplicate.is_err(), "existing destination files must never be overwritten");

        peer_a.stop().await.expect("stop peer A");
        peer_b.stop().await.expect("stop peer B");
    }

    #[tokio::test]
    async fn multi_source_download_uses_two_mutually_authenticated_peers_and_verifies_the_file() {
        let directory_a = tempdir().expect("peer A temp directory");
        let directory_b = tempdir().expect("peer B temp directory");
        let directory_c = tempdir().expect("peer C temp directory");
        let shared_a = directory_a.path().join("shared");
        let shared_b = directory_b.path().join("shared");
        let shared_c = directory_c.path().join("shared");
        let downloads = directory_a.path().join("downloads");
        fs::create_dir_all(&shared_a).expect("create A share");
        fs::create_dir_all(&shared_b).expect("create B share");
        fs::create_dir_all(&shared_c).expect("create C share");
        fs::create_dir_all(&downloads).expect("create download destination");

        // Three ranges are required so the round-robin scheduler must assign
        // work to both independent source peers.
        let bytes: Vec<u8> = (0..(MAX_FILE_RANGE_BYTES * 2 + 123))
            .map(|index| (index % 251) as u8)
            .collect();
        fs::write(shared_b.join("large-asset.bin"), &bytes).expect("write B source");
        fs::write(shared_c.join("large-asset.bin"), &bytes).expect("write C source");

        let service_a = shared_service(&shared_a);
        service_a.write().await.set_directory(shared_a.to_string_lossy().into_owned())
            .expect("configure A share");
        let service_b = shared_service(&shared_b);
        service_b.write().await.set_directory(shared_b.to_string_lossy().into_owned())
            .expect("configure B share");
        let service_c = shared_service(&shared_c);
        service_c.write().await.set_directory(shared_c.to_string_lossy().into_owned())
            .expect("configure C share");

        let mut security_a = SecurityContext::open(directory_a.path().join("security"))
            .expect("create A identity");
        let security_b = SecurityContext::open(directory_b.path().join("security"))
            .expect("create B identity");
        let security_c = SecurityContext::open(directory_c.path().join("security"))
            .expect("create C identity");
        security_a.trust_fingerprint(security_b.local_fingerprint())
            .expect("A trusts B");
        security_a.trust_fingerprint(security_c.local_fingerprint())
            .expect("A trusts C");

        let mut security_b = security_b;
        let mut security_c = security_c;
        security_b.trust_fingerprint(security_a.local_fingerprint())
            .expect("B trusts A");
        security_c.trust_fingerprint(security_a.local_fingerprint())
            .expect("C trusts A");

        let mut peer_a = PeerService::new(service_a);
        let mut peer_b = PeerService::new(service_b);
        let mut peer_c = PeerService::new(service_c);
        peer_a.start(
            Some("127.0.0.1".to_owned()),
            0,
            "Multi-source receiver".to_owned(),
            security_a.server_tls_config().expect("A server config"),
        ).await.expect("start A");
        let snapshot_b = peer_b.start(
            Some("127.0.0.1".to_owned()),
            0,
            "Source B".to_owned(),
            security_b.server_tls_config().expect("B server config"),
        ).await.expect("start B");
        let snapshot_c = peer_c.start(
            Some("127.0.0.1".to_owned()),
            0,
            "Source C".to_owned(),
            security_c.server_tls_config().expect("C server config"),
        ).await.expect("start C");

        let client_config = security_a.client_tls_config().expect("A client config");
        peer_a.connect(
            "127.0.0.1".to_owned(),
            snapshot_b.port,
            Some(snapshot_b.peer_id.clone()),
            Arc::clone(&client_config),
        ).await.expect("connect to source B");
        peer_a.connect(
            "127.0.0.1".to_owned(),
            snapshot_c.port,
            Some(snapshot_c.peer_id.clone()),
            client_config,
        ).await.expect("connect to source C");

        let download = peer_a.download_files_with_progress(
            Uuid::new_v4().to_string(),
            vec![snapshot_b.peer_id.clone(), snapshot_c.peer_id.clone()],
            "large-asset.bin",
            &downloads.to_string_lossy(),
            None,
        ).await.expect("download ranges from both sources");

        assert_eq!(download.size, bytes.len() as u64);
        assert_eq!(fs::read(&download.path).expect("read completed download"), bytes);

        let uploads_b = peer_b.list_upload_transfers().await;
        let uploads_c = peer_c.list_upload_transfers().await;
        let upload_b = uploads_b.iter().find(|item| item.file_name == "large-asset.bin")
            .expect("source B records its upload");
        let upload_c = uploads_c.iter().find(|item| item.file_name == "large-asset.bin")
            .expect("source C records its upload");
        assert!(upload_b.sent_bytes > 0, "source B must serve at least one range");
        assert!(upload_c.sent_bytes > 0, "source C must serve at least one range");
        assert_eq!(upload_b.status, "COMPLETED");
        assert_eq!(upload_c.status, "COMPLETED");
        assert_eq!(upload_b.sent_bytes + upload_c.sent_bytes, bytes.len() as u64);

        peer_a.stop().await.expect("stop A");
        peer_b.stop().await.expect("stop B");
        peer_c.stop().await.expect("stop C");
    }

    #[tokio::test]
    async fn a_peer_with_an_untrusted_fingerprint_cannot_connect() {
        let directory_a = tempdir().expect("peer A temp directory");
        let directory_b = tempdir().expect("peer B temp directory");

        let mut security_a =
            SecurityContext::open(directory_a.path().join("security")).expect("create A identity");
        let security_b =
            SecurityContext::open(directory_b.path().join("security")).expect("create B identity");

        // A trusts B, while B intentionally does not trust A.
        security_a
            .trust_fingerprint(security_b.local_fingerprint())
            .expect("A trusts B");
        let server_b = security_b.server_tls_config().expect("B TLS server config");
        let client_a = security_a.client_tls_config().expect("A TLS client config");

        let share_a = Arc::new(RwLock::new(SharedDirectoryService::default()));
        let share_b = Arc::new(RwLock::new(SharedDirectoryService::default()));
        let mut peer_a = PeerService::new(share_a);
        let mut peer_b = PeerService::new(share_b);
        peer_a
            .start(Some("127.0.0.1".to_owned()), 0, "Untrusted A".to_owned(),
                security_a.server_tls_config().expect("A TLS server config"))
            .await
            .expect("start A");
        let snapshot_b = peer_b
            .start(Some("127.0.0.1".to_owned()), 0, "Untrusted B".to_owned(), server_b)
            .await
            .expect("start B");

        let result = peer_a
            .connect(
                "127.0.0.1".to_owned(),
                snapshot_b.port,
                Some(snapshot_b.peer_id.clone()),
                client_a,
            )
            .await;
        assert!(result.is_err(), "B must reject A until its fingerprint is trusted");

        peer_a.stop().await.expect("stop A");
        peer_b.stop().await.expect("stop B");
    }

    #[tokio::test]
    async fn upload_registry_reports_progress_and_cancellation() {
        let (stream, _remote) = tokio::io::duplex(1024);
        let (_, writer) = split(Box::new(stream) as BoxedPeerStream);
        let events = broadcast::channel(16).0;
        let peer = ActivePeer::new(
            RemotePeerSnapshot {
                peer_id: Uuid::new_v4().to_string(),
                host: "127.0.0.1".to_owned(),
                port: 37611,
                direction: "INCOMING".to_owned(),
                status: "CONNECTED".to_owned(),
                connected_at: Utc::now().to_rfc3339(),
                device_name: "Test peer".to_owned(),
            },
            writer,
            events,
            UploadTransferHistory::open(None),
        );

        let cancel_rx = peer.begin_upload("upload-cancel", "report.pdf", 10, false).await.unwrap();
        peer.record_upload_progress("upload-cancel", 4).await;
        let progress = peer.list_uploads().await;
        assert_eq!(progress[0].sent_bytes, 4);
        assert_eq!(progress[0].status, "TRANSFERRING");

        let cancelled = peer.cancel_upload("upload-cancel").await.unwrap();
        assert_eq!(cancelled.status, "CANCELLED");
        assert!(*cancel_rx.borrow());
    }

    #[tokio::test]
    async fn upload_registry_marks_successful_streams_completed() {
        let (stream, _remote) = tokio::io::duplex(1024);
        let (_, writer) = split(Box::new(stream) as BoxedPeerStream);
        let events = broadcast::channel(16).0;
        let peer = ActivePeer::new(
            RemotePeerSnapshot {
                peer_id: Uuid::new_v4().to_string(),
                host: "127.0.0.1".to_owned(),
                port: 37611,
                direction: "INCOMING".to_owned(),
                status: "CONNECTED".to_owned(),
                connected_at: Utc::now().to_rfc3339(),
                device_name: "Test peer".to_owned(),
            },
            writer,
            events,
            UploadTransferHistory::open(None),
        );

        peer.begin_upload("upload-success", "archive.zip", 10, false).await.unwrap();
        peer.record_upload_progress("upload-success", 4).await;
        peer.finish_upload("upload-success", None).await;
        let between_ranges = peer.list_uploads().await;
        assert_eq!(between_ranges[0].status, "TRANSFERRING");

        peer.begin_upload("upload-success", "archive.zip", 10, false).await.unwrap();
        peer.record_upload_progress("upload-success", 6).await;
        peer.finish_upload("upload-success", None).await;
        let after_ranges = peer.list_uploads().await;
        assert_eq!(after_ranges[0].status, "TRANSFERRING");
        assert_eq!(after_ranges[0].sent_bytes, 10);

        peer.complete_upload("upload-success").await.unwrap();
        let uploads = peer.list_uploads().await;
        assert_eq!(uploads[0].status, "COMPLETED");
        assert_eq!(uploads[0].sent_bytes, 10);
    }

    #[tokio::test]
    async fn upload_completion_waits_for_all_active_ranges_to_close() {
        let (stream, _remote) = tokio::io::duplex(1024);
        let (_, writer) = split(Box::new(stream) as BoxedPeerStream);
        let peer = ActivePeer::new(
            RemotePeerSnapshot {
                peer_id: Uuid::new_v4().to_string(),
                host: "127.0.0.1".to_owned(),
                port: 37611,
                direction: "INCOMING".to_owned(),
                status: "CONNECTED".to_owned(),
                connected_at: Utc::now().to_rfc3339(),
                device_name: "Test peer".to_owned(),
            },
            writer,
            broadcast::channel(16).0,
            UploadTransferHistory::open(None),
        );

        peer.begin_upload("upload-race", "archive.zip", 10, false).await.unwrap();
        peer.complete_upload("upload-race").await.unwrap();
        assert_eq!(peer.list_uploads().await[0].status, "TRANSFERRING");

        peer.record_upload_progress("upload-race", 10).await;
        peer.finish_upload("upload-race", None).await;
        let completed = peer.list_uploads().await;
        assert_eq!(completed[0].status, "COMPLETED");
        assert_eq!(completed[0].sent_bytes, 10);
    }

    #[test]
    fn upload_history_is_private_persistent_and_recovers_active_transfers() {
        let directory = tempfile::tempdir().expect("temporary history directory");
        let path = directory.path().join("upload-history.json");
        let peer_id = Uuid::new_v4().to_string();
        let snapshot = UploadTransferSnapshot {
            transfer_id: Uuid::new_v4().to_string(),
            peer_id: peer_id.clone(),
            peer_name: "Remote device".to_owned(),
            peer_host: "192.0.2.10".to_owned(),
            file_name: "archive.zip".to_owned(),
            sent_bytes: 1024,
            total_bytes: 4096,
            status: "TRANSFERRING".to_owned(),
            detail: "Sending shared file to the connected peer.".to_owned(),
            started_at: Utc::now().to_rfc3339(),
            updated_at: Utc::now().to_rfc3339(),
        };

        let history = UploadTransferHistory::open(Some(path.clone()));
        history.upsert(snapshot.clone());
        drop(history);

        let recovered = UploadTransferHistory::open(Some(path.clone()));
        let items = recovered.list();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].transfer_id, snapshot.transfer_id);
        assert_eq!(items[0].peer_id, peer_id);
        assert_eq!(items[0].sent_bytes, 1024);
        assert_eq!(items[0].status, "INTERRUPTED");
        assert!(items[0].detail.contains("previous application session"));

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(std::fs::metadata(&path).unwrap().permissions().mode() & 0o777, 0o600);
            assert_eq!(std::fs::metadata(directory.path()).unwrap().permissions().mode() & 0o777, 0o700);
        }
    }
}
