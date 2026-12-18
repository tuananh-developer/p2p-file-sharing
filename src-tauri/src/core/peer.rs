use std::{
    collections::HashMap,
    fs,
    io::Write,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};

use base64::{Engine, engine::general_purpose::STANDARD as BASE64};
use chrono::{SecondsFormat, Utc};
use if_addrs::{IfAddr, get_if_addrs};
use serde::Serialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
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
    request_slots: Arc<Semaphore>,
}

impl ActivePeer {
    fn new(snapshot: RemotePeerSnapshot, writer: PeerWriter) -> Self {
        Self {
            snapshot: RwLock::new(snapshot),
            writer: Mutex::new(writer),
            pending: Mutex::new(HashMap::new()),
            cancelled_transfers: Mutex::new(HashMap::new()),
            incoming_transfers: Mutex::new(HashMap::new()),
            request_slots: Arc::new(Semaphore::new(MAX_ACTIVE_REQUESTS)),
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
        }
    }

    pub fn default_port() -> u16 {
        DEFAULT_LISTENING_PORT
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

    pub async fn stop(&mut self) -> Result<PeerSnapshot, String> {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(true);
        }
        if let Some(task) = self.accept_task.take() {
            timeout(Duration::from_secs(5), task)
                .await
                .map_err(|_| "Peer listener did not stop within five seconds.".to_owned())?
                .map_err(|error| format!("Peer listener task failed: {error}"))?;
        }

        let connections = {
            let mut peers = self.connections.write().await;
            std::mem::take(&mut *peers)
        };
        for peer in connections.values() {
            peer.shutdown().await;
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
        self.download_file_with_progress(
            Uuid::new_v4().to_string(),
            peer_id,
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
        let remote_peer_id = Uuid::parse_str(peer_id)
            .map_err(|_| "A valid peer ID is required.".to_owned())?;
        if !crate::core::shared_directory::is_safe_file_name(file_name) {
            return Err("The requested file name is invalid.".to_owned());
        }

        let destination = Path::new(destination_directory.trim())
            .canonicalize()
            .map_err(|_| "The download directory cannot be accessed.".to_owned())?;
        if !fs::metadata(&destination)
            .map(|metadata| metadata.is_dir())
            .unwrap_or(false)
        {
            return Err("The download destination must be an existing directory.".to_owned());
        }

        let final_path = destination.join(file_name);
        match fs::symlink_metadata(&final_path) {
            Ok(_) => return Err("The destination file already exists; it will not be overwritten.".to_owned()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => return Err("The destination path cannot be inspected safely.".to_owned()),
        }

        let peer = self
            .connections
            .read()
            .await
            .get(&remote_peer_id)
            .cloned()
            .ok_or_else(|| "The requested peer is not connected.".to_owned())?;

        let request_id = Uuid::new_v4().to_string();
        let frame = protocol::request(
            &request_id,
            REQUEST_FILE,
            json!({ "fileName": file_name }),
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

        let write_result = peer.write_value(&frame).await;
        if let Err(error) = write_result {
            peer.pending.lock().await.remove(&request_id);
            peer.incoming_transfers.lock().await.remove(&request_id);
            return Err(error);
        }

        let response = match timeout(REQUEST_TIMEOUT, response_receiver).await {
            Ok(Ok(response)) => response,
            Ok(Err(_)) => {
                peer.pending.lock().await.remove(&request_id);
                peer.incoming_transfers.lock().await.remove(&request_id);
                return Err("The peer disconnected before sending file metadata.".to_owned());
            }
            Err(_) => {
                peer.pending.lock().await.remove(&request_id);
                peer.incoming_transfers.lock().await.remove(&request_id);
                let _ = peer.write_value(&protocol::cancel_transfer(&request_id)).await;
                return Err("The peer did not provide file metadata in time.".to_owned());
            }
        };

        let metadata_result = (|| {
            if response.get("protocolVersion").and_then(Value::as_u64)
                != Some(PROTOCOL_VERSION)
            {
                return Err("Peer returned an unsupported protocol response version.".to_owned());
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
                    .unwrap_or("Peer request failed.");
                return Err(format!("{code}: {message}"));
            }
            let data = response
                .get("data")
                .filter(|value| value.is_object())
                .ok_or_else(|| "Peer returned malformed file metadata.".to_owned())?;
            let returned_name = data
                .get("fileName")
                .and_then(Value::as_str)
                .ok_or_else(|| "Peer returned an invalid file name.".to_owned())?;
            let size = data
                .get("size")
                .and_then(Value::as_u64)
                .ok_or_else(|| "Peer returned an invalid file size.".to_owned())?;
            let sha256 = data
                .get("sha256")
                .and_then(Value::as_str)
                .filter(|value| {
                    value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
                })
                .ok_or_else(|| "Peer returned an invalid SHA-256 digest.".to_owned())?
                .to_ascii_lowercase();

            if returned_name != file_name
                || size > 50 * 1024 * 1024 * 1024
            {
                return Err("Peer returned file metadata that does not match the requested file.".to_owned());
            }
            Ok((size, sha256))
        })();

        let (expected_size, expected_hash) = match metadata_result {
            Ok(metadata) => metadata,
            Err(error) => {
                peer.pending.lock().await.remove(&request_id);
                peer.incoming_transfers.lock().await.remove(&request_id);
                let _ = peer.write_value(&protocol::cancel_transfer(&request_id)).await;
                return Err(error);
            }
        };

        let task_peer_id = remote_peer_id.to_string();
        let progress_context = DownloadProgressContext {
            task_id: &task_id,
            peer_id: &task_peer_id,
            file_name,
        };

        publish_download_progress(
            progress_events.as_ref(),
            &progress_context,
            "TRANSFERRING",
            0,
            expected_size,
            "Receiving file data over the authenticated peer connection.",
        );

        let mut temporary = match tempfile::NamedTempFile::new_in(&destination) {
            Ok(file) => file,
            Err(error) => {
                peer.pending.lock().await.remove(&request_id);
                peer.incoming_transfers.lock().await.remove(&request_id);
                let _ = peer.write_value(&protocol::cancel_transfer(&request_id)).await;
                return Err(format!("Could not create a temporary download file: {error}"));
            }
        };
        let mut hash = Sha256::new();
        let mut received_bytes = 0_u64;
        let mut expected_sequence = 0_u64;
        let mut last_progress_bytes = 0_u64;
        let mut last_progress_at = Instant::now();

        let transfer_result = async {
            loop {
                let frame = timeout(Duration::from_secs(30), chunk_receiver.recv())
                    .await
                    .map_err(|_| "No file data arrived for 30 seconds.".to_owned())?
                    .ok_or_else(|| "The peer disconnected during the file transfer.".to_owned())?;

                if frame.get("protocolVersion").and_then(Value::as_u64)
                    != Some(PROTOCOL_VERSION)
                {
                    return Err("Peer sent an unsupported file-transfer frame version.".to_owned());
                }

                match frame.get("type").and_then(Value::as_str) {
                    Some(FILE_CHUNK) => {
                        let sequence = frame
                            .get("sequence")
                            .and_then(Value::as_u64)
                            .ok_or_else(|| "Peer sent a file chunk without a valid sequence.".to_owned())?;
                        if sequence != expected_sequence {
                            return Err("Peer sent file chunks out of order.".to_owned());
                        }
                        let encoded = frame
                            .get("data")
                            .and_then(Value::as_str)
                            .ok_or_else(|| "Peer sent a file chunk without data.".to_owned())?;
                        let bytes = BASE64
                            .decode(encoded)
                            .map_err(|_| "Peer sent invalid base64 file data.".to_owned())?;
                        if bytes.is_empty()
                            || bytes.len() > MAX_FILE_CHUNK_BYTES
                            || received_bytes.saturating_add(bytes.len() as u64) > expected_size
                        {
                            return Err("Peer sent an empty, oversized or out-of-range file chunk.".to_owned());
                        }
                        temporary
                            .write_all(&bytes)
                            .map_err(|error| format!("Could not write downloaded file data: {error}"))?;
                        hash.update(&bytes);
                        received_bytes += bytes.len() as u64;
                        expected_sequence += 1;

                        let now = Instant::now();
                        let should_publish = received_bytes.saturating_sub(last_progress_bytes) >= 512 * 1024
                            || now.duration_since(last_progress_at) >= Duration::from_millis(250);
                        if should_publish {
                            publish_download_progress(
                                progress_events.as_ref(),
                                &progress_context,
                                "TRANSFERRING",
                                received_bytes,
                                expected_size,
                                format!("Received {} of {} bytes.", received_bytes, expected_size),
                            );
                            last_progress_bytes = received_bytes;
                            last_progress_at = now;
                        }
                    }
                    Some(FILE_END) => {
                        let succeeded = frame
                            .get("success")
                            .and_then(Value::as_bool)
                            .ok_or_else(|| "Peer sent an invalid file-end status.".to_owned())?;
                        let total_bytes = frame
                            .get("totalBytes")
                            .and_then(Value::as_u64)
                            .ok_or_else(|| "Peer sent an invalid file-end byte count.".to_owned())?;
                        if !succeeded {
                            let error = frame.get("error").and_then(Value::as_object);
                            let code = error
                                .and_then(|value| value.get("code"))
                                .and_then(Value::as_str)
                                .unwrap_or("TRANSFER_FAILED");
                            let message = error
                                .and_then(|value| value.get("message"))
                                .and_then(Value::as_str)
                                .unwrap_or("The peer could not finish the transfer.");
                            return Err(format!("{code}: {message}"));
                        }
                        if total_bytes != received_bytes || received_bytes != expected_size {
                            return Err("Downloaded file size does not match the peer metadata.".to_owned());
                        }
                        let actual_hash = format!("{:x}", hash.finalize());
                        if actual_hash != expected_hash {
                            return Err("Downloaded file SHA-256 does not match the peer metadata.".to_owned());
                        }

                        temporary
                            .as_file()
                            .sync_all()
                            .map_err(|error| format!("Could not flush downloaded file data: {error}"))?;
                        temporary
                            .persist_noclobber(&final_path)
                            .map_err(|error| {
                                if error.error.kind() == std::io::ErrorKind::AlreadyExists {
                                    "The destination file appeared during download; it was not overwritten.".to_owned()
                                } else {
                                    format!("Could not commit downloaded file: {}", error.error)
                                }
                            })?;

                        return Ok(DownloadedFileSnapshot {
                            peer_id: remote_peer_id.to_string(),
                            file_name: file_name.to_owned(),
                            path: final_path.to_string_lossy().into_owned(),
                            size: received_bytes,
                            sha256: actual_hash,
                        });
                    }
                    _ => return Err("Peer sent an unexpected file-transfer frame.".to_owned()),
                }
            }
        }
        .await;

        peer.pending.lock().await.remove(&request_id);
        peer.incoming_transfers.lock().await.remove(&request_id);
        if transfer_result.is_err() {
            let _ = peer.write_value(&protocol::cancel_transfer(&request_id)).await;
        }

        match &transfer_result {
            Ok(downloaded) => publish_download_progress(
                progress_events.as_ref(),
                &progress_context,
                "COMPLETED",
                downloaded.size,
                expected_size,
                format!("SHA-256 verified. Saved to {}.", downloaded.path),
            ),
            Err(error) => publish_download_progress(
                progress_events.as_ref(),
                &progress_context,
                "FAILED",
                received_bytes,
                expected_size,
                error.clone(),
            ),
        }
        transfer_result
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
    tasks.abort_all();
    while tasks.join_next().await.is_some() {}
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
    if connection.write_value(&response).await.is_err() {
        return;
    }

    let (cancel_tx, cancel_rx) = watch::channel(false);
    connection
        .cancelled_transfers
        .lock()
        .await
        .insert(request_id.clone(), cancel_tx);

    let mut sent = 0_u64;
    let mut sequence = 0_u64;
    let result: Result<(), (String, String)> = async {
        while sent < length {
            if *cancel_rx.borrow() {
                return Err(("TRANSFER_CANCELLED".to_owned(), "The requester cancelled the transfer.".to_owned()));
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
            sequence += 1;
        }
        Ok(())
    }
    .await;

    connection.cancelled_transfers.lock().await.remove(&request_id);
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

        let duplicate = peer_a
            .download_file(&snapshot_b.peer_id, "b-image.png", &downloads.to_string_lossy())
            .await;
        assert!(duplicate.is_err(), "existing destination files must never be overwritten");

        peer_a.stop().await.expect("stop peer A");
        peer_b.stop().await.expect("stop peer B");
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
}
