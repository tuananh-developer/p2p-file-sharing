use std::collections::{BTreeSet, HashMap};
use std::net::IpAddr;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicU16, Ordering};
use std::time::Duration;

use serde_json::{json, Value};
use tokio::net::{TcpListener, TcpStream, lookup_host};
use tokio::sync::{Mutex, RwLock, broadcast, watch};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{timeout, timeout_at};
use tokio_rustls::rustls::pki_types::ServerName;
use uuid::Uuid;

use crate::model::{
    ConnectionDirection, ConnectionStatus, FileSearchError, FileSearchResponse,
    NetworkAddressSnapshot, PeerSnapshot, PeerStatus, RemoteFileSearchResult,
    RemotePeerSnapshot, SecuritySnapshot, SharedDirectorySnapshot, SharedFileSnapshot,
};
use crate::protocol::{
    PeerProtocol, ProtocolError, REQUEST_FILE_INFO, REQUEST_FILE_LIST, TRANSFER_STATUS,
};
use crate::sharing::{SharedDirectoryService, SharedFileSource};

use super::connection::{PeerConnection, framed_channel};
use super::error::PeerError;
use super::network::NetworkAddressResolver;
use super::security::{PeerSecurityContext, TLS_PROTOCOL};

pub const DEFAULT_LISTENING_PORT: i32 = 37_611;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const FILE_INFO_TIMEOUT: Duration = Duration::from_secs(60);
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
const STATUS_STOPPED: u8 = 0;
const STATUS_STARTING: u8 = 1;
const STATUS_RUNNING: u8 = 2;
const STATUS_STOPPING: u8 = 3;

#[derive(Clone, Debug)]
pub struct PeerEvent {
    pub name: String,
    pub data: Value,
}

#[derive(Clone)]
pub struct PeerService {
    inner: Arc<PeerServiceInner>,
}

pub(super) struct PeerServiceInner {
    peer_id: Uuid,
    security: Arc<PeerSecurityContext>,
    shared_directory: Arc<SharedDirectoryService>,
    events: broadcast::Sender<PeerEvent>,
    status: AtomicU8,
    bind_address: RwLock<String>,
    listening_port: AtomicU16,
    device_name: RwLock<String>,
    active_connections: RwLock<HashMap<Uuid, Arc<PeerConnection>>>,
    known_peers: RwLock<HashMap<Uuid, RemotePeerSnapshot>>,
    accept_task: Mutex<Option<JoinHandle<()>>>,
    lifecycle_lock: Mutex<()>,
}

impl PeerService {
    /// Creates a peer using the security directory supplied by the desktop shell.
    /// Existing Java RSA-3072 DER identity files are reused when present.
    pub fn new(
        peer_id: Uuid,
        security_directory: impl AsRef<Path>,
    ) -> Result<Self, PeerError> {
        let security = Arc::new(PeerSecurityContext::new(security_directory)?);
        Ok(Self::with_security(peer_id, security))
    }

    /// Creates a peer whose stable network ID is derived from its persisted certificate.
    pub fn new_with_persisted_identity(
        security_directory: impl AsRef<Path>,
    ) -> Result<Self, PeerError> {
        let security = Arc::new(PeerSecurityContext::new(security_directory)?);
        let peer_id = security.local_peer_id();
        Ok(Self::with_security(peer_id, security))
    }

    pub fn with_security(peer_id: Uuid, security: Arc<PeerSecurityContext>) -> Self {
        let (events, _) = broadcast::channel(256);
        Self {
            inner: Arc::new(PeerServiceInner {
                peer_id,
                security,
                shared_directory: Arc::new(SharedDirectoryService::new()),
                events,
                status: AtomicU8::new(STATUS_STOPPED),
                bind_address: RwLock::new(NetworkAddressResolver::AUTO_BIND_ADDRESS.to_owned()),
                listening_port: AtomicU16::new(0),
                device_name: RwLock::new(resolve_default_device_name()),
                active_connections: RwLock::new(HashMap::new()),
                known_peers: RwLock::new(HashMap::new()),
                accept_task: Mutex::new(None),
                lifecycle_lock: Mutex::new(()),
            }),
        }
    }

    pub fn subscribe_events(&self) -> broadcast::Receiver<PeerEvent> {
        self.inner.events.subscribe()
    }

    pub fn peer_id(&self) -> Uuid {
        self.inner.peer_id
    }

    pub fn get_status(&self) -> PeerStatus {
        self.inner.peer_status()
    }

    pub fn get_peer_status(&self) -> PeerSnapshot {
        self.inner.snapshot()
    }

    pub async fn start_peer(
        &self,
        requested_bind_address: Option<&str>,
        port: i32,
    ) -> Result<PeerSnapshot, PeerError> {
        let _lifecycle = self.inner.lifecycle_lock.lock().await;
        match self.inner.peer_status() {
            PeerStatus::Running => return Ok(self.inner.snapshot()),
            PeerStatus::Starting | PeerStatus::Stopping => {
                return Err(PeerError::new(
                    "PEER_BUSY",
                    format!("Peer is currently {:?}.", self.inner.peer_status()).to_uppercase(),
                ));
            }
            PeerStatus::Stopped => {}
        }

        if !(0..=65_535).contains(&port) {
            return Err(PeerError::new(
                "INVALID_PORT",
                "Port must be between 0 and 65535; use 0 for automatic allocation.",
            ));
        }

        let address_text = requested_bind_address
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .unwrap_or(NetworkAddressResolver::AUTO_BIND_ADDRESS)
            .to_owned();

        self.inner.set_status(PeerStatus::Starting);
        let addresses = lookup_host((address_text.as_str(), port as u16))
            .await
            .map_err(|error| {
                self.inner.reset_after_start_failure();
                PeerError::with_cause(
                    "INVALID_ADDRESS",
                    format!("Could not resolve bind address '{address_text}'."),
                    error,
                )
            })?;
        let mut last_error = None;
        let mut bound = None;
        for address in addresses {
            match TcpListener::bind(address).await {
                Ok(listener) => {
                    bound = Some(listener);
                    break;
                }
                Err(error) => last_error = Some(error),
            }
        }

        let listener = match bound {
            Some(listener) => listener,
            None => {
                let error = last_error.unwrap_or_else(|| {
                    std::io::Error::new(std::io::ErrorKind::AddrNotAvailable, "No bind address resolved.")
                });
                self.inner.reset_after_start_failure();
                if error.kind() == std::io::ErrorKind::AddrInUse {
                    return Err(PeerError::with_cause(
                        "PORT_IN_USE",
                        format!("Port {port} is already in use."),
                        error,
                    ));
                }
                return Err(PeerError::with_cause(
                    "INVALID_ADDRESS",
                    format!("Could not bind to address '{address_text}': {error}"),
                    error,
                ));
            }
        };

        let local_address = listener.local_addr().map_err(|error| {
            self.inner.reset_after_start_failure();
            PeerError::with_cause("INVALID_ADDRESS", "Could not inspect the peer listener.", error)
        })?;
        *self.inner.bind_address.write().await = address_text.clone();
        self.inner.listening_port.store(local_address.port(), Ordering::Release);
        self.inner.set_status(PeerStatus::Running);

        let inner = Arc::clone(&self.inner);
        let task = tokio::spawn(async move {
            accept_loop(inner, listener).await;
        });
        *self.inner.accept_task.lock().await = Some(task);

        self.inner.log_activity(
            &format!("Peer started on {address_text}:{}", local_address.port()),
            "INFO",
        );
        Ok(self.inner.snapshot())
    }

    pub async fn stop_peer(&self) -> Result<PeerSnapshot, PeerError> {
        let _lifecycle = self.inner.lifecycle_lock.lock().await;
        match self.inner.peer_status() {
            PeerStatus::Stopped => return Ok(self.inner.snapshot()),
            PeerStatus::Starting => {
                return Err(PeerError::new(
                    "PEER_BUSY",
                    "Peer is currently STARTING.",
                ));
            }
            PeerStatus::Stopping => {
                return Err(PeerError::new(
                    "PEER_BUSY",
                    "Peer is currently STOPPING.",
                ));
            }
            PeerStatus::Running => {}
        }

        self.inner.set_status(PeerStatus::Stopping);
        if let Some(task) = self.inner.accept_task.lock().await.take() {
            task.abort();
            let _ = task.await;
        }

        let connections: Vec<_> = self
            .inner
            .active_connections
            .read()
            .await
            .values()
            .cloned()
            .collect();
        for connection in &connections {
            connection.close().await;
        }

        {
            let mut active = self.inner.active_connections.write().await;
            active.clear();
        }
        {
            let mut known = self.inner.known_peers.write().await;
            for peer in known.values_mut() {
                peer.status = ConnectionStatus::Disconnected;
                self.inner.publish("connectionStatusChanged", peer);
            }
        }

        self.inner.listening_port.store(0, Ordering::Release);
        *self.inner.bind_address.write().await =
            NetworkAddressResolver::AUTO_BIND_ADDRESS.to_owned();
        self.inner.set_status(PeerStatus::Stopped);
        self.inner.log_activity("Peer stopped", "INFO");
        Ok(self.inner.snapshot())
    }

    pub async fn connect_peer(
        &self,
        host: &str,
        port: i32,
    ) -> Result<RemotePeerSnapshot, PeerError> {
        self.connect_peer_internal(host, port, None).await
    }

    /// Connects to a UDP-discovered endpoint and requires the TLS-authenticated
    /// protocol identity to match the ID carried by the untrusted announcement.
    pub async fn connect_discovered_peer(
        &self,
        expected_peer_id: Uuid,
        host: &str,
        port: i32,
    ) -> Result<RemotePeerSnapshot, PeerError> {
        self.connect_peer_internal(host, port, Some(expected_peer_id)).await
    }

    async fn connect_peer_internal(
        &self,
        host: &str,
        port: i32,
        expected_peer_id: Option<Uuid>,
    ) -> Result<RemotePeerSnapshot, PeerError> {
        self.inner.ensure_running()?;
        if host.trim().is_empty() || host.len() > 253 || !(1..=65_535).contains(&port) {
            return Err(PeerError::new(
                "INVALID_ADDRESS",
                "A valid peer host and port are required.",
            ));
        }
        let normalized_host = host.trim().to_owned();

        for peer in self.list_peers().await {
            if peer.status == ConnectionStatus::Connected
                && peer.host.eq_ignore_ascii_case(&normalized_host)
                && peer.port == port
            {
                if expected_peer_id.is_some_and(|expected| expected != peer.peer_id) {
                    return Err(PeerError::new(
                        "DISCOVERY_IDENTITY_MISMATCH",
                        "The active connection does not match the peer ID advertised by UDP discovery.",
                    ));
                }
                return Ok(peer);
            }
        }

        // Java uses one 5-second deadline across TCP connect, TLS and
        // protocol handshake rather than restarting the clock at each stage.
        let connect_deadline = tokio::time::Instant::now() + CONNECT_TIMEOUT;
        let remote_socket = timeout_at(
            connect_deadline,
            TcpStream::connect((normalized_host.as_str(), port as u16)),
        )
        .await
        .map_err(|error| {
            PeerError::with_cause(
                "CONNECT_TIMEOUT",
                "Connection or handshake timed out after 5 seconds.",
                error,
            )
        })?
        .map_err(|error| match error.kind() {
            std::io::ErrorKind::ConnectionRefused | std::io::ErrorKind::NotFound => {
                PeerError::with_cause(
                    "CONNECTION_REFUSED",
                    format!("Could not connect to {normalized_host}:{port}."),
                    error,
                )
            }
            std::io::ErrorKind::InvalidInput | std::io::ErrorKind::AddrNotAvailable => {
                PeerError::with_cause(
                    "INVALID_ADDRESS",
                    format!("Could not resolve peer host '{normalized_host}'."),
                    error,
                )
            }
            _ => PeerError::with_cause(
                "CONNECTION_FAILED",
                format!("Could not connect to {normalized_host}:{port}."),
                error,
            ),
        })?;

        let remote_host = remote_socket
            .peer_addr()
            .map(|address| address.ip().to_string())
            .unwrap_or_else(|_| normalized_host.clone());
        let connector = self.inner.security.tls_connector()?;
        let server_name = server_name(&normalized_host)?;
        let tls_stream = timeout_at(
            connect_deadline,
            connector.connect(server_name, remote_socket),
        )
        .await
        .map_err(|error| {
            PeerError::with_cause(
                "CONNECT_TIMEOUT",
                "Connection or handshake timed out after 5 seconds.",
                error,
            )
        })?
        .map_err(|error| {
            PeerError::with_cause(
                "PEER_AUTHENTICATION_FAILED",
                format!(
                    "TLS 1.3 peer authentication failed. The presented certificate or previously trusted identity was rejected. {error}"
                ),
                error,
            )
        })?;

        let remote_certificate = tls_stream.get_ref().1.peer_certificates()
            .and_then(|certificates| certificates.first())
            .map(|certificate| certificate.as_ref().to_vec())
            .ok_or_else(|| PeerError::new(
                "PEER_AUTHENTICATION_FAILED",
                "The remote TLS endpoint did not present a peer certificate.",
            ))?;
        let certificate_peer_id = self.inner.security
            .peer_id_for_peer_certificate(&remote_certificate)?;

        let mut channel = framed_channel(tls_stream);
        let local_port = self.inner.listening_port.load(Ordering::Acquire) as i32;
        let device_name = self.inner.device_name.read().await.clone();
        let handshake = PeerProtocol::handshake_with_device_name(
            self.inner.peer_id,
            local_port,
            Some(&device_name),
        )
        .map_err(protocol_error)?;
        channel.write_json(&handshake).await.map_err(|error| {
            PeerError::with_cause("HANDSHAKE_FAILED", "Could not send peer handshake.", error)
        })?;

        let response = timeout_at(connect_deadline, channel.read_json())
            .await
            .map_err(|error| {
                PeerError::with_cause(
                    "CONNECT_TIMEOUT",
                    "Connection or handshake timed out after 5 seconds.",
                    error,
                )
            })?
            .map_err(|error| {
                PeerError::with_cause("HANDSHAKE_FAILED", "Could not read peer handshake.", error)
            })?
            .ok_or_else(|| {
                PeerError::new(
                    "HANDSHAKE_FAILED",
                    "Remote peer closed the connection during handshake.",
                )
            })?;
        let remote = match PeerProtocol::parse_handshake_accepted(&response) {
            Ok(remote) => remote,
            Err(error) => {
                // During simultaneous connects the non-preferred direction is
                // rejected after the opposite connection is already registered.
                if let Some(existing) = self.inner.find_connected_peer_by_host(&remote_host, port) {
                    return Ok(existing);
                }
                return Err(protocol_error(error));
            }
        };

        if remote.peer_id == self.inner.peer_id {
            return Err(PeerError::new(
                "HANDSHAKE_FAILED",
                "A peer cannot connect to itself.",
            ));
        }
        if remote.peer_id != certificate_peer_id {
            return Err(PeerError::new(
                "PEER_IDENTITY_MISMATCH",
                "The peer ID in the application handshake does not match the presented TLS certificate.",
            ));
        }
        if expected_peer_id.is_some_and(|expected| expected != remote.peer_id) {
            return Err(PeerError::new(
                "DISCOVERY_IDENTITY_MISMATCH",
                "The device answering at this endpoint has a different identity from the UDP discovery announcement.",
            ));
        }
        self.inner.ensure_running()?;

        let newly_trusted = self.inner.security
            .trust_peer_certificate(remote.peer_id, &remote_certificate)?;
        if newly_trusted {
            self.inner.log_activity(
                &format!("Trusted peer {} on first authenticated use (TOFU).", remote.peer_id),
                "WARN",
            );
        }

        let snapshot = RemotePeerSnapshot {
            peer_id: remote.peer_id,
            host: remote_host,
            port: remote.listening_port,
            direction: ConnectionDirection::Outgoing,
            status: ConnectionStatus::Connected,
            connected_at: now_rfc3339(),
            device_name: remote.device_name,
        };
        let (reader, writer) = channel.into_split();
        let connection = Arc::new(PeerConnection::new(
            snapshot.clone(),
            ConnectionDirection::Outgoing,
            writer,
            self.inner.events.clone(),
        ));

        if !self.inner.register_connection(Arc::clone(&connection)).await {
            connection
                .write_control_frame(&PeerProtocol::close_connection())
                .await;
            connection.close_silently();
            if let Some(existing) = self.inner.active_connections.read().await.get(&remote.peer_id) {
                return Ok(existing.remote.clone());
            }
            return Err(PeerError::new(
                "HANDSHAKE_FAILED",
                "A connection to this peer already exists.",
            ));
        }

        tokio::spawn(Arc::clone(&connection).run(reader, Arc::downgrade(&self.inner)));
        Ok(snapshot)
    }

    pub async fn disconnect_peer(
        &self,
        remote_peer_id: Uuid,
    ) -> Result<RemotePeerSnapshot, PeerError> {
        // Remove the active entry first so the connection task's close callback
        // cannot race this explicit disconnect or overwrite a newer connection.
        let connection = self
            .inner
            .active_connections
            .write()
            .await
            .remove(&remote_peer_id);

        if let Some(connection) = connection {
            connection.close().await;
        }

        let snapshot = {
            let mut known = self.inner.known_peers.write().await;
            let peer = known.get_mut(&remote_peer_id).ok_or_else(|| {
                PeerError::new(
                    "UNKNOWN_PEER",
                    format!("No peer is known with id {remote_peer_id}."),
                )
            })?;
            peer.status = ConnectionStatus::Disconnected;
            peer.clone()
        };

        self.inner.publish("connectionStatusChanged", &snapshot);
        self.inner.log_activity(
            &format!("Disconnected from peer {remote_peer_id}; trust was retained."),
            "INFO",
        );
        Ok(snapshot)
    }

    pub async fn list_peers(&self) -> Vec<RemotePeerSnapshot> {
        let mut peers: Vec<_> = self
            .inner
            .known_peers
            .read()
            .await
            .values()
            .cloned()
            .collect();
        peers.sort_by_key(|peer| peer.peer_id.to_string());
        peers
    }

    pub fn get_device_name(&self) -> String {
        self.inner
            .device_name
            .try_read()
            .map(|name| name.clone())
            .unwrap_or_else(|_| "Local device".to_owned())
    }

    pub async fn set_device_name(&self, requested_name: &str) -> Result<String, PeerError> {
        let normalized = requested_name.trim_matches(|character: char| (character as u32) <= 0x20);
        if normalized.is_empty()
            || normalized.encode_utf16().count() > 64
            || normalized.chars().any(is_iso_control)
        {
            return Err(PeerError::new(
                "INVALID_DEVICE_NAME",
                "Device name must contain 1 to 64 printable characters.",
            ));
        }
        *self.inner.device_name.write().await = normalized.to_owned();
        self.inner.log_activity(
            &format!("Device name changed to {normalized}"),
            "INFO",
        );
        Ok(normalized.to_owned())
    }

    pub fn get_security_snapshot(&self) -> SecuritySnapshot {
        SecuritySnapshot {
            protocol: TLS_PROTOCOL.to_owned(),
            local_peer_id: self.inner.security.local_peer_id(),
            trusted_peer_ids: self.inner.security.trusted_peer_ids(),
            revoked_peer_ids: self.inner.security.revoked_peer_ids(),
        }
    }

    pub async fn revoke_trusted_peer(
        &self,
        peer_id: Uuid,
    ) -> Result<SecuritySnapshot, PeerError> {
        self.inner.security.revoke_peer_identity(peer_id)?;
        if self.inner.active_connections.read().await.contains_key(&peer_id) {
            self.disconnect_peer(peer_id).await?;
        }
        self.inner.log_activity(
            &format!("Blocked peer identity {peer_id}; trust was revoked."),
            "WARN",
        );
        Ok(self.get_security_snapshot())
    }

    pub async fn forget_trusted_peer(
        &self,
        peer_id: Uuid,
    ) -> Result<SecuritySnapshot, PeerError> {
        self.inner.security.forget_peer_identity(peer_id)?;
        if self.inner.active_connections.read().await.contains_key(&peer_id) {
            self.disconnect_peer(peer_id).await?;
        }
        self.inner.log_activity(
            &format!("Forgot trusted peer {peer_id}; it was not blocked."),
            "INFO",
        );
        Ok(self.get_security_snapshot())
    }

    pub fn restore_revoked_peer(
        &self,
        peer_id: Uuid,
    ) -> Result<SecuritySnapshot, PeerError> {
        self.inner.security.restore_peer_identity(peer_id)?;
        self.inner.log_activity(
            &format!("Restored peer identity {peer_id}; it will be pinned again on next connection."),
            "INFO",
        );
        Ok(self.get_security_snapshot())
    }

    pub fn set_shared_directory(
        &self,
        path: &str,
    ) -> Result<SharedDirectorySnapshot, PeerError> {
        let snapshot = self.inner.shared_directory.set_directory(path)?;
        self.inner.publish("sharedDirectoryChanged", &snapshot);
        self.inner.log_activity("Shared directory configured", "INFO");
        Ok(snapshot)
    }

    pub fn get_shared_directory(&self) -> SharedDirectorySnapshot {
        self.inner.shared_directory.snapshot()
    }

    pub fn list_local_shared_files(&self) -> Result<Vec<SharedFileSnapshot>, PeerError> {
        self.inner.shared_directory.list_files().map_err(Into::into)
    }

    pub async fn list_remote_files(
        &self,
        remote_peer_id: Uuid,
    ) -> Result<Vec<RemoteFileSearchResult>, PeerError> {
        let connection = self
            .inner
            .active_connections
            .read()
            .await
            .get(&remote_peer_id)
            .cloned()
            .filter(|connection| !connection.is_closed())
            .ok_or_else(|| {
                PeerError::new(
                    "PEER_NOT_CONNECTED",
                    "The requested peer is not connected.",
                )
            })?;

        let response = connection
            .send_request(REQUEST_FILE_LIST, Some(json!({})), CONNECT_TIMEOUT)
            .await?;
        let Some(files) = response.get("files").and_then(Value::as_array) else {
            return Err(PeerError::new(
                "INVALID_PEER_RESPONSE",
                "Peer returned an invalid file list.",
            ));
        };

        let mut seen_names = BTreeSet::new();
        let mut result = Vec::with_capacity(files.len());
        for file in files {
            if !file.is_object() {
                return Err(PeerError::new(
                    "INVALID_PEER_RESPONSE",
                    "Peer returned malformed file metadata.",
                ));
            }
            let name = file.get("fileName").and_then(Value::as_str);
            let size = file.get("size").and_then(Value::as_i64);
            let Some(name) = name else {
                return Err(PeerError::new(
                    "INVALID_PEER_RESPONSE",
                    "Peer returned malformed or unsafe file metadata.",
                ));
            };
            if name.encode_utf16().count() > 255
                || !SharedDirectoryService::is_safe_file_name(name)
                || size.is_none_or(|value| value < 0)
            {
                return Err(PeerError::new(
                    "INVALID_PEER_RESPONSE",
                    "Peer returned malformed or unsafe file metadata.",
                ));
            }
            if !seen_names.insert(name.to_owned()) {
                return Err(PeerError::new(
                    "INVALID_PEER_RESPONSE",
                    "Peer returned duplicate file names.",
                ));
            }

            result.push(RemoteFileSearchResult {
                peer_id: remote_peer_id,
                host: connection.remote.host.clone(),
                port: connection.remote.port,
                file_name: name.to_owned(),
                size: size.unwrap_or_default(),
            });
        }
        result.sort_by(|left, right| {
            left.file_name
                .to_lowercase()
                .cmp(&right.file_name.to_lowercase())
                .then_with(|| left.file_name.cmp(&right.file_name))
        });
        Ok(result)
    }

    /// Sends a terminal transfer status to a connected remote peer.
    pub async fn notify_transfer_status(
        &self,
        peer_id: Uuid,
        transfer_id: Uuid,
        file_name: &str,
        status: &str,
        detail: &str,
    ) -> Result<(), PeerError> {
        let connection = self.inner.active_connections.read().await.get(&peer_id).cloned()
            .ok_or_else(|| PeerError::new("PEER_NOT_CONNECTED", "The transfer source is no longer connected."))?;
        connection.send_request(
            TRANSFER_STATUS,
            Some(json!({
                "transferId": transfer_id.to_string(),
                "fileName": file_name,
                "status": status,
                "detail": detail,
            })),
            Duration::from_millis(1_500),
        ).await.map(|_| ())
    }

    pub async fn request_file_info(
        &self,
        remote_peer_id: Uuid,
        file_name: &str,
    ) -> Result<Value, PeerError> {
        self.request_file_info_for_transfer(remote_peer_id, file_name, None).await
    }

    pub async fn request_file_info_for_transfer(
        &self,
        remote_peer_id: Uuid,
        file_name: &str,
        transfer_id: Option<Uuid>,
    ) -> Result<Value, PeerError> {
        if !SharedDirectoryService::is_safe_file_name(file_name)
            || file_name.encode_utf16().count() > 255
        {
            return Err(PeerError::new("INVALID_FILE_NAME", "A safe file name is required."));
        }
        let connection = self
            .inner
            .active_connections
            .read()
            .await
            .get(&remote_peer_id)
            .cloned()
            .filter(|connection| !connection.is_closed())
            .ok_or_else(|| {
                PeerError::new("PEER_NOT_CONNECTED", "The requested peer is not connected.")
            })?;
        let mut payload = json!({"fileName":file_name});
        if let Some(transfer_id) = transfer_id {
            payload["transferId"] = json!(transfer_id.to_string());
        }
        connection
            .send_request(REQUEST_FILE_INFO, Some(payload), FILE_INFO_TIMEOUT)
            .await
    }

    pub async fn request_file_info_for_transfer_with_cancel(
        &self,
        remote_peer_id: Uuid,
        file_name: &str,
        transfer_id: Option<Uuid>,
        cancellation: watch::Receiver<bool>,
    ) -> Result<Value, PeerError> {
        if !SharedDirectoryService::is_safe_file_name(file_name)
            || file_name.encode_utf16().count() > 255
        {
            return Err(PeerError::new("INVALID_FILE_NAME", "A safe file name is required."));
        }
        let connection = self
            .inner
            .active_connections
            .read()
            .await
            .get(&remote_peer_id)
            .cloned()
            .filter(|connection| !connection.is_closed())
            .ok_or_else(|| {
                PeerError::new("PEER_NOT_CONNECTED", "The requested peer is not connected.")
            })?;
        let mut payload = json!({"fileName":file_name});
        if let Some(transfer_id) = transfer_id {
            payload["transferId"] = json!(transfer_id.to_string());
        }
        connection
            .send_request_with_cancel(REQUEST_FILE_INFO, Some(payload), CONNECT_TIMEOUT, cancellation)
            .await
    }

    /// Receives one bounded range from a connected peer. The callback is invoked
    /// for each ordered chunk, allowing the transfer layer to write directly to disk.
    pub async fn download_file_range<F>(
        &self,
        remote_peer_id: Uuid,
        file_name: &str,
        file_size: i64,
        sha256: &str,
        offset: i64,
        length: i64,
        on_chunk: F,
    ) -> Result<(), PeerError>
    where
        F: FnMut(&[u8]) -> Result<(), PeerError>,
    {
        let (_cancel_tx, cancel_rx) = watch::channel(false);
        self.download_file_range_with_cancel(
            remote_peer_id, file_name, file_size, sha256, offset, length, cancel_rx, on_chunk,
        ).await
    }

    pub async fn download_file_range_with_cancel<F>(
        &self,
        remote_peer_id: Uuid,
        file_name: &str,
        file_size: i64,
        sha256: &str,
        offset: i64,
        length: i64,
        cancellation: watch::Receiver<bool>,
        on_chunk: F,
    ) -> Result<(), PeerError>
    where
        F: FnMut(&[u8]) -> Result<(), PeerError>,
    {
        self.download_file_range_for_transfer_with_cancel(
            remote_peer_id, file_name, file_size, sha256, offset, length, None, cancellation, on_chunk,
        ).await
    }

    pub async fn download_file_range_for_transfer_with_cancel<F>(
        &self,
        remote_peer_id: Uuid,
        file_name: &str,
        file_size: i64,
        sha256: &str,
        offset: i64,
        length: i64,
        transfer_id: Option<Uuid>,
        cancellation: watch::Receiver<bool>,
        on_chunk: F,
    ) -> Result<(), PeerError>
    where
        F: FnMut(&[u8]) -> Result<(), PeerError>,
    {
        if !SharedDirectoryService::is_safe_file_name(file_name)
            || file_name.encode_utf16().count() > 255
        {
            return Err(PeerError::new("INVALID_FILE_NAME", "A safe file name is required."));
        }
        let connection = self
            .inner
            .active_connections
            .read()
            .await
            .get(&remote_peer_id)
            .cloned()
            .filter(|connection| !connection.is_closed())
            .ok_or_else(|| PeerError::new("PEER_NOT_CONNECTED", "The requested peer is not connected."))?;
        connection
            .download_file_range_for_transfer_with_cancel(
                file_name, file_size, sha256, offset, length, transfer_id, Duration::from_secs(30), cancellation, on_chunk,
            )
            .await
    }

    pub async fn list_upload_transfers(&self) -> Vec<Value> {
        let connections = self.inner.active_connections.read().await.values().cloned().collect::<Vec<_>>();
        let mut uploads = Vec::new();
        for connection in connections {
            uploads.extend(connection.list_upload_transfers().await);
        }
        uploads.sort_by(|left, right| {
            left.get("startedAt").and_then(Value::as_str)
                .cmp(&right.get("startedAt").and_then(Value::as_str))
        });
        uploads
    }

    pub async fn cancel_upload_transfer(
        &self,
        remote_peer_id: Uuid,
        transfer_id: Uuid,
    ) -> Result<Value, PeerError> {
        let connection = self.inner.active_connections.read().await.get(&remote_peer_id).cloned()
            .filter(|connection| !connection.is_closed())
            .ok_or_else(|| PeerError::new("PEER_NOT_CONNECTED", "The requested peer is not connected."))?;
        connection.cancel_upload_transfer(transfer_id).await
    }

    pub async fn search_files(
        &self,
        keyword: Option<&str>,
        selected_peer_ids: Option<Vec<Uuid>>,
    ) -> Result<FileSearchResponse, PeerError> {
        self.inner.ensure_running()?;
        let normalized_keyword = keyword.unwrap_or_default().trim().to_lowercase();
        if normalized_keyword.len() > 256 {
            return Err(PeerError::new(
                "INVALID_ARGUMENT",
                "Search keyword must not exceed 256 characters.",
            ));
        }

        let mut targets = match selected_peer_ids {
            Some(ids) => ids,
            None => self
                .inner
                .active_connections
                .read()
                .await
                .keys()
                .copied()
                .collect(),
        };
        targets.sort_by_key(|id| id.to_string());
        targets.dedup();

        let mut errors = Vec::new();
        let mut requests = JoinSet::new();
        for target in targets {
            if !self
                .inner
                .active_connections
                .read()
                .await
                .contains_key(&target)
            {
                errors.push(FileSearchError {
                    peer_id: Some(target),
                    code: "PEER_NOT_CONNECTED".to_owned(),
                    message: "The requested peer is not connected.".to_owned(),
                });
                continue;
            }
            let service = self.clone();
            requests.spawn(async move {
                let files = service.list_remote_files(target).await;
                (target, files)
            });
        }

        let mut results = Vec::new();
        while let Some(outcome) = requests.join_next().await {
            match outcome {
                Ok((peer_id, Ok(files))) => {
                    results.extend(files.into_iter().filter(|file| {
                        normalized_keyword.is_empty()
                            || file.file_name.to_lowercase().contains(&normalized_keyword)
                    }));
                    let _ = peer_id;
                }
                Ok((peer_id, Err(error))) => errors.push(FileSearchError {
                    peer_id: Some(peer_id),
                    code: error.code().to_owned(),
                    message: error.message().to_owned(),
                }),
                Err(_) => errors.push(FileSearchError {
                    peer_id: None,
                    code: "INTERNAL_ERROR".to_owned(),
                    message: "Could not refresh a peer's file list.".to_owned(),
                }),
            }
        }

        results.sort_by(|left, right| {
            left.file_name
                .to_lowercase()
                .cmp(&right.file_name.to_lowercase())
                .then_with(|| left.host.cmp(&right.host))
                .then_with(|| left.port.cmp(&right.port))
                .then_with(|| left.peer_id.to_string().cmp(&right.peer_id.to_string()))
        });
        errors.sort_by_key(|error| {
            error
                .peer_id
                .map(|peer_id| peer_id.to_string())
                .unwrap_or_default()
        });
        Ok(FileSearchResponse { results, errors })
    }

    pub async fn close(&self) -> Result<(), PeerError> {
        if self.inner.peer_status() == PeerStatus::Running {
            self.stop_peer().await?;
        }
        Ok(())
    }
}

impl PeerServiceInner {
    pub(super) fn peer_status(&self) -> PeerStatus {
        match self.status.load(Ordering::Acquire) {
            STATUS_STARTING => PeerStatus::Starting,
            STATUS_RUNNING => PeerStatus::Running,
            STATUS_STOPPING => PeerStatus::Stopping,
            _ => PeerStatus::Stopped,
        }
    }

    pub(super) fn set_status(&self, status: PeerStatus) {
        let value = match status {
            PeerStatus::Stopped => STATUS_STOPPED,
            PeerStatus::Starting => STATUS_STARTING,
            PeerStatus::Running => STATUS_RUNNING,
            PeerStatus::Stopping => STATUS_STOPPING,
        };
        self.status.store(value, Ordering::Release);
        let data = json!({
            "peerId": self.peer_id.to_string(),
            "status": format!("{status:?}").to_ascii_uppercase(),
            "bindAddress": self.bind_address.try_read().map(|value| value.clone()).unwrap_or_default(),
            "port": self.listening_port.load(Ordering::Acquire),
        });
        self.publish("peerStatusChanged", &data);
    }

    pub(super) fn reset_after_start_failure(&self) {
        self.listening_port.store(0, Ordering::Release);
        if let Ok(mut bind_address) = self.bind_address.try_write() {
            *bind_address = NetworkAddressResolver::AUTO_BIND_ADDRESS.to_owned();
        }
        self.set_status(PeerStatus::Stopped);
    }

    pub(super) fn snapshot(&self) -> PeerSnapshot {
        let status = self.peer_status();
        let bind_address = self
            .bind_address
            .try_read()
            .map(|value| value.clone())
            .unwrap_or_else(|_| NetworkAddressResolver::AUTO_BIND_ADDRESS.to_owned());
        let port = self.listening_port.load(Ordering::Acquire) as i32;
        let network_addresses: Vec<NetworkAddressSnapshot> =
            if status == PeerStatus::Running {
                NetworkAddressResolver::network_addresses_for(Some(&bind_address))
            } else {
                Vec::new()
            };
        let addresses = network_addresses
            .iter()
            .map(|address| address.address.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        PeerSnapshot {
            peer_id: self.peer_id,
            status,
            bind_address,
            port,
            addresses,
            network_addresses,
        }
    }

    pub(super) fn ensure_running(&self) -> Result<(), PeerError> {
        if self.peer_status() != PeerStatus::Running {
            return Err(PeerError::new(
                "PEER_NOT_RUNNING",
                "Start the local peer before connecting to another peer.",
            ));
        }
        Ok(())
    }

    pub(super) fn open_shared_file_range(
        &self,
        file_name: &str,
        expected_size: i64,
    ) -> Result<SharedFileSource, PeerError> {
        self.ensure_running()?;
        self.shared_directory.open_file_range(file_name, expected_size).map_err(Into::into)
    }

    pub(super) async fn handle_remote_request(
        &self,
        operation: &str,
        payload: &Value,
    ) -> Result<Value, PeerError> {
        self.ensure_running()?;
        match operation {
            REQUEST_FILE_LIST => {
                let files = self.shared_directory.list_files()?;
                serde_json::to_value(files).map(|files| json!({"files":files})).map_err(|error| {
                    PeerError::with_cause(
                        "INTERNAL_ERROR",
                        "Could not serialize the shared file list.",
                        error,
                    )
                })
            }
            TRANSFER_STATUS => {
                let transfer_id = payload.get("transferId").and_then(Value::as_str)
                    .ok_or_else(|| PeerError::new("INVALID_ARGUMENT", "A transfer ID is required."))?;
                let file_name = payload.get("fileName").and_then(Value::as_str)
                    .ok_or_else(|| PeerError::new("INVALID_ARGUMENT", "A file name is required."))?;
                let status = payload.get("status").and_then(Value::as_str)
                    .ok_or_else(|| PeerError::new("INVALID_ARGUMENT", "A transfer status is required."))?;
                let detail = payload.get("detail").and_then(Value::as_str).unwrap_or("Transfer status updated.");
                self.publish("transferStatusReceived", &json!({
                    "transferId": transfer_id,
                    "fileName": file_name,
                    "status": status,
                    "detail": detail,
                }));
                Ok(json!({}))
            }
            REQUEST_FILE_INFO => {
                let name = payload
                    .get("fileName")
                    .and_then(Value::as_str)
                    .ok_or_else(|| PeerError::new(
                        "INVALID_FILE_NAME",
                        "A safe file name is required.",
                    ))?;
                if !SharedDirectoryService::is_safe_file_name(name)
                    || name.encode_utf16().count() > 255
                {
                    return Err(PeerError::new(
                        "INVALID_FILE_NAME",
                        "A safe file name is required.",
                    ));
                }
                // Hashing a shared file may take several seconds (or longer for large
                // files). Keep blocking disk I/O off the Tokio connection read loop,
                // otherwise the peer cannot process requests or stream responses.
                let file_name = name.to_owned();
                let shared_directory = Arc::clone(&self.shared_directory);
                let source: SharedFileSource = tokio::task::spawn_blocking(move || {
                    shared_directory.open_file(&file_name)
                })
                .await
                .map_err(|error| PeerError::with_cause(
                    "FILE_METADATA_WORKER_FAILED",
                    "The file metadata worker terminated unexpectedly.",
                    error,
                ))??;
                Ok(json!({
                    "fileName": source.file_name(),
                    "size": source.size(),
                    "sha256": source.sha256(),
                }))
            }
            _ => Err(PeerError::new(
                "UNKNOWN_OPERATION",
                format!("Unsupported peer operation: {operation}"),
            )),
        }
    }

    async fn register_connection(&self, candidate: Arc<PeerConnection>) -> bool {
        if self.peer_status() != PeerStatus::Running {
            return false;
        }
        let remote_id = candidate.remote.peer_id;
        let preferred_direction = if self.peer_id.to_string() < remote_id.to_string() {
            ConnectionDirection::Outgoing
        } else {
            ConnectionDirection::Incoming
        };

        let mut active = self.active_connections.write().await;
        if let Some(existing) = active.get(&remote_id) {
            if !existing.is_closed()
                && (candidate.direction() != preferred_direction
                    || existing.direction() == preferred_direction)
            {
                return false;
            }
            existing.close_silently();
        }

        active.insert(remote_id, Arc::clone(&candidate));
        drop(active);

        self.known_peers
            .write()
            .await
            .insert(remote_id, candidate.remote.clone());
        self.publish("connectionStatusChanged", &candidate.remote);
        self.log_activity(
            &format!(
                "Connected to peer {} at {}:{}",
                remote_id, candidate.remote.host, candidate.remote.port
            ),
            "INFO",
        );
        true
    }

    pub(super) async fn connection_closed(&self, remote_id: Uuid, connection_id: Uuid) {
        let mut active = self.active_connections.write().await;
        let Some(current) = active.get(&remote_id) else {
            return;
        };
        if current.connection_id != connection_id {
            return;
        }
        active.remove(&remote_id);
        drop(active);

        let mut known = self.known_peers.write().await;
        if let Some(peer) = known.get_mut(&remote_id) {
            peer.status = ConnectionStatus::Disconnected;
            self.publish("connectionStatusChanged", peer);
        }
        self.log_activity(&format!("Disconnected from peer {remote_id}"), "INFO");
    }

    fn find_connected_peer_by_host(
        &self,
        host: &str,
        port: i32,
    ) -> Option<RemotePeerSnapshot> {
        let peers = self.known_peers.try_read().ok()?;
        peers
            .values()
            .find(|peer| {
                peer.status == ConnectionStatus::Connected
                    && peer.host == host
                    && peer.port == port
            })
            .cloned()
    }

    pub(super) fn publish<T: serde::Serialize>(&self, name: &str, data: &T) {
        let value = serde_json::to_value(data).unwrap_or(Value::Null);
        let _ = self.events.send(PeerEvent {
            name: name.to_owned(),
            data: value,
        });
    }

    pub(super) fn log_activity(&self, message: &str, level: &str) {
        let data = json!({
            "id": Uuid::new_v4().to_string(),
            "timestamp": now_rfc3339(),
            "category": "PEER",
            "level": level,
            "message": message,
        });
        let _ = self.events.send(PeerEvent {
            name: "activityLogged".to_owned(),
            data,
        });
    }
}

async fn accept_loop(inner: Arc<PeerServiceInner>, listener: TcpListener) {
    while inner.peer_status() == PeerStatus::Running {
        match listener.accept().await {
            Ok((stream, address)) => {
                if inner.peer_status() != PeerStatus::Running {
                    break;
                }
                let service = Arc::clone(&inner);
                tokio::spawn(async move {
                    handle_incoming(service, stream, address.ip()).await;
                });
            }
            Err(_) if inner.peer_status() != PeerStatus::Running => break,
            Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    }
}

async fn handle_incoming(
    inner: Arc<PeerServiceInner>,
    stream: TcpStream,
    remote_address: IpAddr,
) {
    let acceptor = match inner.security.tls_acceptor() {
        Ok(acceptor) => acceptor,
        Err(_) => return,
    };
    let tls_stream = match timeout(HANDSHAKE_TIMEOUT, acceptor.accept(stream)).await {
        Ok(Ok(stream)) => stream,
        _ => return,
    };

    let remote_certificate = match tls_stream.get_ref().1.peer_certificates()
        .and_then(|certificates| certificates.first()) {
        Some(certificate) => certificate.as_ref().to_vec(),
        None => return,
    };
    let certificate_peer_id = match inner.security
        .peer_id_for_peer_certificate(&remote_certificate) {
        Ok(peer_id) => peer_id,
        Err(_) => return,
    };

    let mut channel = framed_channel(tls_stream);
    let request = match timeout(HANDSHAKE_TIMEOUT, channel.read_json()).await {
        Ok(Ok(Some(frame))) => frame,
        _ => {
            let _ = channel
                .write_json(&PeerProtocol::handshake_rejected("HANDSHAKE_FAILED"))
                .await;
            return;
        }
    };
    let remote = match PeerProtocol::parse_handshake(&request) {
        Ok(remote) => remote,
        Err(error) => {
            let _ = channel
                .write_json(&PeerProtocol::handshake_rejected(error.message()))
                .await;
            return;
        }
    };

    if remote.peer_id == inner.peer_id {
        let _ = channel
            .write_json(&PeerProtocol::handshake_rejected("SELF_CONNECTION"))
            .await;
        return;
    }
    if remote.peer_id != certificate_peer_id {
        let _ = channel
            .write_json(&PeerProtocol::handshake_rejected("PEER_IDENTITY_MISMATCH"))
            .await;
        return;
    }
    let newly_trusted = match inner.security.trust_peer_certificate(remote.peer_id, &remote_certificate) {
        Ok(newly_trusted) => newly_trusted,
        Err(error) => {
            let _ = channel.write_json(&PeerProtocol::handshake_rejected(error.code())).await;
            return;
        }
    };
    if newly_trusted {
        inner.log_activity(
            &format!("Trusted peer {} on first authenticated use (TOFU).", remote.peer_id),
            "WARN",
        );
    }
    if inner.peer_status() != PeerStatus::Running {
        let _ = channel
            .write_json(&PeerProtocol::handshake_rejected("PEER_STOPPING"))
            .await;
        return;
    }

    let snapshot = RemotePeerSnapshot {
        peer_id: remote.peer_id,
        host: remote_address.to_string(),
        port: remote.listening_port,
        direction: ConnectionDirection::Incoming,
        status: ConnectionStatus::Connected,
        connected_at: now_rfc3339(),
        device_name: remote.device_name,
    };
    let (reader, writer) = channel.into_split();
    let connection = Arc::new(PeerConnection::new(
        snapshot,
        ConnectionDirection::Incoming,
        writer,
        inner.events.clone(),
    ));

    if !inner.register_connection(Arc::clone(&connection)).await {
        connection
            .write_control_frame(&PeerProtocol::handshake_rejected(
                "DUPLICATE_OR_NON_PREFERRED_CONNECTION",
            ))
            .await;
        connection.close_silently();
        return;
    }

    let device_name = inner
        .device_name
        .read()
        .await
        .clone();
    let accepted = PeerProtocol::handshake_accepted_with_device_name(
        inner.peer_id,
        inner.listening_port.load(Ordering::Acquire) as i32,
        Some(&device_name),
    )
    .unwrap_or_else(|_| PeerProtocol::handshake_accepted(inner.peer_id, inner.listening_port.load(Ordering::Acquire) as i32));
    connection.write_control_frame(&accepted).await;
    tokio::spawn(connection.run(reader, Arc::downgrade(&inner)));
}

fn protocol_error(error: ProtocolError) -> PeerError {
    let code = error.code().to_owned();
    let message = error.message().to_owned();
    PeerError::with_cause(code, message, error)
}

fn server_name(host: &str) -> Result<ServerName<'static>, PeerError> {
    if let Ok(address) = host.parse::<IpAddr>() {
        return Ok(ServerName::IpAddress(address.into()));
    }
    ServerName::try_from(host.to_owned()).map_err(|error| {
        PeerError::with_cause(
            "INVALID_ADDRESS",
            "Could not construct the TLS peer server name.",
            error,
        )
    })
}

fn resolve_default_device_name() -> String {
    let candidate = std::env::var("HOSTNAME").unwrap_or_else(|_| "Local device".to_owned());
    let candidate = candidate.trim_matches(|character: char| (character as u32) <= 0x20);
    if candidate.is_empty()
        || candidate.encode_utf16().count() > 64
        || candidate.chars().any(is_iso_control)
    {
        "Local device".to_owned()
    } else {
        candidate.to_owned()
    }
}

fn is_iso_control(character: char) -> bool {
    let code = character as u32;
    code <= 0x1f || (0x7f..=0x9f).contains(&code)
}

pub(super) fn now_rfc3339() -> String {
    use time::format_description::well_known::Rfc3339;
    time::OffsetDateTime::now_utc()
        .format(&Rfc3339)
        .unwrap_or_else(|_| "1970-01-01T00:00:00Z".to_owned())
}
