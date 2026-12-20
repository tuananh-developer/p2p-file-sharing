use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Mutex as StdMutex;
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tokio::io::{AsyncRead, AsyncWrite, BufReader};
use tokio::sync::{broadcast, mpsc, watch, Mutex, Notify, oneshot};
use tokio::time::timeout;
use uuid::Uuid;

use crate::model::{ConnectionDirection, RemotePeerSnapshot};
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine as _;
use crate::protocol::{
    FramedJsonChannel, FramedJsonReader, FramedJsonWriter, PeerProtocol, ProtocolFrame,
    CANCEL_TRANSFER, CLOSE_ACKNOWLEDGED, CLOSE_CONNECTION, FILE_CHUNK, FILE_END, REQUEST, REQUEST_FILE_INFO, REQUEST_FILE_RANGE, RESPONSE, TRANSFER_STATUS,
};

use super::error::PeerError;
use super::service::{PeerEvent, PeerServiceInner};

const MAX_UPLOAD_HISTORY: usize = 100;

pub(super) type PeerReader =
    FramedJsonReader<BufReader<Box<dyn AsyncRead + Send + Unpin>>>;
pub(super) type PeerWriter = FramedJsonWriter<Box<dyn AsyncWrite + Send + Unpin>>;

pub(super) fn framed_channel<S>(stream: S) -> FramedJsonChannel<
    BufReader<Box<dyn AsyncRead + Send + Unpin>>,
    Box<dyn AsyncWrite + Send + Unpin>,
>
where
    S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
{
    let (reader, writer) = tokio::io::split(stream);
    let reader: Box<dyn AsyncRead + Send + Unpin> = Box::new(reader);
    let writer: Box<dyn AsyncWrite + Send + Unpin> = Box::new(writer);
    FramedJsonChannel::new(BufReader::new(reader), writer)
}

/// One mutually authenticated peer connection.
///
/// The request writer is shared by all tasks; the read loop owns its reader,
/// allowing requests and responses to proceed concurrently without holding a
/// lock across network reads.

struct UploadTransferSession {
    transfer_id: Uuid,
    peer_id: Uuid,
    peer_name: String,
    peer_host: String,
    file_name: String,
    total_bytes: u64,
    started_at: String,
    sent_bytes: AtomicU64,
    cancelled: AtomicBool,
    status: StdMutex<String>,
    last_published_bytes: AtomicU64,
    last_published_at: StdMutex<Instant>,
}

impl UploadTransferSession {
    fn new(transfer_id: Uuid, peer_id: Uuid, peer_name: String, peer_host: String, file_name: String, total_bytes: u64) -> Self {
        Self {
            transfer_id, peer_id, peer_name, peer_host, file_name, total_bytes,
            started_at: super::service::now_rfc3339(),
            sent_bytes: AtomicU64::new(0),
            cancelled: AtomicBool::new(false),
            status: StdMutex::new("TRANSFERRING".to_owned()),
            last_published_bytes: AtomicU64::new(0),
            last_published_at: StdMutex::new(Instant::now()),
        }
    }
}

pub struct PeerConnection {
    pub(super) connection_id: Uuid,
    pub(super) remote: RemotePeerSnapshot,
    direction: ConnectionDirection,
    writer: Arc<PeerWriter>,
    events: broadcast::Sender<PeerEvent>,
    pending: Mutex<HashMap<String, oneshot::Sender<Result<Value, PeerError>>>>,
    incoming_transfers: Mutex<HashMap<String, mpsc::Sender<Value>>>,
    outbound_transfers: Arc<Mutex<HashMap<String, Arc<AtomicBool>>>>,
    outbound_transfer_ids: Mutex<HashMap<String, Uuid>>,
    upload_transfers: Mutex<HashMap<Uuid, Arc<UploadTransferSession>>>,
    closed: AtomicBool,
    close_notify: Notify,
}

impl PeerConnection {
    pub(super) fn new(
        remote: RemotePeerSnapshot,
        direction: ConnectionDirection,
        writer: PeerWriter,
        events: broadcast::Sender<PeerEvent>,
    ) -> Self {
        Self {
            connection_id: Uuid::new_v4(),
            remote,
            direction,
            writer: Arc::new(writer),
            events,
            pending: Mutex::new(HashMap::new()),
            incoming_transfers: Mutex::new(HashMap::new()),
            outbound_transfers: Arc::new(Mutex::new(HashMap::new())),
            outbound_transfer_ids: Mutex::new(HashMap::new()),
            upload_transfers: Mutex::new(HashMap::new()),
            closed: AtomicBool::new(false),
            close_notify: Notify::new(),
        }
    }


    pub async fn list_upload_transfers(&self) -> Vec<Value> {
        let sessions = self.upload_transfers.lock().await.values().cloned().collect::<Vec<_>>();
        let mut snapshots = sessions.iter()
            .map(|session| self.upload_snapshot(session, "Outgoing upload session."))
            .collect::<Vec<_>>();
        snapshots.sort_by(|left, right| {
            left.get("startedAt").and_then(Value::as_str)
                .cmp(&right.get("startedAt").and_then(Value::as_str))
        });
        snapshots
    }

    /// Cancels an active outgoing upload without closing the peer connection.
    pub async fn cancel_upload_transfer(
        &self,
        transfer_id: Uuid,
    ) -> Result<Value, PeerError> {
        let session = self.upload_transfers.lock().await.get(&transfer_id).cloned()
            .ok_or_else(|| PeerError::new("UNKNOWN_UPLOAD", "No outgoing upload exists with this ID."))?;
        {
            let status = session.status.lock().map_err(|_| PeerError::new("INTERNAL_ERROR", "Upload status lock was poisoned."))?;
            if status.as_str() != "TRANSFERRING" {
                return Err(PeerError::new("UPLOAD_ALREADY_FINISHED", "The outgoing upload is no longer active."));
            }
        }
        session.cancelled.store(true, Ordering::Release);
        let active_ids: Vec<String> = self.outbound_transfer_ids.lock().await.iter()
            .filter_map(|(request_id, id)| (*id == transfer_id).then(|| request_id.clone()))
            .collect();
        let active = self.outbound_transfers.lock().await;
        for request_id in active_ids {
            if let Some(cancelled) = active.get(&request_id) {
                cancelled.store(true, Ordering::Release);
            }
        }
        drop(active);
        let detail = "Upload stopped by this device. The receiver can resume from its saved ranges.";
        self.publish_upload_status(&session, "CANCELLED", detail);
        Ok(self.upload_snapshot(&session, detail))
    }

    pub fn remote_peer(&self) -> &RemotePeerSnapshot {
        &self.remote
    }

    pub fn direction(&self) -> ConnectionDirection {
        self.direction
    }

    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    pub(super) async fn write_control_frame(&self, frame: &ProtocolFrame) {
        let _ = self.writer.write_json(frame).await;
    }

    pub async fn send_request(
        &self,
        operation: &str,
        payload: Option<Value>,
        timeout_duration: Duration,
    ) -> Result<Value, PeerError> {
        let (_cancel_tx, cancellation) = watch::channel(false);
        self.send_request_with_cancel(operation, payload, timeout_duration, cancellation).await
    }

    pub async fn send_request_with_cancel(
        &self,
        operation: &str,
        payload: Option<Value>,
        timeout_duration: Duration,
        mut cancellation: watch::Receiver<bool>,
    ) -> Result<Value, PeerError> {
        if self.is_closed() {
            return Err(PeerError::new(
                "PEER_NOT_CONNECTED",
                "The requested peer is not connected.",
            ));
        }
        if *cancellation.borrow() {
            return Err(PeerError::new("TRANSFER_CANCELLED", "The peer request was cancelled."));
        }

        let request_id = Uuid::new_v4().to_string();
        let (sender, receiver) = oneshot::channel();
        self.pending.lock().await.insert(request_id.clone(), sender);

        let frame = PeerProtocol::request(&request_id, operation, payload);
        let write_result = tokio::select! {
            changed = cancellation.changed() => {
                let _ = changed;
                Err(PeerError::new("TRANSFER_CANCELLED", "The peer request was cancelled."))
            }
            result = self.writer.write_json(&frame) => {
                result.map_err(|error| PeerError::with_cause(
                    "CONNECTION_CLOSED",
                    "Could not send a request to the remote peer.",
                    error,
                ))
            }
        };
        if let Err(error) = write_result {
            self.pending.lock().await.remove(&request_id);
            return Err(error);
        }

        let result = tokio::select! {
            changed = cancellation.changed() => {
                let _ = changed;
                Err(PeerError::new("TRANSFER_CANCELLED", "The peer request was cancelled."))
            }
            response = timeout(timeout_duration, receiver) => {
                match response {
                    Ok(Ok(result)) => result,
                    Ok(Err(_)) => Err(PeerError::new(
                        "CONNECTION_CLOSED",
                        "The peer connection closed before the response arrived.",
                    )),
                    Err(_) => Err(PeerError::new(
                        "REQUEST_TIMEOUT",
                        "The remote peer did not respond before the request timed out.",
                    )),
                }
            }
        };
        if result.is_err() {
            self.pending.lock().await.remove(&request_id);
        }
        result
    }


    /// Downloads one bounded file range using the protocol-v1 FILE_CHUNK/FILE_END
    /// frames. Chunks are delivered to the caller in sequence and never buffered
    /// as one complete range in memory.
    pub async fn download_file_range<F>(
        &self,
        file_name: &str,
        file_size: i64,
        sha256: &str,
        offset: i64,
        length: i64,
        timeout_duration: Duration,
        on_chunk: F,
    ) -> Result<(), PeerError>
    where
        F: FnMut(&[u8]) -> Result<(), PeerError>,
    {
        let (_cancel_tx, cancel_rx) = watch::channel(false);
        self.download_file_range_with_cancel(
            file_name, file_size, sha256, offset, length, timeout_duration, cancel_rx, on_chunk,
        ).await
    }

    pub async fn download_file_range_with_cancel<F>(
        &self,
        file_name: &str,
        file_size: i64,
        sha256: &str,
        offset: i64,
        length: i64,
        timeout_duration: Duration,
        cancellation: watch::Receiver<bool>,
        on_chunk: F,
    ) -> Result<(), PeerError>
    where
        F: FnMut(&[u8]) -> Result<(), PeerError>,
    {
        self.download_file_range_for_transfer_with_cancel(
            file_name, file_size, sha256, offset, length, None, timeout_duration, cancellation, on_chunk,
        ).await
    }

    pub async fn download_file_range_for_transfer_with_cancel<F>(
        &self,
        file_name: &str,
        file_size: i64,
        sha256: &str,
        offset: i64,
        length: i64,
        transfer_id: Option<Uuid>,
        timeout_duration: Duration,
        mut cancellation: watch::Receiver<bool>,
        mut on_chunk: F,
    ) -> Result<(), PeerError>
    where
        F: FnMut(&[u8]) -> Result<(), PeerError>,
    {
        const MAX_RANGE_BYTES: i64 = 4 * 1024 * 1024;
        const MAX_CHUNK_BYTES: usize = 24 * 1024;
        if self.is_closed() {
            return Err(PeerError::new("PEER_NOT_CONNECTED", "The requested peer is not connected."));
        }
        if file_name.trim().is_empty()
            || file_size < 0
            || sha256.len() != 64
            || !sha256.bytes().all(|byte| byte.is_ascii_hexdigit())
            || offset < 0
            || length < 1
            || length > MAX_RANGE_BYTES
            || offset > file_size
            || length > file_size - offset
        {
            return Err(PeerError::new("INVALID_ARGUMENT", "A valid file range and metadata are required."));
        }
        if *cancellation.borrow() {
            return Err(PeerError::new("TRANSFER_CANCELLED", "The file range was cancelled."));
        }

        let request_id = Uuid::new_v4().to_string();
        let (response_tx, response_rx) = oneshot::channel();
        let (frame_tx, mut frame_rx) = mpsc::channel(4);
        self.pending.lock().await.insert(request_id.clone(), response_tx);
        self.incoming_transfers.lock().await.insert(request_id.clone(), frame_tx);

        let mut payload = json!({
            "fileName": file_name,
            "size": file_size,
            "sha256": sha256,
            "offset": offset,
            "length": length
        });
        if let Some(transfer_id) = transfer_id {
            payload["transferId"] = json!(transfer_id.to_string());
        }
        if let Err(error) = self.writer.write_json(&PeerProtocol::request(
            &request_id, REQUEST_FILE_RANGE, Some(payload),
        )).await {
            self.pending.lock().await.remove(&request_id);
            self.incoming_transfers.lock().await.remove(&request_id);
            return Err(PeerError::with_cause("CONNECTION_CLOSED", "Could not request a file range.", error));
        }

        let result = async {
            let response = tokio::select! {
                changed = cancellation.changed() => {
                    let _ = changed;
                    return Err(PeerError::new("TRANSFER_CANCELLED", "The file range was cancelled."));
                }
                response = timeout(timeout_duration, response_rx) => {
                    response
                        .map_err(|_| PeerError::new("REQUEST_TIMEOUT", "The peer did not accept the file range in time."))?
                        .map_err(|_| PeerError::new("CONNECTION_CLOSED", "The peer disconnected before range metadata arrived."))??
                }
            };
            let data = &response;
            if !data.is_object()
                || data.get("fileName").and_then(Value::as_str) != Some(file_name)
                || data.get("size").and_then(Value::as_i64) != Some(file_size)
                || data.get("sha256").and_then(Value::as_str).map(|v| !v.eq_ignore_ascii_case(sha256)).unwrap_or(true)
                || data.get("offset").and_then(Value::as_i64) != Some(offset)
                || data.get("length").and_then(Value::as_i64) != Some(length)
            {
                return Err(PeerError::new("INVALID_PEER_RESPONSE", "The peer accepted a different file range."));
            }

            let mut received = 0_i64;
            let mut sequence = 0_i64;
            loop {
                let frame = tokio::select! {
                    changed = cancellation.changed() => {
                        let _ = changed;
                        return Err(PeerError::new("TRANSFER_CANCELLED", "The file range was cancelled."));
                    }
                    frame = timeout(timeout_duration, frame_rx.recv()) => {
                        frame
                            .map_err(|_| PeerError::new("TRANSFER_TIMEOUT", "No range data arrived before the transfer timed out."))?
                            .ok_or_else(|| PeerError::new("CONNECTION_CLOSED", "The peer disconnected during the range transfer."))?
                    }
                };
                if frame.get("protocolVersion").and_then(Value::as_i64) != Some(1) {
                    return Err(PeerError::new("INVALID_PEER_RESPONSE", "The peer sent an unsupported transfer frame."));
                }
                match frame.get("type").and_then(Value::as_str).unwrap_or("") {
                    FILE_CHUNK => {
                        if frame.get("sequence").and_then(Value::as_i64) != Some(sequence) {
                            return Err(PeerError::new("INVALID_PEER_RESPONSE", "The peer sent an out-of-order range chunk."));
                        }
                        let encoded = frame.get("data").and_then(Value::as_str)
                            .ok_or_else(|| PeerError::new("INVALID_PEER_RESPONSE", "The peer sent an invalid range chunk."))?;
                        let bytes = BASE64.decode(encoded)
                            .map_err(|error| PeerError::with_cause("INVALID_PEER_RESPONSE", "The peer sent invalid base64 range data.", error))?;
                        if bytes.is_empty() || bytes.len() > MAX_CHUNK_BYTES || received + bytes.len() as i64 > length {
                            return Err(PeerError::new("INVALID_PEER_RESPONSE", "The peer sent an out-of-range chunk."));
                        }
                        on_chunk(&bytes)?;
                        received += bytes.len() as i64;
                        sequence += 1;
                    }
                    FILE_END => {
                        if frame.get("success").and_then(Value::as_bool) != Some(true) {
                            let error = frame.get("error").unwrap_or(&Value::Null);
                            return Err(PeerError::new(
                                error.get("code").and_then(Value::as_str).unwrap_or("TRANSFER_FAILED"),
                                error.get("message").and_then(Value::as_str).unwrap_or("The source could not finish the range."),
                            ));
                        }
                        if frame.get("totalBytes").and_then(Value::as_i64) != Some(received) || received != length {
                            return Err(PeerError::new("TRANSFER_SIZE_MISMATCH", "The received range length is incorrect."));
                        }
                        return Ok(());
                    }
                    _ => return Err(PeerError::new("INVALID_PEER_RESPONSE", "The peer sent an unexpected transfer frame.")),
                }
            }
        }.await;

        if result.is_err() {
            let _ = self.writer.write_json(&PeerProtocol::cancel_transfer(&request_id)).await;
        }
        self.pending.lock().await.remove(&request_id);
        self.incoming_transfers.lock().await.remove(&request_id);
        result
    }

    async fn dispatch_transfer_frame(&self, frame: &Value) {
        let Some(request_id) = frame.get("requestId").and_then(Value::as_str) else { return; };
        if request_id.is_empty() || request_id.len() > 128 { return; }
        if let Some(sender) = self.incoming_transfers.lock().await.get(request_id).cloned() {
            let _ = sender.send(frame.clone()).await;
        }
    }

    async fn cancel_outbound_transfer(&self, frame: &Value) {
        let Some(request_id) = frame.get("requestId").and_then(Value::as_str) else { return; };
        if let Some(cancelled) = self.outbound_transfers.lock().await.get(request_id) {
            cancelled.store(true, Ordering::Release);
        }
    }

    async fn stream_file_range(self: &Arc<Self>, service: &PeerServiceInner, request_id: &str, payload: &Value) {
        const MAX_RANGE_BYTES: i64 = 4 * 1024 * 1024;
        const CHUNK_BYTES: usize = 24 * 1024;
        let file_name = payload.get("fileName").and_then(Value::as_str);
        let size = payload.get("size").and_then(Value::as_i64);
        let sha256 = payload.get("sha256").and_then(Value::as_str);
        let offset = payload.get("offset").and_then(Value::as_i64);
        let length = payload.get("length").and_then(Value::as_i64);
        let transfer_id_value = payload.get("transferId");
        let transfer_id = match transfer_id_value {
            None | Some(Value::Null) => None,
            Some(Value::String(value)) => match Uuid::parse_str(value) {
                Ok(id) => Some(id),
                Err(_) => {
                    self.write_request_error(request_id, "INVALID_REQUEST", "A valid transfer ID is required.").await;
                    return;
                }
            },
            Some(_) => {
                self.write_request_error(request_id, "INVALID_REQUEST", "A valid transfer ID is required.").await;
                return;
            }
        };
        let upload = if let Some(id) = transfer_id {
            self.upload_transfers.lock().await.get(&id).cloned()
        } else {
            None
        };
        let (Some(file_name), Some(size), Some(sha256), Some(offset), Some(length)) =
            (file_name, size, sha256, offset, length) else {
                self.write_request_error(request_id, "INVALID_REQUEST", "A valid file range request is required.").await;
                return;
            };
        if size < 0 || offset < 0 || length < 1 || length > MAX_RANGE_BYTES
            || offset > size || length > size - offset
            || sha256.len() != 64 || !sha256.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            self.write_request_error(request_id, "INVALID_REQUEST", "A valid file range request is required.").await;
            return;
        }
        if upload.as_ref().is_some_and(|session| session.cancelled.load(Ordering::Acquire)) {
            self.write_request_error(request_id, "TRANSFER_CANCELLED", "The upload was cancelled.").await;
            return;
        }
        let mut source = match service.open_shared_file_range(file_name, size) {
            Ok(source) => source,
            Err(error) => {
                self.write_request_error(request_id, error.code(), error.message()).await;
                return;
            }
        };
        if let Err(error) = source.position(offset) {
            self.write_request_error(request_id, "FILE_IO_ERROR", "Could not seek to the requested file range.").await;
            let _ = error;
            return;
        }

        let response = PeerProtocol::success_response(request_id, Some(json!({
            "fileName": file_name, "size": size, "sha256": sha256.to_ascii_lowercase(),
            "offset": offset, "length": length
        })));
        if self.writer.write_json(&response).await.is_err() { return; }

        let cancelled = Arc::new(AtomicBool::new(false));
        self.outbound_transfers.lock().await.insert(request_id.to_owned(), Arc::clone(&cancelled));
        let writer = Arc::clone(&self.writer);
        let active_transfers = Arc::clone(&self.outbound_transfers);
        let connection = Arc::clone(self);
        let upload_for_task = upload.clone();
        if let Some(transfer_id) = transfer_id {
            self.outbound_transfer_ids.lock().await.insert(request_id.to_owned(), transfer_id);
        }
        let request_id = request_id.to_owned();
        tokio::spawn(async move {
            let mut sent = 0_i64;
            let mut sequence = 0_i64;
            let mut buffer = vec![0_u8; CHUNK_BYTES];
            let outcome: Result<(), PeerError> = loop {
                if cancelled.load(Ordering::Acquire) {
                    break Err(PeerError::new("TRANSFER_CANCELLED", "The range transfer was cancelled."));
                }
                if sent == length { break Ok(()); }
                let capacity = buffer.len().min((length - sent) as usize);
                let read = match source.read(&mut buffer[..capacity]) {
                    Ok(read) => read,
                    Err(error) => break Err(PeerError::with_cause("FILE_IO_ERROR", "Could not read the requested file range.", error)),
                };
                if read == 0 { break Err(PeerError::new("FILE_CHANGED", "The source file changed during range transfer.")); }
                let encoded = BASE64.encode(&buffer[..read]);
                if writer.write_json(&PeerProtocol::file_chunk(&request_id, sequence, &encoded)).await.is_err() {
                    break Err(PeerError::new("CONNECTION_CLOSED", "Could not send file data to the peer."));
                }
                sent += read as i64;
                sequence += 1;
                connection.record_upload_progress(upload_for_task.as_ref(), read as u64);
            };
            active_transfers.lock().await.remove(&request_id);
            connection.outbound_transfer_ids.lock().await.remove(&request_id);
            if outcome.is_ok() && source.current_size().ok() != Some(size) {
                let _ = writer.write_json(&PeerProtocol::file_end(&request_id, false, sent, Some("FILE_CHANGED"), Some("The source file changed during range transfer."))).await;
            } else if let Err(error) = outcome {
                let _ = writer.write_json(&PeerProtocol::file_end(&request_id, false, sent, Some(error.code()), Some(error.message()))).await;
            } else {
                let _ = writer.write_json(&PeerProtocol::file_end(&request_id, true, sent, None, None)).await;
                if let Some(session) = upload_for_task.as_ref() {
                    connection.publish_upload_progress(session, true);
                }
            }
        });
    }

    pub async fn close(&self) {
        if !self.is_closed() {
            let _ = self.writer.write_json(&PeerProtocol::close_connection()).await;
            self.mark_closed();
        }
    }

    pub(super) fn close_silently(&self) {
        self.mark_closed();
    }

    fn mark_closed(&self) {
        if !self.closed.swap(true, Ordering::AcqRel) {
            self.close_notify.notify_waiters();
        }
    }

    pub(super) async fn run(
        self: Arc<Self>,
        mut reader: PeerReader,
        service: std::sync::Weak<PeerServiceInner>,
    ) {
        loop {
            let incoming = tokio::select! {
                _ = self.close_notify.notified() => break,
                frame = reader.read_json() => frame,
            };

            let frame = match incoming {
                Ok(Some(frame)) => frame,
                Ok(None) | Err(_) => break,
            };

            let frame_type = frame.get("type").and_then(Value::as_str).unwrap_or("");
            match frame_type {
                RESPONSE => self.complete_pending_response(&frame).await,
                FILE_CHUNK | FILE_END => self.dispatch_transfer_frame(&frame).await,
                CANCEL_TRANSFER => self.cancel_outbound_transfer(&frame).await,
                REQUEST => {
                    if let Some(service) = service.upgrade() {
                        self.process_remote_request(&service, &frame).await;
                    } else {
                        break;
                    }
                }
                CLOSE_CONNECTION => {
                    let _ = self.writer.write_json(&PeerProtocol::close_acknowledged()).await;
                    break;
                }
                CLOSE_ACKNOWLEDGED => break,
                _ => {
                    // File streaming frames are migrated with the transfer package.
                    // Unknown or out-of-order frames are not accepted as requests.
                    break;
                }
            }
        }

        self.interrupt_uploads().await;
        self.mark_closed();
        {
            let mut active = self.outbound_transfers.lock().await;
            for cancelled in active.values() { cancelled.store(true, Ordering::Release); }
            active.clear();
        }
        self.outbound_transfer_ids.lock().await.clear();
        self.incoming_transfers.lock().await.clear();
        let mut pending = self.pending.lock().await;
        for (_, sender) in pending.drain() {
            let _ = sender.send(Err(PeerError::new(
                "CONNECTION_CLOSED",
                "The peer connection was closed.",
            )));
        }
        drop(pending);

        if let Some(service) = service.upgrade() {
            service.connection_closed(self.remote.peer_id, self.connection_id).await;
        }
    }


    async fn begin_upload_transfer(
        &self,
        payload: &Value,
        response: &Value,
    ) {
        let Some(transfer_id) = payload.get("transferId").and_then(Value::as_str)
            .and_then(|value| Uuid::parse_str(value).ok()) else { return; };
        let Some(file_name) = payload.get("fileName").and_then(Value::as_str) else { return; };
        let Some(total_bytes) = response.get("size").and_then(Value::as_u64) else { return; };
        let session = Arc::new(UploadTransferSession::new(
            transfer_id, self.remote.peer_id, self.remote.device_name.clone(),
            self.remote.host.clone(), file_name.to_owned(), total_bytes,
        ));
        let mut sessions = self.upload_transfers.lock().await;
        sessions.insert(transfer_id, Arc::clone(&session));
        if sessions.len() > MAX_UPLOAD_HISTORY {
            let mut terminal: Vec<(Uuid, String)> = sessions.iter()
                .filter_map(|(id, existing)| {
                    let status = existing.status.lock().ok()?;
                    matches!(status.as_str(), "COMPLETED" | "FAILED" | "CANCELLED" | "PAUSED" | "INTERRUPTED")
                        .then(|| (*id, existing.started_at.clone()))
                })
                .collect();
            terminal.sort_by(|left, right| left.1.cmp(&right.1));
            for (id, _) in terminal {
                if sessions.len() <= MAX_UPLOAD_HISTORY { break; }
                sessions.remove(&id);
            }
        }
        drop(sessions);
        self.publish_upload_status(
            &session, "TRANSFERRING",
            &format!("{} ({}) requested {}.", self.remote.device_name, self.remote.host, file_name),
        );
    }

    fn record_upload_progress(
        &self,
        session: Option<&Arc<UploadTransferSession>>,
        bytes: u64,
    ) {
        let Some(session) = session else { return; };
        if bytes == 0 || session.status.lock().map(|status| status.as_str() != "TRANSFERRING").unwrap_or(true) {
            return;
        }
        session.sent_bytes.fetch_add(bytes, Ordering::AcqRel);
        self.publish_upload_progress(session, false);
    }

    fn publish_upload_progress(
        &self,
        session: &Arc<UploadTransferSession>,
        force: bool,
    ) {
        if session.status.lock().map(|status| status.as_str() != "TRANSFERRING").unwrap_or(true) {
            return;
        }
        let now = Instant::now();
        let sent = session.sent_bytes.load(Ordering::Acquire);
        let mut last_at = match session.last_published_at.lock() {
            Ok(value) => value,
            Err(_) => return,
        };
        let last_bytes = session.last_published_bytes.load(Ordering::Acquire);
        if !force && sent.saturating_sub(last_bytes) < 1024 * 1024
            && now.duration_since(*last_at) < Duration::from_millis(250) {
            return;
        }
        session.last_published_bytes.store(sent, Ordering::Release);
        *last_at = now;
        drop(last_at);
        let _ = self.events.send(PeerEvent {
            name: "uploadTransferProgress".to_owned(),
            data: self.upload_snapshot(
            session, &format!("Transferring {} to {}.", session.file_name, session.peer_name),
            ),
        });
    }

    fn publish_upload_status(
        &self,
        session: &Arc<UploadTransferSession>,
        status: &str,
        detail: &str,
    ) {
        let Ok(mut current) = session.status.lock() else { return; };
        if matches!(current.as_str(), "COMPLETED" | "FAILED" | "CANCELLED" | "PAUSED" | "INTERRUPTED") {
            return;
        }
        *current = status.to_owned();
        drop(current);
        let _ = self.events.send(PeerEvent {
            name: "uploadTransferStatusChanged".to_owned(),
            data: self.upload_snapshot(session, detail),
        });
    }

    async fn apply_remote_transfer_status(
        &self,
        payload: &Value,
    ) {
        let Some(transfer_id) = payload.get("transferId").and_then(Value::as_str)
            .and_then(|value| Uuid::parse_str(value).ok()) else { return; };
        let Some(file_name) = payload.get("fileName").and_then(Value::as_str) else { return; };
        let Some(status) = payload.get("status").and_then(Value::as_str) else { return; };
        if !matches!(status, "COMPLETED" | "FAILED" | "CANCELLED" | "PAUSED") { return; }
        let detail = payload.get("detail").and_then(Value::as_str)
            .unwrap_or("The receiving peer reported a transfer status.");
        let session = self.upload_transfers.lock().await.get(&transfer_id).cloned();
        if let Some(session) = session {
            if session.file_name == file_name {
                if matches!(status, "FAILED" | "CANCELLED" | "PAUSED") {
                    session.cancelled.store(true, Ordering::Release);
                    self.stop_upload_ranges(transfer_id).await;
                }
                self.publish_upload_status(&session, status, detail);
            }
        }
    }

    async fn stop_upload_ranges(&self, transfer_id: Uuid) {
        let active_ids: Vec<String> = self.outbound_transfer_ids.lock().await.iter()
            .filter_map(|(request_id, id)| (*id == transfer_id).then(|| request_id.clone()))
            .collect();
        let active = self.outbound_transfers.lock().await;
        for request_id in active_ids {
            if let Some(cancelled) = active.get(&request_id) {
                cancelled.store(true, Ordering::Release);
            }
        }
    }

    fn upload_snapshot(&self, session: &UploadTransferSession, detail: &str) -> Value {
        let status = session.status.lock().map(|value| value.clone()).unwrap_or_else(|_| "FAILED".to_owned());
        json!({
            "transferId": session.transfer_id.to_string(),
            "peerId": session.peer_id.to_string(),
            "peerName": session.peer_name,
            "peerHost": session.peer_host,
            "fileName": session.file_name,
            "sentBytes": session.sent_bytes.load(Ordering::Acquire),
            "totalBytes": session.total_bytes,
            "status": status,
            "detail": detail,
            "startedAt": session.started_at,
            "updatedAt": super::service::now_rfc3339(),
        })
    }

    async fn interrupt_uploads(&self) {
        let sessions = self.upload_transfers.lock().await.values().cloned().collect::<Vec<_>>();
        for session in sessions {
            self.publish_upload_status(
                &session, "INTERRUPTED",
                &format!("Connection to {} ({}) was interrupted.", session.peer_name, session.peer_host),
            );
        }
    }

    async fn complete_pending_response(&self, frame: &Value) {
        let Some(request_id) = frame.get("requestId").and_then(Value::as_str) else {
            return;
        };
        if request_id.trim().is_empty() || request_id.len() > 128 {
            return;
        }
        let Some(sender) = self.pending.lock().await.remove(request_id) else {
            return;
        };

        if frame.get("protocolVersion").and_then(Value::as_i64) != Some(1) {
            let _ = sender.send(Err(PeerError::new(
                "INVALID_PEER_RESPONSE",
                "Peer returned an unsupported response version.",
            )));
            return;
        }

        if frame.get("success").and_then(Value::as_bool) == Some(true) {
            let data = frame.get("data").cloned().unwrap_or_else(|| json!({}));
            let _ = sender.send(Ok(data));
        } else {
            let error = frame.get("error").unwrap_or(&Value::Null);
            let code = error
                .get("code")
                .and_then(Value::as_str)
                .unwrap_or("PEER_REQUEST_FAILED");
            let message = error
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("Peer request failed.");
            let _ = sender.send(Err(PeerError::new(code, message)));
        }
    }

    async fn process_remote_request(self: &Arc<Self>, service: &PeerServiceInner, frame: &ProtocolFrame) {
        let Some(request_id) = frame.get("requestId").and_then(Value::as_str) else {
            self.mark_closed();
            return;
        };
        if request_id.trim().is_empty() || request_id.len() > 128 {
            self.mark_closed();
            return;
        }

        if frame.get("protocolVersion").and_then(Value::as_i64) != Some(1) {
            self.write_request_error(
                request_id,
                "UNSUPPORTED_PROTOCOL_VERSION",
                "Unsupported request protocol version.",
            )
            .await;
            return;
        }

        let Some(operation) = frame.get("operation").and_then(Value::as_str) else {
            self.write_request_error(
                request_id,
                "INVALID_REQUEST",
                "Request operation and object payload are required.",
            )
            .await;
            return;
        };
        let Some(payload) = frame.get("payload").filter(|value| value.is_object()) else {
            self.write_request_error(
                request_id,
                "INVALID_REQUEST",
                "Request operation and object payload are required.",
            )
            .await;
            return;
        };

        if operation == REQUEST_FILE_RANGE {
            self.stream_file_range(service, request_id, payload).await;
            return;
        }

        let metadata_name = (operation == REQUEST_FILE_INFO)
            .then(|| payload.get("fileName").and_then(Value::as_str))
            .flatten()
            .unwrap_or("<invalid filename>");
        if operation == REQUEST_FILE_INFO {
            service.log_activity(
                &format!("Received file metadata request for '{}' from {}.", metadata_name, self.remote.device_name),
                "INFO",
            );
        }

        let result = service.handle_remote_request(operation, payload).await;
        if operation == REQUEST_FILE_INFO {
            match &result {
                Ok(data) => service.log_activity(
                    &format!(
                        "Prepared metadata for '{}' ({} bytes) for {}.",
                        metadata_name,
                        data.get("size").and_then(Value::as_u64).unwrap_or_default(),
                        self.remote.device_name,
                    ),
                    "INFO",
                ),
                Err(error) => service.log_activity(
                    &format!("Could not prepare metadata for '{}' for {}: {}", metadata_name, self.remote.device_name, error),
                    "ERROR",
                ),
            }
        }
        if let Ok(data) = &result {
            if operation == REQUEST_FILE_INFO {
                self.begin_upload_transfer(payload, data).await;
            } else if operation == TRANSFER_STATUS {
                self.apply_remote_transfer_status(payload).await;
            }
        }
        match result {
            Ok(data) => {
                let response = PeerProtocol::success_response(request_id, Some(data));
                let _ = self.writer.write_json(&response).await;
            }
            Err(error) => self
                .write_request_error(request_id, error.code(), error.message())
                .await,
        }
    }

    async fn write_request_error(&self, request_id: &str, code: &str, message: &str) {
        let response = PeerProtocol::error_response(request_id, Some(code), Some(message));
        let _ = self.writer.write_json(&response).await;
    }
}

#[cfg(test)]
mod transfer_disconnect_tests {
    use super::*;
    use crate::model::ConnectionStatus;
    use tokio::io::BufReader;

    #[tokio::test]
    async fn remote_disconnect_drains_pending_file_metadata_request() {
        let (local_stream, remote_stream) = tokio::io::duplex(16 * 1024);
        let (reader, writer) = framed_channel(local_stream).into_split();
        let (remote_read, remote_write) = tokio::io::split(remote_stream);
        let mut remote_reader = FramedJsonReader::new(BufReader::new(remote_read));

        let remote = RemotePeerSnapshot::with_default_device_name(
            Uuid::new_v4(),
            "127.0.0.1",
            37_611,
            ConnectionDirection::Outgoing,
            ConnectionStatus::Connected,
            "2026-12-19T00:00:00Z",
        );
        let (events, _) = broadcast::channel(16);
        let connection = Arc::new(PeerConnection::new(remote, ConnectionDirection::Outgoing, writer, events));

        let run_connection = Arc::clone(&connection);
        let run = tokio::spawn(async move {
            run_connection.run(reader, std::sync::Weak::new()).await;
        });

        let request_connection = Arc::clone(&connection);
        let request = tokio::spawn(async move {
            request_connection.send_request(
                REQUEST_FILE_INFO,
                Some(json!({ "fileName": "source.bin", "transferId": Uuid::new_v4().to_string() })),
                Duration::from_secs(5),
            ).await
        });

        let frame = timeout(Duration::from_secs(2), remote_reader.read_json())
            .await
            .expect("metadata request is written to the transport")
            .expect("request frame is valid")
            .expect("request frame is present");
        assert_eq!(frame.get("operation").and_then(Value::as_str), Some(REQUEST_FILE_INFO));

        // Simulate the remote peer disappearing without sending a response.
        // The read loop must drain its pending oneshot instead of waiting for
        // the metadata request timeout.
        drop(remote_reader);
        drop(remote_write);
        let error = timeout(Duration::from_secs(2), request)
            .await
            .expect("pending metadata request is released on disconnect")
            .expect("request task does not panic")
            .expect_err("metadata lookup must fail when the peer disconnects");
        assert_eq!(error.code(), "CONNECTION_CLOSED");

        timeout(Duration::from_secs(2), run)
            .await
            .expect("connection reader exits after the remote disconnect")
            .expect("connection reader does not panic");
    }
}
