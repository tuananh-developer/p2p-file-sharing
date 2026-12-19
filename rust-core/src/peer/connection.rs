use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use serde_json::{json, Value};
use tokio::io::{AsyncRead, AsyncWrite, BufReader};
use tokio::sync::{mpsc, watch, Mutex, Notify, oneshot};
use tokio::time::timeout;
use uuid::Uuid;

use crate::model::{ConnectionDirection, RemotePeerSnapshot};
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine as _;
use crate::protocol::{
    FramedJsonChannel, FramedJsonReader, FramedJsonWriter, PeerProtocol, ProtocolFrame,
    CANCEL_TRANSFER, CLOSE_ACKNOWLEDGED, CLOSE_CONNECTION, FILE_CHUNK, FILE_END, REQUEST, REQUEST_FILE_RANGE, RESPONSE,
};

use super::error::PeerError;
use super::service::PeerServiceInner;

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
pub struct PeerConnection {
    pub(super) connection_id: Uuid,
    pub(super) remote: RemotePeerSnapshot,
    direction: ConnectionDirection,
    writer: Arc<PeerWriter>,
    pending: Mutex<HashMap<String, oneshot::Sender<Result<Value, PeerError>>>>,
    incoming_transfers: Mutex<HashMap<String, mpsc::Sender<Value>>>,
    outbound_transfers: Arc<Mutex<HashMap<String, Arc<AtomicBool>>>>,
    closed: AtomicBool,
    close_notify: Notify,
}

impl PeerConnection {
    pub(super) fn new(
        remote: RemotePeerSnapshot,
        direction: ConnectionDirection,
        writer: PeerWriter,
    ) -> Self {
        Self {
            connection_id: Uuid::new_v4(),
            remote,
            direction,
            writer: Arc::new(writer),
            pending: Mutex::new(HashMap::new()),
            incoming_transfers: Mutex::new(HashMap::new()),
            outbound_transfers: Arc::new(Mutex::new(HashMap::new())),
            closed: AtomicBool::new(false),
            close_notify: Notify::new(),
        }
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
        if self.is_closed() {
            return Err(PeerError::new(
                "PEER_NOT_CONNECTED",
                "The requested peer is not connected.",
            ));
        }

        let request_id = Uuid::new_v4().to_string();
        let (sender, receiver) = oneshot::channel();
        self.pending.lock().await.insert(request_id.clone(), sender);

        let frame = PeerProtocol::request(&request_id, operation, payload);
        if let Err(error) = self.writer.write_json(&frame).await {
            self.pending.lock().await.remove(&request_id);
            return Err(PeerError::with_cause(
                "CONNECTION_CLOSED",
                "Could not send a request to the remote peer.",
                error,
            ));
        }

        match timeout(timeout_duration, receiver).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Err(PeerError::new(
                "CONNECTION_CLOSED",
                "The peer connection closed before the response arrived.",
            )),
            Err(_) => {
                self.pending.lock().await.remove(&request_id);
                Err(PeerError::new(
                    "REQUEST_TIMEOUT",
                    "The remote peer did not respond before the request timed out.",
                ))
            }
        }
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

        let payload = json!({
            "fileName": file_name,
            "size": file_size,
            "sha256": sha256,
            "offset": offset,
            "length": length
        });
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

    async fn stream_file_range(&self, service: &PeerServiceInner, request_id: &str, payload: &Value) {
        const MAX_RANGE_BYTES: i64 = 4 * 1024 * 1024;
        const CHUNK_BYTES: usize = 24 * 1024;
        let file_name = payload.get("fileName").and_then(Value::as_str);
        let size = payload.get("size").and_then(Value::as_i64);
        let sha256 = payload.get("sha256").and_then(Value::as_str);
        let offset = payload.get("offset").and_then(Value::as_i64);
        let length = payload.get("length").and_then(Value::as_i64);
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
            };
            active_transfers.lock().await.remove(&request_id);
            if outcome.is_ok() && source.current_size().ok() != Some(size) {
                let _ = writer.write_json(&PeerProtocol::file_end(&request_id, false, sent, Some("FILE_CHANGED"), Some("The source file changed during range transfer."))).await;
            } else if let Err(error) = outcome {
                let _ = writer.write_json(&PeerProtocol::file_end(&request_id, false, sent, Some(error.code()), Some(error.message()))).await;
            } else {
                let _ = writer.write_json(&PeerProtocol::file_end(&request_id, true, sent, None, None)).await;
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

        self.mark_closed();
        for cancelled in self.outbound_transfers.lock().await.values() { cancelled.store(true, Ordering::Release); }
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

    async fn process_remote_request(&self, service: &PeerServiceInner, frame: &ProtocolFrame) {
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

        match service.handle_remote_request(operation, payload) {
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
