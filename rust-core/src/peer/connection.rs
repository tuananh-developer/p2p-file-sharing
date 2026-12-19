use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use serde_json::{json, Value};
use tokio::io::{AsyncRead, AsyncWrite, BufReader};
use tokio::sync::{Mutex, Notify, oneshot};
use tokio::time::timeout;
use uuid::Uuid;

use crate::model::{ConnectionDirection, RemotePeerSnapshot};
use crate::protocol::{
    FramedJsonChannel, FramedJsonReader, FramedJsonWriter, PeerProtocol, ProtocolFrame,
    CLOSE_ACKNOWLEDGED, CLOSE_CONNECTION, REQUEST, RESPONSE,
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
