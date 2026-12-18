use std::io::{self, ErrorKind};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use uuid::Uuid;

pub const PROTOCOL_VERSION: u64 = 1;
pub const MAX_FRAME_BYTES: usize = 64 * 1024;

pub const HANDSHAKE: &str = "handshake";
pub const HANDSHAKE_ACCEPTED: &str = "handshakeAccepted";
pub const HANDSHAKE_REJECTED: &str = "handshakeRejected";
pub const CLOSE_CONNECTION: &str = "closeConnection";
pub const CLOSE_ACKNOWLEDGED: &str = "closeAcknowledged";
pub const REQUEST: &str = "request";
pub const RESPONSE: &str = "response";
pub const REQUEST_FILE_LIST: &str = "requestFileList";
pub const REQUEST_FILE: &str = "requestFile";
pub const REQUEST_FILE_INFO: &str = "requestFileInfo";
pub const REQUEST_FILE_RANGE: &str = "requestFileRange";
pub const FILE_CHUNK: &str = "fileChunk";
pub const FILE_END: &str = "fileEnd";
pub const CANCEL_TRANSFER: &str = "cancelTransfer";
pub const TRANSFER_STATUS: &str = "transferStatus";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HandshakeInfo {
    pub peer_id: Uuid,
    pub listening_port: u16,
    pub device_name: String,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ProtocolError {
    #[error("Expected a handshake frame.")]
    ExpectedHandshake,
    #[error("Unsupported protocol version: {0}")]
    UnsupportedVersion(u64),
    #[error("Missing or invalid '{0}'.")]
    InvalidField(&'static str),
    #[error("Handshake contains an invalid peerId.")]
    InvalidPeerId,
    #[error("Handshake contains an invalid listeningPort.")]
    InvalidListeningPort,
    #[error("Handshake contains an invalid deviceName.")]
    InvalidDeviceName,
    #[error("Remote peer rejected the handshake: {0}")]
    Rejected(String),
    #[error("Remote peer returned an unexpected handshake response.")]
    UnexpectedHandshakeResponse,
}

pub fn handshake(
    peer_id: Uuid,
    listening_port: u16,
    device_name: &str,
) -> Result<Value, ProtocolError> {
    if listening_port == 0 {
        return Err(ProtocolError::InvalidListeningPort);
    }
    let device_name = require_device_name(device_name)?;
    Ok(serde_json::json!({
        "type": HANDSHAKE,
        "protocolVersion": PROTOCOL_VERSION,
        "peerId": peer_id.to_string(),
        "listeningPort": listening_port,
        "deviceName": device_name,
    }))
}

pub fn handshake_accepted(
    peer_id: Uuid,
    listening_port: u16,
    device_name: &str,
) -> Result<Value, ProtocolError> {
    if listening_port == 0 {
        return Err(ProtocolError::InvalidListeningPort);
    }
    let device_name = require_device_name(device_name)?;
    Ok(serde_json::json!({
        "type": HANDSHAKE_ACCEPTED,
        "protocolVersion": PROTOCOL_VERSION,
        "peerId": peer_id.to_string(),
        "listeningPort": listening_port,
        "deviceName": device_name,
    }))
}

pub fn handshake_rejected(reason: &str) -> Value {
    serde_json::json!({
        "type": HANDSHAKE_REJECTED,
        "reason": reason,
    })
}

pub fn close_connection() -> Value {
    serde_json::json!({
        "type": CLOSE_CONNECTION,
        "protocolVersion": PROTOCOL_VERSION,
    })
}

pub fn close_acknowledged() -> Value {
    serde_json::json!({
        "type": CLOSE_ACKNOWLEDGED,
        "protocolVersion": PROTOCOL_VERSION,
    })
}

pub fn request(
    request_id: &str,
    operation: &str,
    payload: Value,
) -> Result<Value, ProtocolError> {
    if request_id.trim().is_empty() || request_id.chars().count() > 128 {
        return Err(ProtocolError::InvalidField("requestId"));
    }
    if operation.trim().is_empty() || operation.chars().count() > 64 {
        return Err(ProtocolError::InvalidField("operation"));
    }
    let payload = if payload.is_null() {
        serde_json::json!({})
    } else if payload.is_object() {
        payload
    } else {
        return Err(ProtocolError::InvalidField("payload"));
    };
    Ok(serde_json::json!({
        "type": REQUEST,
        "protocolVersion": PROTOCOL_VERSION,
        "requestId": request_id,
        "operation": operation,
        "payload": payload,
    }))
}

pub fn success_response(request_id: &str, data: Value) -> Result<Value, ProtocolError> {
    if request_id.trim().is_empty() || request_id.chars().count() > 128 {
        return Err(ProtocolError::InvalidField("requestId"));
    }
    let data = if data.is_null() {
        serde_json::json!({})
    } else if data.is_object() {
        data
    } else {
        return Err(ProtocolError::InvalidField("data"));
    };
    Ok(serde_json::json!({
        "type": RESPONSE,
        "protocolVersion": PROTOCOL_VERSION,
        "requestId": request_id,
        "success": true,
        "data": data,
    }))
}

pub fn error_response(
    request_id: &str,
    code: &str,
    message: Option<&str>,
) -> Result<Value, ProtocolError> {
    if request_id.trim().is_empty()
        || request_id.chars().count() > 128
        || code.trim().is_empty()
        || code.chars().count() > 64
    {
        return Err(ProtocolError::InvalidField("error"));
    }
    let mut error = Map::new();
    error.insert("code".to_owned(), Value::String(code.to_owned()));
    error.insert(
        "message".to_owned(),
        Value::String(message.unwrap_or("Peer request failed.").to_owned()),
    );

    let mut frame = Map::new();
    frame.insert("type".to_owned(), Value::String(RESPONSE.to_owned()));
    frame.insert(
        "protocolVersion".to_owned(),
        Value::Number(PROTOCOL_VERSION.into()),
    );
    frame.insert(
        "requestId".to_owned(),
        Value::String(request_id.to_owned()),
    );
    frame.insert("success".to_owned(), Value::Bool(false));
    frame.insert("error".to_owned(), Value::Object(error));
    Ok(Value::Object(frame))
}

pub fn file_chunk(request_id: &str, sequence: u64, base64_data: &str) -> Value {
    serde_json::json!({
        "type": FILE_CHUNK,
        "protocolVersion": PROTOCOL_VERSION,
        "requestId": request_id,
        "sequence": sequence,
        "data": base64_data,
    })
}

pub fn file_end(
    request_id: &str,
    success: bool,
    total_bytes: u64,
    code: Option<&str>,
    message: Option<&str>,
) -> Value {
    let mut frame = serde_json::json!({
        "type": FILE_END,
        "protocolVersion": PROTOCOL_VERSION,
        "requestId": request_id,
        "success": success,
        "totalBytes": total_bytes,
    });
    if !success {
        frame["error"] = serde_json::json!({
            "code": code.unwrap_or("TRANSFER_FAILED"),
            "message": message.unwrap_or("File transfer failed."),
        });
    }
    frame
}

pub fn cancel_transfer(request_id: &str) -> Value {
    serde_json::json!({
        "type": CANCEL_TRANSFER,
        "protocolVersion": PROTOCOL_VERSION,
        "requestId": request_id,
    })
}

pub fn parse_handshake(frame: &Value) -> Result<HandshakeInfo, ProtocolError> {
    if text_field(frame, "type")? != HANDSHAKE {
        return Err(ProtocolError::ExpectedHandshake);
    }
    check_version(frame)?;

    let peer_id =
        Uuid::parse_str(text_field(frame, "peerId")?).map_err(|_| ProtocolError::InvalidPeerId)?;
    let listening_port = port_field(frame)?;
    let device_name = optional_device_name(frame, peer_id)?;

    Ok(HandshakeInfo {
        peer_id,
        listening_port,
        device_name,
    })
}

pub fn parse_handshake_accepted(frame: &Value) -> Result<HandshakeInfo, ProtocolError> {
    if text_field(frame, "type").ok() != Some(HANDSHAKE_ACCEPTED) {
        if frame.get("type").and_then(Value::as_str) == Some(HANDSHAKE_REJECTED) {
            let reason = frame
                .get("reason")
                .and_then(Value::as_str)
                .unwrap_or("unspecified");
            return Err(ProtocolError::Rejected(reason.to_owned()));
        }
        return Err(ProtocolError::UnexpectedHandshakeResponse);
    }
    check_version(frame)?;

    let peer_id =
        Uuid::parse_str(text_field(frame, "peerId")?).map_err(|_| ProtocolError::InvalidPeerId)?;
    let listening_port = port_field(frame)?;
    let device_name = optional_device_name(frame, peer_id)?;

    Ok(HandshakeInfo {
        peer_id,
        listening_port,
        device_name,
    })
}

fn check_version(frame: &Value) -> Result<(), ProtocolError> {
    let version = frame
        .get("protocolVersion")
        .and_then(Value::as_u64)
        .ok_or(ProtocolError::InvalidField("protocolVersion"))?;
    if version != PROTOCOL_VERSION {
        return Err(ProtocolError::UnsupportedVersion(version));
    }
    Ok(())
}

fn text_field<'a>(frame: &'a Value, field: &'static str) -> Result<&'a str, ProtocolError> {
    frame
        .get(field)
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .ok_or(ProtocolError::InvalidField(field))
}

fn port_field(frame: &Value) -> Result<u16, ProtocolError> {
    let port = frame
        .get("listeningPort")
        .and_then(Value::as_u64)
        .ok_or(ProtocolError::InvalidListeningPort)?;
    if !(1..=u16::MAX as u64).contains(&port) {
        return Err(ProtocolError::InvalidListeningPort);
    }
    Ok(port as u16)
}

fn optional_device_name(frame: &Value, peer_id: Uuid) -> Result<String, ProtocolError> {
    let Some(value) = frame.get("deviceName") else {
        return Ok(default_device_name(peer_id));
    };
    if value.is_null() {
        return Ok(default_device_name(peer_id));
    }
    let name = value.as_str().ok_or(ProtocolError::InvalidDeviceName)?;
    require_device_name(name)
}

fn require_device_name(value: &str) -> Result<String, ProtocolError> {
    let name = value.trim();
    if name.is_empty() || name.encode_utf16().count() > 64 || name.chars().any(char::is_control) {
        return Err(ProtocolError::InvalidDeviceName);
    }
    Ok(name.to_owned())
}

fn default_device_name(peer_id: Uuid) -> String {
    format!("Device-{}", &peer_id.to_string()[..8])
}

/// Reads one newline-delimited UTF-8 JSON object. The frame is bounded while
/// reading, so an untrusted peer cannot force an unbounded allocation.
pub async fn read_frame<R>(reader: &mut R) -> io::Result<Option<Value>>
where
    R: AsyncRead + Unpin,
{
    let mut bytes = Vec::with_capacity(256);
    let mut byte = [0_u8; 1];

    loop {
        let read = reader.read(&mut byte).await?;
        if read == 0 {
            if bytes.is_empty() {
                return Ok(None);
            }
            return Err(io::Error::new(
                ErrorKind::UnexpectedEof,
                "Peer closed the stream in the middle of a protocol frame.",
            ));
        }

        if byte[0] == b'\n' {
            if bytes.last() == Some(&b'\r') {
                bytes.pop();
            }
            let frame: Value = serde_json::from_slice(&bytes).map_err(|error| {
                io::Error::new(
                    ErrorKind::InvalidData,
                    format!("Invalid JSON frame: {error}"),
                )
            })?;
            if !frame.is_object() {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    "A protocol frame must be a JSON object.",
                ));
            }
            return Ok(Some(frame));
        }

        if bytes.len() >= MAX_FRAME_BYTES {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                format!("Protocol frame exceeds {MAX_FRAME_BYTES} bytes."),
            ));
        }
        bytes.push(byte[0]);
    }
}

/// Writes a compact JSON object followed by LF, matching the Java v1 channel.
pub async fn write_frame<W>(writer: &mut W, frame: &Value) -> io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    if !frame.is_object() {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "A protocol frame must be a JSON object.",
        ));
    }
    let bytes =
        serde_json::to_vec(frame).map_err(|error| io::Error::new(ErrorKind::InvalidData, error))?;
    if bytes.len() > MAX_FRAME_BYTES {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            format!("Protocol frame exceeds {MAX_FRAME_BYTES} bytes."),
        ));
    }

    writer.write_all(&bytes).await?;
    writer.write_all(b"\n").await?;
    writer.flush().await
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::duplex;

    #[test]
    fn handshake_matches_java_v1_wire_contract() {
        let peer_id = Uuid::parse_str("2b7e1516-28ae-4b9f-8d6a-426b7d5a9a01").unwrap();
        let frame = handshake(peer_id, 37_611, "Fedora workstation").unwrap();
        assert_eq!(frame["type"], HANDSHAKE);
        assert_eq!(frame["protocolVersion"], 1);
        assert_eq!(frame["peerId"], peer_id.to_string());
        assert_eq!(frame["listeningPort"], 37_611);
        assert_eq!(frame["deviceName"], "Fedora workstation");

        let parsed = parse_handshake(&frame).unwrap();
        assert_eq!(parsed.peer_id, peer_id);
        assert_eq!(parsed.listening_port, 37_611);
        assert_eq!(parsed.device_name, "Fedora workstation");
    }

    #[test]
    fn defaults_missing_device_name_like_java() {
        let peer_id = Uuid::new_v4();
        let frame = serde_json::json!({
            "type": HANDSHAKE,
            "protocolVersion": PROTOCOL_VERSION,
            "peerId": peer_id,
            "listeningPort": 37611
        });
        assert_eq!(
            parse_handshake(&frame).unwrap().device_name,
            default_device_name(peer_id)
        );
    }

    #[test]
    fn rejects_invalid_versions_ports_names_and_peer_ids() {
        let peer_id = Uuid::new_v4();
        let base = serde_json::json!({
            "type": HANDSHAKE,
            "protocolVersion": PROTOCOL_VERSION,
            "peerId": peer_id,
            "listeningPort": 37611,
            "deviceName": "Workstation"
        });

        let mut wrong_version = base.clone();
        wrong_version["protocolVersion"] = serde_json::json!(2);
        assert_eq!(
            parse_handshake(&wrong_version),
            Err(ProtocolError::UnsupportedVersion(2))
        );

        let mut invalid_port = base.clone();
        invalid_port["listeningPort"] = serde_json::json!(0);
        assert_eq!(
            parse_handshake(&invalid_port),
            Err(ProtocolError::InvalidListeningPort)
        );

        let mut invalid_name = base.clone();
        invalid_name["deviceName"] = serde_json::json!("bad\nname");
        assert_eq!(
            parse_handshake(&invalid_name),
            Err(ProtocolError::InvalidDeviceName)
        );

        let mut invalid_peer = base;
        invalid_peer["peerId"] = serde_json::json!("not-a-uuid");
        assert_eq!(
            parse_handshake(&invalid_peer),
            Err(ProtocolError::InvalidPeerId)
        );
    }

    #[test]
    fn accepts_and_rejects_handshake_responses() {
        let peer_id = Uuid::new_v4();
        let accepted = handshake_accepted(peer_id, 37_611, "Ubuntu VM").unwrap();
        assert_eq!(
            parse_handshake_accepted(&accepted).unwrap().peer_id,
            peer_id
        );

        let rejected = handshake_rejected("fingerprint not trusted");
        assert_eq!(
            parse_handshake_accepted(&rejected),
            Err(ProtocolError::Rejected(
                "fingerprint not trusted".to_owned()
            ))
        );
    }

    #[test]
    fn request_and_response_shapes_match_java_v1() {
        let request_id = Uuid::new_v4().to_string();
        let request = request(
            &request_id,
            REQUEST_FILE_LIST,
            serde_json::json!({ "keyword": "report" }),
        )
        .unwrap();
        assert_eq!(request["type"], REQUEST);
        assert_eq!(request["requestId"], request_id);
        assert_eq!(request["operation"], REQUEST_FILE_LIST);

        let empty_payload = request(&request_id, REQUEST_FILE_LIST, Value::Null).unwrap();
        assert_eq!(empty_payload["payload"], serde_json::json!({}));

        let success = success_response(&request_id, serde_json::json!({ "files": [] })).unwrap();
        assert_eq!(success["type"], RESPONSE);
        assert_eq!(success["success"], true);

        let empty_success = success_response(&request_id, Value::Null).unwrap();
        assert_eq!(empty_success["data"], serde_json::json!({}));

        let failure = error_response(&request_id, "NOT_FOUND", Some("No such file")).unwrap();
        assert_eq!(failure["success"], false);
        assert_eq!(failure["error"]["code"], "NOT_FOUND");

        let default_error = error_response(&request_id, "INTERNAL_ERROR", None).unwrap();
        assert_eq!(default_error["error"]["message"], "Peer request failed.");

        let chunk = file_chunk(&request_id, 3, "YWJj");
        assert_eq!(chunk["type"], FILE_CHUNK);
        assert_eq!(chunk["sequence"], 3);
        assert_eq!(chunk["data"], "YWJj");

        let end = file_end(&request_id, false, 12, None, None);
        assert_eq!(end["type"], FILE_END);
        assert_eq!(end["error"]["code"], "TRANSFER_FAILED");
        assert_eq!(end["error"]["message"], "File transfer failed.");

        assert_eq!(cancel_transfer(&request_id)["type"], CANCEL_TRANSFER);
    }

    #[tokio::test]
    async fn reads_and_writes_newline_delimited_json_frames() {
        let (mut writer, mut reader) = duplex(1024);
        let value = serde_json::json!({ "type": HANDSHAKE, "protocolVersion": 1 });
        write_frame(&mut writer, &value).await.unwrap();
        drop(writer);
        let decoded = read_frame(&mut reader).await.unwrap().unwrap();
        assert_eq!(decoded, value);
        assert_eq!(read_frame(&mut reader).await.unwrap(), None);
    }

    #[tokio::test]
    async fn accepts_crlf_but_rejects_non_object_and_invalid_json() {
        let (mut writer, mut reader) = duplex(1024);
        writer.write_all(b"{\"type\":\"test\"}\r\n").await.unwrap();
        assert_eq!(
            read_frame(&mut reader).await.unwrap().unwrap()["type"],
            "test"
        );

        let (mut writer, mut reader) = duplex(1024);
        writer.write_all(b"[]\n").await.unwrap();
        assert_eq!(
            read_frame(&mut reader).await.unwrap_err().kind(),
            ErrorKind::InvalidData
        );

        let (mut writer, mut reader) = duplex(1024);
        writer.write_all(b"{bad json}\n").await.unwrap();
        assert_eq!(
            read_frame(&mut reader).await.unwrap_err().kind(),
            ErrorKind::InvalidData
        );
    }

    #[tokio::test]
    async fn rejects_oversized_and_truncated_frames() {
        let (mut writer, mut reader) = duplex(MAX_FRAME_BYTES + 64);
        let oversized = vec![b'a'; MAX_FRAME_BYTES + 1];
        writer.write_all(&oversized).await.unwrap();
        assert_eq!(
            read_frame(&mut reader).await.unwrap_err().kind(),
            ErrorKind::InvalidData
        );

        let (mut writer, mut reader) = duplex(1024);
        writer.write_all(b"{\"unfinished\":").await.unwrap();
        drop(writer);
        assert_eq!(
            read_frame(&mut reader).await.unwrap_err().kind(),
            ErrorKind::UnexpectedEof
        );
    }
}
