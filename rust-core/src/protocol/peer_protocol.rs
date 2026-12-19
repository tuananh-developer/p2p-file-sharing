use serde_json::{json, Map, Value};
use uuid::Uuid;

use super::ProtocolError;

pub const PROTOCOL_VERSION: i32 = 1;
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

const MAX_DEVICE_NAME_LENGTH: usize = 64;

/// JSON frame emitted or consumed by the peer TCP protocol.
pub type ProtocolFrame = Value;

/// Parsed remote identity advertised by a handshake frame.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HandshakeInfo {
    pub peer_id: Uuid,
    pub listening_port: i32,
    pub device_name: String,
}

impl HandshakeInfo {
    /// Equivalent to Java's two-argument record constructor.
    pub fn new(peer_id: Uuid, listening_port: i32) -> Self {
        Self {
            peer_id,
            listening_port,
            device_name: default_device_name(peer_id),
        }
    }
}

/// Constructors and validators for the version-1 peer wire protocol.
pub struct PeerProtocol;

impl PeerProtocol {
    pub fn handshake(peer_id: Uuid, listening_port: i32) -> ProtocolFrame {
        let name = default_device_name(peer_id);
        Self::handshake_with_device_name(peer_id, listening_port, Some(&name))
            .expect("default device name is always valid")
    }

    pub fn handshake_with_device_name(
        peer_id: Uuid,
        listening_port: i32,
        device_name: Option<&str>,
    ) -> Result<ProtocolFrame, ProtocolError> {
        let name = require_device_name(device_name)?;
        Ok(json!({
            "type": HANDSHAKE,
            "protocolVersion": PROTOCOL_VERSION,
            "peerId": peer_id.to_string(),
            "listeningPort": listening_port,
            "deviceName": name
        }))
    }

    pub fn handshake_accepted(peer_id: Uuid, listening_port: i32) -> ProtocolFrame {
        let name = default_device_name(peer_id);
        Self::handshake_accepted_with_device_name(peer_id, listening_port, Some(&name))
            .expect("default device name is always valid")
    }

    pub fn handshake_accepted_with_device_name(
        peer_id: Uuid,
        listening_port: i32,
        device_name: Option<&str>,
    ) -> Result<ProtocolFrame, ProtocolError> {
        let name = require_device_name(device_name)?;
        Ok(json!({
            "type": HANDSHAKE_ACCEPTED,
            "protocolVersion": PROTOCOL_VERSION,
            "peerId": peer_id.to_string(),
            "listeningPort": listening_port,
            "deviceName": name
        }))
    }

    pub fn handshake_rejected(reason: &str) -> ProtocolFrame {
        json!({
            "type": HANDSHAKE_REJECTED,
            "reason": reason
        })
    }

    pub fn close_connection() -> ProtocolFrame {
        json!({
            "type": CLOSE_CONNECTION,
            "protocolVersion": PROTOCOL_VERSION
        })
    }

    pub fn close_acknowledged() -> ProtocolFrame {
        json!({
            "type": CLOSE_ACKNOWLEDGED,
            "protocolVersion": PROTOCOL_VERSION
        })
    }

    pub fn request(
        request_id: &str,
        operation: &str,
        payload: Option<Value>,
    ) -> ProtocolFrame {
        json!({
            "type": REQUEST,
            "protocolVersion": PROTOCOL_VERSION,
            "requestId": request_id,
            "operation": operation,
            "payload": payload.unwrap_or_else(|| json!({}))
        })
    }

    pub fn success_response(request_id: &str, data: Option<Value>) -> ProtocolFrame {
        json!({
            "type": RESPONSE,
            "protocolVersion": PROTOCOL_VERSION,
            "requestId": request_id,
            "success": true,
            "data": data.unwrap_or_else(|| json!({}))
        })
    }

    pub fn error_response(
        request_id: &str,
        code: Option<&str>,
        message: Option<&str>,
    ) -> ProtocolFrame {
        json!({
            "type": RESPONSE,
            "protocolVersion": PROTOCOL_VERSION,
            "requestId": request_id,
            "success": false,
            "error": {
                "code": code,
                "message": message.unwrap_or("Peer request failed.")
            }
        })
    }

    pub fn file_chunk(request_id: &str, sequence: i64, base64_data: &str) -> ProtocolFrame {
        json!({
            "type": FILE_CHUNK,
            "protocolVersion": PROTOCOL_VERSION,
            "requestId": request_id,
            "sequence": sequence,
            "data": base64_data
        })
    }

    pub fn file_end(
        request_id: &str,
        success: bool,
        total_bytes: i64,
        code: Option<&str>,
        message: Option<&str>,
    ) -> ProtocolFrame {
        let mut frame = Map::new();
        frame.insert("type".to_owned(), json!(FILE_END));
        frame.insert("protocolVersion".to_owned(), json!(PROTOCOL_VERSION));
        frame.insert("requestId".to_owned(), json!(request_id));
        frame.insert("success".to_owned(), json!(success));
        frame.insert("totalBytes".to_owned(), json!(total_bytes));
        if !success {
            frame.insert(
                "error".to_owned(),
                json!({
                    "code": code.unwrap_or("TRANSFER_FAILED"),
                    "message": message.unwrap_or("File transfer failed.")
                }),
            );
        }
        Value::Object(frame)
    }

    pub fn cancel_transfer(request_id: &str) -> ProtocolFrame {
        json!({
            "type": CANCEL_TRANSFER,
            "protocolVersion": PROTOCOL_VERSION,
            "requestId": request_id
        })
    }

    pub fn parse_handshake(frame: &Value) -> Result<HandshakeInfo, ProtocolError> {
        if text(frame, "type")? != HANDSHAKE {
            return Err(handshake_error("Expected a handshake frame."));
        }
        let version = integer(frame, "protocolVersion")?;
        if version != PROTOCOL_VERSION {
            return Err(handshake_error(format!(
                "Unsupported protocol version: {version}"
            )));
        }

        let peer_id_text = text(frame, "peerId")?;
        let peer_id = Uuid::parse_str(&peer_id_text).map_err(|error| {
            ProtocolError::with_cause(
                "HANDSHAKE_FAILED",
                "Handshake contains an invalid peerId.",
                error,
            )
        })?;

        let listening_port = integer(frame, "listeningPort")?;
        validate_listening_port(listening_port, false)?;

        Ok(HandshakeInfo {
            peer_id,
            listening_port,
            device_name: optional_device_name(frame, peer_id)?,
        })
    }

    pub fn parse_handshake_accepted(frame: &Value) -> Result<HandshakeInfo, ProtocolError> {
        if text(frame, "type").as_deref() != Ok(HANDSHAKE_ACCEPTED) {
            let reason = frame
                .get("reason")
                .and_then(json_as_text)
                .unwrap_or_else(|| "unspecified".to_owned());
            let message = if frame.get("type").and_then(Value::as_str)
                == Some(HANDSHAKE_REJECTED)
            {
                format!("Remote peer rejected the handshake: {reason}")
            } else {
                "Remote peer returned an unexpected handshake response.".to_owned()
            };
            return Err(handshake_error(message));
        }

        let version = integer(frame, "protocolVersion")?;
        if version != PROTOCOL_VERSION {
            return Err(handshake_error(format!(
                "Remote peer uses unsupported protocol version: {version}"
            )));
        }

        let peer_id_text = text(frame, "peerId")?;
        let peer_id = Uuid::parse_str(&peer_id_text).map_err(|error| {
            ProtocolError::with_cause(
                "HANDSHAKE_FAILED",
                "Remote peer returned an invalid peerId.",
                error,
            )
        })?;

        let listening_port = integer(frame, "listeningPort")?;
        validate_listening_port(listening_port, true)?;

        Ok(HandshakeInfo {
            peer_id,
            listening_port,
            device_name: optional_device_name(frame, peer_id)?,
        })
    }
}

fn handshake_error(message: impl Into<String>) -> ProtocolError {
    ProtocolError::new("HANDSHAKE_FAILED", message)
}

fn validate_listening_port(port: i32, remote: bool) -> Result<(), ProtocolError> {
    if !(1..=65_535).contains(&port) {
        let message = if remote {
            "Remote peer returned an invalid listeningPort."
        } else {
            "Handshake contains an invalid listeningPort."
        };
        return Err(handshake_error(message));
    }
    Ok(())
}

fn text(frame: &Value, field: &str) -> Result<String, ProtocolError> {
    let value = frame.get(field).and_then(Value::as_str);
    match value {
        Some(text) if !is_java_blank(text) => Ok(text.to_owned()),
        _ => Err(handshake_error(format!("Missing or invalid '{field}'."))),
    }
}

fn integer(frame: &Value, field: &str) -> Result<i32, ProtocolError> {
    let converted = frame.get(field).and_then(|value| {
        if let Some(integer) = value.as_i64() {
            return i32::try_from(integer).ok();
        }
        // Jackson JsonNode.canConvertToInt() also accepts in-range decimal
        // numbers, and asInt() truncates their fractional part toward zero.
        value.as_f64().and_then(|number| {
            if number.is_finite()
                && number >= i32::MIN as f64
                && number <= i32::MAX as f64
            {
                Some(number as i32)
            } else {
                None
            }
        })
    });
    converted.ok_or_else(|| handshake_error(format!("Missing or invalid '{field}'.")))
}

fn optional_device_name(frame: &Value, peer_id: Uuid) -> Result<String, ProtocolError> {
    match frame.get("deviceName") {
        None | Some(Value::Null) => Ok(default_device_name(peer_id)),
        Some(Value::String(value)) => {
            let name = java_trim(value);
            if !is_valid_device_name(name) {
                return Err(handshake_error(
                    "Handshake contains an invalid deviceName.",
                ));
            }
            Ok(name.to_owned())
        }
        Some(_) => Err(handshake_error(
            "Handshake contains an invalid deviceName.",
        )),
    }
}

fn require_device_name(value: Option<&str>) -> Result<String, ProtocolError> {
    let Some(value) = value else {
        return Ok("Unknown device".to_owned());
    };
    let name = java_trim(value);
    if !is_valid_device_name(name) {
        return Err(ProtocolError::new(
            "INVALID_ARGUMENT",
            "Device name must contain 1 to 64 printable characters.",
        ));
    }
    Ok(name.to_owned())
}

fn is_valid_device_name(name: &str) -> bool {
    !name.is_empty()
        && name.encode_utf16().count() <= MAX_DEVICE_NAME_LENGTH
        && !name.chars().any(is_iso_control)
}

/// Java String.trim() removes leading/trailing code points <= U+0020.
/// Rust str::trim() uses a wider Unicode whitespace definition, so it is not
/// an exact replacement for this wire contract.
fn java_trim(value: &str) -> &str {
    value.trim_matches(|character: char| (character as u32) <= 0x20)
}

/// Mirrors Character.isWhitespace(), which intentionally excludes the three
/// non-breaking space characters even though Rust's Unicode trim includes them.
fn is_java_whitespace(character: char) -> bool {
    matches!(
        character,
        '\\u{0009}'..='\\u{000D}'
            | '\\u{001C}'..='\\u{0020}'
            | '\\u{1680}'
            | '\\u{2000}'..='\\u{2006}'
            | '\\u{2008}'..='\\u{200A}'
            | '\\u{2028}'
            | '\\u{2029}'
            | '\\u{205F}'
            | '\\u{3000}'
    )
}

fn is_java_blank(value: &str) -> bool {
    value.chars().all(is_java_whitespace)
}

fn is_iso_control(character: char) -> bool {
    let code = character as u32;
    code <= 0x1f || (0x7f..=0x9f).contains(&code)
}

fn default_device_name(peer_id: Uuid) -> String {
    let value = peer_id.to_string();
    format!("Device-{}", &value[..8])
}

fn json_as_text(value: &Value) -> Option<String> {
    match value {
        Value::String(value) => Some(value.clone()),
        Value::Number(value) => Some(value.to_string()),
        Value::Bool(value) => Some(value.to_string()),
        Value::Null | Value::Array(_) | Value::Object(_) => None,
    }
}
