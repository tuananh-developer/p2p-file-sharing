use p2p_core::protocol::{
    HandshakeInfo, PeerProtocol, ProtocolError, CANCEL_TRANSFER, CLOSE_ACKNOWLEDGED,
    CLOSE_CONNECTION, FILE_CHUNK, FILE_END, HANDSHAKE, HANDSHAKE_ACCEPTED,
    HANDSHAKE_REJECTED, PROTOCOL_VERSION, REQUEST, REQUEST_FILE_RANGE, RESPONSE,
};
use serde_json::{json, Value};
use uuid::Uuid;

fn peer_id() -> Uuid {
    Uuid::parse_str("123e4567-e89b-42d3-a456-426614174000").expect("valid UUID")
}

fn legacy_handshake() -> Value {
    json!({
        "type": "handshake",
        "protocolVersion": 1,
        "peerId": "123e4567-e89b-42d3-a456-426614174000",
        "listeningPort": 37611
    })
}

#[test]
fn default_handshake_frames_preserve_java_device_name_defaults() {
    let handshake = PeerProtocol::handshake(peer_id(), 37_611);
    let accepted = PeerProtocol::handshake_accepted(peer_id(), 37_611);

    for frame in [&handshake, &accepted] {
        assert_eq!(frame["protocolVersion"], PROTOCOL_VERSION);
        assert_eq!(frame["peerId"], peer_id().to_string());
        assert_eq!(frame["listeningPort"], 37_611);
        assert_eq!(frame["deviceName"], "Device-123e4567");
    }
    assert_eq!(handshake["type"], HANDSHAKE);
    assert_eq!(accepted["type"], HANDSHAKE_ACCEPTED);
}

#[test]
fn legacy_handshake_without_device_name_is_accepted() {
    let parsed = PeerProtocol::parse_handshake(&legacy_handshake()).unwrap();
    assert_eq!(
        parsed,
        HandshakeInfo {
            peer_id: peer_id(),
            listening_port: 37_611,
            device_name: "Device-123e4567".to_owned()
        }
    );
}

#[test]
fn explicit_null_device_name_uses_the_legacy_default() {
    let mut frame = legacy_handshake();
    frame["deviceName"] = Value::Null;
    assert_eq!(
        PeerProtocol::parse_handshake(&frame).unwrap().device_name,
        "Device-123e4567"
    );
}

#[test]
fn custom_device_names_are_trimmed_and_round_trip_for_both_handshake_types() {
    let handshake =
        PeerProtocol::handshake_with_device_name(peer_id(), 37_611, Some("  Laptop ABC  "))
            .unwrap();
    let accepted =
        PeerProtocol::handshake_accepted_with_device_name(peer_id(), 37_611, Some("  Laptop ABC  "))
            .unwrap();

    assert_eq!(
        PeerProtocol::parse_handshake(&handshake)
            .unwrap()
            .device_name,
        "Laptop ABC"
    );
    assert_eq!(
        PeerProtocol::parse_handshake_accepted(&accepted)
            .unwrap()
            .device_name,
        "Laptop ABC"
    );
}

#[test]
fn null_device_name_in_builder_matches_java_unknown_device_fallback() {
    let frame =
        PeerProtocol::handshake_with_device_name(peer_id(), 37_611, None).unwrap();
    assert_eq!(frame["deviceName"], "Unknown device");
}

#[test]
fn builders_reject_blank_long_and_control_character_device_names() {
    assert_eq!(
        PeerProtocol::handshake_with_device_name(peer_id(), 37_611, Some(" "))
            .unwrap_err()
            .code(),
        "INVALID_ARGUMENT"
    );
    assert!(PeerProtocol::handshake_accepted_with_device_name(
        peer_id(),
        37_611,
        Some(&"x".repeat(65))
    )
    .is_err());
    assert!(PeerProtocol::handshake_with_device_name(
        peer_id(),
        37_611,
        Some("bad\nname")
    )
    .is_err());

    // Java String.length() counts UTF-16 code units; 33 astral symbols take
    // 66 UTF-16 units and must be rejected even though Rust sees 33 chars.
    let astral_name = "😀".repeat(33);
    assert!(PeerProtocol::handshake_with_device_name(
        peer_id(),
        37_611,
        Some(&astral_name)
    )
    .is_err());
}

#[test]
fn parser_rejects_wrong_type_version_uuid_and_port() {
    let mut wrong_type = legacy_handshake();
    wrong_type["type"] = json!("request");
    assert_eq!(
        PeerProtocol::parse_handshake(&wrong_type)
            .unwrap_err()
            .message(),
        "Expected a handshake frame."
    );

    let mut wrong_version = legacy_handshake();
    wrong_version["protocolVersion"] = json!(2);
    assert_eq!(
        PeerProtocol::parse_handshake(&wrong_version)
            .unwrap_err()
            .message(),
        "Unsupported protocol version: 2"
    );

    let mut invalid_uuid = legacy_handshake();
    invalid_uuid["peerId"] = json!("not-a-uuid");
    let invalid_uuid_error = PeerProtocol::parse_handshake(&invalid_uuid).unwrap_err();
    assert_eq!(invalid_uuid_error.code(), "HANDSHAKE_FAILED");
    assert!(invalid_uuid_error.cause_message().is_some());

    for port in [0, 65_536, -1] {
        let mut invalid_port = legacy_handshake();
        invalid_port["listeningPort"] = json!(port);
        assert!(PeerProtocol::parse_handshake(&invalid_port).is_err());
    }
}

#[test]
fn accepted_handshake_reports_remote_rejection_reason() {
    let rejected = PeerProtocol::handshake_rejected("SELF_CONNECTION");
    assert_eq!(rejected["type"], HANDSHAKE_REJECTED);
    let error = PeerProtocol::parse_handshake_accepted(&rejected).unwrap_err();
    assert_eq!(
        error.message(),
        "Remote peer rejected the handshake: SELF_CONNECTION"
    );
}

#[test]
fn all_request_and_response_frame_builders_match_protocol_v1() {
    let request = PeerProtocol::request("req-1", REQUEST_FILE_RANGE, None);
    assert_eq!(
        request,
        json!({
            "type": REQUEST,
            "protocolVersion": 1,
            "requestId": "req-1",
            "operation": REQUEST_FILE_RANGE,
            "payload": {}
        })
    );

    let success = PeerProtocol::success_response("req-1", None);
    assert_eq!(
        success,
        json!({
            "type": RESPONSE,
            "protocolVersion": 1,
            "requestId": "req-1",
            "success": true,
            "data": {}
        })
    );

    let error = PeerProtocol::error_response("req-1", Some("NOT_SHARING"), None);
    assert_eq!(
        error,
        json!({
            "type": RESPONSE,
            "protocolVersion": 1,
            "requestId": "req-1",
            "success": false,
            "error": {
                "code": "NOT_SHARING",
                "message": "Peer request failed."
            }
        })
    );
}

#[test]
fn file_stream_and_connection_control_frames_match_protocol_v1() {
    assert_eq!(
        PeerProtocol::file_chunk("req-2", 4, "YWJj"),
        json!({
            "type": FILE_CHUNK,
            "protocolVersion": 1,
            "requestId": "req-2",
            "sequence": 4,
            "data": "YWJj"
        })
    );

    assert_eq!(
        PeerProtocol::file_end("req-2", true, 3, None, None),
        json!({
            "type": FILE_END,
            "protocolVersion": 1,
            "requestId": "req-2",
            "success": true,
            "totalBytes": 3
        })
    );

    assert_eq!(
        PeerProtocol::file_end("req-2", false, 2, None, None),
        json!({
            "type": FILE_END,
            "protocolVersion": 1,
            "requestId": "req-2",
            "success": false,
            "totalBytes": 2,
            "error": {
                "code": "TRANSFER_FAILED",
                "message": "File transfer failed."
            }
        })
    );

    assert_eq!(
        PeerProtocol::cancel_transfer("req-2"),
        json!({
            "type": CANCEL_TRANSFER,
            "protocolVersion": 1,
            "requestId": "req-2"
        })
    );
    assert_eq!(
        PeerProtocol::close_connection(),
        json!({"type": CLOSE_CONNECTION, "protocolVersion": 1})
    );
    assert_eq!(
        PeerProtocol::close_acknowledged(),
        json!({"type": CLOSE_ACKNOWLEDGED, "protocolVersion": 1})
    );
}

#[test]
fn protocol_error_preserves_code_message_and_optional_cause() {
    let error = ProtocolError::with_cause(
        "HANDSHAKE_FAILED",
        "Handshake contains an invalid peerId.",
        "invalid UUID syntax",
    );
    assert_eq!(error.code(), "HANDSHAKE_FAILED");
    assert_eq!(
        error.message(),
        "Handshake contains an invalid peerId."
    );
    assert_eq!(error.cause_message(), Some("invalid UUID syntax"));
}

#[test]
fn handshake_numeric_validation_matches_jackson_integer_conversion() {
    let mut fractional_values = legacy_handshake();
    fractional_values["protocolVersion"] = json!(1.9);
    fractional_values["listeningPort"] = json!(37_611.8);
    let parsed = PeerProtocol::parse_handshake(&fractional_values).unwrap();
    assert_eq!(parsed.listening_port, 37_611);
}

#[test]
fn handshake_text_validation_matches_java_is_blank_semantics() {
    let mut java_control_whitespace = legacy_handshake();
    java_control_whitespace["peerId"] = json!("\u{001c}");
    assert_eq!(
        PeerProtocol::parse_handshake(&java_control_whitespace)
            .unwrap_err()
            .message(),
        "Missing or invalid 'peerId'."
    );

    // Java Character.isWhitespace() deliberately does not classify NBSP as
    // whitespace, so UUID parsing is attempted and produces the UUID error.
    let mut non_breaking_space = legacy_handshake();
    non_breaking_space["peerId"] = json!("\u{00a0}");
    assert_eq!(
        PeerProtocol::parse_handshake(&non_breaking_space)
            .unwrap_err()
            .message(),
        "Handshake contains an invalid peerId."
    );
}
