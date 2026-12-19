use p2p_core::model::{
    ConnectionDirection, ConnectionStatus, FileSearchError, FileSearchResponse,
    NetworkAddressSnapshot, PeerSnapshot, PeerStatus, SharedDirectorySnapshot,
    TransferSnapshot, TransferStatus,
};
use serde_json::json;
use uuid::Uuid;

fn test_peer_id() -> Uuid {
    Uuid::parse_str("d2c2e4b3-7f11-4f82-a75a-86f4d1726b95").expect("valid test UUID")
}

#[test]
fn peer_snapshot_uses_jackson_camel_case_and_uppercase_enum_values() {
    let snapshot = PeerSnapshot {
        peer_id: test_peer_id(),
        status: PeerStatus::Running,
        bind_address: "0.0.0.0".to_owned(),
        port: 37_611,
        addresses: vec!["192.168.1.10".to_owned()],
        network_addresses: vec![NetworkAddressSnapshot {
            address: "192.168.1.10".to_owned(),
            interface_name: "wlan0".to_owned(),
            display_name: "Wi-Fi".to_owned(),
            category: "LAN".to_owned(),
            virtual_interface: false,
        }],
    };

    assert_eq!(
        serde_json::to_value(snapshot).expect("serialize peer snapshot"),
        json!({
            "peerId": "d2c2e4b3-7f11-4f82-a75a-86f4d1726b95",
            "status": "RUNNING",
            "bindAddress": "0.0.0.0",
            "port": 37611,
            "addresses": ["192.168.1.10"],
            "networkAddresses": [{
                "address": "192.168.1.10",
                "interfaceName": "wlan0",
                "displayName": "Wi-Fi",
                "category": "LAN",
                "virtual": false
            }]
        })
    );
}

#[test]
fn nullable_java_fields_remain_explicit_json_nulls() {
    let directory = SharedDirectorySnapshot {
        configured: false,
        path: None,
    };
    let error = FileSearchError {
        peer_id: None,
        code: "INVALID_ARGUMENT".to_owned(),
        message: "A peerId is required.".to_owned(),
    };

    assert_eq!(
        serde_json::to_value(directory).expect("serialize directory"),
        json!({"configured": false, "path": null})
    );
    assert_eq!(
        serde_json::to_value(error).expect("serialize search error"),
        json!({
            "peerId": null,
            "code": "INVALID_ARGUMENT",
            "message": "A peerId is required."
        })
    );
}

#[test]
fn transfer_status_preserves_java_names_and_terminal_semantics() {
    assert_eq!(serde_json::to_string(&TransferStatus::Transferring).unwrap(), "\"TRANSFERRING\"");
    assert_eq!(serde_json::from_str::<TransferStatus>("\"PAUSED\"").unwrap(), TransferStatus::Paused);

    for status in [
        TransferStatus::Completed,
        TransferStatus::Failed,
        TransferStatus::Cancelled,
        TransferStatus::Paused,
    ] {
        assert!(status.is_terminal(), "{status:?} should be terminal");
    }

    for status in [
        TransferStatus::Queued,
        TransferStatus::Connecting,
        TransferStatus::Transferring,
        TransferStatus::Verifying,
    ] {
        assert!(!status.is_terminal(), "{status:?} should not be terminal");
    }
}

#[test]
fn missing_source_peer_ids_deserialize_to_an_empty_list() {
    let value = json!({
        "taskId": "d2c2e4b3-7f11-4f82-a75a-86f4d1726b95",
        "peerId": "d2c2e4b3-7f11-4f82-a75a-86f4d1726b95",
        "fileName": "archive.zip",
        "targetFileName": "archive.zip",
        "status": "QUEUED",
        "receivedBytes": 0,
        "totalBytes": 4096,
        "detail": "Download queued.",
        "totalChunks": 1,
        "completedChunks": 0
    });

    let snapshot: TransferSnapshot =
        serde_json::from_value(value).expect("deserialize transfer snapshot");
    assert!(snapshot.source_peer_ids.is_empty());
}

#[test]
fn file_search_response_keeps_empty_results_and_errors_as_arrays() {
    let response = FileSearchResponse::default();
    assert_eq!(
        serde_json::to_value(response).expect("serialize search response"),
        json!({"results": [], "errors": []})
    );
}

// Compile-time contract coverage for enum values used in the Java bridge.
#[test]
fn connection_enums_use_the_existing_protocol_names() {
    assert_eq!(serde_json::to_string(&ConnectionDirection::Incoming).unwrap(), "\"INCOMING\"");
    assert_eq!(serde_json::to_string(&ConnectionStatus::Connected).unwrap(), "\"CONNECTED\"");
}
