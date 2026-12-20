use p2p_core::model::{
    ConnectionDirection, ConnectionStatus, FileSearchError, FileSearchResponse,
    NetworkAddressSnapshot, PeerSnapshot, PeerStatus, SharedDirectorySnapshot,
    SecuritySnapshot, TransferSnapshot, TransferStatus,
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

#[test]
fn remaining_models_preserve_camel_case_field_names() {
    use p2p_core::model::{
        DownloadAccepted, RemoteFileSearchResult, RemotePeerSnapshot, ResumableDownloadSnapshot,
        SecuritySnapshot, SharedFileSnapshot,
    };

    let peer_id = test_peer_id();
    let remote_peer = RemotePeerSnapshot {
        peer_id,
        host: "192.168.1.20".to_owned(),
        port: 37_611,
        direction: ConnectionDirection::Incoming,
        status: ConnectionStatus::Connected,
        connected_at: "2026-12-19T10:00:00Z".to_owned(),
        device_name: "desktop-b".to_owned(),
    };
    assert_eq!(
        serde_json::to_value(remote_peer).unwrap(),
        json!({
            "peerId": peer_id,
            "host": "192.168.1.20",
            "port": 37611,
            "direction": "INCOMING",
            "status": "CONNECTED",
            "connectedAt": "2026-12-19T10:00:00Z",
            "deviceName": "desktop-b"
        })
    );

    let security = SecuritySnapshot {
        protocol: "TLSv1.3".to_owned(),
        local_peer_id: Uuid::parse_str("00000000-0000-0000-0000-000000000001").unwrap(),
        trusted_peer_ids: vec![Uuid::parse_str("00000000-0000-0000-0000-000000000002").unwrap()],
        revoked_peer_ids: vec![Uuid::parse_str("00000000-0000-0000-0000-000000000003").unwrap()],
    };
    assert_eq!(
        serde_json::to_value(security).unwrap(),
        json!({
            "protocol": "TLSv1.3",
            "localPeerId": "00000000-0000-0000-0000-000000000001",
            "trustedPeerIds": ["00000000-0000-0000-0000-000000000002"],
            "revokedPeerIds": ["00000000-0000-0000-0000-000000000003"]
        })
    );

    let shared_file = SharedFileSnapshot {
        file_name: "report.pdf".to_owned(),
        size: 1234,
    };
    assert_eq!(
        serde_json::to_value(shared_file).unwrap(),
        json!({"fileName": "report.pdf", "size": 1234})
    );

    let remote_file = RemoteFileSearchResult {
        peer_id,
        host: "192.168.1.20".to_owned(),
        port: 37_611,
        file_name: "report.pdf".to_owned(),
        size: 1234,
    };
    assert_eq!(
        serde_json::to_value(remote_file).unwrap(),
        json!({
            "peerId": peer_id,
            "host": "192.168.1.20",
            "port": 37611,
            "fileName": "report.pdf",
            "size": 1234
        })
    );

    let accepted = DownloadAccepted {
        task_id: peer_id,
        target_file_name: "report (1).pdf".to_owned(),
        status: TransferStatus::Queued,
    };
    assert_eq!(
        serde_json::to_value(accepted).unwrap(),
        json!({
            "taskId": peer_id,
            "targetFileName": "report (1).pdf",
            "status": "QUEUED"
        })
    );

    let resumable = ResumableDownloadSnapshot {
        task_id: peer_id,
        file_name: "report.pdf".to_owned(),
        target_file_name: "report.pdf".to_owned(),
        total_bytes: 4096,
        received_bytes: 2048,
        total_chunks: 1,
        completed_chunks: 0,
    };
    assert_eq!(
        serde_json::to_value(resumable).unwrap(),
        json!({
            "taskId": peer_id,
            "fileName": "report.pdf",
            "targetFileName": "report.pdf",
            "totalBytes": 4096,
            "receivedBytes": 2048,
            "totalChunks": 1,
            "completedChunks": 0
        })
    );
}

#[test]
fn explicit_null_source_peer_ids_deserialize_to_an_empty_list() {
    let value = json!({
        "taskId": "d2c2e4b3-7f11-4f82-a75a-86f4d1726b95",
        "peerId": "d2c2e4b3-7f11-4f82-a75a-86f4d1726b95",
        "fileName": "archive.zip",
        "targetFileName": "archive.zip",
        "status": "QUEUED",
        "receivedBytes": 0,
        "totalBytes": 4096,
        "detail": "Download queued.",
        "sourcePeerIds": null,
        "totalChunks": 1,
        "completedChunks": 0
    });

    let snapshot: TransferSnapshot =
        serde_json::from_value(value).expect("deserialize null source peer list");
    assert!(snapshot.source_peer_ids.is_empty());
}

#[test]
fn java_compatibility_constructors_preserve_default_values() {
    use p2p_core::model::RemotePeerSnapshot;

    let peer = PeerSnapshot::with_plain_addresses(
        test_peer_id(),
        PeerStatus::Running,
        "0.0.0.0",
        37_611,
        vec!["192.168.1.10".to_owned()],
    );
    assert!(peer.network_addresses.is_empty());

    let remote = RemotePeerSnapshot::with_default_device_name(
        test_peer_id(),
        "192.168.1.20",
        37_611,
        ConnectionDirection::Incoming,
        ConnectionStatus::Connected,
        "2026-12-19T10:00:00Z",
    );
    assert_eq!(remote.device_name, "Device-d2c2e4b3");
}
