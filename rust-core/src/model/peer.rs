use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// An IPv4 address advertised by the local peer listener, including the
/// interface it belongs to so the desktop can distinguish LAN, VM, VPN, and
/// container networks.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NetworkAddressSnapshot {
    pub address: String,
    pub interface_name: String,
    pub display_name: String,
    pub category: String,
    #[serde(rename = "virtual")]
    pub virtual_interface: bool,
}

/// Snapshot of the local peer listener.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerSnapshot {
    pub peer_id: Uuid,
    pub status: super::PeerStatus,
    pub bind_address: String,
    pub port: i32,
    pub addresses: Vec<String>,
    /// Older Java callers may only have plain address strings.
    #[serde(default)]
    pub network_addresses: Vec<NetworkAddressSnapshot>,
}

impl PeerSnapshot {
    /// Equivalent to Java's backward-compatible five-argument constructor.
    ///
    /// Older callers only provide plain address strings; interface metadata
    /// therefore starts as an empty list.
    pub fn with_plain_addresses(
        peer_id: Uuid,
        status: super::PeerStatus,
        bind_address: impl Into<String>,
        port: i32,
        addresses: Vec<String>,
    ) -> Self {
        Self {
            peer_id,
            status,
            bind_address: bind_address.into(),
            port,
            addresses,
            network_addresses: Vec::new(),
        }
    }
}

/// Snapshot of a remote peer known to the local core.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RemotePeerSnapshot {
    pub peer_id: Uuid,
    pub host: String,
    pub port: i32,
    pub direction: super::ConnectionDirection,
    pub status: super::ConnectionStatus,
    pub connected_at: String,
    pub device_name: String,
}

impl RemotePeerSnapshot {
    /// Equivalent to Java's six-argument constructor, including its generated
    /// fallback device name (Device- followed by the first eight UUID chars).
    pub fn with_default_device_name(
        peer_id: Uuid,
        host: impl Into<String>,
        port: i32,
        direction: super::ConnectionDirection,
        status: super::ConnectionStatus,
        connected_at: impl Into<String>,
    ) -> Self {
        let peer_id_text = peer_id.to_string();
        Self {
            peer_id,
            host: host.into(),
            port,
            direction,
            status,
            connected_at: connected_at.into(),
            device_name: format!("Device-{}", &peer_id_text[..8]),
        }
    }
}
