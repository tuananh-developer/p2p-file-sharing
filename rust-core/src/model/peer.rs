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
