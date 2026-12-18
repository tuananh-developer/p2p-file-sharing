use std::{
    collections::HashMap,
    net::{Ipv4Addr, SocketAddr, SocketAddrV4},
    sync::Arc,
    time::{Duration, Instant},
};

use chrono::{SecondsFormat, Utc};
use if_addrs::{IfAddr, get_if_addrs};
use serde::{Deserialize, Serialize};
use tokio::{
    net::UdpSocket,
    sync::{RwLock, broadcast, watch},
    task::JoinHandle,
    time::{MissedTickBehavior, interval},
};
use uuid::Uuid;

const DISCOVERY_PORT: u16 = 37_612;
const ANNOUNCE_INTERVAL: Duration = Duration::from_secs(3);
const PEER_TTL: Duration = Duration::from_secs(15);
const MAX_DATAGRAM_BYTES: usize = 4_096;
const MAX_DISCOVERED_PEERS: usize = 100;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct DiscoveredPeerSnapshot {
    pub peer_id: String,
    pub device_name: String,
    pub host: String,
    pub port: u16,
    pub last_seen_at: String,
}

#[derive(Debug, Clone)]
pub enum DiscoveryEvent {
    PeersChanged(Vec<DiscoveredPeerSnapshot>),
    Error(String),
}

#[derive(Debug, Clone)]
struct DiscoveryIdentity {
    peer_id: String,
    device_name: String,
    port: u16,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DiscoveryAnnouncement {
    protocol: String,
    version: u8,
    #[serde(rename = "type")]
    message_type: String,
    peer_id: String,
    device_name: String,
    port: u16,
}

impl DiscoveryAnnouncement {
    fn new(identity: &DiscoveryIdentity) -> Self {
        Self {
            protocol: "p2p-file-sharing".to_owned(),
            version: 1,
            message_type: "announce".to_owned(),
            peer_id: identity.peer_id.clone(),
            device_name: identity.device_name.clone(),
            port: identity.port,
        }
    }

    fn validate(&self, local_peer_id: &str) -> Option<String> {
        if self.protocol != "p2p-file-sharing"
            || self.version != 1
            || self.message_type != "announce"
            || self.port == 0
            || !is_safe_device_name(&self.device_name)
        {
            return None;
        }

        let peer_id = Uuid::parse_str(&self.peer_id).ok()?.to_string();
        if peer_id == local_peer_id {
            return None;
        }

        Some(peer_id)
    }
}

struct DiscoveredPeerEntry {
    snapshot: DiscoveredPeerSnapshot,
    last_seen: Instant,
    last_published: Instant,
}

#[derive(Default)]
pub struct PeerDiscoveryService {
    identity: Option<DiscoveryIdentity>,
    socket: Option<Arc<UdpSocket>>,
    stop_signal: Option<watch::Sender<bool>>,
    tasks: Vec<JoinHandle<()>>,
    peers: Arc<RwLock<HashMap<String, DiscoveredPeerEntry>>>,
    event_sender: Option<broadcast::Sender<DiscoveryEvent>>,
}

impl PeerDiscoveryService {
    pub async fn start(
        &mut self,
        peer_id: String,
        device_name: String,
        port: u16,
        events: broadcast::Sender<DiscoveryEvent>,
    ) -> Result<(), String> {
        self.stop().await;

        let peer_id = Uuid::parse_str(&peer_id)
            .map_err(|_| "A valid local peer UUID is required for LAN discovery.".to_owned())?
            .to_string();
        if !is_safe_device_name(&device_name) {
            return Err("Device name must contain 1 to 64 printable characters.".to_owned());
        }
        if port == 0 {
            return Err(
                "The peer listener must have a valid TCP port before discovery starts.".to_owned(),
            );
        }

        let socket = Arc::new(
            UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, DISCOVERY_PORT))
                .await
                .map_err(|error| {
                    format!("Could not bind LAN discovery UDP port {DISCOVERY_PORT}: {error}")
                })?,
        );
        socket
            .set_broadcast(true)
            .map_err(|error| format!("Could not enable UDP broadcast: {error}"))?;

        let identity = DiscoveryIdentity {
            peer_id,
            device_name: device_name.trim().to_owned(),
            port,
        };
        let (stop_tx, stop_rx) = watch::channel(false);
        let peers = Arc::clone(&self.peers);

        self.identity = Some(identity.clone());
        self.socket = Some(Arc::clone(&socket));
        self.stop_signal = Some(stop_tx);
        self.event_sender = Some(events.clone());

        let receive_socket = Arc::clone(&socket);
        let receive_peers = Arc::clone(&peers);
        let receive_identity = identity.clone();
        let receive_events = events.clone();
        let mut receive_stop = stop_rx.clone();
        self.tasks.push(tokio::spawn(async move {
            let mut buffer = [0_u8; MAX_DATAGRAM_BYTES + 1];
            loop {
                tokio::select! {
                    changed = receive_stop.changed() => {
                        if changed.is_err() || *receive_stop.borrow() {
                            break;
                        }
                    }
                    received = receive_socket.recv_from(&mut buffer) => {
                        match received {
                            Ok((length, remote)) => {
                                record_announcement(
                                    &receive_peers,
                                    &buffer[..length],
                                    remote,
                                    &receive_identity,
                                    &receive_events,
                                ).await;
                            }
                            Err(error) => {
                                publish_error(
                                    &receive_events,
                                    format!("LAN discovery receive failed: {error}"),
                                );
                                break;
                            }
                        }
                    }
                }
            }
        }));

        let announce_socket = Arc::clone(&socket);
        let announce_identity = identity.clone();
        let announce_events = events.clone();
        let mut announce_stop = stop_rx.clone();
        self.tasks.push(tokio::spawn(async move {
            let mut ticker = interval(ANNOUNCE_INTERVAL);
            ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    changed = announce_stop.changed() => {
                        if changed.is_err() || *announce_stop.borrow() {
                            break;
                        }
                    }
                    _ = ticker.tick() => {
                        announce(&announce_socket, &announce_identity, &announce_events).await;
                    }
                }
            }
        }));

        let expiry_peers = Arc::clone(&peers);
        let expiry_events = events.clone();
        let mut expiry_stop = stop_rx;
        self.tasks.push(tokio::spawn(async move {
            let mut ticker = interval(ANNOUNCE_INTERVAL);
            ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    changed = expiry_stop.changed() => {
                        if changed.is_err() || *expiry_stop.borrow() {
                            break;
                        }
                    }
                    _ = ticker.tick() => {
                        expire_stale_peers(&expiry_peers, &expiry_events).await;
                    }
                }
            }
        }));

        publish_snapshot(&peers, &events).await;
        Ok(())
    }

    pub async fn stop(&mut self) {
        if let Some(stop_signal) = self.stop_signal.take() {
            let _ = stop_signal.send(true);
        }

        for task in self.tasks.drain(..) {
            let _ = task.await;
        }

        self.socket = None;
        self.identity = None;

        let had_peers = {
            let mut peers = self.peers.write().await;
            let had_peers = !peers.is_empty();
            peers.clear();
            had_peers
        };

        if had_peers {
            if let Some(events) = &self.event_sender {
                publish_snapshot(&self.peers, events).await;
            }
        }
        self.event_sender = None;
    }

    pub async fn list(&self) -> Vec<DiscoveredPeerSnapshot> {
        let peers = self.peers.read().await;
        let mut snapshots = peers
            .values()
            .map(|entry| entry.snapshot.clone())
            .collect::<Vec<_>>();
        snapshots.sort_by(|left, right| {
            left.device_name
                .cmp(&right.device_name)
                .then_with(|| left.host.cmp(&right.host))
        });
        snapshots
    }

    pub async fn update_device_name(&mut self, device_name: String) -> Result<(), String> {
        if !is_safe_device_name(&device_name) {
            return Err("Device name must contain 1 to 64 printable characters.".to_owned());
        }
        let Some(identity) = self.identity.as_mut() else {
            return Ok(());
        };

        identity.device_name = device_name.trim().to_owned();
        if let (Some(socket), Some(events)) = (&self.socket, &self.event_sender) {
            announce(socket, identity, events).await;
        }
        Ok(())
    }
}

fn is_safe_device_name(value: &str) -> bool {
    let name = value.trim();
    !name.is_empty()
        && name.encode_utf16().count() <= 64
        && !name.chars().any(char::is_control)
}

fn broadcast_addresses() -> Vec<SocketAddr> {
    let mut addresses = if let Ok(interfaces) = get_if_addrs() {
        interfaces
            .into_iter()
            .filter_map(|interface| {
                if interface.is_loopback() {
                    return None;
                }
                match interface.addr {
                    IfAddr::V4(address) => address.broadcast,
                    IfAddr::V6(_) => None,
                }
            })
            .filter(|address| *address != Ipv4Addr::UNSPECIFIED && *address != Ipv4Addr::BROADCAST)
            .map(|address| SocketAddr::V4(SocketAddrV4::new(address, DISCOVERY_PORT)))
            .collect::<Vec<_>>()
    } else {
        Vec::new()
    };

    addresses.sort();
    addresses.dedup();
    if addresses.is_empty() {
        addresses.push(SocketAddr::V4(SocketAddrV4::new(
            Ipv4Addr::BROADCAST,
            DISCOVERY_PORT,
        )));
    }
    addresses
}

async fn announce(
    socket: &UdpSocket,
    identity: &DiscoveryIdentity,
    events: &broadcast::Sender<DiscoveryEvent>,
) {
    let message = DiscoveryAnnouncement::new(identity);
    let packet = match serde_json::to_vec(&message) {
        Ok(packet) if packet.len() <= MAX_DATAGRAM_BYTES => packet,
        Ok(_) => return,
        Err(error) => {
            publish_error(
                events,
                format!("Could not encode LAN announcement: {error}"),
            );
            return;
        }
    };

    for address in broadcast_addresses() {
        if let Err(error) = socket.send_to(&packet, address).await {
            publish_error(
                events,
                format!("Could not broadcast LAN announcement: {error}"),
            );
        }
    }
}

async fn record_announcement(
    peers: &RwLock<HashMap<String, DiscoveredPeerEntry>>,
    bytes: &[u8],
    remote: SocketAddr,
    local_identity: &DiscoveryIdentity,
    events: &broadcast::Sender<DiscoveryEvent>,
) {
    if bytes.is_empty() || bytes.len() > MAX_DATAGRAM_BYTES || !remote.is_ipv4() {
        return;
    }

    let Ok(message) = serde_json::from_slice::<DiscoveryAnnouncement>(bytes) else {
        return;
    };
    let Some(peer_id) = message.validate(&local_identity.peer_id) else {
        return;
    };

    let now = Instant::now();
    let host = remote.ip().to_string();
    let device_name = message.device_name.trim().to_owned();
    let changed = {
        let mut guard = peers.write().await;
        let existing = guard.get_mut(&peer_id);

        if let Some(existing) = existing {
            existing.last_seen = now;
            let changed = existing.snapshot.device_name != device_name
                || existing.snapshot.host != host
                || existing.snapshot.port != message.port;

            if !changed && now.duration_since(existing.last_published) < Duration::from_secs(1) {
                return;
            }

            existing.last_published = now;
            existing.snapshot = DiscoveredPeerSnapshot {
                peer_id: peer_id.clone(),
                device_name,
                host,
                port: message.port,
                last_seen_at: Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
            };
            changed
        } else {
            if guard.len() >= MAX_DISCOVERED_PEERS {
                return;
            }
            guard.insert(
                peer_id.clone(),
                DiscoveredPeerEntry {
                    snapshot: DiscoveredPeerSnapshot {
                        peer_id,
                        device_name,
                        host,
                        port: message.port,
                        last_seen_at: Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
                    },
                    last_seen: now,
                    last_published: now,
                },
            );
            true
        }
    };

    if changed {
        publish_snapshot(peers, events).await;
    }
}

async fn expire_stale_peers(
    peers: &RwLock<HashMap<String, DiscoveredPeerEntry>>,
    events: &broadcast::Sender<DiscoveryEvent>,
) {
    let now = Instant::now();
    let removed = {
        let mut guard = peers.write().await;
        let before = guard.len();
        guard.retain(|_, entry| now.duration_since(entry.last_seen) <= PEER_TTL);
        before != guard.len()
    };

    if removed {
        publish_snapshot(peers, events).await;
    }
}

async fn publish_snapshot(
    peers: &RwLock<HashMap<String, DiscoveredPeerEntry>>,
    events: &broadcast::Sender<DiscoveryEvent>,
) {
    let mut snapshots = peers
        .read()
        .await
        .values()
        .map(|entry| entry.snapshot.clone())
        .collect::<Vec<_>>();
    snapshots.sort_by(|left, right| {
        left.device_name
            .cmp(&right.device_name)
            .then_with(|| left.host.cmp(&right.host))
    });

    let _ = events.send(DiscoveryEvent::PeersChanged(snapshots));
}

fn publish_error(events: &broadcast::Sender<DiscoveryEvent>, message: String) {
    let _ = events.send(DiscoveryEvent::Error(message));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_invalid_or_self_announcements() {
        let local_peer_id = Uuid::new_v4().to_string();
        let self_message = DiscoveryAnnouncement {
            protocol: "p2p-file-sharing".to_owned(),
            version: 1,
            message_type: "announce".to_owned(),
            peer_id: local_peer_id.clone(),
            device_name: "same device".to_owned(),
            port: 37_611,
        };
        assert_eq!(self_message.validate(&local_peer_id), None);

        let invalid_protocol = DiscoveryAnnouncement {
            protocol: "other".to_owned(),
            ..self_message
        };
        assert_eq!(invalid_protocol.validate("not-this-peer"), None);
    }

    #[test]
    fn accepts_a_valid_remote_announcement_and_normalizes_peer_id() {
        let local_peer_id = Uuid::new_v4().to_string();
        let remote_id = Uuid::new_v4();
        let message = DiscoveryAnnouncement {
            protocol: "p2p-file-sharing".to_owned(),
            version: 1,
            message_type: "announce".to_owned(),
            peer_id: remote_id.to_string().to_uppercase(),
            device_name: "Office workstation".to_owned(),
            port: 37_611,
        };

        assert_eq!(
            message.validate(&local_peer_id),
            Some(remote_id.to_string())
        );
    }

    #[test]
    fn rejects_unsafe_names_and_invalid_ports() {
        let local_peer_id = Uuid::new_v4().to_string();
        let base = DiscoveryAnnouncement {
            protocol: "p2p-file-sharing".to_owned(),
            version: 1,
            message_type: "announce".to_owned(),
            peer_id: Uuid::new_v4().to_string(),
            device_name: "valid device".to_owned(),
            port: 37_611,
        };

        let invalid_name = DiscoveryAnnouncement {
            device_name: "bad\nname".to_owned(),
            ..base.clone()
        };
        assert_eq!(invalid_name.validate(&local_peer_id), None);

        let invalid_port = DiscoveryAnnouncement { port: 0, ..base };
        assert_eq!(invalid_port.validate(&local_peer_id), None);

        let unicode_name = DiscoveryAnnouncement {
            peer_id: Uuid::new_v4().to_string(),
            device_name: "Đ".repeat(64),
            ..DiscoveryAnnouncement {
                protocol: "p2p-file-sharing".to_owned(),
                version: 1,
                message_type: "announce".to_owned(),
                peer_id: Uuid::new_v4().to_string(),
                device_name: "valid".to_owned(),
                port: 37_611,
            }
        };
        assert!(unicode_name.validate(&local_peer_id).is_some());
    }
}
