use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;
use tokio::net::UdpSocket;
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use uuid::Uuid;

const DISCOVERY_PORT: u16 = 37_612;
const ANNOUNCE_INTERVAL: Duration = Duration::from_secs(3);
const PEER_TTL: Duration = Duration::from_secs(15);
const MAX_DATAGRAM_BYTES: usize = 4_096;
const MAX_DISCOVERED_PEERS: usize = 100;

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscoveredPeerSnapshot {
    pub peer_id: String,
    pub device_name: String,
    pub host: String,
    pub port: i32,
    pub last_seen_at: String,
}

#[derive(Clone)]
struct DiscoveryIdentity {
    peer_id: Uuid,
    device_name: String,
    port: u16,
}

#[derive(Deserialize)]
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

struct DiscoveredPeer {
    snapshot: DiscoveredPeerSnapshot,
    last_seen: Instant,
    last_published: Instant,
}

#[derive(Default)]
struct DiscoveryState {
    identity: Option<DiscoveryIdentity>,
    peers: HashMap<Uuid, DiscoveredPeer>,
    last_error_at: Option<Instant>,
}

pub struct DiscoveryService {
    state: Arc<Mutex<DiscoveryState>>,
    task: Mutex<Option<JoinHandle<()>>>,
    publish: Arc<dyn Fn(String, Value) + Send + Sync>,
}

impl DiscoveryService {
    pub fn new(publish: Arc<dyn Fn(String, Value) + Send + Sync>) -> Self {
        Self {
            state: Arc::new(Mutex::new(DiscoveryState::default())),
            task: Mutex::new(None),
            publish,
        }
    }

    pub async fn start(&self, peer_id: Uuid, device_name: String, port: i32) -> Result<(), String> {
        if !safe_device_name(&device_name) || !(1..=65_535).contains(&port) {
            return Err("Invalid local identity for LAN peer discovery.".to_owned());
        }
        self.stop().await;

        let socket = match UdpSocket::bind(("0.0.0.0", DISCOVERY_PORT)).await {
            Ok(socket) => socket,
            Err(error) => {
                let message = format!("Could not bind LAN discovery UDP port {DISCOVERY_PORT}: {error}");
                (self.publish)("peerDiscoveryError".to_owned(), json!({ "message": message.clone() }));
                return Err(message);
            }
        };
        if let Err(error) = socket.set_broadcast(true) {
            let message = format!("Could not enable LAN discovery broadcast: {error}");
            (self.publish)("peerDiscoveryError".to_owned(), json!({ "message": message.clone() }));
            return Err(message);
        }

        let identity = DiscoveryIdentity {
            peer_id,
            device_name: device_name.trim().to_owned(),
            port: port as u16,
        };
        {
            let mut state = self.state.lock().await;
            state.identity = Some(identity.clone());
            state.last_error_at = None;
        }
        (self.publish)("peerDiscoveryChanged".to_owned(), json!({ "peers": [] }));

        let state = Arc::clone(&self.state);
        let publish = Arc::clone(&self.publish);
        let task = tokio::spawn(async move {
            let mut announce = tokio::time::interval(ANNOUNCE_INTERVAL);
            let mut expire = tokio::time::interval(ANNOUNCE_INTERVAL);
            let mut buffer = [0_u8; MAX_DATAGRAM_BYTES + 1];
            loop {
                tokio::select! {
                    _ = announce.tick() => {
                        let current_identity = state.lock().await.identity.clone();
                        if let Some(identity) = current_identity {
                            let packet = announcement_packet(&identity, "announce");
                            if packet.len() <= MAX_DATAGRAM_BYTES {
                                for target in broadcast_targets() {
                                    if let Err(error) = socket.send_to(packet.as_bytes(), (target, DISCOVERY_PORT)).await {
                                        report_error(&state, &publish, error.to_string()).await;
                                    }
                                }
                            }
                        }
                    }
                    _ = expire.tick() => {
                        expire_stale_peers(&state, &publish, true).await;
                    }
                    received = socket.recv_from(&mut buffer) => {
                        match received {
                            Ok((length, remote)) => {
                                handle_message(&socket, &state, &publish, &buffer[..length], remote).await;
                            }
                            Err(error) => {
                                report_error(&state, &publish, error.to_string()).await;
                                break;
                            }
                        }
                    }
                }
            }
        });
        *self.task.lock().await = Some(task);
        Ok(())
    }

    pub async fn update_device_name(&self, device_name: &str) {
        if !safe_device_name(device_name) { return; }
        let mut state = self.state.lock().await;
        if let Some(identity) = state.identity.as_mut() {
            identity.device_name = device_name.trim().to_owned();
        }
    }

    pub async fn list(&self) -> Vec<DiscoveredPeerSnapshot> {
        expire_stale_peers(&self.state, &self.publish, false).await;
        let state = self.state.lock().await;
        let mut peers = state.peers.values().map(|peer| peer.snapshot.clone()).collect::<Vec<_>>();
        peers.sort_by(|left, right| {
            left.device_name.cmp(&right.device_name).then_with(|| left.host.cmp(&right.host))
        });
        peers
    }

    pub async fn stop(&self) {
        if let Some(task) = self.task.lock().await.take() {
            task.abort();
            let _ = task.await;
        }
        let had_peers = {
            let mut state = self.state.lock().await;
            state.identity = None;
            let had_peers = !state.peers.is_empty();
            state.peers.clear();
            had_peers
        };
        if had_peers {
            (self.publish)("peerDiscoveryChanged".to_owned(), json!({ "peers": [] }));
        }
    }
}


fn announcement_packet(identity: &DiscoveryIdentity, message_type: &str) -> String {
    json!({
        "protocol": "p2p-file-sharing",
        "version": 1,
        "type": message_type,
        "peerId": identity.peer_id.to_string(),
        "deviceName": identity.device_name,
        "port": identity.port,
    }).to_string()
}

fn broadcast_targets() -> Vec<Ipv4Addr> {
    let mut targets = BTreeSet::new();
    if let Ok(interfaces) = getifaddrs::getifaddrs() {
        for interface in interfaces {
            if !interface.flags.contains(getifaddrs::InterfaceFlags::UP) || interface.flags.contains(getifaddrs::InterfaceFlags::LOOPBACK) {
                continue;
            }
            let Some(IpAddr::V4(address)) = interface.address.ip_addr() else { continue; };
            if address.is_loopback() || address.is_unspecified() { continue; }

            if interface.flags.contains(getifaddrs::InterfaceFlags::BROADCAST) {
                let broadcast = interface.address.associated_address()
                    .and_then(|address| match address { IpAddr::V4(value) => Some(value), _ => None })
                    .or_else(|| interface.address.netmask().and_then(|mask| match mask {
                        IpAddr::V4(mask) => Some(broadcast_from_netmask(address, mask)),
                        _ => None,
                    }));
                if let Some(broadcast) = broadcast.filter(|value| !value.is_unspecified()) {
                    targets.insert(broadcast);
                }
            } else if interface.flags.contains(getifaddrs::InterfaceFlags::POINTTOPOINT) {
                if let Some(IpAddr::V4(destination)) = interface.address.associated_address() {
                    if !destination.is_unspecified() { targets.insert(destination); }
                }
            }
        }
    }
    if targets.is_empty() {
        targets.insert(Ipv4Addr::BROADCAST);
    }
    targets.into_iter().collect()
}

fn broadcast_from_netmask(address: Ipv4Addr, netmask: Ipv4Addr) -> Ipv4Addr {
    Ipv4Addr::from(u32::from(address) | !u32::from(netmask))
}

async fn handle_message(
    socket: &UdpSocket,
    state: &Arc<Mutex<DiscoveryState>>,
    publish: &Arc<dyn Fn(String, Value) + Send + Sync>,
    message: &[u8],
    remote: SocketAddr,
) {
    if message.is_empty() || message.len() > MAX_DATAGRAM_BYTES || !remote.is_ipv4() {
        return;
    }
    let Ok(announcement) = serde_json::from_slice::<DiscoveryAnnouncement>(message) else { return; };
    if announcement.protocol != "p2p-file-sharing"
        || announcement.version != 1
        || (announcement.message_type != "announce" && announcement.message_type != "response")
        || !safe_device_name(&announcement.device_name)
        || !(1..=65_535).contains(&announcement.port) {
        return;
    }
    let Ok(peer_id) = Uuid::parse_str(&announcement.peer_id) else { return; };
    let now = Instant::now();
    let last_seen_at = OffsetDateTime::now_utc().format(&Rfc3339).unwrap_or_default();
    let changed;
    {
        let mut state = state.lock().await;
        let Some(identity) = state.identity.as_ref() else { return; };
        if peer_id == identity.peer_id { return; }
        let host = remote.ip().to_string();
        let existing = state.peers.get(&peer_id);
        if existing.is_none() && state.peers.len() >= MAX_DISCOVERED_PEERS { return; }
        if let Some(existing) = existing {
            changed = existing.snapshot.device_name != announcement.device_name.trim()
                || existing.snapshot.host != host
                || existing.snapshot.port != announcement.port as i32;
            if !changed && now.duration_since(existing.last_published) < Duration::from_secs(1) {
                if let Some(existing) = state.peers.get_mut(&peer_id) {
                    existing.last_seen = now;
                }
                return;
            }
        } else {
            changed = true;
        }
        state.peers.insert(peer_id, DiscoveredPeer {
            snapshot: DiscoveredPeerSnapshot {
                peer_id: peer_id.to_string(),
                device_name: announcement.device_name.trim().to_owned(),
                host,
                port: announcement.port as i32,
                last_seen_at,
            },
            last_seen: now,
            last_published: now,
        });
    }
    // A broadcast may reach one direction only (for example across a NAT
    // bridge). Reply to an announcement directly to the sender so that the
    // sender learns about us even when its own broadcast did not get through.
    // Responses are deliberately not answered, preventing a discovery loop.
    if announcement.message_type == "announce" {
        let identity = state.lock().await.identity.clone();
        if let Some(identity) = identity {
            let response = announcement_packet(&identity, "response");
            if let Err(error) = socket.send_to(response.as_bytes(), remote).await {
                report_error(state, publish, error.to_string()).await;
            }
        }
    }

    if changed {
        publish_snapshot(state, publish).await;
    }
}

async fn expire_stale_peers(
    state: &Arc<Mutex<DiscoveryState>>,
    publish: &Arc<dyn Fn(String, Value) + Send + Sync>,
    emit: bool,
) {
    let now = Instant::now();
    let changed = {
        let mut state = state.lock().await;
        let before = state.peers.len();
        state.peers.retain(|_, peer| now.duration_since(peer.last_seen) <= PEER_TTL);
        before != state.peers.len()
    };
    if changed && emit {
        publish_snapshot(state, publish).await;
    }
}

async fn publish_snapshot(
    state: &Arc<Mutex<DiscoveryState>>,
    publish: &Arc<dyn Fn(String, Value) + Send + Sync>,
) {
    let peers = {
        let state = state.lock().await;
        let mut peers = state.peers.values().map(|peer| peer.snapshot.clone()).collect::<Vec<_>>();
        peers.sort_by(|left, right| {
            left.device_name.cmp(&right.device_name).then_with(|| left.host.cmp(&right.host))
        });
        peers
    };
    publish("peerDiscoveryChanged".to_owned(), json!({ "peers": peers }));
}

async fn report_error(
    state: &Arc<Mutex<DiscoveryState>>,
    publish: &Arc<dyn Fn(String, Value) + Send + Sync>,
    message: String,
) {
    let should_publish = {
        let mut state = state.lock().await;
        let now = Instant::now();
        if state.last_error_at.is_some_and(|last| now.duration_since(last) < Duration::from_secs(10)) {
            false
        } else {
            state.last_error_at = Some(now);
            true
        }
    };
    if should_publish {
        publish("peerDiscoveryError".to_owned(), json!({ "message": message }));
    }
}

fn safe_device_name(value: &str) -> bool {
    !value.trim().is_empty()
        && value.chars().count() <= 64
        && !value.chars().any(char::is_control)
}


#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::UdpSocket;

    #[tokio::test(flavor = "current_thread")]
    async fn accepts_valid_lan_announcement_and_ignores_own_identity() {
        let events = Arc::new(Mutex::new(Vec::<(String, Value)>::new()));
        let captured = Arc::clone(&events);
        let service = DiscoveryService::new(Arc::new(move |name, data| {
            if let Ok(mut events) = captured.try_lock() {
                events.push((name, data));
            }
        }));
        let local_id = Uuid::new_v4();
        service.start(local_id, "Local device".to_owned(), 37_611).await.unwrap();

        let sender = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let remote_id = Uuid::new_v4();
        let announcement = json!({
            "protocol": "p2p-file-sharing",
            "version": 1,
            "type": "announce",
            "peerId": remote_id.to_string(),
            "deviceName": "Remote device",
            "port": 37_612,
        }).to_string();
        sender.send_to(announcement.as_bytes(), ("127.0.0.1", DISCOVERY_PORT)).await.unwrap();

        let discovered = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let peers = service.list().await;
                if !peers.is_empty() { break peers; }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }).await.expect("valid LAN announcement should be discovered");

        assert_eq!(discovered.len(), 1);
        assert_eq!(discovered[0].peer_id, remote_id.to_string());
        assert_eq!(discovered[0].device_name, "Remote device");
        assert_eq!(discovered[0].host, "127.0.0.1");
        assert_eq!(discovered[0].port, 37_612);

        let own = json!({
            "protocol": "p2p-file-sharing",
            "version": 1,
            "type": "announce",
            "peerId": local_id.to_string(),
            "deviceName": "Local device",
            "port": 37_611,
        }).to_string();
        sender.send_to(own.as_bytes(), ("127.0.0.1", DISCOVERY_PORT)).await.unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(service.list().await.len(), 1);
        service.stop().await;
    }


    #[tokio::test(flavor = "current_thread")]
    async fn announcement_receives_unicast_response_without_response_loop() {
        let local_id = Uuid::new_v4();
        let remote_id = Uuid::new_v4();
        let receiver = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let sender = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let events = Arc::new(Mutex::new(Vec::<(String, Value)>::new()));
        let captured = Arc::clone(&events);
        let publish: Arc<dyn Fn(String, Value) + Send + Sync> = Arc::new(move |name, data| {
            if let Ok(mut events) = captured.try_lock() {
                events.push((name, data));
            }
        });
        let state = Arc::new(Mutex::new(DiscoveryState {
            identity: Some(DiscoveryIdentity {
                peer_id: local_id,
                device_name: "Local device".to_owned(),
                port: 37_611,
            }),
            ..DiscoveryState::default()
        }));

        let announcement = json!({
            "protocol": "p2p-file-sharing",
            "version": 1,
            "type": "announce",
            "peerId": remote_id.to_string(),
            "deviceName": "Remote device",
            "port": 37_611,
        }).to_string();
        handle_message(
            &receiver,
            &state,
            &publish,
            announcement.as_bytes(),
            sender.local_addr().unwrap(),
        ).await;

        let mut buffer = [0_u8; MAX_DATAGRAM_BYTES];
        let (length, _) = tokio::time::timeout(
            Duration::from_secs(1),
            sender.recv_from(&mut buffer),
        ).await.expect("an announcement should receive a unicast response").unwrap();
        let response: Value = serde_json::from_slice(&buffer[..length]).unwrap();
        assert_eq!(response["type"], "response");
        assert_eq!(response["peerId"], local_id.to_string());
        assert_eq!(response["deviceName"], "Local device");
        assert_eq!(response["port"], 37_611);

        let remote_state = Arc::new(Mutex::new(DiscoveryState {
            identity: Some(DiscoveryIdentity {
                peer_id: remote_id,
                device_name: "Remote device".to_owned(),
                port: 37_611,
            }),
            ..DiscoveryState::default()
        }));
        handle_message(
            &sender,
            &remote_state,
            &publish,
            &buffer[..length],
            receiver.local_addr().unwrap(),
        ).await;
        assert_eq!(
            remote_state.lock().await.peers.keys().copied().collect::<Vec<_>>(),
            vec![local_id],
            "the unicast response should make the sender discover the responder",
        );
        assert!(tokio::time::timeout(
            Duration::from_millis(100),
            sender.recv_from(&mut buffer),
        ).await.is_err(), "a response must not trigger another response");

        let peers = state.lock().await.peers.len();
        assert_eq!(peers, 1, "the incoming peer should be recorded");
    }

    #[test]
    fn calculates_directed_broadcast_from_ipv4_netmask() {
        assert_eq!(
            broadcast_from_netmask(Ipv4Addr::new(192, 168, 1, 42), Ipv4Addr::new(255, 255, 255, 0)),
            Ipv4Addr::new(192, 168, 1, 255),
        );
        assert_eq!(
            broadcast_from_netmask(Ipv4Addr::new(10, 8, 4, 17), Ipv4Addr::new(255, 255, 0, 0)),
            Ipv4Addr::new(10, 8, 255, 255),
        );
    }

    #[test]
    fn rejects_invalid_device_names() {
        assert!(!safe_device_name("  "));
        assert!(!safe_device_name("device\nname"));
        assert!(!safe_device_name(&"x".repeat(65)));
        assert!(safe_device_name("P2P Desktop"));
    }
}

