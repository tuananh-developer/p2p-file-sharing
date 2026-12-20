use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, Instant};

use p2p_core::model::{ConnectionStatus, RemotePeerSnapshot};
use p2p_core::peer::PeerService;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;
use tokio::net::{TcpStream, UdpSocket};
use tokio::sync::Mutex;
use tokio::task::{JoinHandle, JoinSet};
use uuid::Uuid;

const DISCOVERY_PORT: u16 = 37_612;
const ANNOUNCE_INTERVAL: Duration = Duration::from_secs(3);
const SCAN_INTERVAL: Duration = Duration::from_secs(10);
const TCP_PROBE_TIMEOUT: Duration = Duration::from_millis(900);
const AUTO_CONNECT_TIMEOUT: Duration = Duration::from_secs(7);
const MAX_CONCURRENT_PROBES: usize = 32;
const MAX_SCAN_TARGETS: usize = 2_048;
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
    connecting_endpoints: HashSet<String>,
    last_error_at: Option<Instant>,
}

pub struct DiscoveryService {
    peer: PeerService,
    state: Arc<Mutex<DiscoveryState>>,
    task: Mutex<Option<JoinHandle<()>>>,
    publish: Arc<dyn Fn(String, Value) + Send + Sync>,
}

impl DiscoveryService {
    pub fn new(
        peer: PeerService,
        publish: Arc<dyn Fn(String, Value) + Send + Sync>,
    ) -> Self {
        Self {
            peer,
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
        let peer = self.peer.clone();
        let peer_port = identity.port;
        let task = tokio::spawn(async move {
            let mut announce = tokio::time::interval(ANNOUNCE_INTERVAL);
            let mut expire = tokio::time::interval(ANNOUNCE_INTERVAL);
            let mut scan = tokio::time::interval(SCAN_INTERVAL);
            let mut scan_tasks = JoinSet::new();
            let mut buffer = [0_u8; MAX_DATAGRAM_BYTES + 1];
            loop {
                tokio::select! {
                    _ = scan.tick(), if scan_tasks.is_empty() => {
                        let peer = peer.clone();
                        let state = Arc::clone(&state);
                        let publish = Arc::clone(&publish);
                        scan_tasks.spawn(async move {
                            scan_local_subnets(peer, state, publish, peer_port).await;
                        });
                    }
                    Some(_) = scan_tasks.join_next(), if !scan_tasks.is_empty() => {}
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
                                handle_message(&socket, &peer, &state, &publish, &buffer[..length], remote).await;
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
            if !interface.flags.contains(getifaddrs::InterfaceFlags::UP)
                || interface.flags.contains(getifaddrs::InterfaceFlags::LOOPBACK)
                || is_container_interface(&interface.name)
            {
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

fn is_container_interface(name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    name == "docker0"
        || name.starts_with("docker")
        || name.starts_with("podman")
        || name.starts_with("veth")
        || name.starts_with("cni")
        || (name.starts_with("br-")
            && name[3..].len() >= 6
            && name[3..].bytes().all(|byte| byte.is_ascii_hexdigit()))
}

fn subnet_scan_hosts(address: Ipv4Addr, netmask: Ipv4Addr) -> Vec<Ipv4Addr> {
    let mask = u32::from(netmask);
    let prefix = mask.count_ones();
    if !(23..=30).contains(&prefix) {
        return Vec::new();
    }
    let expected_mask = u32::MAX << (32 - prefix);
    if mask != expected_mask {
        return Vec::new();
    }

    let address_bits = u32::from(address);
    let network = address_bits & mask;
    let broadcast = network | !mask;
    if broadcast <= network + 1 {
        return Vec::new();
    }

    (network + 1..broadcast)
        .filter(|candidate| *candidate != address_bits)
        .map(Ipv4Addr::from)
        .collect()
}

fn interleave_subnet_targets(
    subnets: impl IntoIterator<Item = Vec<Ipv4Addr>>,
    local_addresses: &BTreeSet<Ipv4Addr>,
) -> Vec<Ipv4Addr> {
    let subnets = subnets.into_iter().collect::<Vec<_>>();
    let max_len = subnets.iter().map(Vec::len).max().unwrap_or(0);
    let mut targets = Vec::new();
    let mut seen = BTreeSet::new();

    for index in 0..max_len {
        for subnet in &subnets {
            let Some(target) = subnet.get(index).copied() else {
                continue;
            };
            if target.is_unspecified()
                || target.is_loopback()
                || target.is_multicast()
                || local_addresses.contains(&target)
                || !seen.insert(target)
            {
                continue;
            }
            targets.push(target);
            if targets.len() >= MAX_SCAN_TARGETS {
                return targets;
            }
        }
    }
    targets
}

fn subnet_scan_targets() -> Vec<Ipv4Addr> {
    let Ok(interfaces) = getifaddrs::getifaddrs() else {
        return Vec::new();
    };
    let mut local_addresses = BTreeSet::new();
    let mut subnet_targets = BTreeMap::<(u32, u32), Vec<Ipv4Addr>>::new();

    for interface in interfaces {
        if !interface.flags.contains(getifaddrs::InterfaceFlags::UP)
            || interface.flags.contains(getifaddrs::InterfaceFlags::LOOPBACK)
            || is_container_interface(&interface.name)
        {
            continue;
        }
        let Some(IpAddr::V4(address)) = interface.address.ip_addr() else {
            continue;
        };
        local_addresses.insert(address);

        let Some(IpAddr::V4(netmask)) = interface.address.netmask() else {
            continue;
        };
        let prefix = u32::from(netmask).count_ones();
        if !(23..=30).contains(&prefix) {
            continue;
        }
        let network = u32::from(address) & u32::from(netmask);
        subnet_targets.entry((network, u32::from(netmask)))
            .or_insert_with(|| subnet_scan_hosts(address, netmask));
    }

    interleave_subnet_targets(subnet_targets.into_values(), &local_addresses)
}

async fn record_authenticated_peer(
    state: &Arc<Mutex<DiscoveryState>>,
    publish: &Arc<dyn Fn(String, Value) + Send + Sync>,
    remote: RemotePeerSnapshot,
) {
    if remote.status != ConnectionStatus::Connected {
        return;
    }
    let peer_id = remote.peer_id;
    let now = Instant::now();
    let last_seen_at = OffsetDateTime::now_utc().format(&Rfc3339).unwrap_or_default();
    let should_publish;
    {
        let mut state = state.lock().await;
        if state.identity.as_ref().is_some_and(|identity| identity.peer_id == peer_id) {
            return;
        }
        if !state.peers.contains_key(&peer_id) && state.peers.len() >= MAX_DISCOVERED_PEERS {
            return;
        }
        let changed = state.peers.get(&peer_id).is_none_or(|existing| {
            existing.snapshot.device_name != remote.device_name
                || existing.snapshot.host != remote.host
                || existing.snapshot.port != remote.port
        });
        state.peers.insert(peer_id, DiscoveredPeer {
            snapshot: DiscoveredPeerSnapshot {
                peer_id: peer_id.to_string(),
                device_name: remote.device_name,
                host: remote.host,
                port: remote.port,
                last_seen_at,
            },
            last_seen: now,
            last_published: now,
        });
        should_publish = changed;
    }
    if should_publish {
        publish_snapshot(state, publish).await;
    }
}

fn report_scan_activity(
    publish: &Arc<dyn Fn(String, Value) + Send + Sync>,
    level: &str,
    message: String,
) {
    publish("activityLogged".to_owned(), json!({
        "id": Uuid::new_v4().to_string(),
        "timestamp": OffsetDateTime::now_utc().format(&Rfc3339).unwrap_or_default(),
        "category": "LAN_DISCOVERY",
        "level": level,
        "message": message,
    }));
}

async fn auto_connect_peer(
    peer: PeerService,
    state: Arc<Mutex<DiscoveryState>>,
    publish: Arc<dyn Fn(String, Value) + Send + Sync>,
    expected_peer_id: Option<Uuid>,
    host: String,
    port: i32,
) {
    if host.is_empty() || !(1..=65_535).contains(&port) {
        return;
    }
    let endpoint_key = format!("{host}:{port}");
    {
        let mut state = state.lock().await;
        if !state.connecting_endpoints.insert(endpoint_key.clone()) {
            return;
        }
    }

    let already_connected = peer.list_peers().await.into_iter().any(|known| {
        known.status == ConnectionStatus::Connected
            && known.host == host
            && known.port == port
            && expected_peer_id.is_none_or(|expected| expected == known.peer_id)
    });
    if already_connected {
        state.lock().await.connecting_endpoints.remove(&endpoint_key);
        return;
    }

    report_scan_activity(
        &publish,
        "INFO",
        format!("MESH is authenticating discovered endpoint {host}:{port}."),
    );

    let result = tokio::time::timeout(AUTO_CONNECT_TIMEOUT, async {
        match expected_peer_id {
            Some(expected_peer_id) => peer.connect_discovered_peer(expected_peer_id, &host, port).await,
            None => peer.connect_peer(&host, port).await,
        }
    }).await;

    state.lock().await.connecting_endpoints.remove(&endpoint_key);

    match result {
        Ok(Ok(remote)) => {
            report_scan_activity(
                &publish,
                "INFO",
                format!(
                    "Automatically connected to {} at {}:{} (Peer ID {}).",
                    remote.device_name, remote.host, remote.port, remote.peer_id,
                ),
            );
            record_authenticated_peer(&state, &publish, remote).await;
        }
        Ok(Err(error)) => report_scan_activity(
            &publish,
            "WARN",
            format!("Automatic MESH connection to {host}:{port} failed: {error}."),
        ),
        Err(_) => report_scan_activity(
            &publish,
            "WARN",
            format!("Automatic MESH connection to {host}:{port} timed out."),
        ),
    }
}

async fn scan_local_subnets(
    peer: PeerService,
    state: Arc<Mutex<DiscoveryState>>,
    publish: Arc<dyn Fn(String, Value) + Send + Sync>,
    port: u16,
) {
    let targets = subnet_scan_targets();
    let target_count = targets.len();
    if target_count == 0 {
        report_scan_activity(
            &publish,
            "WARN",
            "LAN auto-scan found no eligible IPv4 subnets to inspect.".to_owned(),
        );
        return;
    }
    report_scan_activity(
        &publish,
        "INFO",
        format!(
            "LAN auto-scan started: {target_count} IPv4 address(es), TCP port {port}.",
        ),
    );
    let mut targets = targets.into_iter();
    let mut probes = JoinSet::new();
    let mut open_endpoints = 0_usize;
    let mut authenticated_peers = 0_usize;

    loop {
        while probes.len() < MAX_CONCURRENT_PROBES {
            let Some(ip) = targets.next() else { break; };
            let endpoint = SocketAddr::new(IpAddr::V4(ip), port);
            probes.spawn(async move {
                match tokio::time::timeout(TCP_PROBE_TIMEOUT, TcpStream::connect(endpoint)).await {
                    Ok(Ok(stream)) => {
                        drop(stream);
                        Some(ip)
                    }
                    _ => None,
                }
            });
        }

        let Some(result) = probes.join_next().await else {
            break;
        };
        let Ok(Some(ip)) = result else {
            continue;
        };

        open_endpoints += 1;
        let host = ip.to_string();
        report_scan_activity(
            &publish,
            "INFO",
            format!("LAN scan found TCP listener at {host}:{port}; verifying MESH identity."),
        );
        let connected = peer.list_peers().await.into_iter().any(|known| {
            known.status == ConnectionStatus::Connected
                && known.host == host
                && known.port == port as i32
        });
        if connected {
            continue;
        }

        // Bind a discovered endpoint to its advertised Peer ID when known;
        // otherwise the authenticated TLS certificate establishes identity.
        let expected_peer_id = {
            let state = state.lock().await;
            state.peers.values()
                .find(|known| known.snapshot.host == host && known.snapshot.port == port as i32)
                .and_then(|known| Uuid::parse_str(&known.snapshot.peer_id).ok())
        };
        let before = peer.list_peers().await.into_iter().any(|known| {
            known.status == ConnectionStatus::Connected && known.host == host && known.port == port as i32
        });
        auto_connect_peer(
            peer.clone(),
            Arc::clone(&state),
            Arc::clone(&publish),
            expected_peer_id,
            host,
            port as i32,
        ).await;
        if !before && peer.list_peers().await.into_iter().any(|known| {
            known.status == ConnectionStatus::Connected && known.host == ip.to_string() && known.port == port as i32
        }) {
            authenticated_peers += 1;
        }
    }
    report_scan_activity(
        &publish,
        if authenticated_peers > 0 { "INFO" } else if open_endpoints > 0 { "WARN" } else { "INFO" },
        format!(
            "LAN auto-scan finished: {} address(es) checked, {open_endpoints} TCP listener(s), {authenticated_peers} authenticated peer(s).",
            target_count,
        ),
    );
}

async fn handle_message(
    socket: &UdpSocket,
    peer: &PeerService,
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

    // A valid UDP announcement is a candidate endpoint, not an identity
    // proof. Initiate the TLS 1.3 + MESH handshake immediately and bind the
    // presented certificate to the advertised Peer ID before trusting it.
    let peer_service = peer.clone();
    let state = Arc::clone(state);
    let publish = Arc::clone(publish);
    let host = remote.ip().to_string();
    let port = announcement.port as i32;
    tokio::spawn(async move {
        auto_connect_peer(
            peer_service,
            state,
            publish,
            Some(peer_id),
            host,
            port,
        ).await;
    });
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
        let security_directory = std::env::temp_dir()
            .join(format!("p2p-discovery-test-{}", Uuid::new_v4()));
        let peer = PeerService::new_with_persisted_identity(&security_directory).unwrap();
        let local_id = peer.peer_id();
        let service = DiscoveryService::new(peer, Arc::new(move |name, data| {
            if let Ok(mut events) = captured.try_lock() {
                events.push((name, data));
            }
        }));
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
        std::fs::remove_dir_all(security_directory).unwrap();
    }


    #[tokio::test(flavor = "current_thread")]
    async fn announcement_receives_unicast_response_without_response_loop() {
        let local_security_dir = std::env::temp_dir()
            .join(format!("p2p-discovery-response-test-{}", Uuid::new_v4()));
        let peer = PeerService::new_with_persisted_identity(&local_security_dir).unwrap();
        let local_id = peer.peer_id();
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
            &peer,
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

        let remote_security_dir = local_security_dir.join("remote");
        let remote_peer = PeerService::new_with_persisted_identity(&remote_security_dir).unwrap();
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
            &remote_peer,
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
        drop(remote_peer);
        drop(peer);
        std::fs::remove_dir_all(local_security_dir).unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn udp_announcement_triggers_authenticated_auto_connection() {
        let root = std::env::temp_dir()
            .join(format!("p2p-auto-connect-test-{}", Uuid::new_v4()));
        let peer_a_dir = root.join("peer-a");
        let peer_b_dir = root.join("peer-b");
        let peer_a = PeerService::new_with_persisted_identity(&peer_a_dir).unwrap();
        let peer_b = PeerService::new_with_persisted_identity(&peer_b_dir).unwrap();

        let local = peer_a.start_peer(Some("127.0.0.1"), 0).await.unwrap();
        let remote = peer_b.start_peer(Some("127.0.0.1"), 0).await.unwrap();

        let state = Arc::new(Mutex::new(DiscoveryState {
            identity: Some(DiscoveryIdentity {
                peer_id: peer_a.peer_id(),
                device_name: "Local device".to_owned(),
                port: local.port as u16,
            }),
            ..DiscoveryState::default()
        }));
        let events = Arc::new(Mutex::new(Vec::<(String, Value)>::new()));
        let captured = Arc::clone(&events);
        let publish: Arc<dyn Fn(String, Value) + Send + Sync> = Arc::new(move |name, data| {
            if let Ok(mut events) = captured.try_lock() {
                events.push((name, data));
            }
        });
        let receiver = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let sender = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let announcement = announcement_packet(
            &DiscoveryIdentity {
                peer_id: peer_b.peer_id(),
                device_name: "Remote device".to_owned(),
                port: remote.port as u16,
            },
            "announce",
        );

        handle_message(
            &receiver,
            &peer_a,
            &state,
            &publish,
            announcement.as_bytes(),
            sender.local_addr().unwrap(),
        ).await;

        let connected = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if let Some(peer) = peer_a.list_peers().await.into_iter().find(|peer| {
                    peer.peer_id == peer_b.peer_id() && peer.status == ConnectionStatus::Connected
                }) {
                    break peer;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }).await.expect("a UDP announcement should initiate a TLS-authenticated connection");

        assert_eq!(connected.host, "127.0.0.1");
        assert_eq!(connected.port, remote.port);
        assert!(peer_b.list_peers().await.iter().any(|peer| {
            peer.peer_id == peer_a.peer_id() && peer.status == ConnectionStatus::Connected
        }));
        assert_eq!(state.lock().await.peers.get(&peer_b.peer_id()).unwrap().snapshot.peer_id, peer_b.peer_id().to_string());

        peer_a.stop_peer().await.unwrap();
        peer_b.stop_peer().await.unwrap();
        drop(peer_a);
        drop(peer_b);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn interleaves_targets_from_multiple_local_subnets() {
        let local = BTreeSet::from([Ipv4Addr::new(10, 0, 0, 1), Ipv4Addr::new(192, 168, 122, 1)]);
        let targets = interleave_subnet_targets(
            vec![
                vec![Ipv4Addr::new(10, 0, 0, 2), Ipv4Addr::new(10, 0, 0, 3)],
                vec![Ipv4Addr::new(192, 168, 122, 2), Ipv4Addr::new(192, 168, 122, 3)],
            ],
            &local,
        );
        assert_eq!(
            targets,
            vec![
                Ipv4Addr::new(10, 0, 0, 2),
                Ipv4Addr::new(192, 168, 122, 2),
                Ipv4Addr::new(10, 0, 0, 3),
                Ipv4Addr::new(192, 168, 122, 3),
            ],
        );
    }

    #[test]
    fn scans_only_bounded_local_subnets_and_skips_the_local_address() {
        let hosts = subnet_scan_hosts(
            Ipv4Addr::new(192, 168, 122, 1),
            Ipv4Addr::new(255, 255, 255, 0),
        );
        assert_eq!(hosts.len(), 253);
        assert!(hosts.contains(&Ipv4Addr::new(192, 168, 122, 2)));
        assert!(hosts.contains(&Ipv4Addr::new(192, 168, 122, 254)));
        assert!(!hosts.contains(&Ipv4Addr::new(192, 168, 122, 1)));

        assert!(subnet_scan_hosts(
            Ipv4Addr::new(10, 0, 0, 1),
            Ipv4Addr::new(255, 255, 0, 0),
        ).is_empty());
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

