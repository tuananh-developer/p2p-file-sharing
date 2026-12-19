use std::sync::Arc;

use tokio::sync::mpsc;
use webrtc::{
    data_channel::DataChannel,
    peer_connection::{
        PeerConnection, PeerConnectionBuilder, PeerConnectionEventHandler,
        RTCConfigurationBuilder, RTCIceServer, RTCIceTransportPolicy,
        RTCIceGatheringState, RTCPeerConnectionState, RTCPeerConnectionIceEvent,
        RTCIceCandidateInit,
    },
    runtime::default_runtime,
};

pub struct PeerConnectionEvents {
    pub ice_gathering_complete: mpsc::UnboundedReceiver<()>,
    pub ice_candidates: mpsc::UnboundedReceiver<Option<RTCIceCandidateInit>>,
    pub remote_data_channels: mpsc::UnboundedReceiver<Arc<dyn DataChannel>>,
    pub connection_states: mpsc::UnboundedReceiver<RTCPeerConnectionState>,
}

struct PeerConnectionHandler {
    ice_gathering_complete: mpsc::UnboundedSender<()>,
    ice_candidates: mpsc::UnboundedSender<Option<RTCIceCandidateInit>>,
    remote_data_channels: mpsc::UnboundedSender<Arc<dyn DataChannel>>,
    connection_states: mpsc::UnboundedSender<RTCPeerConnectionState>,
}

#[async_trait::async_trait]
impl PeerConnectionEventHandler for PeerConnectionHandler {
    async fn on_ice_candidate(&self, event: RTCPeerConnectionIceEvent) {
        let candidate = if event.candidate.address.is_empty() {
            None
        } else {
            event.candidate.to_json().ok()
        };
        let _ = self.ice_candidates.send(candidate);
    }

    async fn on_ice_gathering_state_change(&self, state: RTCIceGatheringState) {
        if state == RTCIceGatheringState::Complete {
            let _ = self.ice_gathering_complete.send(());
        }
    }

    async fn on_data_channel(&self, channel: Arc<dyn DataChannel>) {
        let _ = self.remote_data_channels.send(channel);
    }

    async fn on_connection_state_change(&self, state: RTCPeerConnectionState) {
        let _ = self.connection_states.send(state);
    }
}

pub async fn create_peer_connection(
    ice_servers: Vec<RTCIceServer>,
    relay_only: bool,
) -> Result<(Arc<dyn PeerConnection>, PeerConnectionEvents), String> {
    let (gather_tx, gather_rx) = mpsc::unbounded_channel();
    let (ice_tx, ice_rx) = mpsc::unbounded_channel();
    let (data_channel_tx, data_channel_rx) = mpsc::unbounded_channel();
    let (state_tx, state_rx) = mpsc::unbounded_channel();

    let runtime = default_runtime()
        .ok_or_else(|| "The WebRTC crate was built without a supported async runtime.".to_owned())?;
    let policy = if relay_only {
        RTCIceTransportPolicy::Relay
    } else {
        RTCIceTransportPolicy::All
    };
    let configuration = RTCConfigurationBuilder::new()
        .with_ice_servers(ice_servers)
        .with_ice_transport_policy(policy)
        .build();
    let handler = Arc::new(PeerConnectionHandler {
        ice_gathering_complete: gather_tx,
        ice_candidates: ice_tx,
        remote_data_channels: data_channel_tx,
        connection_states: state_tx,
    });

    let peer = PeerConnectionBuilder::new()
        .with_configuration(configuration)
        .with_runtime(runtime)
        .with_handler(handler)
        .with_udp_addrs(vec!["0.0.0.0:0".to_owned()])
        .with_data_channel_send_buffer_limit(512 * 1024)
        .build()
        .await
        .map_err(|error| format!("Could not create the native WebRTC peer connection: {error}"))?;

    Ok((
        Arc::new(peer),
        PeerConnectionEvents {
            ice_gathering_complete: gather_rx,
            ice_candidates: ice_rx,
            remote_data_channels: data_channel_rx,
            connection_states: state_rx,
        },
    ))
}
