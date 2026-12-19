use std::{collections::HashSet, sync::{Arc, Mutex as StdMutex}, time::Duration};

use bytes::BytesMut;
use uuid::Uuid;

use serde::Serialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::{Mutex, broadcast, mpsc};
use webrtc::{
    data_channel::{DataChannel, DataChannelEvent},
    peer_connection::{
        PeerConnection, RTCIceCandidateInit, RTCIceServer,
        RTCPeerConnectionState, RTCSessionDescription,
    },
};

use crate::core::{
    signaling::{self, InternetInvite, SignalingClient, SignalMessage},
    webrtc_transport,
};

const DEFAULT_STUN: &str = "stun:stun.l.google.com:19302";
const SIGNAL_RETRY_DELAY: Duration = Duration::from_secs(2);
const GATHER_TIMEOUT: Duration = Duration::from_secs(25);
const INTERNET_CHUNK_BYTES: usize = 16 * 1024;
const INTERNET_WINDOW_BYTES: u64 = 1024 * 1024;
const MAX_INTERNET_FILE_BYTES: u64 = 50 * 1024 * 1024 * 1024;

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct InternetSessionSnapshot {
    pub status: String,
    pub invite: Option<String>,
    pub authentication_code: Option<String>,
    pub local_confirmed: bool,
    pub remote_confirmed: bool,
    pub secure: bool,
    pub detail: String,
    pub ice_transport_policy: String,
    pub selected_route: String,
    pub local_candidate_type: Option<String>,
    pub remote_candidate_type: Option<String>,
}

impl InternetSessionSnapshot {
    fn new(invite: Option<String>, policy: &str, detail: &str) -> Self {
        Self {
            status: "SIGNALING".to_owned(),
            invite,
            authentication_code: None,
            local_confirmed: false,
            remote_confirmed: false,
            secure: false,
            detail: detail.to_owned(),
            ice_transport_policy: policy.to_owned(),
            selected_route: "UNKNOWN".to_owned(),
            local_candidate_type: None,
            remote_candidate_type: None,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeInternetEvent {
    pub name: String,
    pub payload: Value,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct IncomingFileOffer {
    transfer_id: String,
    file_name: String,
    size: u64,
    sha256: String,
    resume_offset: u64,
}

struct OutgoingTransfer {
    transfer_id: String,
    file_name: String,
    size: u64,
    offset: u64,
    acknowledged_offset: u64,
    pumping: bool,
    end_sent: bool,
}

#[derive(Clone)]
struct IncomingTransfer {
    transfer_id: String,
    file_name: String,
    size: u64,
    sha256: String,
    handle_id: String,
    offset: u64,
    acknowledged_offset: u64,
}

struct PendingChunk {
    transfer_id: String,
    offset: u64,
    length: usize,
    discard: bool,
}

struct SessionState {
    signaling: SignalingClient,
    peer_connection: Arc<dyn PeerConnection>,
    remote_peer_id: Option<String>,
    is_host: bool,
    local_description_sent: bool,
    pending_candidates: Vec<Option<RTCIceCandidateInit>>,
    snapshot: InternetSessionSnapshot,
    channel: Option<Arc<dyn DataChannel>>,
    incoming_offer: Option<IncomingFileOffer>,
    incoming: Option<IncomingTransfer>,
    outgoing: Option<OutgoingTransfer>,
    pending_chunk: Option<PendingChunk>,
    cancelled_transfers: HashSet<String>,
    cursor: u64,
    closed: bool,
}

struct SessionBuildConfig {
    local_peer_id: String,
    signaling: SignalingClient,
    invite_code: Option<String>,
    invite: Option<InternetInvite>,
    is_host: bool,
    ice_policy: String,
    shared_directory: Arc<tokio::sync::RwLock<crate::core::shared_directory::SharedDirectoryService>>,
    receive_store: Arc<StdMutex<Option<crate::core::internet_receive::InternetReceiveStore>>>,
    events: broadcast::Sender<NativeInternetEvent>,
}

pub struct NativeInternetSession {
    local_peer_id: String,
    shared_directory: Arc<tokio::sync::RwLock<crate::core::shared_directory::SharedDirectoryService>>,
    receive_store: Arc<StdMutex<Option<crate::core::internet_receive::InternetReceiveStore>>>,
    state: Mutex<SessionState>,
    gathering_complete: Mutex<mpsc::UnboundedReceiver<()>>,
    send_lock: Mutex<()>,
    events: broadcast::Sender<NativeInternetEvent>,
}

impl NativeInternetSession {
    fn receive_store_handle(&self) -> Result<crate::core::internet_receive::InternetReceiveStore, String> {
        self.receive_store
            .lock()
            .map_err(|_| "Internet receive storage state is poisoned.".to_owned())?
            .as_ref()
            .cloned()
            .ok_or_else(|| "Internet receive storage is not initialized.".to_owned())
    }

    pub async fn create(
        local_peer_id: &str,
        signaling_url: &str,
        ice_policy: &str,
        shared_directory: Arc<tokio::sync::RwLock<crate::core::shared_directory::SharedDirectoryService>>,
        receive_store: Arc<StdMutex<Option<crate::core::internet_receive::InternetReceiveStore>>>,
        events: broadcast::Sender<NativeInternetEvent>,
    ) -> Result<(Arc<Self>, String), String> {
        if !matches!(ice_policy, "all" | "relay") {
            return Err("ICE transport policy must be either all or relay.".to_owned());
        }
        let (signaling, default_invite) = SignalingClient::create_room(signaling_url, local_peer_id).await?;
        let mut invite = match signaling::decode_invite(&default_invite) {
            Ok(invite) => invite,
            Err(error) => {
                let _ = signaling.leave().await;
                return Err(error);
            }
        };
        invite.ice_transport_policy = ice_policy.to_owned();
        let invite_code = match signaling::encode_invite(&invite) {
            Ok(code) => code,
            Err(error) => {
                let _ = signaling.leave().await;
                return Err(error);
            }
        };
        let cleanup_signaling = signaling.clone();
        let session = match Self::build(SessionBuildConfig {
            local_peer_id: local_peer_id.to_owned(),
            signaling,
            invite_code: Some(invite_code.clone()),
            invite: None,
            is_host: true,
            ice_policy: ice_policy.to_owned(),
            shared_directory,
            receive_store,
            events,
        }).await {
            Ok(session) => session,
            Err(error) => {
                let _ = cleanup_signaling.leave().await;
                return Err(error);
            }
        };
        Ok((session, invite_code))
    }

    pub async fn join(
        local_peer_id: &str,
        invite_code: &str,
        shared_directory: Arc<tokio::sync::RwLock<crate::core::shared_directory::SharedDirectoryService>>,
        receive_store: Arc<StdMutex<Option<crate::core::internet_receive::InternetReceiveStore>>>,
        events: broadcast::Sender<NativeInternetEvent>,
    ) -> Result<Arc<Self>, String> {
        let (signaling, invite) = SignalingClient::join_invite(invite_code, local_peer_id).await?;
        let policy = invite.ice_transport_policy.clone();
        let cleanup_signaling = signaling.clone();
        match Self::build(SessionBuildConfig {
            local_peer_id: local_peer_id.to_owned(),
            signaling,
            invite_code: Some(invite_code.to_owned()),
            invite: Some(invite),
            is_host: false,
            ice_policy: policy,
            shared_directory,
            receive_store,
            events,
        }).await {
            Ok(session) => Ok(session),
            Err(error) => {
                // Joining consumes the room's second member slot. Release it
                // on local setup failure so the host receives peer-left and
                // another attempt is not locked out until the room expires.
                let _ = cleanup_signaling.leave().await;
                Err(error)
            }
        }
    }

    async fn build(config: SessionBuildConfig) -> Result<Arc<Self>, String> {
        let SessionBuildConfig {
            local_peer_id,
            signaling,
            invite_code,
            invite,
            is_host,
            ice_policy,
            shared_directory,
            receive_store,
            events,
        } = config;
        let relay_only = ice_policy == "relay";
        let ice_servers = match signaling.turn_credentials().await {
            Ok(servers) => {
                let converted = servers.into_iter().map(|server| RTCIceServer {
                    urls: server.urls,
                    username: server.username,
                    credential: server.credential,
                }).collect::<Vec<_>>();
                if relay_only && !converted.iter().any(|server| server.urls.iter().any(|url| url.to_ascii_lowercase().starts_with("turn"))) {
                    return Err("Relay-only mode was requested, but the signaling service supplied no TURN server.".to_owned());
                }
                converted
            }
            Err(error) if relay_only => return Err(format!("Relay-only mode requires TURN credentials: {error}")),
            Err(_) => vec![RTCIceServer {
                urls: vec![DEFAULT_STUN.to_owned()],
                ..Default::default()
            }],
        };
        let (peer_connection, peer_events) =
            webrtc_transport::create_peer_connection(ice_servers, relay_only).await?;
        let initial_status = if is_host { "SIGNALING" } else { "CONNECTING" };
        let initial_detail = if is_host {
            "Invite created. Waiting for the other device to join."
        } else {
            "Joined the signaling room. Waiting for the host offer."
        };
        let mut snapshot = InternetSessionSnapshot::new(invite_code, &ice_policy, initial_detail);
        snapshot.status = initial_status.to_owned();
        let session = Arc::new(Self {
            local_peer_id: local_peer_id.to_ascii_lowercase(),
            shared_directory,
            receive_store,
            state: Mutex::new(SessionState {
                signaling,
                peer_connection: Arc::clone(&peer_connection),
                remote_peer_id: invite.map(|value| value.host_peer_id),
                is_host,
                local_description_sent: false,
                pending_candidates: Vec::new(),
                snapshot,
                channel: None,
                incoming_offer: None,
                incoming: None,
                outgoing: None,
                pending_chunk: None,
                cancelled_transfers: HashSet::new(),
                cursor: 0,
                closed: false,
            }),
            gathering_complete: Mutex::new(peer_events.ice_gathering_complete),
            send_lock: Mutex::new(()),
            events,
        });

        session.start_peer_event_tasks(
            peer_events.ice_candidates,
            peer_events.remote_data_channels,
            peer_events.connection_states,
        );
        if is_host {
            let channel = peer_connection.create_data_channel("p2p-file-transfer", None).await
                .map_err(|error| format!("Could not create the secure file-transfer channel: {error}"))?;
            session.attach_data_channel(channel).await;
        }
        session.start_signaling_poll();
        session.emit_state().await;
        Ok(session)
    }

    fn start_peer_event_tasks(
        self: &Arc<Self>,
        mut ice_candidates: mpsc::UnboundedReceiver<Option<RTCIceCandidateInit>>,
        mut remote_data_channels: mpsc::UnboundedReceiver<Arc<dyn DataChannel>>,
        mut connection_states: mpsc::UnboundedReceiver<RTCPeerConnectionState>,
    ) {
        let weak = Arc::downgrade(self);
        tokio::spawn(async move {
            while let Some(candidate) = ice_candidates.recv().await {
                let Some(session) = weak.upgrade() else { break; };
                if let Err(error) = session.on_local_candidate(candidate).await {
                    // The local SDP deliberately omits ICE candidates. Losing
                    // a trickled candidate can leave the peer stuck in
                    // CONNECTING forever, so fail closed instead of merely
                    // logging an error and silently dropping that candidate.
                    session.fail(&format!("Could not signal a local ICE candidate: {error}")).await;
                    break;
                }
            }
        });

        let weak = Arc::downgrade(self);
        tokio::spawn(async move {
            while let Some(channel) = remote_data_channels.recv().await {
                let Some(session) = weak.upgrade() else { break; };
                session.attach_data_channel(channel).await;
            }
        });

        let weak = Arc::downgrade(self);
        tokio::spawn(async move {
            while let Some(connection_state) = connection_states.recv().await {
                let Some(session) = weak.upgrade() else { break; };
                session.on_connection_state(connection_state).await;
            }
        });
    }

    fn start_signaling_poll(self: &Arc<Self>) {
        let weak = Arc::downgrade(self);
        tokio::spawn(async move {
            loop {
                let Some(session) = weak.upgrade() else { break; };
                let (signaling, cursor, closed) = {
                    let state = session.state.lock().await;
                    (state.signaling.clone(), state.cursor, state.closed)
                };
                if closed { break; }
                match signaling.poll_messages(cursor).await {
                    Ok(messages) => {
                        for message in messages {
                            {
                                let mut state = session.state.lock().await;
                                state.cursor = state.cursor.max(message.sequence);
                            }
                            if let Err(error) = session.handle_signal_message(message).await {
                                session.fail(&error).await;
                                break;
                            }
                        }
                    }
                    Err(error) => {
                        session.emit_error(&format!("Signaling connection interrupted: {error}"));
                        tokio::time::sleep(SIGNAL_RETRY_DELAY).await;
                    }
                }
            }
        });
    }

    async fn handle_signal_message(&self, message: SignalMessage) -> Result<(), String> {
        match message.message_type.as_str() {
            "peer-joined" => {
                {
                    let mut state = self.state.lock().await;
                    if state.remote_peer_id.as_deref().is_some_and(|id| !id.eq_ignore_ascii_case(&message.from_peer_id)) {
                        return Err("A second remote peer attempted to join this one-to-one session.".to_owned());
                    }
                    state.remote_peer_id = Some(message.from_peer_id.clone());
                    state.snapshot.status = "CONNECTING".to_owned();
                    state.snapshot.detail = "Remote device joined. Negotiating the encrypted connection.".to_owned();
                }
                self.emit_state().await;
                self.flush_pending_candidates().await?;
                let is_host = self.state.lock().await.is_host;
                if is_host {
                    self.create_and_send_offer().await?;
                }
            }
            "offer" => {
                let sdp = message.payload.get("sdp").and_then(Value::as_str)
                    .ok_or_else(|| "The remote offer did not contain an SDP description.".to_owned())?;
                let description = RTCSessionDescription::offer(sdp.to_owned())
                    .map_err(|error| format!("The remote SDP offer is invalid: {error}"))?;
                let peer = {
                    let mut state = self.state.lock().await;
                    state.remote_peer_id = Some(message.from_peer_id.clone());
                    Arc::clone(&state.peer_connection)
                };
                peer.set_remote_description(description).await
                    .map_err(|error| format!("Could not apply the remote SDP offer: {error}"))?;
                self.create_and_send_answer().await?;
            }
            "answer" => {
                let sdp = message.payload.get("sdp").and_then(Value::as_str)
                    .ok_or_else(|| "The remote answer did not contain an SDP description.".to_owned())?;
                let description = RTCSessionDescription::answer(sdp.to_owned())
                    .map_err(|error| format!("The remote SDP answer is invalid: {error}"))?;
                let peer = Arc::clone(&self.state.lock().await.peer_connection);
                peer.set_remote_description(description).await
                    .map_err(|error| format!("Could not apply the remote SDP answer: {error}"))?;
                self.update_safety_code().await;
                self.emit_state().await;
            }
            "ice-candidate" => {
                if let Some(candidate) = message.payload.get("candidate")
                    .filter(|value| !value.is_null())
                {
                    let candidate = serde_json::from_value::<RTCIceCandidateInit>(candidate.clone())
                        .map_err(|_| "The remote ICE candidate is malformed.".to_owned())?;
                    let peer = Arc::clone(&self.state.lock().await.peer_connection);
                    peer.add_ice_candidate(candidate).await
                        .map_err(|error| format!("Could not add the remote ICE candidate: {error}"))?;
                }
            }
            "peer-left" | "hangup" => {
                self.fail("The remote device left the Internet transfer session.").await;
            }
            other => return Err(format!("Unsupported signaling message: {other}")),
        }
        Ok(())
    }

    async fn create_and_send_offer(&self) -> Result<(), String> {
        let (peer, signaling, remote_id) = {
            let state = self.state.lock().await;
            if state.local_description_sent { return Ok(()); }
            (
                Arc::clone(&state.peer_connection),
                state.signaling.clone(),
                state.remote_peer_id.clone().ok_or_else(|| "No remote peer has joined this room.".to_owned())?,
            )
        };
        let offer = peer.create_offer(None).await
            .map_err(|error| format!("Could not create the local SDP offer: {error}"))?;
        peer.set_local_description(offer).await
            .map_err(|error| format!("Could not set the local SDP offer: {error}"))?;
        self.wait_for_ice_gathering().await?;
        let local = peer.local_description().await
            .ok_or_else(|| "The local SDP offer disappeared before signaling.".to_owned())?;
        let sdp = strip_ice_candidates(&local.sdp);
        signaling.send_message(&remote_id, "offer", json!({ "sdp": sdp })).await?;
        {
            let mut state = self.state.lock().await;
            state.local_description_sent = true;
            state.snapshot.status = "CONNECTING".to_owned();
            state.snapshot.detail = "Secure WebRTC offer sent. Establishing the encrypted route.".to_owned();
        }
        self.emit_state().await;
        self.flush_pending_candidates().await
    }

    async fn create_and_send_answer(&self) -> Result<(), String> {
        let (peer, signaling, remote_id) = {
            let state = self.state.lock().await;
            (
                Arc::clone(&state.peer_connection),
                state.signaling.clone(),
                state.remote_peer_id.clone().ok_or_else(|| "The host peer identity is missing.".to_owned())?,
            )
        };
        let answer = peer.create_answer(None).await
            .map_err(|error| format!("Could not create the local SDP answer: {error}"))?;
        peer.set_local_description(answer).await
            .map_err(|error| format!("Could not set the local SDP answer: {error}"))?;
        self.wait_for_ice_gathering().await?;
        let local = peer.local_description().await
            .ok_or_else(|| "The local SDP answer disappeared before signaling.".to_owned())?;
        let sdp = strip_ice_candidates(&local.sdp);
        signaling.send_message(&remote_id, "answer", json!({ "sdp": sdp })).await?;
        {
            let mut state = self.state.lock().await;
            state.local_description_sent = true;
            state.snapshot.status = "CONNECTING".to_owned();
            state.snapshot.detail = "Secure WebRTC answer sent. Establishing the encrypted route.".to_owned();
        }
        self.update_safety_code().await;
        self.emit_state().await;
        self.flush_pending_candidates().await
    }

    async fn wait_for_ice_gathering(&self) -> Result<(), String> {
        let mut receiver = self.gathering_complete.lock().await;
        tokio::time::timeout(GATHER_TIMEOUT, receiver.recv()).await
            .map_err(|_| "ICE candidate gathering timed out. Check your network and TURN configuration.".to_owned())?
            .ok_or_else(|| "ICE candidate gathering stopped unexpectedly.".to_owned())
    }

    async fn on_local_candidate(&self, candidate: Option<RTCIceCandidateInit>) -> Result<(), String> {
        let signal_now = {
            let mut state = self.state.lock().await;
            if state.closed { return Ok(()); }
            if !state.local_description_sent || state.remote_peer_id.is_none() {
                state.pending_candidates.push(candidate.clone());
                false
            } else {
                true
            }
        };
        if signal_now {
            self.send_candidate(candidate).await?;
        }
        Ok(())
    }

    async fn send_candidate(&self, candidate: Option<RTCIceCandidateInit>) -> Result<(), String> {
        let (signaling, remote_id) = {
            let state = self.state.lock().await;
            if state.closed { return Ok(()); }
            (
                state.signaling.clone(),
                state.remote_peer_id.clone().ok_or_else(|| "Cannot signal ICE before the remote peer joins.".to_owned())?,
            )
        };
        signaling.send_message(&remote_id, "ice-candidate", json!({ "candidate": candidate })).await
    }

    async fn flush_pending_candidates(&self) -> Result<(), String> {
        let pending = {
            let mut state = self.state.lock().await;
            if !state.local_description_sent || state.remote_peer_id.is_none() { return Ok(()); }
            std::mem::take(&mut state.pending_candidates)
        };
        for candidate in pending {
            self.send_candidate(candidate).await?;
        }
        Ok(())
    }

    async fn attach_data_channel(self: &Arc<Self>, channel: Arc<dyn DataChannel>) {
        {
            let mut state = self.state.lock().await;
            if state.closed { return; }
            state.channel = Some(Arc::clone(&channel));
        }
        let weak = Arc::downgrade(self);
        tokio::spawn(async move {
            while let Some(event) = channel.poll().await {
                let Some(session) = weak.upgrade() else { break; };
                match event {
                    DataChannelEvent::OnOpen => {
                        session.update_safety_code().await;
                        session.emit_state().await;
                    }
                    DataChannelEvent::OnMessage(message) => {
                        if message.is_string {
                            match String::from_utf8(message.data.to_vec()) {
                                Ok(text) => {
                                    if let Err(error) = session.handle_data_message(&text).await {
                                        session.fail(&error).await;
                                        break;
                                    }
                                }
                                Err(_) => {
                                    session.fail("The remote peer sent invalid UTF-8 data.").await;
                                    break;
                                }
                            }
                        } else if let Err(error) = session.handle_binary_message(message.data.to_vec()).await {
                            session.fail(&error).await;
                            break;
                        }
                    }
                    DataChannelEvent::OnClose => {
                        session.fail("The encrypted data channel was closed by the remote device.").await;
                        break;
                    }
                    DataChannelEvent::OnError => {
                        session.emit_error("A WebRTC data-channel error occurred.");
                    }
                    _ => {}
                }
            }
        });
    }

    async fn handle_data_message(&self, text: &str) -> Result<(), String> {
        let value: Value = serde_json::from_str(text)
            .map_err(|_| "The remote peer sent malformed data-channel JSON.".to_owned())?;
        let message_type = value.get("type").and_then(Value::as_str)
            .ok_or_else(|| "The remote data-channel message has no type.".to_owned())?;
        match message_type {
            "security-confirm" => {
                let code = value.get("authenticationCode").and_then(Value::as_str)
                    .ok_or_else(|| "The remote safety confirmation is malformed.".to_owned())?;
                let mut state = self.state.lock().await;
                let expected = state.snapshot.authentication_code.as_deref()
                    .ok_or_else(|| "The encrypted connection is not ready for safety confirmation.".to_owned())?;
                if code != expected {
                    return Err("The remote device confirmed a different DTLS safety code.".to_owned());
                }
                state.snapshot.remote_confirmed = true;
                state.snapshot.secure = state.snapshot.local_confirmed;
                state.snapshot.status = if state.snapshot.secure { "CONNECTED" } else { "VERIFYING" }.to_owned();
                state.snapshot.detail = if state.snapshot.secure {
                    "Both devices verified the DTLS safety code. The connection is secure.".to_owned()
                } else {
                    "Remote device confirmed the DTLS safety code. Confirm the same code on this device.".to_owned()
                };
                drop(state);
                self.emit_state().await;
            }
            "file-offer" => self.handle_file_offer(&value).await?,
            "file-accept" => self.handle_file_accept(&value).await?,
            "file-reject" => self.handle_file_reject(&value).await?,
            "file-chunk" => self.handle_file_chunk_header(&value).await?,
            "file-ack" => self.handle_file_ack(&value).await?,
            "file-end" => self.handle_file_end(&value).await?,
            "file-complete" => self.handle_file_complete(&value).await?,
            "file-cancel" => self.handle_file_cancel(&value).await?,
            "hangup" => self.fail("The remote device ended the Internet transfer session.").await,
            other => return Err(format!("Unsupported Internet data-channel message: {other}")),
        }
        Ok(())
    }

    async fn handle_binary_message(&self, bytes: Vec<u8>) -> Result<(), String> {
        let pending = {
            let mut state = self.state.lock().await;
            state.pending_chunk.take()
                .ok_or_else(|| "File bytes arrived without a chunk header.".to_owned())?
        };
        if bytes.len() != pending.length {
            return Err("The received file chunk is truncated or has an unexpected length.".to_owned());
        }
        if pending.discard {
            return Ok(());
        }
        let transfer = {
            let state = self.state.lock().await;
            let incoming = state.incoming.as_ref()
                .filter(|item| item.transfer_id == pending.transfer_id)
                .ok_or_else(|| "File bytes arrived without an accepted incoming transfer.".to_owned())?;
            if bytes.len() != pending.length || pending.offset != incoming.offset {
                return Err("The received file chunk is truncated or out of order.".to_owned());
            }
            IncomingTransfer {
                transfer_id: incoming.transfer_id.clone(),
                file_name: incoming.file_name.clone(),
                size: incoming.size,
                sha256: incoming.sha256.clone(),
                handle_id: incoming.handle_id.clone(),
                offset: incoming.offset,
                acknowledged_offset: incoming.acknowledged_offset,
            }
        };
        let write = self.receive_store_handle()?
            .write(&transfer.handle_id, pending.offset, &bytes)?;
        let should_ack = write.next_offset.saturating_sub(transfer.acknowledged_offset) >= INTERNET_WINDOW_BYTES
            || write.next_offset == transfer.size;
        {
            let mut state = self.state.lock().await;
            let active = state.incoming.as_mut()
                .filter(|item| item.transfer_id == transfer.transfer_id)
                .ok_or_else(|| "The incoming transfer was cancelled while receiving data.".to_owned())?;
            active.offset = write.next_offset;
            if should_ack {
                active.acknowledged_offset = write.next_offset;
            }
        }
        self.emit_transfer_progress(
            &transfer.transfer_id, &transfer.file_name, "RECEIVING",
            write.next_offset, transfer.size, "TRANSFERRING",
            "Receiving file from the remote peer.",
        );
        if should_ack {
            self.send_control(json!({
                "type": "file-ack",
                "transferId": transfer.transfer_id,
                "nextOffset": write.next_offset,
            })).await?;
        }
        Ok(())
    }

    async fn handle_file_offer(&self, value: &Value) -> Result<(), String> {
        if !self.is_secure().await {
            return Err("Remote peer attempted file transfer before safety-code verification.".to_owned());
        }
        let transfer_id = value.get("transferId").and_then(Value::as_str).unwrap_or_default();
        let file_name = value.get("fileName").and_then(Value::as_str).unwrap_or_default();
        let Some(size) = value.get("size").and_then(Value::as_u64) else {
            self.send_control(json!({ "type": "file-reject", "transferId": transfer_id })).await?;
            self.emit_error("Rejected an Internet file offer with an invalid size.");
            return Ok(());
        };
        let sha256 = value.get("sha256").and_then(Value::as_str).unwrap_or_default().to_ascii_lowercase();
        if Uuid::parse_str(transfer_id).is_err()
            || !crate::core::shared_directory::is_safe_file_name(file_name)
            || size > MAX_INTERNET_FILE_BYTES
            || sha256.len() != 64
            || !sha256.bytes().all(|byte| byte.is_ascii_hexdigit())
        {
            self.send_control(json!({ "type": "file-reject", "transferId": transfer_id })).await?;
            self.emit_error("Rejected an Internet file offer with invalid metadata.");
            return Ok(());
        }
        {
            let state = self.state.lock().await;
            if state.incoming.is_some() || state.incoming_offer.is_some() || state.outgoing.is_some() {
                drop(state);
                self.send_control(json!({ "type": "file-reject", "transferId": transfer_id })).await?;
                return Ok(());
            }
        }
        let identity = crate::core::internet_receive::InternetReceiveIdentity {
            transfer_id: transfer_id.to_owned(),
            file_name: file_name.to_owned(),
            size,
            sha256: sha256.clone(),
        };
        let resume_offset = match self.receive_store_handle()?.inspect(&identity) {
            Ok(offset) => offset,
            Err(error) => {
                self.send_control(json!({ "type": "file-reject", "transferId": transfer_id })).await?;
                self.emit_error(&format!("The saved partial download could not be resumed: {error}"));
                return Ok(());
            }
        };
        if resume_offset > size
            || (resume_offset != size && resume_offset % INTERNET_CHUNK_BYTES as u64 != 0)
        {
            self.send_control(json!({ "type": "file-reject", "transferId": transfer_id })).await?;
            self.emit_error("The saved Internet receive checkpoint has an invalid offset.");
            return Ok(());
        }
        let offer = IncomingFileOffer {
            transfer_id: transfer_id.to_owned(),
            file_name: file_name.to_owned(),
            size,
            sha256,
            resume_offset,
        };
        {
            let mut state = self.state.lock().await;
            state.cancelled_transfers.remove(transfer_id);
            state.incoming_offer = Some(offer.clone());
        }
        let _ = self.events.send(NativeInternetEvent {
            name: "internetIncomingFileOffer".to_owned(),
            payload: json!(offer),
        });
        self.emit_transfer_progress(
            transfer_id, file_name, "RECEIVING", resume_offset, size, "OFFERED",
            if resume_offset > 0 { "A saved partial transfer is available to resume." } else { "Waiting for you to accept the incoming file." },
        );
        Ok(())
    }

    async fn handle_file_accept(&self, value: &Value) -> Result<(), String> {
        let transfer_id = value.get("transferId").and_then(Value::as_str).unwrap_or_default().to_owned();
        let next_offset = value.get("nextOffset").and_then(Value::as_u64)
            .ok_or_else(|| "The recipient sent an invalid resume offset.".to_owned())?;
        let (file_name, size) = {
            let mut state = self.state.lock().await;
            if state.cancelled_transfers.contains(&transfer_id) {
                return Ok(());
            }
            let transfer = state.outgoing.as_mut()
                .filter(|item| item.transfer_id == transfer_id)
                .ok_or_else(|| "The peer accepted an unknown outgoing file offer.".to_owned())?;
            if next_offset < transfer.acknowledged_offset
                || next_offset > transfer.size
                || (next_offset != transfer.size && next_offset % INTERNET_CHUNK_BYTES as u64 != 0)
                || (transfer.offset > 0 && next_offset > transfer.offset)
            {
                return Err("The recipient requested an invalid resume offset.".to_owned());
            }
            transfer.offset = transfer.offset.max(next_offset);
            transfer.acknowledged_offset = transfer.acknowledged_offset.max(next_offset);
            (transfer.file_name.clone(), transfer.size)
        };
        self.emit_transfer_progress(
            &transfer_id, &file_name, "SENDING", next_offset, size,
            "TRANSFERRING", "Sending file to the remote peer.",
        );
        self.pump_outgoing().await
    }

    async fn handle_file_reject(&self, value: &Value) -> Result<(), String> {
        let transfer_id = value.get("transferId").and_then(Value::as_str).unwrap_or_default();
        let transfer = {
            let mut state = self.state.lock().await;
            if state.outgoing.as_ref().is_some_and(|item| item.transfer_id == transfer_id) {
                state.outgoing.take()
            } else {
                None
            }
        };
        if let Some(transfer) = transfer {
            self.emit_transfer_progress(
                &transfer.transfer_id, &transfer.file_name, "SENDING",
                transfer.acknowledged_offset, transfer.size, "FAILED",
                "The recipient declined the file.",
            );
        }
        Ok(())
    }

    async fn handle_file_chunk_header(&self, value: &Value) -> Result<(), String> {
        let transfer_id = value.get("transferId").and_then(Value::as_str).unwrap_or_default().to_owned();
        let offset = value.get("offset").and_then(Value::as_u64)
            .ok_or_else(|| "The remote peer sent an invalid file chunk offset.".to_owned())?;
        let length = value.get("length").and_then(Value::as_u64)
            .and_then(|value| usize::try_from(value).ok())
            .filter(|length| *length > 0 && *length <= INTERNET_CHUNK_BYTES)
            .ok_or_else(|| "The remote peer sent an invalid file chunk length.".to_owned())?;
        let mut state = self.state.lock().await;
        if state.pending_chunk.is_some() {
            return Err("The remote peer sent a second file chunk header before its binary frame.".to_owned());
        }
        if state.cancelled_transfers.contains(&transfer_id) {
            state.pending_chunk = Some(PendingChunk {
                transfer_id,
                offset,
                length,
                discard: true,
            });
            return Ok(());
        }
        let transfer = state.incoming.as_ref()
            .filter(|item| item.transfer_id == transfer_id)
            .ok_or_else(|| "The remote peer sent file bytes for an unaccepted transfer.".to_owned())?;
        if offset != transfer.offset
            || offset.checked_add(length as u64).is_none_or(|end| end > transfer.size)
        {
            return Err("The remote peer sent an invalid or out-of-order file chunk header.".to_owned());
        }
        state.pending_chunk = Some(PendingChunk {
            transfer_id,
            offset,
            length,
            discard: false,
        });
        Ok(())
    }

    async fn handle_file_ack(&self, value: &Value) -> Result<(), String> {
        let transfer_id = value.get("transferId").and_then(Value::as_str).unwrap_or_default().to_owned();
        let next_offset = value.get("nextOffset").and_then(Value::as_u64)
            .ok_or_else(|| "The remote peer sent an invalid file acknowledgement.".to_owned())?;
        let (file_name, size) = {
            let mut state = self.state.lock().await;
            if state.cancelled_transfers.contains(&transfer_id) {
                return Ok(());
            }
            let transfer = state.outgoing.as_mut()
                .filter(|item| item.transfer_id == transfer_id)
                .ok_or_else(|| "The remote peer acknowledged an unknown transfer.".to_owned())?;
            if next_offset < transfer.acknowledged_offset || next_offset > transfer.offset {
                return Err("The remote peer acknowledged bytes that were not sent.".to_owned());
            }
            transfer.acknowledged_offset = next_offset;
            (transfer.file_name.clone(), transfer.size)
        };
        self.emit_transfer_progress(
            &transfer_id, &file_name, "SENDING", next_offset, size,
            "TRANSFERRING", "Sending file to the remote peer.",
        );
        self.pump_outgoing().await
    }

    async fn handle_file_end(&self, value: &Value) -> Result<(), String> {
        let transfer_id = value.get("transferId").and_then(Value::as_str).unwrap_or_default().to_owned();
        let transfer = {
            let state = self.state.lock().await;
            if state.pending_chunk.is_some() {
                return Err("The remote peer ended the file while a chunk was pending.".to_owned());
            }
            let transfer = state.incoming.as_ref()
                .filter(|item| item.transfer_id == transfer_id)
                .ok_or_else(|| "The remote peer ended an unknown incoming transfer.".to_owned())?;
            if transfer.offset != transfer.size {
                return Err("The remote peer ended the transfer before all bytes arrived.".to_owned());
            }
            transfer.clone()
        };
        let complete_result = self.receive_store_handle()?
            .complete(&transfer.handle_id, &transfer.sha256);
        let completed = match complete_result {
            Ok(completed) => completed,
            Err(error) => {
                let _ = self.receive_store_handle()
                    .and_then(|store| store.abort(&transfer.handle_id));
                self.state.lock().await.incoming = None;
                self.emit_transfer_progress(
                    &transfer.transfer_id, &transfer.file_name, "RECEIVING",
                    transfer.offset, transfer.size, "FAILED",
                    "The completed file failed validation and was discarded.",
                );
                self.emit_error(&format!("Internet file verification failed: {error}"));
                let _ = self.send_control(json!({
                    "type": "file-cancel",
                    "transferId": transfer.transfer_id,
                })).await;
                let _ = self.events.send(NativeInternetEvent {
                    name: "internetIncomingFileOffer".to_owned(),
                    payload: Value::Null,
                });
                return Ok(());
            }
        };
        self.state.lock().await.incoming = None;
        self.send_control(json!({
            "type": "file-complete",
            "transferId": transfer.transfer_id,
        })).await?;
        self.emit_transfer_progress(
            &transfer.transfer_id, &completed.0, "RECEIVING",
            completed.1, completed.1, "COMPLETED",
            "File received and SHA-256 verified.",
        );
        let _ = self.events.send(NativeInternetEvent {
            name: "internetIncomingFileOffer".to_owned(),
            payload: Value::Null,
        });
        Ok(())
    }

    async fn handle_file_complete(&self, value: &Value) -> Result<(), String> {
        let transfer_id = value.get("transferId").and_then(Value::as_str).unwrap_or_default();
        let transfer = {
            let mut state = self.state.lock().await;
            if state.cancelled_transfers.contains(&transfer_id) {
                return Ok(());
            }
            let transfer = state.outgoing.as_ref()
                .filter(|item| item.transfer_id == transfer_id)
                .ok_or_else(|| "The remote peer completed an unknown outgoing transfer.".to_owned())?;
            if transfer.acknowledged_offset != transfer.size {
                return Err("The remote peer reported completion before all bytes were acknowledged.".to_owned());
            }
            state.outgoing.take().expect("outgoing transfer was checked")
        };
        self.emit_transfer_progress(
            &transfer.transfer_id, &transfer.file_name, "SENDING",
            transfer.size, transfer.size, "COMPLETED",
            "Recipient verified the file SHA-256.",
        );
        Ok(())
    }

    async fn handle_file_cancel(&self, value: &Value) -> Result<(), String> {
        let transfer_id = value.get("transferId").and_then(Value::as_str).unwrap_or_default().to_owned();
        let (outgoing, incoming, offer) = {
            let mut state = self.state.lock().await;
            let outgoing = if state.outgoing.as_ref().is_some_and(|item| item.transfer_id == transfer_id) {
                state.outgoing.take()
            } else { None };
            let incoming = if state.incoming.as_ref().is_some_and(|item| item.transfer_id == transfer_id) {
                state.incoming.take()
            } else { None };
            let offer = if state.incoming_offer.as_ref().is_some_and(|item| item.transfer_id == transfer_id) {
                state.incoming_offer.take()
            } else { None };
            state.cancelled_transfers.insert(transfer_id.clone());
            if state.cancelled_transfers.len() > 128 {
                if let Some(oldest) = state.cancelled_transfers.iter().next().cloned() {
                    state.cancelled_transfers.remove(&oldest);
                }
            }
            if state.pending_chunk.as_ref().is_some_and(|pending| pending.transfer_id == transfer_id) {
                if let Some(pending) = state.pending_chunk.as_mut() {
                    pending.discard = true;
                }
            }
            (outgoing, incoming, offer)
        };
        if let Some(transfer) = outgoing {
            self.emit_transfer_progress(
                &transfer.transfer_id, &transfer.file_name, "SENDING",
                transfer.acknowledged_offset, transfer.size, "CANCELLED",
                "The remote peer cancelled the transfer.",
            );
        }
        if let Some(transfer) = incoming {
            self.receive_store_handle()?.abort(&transfer.handle_id)?;
            self.emit_transfer_progress(
                &transfer.transfer_id, &transfer.file_name, "RECEIVING",
                transfer.offset, transfer.size, "CANCELLED",
                "The remote peer cancelled the transfer.",
            );
        }
        if let Some(offer) = offer {
            self.emit_transfer_progress(
                &offer.transfer_id, &offer.file_name, "RECEIVING",
                offer.resume_offset, offer.size, "CANCELLED",
                "The remote peer cancelled the incoming offer.",
            );
        }
        let _ = self.events.send(NativeInternetEvent {
            name: "internetIncomingFileOffer".to_owned(),
            payload: Value::Null,
        });
        Ok(())
    }

    async fn pump_outgoing(&self) -> Result<(), String> {
        {
            let mut state = self.state.lock().await;
            if !state.snapshot.secure || state.closed {
                return Err("The Internet session is not securely connected.".to_owned());
            }
            let transfer = state.outgoing.as_mut()
                .ok_or_else(|| "There is no outgoing Internet transfer.".to_owned())?;
            if transfer.pumping { return Ok(()); }
            transfer.pumping = true;
        }

        loop {
            enum PumpAction {
                Chunk { id: String, name: String, size: u64, offset: u64, channel: Arc<dyn DataChannel> },
                End { id: String, channel: Arc<dyn DataChannel> },
                Stop,
            }
            let action = {
                let mut state = self.state.lock().await;
                let Some(channel) = state.channel.clone() else {
                    if let Some(transfer) = state.outgoing.as_mut() { transfer.pumping = false; }
                    return Err("The WebRTC data channel is not open.".to_owned());
                };
                let Some(transfer) = state.outgoing.as_mut() else { return Ok(()); };
                if transfer.offset.saturating_sub(transfer.acknowledged_offset) >= INTERNET_WINDOW_BYTES {
                    transfer.pumping = false;
                    PumpAction::Stop
                } else if transfer.offset == transfer.size {
                    if transfer.acknowledged_offset == transfer.size && !transfer.end_sent {
                        transfer.end_sent = true;
                        transfer.pumping = false;
                        PumpAction::End { id: transfer.transfer_id.clone(), channel }
                    } else {
                        transfer.pumping = false;
                        PumpAction::Stop
                    }
                } else {
                    PumpAction::Chunk {
                        id: transfer.transfer_id.clone(),
                        name: transfer.file_name.clone(),
                        size: transfer.size,
                        offset: transfer.offset,
                        channel,
                    }
                }
            };
            match action {
                PumpAction::Stop => return Ok(()),
                PumpAction::End { id, channel } => {
                    let _send_guard = self.send_lock.lock().await;
                    channel.send_text(&json!({ "type": "file-end", "transferId": id }).to_string()).await
                        .map_err(|error| format!("Could not finish the outgoing Internet transfer: {error}"))?;
                    return Ok(());
                }
                PumpAction::Chunk { id, name, size, offset, channel } => {
                    let length = (size - offset).min(INTERNET_CHUNK_BYTES as u64) as usize;
                    let chunk = match self.shared_directory.read().await.read_file_range(&name, offset, length) {
                        Ok(bytes) if bytes.len() == length => bytes,
                        Ok(_) => {
                            if let Some(transfer) = self.state.lock().await.outgoing.as_mut() { transfer.pumping = false; }
                            return Err("The shared file returned a short chunk during Internet transfer.".to_owned());
                        }
                        Err(error) => {
                            if let Some(transfer) = self.state.lock().await.outgoing.as_mut() { transfer.pumping = false; }
                            return Err(error);
                        }
                    };
                    let _send_guard = self.send_lock.lock().await;
                    {
                        let mut state = self.state.lock().await;
                        let Some(transfer) = state.outgoing.as_mut()
                            .filter(|transfer| transfer.transfer_id == id && transfer.offset == offset)
                        else {
                            continue;
                        };
                        // Publish the sent range before it can be acknowledged by the
                        // remote event loop; otherwise a fast ACK can look like an
                        // acknowledgement for bytes we have not sent yet.
                        transfer.offset = transfer.offset.saturating_add(length as u64);
                    }
                    let header = json!({
                        "type": "file-chunk",
                        "transferId": id,
                        "offset": offset,
                        "length": length,
                    });
                    if let Err(error) = channel.send_text(&header.to_string()).await {
                        if let Some(transfer) = self.state.lock().await.outgoing.as_mut() { transfer.pumping = false; }
                        return Err(format!("Could not send the Internet file chunk header: {error}"));
                    }
                    if let Err(error) = channel.send(BytesMut::from(chunk.as_slice())).await {
                        if let Some(transfer) = self.state.lock().await.outgoing.as_mut() { transfer.pumping = false; }
                        return Err(format!("Could not send Internet file bytes: {error}"));
                    }
                    drop(_send_guard);
                    self.emit_transfer_progress(
                        &id, &name, "SENDING", offset + length as u64,
                        size, "TRANSFERRING", "Sending file to the remote peer.",
                    );
                }
            }
        }
    }

    async fn send_control(&self, message: Value) -> Result<(), String> {
        let channel = {
            let state = self.state.lock().await;
            if !state.snapshot.secure {
                return Err("Both devices must confirm the matching DTLS safety code first.".to_owned());
            }
            state.channel.clone()
                .ok_or_else(|| "The secure WebRTC data channel is not open.".to_owned())?
        };
        let _send_guard = self.send_lock.lock().await;
        channel.send_text(&message.to_string()).await
            .map_err(|error| format!("Could not send Internet transfer control data: {error}"))
    }

    async fn is_secure(&self) -> bool {
        self.state.lock().await.snapshot.secure
    }

    fn emit_transfer_progress(
        &self,
        transfer_id: &str,
        file_name: &str,
        direction: &str,
        transferred_bytes: u64,
        total_bytes: u64,
        status: &str,
        detail: &str,
    ) {
        let _ = self.events.send(NativeInternetEvent {
            name: "internetTransferProgress".to_owned(),
            payload: json!({
                "transferId": transfer_id,
                "fileName": file_name,
                "direction": direction,
                "transferredBytes": transferred_bytes,
                "totalBytes": total_bytes,
                "status": status,
                "detail": detail,
            }),
        });
    }

    pub async fn send_file(&self, file_name: &str) -> Result<(), String> {
        if !self.is_secure().await {
            return Err("Both devices must confirm the matching safety code first.".to_owned());
        }
        {
            let state = self.state.lock().await;
            if state.outgoing.is_some() || state.incoming.is_some() || state.incoming_offer.is_some() {
                return Err("Finish the current Internet transfer first.".to_owned());
            }
        }
        let metadata = self.shared_directory.read().await.file_metadata(file_name)?;
        if metadata.size > MAX_INTERNET_FILE_BYTES {
            return Err("The selected file exceeds the 50 GiB Internet transfer limit.".to_owned());
        }
        let transfer_id = stable_transfer_id(
            &metadata.file_name,
            metadata.size,
            &metadata.sha256,
        );
        {
            let mut state = self.state.lock().await;
            if state.outgoing.is_some() || state.incoming.is_some() || state.incoming_offer.is_some() {
                return Err("Another Internet transfer was started concurrently.".to_owned());
            }
            state.cancelled_transfers.remove(&transfer_id);
            state.outgoing = Some(OutgoingTransfer {
                transfer_id: transfer_id.clone(),
                file_name: metadata.file_name.clone(),
                size: metadata.size,
                offset: 0,
                acknowledged_offset: 0,
                pumping: false,
                end_sent: false,
            });
        }
        self.emit_transfer_progress(
            &transfer_id, &metadata.file_name, "SENDING", 0,
            metadata.size, "OFFERED", "Waiting for the recipient to accept.",
        );
        if let Err(error) = self.send_control(json!({
            "type": "file-offer",
            "transferId": transfer_id,
            "fileName": metadata.file_name,
            "size": metadata.size,
            "sha256": metadata.sha256,
        })).await {
            self.state.lock().await.outgoing = None;
            return Err(error);
        }
        Ok(())
    }

    pub async fn accept_incoming_file(&self, target_path: &str) -> Result<crate::core::internet_receive::InternetReceiveHandle, String> {
        if !self.is_secure().await {
            return Err("Both devices must confirm the matching safety code first.".to_owned());
        }
        let offer = self.state.lock().await.incoming_offer.clone()
            .ok_or_else(|| "There is no incoming Internet file offer to accept.".to_owned())?;
        let identity = crate::core::internet_receive::InternetReceiveIdentity {
            transfer_id: offer.transfer_id.clone(),
            file_name: offer.file_name.clone(),
            size: offer.size,
            sha256: offer.sha256.clone(),
        };
        let handle = self.receive_store_handle()?.begin(identity, target_path)?;
        {
            let mut state = self.state.lock().await;
            if state.incoming_offer.as_ref().is_none_or(|current| current.transfer_id != offer.transfer_id) {
                drop(state);
                self.receive_store_handle()?.suspend(&handle.handle_id)?;
                return Err("The incoming file offer changed before it could be accepted.".to_owned());
            }
            state.incoming_offer = None;
            state.incoming = Some(IncomingTransfer {
                transfer_id: offer.transfer_id.clone(),
                file_name: handle.file_name.clone(),
                size: offer.size,
                sha256: offer.sha256.clone(),
                handle_id: handle.handle_id.clone(),
                offset: handle.offset,
                acknowledged_offset: handle.offset,
            });
        }
        let _ = self.events.send(NativeInternetEvent {
            name: "internetIncomingFileOffer".to_owned(),
            payload: Value::Null,
        });
        self.emit_transfer_progress(
            &offer.transfer_id, &handle.file_name, "RECEIVING",
            handle.offset, offer.size, "TRANSFERRING",
            if handle.offset > 0 { "Resuming from a durable checkpoint saved by an earlier session." } else { "Receiving file from the remote peer." },
        );
        if let Err(error) = self.send_control(json!({
            "type": "file-accept",
            "transferId": offer.transfer_id,
            "nextOffset": handle.offset,
        })).await {
            let _ = self.receive_store_handle()
                .and_then(|store| store.suspend(&handle.handle_id));
            self.state.lock().await.incoming = None;
            return Err(error);
        }
        Ok(handle)
    }

    pub async fn reject_incoming_file(&self) -> Result<(), String> {
        let offer = self.state.lock().await.incoming_offer.take();
        if let Some(offer) = offer {
            self.state.lock().await.cancelled_transfers.insert(offer.transfer_id.clone());
            self.send_control(json!({
                "type": "file-reject",
                "transferId": offer.transfer_id,
            })).await?;
            self.emit_transfer_progress(
                &offer.transfer_id, &offer.file_name, "RECEIVING",
                offer.resume_offset, offer.size, "CANCELLED",
                "Incoming file offer declined.",
            );
            let _ = self.events.send(NativeInternetEvent {
                name: "internetIncomingFileOffer".to_owned(),
                payload: Value::Null,
            });
        }
        Ok(())
    }

    pub async fn cancel_transfer(&self) -> Result<(), String> {
        let (outgoing, incoming, offer) = {
            let mut state = self.state.lock().await;
            let outgoing = state.outgoing.take();
            let incoming = state.incoming.take();
            let offer = state.incoming_offer.take();
            let cancelled_id = outgoing.as_ref().map(|item| item.transfer_id.as_str())
                .or_else(|| incoming.as_ref().map(|item| item.transfer_id.as_str()))
                .or_else(|| offer.as_ref().map(|item| item.transfer_id.as_str()));
            if let Some(transfer_id) = cancelled_id {
                state.cancelled_transfers.insert(transfer_id.to_owned());
                if state.cancelled_transfers.len() > 128 {
                    if let Some(oldest) = state.cancelled_transfers.iter().next().cloned() {
                        state.cancelled_transfers.remove(&oldest);
                    }
                }
                if state.pending_chunk.as_ref().is_some_and(|pending| pending.transfer_id == transfer_id) {
                    if let Some(pending) = state.pending_chunk.as_mut() {
                        pending.discard = true;
                    }
                }
            }
            (outgoing, incoming, offer)
        };
        if let Some(transfer) = outgoing {
            let _ = self.send_control(json!({
                "type": "file-cancel",
                "transferId": transfer.transfer_id,
            })).await;
            self.emit_transfer_progress(
                &transfer.transfer_id, &transfer.file_name, "SENDING",
                transfer.acknowledged_offset, transfer.size, "CANCELLED",
                "Outgoing transfer cancelled.",
            );
            return Ok(());
        }
        if let Some(transfer) = incoming {
            self.receive_store_handle()?.abort(&transfer.handle_id)?;
            let _ = self.send_control(json!({
                "type": "file-cancel",
                "transferId": transfer.transfer_id,
            })).await;
            self.emit_transfer_progress(
                &transfer.transfer_id, &transfer.file_name, "RECEIVING",
                transfer.offset, transfer.size, "CANCELLED",
                "Incoming transfer cancelled.",
            );
            return Ok(());
        }
        if let Some(offer) = offer {
            self.send_control(json!({
                "type": "file-reject",
                "transferId": offer.transfer_id,
            })).await?;
            self.emit_transfer_progress(
                &offer.transfer_id, &offer.file_name, "RECEIVING",
                offer.resume_offset, offer.size, "CANCELLED",
                "Incoming file offer declined.",
            );
            let _ = self.events.send(NativeInternetEvent {
                name: "internetIncomingFileOffer".to_owned(),
                payload: Value::Null,
            });
        }
        Ok(())
    }



    async fn on_connection_state(&self, connection_state: RTCPeerConnectionState) {
        match connection_state {
            RTCPeerConnectionState::Connected => {
                self.update_safety_code().await;
                self.emit_state().await;
            }
            RTCPeerConnectionState::Failed => self.fail("The WebRTC connection failed. Try another network or TURN relay.").await,
            RTCPeerConnectionState::Disconnected => {
                let mut state = self.state.lock().await;
                if !state.closed {
                    state.snapshot.status = "CONNECTING".to_owned();
                    state.snapshot.detail = "The network route was interrupted. Waiting for ICE recovery.".to_owned();
                }
                drop(state);
                self.emit_state().await;
            }
            RTCPeerConnectionState::Closed => self.fail("The WebRTC peer connection closed.").await,
            _ => {}
        }
    }

    async fn update_safety_code(&self) {
        let peer = Arc::clone(&self.state.lock().await.peer_connection);
        let local = peer.local_description().await;
        let remote = peer.remote_description().await;
        let Some(code) = local.as_ref().zip(remote.as_ref()).and_then(|(local, remote)| {
            safety_code(&local.sdp, &remote.sdp)
        }) else {
            return;
        };
        let mut state = self.state.lock().await;
        if state.snapshot.authentication_code.is_none() {
            state.snapshot.authentication_code = Some(code);
            state.snapshot.status = "VERIFYING".to_owned();
            state.snapshot.detail = "Compare the 8-digit DTLS safety code on both devices before confirming.".to_owned();
        }
    }

    pub async fn confirm_safety_code(&self) -> Result<InternetSessionSnapshot, String> {
        let (channel, code) = {
            let state = self.state.lock().await;
            let code = state.snapshot.authentication_code.clone()
                .ok_or_else(|| "The DTLS safety code is not available yet.".to_owned())?;
            let channel = state.channel.clone()
                .ok_or_else(|| "The secure data channel is not open yet.".to_owned())?;
            (channel, code)
        };
        {
            let _send_guard = self.send_lock.lock().await;
            channel.send_text(&json!({
                "type": "security-confirm",
                "authenticationCode": code,
            }).to_string()).await
                .map_err(|error| format!("Could not send the local safety confirmation: {error}"))?;
        }
        {
            let mut state = self.state.lock().await;
            state.snapshot.local_confirmed = true;
            state.snapshot.secure = state.snapshot.remote_confirmed;
            state.snapshot.status = if state.snapshot.secure { "CONNECTED" } else { "VERIFYING" }.to_owned();
            state.snapshot.detail = if state.snapshot.secure {
                "Both devices verified the DTLS safety code. The connection is secure.".to_owned()
            } else {
                "You confirmed the DTLS safety code. Waiting for the remote device to confirm.".to_owned()
            };
        }
        self.emit_state().await;
        Ok(self.snapshot().await)
    }

    pub async fn snapshot(&self) -> InternetSessionSnapshot {
        self.state.lock().await.snapshot.clone()
    }

    pub async fn close(&self) -> Result<(), String> {
        let (signaling, peer, channel, remote, outgoing, incoming, offer) = {
            let mut state = self.state.lock().await;
            if state.closed { return Ok(()); }
            state.closed = true;
            state.snapshot.status = "CLOSED".to_owned();
            state.snapshot.secure = false;
            state.snapshot.detail = "Internet transfer session closed.".to_owned();
            state.pending_chunk = None;
            (
                state.signaling.clone(),
                Arc::clone(&state.peer_connection),
                state.channel.clone(),
                state.remote_peer_id.clone(),
                state.outgoing.take(),
                state.incoming.take(),
                state.incoming_offer.take(),
            )
        };

        let mut cleanup_error: Option<String> = None;
        if let Some(transfer) = outgoing {
            self.emit_transfer_progress(
                &transfer.transfer_id, &transfer.file_name, "SENDING",
                transfer.acknowledged_offset, transfer.size, "INTERRUPTED",
                "Session closed before the outgoing transfer completed.",
            );
        }
        if let Some(transfer) = incoming {
            if let Err(error) = self.receive_store_handle()
                .and_then(|store| store.suspend(&transfer.handle_id))
            {
                cleanup_error = Some(format!(
                    "The session closed, but its incoming partial file could not be checkpointed: {error}"
                ));
            }
            self.emit_transfer_progress(
                &transfer.transfer_id, &transfer.file_name, "RECEIVING",
                transfer.offset, transfer.size, "INTERRUPTED",
                "Session closed. The last durable checkpoint was retained when available.",
            );
        }
        if let Some(offer) = offer {
            self.emit_transfer_progress(
                &offer.transfer_id, &offer.file_name, "RECEIVING",
                offer.resume_offset, offer.size, "INTERRUPTED",
                "Session closed before the incoming file was accepted.",
            );
            let _ = self.events.send(NativeInternetEvent {
                name: "internetIncomingFileOffer".to_owned(),
                payload: Value::Null,
            });
        }

        {
            let _send_guard = self.send_lock.lock().await;
            if let (Some(remote), Some(channel)) = (remote.as_deref(), channel.as_ref()) {
                let _ = channel.send_text(r#"{"type":"hangup"}"#).await;
                let _ = signaling.send_message(remote, "hangup", json!({})).await;
            } else if let Some(remote) = remote.as_deref() {
                let _ = signaling.send_message(remote, "hangup", json!({})).await;
            }
            if let Some(channel) = channel.as_ref() {
                if let Err(error) = channel.close().await {
                    cleanup_error.get_or_insert_with(|| {
                        format!("Could not close the Internet data channel cleanly: {error}")
                    });
                }
            }
        }

        if let Err(error) = peer.close().await {
            cleanup_error.get_or_insert_with(|| {
                format!("Could not close the native WebRTC peer connection cleanly: {error}")
            });
        }
        if let Err(error) = signaling.leave().await {
            cleanup_error.get_or_insert_with(|| {
                format!("Could not leave the signaling room cleanly: {error}")
            });
        }
        self.emit_state().await;

        match cleanup_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    async fn fail(&self, message: &str) {
        let (signaling, peer, channel, remote, outgoing, incoming, offer) = {
            let mut state = self.state.lock().await;
            if state.closed { return; }
            state.closed = true;
            state.snapshot.status = "FAILED".to_owned();
            state.snapshot.secure = false;
            state.snapshot.detail = message.to_owned();
            state.pending_chunk = None;
            (
                state.signaling.clone(),
                Arc::clone(&state.peer_connection),
                state.channel.clone(),
                state.remote_peer_id.clone(),
                state.outgoing.take(),
                state.incoming.take(),
                state.incoming_offer.take(),
            )
        };
        if let Some(transfer) = outgoing {
            self.emit_transfer_progress(
                &transfer.transfer_id, &transfer.file_name, "SENDING",
                transfer.acknowledged_offset, transfer.size, "INTERRUPTED",
                "The Internet connection failed before the transfer completed.",
            );
        }
        if let Some(transfer) = incoming {
            let _ = self.receive_store_handle()
                .and_then(|store| store.suspend(&transfer.handle_id));
            self.emit_transfer_progress(
                &transfer.transfer_id, &transfer.file_name, "RECEIVING",
                transfer.offset, transfer.size, "INTERRUPTED",
                "The connection failed. The durable partial download was kept for a later resume.",
            );
        }
        if let Some(offer) = offer {
            self.emit_transfer_progress(
                &offer.transfer_id, &offer.file_name, "RECEIVING",
                offer.resume_offset, offer.size, "INTERRUPTED",
                "The connection failed before the incoming file was accepted.",
            );
            let _ = self.events.send(NativeInternetEvent {
                name: "internetIncomingFileOffer".to_owned(),
                payload: Value::Null,
            });
        }
        {
            let _send_guard = self.send_lock.lock().await;
            if let (Some(remote), Some(channel)) = (remote.as_deref(), channel.as_ref()) {
                let _ = channel.send_text(r#"{"type":"hangup"}"#).await;
                let _ = signaling.send_message(remote, "hangup", json!({})).await;
            } else if let Some(remote) = remote.as_deref() {
                let _ = signaling.send_message(remote, "hangup", json!({})).await;
            }
            if let Some(channel) = channel.as_ref() {
                let _ = channel.close().await;
            }
        }
        let _ = peer.close().await;
        let _ = signaling.leave().await;
        self.emit_error(message);
        self.emit_state().await;
    }

    fn emit_error(&self, message: &str) {
        let _ = self.events.send(NativeInternetEvent {
            name: "internetError".to_owned(),
            payload: json!({ "message": message }),
        });
    }

    async fn emit_state(&self) {
        let snapshot = self.state.lock().await.snapshot.clone();
        let _ = self.events.send(NativeInternetEvent {
            name: "internetStateChanged".to_owned(),
            payload: json!(snapshot),
        });
    }
}

fn strip_ice_candidates(sdp: &str) -> String {
    sdp.lines()
        .filter(|line| !line.starts_with("a=candidate:") && *line != "a=end-of-candidates")
        .collect::<Vec<_>>()
        .join("\r\n") + "\r\n"
}

fn safety_code(local_sdp: &str, remote_sdp: &str) -> Option<String> {
    let mut fingerprints = [
        extract_dtls_fingerprint(local_sdp)?,
        extract_dtls_fingerprint(remote_sdp)?,
    ];
    fingerprints.sort();
    if fingerprints[0] == fingerprints[1] { return None; }
    let digest = Sha256::digest(format!("{}:{}", fingerprints[0], fingerprints[1]).as_bytes());
    let number = u32::from_be_bytes(digest[..4].try_into().ok()?) % 100_000_000;
    Some(format!("{:04}-{:04}", number / 10_000, number % 10_000))
}

fn extract_dtls_fingerprint(sdp: &str) -> Option<String> {
    sdp.lines().find_map(|line| {
        let mut parts = line.split_whitespace();
        let attribute = parts.next()?;
        let value = parts.next()?;
        if !attribute.eq_ignore_ascii_case("a=fingerprint:sha-256") { return None; }
        let normalized = value.replace(':', "").to_ascii_uppercase();
        if normalized.len() != 64 || !normalized.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return None;
        }
        Some(normalized)
    })
}

fn stable_transfer_id(file_name: &str, size: u64, sha256: &str) -> String {
    let identity = format!(
        "p2p-file-sharing-internet-resume-v1\\0{}\\0{}\\0{}",
        file_name,
        size,
        sha256.to_ascii_lowercase(),
    );
    let digest = Sha256::digest(identity.as_bytes());
    let mut uuid_bytes = [0_u8; 16];
    uuid_bytes.copy_from_slice(&digest[..16]);
    uuid_bytes[6] = (uuid_bytes[6] & 0x0f) | 0x40;
    uuid_bytes[8] = (uuid_bytes[8] & 0x3f) | 0x80;
    Uuid::from_bytes(uuid_bytes).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stable_transfer_id_matches_the_renderer_resume_algorithm() {
        assert_eq!(
            stable_transfer_id(
                "file.bin",
                3,
                "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
            ),
            "efca44c1-878d-4c54-8eba-bbf99e148bd8",
        );
        assert_eq!(
            stable_transfer_id(
                "file.bin",
                3,
                "BA7816BF8F01CFEA414140DE5DAE2223B00361A396177A9CB410FF61F20015AD",
            ),
            stable_transfer_id(
                "file.bin",
                3,
                "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
            ),
        );
    }

    #[test]
    fn safety_code_is_independent_of_fingerprint_order() {
        let left = format!("v=0\r\na=fingerprint:sha-256 {}\r\n", "AA:".repeat(31) + "AA");
        let right = format!("v=0\r\na=fingerprint:sha-256 {}\r\n", "BB:".repeat(31) + "BB");
        assert_eq!(safety_code(&left, &right), safety_code(&right, &left));
        assert!(safety_code(&left, &right).is_some());
    }

    #[test]
    fn safety_code_rejects_missing_or_invalid_dtls_fingerprints() {
        assert!(safety_code("v=0\r\n", "v=0\r\n").is_none());
        assert!(extract_dtls_fingerprint("a=fingerprint:sha-256 not-a-fingerprint").is_none());
    }

    #[test]
    fn candidate_stripping_keeps_non_ice_sdp_lines() {
        let sdp = "v=0\r\na=group:BUNDLE 0\r\na=candidate:1 1 udp 1 127.0.0.1 1234 typ host\r\na=end-of-candidates\r\n";
        let stripped = strip_ice_candidates(sdp);
        assert!(stripped.contains("a=group:BUNDLE 0"));
        assert!(!stripped.contains("a=candidate:"));
        assert!(!stripped.contains("a=end-of-candidates"));
    }
}
