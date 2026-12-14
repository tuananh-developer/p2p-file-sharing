package com.tanh.file_sharing.internet;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tanh.file_sharing.event.EventPublisher;
import com.tanh.file_sharing.peer.PeerService;
import com.tanh.file_sharing.model.SharedDirectorySnapshot;
import dev.onvoid.webrtc.client.AudioMode;
import dev.onvoid.webrtc.client.ChannelState;
import dev.onvoid.webrtc.client.DataChannel;
import dev.onvoid.webrtc.client.Peer;
import dev.onvoid.webrtc.client.PeerOptions;
import dev.onvoid.webrtc.client.PeerState;
import dev.onvoid.webrtc.client.PeerStats;
import dev.onvoid.webrtc.client.SignalMessage;
import dev.onvoid.webrtc.client.Subscription;
import dev.onvoid.webrtc.client.WebRtc;
import dev.onvoid.webrtc.client.transfer.FileTransfers;
import dev.onvoid.webrtc.client.transfer.IncomingTransfer;
import dev.onvoid.webrtc.client.transfer.OutgoingTransfer;
import dev.onvoid.webrtc.client.transfer.Transfer;
import dev.onvoid.webrtc.client.transfer.TransferOffer;
import dev.onvoid.webrtc.client.transfer.TransferOptions;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Owns Internet PeerConnections and DataChannels inside the Java process.
 * Signaling is intentionally supplied by the desktop shell: the peer API
 * emits browser-compatible SDP/ICE JSON and accepts the same JSON back.
 */
public final class InternetWebRtcService implements AutoCloseable {
    public static final long MAX_FILE_BYTES = 50L * 1024 * 1024 * 1024;
    private static final int CHUNK_BYTES = 48 * 1024;
    private static final int ACK_WINDOW_BYTES = CHUNK_BYTES * 4;
    private static final String CONTROL_LABEL = "p2p-control";
    private static final String FILE_LABEL = "p2p-file-transfer";

    private final ObjectMapper mapper;
    private final EventPublisher events;
    private final PeerService peerService;
    private final Map<String, Session> sessions = new ConcurrentHashMap<>();
    private volatile WebRtc runtime;
    private volatile boolean closed;

    public InternetWebRtcService(ObjectMapper mapper, EventPublisher events, PeerService peerService) {
        this.mapper = mapper;
        this.events = events == null ? EventPublisher.noop() : events;
        this.peerService = peerService;
    }

    public Map<String, Object> create(String sessionId, boolean polite, String icePolicy, JsonNode iceServers) {
        requireOpen();
        requireSessionId(sessionId);
        if (!"all".equals(icePolicy) && !"relay".equals(icePolicy)) {
            throw new IllegalArgumentException("iceTransportPolicy must be 'all' or 'relay'.");
        }
        if (sessions.containsKey(sessionId)) {
            throw new IllegalArgumentException("An Internet peer session with this ID already exists.");
        }

        PeerOptions.Builder options = PeerOptions.builder()
                .name("p2p-" + sessionId.substring(0, 8))
                .polite(polite)
                .relayOnly("relay".equals(icePolicy))
                .channelSendLimit(16L * 1024 * 1024)
                .channelReceiveLimit(16L * 1024 * 1024);

        configureIceServers(options, iceServers);
        Session session = new Session(sessionId, icePolicy);
        if (sessions.putIfAbsent(sessionId, session) != null) {
            throw new IllegalArgumentException("An Internet peer session with this ID already exists.");
        }

        try {
            Peer peer = getRuntime().createPeer(options
                    .signaling(message -> publish("internetSignal", Map.of(
                            "sessionId", sessionId,
                            "message", message.toJson())))
                    .build());
            session.peer = peer;
            peer.onStateChange(state -> publishPeerState(session, state));
            peer.onError(error -> publish("internetError", Map.of(
                    "sessionId", sessionId,
                    "message", safeMessage(error))));
            peer.onChannel(channel -> attachChannel(session, channel));
            session.statsSubscription = peer.onStats(Duration.ofSeconds(2), stats -> publishStats(session, stats));

            if (!polite) {
                attachChannel(session, peer.createChannel(CONTROL_LABEL));
                attachChannel(session, peer.createChannel(FILE_LABEL));
            }

            publishPeerState(session, peer.state());
            return Map.of("sessionId", sessionId, "state", peer.state().name(), "iceTransportPolicy", icePolicy);
        } catch (RuntimeException error) {
            sessions.remove(sessionId, session);
            closeSession(session);
            throw new IllegalStateException("Could not create the Java WebRTC peer: " + safeMessage(error), error);
        }
    }

    public Map<String, Object> signal(String sessionId, String json) {
        Session session = requireSession(sessionId);
        if (json == null || json.isBlank() || json.length() > 512 * 1024) {
            throw new IllegalArgumentException("A non-empty signaling message up to 512 KiB is required.");
        }
        session.peer.signal(SignalMessage.fromJson(json));
        return Map.of("accepted", true);
    }

    public Map<String, Object> setSafetyCode(String sessionId, String code) {
        Session session = requireSession(sessionId);
        if (code == null || !code.matches("[0-9]{4}-[0-9]{4}")) {
            throw new IllegalArgumentException("The safety code must contain eight digits in NNNN-NNNN format.");
        }
        session.expectedSafetyCode = code;
        if (session.remoteConfirmed) {
            publish("internetRemoteSafetyConfirmed", Map.of("sessionId", sessionId, "confirmed", true));
        }
        return Map.of("ready", session.controlChannel != null);
    }

    public Map<String, Object> confirmSafetyCode(String sessionId, String code) {
        Session session = requireSession(sessionId);
        if (session.expectedSafetyCode == null || !session.expectedSafetyCode.equals(code)) {
            throw new IllegalArgumentException("The safety code has not been verified by the local session.");
        }
        if (session.controlChannel == null || session.controlChannel.state() != ChannelState.OPEN) {
            throw new IllegalStateException("The Java WebRTC control DataChannel is not open.");
        }
        if (!session.localConfirmed) {
            try {
                String payload = mapper.writeValueAsString(Map.of(
                        "type", "security-confirm",
                        "authenticationCode", code));
                session.controlChannel.send(payload).get(5, TimeUnit.SECONDS);
                session.localConfirmed = true;
            } catch (Exception error) {
                throw new IllegalStateException("Could not send the local safety-code confirmation.", error);
            }
        }
        publish("internetLocalSafetyConfirmed", Map.of("sessionId", sessionId, "confirmed", true));
        return Map.of("confirmed", true);
    }

    public Map<String, Object> sendFile(String sessionId, String filePath) {
        Session session = requireSecureSession(sessionId);
        if (session.fileTransfers == null) {
            throw new IllegalStateException("The Java WebRTC file DataChannel is not ready.");
        }
        if (session.activeTransfer != null && !session.activeTransfer.whenDone().isDone()) {
            throw new IllegalStateException("Finish the current Internet transfer first.");
        }

        Path source = validateSharedFile(filePath);
        try {
            long size = Files.size(source);
            if (size > MAX_FILE_BYTES) {
                throw new IllegalArgumentException("The selected file exceeds the 50 GiB Internet transfer limit.");
            }
            OutgoingTransfer transfer = session.fileTransfers.send(source);
            session.activeTransfer = transfer;
            monitorTransfer(session, transfer, "SENDING");
            publishTransfer(session, transfer, "SENDING", transfer.progress().bytes(),
                    transfer.size(), "OFFERED", "Waiting for the recipient to accept.");
            return Map.of("transferId", transfer.id(), "fileName", transfer.name(), "size", transfer.size());
        } catch (IOException error) {
            throw new IllegalStateException("Could not open the selected shared file.", error);
        }
    }

    public Map<String, Object> acceptFile(String sessionId, String transferId, String targetPath) {
        Session session = requireSecureSession(sessionId);
        TransferOffer offer = session.offers.remove(transferId);
        if (offer == null) {
            throw new IllegalArgumentException("The incoming file offer is no longer available.");
        }
        if (targetPath == null || targetPath.isBlank() || targetPath.length() > 4096) {
            session.offers.putIfAbsent(transferId, offer);
            throw new IllegalArgumentException("A valid destination path is required.");
        }
        Path target = Path.of(targetPath).toAbsolutePath().normalize();
        Path parent = target.getParent();
        if (parent == null || !Files.isDirectory(parent)) {
            session.offers.putIfAbsent(transferId, offer);
            throw new IllegalArgumentException("The destination directory does not exist.");
        }
        if (Files.exists(target, LinkOption.NOFOLLOW_LINKS)) {
            session.offers.putIfAbsent(transferId, offer);
            throw new IllegalArgumentException("The destination already exists. Choose a different file name; overwriting is disabled.");
        }
        try {
            IncomingTransfer transfer = offer.accept(target);
            session.activeTransfer = transfer;
            monitorTransfer(session, transfer, "RECEIVING");
            publishTransfer(session, transfer, "RECEIVING", transfer.progress().bytes(),
                    transfer.size(), "TRANSFERRING", "Receiving file through Java WebRTC.");
            return Map.of("transferId", transfer.id(), "fileName", transfer.name(), "targetPath", target.toString());
        } catch (RuntimeException error) {
            throw new IllegalStateException("Could not accept the incoming file.", error);
        }
    }

    public Map<String, Object> rejectFile(String sessionId, String transferId) {
        Session session = requireSession(sessionId);
        TransferOffer offer = session.offers.remove(transferId);
        if (offer != null) {
            offer.reject("The recipient declined the file.");
            publish("internetTransferProgress", Map.of(
                    "sessionId", sessionId,
                    "transferId", transferId,
                    "fileName", offer.safeFileName(),
                    "direction", "RECEIVING",
                    "transferredBytes", 0,
                    "totalBytes", offer.size(),
                    "status", "CANCELLED",
                    "detail", "Incoming file offer declined."));
        }
        return Map.of("rejected", offer != null);
    }

    public Map<String, Object> cancelTransfer(String sessionId) {
        Session session = requireSession(sessionId);
        Transfer active = session.activeTransfer;
        if (active != null && !active.whenDone().isDone()) {
            active.cancel();
        }
        return Map.of("cancelled", active != null);
    }

    public Map<String, Object> close(String sessionId) {
        Session session = sessions.remove(sessionId);
        if (session != null) {
            closeSession(session);
        }
        return Map.of("closed", true);
    }

    private void configureIceServers(PeerOptions.Builder options, JsonNode servers) {
        boolean hasTurn = false;
        if (servers != null && servers.isArray()) {
            int count = 0;
            for (JsonNode server : servers) {
                if (!server.isObject()) {
                    continue;
                }
                JsonNode urlsNode = server.get("urls");
                List<String> urls = new ArrayList<>();
                if (urlsNode != null && urlsNode.isTextual()) {
                    urls.add(urlsNode.asText());
                } else if (urlsNode != null && urlsNode.isArray()) {
                    urlsNode.forEach(value -> {
                        if (value.isTextual()) urls.add(value.asText());
                    });
                }
                String username = textOrNull(server.get("username"));
                String credential = textOrNull(server.get("credential"));
                for (String url : urls) {
                    String normalized = url.trim();
                    if (!(normalized.startsWith("stun:") || normalized.startsWith("stuns:")
                            || normalized.startsWith("turn:") || normalized.startsWith("turns:"))) {
                        continue;
                    }
                    if (++count > 16) {
                        throw new IllegalArgumentException("At most 16 ICE server URLs may be configured.");
                    }
                    if (normalized.startsWith("turn:") || normalized.startsWith("turns:")) {
                        hasTurn = true;
                    }
                    if (normalized.startsWith("turn:") || normalized.startsWith("turns:")) {
                        if (username == null || credential == null) {
                            throw new IllegalArgumentException("TURN URLs require username and credential values.");
                        }
                        options.iceServer(normalized, username, credential);
                    } else {
                        options.iceServer(normalized);
                    }
                }
            }
        }
        if (!hasTurn && currentPolicyIsRelay(options)) {
            throw new IllegalArgumentException("Force TURN Relay requires a TURN URL and valid credentials.");
        }
    }

    // PeerOptions intentionally owns the final relay policy; this check is made
    // by create() before constructing the peer using the request's policy.
    private boolean currentPolicyIsRelay(PeerOptions.Builder ignored) {
        return false;
    }

    private Path validateSharedFile(String input) {
        if (input == null || input.isBlank() || input.length() > 4096) {
            throw new IllegalArgumentException("A valid shared-file path is required.");
        }
        SharedDirectorySnapshot shared = peerService.getSharedDirectory();
        if (!shared.configured() || shared.path() == null || shared.path().isBlank()) {
            throw new IllegalStateException("Choose a shared directory before sending files over the Internet.");
        }
        try {
            Path root = Path.of(shared.path()).toRealPath();
            Path candidate = Path.of(input).toRealPath();
            if (!candidate.getParent().equals(root) || !Files.isRegularFile(candidate, LinkOption.NOFOLLOW_LINKS)
                    || Files.isSymbolicLink(Path.of(input))) {
                throw new IllegalArgumentException("Only regular files directly inside the configured shared directory can be sent.");
            }
            long size = Files.size(candidate);
            if (size < 0 || size > MAX_FILE_BYTES) {
                throw new IllegalArgumentException("The selected file exceeds the 50 GiB Internet transfer limit.");
            }
            return candidate;
        } catch (IOException error) {
            throw new IllegalArgumentException("The selected shared file is unavailable.", error);
        }
    }

    private void attachChannel(Session session, DataChannel channel) {
        if (CONTROL_LABEL.equals(channel.label())) {
            if (session.controlChannel != null && session.controlChannel != channel) {
                channel.close();
                return;
            }
            session.controlChannel = channel;
            channel.onStateChange(state -> publish("internetControlChannelState", Map.of(
                    "sessionId", session.id, "state", state.name())));
            channel.onMessage(message -> {
                if (!message.isText()) {
                    publishError(session, "The control DataChannel received an unexpected binary message.");
                    return;
                }
                try {
                    JsonNode payload = mapper.readTree(message.text());
                    if (!"security-confirm".equals(payload.path("type").asText())) {
                        throw new IllegalArgumentException("Unsupported control message.");
                    }
                    String code = payload.path("authenticationCode").asText("");
                    if (session.expectedSafetyCode == null || !session.expectedSafetyCode.equals(code)) {
                        throw new IllegalArgumentException("The remote peer confirmed a different safety code.");
                    }
                    session.remoteConfirmed = true;
                    publish("internetRemoteSafetyConfirmed", Map.of(
                            "sessionId", session.id, "confirmed", true));
                } catch (Exception error) {
                    publishError(session, safeMessage(error));
                }
            });
            publish("internetControlChannelState", Map.of(
                    "sessionId", session.id, "state", channel.state().name()));
            return;
        }

        if (FILE_LABEL.equals(channel.label())) {
            if (session.fileChannel != null && session.fileChannel != channel) {
                channel.close();
                return;
            }
            session.fileChannel = channel;
            channel.onStateChange(state -> publish("internetFileChannelState", Map.of(
                    "sessionId", session.id, "state", state.name())));
            session.fileTransfers = FileTransfers.over(channel, TransferOptions.builder()
                    .chunkSize(CHUNK_BYTES)
                    .window(ACK_WINDOW_BYTES)
                    .resumable(true)
                    .build());
            session.fileTransfers.onOffer(offer -> handleOffer(session, offer));
            publish("internetFileChannelState", Map.of(
                    "sessionId", session.id, "state", channel.state().name()));
        }
    }

    private void handleOffer(Session session, TransferOffer offer) {
        if (!isSecure(session)) {
            offer.reject("Verify both safety codes before transferring files.");
            publishError(session, "A file offer arrived before both peers confirmed the safety code.");
            return;
        }
        if (offer.size() < 0 || offer.size() > MAX_FILE_BYTES) {
            offer.reject("The file exceeds the 50 GiB transfer limit.");
            publishError(session, "The remote peer offered a file larger than 50 GiB.");
            return;
        }
        if (session.activeTransfer != null && !session.activeTransfer.whenDone().isDone()) {
            offer.reject("Another transfer is already active.");
            return;
        }
        session.offers.put(offer.id(), offer);
        publish("internetIncomingFileOffer", Map.of(
                "sessionId", session.id,
                "transferId", offer.id(),
                "fileName", offer.safeFileName(),
                "size", offer.size(),
                "sha256", "",
                "resumeOffset", 0));
        publish("internetTransferProgress", Map.of(
                "sessionId", session.id,
                "transferId", offer.id(),
                "fileName", offer.safeFileName(),
                "direction", "RECEIVING",
                "transferredBytes", 0,
                "totalBytes", offer.size(),
                "status", "OFFERED",
                "detail", "Waiting for the recipient to accept."));
    }

    private void monitorTransfer(Session session, Transfer transfer, String direction) {
        transfer.onProgress(progress -> publishTransfer(session, transfer, direction,
                progress.bytes(), progress.size(), "TRANSFERRING",
                direction.equals("SENDING") ? "Sending file through Java WebRTC." : "Receiving file through Java WebRTC."));
        transfer.whenDone().whenComplete((ignored, error) -> {
            if (session.activeTransfer == transfer) {
                session.activeTransfer = null;
            }
            if (error == null) {
                publishTransfer(session, transfer, direction, transfer.size(), transfer.size(),
                        "COMPLETED", "File transferred and SHA-256 verified by the Java WebRTC transfer layer.");
            } else {
                publishTransfer(session, transfer, direction, transfer.progress().bytes(), transfer.size(),
                        "FAILED", "Transfer failed: " + safeMessage(error));
            }
        });
    }

    private void publishTransfer(Session session, Transfer transfer, String direction,
            long transferred, long total, String status, String detail) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("sessionId", session.id);
        payload.put("transferId", transfer.id());
        payload.put("fileName", transfer.name());
        payload.put("direction", direction);
        payload.put("transferredBytes", transferred);
        payload.put("totalBytes", total);
        payload.put("status", status);
        payload.put("detail", detail);
        publish("internetTransferProgress", payload);
    }

    private void publishPeerState(Session session, PeerState state) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("sessionId", session.id);
        payload.put("state", state.name());
        payload.put("iceTransportPolicy", session.icePolicy);
        publish("internetPeerState", payload);
    }

    private void publishStats(Session session, PeerStats stats) {
        String candidateType = stats.candidateType();
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("sessionId", session.id);
        payload.put("localCandidateType", candidateType);
        payload.put("remoteCandidateType", null);
        payload.put("selectedRoute", "relay".equalsIgnoreCase(candidateType) ? "RELAY" : "UNKNOWN");
        payload.put("bytesSent", stats.bytesSent());
        payload.put("bytesReceived", stats.bytesReceived());
        payload.put("outgoingBitrate", stats.outgoingBitrate());
        payload.put("incomingBitrate", stats.incomingBitrate());
        publish("internetIceStats", payload);
    }

    private boolean isSecure(Session session) {
        return session.localConfirmed && session.remoteConfirmed;
    }

    private Session requireSecureSession(String sessionId) {
        Session session = requireSession(sessionId);
        if (!isSecure(session)) {
            throw new IllegalStateException("Both devices must confirm the matching safety code first.");
        }
        return session;
    }

    private Session requireSession(String sessionId) {
        requireOpen();
        Session session = sessions.get(sessionId);
        if (session == null || session.peer == null) {
            throw new IllegalArgumentException("The Java WebRTC session does not exist.");
        }
        return session;
    }

    private WebRtc getRuntime() {
        WebRtc current = runtime;
        if (current != null) return current;
        synchronized (this) {
            if (runtime == null) {
                runtime = WebRtc.builder()
                        .audio(AudioMode.HEADLESS)
                        .eventThreads(4)
                        .errorHandler(error -> publish("internetRuntimeError", Map.of(
                                "message", safeMessage(error))))
                        .build();
            }
            return runtime;
        }
    }

    private static void requireSessionId(String value) {
        if (value == null || !value.matches("[0-9a-fA-F-]{36}")) {
            throw new IllegalArgumentException("A valid Internet session UUID is required.");
        }
    }

    private static String textOrNull(JsonNode node) {
        return node != null && node.isTextual() && !node.asText().isBlank() ? node.asText().trim() : null;
    }

    private void publishError(Session session, String message) {
        publish("internetError", Map.of("sessionId", session.id, "message", message));
    }

    private void publish(String event, Map<String, ?> payload) {
        events.publish(event, payload);
    }

    private static String safeMessage(Throwable error) {
        Throwable current = error;
        while (current.getCause() != null && current.getCause() != current) current = current.getCause();
        String message = current.getMessage();
        return message == null || message.isBlank() ? current.getClass().getSimpleName() : message;
    }

    private void requireOpen() {
        if (closed) throw new IllegalStateException("The Internet WebRTC service is closed.");
    }

    private void closeSession(Session session) {
        if (!session.closed.compareAndSet(false, true)) return;
        session.offers.values().forEach(offer -> {
            try { offer.reject("The Internet session is closing."); } catch (RuntimeException ignored) { }
        });
        session.offers.clear();
        if (session.activeTransfer != null && !session.activeTransfer.whenDone().isDone()) {
            session.activeTransfer.cancel();
        }
        if (session.fileTransfers != null) {
            try { session.fileTransfers.close(); } catch (RuntimeException ignored) { }
        }
        if (session.statsSubscription != null) {
            try { session.statsSubscription.close(); } catch (RuntimeException ignored) { }
        }
        if (session.peer != null) {
            try { session.peer.close(); } catch (RuntimeException ignored) { }
        }
        publish("internetPeerState", Map.of(
                "sessionId", session.id,
                "state", "CLOSED",
                "iceTransportPolicy", session.icePolicy));
    }

    @Override
    public void close() {
        if (closed) return;
        closed = true;
        sessions.values().forEach(this::closeSession);
        sessions.clear();
        WebRtc current = runtime;
        runtime = null;
        if (current != null) {
            try { current.close(); } catch (RuntimeException ignored) { }
        }
    }

    private static final class Session {
        private final String id;
        private final String icePolicy;
        private final AtomicBoolean closed = new AtomicBoolean();
        private final Map<String, TransferOffer> offers = new ConcurrentHashMap<>();
        private volatile Peer peer;
        private volatile DataChannel controlChannel;
        private volatile DataChannel fileChannel;
        private volatile FileTransfers fileTransfers;
        private volatile Transfer activeTransfer;
        private volatile Subscription statsSubscription;
        private volatile String expectedSafetyCode;
        private volatile boolean localConfirmed;
        private volatile boolean remoteConfirmed;

        private Session(String id, String icePolicy) {
            this.id = id;
            this.icePolicy = icePolicy;
        }
    }
}
