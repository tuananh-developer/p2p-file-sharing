package com.tanh.file_sharing.internet;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tanh.file_sharing.event.EventPublisher;
import com.tanh.file_sharing.model.SharedDirectorySnapshot;
import com.tanh.file_sharing.peer.PeerService;
import com.tanh.file_sharing.sharing.SharedDirectoryService;
import dev.onvoid.webrtc.client.AudioMode;
import dev.onvoid.webrtc.client.ChannelState;
import dev.onvoid.webrtc.client.DataChannel;
import dev.onvoid.webrtc.client.Message;
import dev.onvoid.webrtc.client.Peer;
import dev.onvoid.webrtc.client.PeerOptions;
import dev.onvoid.webrtc.client.PeerState;
import dev.onvoid.webrtc.client.PeerStats;
import dev.onvoid.webrtc.client.SignalMessage;
import dev.onvoid.webrtc.client.Subscription;
import dev.onvoid.webrtc.client.WebRtc;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Owns Internet PeerConnections, DataChannels and resumable file-byte transfer
 * inside the Java process. HTTPS signaling remains a desktop-shell concern.
 */
public final class InternetWebRtcService implements AutoCloseable {
    public static final long MAX_FILE_BYTES = 50L * 1024 * 1024 * 1024;
    private static final int CHUNK_BYTES = 48 * 1024;
    private static final long ACK_WINDOW_BYTES = CHUNK_BYTES * 4L;
    private static final int FRAME_MAGIC = 0x50324653; // "P2FS"
    private static final byte FRAME_VERSION = 1;
    private static final int FRAME_HEADER_BYTES = Integer.BYTES + 1 + 16 + Long.BYTES + Integer.BYTES;
    private static final String CONTROL_LABEL = "p2p-control";
    private static final String FILE_LABEL = "p2p-file-transfer";

    private final ObjectMapper mapper;
    private final EventPublisher events;
    private final PeerService peerService;
    private final InternetReceiveStore receiveStore;
    private final ExecutorService controlExecutor;
    private final ExecutorService receiveExecutor;
    private final ExecutorService sendExecutor;
    private final Map<String, Session> sessions = new ConcurrentHashMap<>();
    private volatile WebRtc runtime;
    private volatile boolean closed;

    public InternetWebRtcService(ObjectMapper mapper, EventPublisher events, PeerService peerService) {
        this.mapper = mapper;
        this.events = events == null ? EventPublisher.noop() : events;
        this.peerService = peerService;
        Path workingDirectory = Path.of(System.getProperty("user.dir")).toAbsolutePath().normalize();
        this.receiveStore = new InternetReceiveStore(mapper, workingDirectory.resolve("internet-transfer-resume"));
        this.controlExecutor = Executors.newSingleThreadExecutor(runnable -> {
            Thread thread = new Thread(runnable, "p2p-internet-control");
            thread.setDaemon(true);
            return thread;
        });
        this.receiveExecutor = Executors.newSingleThreadExecutor(runnable -> {
            Thread thread = new Thread(runnable, "p2p-internet-receive");
            thread.setDaemon(true);
            return thread;
        });
        this.sendExecutor = Executors.newFixedThreadPool(2, runnable -> {
            Thread thread = new Thread(runnable, "p2p-internet-send");
            thread.setDaemon(true);
            return thread;
        });
    }

    public Map<String, Object> create(String sessionId, boolean polite, String icePolicy, JsonNode iceServers) {
        requireOpen();
        requireSessionId(sessionId);
        if (!"all".equals(icePolicy) && !"relay".equals(icePolicy)) {
            throw new IllegalArgumentException("iceTransportPolicy must be 'all' or 'relay'.");
        }
        Session session = new Session(sessionId, icePolicy);
        if (sessions.putIfAbsent(sessionId, session) != null) {
            throw new IllegalArgumentException("An Internet peer session with this ID already exists.");
        }

        try {
            PeerOptions.Builder options = PeerOptions.builder()
                    .name("p2p-" + sessionId.substring(0, 8))
                    .polite(polite)
                    .relayOnly("relay".equals(icePolicy))
                    .channelSendLimit(16L * 1024 * 1024)
                    .channelReceiveLimit(16L * 1024 * 1024);
            configureIceServers(options, iceServers, "relay".equals(icePolicy));

            Peer peer = getRuntime().createPeer(options
                    .signaling(message -> publish("internetSignal", Map.of(
                            "sessionId", sessionId,
                            "message", message.toJson())))
                    .build());
            session.peer = peer;
            peer.onStateChange(state -> publishPeerState(session, state));
            peer.onError(error -> publishError(session, safeMessage(error)));
            peer.onChannel(channel -> attachChannel(session, channel));
            session.statsSubscription = peer.onStats(Duration.ofSeconds(2), stats -> publishStats(session, stats));

            if (!polite) {
                attachChannel(session, peer.createChannel(CONTROL_LABEL));
                attachChannel(session, peer.createChannel(FILE_LABEL));
            }
            publishPeerState(session, peer.state());
            return Map.of("sessionId", sessionId, "state", peer.state().name(),
                    "iceTransportPolicy", icePolicy);
        } catch (RuntimeException error) {
            sessions.remove(sessionId, session);
            closeSession(session, false);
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
        String pending = session.pendingRemoteSafetyCode;
        if (pending != null) {
            if (pending.equals(code)) {
                session.remoteConfirmed = true;
                publish("internetRemoteSafetyConfirmed", Map.of("sessionId", session.id, "confirmed", true));
            } else {
                publishError(session, "The remote peer confirmed a different safety code.");
            }
            session.pendingRemoteSafetyCode = null;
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
            sendControl(session, Map.of("type", "security-confirm", "authenticationCode", code));
            session.localConfirmed = true;
        }
        publish("internetLocalSafetyConfirmed", Map.of("sessionId", session.id, "confirmed", true));
        return Map.of("confirmed", true);
    }

    public Map<String, Object> sendFile(String sessionId, String filePath) {
        Session session = requireSecureSession(sessionId);
        synchronized (session) {
            if (session.activeOutgoing != null || session.activeReceive != null || session.incomingOffer != null) {
                throw new IllegalStateException("Finish or cancel the current Internet transfer first.");
            }
        }

        Path sourcePath = validateSharedFile(filePath);
        Outgoing outgoing;
        try {
            BasicFileAttributes before = Files.readAttributes(sourcePath, BasicFileAttributes.class,
                    LinkOption.NOFOLLOW_LINKS);
            FileChannel source = FileChannel.open(sourcePath,
                    java.util.Set.<java.nio.file.OpenOption>of(StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS));
            boolean handedOff = false;
            try {
                long size = source.size();
                if (size < 0 || size > MAX_FILE_BYTES) {
                    throw new IllegalArgumentException("The selected file exceeds the 50 GiB Internet transfer limit.");
                }
                String sha256 = hashFile(source, size);
                BasicFileAttributes after = Files.readAttributes(sourcePath, BasicFileAttributes.class,
                        LinkOption.NOFOLLOW_LINKS);
                if (source.size() != size || before.size() != after.size()
                        || !before.lastModifiedTime().equals(after.lastModifiedTime())
                        || (before.fileKey() != null && !before.fileKey().equals(after.fileKey()))) {
                    throw new IOException("The shared file changed while it was being prepared for transfer.");
                }
                String transferId = StableInternetTransferId.create(sourcePath.getFileName().toString(), size, sha256);
                outgoing = new Outgoing(transferId, sourcePath.getFileName().toString(), size, sha256, source);
                handedOff = true;
            } finally {
                if (!handedOff) source.close();
            }
        } catch (IOException error) {
            throw new IllegalStateException("Could not prepare the selected shared file.", error);
        }

        synchronized (session) {
            if (session.activeOutgoing != null || session.activeReceive != null || session.incomingOffer != null) {
                outgoing.close();
                throw new IllegalStateException("Another Internet transfer became active.");
            }
            session.activeOutgoing = outgoing;
        }
        publishTransfer(session, outgoing.transferId, outgoing.fileName, "SENDING", 0, outgoing.size,
                "OFFERED", "Waiting for the recipient to accept the file.");
        sendControl(session, Map.of(
                "type", "file-offer",
                "transferId", outgoing.transferId,
                "fileName", outgoing.fileName,
                "size", outgoing.size,
                "sha256", outgoing.sha256));
        return Map.of("transferId", outgoing.transferId, "fileName", outgoing.fileName,
                "size", outgoing.size, "sha256", outgoing.sha256);
    }

    public Map<String, Object> acceptFile(String sessionId, String transferId, String targetPath) {
        Session session = requireSecureSession(sessionId);
        PendingOffer offer;
        synchronized (session) {
            offer = session.incomingOffer;
            if (offer == null || !offer.identity.transferId().equals(transferId)) {
                throw new IllegalArgumentException("The incoming file offer is no longer available.");
            }
            if (session.activeReceive != null || session.activeOutgoing != null) {
                throw new IllegalStateException("Another Internet transfer is already active.");
            }
        }

        Path target = Path.of(targetPath).toAbsolutePath().normalize();
        try {
            InternetReceiveStore.Receive receive = receiveStore.begin(offer.identity, target);
            synchronized (session) {
                if (session.incomingOffer != offer || session.activeReceive != null) {
                    receiveStore.suspend(receive);
                    throw new IllegalStateException("The incoming file offer changed before it could be accepted.");
                }
                session.activeReceive = receive;
                session.incomingOffer = null;
                session.lastReceiveAck = receive.persistedOffset();
            }
            publishTransfer(session, offer.identity.transferId(), offer.identity.fileName(), "RECEIVING",
                    receive.nextOffset(), offer.identity.size(), "TRANSFERRING",
                    receive.nextOffset() > 0 ? "Resuming from a verified durable checkpoint." : "Receiving file through Java WebRTC.");
            sendControl(session, Map.of(
                    "type", "file-accept",
                    "transferId", offer.identity.transferId(),
                    "nextOffset", receive.nextOffset()));
            return Map.of("transferId", offer.identity.transferId(),
                    "fileName", offer.identity.fileName(), "offset", receive.nextOffset());
        } catch (IOException error) {
            throw new IllegalStateException("Could not prepare the destination for the incoming file: "
                    + safeMessage(error), error);
        }
    }

    public Map<String, Object> rejectFile(String sessionId, String transferId) {
        Session session = requireSession(sessionId);
        PendingOffer offer = session.incomingOffer;
        if (offer != null && offer.identity.transferId().equals(transferId)) {
            session.incomingOffer = null;
            sendControl(session, Map.of("type", "file-reject", "transferId", transferId));
            publishTransfer(session, transferId, offer.identity.fileName(), "RECEIVING",
                    offer.resumeOffset, offer.identity.size(), "CANCELLED", "Incoming file offer declined.");
        }
        return Map.of("rejected", offer != null);
    }

    public Map<String, Object> cancelTransfer(String sessionId) {
        Session session = requireSession(sessionId);
        Outgoing outgoing;
        InternetReceiveStore.Receive receive;
        PendingOffer offer;
        synchronized (session) {
            outgoing = session.activeOutgoing;
            receive = session.activeReceive;
            offer = session.incomingOffer;
            session.activeOutgoing = null;
            session.activeReceive = null;
            session.incomingOffer = null;
            session.lastReceiveAck = 0;
        }

        if (outgoing != null) {
            try { sendControl(session, Map.of("type", "file-cancel", "transferId", outgoing.transferId)); }
            catch (RuntimeException ignored) { }
            outgoing.close();
            publishTransfer(session, outgoing.transferId, outgoing.fileName, "SENDING",
                    outgoing.acked, outgoing.size, "CANCELLED", "Internet transfer cancelled.");
        }
        if (receive != null) {
            try { sendControl(session, Map.of("type", "file-cancel", "transferId", receive.identity().transferId())); }
            catch (RuntimeException ignored) { }
            try {
                receiveStore.abort(receive);
            } catch (IOException error) {
                publishError(session, "Could not remove the cancelled partial file: " + safeMessage(error));
            }
            publishTransfer(session, receive.identity().transferId(), receive.identity().fileName(),
                    "RECEIVING", receive.nextOffset(), receive.identity().size(), "CANCELLED",
                    "Internet transfer cancelled and its partial data removed.");
        }
        if (offer != null) {
            try { sendControl(session, Map.of("type", "file-reject", "transferId", offer.identity.transferId())); }
            catch (RuntimeException ignored) { }
            publishTransfer(session, offer.identity.transferId(), offer.identity.fileName(), "RECEIVING",
                    offer.resumeOffset, offer.identity.size(), "CANCELLED", "Incoming file offer declined.");
        }
        return Map.of("cancelled", outgoing != null || receive != null || offer != null);
    }

    public Map<String, Object> close(String sessionId) {
        Session session = sessions.remove(sessionId);
        if (session != null) closeSession(session, true);
        return Map.of("closed", true);
    }

    private void configureIceServers(PeerOptions.Builder options, JsonNode servers, boolean relayOnly) {
        boolean hasTurn = false;
        if (servers != null && servers.isArray()) {
            int count = 0;
            for (JsonNode server : servers) {
                if (!server.isObject()) continue;
                JsonNode urlsNode = server.get("urls");
                java.util.List<String> urls = new java.util.ArrayList<>();
                if (urlsNode != null && urlsNode.isTextual()) urls.add(urlsNode.asText());
                else if (urlsNode != null && urlsNode.isArray()) {
                    urlsNode.forEach(value -> {
                        if (value.isTextual()) urls.add(value.asText());
                    });
                }
                String username = textOrNull(server.get("username"));
                String credential = textOrNull(server.get("credential"));
                for (String url : urls) {
                    String normalized = url.trim();
                    if (!(normalized.startsWith("stun:") || normalized.startsWith("stuns:")
                            || normalized.startsWith("turn:") || normalized.startsWith("turns:"))) continue;
                    if (++count > 16) throw new IllegalArgumentException("At most 16 ICE server URLs may be configured.");
                    boolean turn = normalized.startsWith("turn:") || normalized.startsWith("turns:");
                    if (turn) {
                        hasTurn = true;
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
        if (relayOnly && !hasTurn) {
            throw new IllegalArgumentException("Force TURN Relay requires a TURN URL and valid credentials.");
        }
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
            Path original = Path.of(input);
            if (Files.isSymbolicLink(original)) {
                throw new IllegalArgumentException("Symbolic links cannot be sent.");
            }
            Path candidate = original.toRealPath();
            if (!candidate.getParent().equals(root)
                    || !Files.isRegularFile(candidate, LinkOption.NOFOLLOW_LINKS)) {
                throw new IllegalArgumentException("Only regular files directly inside the configured shared directory can be sent.");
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
            channel.onStateChange(state -> {
                publish("internetControlChannelState", Map.of("sessionId", session.id, "state", state.name()));
                if (state == ChannelState.CLOSED) pauseActiveTransfer(session, "The Internet control channel closed.");
            });
            channel.onMessage(message -> handleControlMessage(session, message));
            publish("internetControlChannelState", Map.of("sessionId", session.id, "state", channel.state().name()));
            return;
        }

        if (FILE_LABEL.equals(channel.label())) {
            if (session.fileChannel != null && session.fileChannel != channel) {
                channel.close();
                return;
            }
            session.fileChannel = channel;
            channel.onStateChange(state -> {
                publish("internetFileChannelState", Map.of("sessionId", session.id, "state", state.name()));
                if (state == ChannelState.CLOSED) pauseActiveTransfer(session, "The Internet file channel closed.");
            });
            channel.onMessage(message -> handleFileMessage(session, message));
            publish("internetFileChannelState", Map.of("sessionId", session.id, "state", channel.state().name()));
        }
    }

    private void handleControlMessage(Session session, Message message) {
        if (!message.isText()) {
            publishError(session, "The control DataChannel received an unexpected binary message.");
            return;
        }
        final JsonNode payload;
        try {
            payload = mapper.readTree(message.text());
        } catch (IOException error) {
            publishError(session, "The remote peer sent invalid control JSON.");
            return;
        }
        if (payload == null || !payload.isObject()) {
            publishError(session, "The remote peer sent an invalid control message.");
            return;
        }
        try {
            controlExecutor.execute(() -> processControl(session, payload));
        } catch (RuntimeException error) {
            publishError(session, "Could not queue an Internet control message: " + safeMessage(error));
        }
    }

    private void processControl(Session session, JsonNode message) {
        if (session.closed.get()) return;
        String type = message.path("type").asText("");
        try {
            if ("security-confirm".equals(type)) {
                String code = message.path("authenticationCode").asText("");
                if (session.expectedSafetyCode == null) {
                    session.pendingRemoteSafetyCode = code;
                    return;
                }
                if (!session.expectedSafetyCode.equals(code)) {
                    throw new IllegalArgumentException("The remote peer confirmed a different safety code.");
                }
                session.remoteConfirmed = true;
                publish("internetRemoteSafetyConfirmed", Map.of("sessionId", session.id, "confirmed", true));
                return;
            }
            if (!isSecure(session)) {
                throw new IllegalStateException("The remote peer attempted file transfer before safety-code verification.");
            }

            switch (type) {
                case "file-offer" -> receiveOffer(session, message);
                case "file-accept" -> acceptedOffer(session, message);
                case "file-reject" -> rejectedOffer(session, message);
                case "file-ack" -> acknowledged(session, message);
                case "file-end" -> finishIncoming(session, message);
                case "file-complete" -> finishOutgoing(session, message);
                case "file-cancel" -> remoteCancel(session, message);
                default -> throw new IllegalArgumentException("Unsupported Internet file-transfer control message.");
            }
        } catch (Exception error) {
            String transferId = message.path("transferId").asText("");
            if ("file-offer".equals(type) && isUuid(transferId)) {
                sendControl(session, Map.of("type", "file-reject", "transferId", transferId));
            }
            publishError(session, safeMessage(error));
        }
    }

    private void receiveOffer(Session session, JsonNode message) throws IOException {
        String transferId = message.path("transferId").asText("");
        String fileName = message.path("fileName").asText("");
        long size = message.path("size").asLong(-1);
        String sha256 = message.path("sha256").asText("").toLowerCase();
        if (!isUuid(transferId) || !SharedDirectoryService.isSafeFileName(fileName)
                || fileName.length() > 255 || size < 0 || size > MAX_FILE_BYTES
                || !sha256.matches("(?i)^[0-9a-f]{64}$")) {
            sendControl(session, Map.of("type", "file-reject", "transferId", transferId));
            return;
        }
        synchronized (session) {
            if (session.activeReceive != null || session.activeOutgoing != null || session.incomingOffer != null) {
                sendControl(session, Map.of("type", "file-reject", "transferId", transferId));
                return;
            }
        }
        InternetReceiveStore.Identity identity =
                new InternetReceiveStore.Identity(transferId, fileName, size, sha256);
        long resumeOffset = receiveStore.inspect(identity);
        if (resumeOffset < 0 || resumeOffset > size
                || (resumeOffset != size && resumeOffset % CHUNK_BYTES != 0)) {
            sendControl(session, Map.of("type", "file-reject", "transferId", transferId));
            throw new IOException("The saved partial transfer has an invalid checkpoint.");
        }
        PendingOffer offer = new PendingOffer(identity, resumeOffset);
        synchronized (session) {
            if (session.activeReceive != null || session.activeOutgoing != null || session.incomingOffer != null) {
                sendControl(session, Map.of("type", "file-reject", "transferId", transferId));
                return;
            }
            session.incomingOffer = offer;
        }
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("sessionId", session.id);
        data.put("transferId", transferId);
        data.put("fileName", fileName);
        data.put("size", size);
        data.put("sha256", sha256);
        data.put("resumeOffset", resumeOffset);
        publish("internetIncomingFileOffer", data);
        publishTransfer(session, transferId, fileName, "RECEIVING", resumeOffset, size,
                "OFFERED", resumeOffset > 0
                        ? "A saved partial transfer is available to resume."
                        : "Waiting for you to accept the incoming file.");
    }

    private void acceptedOffer(Session session, JsonNode message) {
        String transferId = message.path("transferId").asText("");
        long nextOffset = message.path("nextOffset").asLong(-1);
        Outgoing outgoing = session.activeOutgoing;
        if (outgoing == null || !outgoing.transferId.equals(transferId)) return;
        synchronized (outgoing) {
            if (nextOffset < outgoing.acked || nextOffset > outgoing.size
                    || (nextOffset != outgoing.size && nextOffset % CHUNK_BYTES != 0)
                    || (outgoing.nextOffset > 0 && nextOffset > outgoing.nextOffset)) {
                failOutgoing(session, outgoing, "The recipient requested an invalid resume offset.");
                return;
            }
            outgoing.nextOffset = Math.max(outgoing.nextOffset, nextOffset);
            outgoing.acked = Math.max(outgoing.acked, nextOffset);
        }
        pumpOutgoing(session, outgoing);
    }

    private void rejectedOffer(Session session, JsonNode message) {
        String transferId = message.path("transferId").asText("");
        Outgoing outgoing = session.activeOutgoing;
        if (outgoing == null || !outgoing.transferId.equals(transferId)) return;
        synchronized (session) {
            if (session.activeOutgoing == outgoing) session.activeOutgoing = null;
        }
        outgoing.close();
        publishTransfer(session, outgoing.transferId, outgoing.fileName, "SENDING", outgoing.acked,
                outgoing.size, "FAILED", "The recipient declined the file.");
    }

    private void acknowledged(Session session, JsonNode message) {
        String transferId = message.path("transferId").asText("");
        long nextOffset = message.path("nextOffset").asLong(-1);
        Outgoing outgoing = session.activeOutgoing;
        if (outgoing == null || !outgoing.transferId.equals(transferId)) return;
        synchronized (outgoing) {
            if (nextOffset < outgoing.acked || nextOffset > outgoing.nextOffset
                    || (nextOffset != outgoing.size && nextOffset % CHUNK_BYTES != 0)) {
                failOutgoing(session, outgoing, "The recipient sent an invalid file acknowledgement.");
                return;
            }
            outgoing.acked = nextOffset;
        }
        publishTransfer(session, transferId, outgoing.fileName, "SENDING",
                nextOffset, outgoing.size, "TRANSFERRING", "Sending file to the remote peer.");
        pumpOutgoing(session, outgoing);
    }

    private void finishIncoming(Session session, JsonNode message) {
        String transferId = message.path("transferId").asText("");
        InternetReceiveStore.Receive receive = session.activeReceive;
        if (receive == null || !receive.identity().transferId().equals(transferId)) return;
        try {
            InternetReceiveStore.Completed completed = receiveStore.complete(receive);
            synchronized (session) {
                if (session.activeReceive == receive) session.activeReceive = null;
                session.lastReceiveAck = 0;
            }
            sendControl(session, Map.of("type", "file-complete", "transferId", transferId));
            publishTransfer(session, transferId, completed.fileName(), "RECEIVING",
                    completed.size(), completed.size(), "COMPLETED", "File received and SHA-256 verified.");
        } catch (IOException error) {
            synchronized (session) {
                if (session.activeReceive == receive) session.activeReceive = null;
                session.lastReceiveAck = 0;
            }
            try { receiveStore.suspend(receive); } catch (IOException ignored) { }
            sendControl(session, Map.of("type", "file-cancel", "transferId", transferId));
            publishTransfer(session, transferId, receive.identity().fileName(), "RECEIVING",
                    receive.persistedOffset(), receive.identity().size(), "FAILED",
                    "Could not finalize the received file: " + safeMessage(error)
                            + ". Send the same file again to retry; any valid durable checkpoint is reused.");
        }
    }

    private void finishOutgoing(Session session, JsonNode message) {
        String transferId = message.path("transferId").asText("");
        Outgoing outgoing = session.activeOutgoing;
        if (outgoing == null || !outgoing.transferId.equals(transferId)) return;
        synchronized (outgoing) {
            if (!outgoing.endSent || outgoing.acked != outgoing.size) {
                throw new IllegalArgumentException("The recipient reported completion before all file bytes were acknowledged.");
            }
        }
        synchronized (session) {
            if (session.activeOutgoing == outgoing) session.activeOutgoing = null;
        }
        outgoing.close();
        publishTransfer(session, transferId, outgoing.fileName, "SENDING", outgoing.size,
                outgoing.size, "COMPLETED", "Recipient verified the file SHA-256.");
    }

    private void remoteCancel(Session session, JsonNode message) throws IOException {
        String transferId = message.path("transferId").asText("");
        Outgoing outgoing = session.activeOutgoing;
        if (outgoing != null && outgoing.transferId.equals(transferId)) {
            synchronized (session) {
                if (session.activeOutgoing == outgoing) session.activeOutgoing = null;
            }
            outgoing.close();
            publishTransfer(session, transferId, outgoing.fileName, "SENDING", outgoing.acked,
                    outgoing.size, "CANCELLED", "The remote peer cancelled the transfer.");
        }
        InternetReceiveStore.Receive receive = session.activeReceive;
        if (receive != null && receive.identity().transferId().equals(transferId)) {
            synchronized (session) {
                if (session.activeReceive == receive) session.activeReceive = null;
                session.lastReceiveAck = 0;
            }
            receiveStore.abort(receive);
            publishTransfer(session, transferId, receive.identity().fileName(), "RECEIVING",
                    receive.nextOffset(), receive.identity().size(), "CANCELLED",
                    "The remote peer cancelled the transfer.");
        }
        PendingOffer offer = session.incomingOffer;
        if (offer != null && offer.identity.transferId().equals(transferId)) {
            session.incomingOffer = null;
            publishTransfer(session, transferId, offer.identity.fileName(), "RECEIVING",
                    offer.resumeOffset, offer.identity.size(), "CANCELLED", "The remote peer cancelled the offer.");
        }
    }

    private void handleFileMessage(Session session, Message message) {
        if (message.isText()) {
            publishError(session, "The file DataChannel received an unexpected text message.");
            return;
        }
        byte[] frame = message.bytes();
        try {
            receiveExecutor.execute(() -> processFileFrame(session, frame));
        } catch (RuntimeException error) {
            publishError(session, "Could not queue an incoming file chunk: " + safeMessage(error));
        }
    }

    private void processFileFrame(Session session, byte[] frame) {
        if (session.closed.get()) return;
        InternetReceiveStore.Receive currentReceive = null;
        try {
            if (frame.length <= FRAME_HEADER_BYTES || frame.length > FRAME_HEADER_BYTES + CHUNK_BYTES) {
                throw new IOException("The remote peer sent an invalid binary file frame length.");
            }
            ByteBuffer buffer = ByteBuffer.wrap(frame).order(ByteOrder.BIG_ENDIAN);
            if (buffer.getInt() != FRAME_MAGIC || buffer.get() != FRAME_VERSION) {
                throw new IOException("The remote peer sent an unsupported binary file frame.");
            }
            UUID transferUuid = new UUID(buffer.getLong(), buffer.getLong());
            String transferId = transferUuid.toString();
            long offset = buffer.getLong();
            int length = buffer.getInt();
            if (length < 1 || length > CHUNK_BYTES || buffer.remaining() != length) {
                throw new IOException("The remote peer sent an invalid file chunk length.");
            }
            byte[] chunk = new byte[length];
            buffer.get(chunk);
            InternetReceiveStore.Receive receive;
            InternetReceiveStore.WriteResult result;
            synchronized (session) {
                if (session.closed.get()) return;
                receive = session.activeReceive;
                // Data already in flight when a user cancels can arrive after
                // the control message. Ignore frames for a transfer no longer active.
                if (receive == null || !receive.identity().transferId().equalsIgnoreCase(transferId)) return;
                if (offset != receive.nextOffset() || offset + length > receive.identity().size()) {
                    throw new IOException("The remote peer sent a file chunk out of order.");
                }
                result = receiveStore.write(receive, offset, chunk);
                if (result.committedOffset() > session.lastReceiveAck) {
                    session.lastReceiveAck = result.committedOffset();
                    sendControl(session, Map.of("type", "file-ack", "transferId", transferId,
                            "nextOffset", result.committedOffset()));
                }
            }
            currentReceive = receive;
            publishTransfer(session, transferId, receive.identity().fileName(), "RECEIVING",
                    result.nextOffset(), receive.identity().size(), "TRANSFERRING",
                    "Receiving file through Java WebRTC.");
        } catch (Exception error) {
            currentReceive = session.activeReceive;
            if (currentReceive != null && !session.closed.get()) {
                if (isDataChannelUnavailable(session)) {
                    pauseActiveTransfer(session, "The data channel closed while a chunk was being written.");
                } else {
                    failIncoming(session, currentReceive, safeMessage(error));
                }
            } else if (!session.closed.get()) {
                publishError(session, safeMessage(error));
            }
        }
    }

    private boolean isDataChannelUnavailable(Session session) {
        return session.controlChannel == null || session.controlChannel.state() != ChannelState.OPEN
                || session.fileChannel == null || session.fileChannel.state() != ChannelState.OPEN;
    }

    private void failIncoming(Session session, InternetReceiveStore.Receive receive, String detail) {
        synchronized (session) {
            if (session.closed.get() || session.activeReceive != receive) return;
            session.activeReceive = null;
            session.lastReceiveAck = 0;
        }
        try { receiveStore.abort(receive); } catch (IOException error) {
            detail += " Partial-file cleanup failed: " + safeMessage(error);
        }
        sendControl(session, Map.of("type", "file-cancel", "transferId", receive.identity().transferId()));
        publishTransfer(session, receive.identity().transferId(), receive.identity().fileName(), "RECEIVING",
                receive.nextOffset(), receive.identity().size(), "FAILED", detail);
    }

    private void failOutgoing(Session session, Outgoing outgoing, String detail) {
        synchronized (session) {
            if (session.activeOutgoing != outgoing) return;
            session.activeOutgoing = null;
        }
        sendControl(session, Map.of("type", "file-cancel", "transferId", outgoing.transferId));
        outgoing.close();
        publishTransfer(session, outgoing.transferId, outgoing.fileName, "SENDING",
                outgoing.acked, outgoing.size, "FAILED", detail);
    }

    private void pumpOutgoing(Session session, Outgoing outgoing) {
        if (!outgoing.pumping.compareAndSet(false, true)) return;
        try {
            sendExecutor.execute(() -> {
                try {
                    while (!outgoing.cancelled
                            && outgoing.nextOffset < outgoing.size
                            && outgoing.nextOffset - outgoing.acked < ACK_WINDOW_BYTES) {
                        int length = (int) Math.min(CHUNK_BYTES, outgoing.size - outgoing.nextOffset);
                        byte[] frame = new byte[FRAME_HEADER_BYTES + length];
                        ByteBuffer buffer = ByteBuffer.wrap(frame).order(ByteOrder.BIG_ENDIAN);
                        UUID id = UUID.fromString(outgoing.transferId);
                        buffer.putInt(FRAME_MAGIC);
                        buffer.put(FRAME_VERSION);
                        buffer.putLong(id.getMostSignificantBits());
                        buffer.putLong(id.getLeastSignificantBits());
                        buffer.putLong(outgoing.nextOffset);
                        buffer.putInt(length);
                        ByteBuffer payload = ByteBuffer.wrap(frame, FRAME_HEADER_BYTES, length);
                        readFully(outgoing.source, payload, outgoing.nextOffset);
                        long frameOffset = outgoing.nextOffset;
                        // Advance before handing the frame to WebRTC: a fast
                        // receiver can acknowledge it before send() completes.
                        outgoing.nextOffset += length;
                        DataChannel channel = session.fileChannel;
                        if (channel == null || channel.state() != ChannelState.OPEN) {
                            throw new IOException("The Java WebRTC file DataChannel is not open.");
                        }
                        channel.send(frame).get(30, TimeUnit.SECONDS);
                    }
                    if (!outgoing.cancelled && outgoing.nextOffset == outgoing.size
                            && outgoing.acked == outgoing.size && !outgoing.endSent) {
                        outgoing.endSent = true;
                        sendControl(session, Map.of("type", "file-end", "transferId", outgoing.transferId));
                    }
                } catch (Exception error) {
                    if (!outgoing.cancelled) {
                        pauseOutgoing(session, outgoing, "File sending was interrupted: " + safeMessage(error));
                    }
                } finally {
                    outgoing.pumping.set(false);
                    if (!outgoing.cancelled && session.activeOutgoing == outgoing
                            && (outgoing.nextOffset - outgoing.acked < ACK_WINDOW_BYTES)
                            && outgoing.nextOffset < outgoing.size) {
                        // An ACK can arrive while this pump is winding down.
                        if (outgoing.acked > 0) pumpOutgoing(session, outgoing);
                    }
                }
            });
        } catch (RuntimeException error) {
            outgoing.pumping.set(false);
            pauseOutgoing(session, outgoing, "Could not start the file sender: " + safeMessage(error));
        }
    }

    private void pauseOutgoing(Session session, Outgoing outgoing, String detail) {
        synchronized (session) {
            if (session.activeOutgoing != outgoing) return;
            session.activeOutgoing = null;
        }
        outgoing.cancelled = true;
        outgoing.close();
        publishTransfer(session, outgoing.transferId, outgoing.fileName, "SENDING",
                outgoing.acked, outgoing.size, "INTERRUPTED", detail + " Send the same file again after reconnecting to resume.");
    }

    private void pauseActiveTransfer(Session session, String detail) {
        Outgoing outgoing;
        InternetReceiveStore.Receive receive;
        PendingOffer pending;
        synchronized (session) {
            outgoing = session.activeOutgoing;
            receive = session.activeReceive;
            pending = session.incomingOffer;
            session.activeOutgoing = null;
            session.activeReceive = null;
            session.incomingOffer = null;
            session.lastReceiveAck = 0;
        }
        if (outgoing != null) {
            outgoing.cancelled = true;
            outgoing.close();
            publishTransfer(session, outgoing.transferId, outgoing.fileName, "SENDING",
                    outgoing.acked, outgoing.size, "INTERRUPTED",
                    detail + " Send the same file again after reconnecting to resume.");
        }
        if (receive != null) {
            try {
                receiveStore.suspend(receive);
            } catch (IOException error) {
                detail += " The last durable checkpoint was retained; suspend reported: " + safeMessage(error);
            }
            publishTransfer(session, receive.identity().transferId(), receive.identity().fileName(),
                    "RECEIVING", receive.persistedOffset(), receive.identity().size(), "INTERRUPTED",
                    detail + " Rejoin and accept the same file to resume.");
        }
        if (pending != null) {
            publishTransfer(session, pending.identity.transferId(), pending.identity.fileName(),
                    "RECEIVING", pending.resumeOffset, pending.identity.size(), "INTERRUPTED",
                    detail + " Reconnect and resend the same file to receive a new offer.");
        }
    }

    private void sendControl(Session session, Map<String, ?> message) {
        DataChannel channel = session.controlChannel;
        if (channel == null || channel.state() != ChannelState.OPEN) {
            throw new IllegalStateException("The Java WebRTC control DataChannel is not open.");
        }
        try {
            channel.send(mapper.writeValueAsString(message)).whenComplete((ignored, error) -> {
                if (error != null) publishError(session, "Could not send an Internet control message: " + safeMessage(error));
            });
        } catch (IOException error) {
            throw new IllegalStateException("Could not encode an Internet control message.", error);
        }
    }

    private void publishTransfer(Session session, String transferId, String fileName, String direction,
            long transferred, long total, String status, String detail) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("sessionId", session.id);
        payload.put("transferId", transferId);
        payload.put("fileName", fileName);
        payload.put("direction", direction);
        payload.put("transferredBytes", transferred);
        payload.put("totalBytes", total);
        payload.put("status", status);
        payload.put("detail", detail);
        publish("internetTransferProgress", payload);
    }

    private void publishPeerState(Session session, PeerState state) {
        publish("internetPeerState", Map.of(
                "sessionId", session.id,
                "state", state.name(),
                "iceTransportPolicy", session.icePolicy));
        if (state == PeerState.FAILED || state == PeerState.CLOSED) {
            pauseActiveTransfer(session, "The Internet peer connection " + state.name().toLowerCase() + ".");
        }
    }

    private void publishStats(Session session, PeerStats stats) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("sessionId", session.id);
        payload.put("localCandidateType", stats.candidateType());
        payload.put("remoteCandidateType", null);
        payload.put("selectedRoute", stats.transport() == null
                ? "UNKNOWN" : stats.transport().relayed() ? "RELAY" : "DIRECT");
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

    private static String hashFile(FileChannel file, long size) throws IOException {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            ByteBuffer buffer = ByteBuffer.allocate(1024 * 1024);
            long offset = 0;
            while (offset < size) {
                buffer.clear();
                buffer.limit((int) Math.min(buffer.capacity(), size - offset));
                int read = file.read(buffer, offset);
                if (read <= 0) throw new IOException("The shared file ended while hashing.");
                digest.update(buffer.array(), 0, read);
                offset += read;
            }
            return HexFormat.of().formatHex(digest.digest());
        } catch (NoSuchAlgorithmException error) {
            throw new IllegalStateException("SHA-256 is required by this Java runtime.", error);
        }
    }

    private static void readFully(FileChannel file, ByteBuffer buffer, long position) throws IOException {
        while (buffer.hasRemaining()) {
            int read = file.read(buffer, position);
            if (read <= 0) throw new IOException("The shared file changed while it was being sent.");
            position += read;
        }
    }

    private static boolean isUuid(String value) {
        return value != null && value.matches("(?i)^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$");
    }

    private static void requireSessionId(String value) {
        if (!isUuid(value)) throw new IllegalArgumentException("A valid Internet session UUID is required.");
    }

    private static String textOrNull(JsonNode node) {
        return node != null && node.isTextual() && !node.asText().isBlank()
                ? node.asText().trim() : null;
    }

    private void publishError(Session session, String message) {
        publish("internetError", Map.of("sessionId", session.id, "message", message));
    }

    private void publish(String event, Object payload) {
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

    private void closeSession(Session session, boolean publishClosed) {
        if (!session.closed.compareAndSet(false, true)) return;
        pauseActiveTransfer(session, "The Internet peer session was closed.");
        PendingOffer offer = session.incomingOffer;
        session.incomingOffer = null;
        if (offer != null) {
            publishTransfer(session, offer.identity.transferId(), offer.identity.fileName(), "RECEIVING",
                    offer.resumeOffset, offer.identity.size(), "INTERRUPTED",
                    "The session closed before the incoming file was accepted.");
        }
        if (session.statsSubscription != null) {
            try { session.statsSubscription.close(); } catch (RuntimeException ignored) { }
        }
        if (session.controlChannel != null) {
            try { session.controlChannel.close(); } catch (RuntimeException ignored) { }
        }
        if (session.fileChannel != null) {
            try { session.fileChannel.close(); } catch (RuntimeException ignored) { }
        }
        if (session.peer != null) {
            try { session.peer.close(); } catch (RuntimeException ignored) { }
        }
        if (publishClosed) {
            publish("internetPeerState", Map.of(
                    "sessionId", session.id,
                    "state", "CLOSED",
                    "iceTransportPolicy", session.icePolicy));
        }
    }

    @Override
    public void close() {
        if (closed) return;
        closed = true;
        sessions.values().forEach(session -> closeSession(session, false));
        sessions.clear();
        controlExecutor.shutdown();
        receiveExecutor.shutdown();
        sendExecutor.shutdown();
        awaitExecutor(controlExecutor);
        awaitExecutor(receiveExecutor);
        awaitExecutor(sendExecutor);
        receiveStore.close();
        WebRtc current = runtime;
        runtime = null;
        if (current != null) {
            try { current.close(); } catch (RuntimeException ignored) { }
        }
    }

    private static void awaitExecutor(ExecutorService executor) {
        try {
            if (!executor.awaitTermination(5, TimeUnit.SECONDS)) executor.shutdownNow();
        } catch (InterruptedException error) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    private static final class Session {
        private final String id;
        private final String icePolicy;
        private final AtomicBoolean closed = new AtomicBoolean();
        private volatile Peer peer;
        private volatile DataChannel controlChannel;
        private volatile DataChannel fileChannel;
        private volatile Subscription statsSubscription;
        private volatile String expectedSafetyCode;
        private volatile String pendingRemoteSafetyCode;
        private volatile boolean localConfirmed;
        private volatile boolean remoteConfirmed;
        private volatile Outgoing activeOutgoing;
        private volatile InternetReceiveStore.Receive activeReceive;
        private volatile PendingOffer incomingOffer;
        private volatile long lastReceiveAck;

        private Session(String id, String icePolicy) {
            this.id = id;
            this.icePolicy = icePolicy;
        }
    }

    private static final class PendingOffer {
        private final InternetReceiveStore.Identity identity;
        private final long resumeOffset;

        private PendingOffer(InternetReceiveStore.Identity identity, long resumeOffset) {
            this.identity = identity;
            this.resumeOffset = resumeOffset;
        }
    }

    private static final class Outgoing implements AutoCloseable {
        private final String transferId;
        private final String fileName;
        private final long size;
        private final String sha256;
        private final FileChannel source;
        private final AtomicBoolean pumping = new AtomicBoolean();
        private volatile long nextOffset;
        private volatile long acked;
        private volatile boolean endSent;
        private volatile boolean cancelled;

        private Outgoing(String transferId, String fileName, long size, String sha256, FileChannel source) {
            this.transferId = transferId;
            this.fileName = fileName;
            this.size = size;
            this.sha256 = sha256;
            this.source = source;
        }

        @Override
        public void close() {
            cancelled = true;
            try { source.close(); } catch (IOException ignored) { }
        }
    }
}
