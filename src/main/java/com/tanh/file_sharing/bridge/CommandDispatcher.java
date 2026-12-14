package com.tanh.file_sharing.bridge;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.tanh.file_sharing.internet.InternetWebRtcService;
import com.tanh.file_sharing.peer.PeerException;
import com.tanh.file_sharing.peer.PeerService;
import com.tanh.file_sharing.peer.NetworkAddressResolver;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/** Maps JSON Lines command names to Java P2P Core operations. */
public final class CommandDispatcher {
    private final PeerService peerService;
    private final InternetWebRtcService internetWebRtcService;

    public CommandDispatcher(PeerService peerService) {
        this(peerService, null);
    }

    public CommandDispatcher(PeerService peerService, InternetWebRtcService internetWebRtcService) {
        this.peerService = peerService;
        this.internetWebRtcService = internetWebRtcService;
    }

    public Map<String, Object> dispatch(String command, JsonNode payload) {
        JsonNode body = payload == null || payload.isNull() || payload.isMissingNode()
                ? JsonNodeFactory.instance.objectNode() : payload;
        if (!body.isObject()) {
            throw new PeerException("INVALID_ARGUMENT", "payload must be a JSON object.");
        }

        return switch (normalize(command)) {
            case "peer.start" -> {
                int requestedPort = optionalInt(body, "port", PeerService.DEFAULT_LISTENING_PORT);
                int listeningPort = requestedPort == 0 ? PeerService.DEFAULT_LISTENING_PORT : requestedPort;
                yield Map.of("peer", peerService.startPeer(
                        optionalText(body, "bindAddress", NetworkAddressResolver.AUTO_BIND_ADDRESS), listeningPort));
            }
            case "peer.stop" -> Map.of("peer", peerService.stopPeer());
            case "peer.connect" -> Map.of("peer",
                    peerService.connectPeer(requiredText(body, "host"), requiredInt(body, "port")));
            case "peer.disconnect" -> Map.of("peer",
                    peerService.disconnectPeer(requiredUuid(body, "peerId")));
            case "peer.status" -> Map.of("peer", peerService.getPeerStatus());
            case "peer.getDeviceName" -> Map.of("deviceName", peerService.getDeviceName());
            case "peer.setDeviceName" -> Map.of("deviceName",
                    peerService.setDeviceName(requiredText(body, "deviceName")));
            case "peer.list" -> Map.of("peers", peerService.listPeers());
            case "security.status" -> Map.of("security", peerService.getSecuritySnapshot());
            case "security.trust" -> Map.of("security",
                    peerService.trustPeerFingerprint(requiredText(body, "fingerprint")));
            case "security.untrust" -> Map.of("security",
                    peerService.removeTrustedPeerFingerprint(requiredText(body, "fingerprint")));
            case "share.setDirectory" -> Map.of("sharedDirectory",
                    peerService.setSharedDirectory(requiredText(body, "path")));
            case "share.getDirectory" -> Map.of("sharedDirectory", peerService.getSharedDirectory());
            case "files.listLocal" -> Map.of("files", peerService.listLocalSharedFiles());
            case "files.listRemote" -> Map.of("files",
                    peerService.listRemoteFiles(requiredUuid(body, "peerId")));
            case "files.search" -> {
                var result = peerService.searchFiles(optionalQuery(body, "keyword"), optionalPeerIds(body, "peerIds"));
                yield Map.of("results", result.results(), "errors", result.errors());
            }
            case "transfer.download" -> Map.of("download", peerService.downloadFile(
                    requiredUuid(body, "peerId"),
                    requiredText(body, "fileName"),
                    requiredText(body, "destinationDir")));
            case "transfer.downloadMulti" -> Map.of("download", peerService.downloadFileFromPeers(
                    optionalPeerIds(body, "peerIds"),
                    requiredText(body, "fileName"),
                    requiredText(body, "destinationDir")));
            case "transfer.cancel" -> Map.of("transfer",
                    peerService.cancelDownload(requiredUuid(body, "taskId")));
            case "upload.cancel" -> Map.of("upload", peerService.cancelUpload(
                    requiredUuid(body, "peerId"), requiredUuid(body, "transferId")));
            case "transfer.listResumable" -> Map.of("downloads",
                    peerService.listResumableDownloads(requiredText(body, "destinationDir")));
            case "transfer.resume" -> Map.of("download", peerService.resumeDownload(
                    requiredUuid(body, "taskId"),
                    optionalPeerIds(body, "peerIds"),
                    requiredText(body, "destinationDir")));
            case "transfer.list" -> Map.of("transfers", peerService.listTransfers());
            case "internet.peer.create" -> Map.of("session",
                    internet().create(requiredText(body, "sessionId"), requiredBoolean(body, "polite"),
                            requiredPolicy(body), body.get("iceServers")));
            case "internet.peer.signal" -> Map.of("result",
                    internet().signal(requiredText(body, "sessionId"), requiredText(body, "message")));
            case "internet.peer.setSafetyCode" -> Map.of("result",
                    internet().setSafetyCode(requiredText(body, "sessionId"), requiredText(body, "code")));
            case "internet.peer.confirmSafetyCode" -> Map.of("result",
                    internet().confirmSafetyCode(requiredText(body, "sessionId"), requiredText(body, "code")));
            case "internet.peer.sendFile" -> Map.of("transfer",
                    internet().sendFile(requiredText(body, "sessionId"), requiredText(body, "filePath")));
            case "internet.peer.acceptFile" -> Map.of("transfer",
                    internet().acceptFile(requiredText(body, "sessionId"), requiredText(body, "transferId"),
                            requiredText(body, "targetPath")));
            case "internet.peer.rejectFile" -> Map.of("result",
                    internet().rejectFile(requiredText(body, "sessionId"), requiredText(body, "transferId")));
            case "internet.peer.cancelTransfer" -> Map.of("result",
                    internet().cancelTransfer(requiredText(body, "sessionId")));
            case "internet.peer.close" -> Map.of("result",
                    internet().close(requiredText(body, "sessionId")));
            case "app.shutdown" -> shutdownApplication();
            default -> throw new PeerException("UNKNOWN_COMMAND", "Unsupported command: " + command);
        };
    }

    private InternetWebRtcService internet() {
        if (internetWebRtcService == null) {
            throw new PeerException("FEATURE_UNAVAILABLE", "Java WebRTC is not configured for this process.");
        }
        return internetWebRtcService;
    }

    private static String requiredPolicy(JsonNode body) {
        String value = requiredText(body, "iceTransportPolicy");
        if (!"all".equals(value) && !"relay".equals(value)) {
            throw new PeerException("INVALID_ARGUMENT", "iceTransportPolicy must be 'all' or 'relay'.");
        }
        return value;
    }

    private static boolean requiredBoolean(JsonNode body, String field) {
        JsonNode value = body.get(field);
        if (value == null || !value.isBoolean()) {
            throw new PeerException("INVALID_ARGUMENT", "Field '" + field + "' is required and must be boolean.");
        }
        return value.asBoolean();
    }

    private Map<String, Object> shutdownApplication() {
        peerService.close();
        if (internetWebRtcService != null) internetWebRtcService.close();
        return Map.of("status", "SHUTDOWN");
    }

    private static String normalize(String command) {
        if (command == null) return "";
        return switch (command) {
            case "startPeer" -> "peer.start";
            case "stopPeer" -> "peer.stop";
            case "connectPeer" -> "peer.connect";
            case "disconnectPeer" -> "peer.disconnect";
            case "getPeerStatus" -> "peer.status";
            case "listPeers" -> "peer.list";
            case "setSharedDirectory" -> "share.setDirectory";
            case "getSharedDirectory" -> "share.getDirectory";
            case "listLocalSharedFiles" -> "files.listLocal";
            case "listRemoteFiles" -> "files.listRemote";
            case "searchFiles" -> "files.search";
            case "downloadFile" -> "transfer.download";
            case "cancelDownload" -> "transfer.cancel";
            case "listTransfers" -> "transfer.list";
            case "shutdownApplication" -> "app.shutdown";
            default -> command;
        };
    }

    private static String requiredText(JsonNode payload, String field) {
        JsonNode value = payload.get(field);
        if (value == null || !value.isTextual() || value.asText().isBlank()) {
            throw new PeerException("INVALID_ARGUMENT",
                    "Field '" + field + "' is required and must be a non-empty string.");
        }
        return value.asText().trim();
    }

    private static String optionalText(JsonNode payload, String field, String defaultValue) {
        JsonNode value = payload.get(field);
        if (value == null || value.isNull()) return defaultValue;
        if (!value.isTextual() || value.asText().isBlank()) {
            throw new PeerException("INVALID_ARGUMENT", "Field '" + field + "' must be a non-empty string.");
        }
        return value.asText().trim();
    }

    private static int optionalInt(JsonNode payload, String field, int defaultValue) {
        JsonNode value = payload.get(field);
        if (value == null || value.isNull()) return defaultValue;
        if (!value.canConvertToInt()) {
            throw new PeerException("INVALID_ARGUMENT", "Field '" + field + "' must be an integer.");
        }
        return value.asInt();
    }

    private static int requiredInt(JsonNode payload, String field) {
        JsonNode value = payload.get(field);
        if (value == null || !value.canConvertToInt()) {
            throw new PeerException("INVALID_ARGUMENT",
                    "Field '" + field + "' is required and must be an integer.");
        }
        return value.asInt();
    }

    private static String optionalQuery(JsonNode payload, String field) {
        JsonNode value = payload.get(field);
        if (value == null || value.isNull()) return "";
        if (!value.isTextual()) {
            throw new PeerException("INVALID_ARGUMENT", "Field '" + field + "' must be a string.");
        }
        return value.asText().trim();
    }

    private static List<UUID> optionalPeerIds(JsonNode payload, String field) {
        JsonNode value = payload.get(field);
        if (value == null || value.isNull()) return null;
        if (!value.isArray() || value.size() > 100) {
            throw new PeerException("INVALID_ARGUMENT",
                    "Field '" + field + "' must be an array containing at most 100 peer IDs.");
        }
        List<UUID> peerIds = new ArrayList<>();
        for (JsonNode item : value) {
            if (!item.isTextual() || item.asText().isBlank()) {
                throw new PeerException("INVALID_ARGUMENT", "Every value in '" + field + "' must be a UUID.");
            }
            try {
                peerIds.add(UUID.fromString(item.asText()));
            } catch (IllegalArgumentException exception) {
                throw new PeerException("INVALID_ARGUMENT", "Every value in '" + field + "' must be a UUID.", exception);
            }
        }
        return List.copyOf(peerIds);
    }

    private static UUID requiredUuid(JsonNode payload, String field) {
        try {
            return UUID.fromString(requiredText(payload, field));
        } catch (IllegalArgumentException exception) {
            throw new PeerException("INVALID_ARGUMENT", "Field '" + field + "' must be a UUID.", exception);
        }
    }
}
