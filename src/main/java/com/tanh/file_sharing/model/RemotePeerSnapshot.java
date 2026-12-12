package com.tanh.file_sharing.model;

import java.util.UUID;

public record RemotePeerSnapshot(
        UUID peerId,
        String host,
        int port,
        ConnectionDirection direction,
        ConnectionStatus status,
        String connectedAt,
        String deviceName) {
    public RemotePeerSnapshot(UUID peerId, String host, int port, ConnectionDirection direction,
            ConnectionStatus status, String connectedAt) {
        this(peerId, host, port, direction, status, connectedAt,
                "Device-" + peerId.toString().substring(0, 8));
    }
}
