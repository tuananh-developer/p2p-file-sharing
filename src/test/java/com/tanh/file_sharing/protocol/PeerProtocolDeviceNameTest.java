package com.tanh.file_sharing.protocol;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class PeerProtocolDeviceNameTest {
    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void acceptsLegacyHandshakeWithoutDeviceName() throws Exception {
        UUID peerId = UUID.fromString("123e4567-e89b-42d3-a456-426614174000");
        var frame = mapper.readTree("""
                {
                  "type": "handshake",
                  "protocolVersion": 1,
                  "peerId": "123e4567-e89b-42d3-a456-426614174000",
                  "listeningPort": 37611
                }
                """);

        var parsed = PeerProtocol.parseHandshake(frame);

        assertEquals(peerId, parsed.peerId());
        assertEquals(37611, parsed.listeningPort());
        assertEquals("Device-123e4567", parsed.deviceName());
    }

    @Test
    void includesAndParsesCustomDeviceNameInBothHandshakeFrames() throws Exception {
        UUID peerId = UUID.randomUUID();

        var handshake = mapper.valueToTree(PeerProtocol.handshake(peerId, 37611, "Laptop ABC"));
        var accepted = mapper.valueToTree(PeerProtocol.handshakeAccepted(peerId, 37611, "Laptop ABC"));

        assertEquals("Laptop ABC", PeerProtocol.parseHandshake(handshake).deviceName());
        assertEquals("Laptop ABC", PeerProtocol.parseHandshakeAccepted(accepted).deviceName());
    }

    @Test
    void rejectsInvalidDeviceNamesWhenCreatingHandshakeFrames() {
        UUID peerId = UUID.randomUUID();
        assertThrows(IllegalArgumentException.class,
                () -> PeerProtocol.handshake(peerId, 37611, " "));
        assertThrows(IllegalArgumentException.class,
                () -> PeerProtocol.handshakeAccepted(peerId, 37611, "x".repeat(65)));
        assertThrows(IllegalArgumentException.class,
                () -> PeerProtocol.handshake(peerId, 37611, "bad\nname"));
    }
}
