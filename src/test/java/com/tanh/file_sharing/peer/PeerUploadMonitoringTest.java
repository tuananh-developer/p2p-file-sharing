package com.tanh.file_sharing.peer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.tanh.file_sharing.event.EventPublisher;
import com.tanh.file_sharing.model.ConnectionStatus;
import com.tanh.file_sharing.model.TransferStatus;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

class PeerUploadMonitoringTest {
    @TempDir
    Path temporaryDirectory;

    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void exchangesDeviceNamesAndReportsOutgoingLanUploadProgressAndCompletion() throws Exception {
        int sourcePort = availablePort();
        int receiverPort = distinctPort(sourcePort);
        CopyOnWriteArrayList<ObservedEvent> sourceEvents = new CopyOnWriteArrayList<>();
        EventPublisher sourcePublisher = (name, data) -> {
            if (name.equals("uploadTransferStatusChanged") || name.equals("uploadTransferProgress")) {
                sourceEvents.add(new ObservedEvent(name, eventData(data)));
            }
        };

        PeerService source = new PeerService(mapper, sourcePublisher, UUID.randomUUID(),
                temporaryDirectory.resolve("source-security"));
        PeerService receiver = new PeerService(mapper, EventPublisher.noop(), UUID.randomUUID(),
                temporaryDirectory.resolve("receiver-security"));

        Path shared = Files.createDirectory(temporaryDirectory.resolve("shared"));
        Path destination = Files.createDirectory(temporaryDirectory.resolve("downloads"));
        byte[] contents = new byte[12 * 1024 * 1024 + 173];
        new Random(42).nextBytes(contents);
        Files.write(shared.resolve("large.bin"), contents);

        try {
            source.trustPeerFingerprint(receiver.getSecuritySnapshot().localFingerprint());
            receiver.trustPeerFingerprint(source.getSecuritySnapshot().localFingerprint());
            source.setDeviceName("Laptop Fedora");
            receiver.setDeviceName("Ubuntu VM");

            var sourceSnapshot = source.startPeer("127.0.0.1", sourcePort);
            receiver.startPeer("127.0.0.1", receiverPort);
            source.setSharedDirectory(shared.toString());

            var receiverView = receiver.connectPeer("127.0.0.1", sourcePort);
            await(() -> source.listPeers().stream().anyMatch(peer ->
                    peer.peerId().equals(receiver.getPeerStatus().peerId())
                            && peer.status() == ConnectionStatus.CONNECTED));

            assertEquals("Laptop Fedora", receiverView.deviceName());
            assertEquals("Ubuntu VM", source.listPeers().getFirst().deviceName());

            var accepted = receiver.downloadFile(
                    sourceSnapshot.peerId(), "large.bin", destination.toString());
            await(() -> receiver.listTransfers().stream().anyMatch(task ->
                    task.taskId().equals(accepted.taskId())
                            && task.status() == TransferStatus.COMPLETED));

            await(() -> sourceEvents.stream().anyMatch(event ->
                    event.name().equals("uploadTransferStatusChanged")
                            && accepted.taskId().toString().equals(event.data().get("transferId"))
                            && "COMPLETED".equals(event.data().get("status"))));

            assertTrue(sourceEvents.stream().anyMatch(event ->
                    event.name().equals("uploadTransferProgress")
                            && accepted.taskId().toString().equals(event.data().get("transferId"))
                            && ((Number) event.data().get("sentBytes")).longValue() > 0));

            assertArrayEquals(contents, Files.readAllBytes(destination.resolve(accepted.targetFileName())));

            source.disconnectPeer(receiver.getPeerStatus().peerId());
            await(() -> source.listPeers().stream().anyMatch(peer ->
                    peer.peerId().equals(receiver.getPeerStatus().peerId())
                            && peer.status() == ConnectionStatus.DISCONNECTED));
            assertEquals("Ubuntu VM", source.listPeers().getFirst().deviceName());
        } finally {
            receiver.close();
            source.close();
        }
    }

    private static Map<String, Object> eventData(Object data) {
        if (!(data instanceof Map<?, ?> map)) {
            throw new IllegalArgumentException("Expected an event data map.");
        }
        Map<String, Object> result = new HashMap<>();
        map.forEach((key, value) -> result.put(String.valueOf(key), value));
        return Map.copyOf(result);
    }

    private static int availablePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static int distinctPort(int other) throws IOException {
        int candidate = availablePort();
        while (candidate == other) {
            candidate = availablePort();
        }
        return candidate;
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(20);
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) return;
            Thread.sleep(10);
        }
        assertTrue(condition.getAsBoolean(), "Condition was not met before timeout.");
    }

    private record ObservedEvent(String name, Map<String, Object> data) {
    }
}
