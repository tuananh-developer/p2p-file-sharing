package com.tanh.file_sharing.peer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.tanh.file_sharing.event.EventPublisher;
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

class PeerUploadCancellationTest {
    @TempDir
    Path temporaryDirectory;

    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void senderCanStopOneUploadAndReceiverKeepsItsPartialDownloadResumable() throws Exception {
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
        byte[] contents = new byte[32 * 1024 * 1024 + 173];
        new Random(91).nextBytes(contents);
        Files.write(shared.resolve("large.bin"), contents);

        try {
            source.trustPeerFingerprint(receiver.getSecuritySnapshot().localFingerprint());
            receiver.trustPeerFingerprint(source.getSecuritySnapshot().localFingerprint());

            var sourceSnapshot = source.startPeer("127.0.0.1", sourcePort);
            receiver.startPeer("127.0.0.1", receiverPort);
            source.setSharedDirectory(shared.toString());
            receiver.connectPeer("127.0.0.1", sourcePort);

            var accepted = receiver.downloadFile(
                    sourceSnapshot.peerId(), "large.bin", destination.toString());

            await(() -> sourceEvents.stream().anyMatch(event ->
                    event.name().equals("uploadTransferStatusChanged")
                            && accepted.taskId().toString().equals(event.data().get("transferId"))
                            && "TRANSFERRING".equals(event.data().get("status"))));

            Map<String, Object> stopped = source.cancelUpload(
                    receiver.getPeerStatus().peerId(), accepted.taskId());
            assertEquals("CANCELLED", stopped.get("status"));

            await(() -> receiver.listTransfers().stream().anyMatch(task ->
                    task.taskId().equals(accepted.taskId())
                            && task.status() == TransferStatus.PAUSED));

            var resumable = receiver.listResumableDownloads(destination.toString());
            assertEquals(1, resumable.size());
            assertEquals(accepted.taskId(), resumable.getFirst().taskId());
            assertTrue(Files.exists(destination.resolve("large.bin.part.resume")));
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
