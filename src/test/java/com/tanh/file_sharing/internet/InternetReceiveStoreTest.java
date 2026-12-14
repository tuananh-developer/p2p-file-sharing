package com.tanh.file_sharing.internet;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.HexFormat;

import static org.junit.jupiter.api.Assertions.*;

class InternetReceiveStoreTest {
    @TempDir
    Path temporaryDirectory;

    @Test
    void persistsCheckpointAndResumesAfterCreatingANewStoreInstance() throws Exception {
        byte[] data = patterned(InternetReceiveStore.CHUNK_BYTES * 4 + 17);
        InternetReceiveStore.Identity identity = identity("resume.bin", data);
        Path staging = temporaryDirectory.resolve("private-stage");
        Path target = temporaryDirectory.resolve("downloads/resume.bin");
        Files.createDirectory(target.getParent());

        InternetReceiveStore firstProcess = new InternetReceiveStore(new ObjectMapper(), staging);
        InternetReceiveStore.Receive first = firstProcess.begin(identity, target);
        long offset = 0;
        for (int i = 0; i < 4; i++) {
            byte[] chunk = Arrays.copyOfRange(data, i * InternetReceiveStore.CHUNK_BYTES,
                    (i + 1) * InternetReceiveStore.CHUNK_BYTES);
            var result = firstProcess.write(first, offset, chunk);
            offset = result.nextOffset();
        }
        assertEquals(InternetReceiveStore.CHECKPOINT_BYTES, offset);
        assertEquals(offset, first.persistedOffset());
        firstProcess.suspend(first);
        firstProcess.close();

        // A fresh service instance represents a new Java process after app restart.
        InternetReceiveStore afterRestart = new InternetReceiveStore(new ObjectMapper(), staging);
        assertEquals(offset, afterRestart.inspect(identity));
        InternetReceiveStore.Receive resumed = afterRestart.begin(identity, target);
        assertEquals(offset, resumed.nextOffset());

        byte[] finalBytes = Arrays.copyOfRange(data, Math.toIntExact(offset), data.length);
        var written = afterRestart.write(resumed, offset, finalBytes);
        assertEquals(data.length, written.nextOffset());
        assertEquals(data.length, written.committedOffset());

        InternetReceiveStore.Completed completed = afterRestart.complete(resumed);
        assertEquals("resume.bin", completed.fileName());
        assertEquals(data.length, completed.size());
        assertEquals(identity.sha256(), completed.sha256());
        assertArrayEquals(data, Files.readAllBytes(target));
        assertEquals(0, afterRestart.inspect(identity));
        afterRestart.close();
    }

    @Test
    void keepsThePartialWhenTheDestinationAppearsBeforeAtomicPublish() throws Exception {
        byte[] data = "durable-data".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        InternetReceiveStore.Identity identity = identity("target.bin", data);
        Path staging = temporaryDirectory.resolve("staging");
        Path firstTarget = temporaryDirectory.resolve("first/target.bin");
        Path secondTarget = temporaryDirectory.resolve("second/target.bin");
        Files.createDirectory(firstTarget.getParent());
        Files.createDirectory(secondTarget.getParent());

        InternetReceiveStore store = new InternetReceiveStore(new ObjectMapper(), staging);
        InternetReceiveStore.Receive receive = store.begin(identity, firstTarget);
        store.write(receive, 0, data);

        Files.writeString(firstTarget, "do not overwrite");
        assertThrows(FileAlreadyExistsException.class, () -> store.complete(receive));
        assertEquals("do not overwrite", Files.readString(firstTarget));

        // The verified partial remains and can be published to a new destination.
        assertEquals(data.length, store.inspect(identity));
        InternetReceiveStore.Receive retry = store.begin(identity, secondTarget);
        assertEquals(data.length, retry.nextOffset());
        store.complete(retry);
        assertArrayEquals(data, Files.readAllBytes(secondTarget));
        store.close();
    }

    @Test
    void rejectsResumeWhenTheIncomingMetadataDoesNotMatchTheSavedManifest() throws Exception {
        byte[] data = "manifest-metadata".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        InternetReceiveStore.Identity identity = identity("metadata.bin", data);
        InternetReceiveStore store = new InternetReceiveStore(
                new ObjectMapper(), temporaryDirectory.resolve("staging"));
        InternetReceiveStore.Receive receive = store.begin(identity, temporaryDirectory.resolve("target.bin"));
        store.write(receive, 0, data);
        store.suspend(receive);

        InternetReceiveStore.Identity wrongHash = new InternetReceiveStore.Identity(
                identity.transferId(), identity.fileName(), identity.size(), "0".repeat(64));
        assertThrows(IOException.class, () -> store.inspect(wrongHash));
        store.close();
    }

    @Test
    void rejectsAnExistingDestinationBeforeOpeningAReceive() throws Exception {
        byte[] data = "exists".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        InternetReceiveStore.Identity identity = identity("existing.bin", data);
        Path target = Files.writeString(temporaryDirectory.resolve("existing.bin"), "original");
        InternetReceiveStore store = new InternetReceiveStore(
                new ObjectMapper(), temporaryDirectory.resolve("staging"));
        assertThrows(FileAlreadyExistsException.class, () -> store.begin(identity, target));
        assertEquals("original", Files.readString(target));
        store.close();
    }

    @Test
    void stableTransferIdMatchesForIdenticalMetadataAndChangesForDifferentContent() throws Exception {
        String hash = sha256("same-content".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        String id = StableInternetTransferId.create("file.bin", 12, hash);
        assertEquals(id, StableInternetTransferId.create("file.bin", 12, hash));
        assertTrue(id.matches("(?i)^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$"));
        assertNotEquals(id, StableInternetTransferId.create("file.bin", 13, hash));
        assertNotEquals(id, StableInternetTransferId.create("renamed.bin", 12, hash));
    }

    private static InternetReceiveStore.Identity identity(String fileName, byte[] data) throws Exception {
        String hash = sha256(data);
        return new InternetReceiveStore.Identity(
                StableInternetTransferId.create(fileName, data.length, hash),
                fileName, data.length, hash);
    }

    private static byte[] patterned(int size) {
        byte[] value = new byte[size];
        for (int i = 0; i < size; i++) value[i] = (byte) (i * 31 + 7);
        return value;
    }

    private static String sha256(byte[] value) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(value));
    }
}
