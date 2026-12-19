package com.tanh.file_sharing.internet;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Crash-safe staging for Internet DataChannel receives.
 *
 * Chunks are acknowledged only after the partial file is forced to disk and
 * the matching manifest checkpoint has been atomically advanced. The final
 * file is copied to the destination and published with an exclusive hard link,
 * so an existing file is never overwritten.
 */
public final class InternetReceiveStore implements AutoCloseable {
    public static final int CHUNK_BYTES = 48 * 1024;
    public static final int CHECKPOINT_BYTES = CHUNK_BYTES * 4;
    public static final long MAX_FILE_BYTES = 50L * 1024 * 1024 * 1024;
    private static final int MANIFEST_VERSION = 1;
    private static final int MAX_MANIFEST_BYTES = 16 * 1024;

    private final ObjectMapper mapper;
    private final Path directory;
    private final ConcurrentHashMap<String, Receive> active = new ConcurrentHashMap<>();
    private volatile boolean closed;

    public InternetReceiveStore(ObjectMapper mapper, Path directory) {
        this.mapper = mapper;
        this.directory = directory.toAbsolutePath().normalize();
        if (!this.directory.isAbsolute()) {
            throw new IllegalArgumentException("The Internet receive-store directory must be absolute.");
        }
    }

    public synchronized long inspect(Identity identity) throws IOException {
        validate(identity);
        ensureDirectory();
        Path manifestPath = manifestPath(identity.transferId());
        ResumeManifest manifest = readManifest(manifestPath);
        if (manifest == null)
            return 0;
        assertMatches(manifest, identity);
        Path partPath = partPath(identity.transferId());
        BasicFileInfo info = fileInfo(partPath);
        if (info.size < manifest.receivedBytes()) {
            throw new IOException("The saved partial transfer is shorter than its durable checkpoint.");
        }
        return manifest.receivedBytes();
    }

    public synchronized Receive begin(Identity identity, Path targetPath) throws IOException {
        validate(identity);
        ensureDirectory();
        Path target = targetPath.toAbsolutePath().normalize();
        Path parent = target.getParent();
        if (parent == null || !Files.isDirectory(parent)) {
            throw new IOException("The destination directory does not exist.");
        }
        if (Files.exists(target, LinkOption.NOFOLLOW_LINKS)) {
            throw new FileAlreadyExistsException(target.toString());
        }
        if (active.containsKey(identity.transferId())) {
            throw new IOException("This Internet transfer is already active.");
        }

        Path part = partPath(identity.transferId());
        Path manifestFile = manifestPath(identity.transferId());
        ResumeManifest manifest = readManifest(manifestFile);
        FileChannel handle;
        if (manifest != null) {
            assertMatches(manifest, identity);
            BasicFileInfo info = fileInfo(part);
            if (info.size < manifest.receivedBytes()) {
                throw new IOException("The saved partial transfer is shorter than its durable checkpoint.");
            }
            handle = FileChannel.open(part, Set.<OpenOption>of(
                    StandardOpenOption.READ, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS));
            if (handle.size() < manifest.receivedBytes()) {
                handle.close();
                throw new IOException("The saved partial transfer changed while it was opened.");
            }
            handle.truncate(manifest.receivedBytes());
        } else {
            if (Files.exists(part, LinkOption.NOFOLLOW_LINKS)) {
                BasicFileInfo orphan = fileInfo(part);
                Files.delete(part);
            }
            handle = createPrivateFile(part);
            manifest = new ResumeManifest(MANIFEST_VERSION, identity.transferId(), identity.fileName(),
                    identity.size(), identity.sha256(), 0);
            try {
                saveManifest(manifestFile, manifest);
            } catch (IOException error) {
                handle.close();
                Files.deleteIfExists(part);
                throw error;
            }
        }

        long offset = manifest.receivedBytes();
        MessageDigest digest = sha256();
        try {
            hashPrefix(handle, offset, digest);
        } catch (IOException error) {
            handle.close();
            throw error;
        }

        Receive receive = new Receive(identity, target, part, manifestFile, handle,
                offset, offset, digest);
        Receive previous = active.putIfAbsent(identity.transferId(), receive);
        if (previous != null) {
            handle.close();
            throw new IOException("This Internet transfer is already active.");
        }
        return receive;
    }

    public WriteResult write(Receive receive, long offset, byte[] chunk) throws IOException {
        synchronized (receive) {
            requireActive(receive);
            if (chunk == null || chunk.length < 1 || chunk.length > CHUNK_BYTES) {
                throw new IOException("A file chunk must contain between 1 byte and 48 KiB.");
            }
            if (offset != receive.nextOffset || offset < 0 || offset + chunk.length > receive.identity.size()) {
                throw new IOException("Incoming file chunks must be sequential and within the advertised file size.");
            }

            long start = receive.nextOffset;
            ByteBuffer input = ByteBuffer.wrap(chunk);
            long position = start;
            try {
                while (input.hasRemaining()) {
                    int written = receive.handle.write(input, position);
                    if (written <= 0)
                        throw new IOException("Could not write the incoming file chunk.");
                    position += written;
                }
            } catch (IOException error) {
                receive.handle.truncate(start);
                throw error;
            }

            receive.digest.update(chunk);
            receive.nextOffset += chunk.length;
            boolean checkpoint = receive.nextOffset - receive.persistedOffset >= CHECKPOINT_BYTES
                    || receive.nextOffset == receive.identity.size();
            if (checkpoint) {
                try {
                    receive.handle.force(true);
                    saveManifest(receive.manifest, new ResumeManifest(
                            MANIFEST_VERSION,
                            receive.identity.transferId(),
                            receive.identity.fileName(),
                            receive.identity.size(),
                            receive.identity.sha256(),
                            receive.nextOffset));
                    receive.persistedOffset = receive.nextOffset;
                } catch (IOException error) {
                    active.remove(receive.identity.transferId(), receive);
                    try {
                        receive.handle.close();
                    } catch (IOException closeError) {
                        error.addSuppressed(closeError);
                    }
                    receive.closed = true;
                    throw error;
                }
            }
            return new WriteResult(receive.nextOffset, receive.persistedOffset);
        }
    }

    public Completed complete(Receive receive) throws IOException {
        synchronized (receive) {
            requireActive(receive);
            if (receive.nextOffset != receive.identity.size()
                    || receive.persistedOffset != receive.identity.size()) {
                throw new IOException("The incoming file is incomplete or its final checkpoint is not durable.");
            }

            String actualHash = HexFormat.of().formatHex(receive.digest.digest());
            if (!actualHash.equalsIgnoreCase(receive.identity.sha256())) {
                abort(receive);
                throw new IOException("The received file failed SHA-256 verification.");
            }

            receive.handle.force(true);
            receive.handle.close();
            receive.closed = true;
            active.remove(receive.identity.transferId(), receive);

            Path temporary = receive.target.resolveSibling(
                    "." + receive.target.getFileName() + "." + receive.identity.transferId()
                            + "." + UUID.randomUUID() + ".part");
            try {
                copyAndForce(receive.part, temporary, receive.identity.size());
                // createLink is an atomic exclusive publish: EEXIST is never replaced.
                Files.createLink(receive.target, temporary);
                Files.deleteIfExists(temporary);
                Files.deleteIfExists(receive.part);
                Files.deleteIfExists(receive.manifest);
                forceDirectory(receive.target.getParent());
                return new Completed(receive.target.getFileName().toString(),
                        receive.identity.size(), actualHash);
            } catch (IOException error) {
                Files.deleteIfExists(temporary);
                // Keep the private durable partial and manifest so another
                // destination can be selected and the final publish retried.
                throw error;
            }
        }
    }

    public void suspend(Receive receive) throws IOException {
        if (receive == null)
            return;
        synchronized (receive) {
            if (receive.closed || !active.remove(receive.identity.transferId(), receive))
                return;
            IOException failure = null;
            try {
                if (receive.nextOffset > receive.persistedOffset) {
                    receive.handle.force(true);
                    saveManifest(receive.manifest, new ResumeManifest(
                            MANIFEST_VERSION,
                            receive.identity.transferId(),
                            receive.identity.fileName(),
                            receive.identity.size(),
                            receive.identity.sha256(),
                            receive.nextOffset));
                    receive.persistedOffset = receive.nextOffset;
                }
            } catch (IOException error) {
                failure = error;
            } finally {
                receive.closed = true;
                try {
                    receive.handle.close();
                } catch (IOException error) {
                    if (failure == null)
                        failure = error;
                    else
                        failure.addSuppressed(error);
                }
            }
            if (failure != null)
                throw failure;
        }
    }

    public void abort(Receive receive) throws IOException {
        if (receive == null)
            return;
        synchronized (receive) {
            active.remove(receive.identity.transferId(), receive);
            if (!receive.closed) {
                receive.closed = true;
                receive.handle.close();
            }
            Files.deleteIfExists(receive.part);
            Files.deleteIfExists(receive.manifest);
        }
    }

    public void suspendAll() {
        for (Receive receive : active.values()) {
            try {
                suspend(receive);
            } catch (IOException ignored) {
                // The previous durable checkpoint remains authoritative.
            }
        }
    }

    private void requireActive(Receive receive) throws IOException {
        if (receive == null || receive.closed ||
                active.get(receive.identity.transferId()) != receive) {
            throw new IOException("The incoming Internet transfer is no longer active.");
        }
    }

    private void ensureDirectory() throws IOException {
        if (closed)
            throw new IOException("The Internet receive store is closed.");
        Files.createDirectories(directory);
        if (Files.isSymbolicLink(directory) || !Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("The Internet receive store is not a regular private directory.");
        }
        try {
            Files.setPosixFilePermissions(directory, PosixFilePermissions.fromString("rwx------"));
        } catch (UnsupportedOperationException ignored) {
            // Windows ACLs are inherited from the per-user application-data directory.
        }
    }

    private Path partPath(String transferId) {
        return directory.resolve(transferId + ".part");
    }

    private Path manifestPath(String transferId) {
        return directory.resolve(transferId + ".json");
    }

    private ResumeManifest readManifest(Path path) throws IOException {
        if (!Files.exists(path, LinkOption.NOFOLLOW_LINKS))
            return null;
        BasicFileInfo info = fileInfo(path);
        if (info.size > MAX_MANIFEST_BYTES)
            throw new IOException("The transfer manifest is too large.");
        byte[] bytes = Files.readAllBytes(path);
        JsonNode node = mapper.readTree(bytes);
        if (node == null || !node.isObject()
                || node.path("version").asInt(-1) != MANIFEST_VERSION
                || !node.path("transferId").isTextual()
                || !node.path("fileName").isTextual()
                || !node.path("size").canConvertToLong()
                || !node.path("sha256").isTextual()
                || !node.path("receivedBytes").canConvertToLong()) {
            throw new IOException("The saved Internet-transfer manifest is malformed.");
        }
        ResumeManifest manifest = new ResumeManifest(
                node.path("version").asInt(),
                node.path("transferId").asText(),
                node.path("fileName").asText(),
                node.path("size").asLong(),
                node.path("sha256").asText().toLowerCase(),
                node.path("receivedBytes").asLong());
        try {
            validate(new Identity(manifest.transferId(), manifest.fileName(), manifest.size(), manifest.sha256()));
        } catch (IllegalArgumentException error) {
            throw new IOException("The saved Internet-transfer manifest contains invalid metadata.", error);
        }
        if (manifest.receivedBytes() < 0 || manifest.receivedBytes() > manifest.size()) {
            throw new IOException("The saved Internet-transfer checkpoint is invalid.");
        }
        return manifest;
    }

    private void saveManifest(Path path, ResumeManifest manifest) throws IOException {
        Path temporary = path.resolveSibling(path.getFileName() + "." + UUID.randomUUID() + ".tmp");
        byte[] bytes = mapper.writeValueAsBytes(manifest);
        try (FileChannel output = createPrivateFile(temporary)) {
            ByteBuffer buffer = ByteBuffer.wrap(bytes);
            while (buffer.hasRemaining())
                output.write(buffer);
            output.force(true);
        }
        try {
            if (Files.exists(path, LinkOption.NOFOLLOW_LINKS) && Files.isSymbolicLink(path)) {
                throw new IOException("The transfer manifest path is a symbolic link.");
            }
            try {
                Files.move(temporary, path, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException error) {
                Files.move(temporary, path, StandardCopyOption.REPLACE_EXISTING);
            }
        } finally {
            Files.deleteIfExists(temporary);
        }
    }

    private static void validate(Identity identity) {
        if (identity == null || identity.transferId() == null ||
                !identity.transferId()
                        .matches("(?i)^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")) {
            throw new IllegalArgumentException("transferId must be a UUID.");
        }
        if (identity.fileName() == null || identity.fileName().isBlank() ||
                identity.fileName().length() > 255 || identity.fileName().equals(".") ||
                identity.fileName().equals("..") || identity.fileName().contains("..") ||
                identity.fileName().contains("/") || identity.fileName().contains("\\") ||
                identity.fileName().chars().anyMatch(Character::isISOControl)) {
            throw new IllegalArgumentException("fileName must be a plain file name, not a path.");
        }
        if (identity.size() < 0 || identity.size() > MAX_FILE_BYTES) {
            throw new IllegalArgumentException("The Internet file size is invalid or exceeds 50 GiB.");
        }
        if (identity.sha256() == null || !identity.sha256().matches("(?i)^[0-9a-f]{64}$")) {
            throw new IllegalArgumentException("sha256 must be a 64-character hexadecimal digest.");
        }
    }

    private static void assertMatches(ResumeManifest manifest, Identity identity) throws IOException {
        if (!manifest.transferId().equalsIgnoreCase(identity.transferId()) ||
                !manifest.fileName().equals(identity.fileName()) ||
                manifest.size() != identity.size() ||
                !manifest.sha256().equalsIgnoreCase(identity.sha256())) {
            throw new IOException(
                    "A saved partial transfer with this ID has different metadata; refusing to mix data.");
        }
    }

    private static BasicFileInfo fileInfo(Path path) throws IOException {
        if (Files.isSymbolicLink(path) || !Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("A transfer staging path is not a regular file.");
        }
        return new BasicFileInfo(Files.size(path));
    }

    private static FileChannel createPrivateFile(Path path) throws IOException {
        try {
            return FileChannel.open(path, Set.<OpenOption>of(StandardOpenOption.CREATE_NEW,
                    StandardOpenOption.READ, StandardOpenOption.WRITE),
                    PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
        } catch (UnsupportedOperationException error) {
            return FileChannel.open(path, StandardOpenOption.CREATE_NEW,
                    StandardOpenOption.READ, StandardOpenOption.WRITE);
        }
    }

    private static void hashPrefix(FileChannel channel, long length, MessageDigest digest) throws IOException {
        ByteBuffer buffer = ByteBuffer.allocate(256 * 1024);
        long offset = 0;
        while (offset < length) {
            buffer.clear();
            buffer.limit((int) Math.min(buffer.capacity(), length - offset));
            int read = channel.read(buffer, offset);
            if (read <= 0)
                throw new IOException("The saved partial transfer ended before its checkpoint.");
            digest.update(buffer.array(), 0, read);
            offset += read;
        }
    }

    private static void copyAndForce(Path sourcePath, Path targetPath, long expectedSize) throws IOException {
        try (FileChannel source = FileChannel.open(sourcePath,
                Set.<OpenOption>of(StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS));
                FileChannel target = createPrivateFile(targetPath)) {
            if (source.size() != expectedSize)
                throw new IOException("The staged file size changed before publish.");
            ByteBuffer buffer = ByteBuffer.allocate(1024 * 1024);
            long offset = 0;
            while (offset < expectedSize) {
                buffer.clear();
                buffer.limit((int) Math.min(buffer.capacity(), expectedSize - offset));
                int read = source.read(buffer, offset);
                if (read <= 0)
                    throw new IOException("The staged file ended before its verified size.");
                buffer.flip();
                long writePosition = offset;
                while (buffer.hasRemaining()) {
                    int written = target.write(buffer, writePosition);
                    if (written <= 0)
                        throw new IOException("Could not write the final received file.");
                    writePosition += written;
                }
                offset += read;
            }
            target.force(true);
        }
    }

    private static void forceDirectory(Path path) {
        try (FileChannel directory = FileChannel.open(path, StandardOpenOption.READ)) {
            directory.force(true);
        } catch (IOException | UnsupportedOperationException ignored) {
            // Some platforms do not allow directory fsync through FileChannel.
        }
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException error) {
            throw new IllegalStateException("SHA-256 is required by this Java runtime.", error);
        }
    }

    @Override
    public void close() {
        if (closed)
            return;
        suspendAll();
        closed = true;
    }

    public record Identity(String transferId, String fileName, long size, String sha256) {
        public Identity {
            if (sha256 != null)
                sha256 = sha256.toLowerCase();
        }
    }

    public record WriteResult(long nextOffset, long committedOffset) {
    }

    public record Completed(String fileName, long size, String sha256) {
    }

    private record ResumeManifest(int version, String transferId, String fileName,
            long size, String sha256, long receivedBytes) {
    }

    private record BasicFileInfo(long size) {
    }

    public static final class Receive {
        private final Identity identity;
        private final Path target;
        private final Path part;
        private final Path manifest;
        private final FileChannel handle;
        private final MessageDigest digest;
        private long nextOffset;
        private long persistedOffset;
        private boolean closed;

        private Receive(Identity identity, Path target, Path part, Path manifest,
                FileChannel handle, long nextOffset, long persistedOffset, MessageDigest digest) {
            this.identity = identity;
            this.target = target;
            this.part = part;
            this.manifest = manifest;
            this.handle = handle;
            this.nextOffset = nextOffset;
            this.persistedOffset = persistedOffset;
            this.digest = digest;
        }

        public Identity identity() {
            return identity;
        }

        public long nextOffset() {
            return nextOffset;
        }

        public long persistedOffset() {
            return persistedOffset;
        }
    }
}
