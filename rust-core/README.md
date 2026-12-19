# Rust Core — Migration Foundation

This crate is the incremental Rust replacement for the Java P2P LAN core and the desktop runtime that will later be hosted by Tauri 2.

## Migrated packages

### model

The `model` module ports all Java transport-facing records and enums:

- Connection lifecycle: `ConnectionDirection`, `ConnectionStatus`, `PeerStatus`
- Peer snapshots: `NetworkAddressSnapshot`, `PeerSnapshot`, `RemotePeerSnapshot`
- File catalog/search: `SharedDirectorySnapshot`, `SharedFileSnapshot`, `RemoteFileSearchResult`, `FileSearchError`, `FileSearchResponse`
- Security metadata: `SecuritySnapshot`
- Download lifecycle: `DownloadAccepted`, `ResumableDownloadSnapshot`, `TransferSnapshot`, `TransferStatus`

JSON field names use camelCase, enum values remain uppercase, UUIDs serialize as strings, nullable Java fields remain explicit JSON nulls, and Java `long` values are represented as signed 64-bit integers. Compatibility helpers preserve Java constructor defaults and null-list normalization.

### protocol

The `protocol` module ports the Java `protocol` package:

- `FramedJsonChannel`: asynchronous LF-delimited UTF-8 JSON object framing, CRLF compatibility, 64 KiB frame limit, EOF handling, and serialized concurrent writes.
- Split reader/writer handles allow a single connection read loop and concurrent request/response writes.
- `PeerProtocol`: protocol-v1 handshake, accepted/rejected handshake, connection close, request/response, file chunk/end, and cancellation frames.
- `HandshakeInfo`: parsed remote peer identity, listening port, and backward-compatible default device name.
- `ProtocolError`: stable error code and message equivalent to Java `ProtocolException`.

The frame names, JSON field names, protocol version, error codes, device-name rules, and default payload/error messages are preserved.

### sharing

The `sharing` module ports the Java `sharing` package:

- `SharedDirectoryService`: session-scoped directory selection, snapshot, safe top-level file listing, file opening, and range opening.
- `SharedFileSource`: an already-opened validated file handle with name, size, SHA-256 metadata, cursor positioning, reads, and current-size checks.
- `SharingError`: stable error codes/messages equivalent to the Java `PeerException` contract used by this package.

Compatibility and safety behavior:

- Failed directory selection leaves the previous valid selection unchanged.
- Only readable regular files immediately inside the selected directory are published; child directories and symbolic links are excluded.
- File names reject traversal, separators, ISO control characters, Java-whitespace-only names, and any occurrence of `..`; Java's non-breaking-space behavior is preserved, and opening also enforces the 255 UTF-16-code-unit limit.
- Opening a full file computes SHA-256 and confirms the size did not change during hashing. Range opening skips the full hash and checks the expected size.
- Final-component symlinks are not followed when opening file handles on Unix and Windows.

### transfer

The Rust `transfer` module now contains the core download pipeline and task lifecycle:

- `TransferError`: stable transfer error codes, messages, and chained causes.
- `ResumeManifestStore` / `ResumeManifest`: Java Properties-compatible persistence, atomic replacement, per-range SHA-256 validation, corrupt-range invalidation, and symlink rejection.
- `RangeScheduler`: deterministic multi-source range partitioning, completed-range exclusion, byte accounting, and retry reassignment.
- `DestinationReservation`: destination reservation, safe partial-file writes, no-overwrite publication, collision-safe filenames, whole-file size/SHA-256 verification, and atomic finalization. If another process creates the selected target during a download or while it is paused, publication/resume chooses the next available name without replacing the external file.
- `TransferService`: concurrent cancellable source-metadata discovery, source grouping, bounded parallel ranged downloads, alternate-peer failover, verified resume, and resumable-download discovery.
- `TransferManager`: queued task registry, Java-compatible transfer states, snapshots, progress accounting, single-task and bulk cancellation, pause-all, task-ID resume, graceful shutdown, and history pruning. The accepted target filename is selected before queuing and refreshed when the destination is actually reserved, including when resuming. `close()` rejects new work, pauses active tasks, and waits for worker completion, including remote status notifications. Worker lifetime is tracked independently from terminal task status so bulk shutdown does not return while a completed task is still notifying peers. Interrupted downloads with a valid resume manifest transition to `PAUSED`; whole-file size/hash mismatches and local file-I/O failures transition to `FAILED` and clean up invalid resume state.
- `TransferEvent`: serializable broadcast events using the Java event names `transferStatusChanged`, `transferProgress`, and `activityLogged`; activity payloads retain IDs, RFC 3339 timestamps, category, level, and message.
- Selected source peer IDs are reflected in task snapshots and terminal remote status notifications distinguish selected and unused candidate peers.

The peer protocol streams bounded 24 KiB chunks over authenticated TCP + TLS. Requests carry the transfer task ID so the serving peer can track outgoing upload sessions, publish throttled byte-progress events, accept local upload cancellation, and apply the receiver's terminal transfer status. Upload sessions are marked interrupted when the peer connection closes. Metadata lookups run concurrently and are cancellable; cancelled requests remove their pending request IDs. Range cancellation is cooperative: readers send protocol cancellation frames, clean up pending request state, and are drained before the destination is released. Finalization rechecks cancellation after whole-file verification and immediately before the atomic no-overwrite publication point; once publication succeeds, completion wins. Fault-injection coverage includes a remote disconnect while a file-info request is pending, source mutation during an active range, and cancellation after verification but before publication. Multi-source range concurrency is capped at 8 to match the Java implementation.

The desktop still uses the Java/Electron runtime. This crate-level transfer engine is not yet wired into Tauri commands or the existing UI.

### peer

The `peer` module ports the non-streaming peer lifecycle and connection responsibilities:

- `NetworkAddressResolver`: IPv4 endpoint discovery, interface categorization, and filtering of loopback, link-local, container, and Tailscale interfaces.
- `PeerSecurityContext`: persistent RSA-3072 X.509 identity, SHA-256 certificate fingerprints, explicit trusted-peer pins, TLS 1.3 mutual authentication, and restrictive POSIX permissions.
- `PeerService`: listener lifecycle, outgoing/incoming TLS connections, handshake, connection deduplication, peer status, device names, trust management, and concurrent remote file searching.
- `PeerConnection`: concurrent request/response handling, connection close lifecycle, remote file-list/file-info operations, and cancellable ranged file streaming.
- `transferStatus` request handling and outbound notifications let connected peers receive terminal transfer status updates.
- `PeerError`: stable error codes and messages for the Rust peer runtime.

The Java identity filenames and DER encoding are retained so the Rust implementation can reuse an existing RSA-3072 identity. The Java implementation remains active until the Tauri desktop integration and migration validation are complete.

## Validation

Run all Rust model, protocol, sharing, and peer contract tests with:

```bash
cargo test --manifest-path rust-core/Cargo.toml
```

The GitHub Actions workflow `.github/workflows/rust-core.yml` runs the same command on migration branch pushes and pull requests.

## Remaining migration work

The Rust crate does not replace the Java process yet. Tauri commands/events, native dialogs, desktop settings persistence, LAN discovery announcements, and WebRTC Internet transport remain separate migration slices. The transfer core still needs broader cross-platform and failure/race validation before it can replace the Java desktop runtime.

The Rust transfer core's Linux CI includes transport and finalization fault-injection coverage. Windows/macOS runtime and packaging validation, plus full end-to-end validation through the existing desktop UI, remain outstanding before the Java desktop runtime can be removed.

The Java source remains temporarily because the existing Java transfer and desktop bridge packages still depend on Java peer/model/protocol/sharing classes. Remove those Java packages only after their Rust replacements and integration tests have taken ownership of the behavior.
