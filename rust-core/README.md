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
- `PeerProtocol`: protocol-v1 handshake, accepted/rejected handshake, connection close, request/response, file chunk/end, and cancellation frames.
- `HandshakeInfo`: parsed remote peer identity, listening port, and backward-compatible default device name.
- `ProtocolError`: stable error code and message equivalent to Java `ProtocolException`.

The frame names, JSON field names, protocol version, error codes, device-name rules, and default payload/error messages are preserved. The framing API is asynchronous and uses Tokio so it can be integrated directly with the Tauri/Rust runtime.

## Validation

Run all Rust model and protocol contract tests with:

```bash
cargo test --manifest-path rust-core/Cargo.toml
`

The GitHub Actions workflow `.github/workflows/rust-core.yml` runs the same command on migration branch pushes and pull requests.

## Remaining migration work

The Rust crate does not replace the Java process yet. The TCP/TLS peer lifecycle, certificate identity/trust store, shared-directory filesystem operations, peer request dispatcher, upload/download scheduler, multi-source ranged transfer, durable resume manifests, LAN discovery, Tauri commands/events, native dialogs, and WebRTC Internet transport are not included in these first two slices.

The Java source remains temporarily because the existing Java peer and transfer packages still depend on Java model/protocol classes. Remove those Java packages only after their Rust replacements and integration tests have taken ownership of the behavior.
