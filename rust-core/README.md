# Rust Core — Migration Foundation

This crate is the first Rust migration slice for the existing Java P2P LAN core.

## Current scope

The `model` module ports Java's transport-facing records and enums:

- Connection lifecycle: `ConnectionDirection`, `ConnectionStatus`, `PeerStatus`
- Peer snapshots: `NetworkAddressSnapshot`, `PeerSnapshot`, `RemotePeerSnapshot`
- File catalog/search: `SharedDirectorySnapshot`, `SharedFileSnapshot`, `RemoteFileSearchResult`, `FileSearchError`, `FileSearchResponse`
- Security metadata: `SecuritySnapshot`
- Download lifecycle: `DownloadAccepted`, `ResumableDownloadSnapshot`, `TransferSnapshot`, `TransferStatus`

JSON field names use camelCase, enum values remain uppercase, UUIDs serialize as strings, and nullable Java fields remain explicit JSON nulls. Java `long` values are represented as signed 64-bit integers.

## Validation

Run the model compatibility tests with:

```bash
cargo test --manifest-path rust-core/Cargo.toml
```

## Migration boundary

This crate does not replace the Java process yet. The JSON Lines bridge, TCP/TLS listener, peer protocol, file catalog, ranged transfer scheduler, resumable-download persistence, and Electron process launcher remain unchanged until their own migration slices are implemented and verified.
