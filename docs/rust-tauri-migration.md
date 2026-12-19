# Rust + Tauri migration plan

This branch, rewrite/rust-tauri-desktop, is the migration track based on
feat/auto-lan-file-search. It does not replace or merge into main, and it does
not close PR #33.

## Target architecture

| Layer | Target | Responsibility |
|---|---|---|
| Desktop shell / adapter | Tauri 2 | Window lifecycle, native directory dialogs, capabilities, command/event translation and packaging |
| Frontend | Existing React 19 + TypeScript + Vite | UI and typed application API client; Internet WebRTC is not yet enabled in the Tauri build |
| Native core | Framework-neutral Rust modules | Peer lifecycle, UDP discovery, TLS 1.3, peer protocol, shared catalog, verified single-source LAN download and persistent settings |
| Internet signaling | Existing Cloudflare Worker / optional TURN | SDP, ICE and session coordination only |

Tauri is the desktop shell and Rust bridge, not a replacement for React. Keeping
the current React UI avoids an unnecessary visual rewrite. The frontend will call
typed Tauri commands and listen for Tauri events instead of using Electron
Preload/IPC. The final application must not require Electron, Node.js at runtime
or a separately installed JVM.

## Compatibility requirements

The Rust implementation must preserve the existing user-visible behavior and
security properties:

- LAN TCP listener remains on port 37611; UDP discovery remains on port
  37612 and works across the machine's usable IPv4 broadcast interfaces.
- Discovery messages are untrusted endpoint hints. A TLS 1.3 mutual-authenticated
  connection and explicit SHA-256 certificate pinning remain mandatory.
- File listing remains restricted to direct regular files in a user-approved
  shared directory. Do not follow symbolic links or accept remote filesystem paths.
- File transfers retain bounded chunks/ranges, cancellation, multi-source
  integrity checks, SHA-256 verification and resumable checkpoints.
- Internet file transfer must not depend on WebView WebRTC support. The target is
  a Rust WebRTC transport; the current Tauri bridge explicitly disables Internet
  transfer until that port and its signaling/TURN interoperability tests pass.
- Search results, peer snapshots, transfer snapshots and event names are kept
  compatible until the React-to-Tauri adapter has replaced every Electron bridge
  call. Only then should Electron and Java source trees be removed.

## Migration stages

1. **Tauri shell and Rust Core boundary:** completed as a working bootstrap.
   The application now starts the existing React UI inside Tauri and installs a
   typed compatibility adapter that dispatches supported calls to Rust commands.
2. **Identity and TLS:** ported RSA-3072 identity persistence, SHA-256 fingerprint
   trust, and TLS 1.3 mutual authentication. The on-disk identity and trust file
   names match the Java implementation so the existing fingerprint can be reused.
3. **Peer protocol and LAN catalog:** ported Java protocol-v1 JSON Lines framing,
   TCP peer lifecycle, incoming/outgoing connection handling, safe shared-folder
   listing, search, and discovery-to-authenticated-peer ID verification.
4. **Verified LAN download:** implemented bounded range requests, concurrent
   multi-source scheduling, metadata agreement by size and SHA-256, failover between
   matching peers, cancellation, temporary-file staging, final SHA-256 verification
   and no-overwrite publication. The Tauri bridge queues and cancels downloads
   through Rust commands; Rust Core emits progress and terminal status events.
5. **Transfer parity:** partially completed. Concurrent multi-source ranges,
   download cancellation, durable per-range checkpoints and resume after restart
   are implemented. Upload monitoring/cancellation remain pending.
   The current multi-peer UI call tries candidates sequentially; it is not yet
   the previous concurrent multi-source algorithm.
6. **Internet transport:** still pending. Port WebRTC DataChannel to Rust (including
   ICE/STUN/TURN/DTLS/SCTP), then test against the existing signaling service and
   real networks. Internet file buttons are explicitly gated in the Tauri build.
7. **Legacy removal and packaging:** remove Java/Gradle and Electron only after
   feature parity and manual interoperability tests. Validate Linux first,
   followed by Windows and macOS; each uses a different native WebView/runtime.

## Current implementation in this branch

Implemented in Rust:

- Tauri 2 desktop shell, native directory picker and React compatibility bridge.
- Rust-owned application state and framework-neutral discovery event channel.
- UDP LAN discovery on port 37612 with bounded announcements, source-IP
  selection, self-peer rejection, expiry and maximum peer count.
- Persistent RSA-3072 identity and SHA-256 trust store under
  `~/.p2p-file-sharing`, with owner-only POSIX permissions where supported.
- TLS 1.3-only mutual authentication with exact certificate fingerprint pins.
- TCP peer listener on port 37611; Java protocol-v1 handshake, JSON Lines framing,
  bidirectional peer requests, file listing and search.
- Shared-directory persistence in `~/.p2p-file-sharing/shared-directory.json`
  and device-name preferences in `device-name.json`; settings are atomically
  written with owner-only POSIX permissions where supported. Only canonical
  top-level regular files are exposed; symlinks are rejected.
- Verified LAN downloads using up to eight concurrent 4 MiB ranges, sourced
  from peers advertising identical size and SHA-256 metadata, with per-range
  failover and no-overwrite publication.
- Native download cancellation from the existing React transfer UI, including
  cancellation propagation to active remote range requests.
- Crash-safe LAN download checkpoints with per-range SHA-256 validation,
  partial-file discovery and resume from the existing Transfer Center UI.
- React uses the same `window.p2p` contract in Electron and Tauri; Tauri routes
  implemented operations to the Rust Core.

Not yet at feature parity:

- Upload tracking and upload cancellation.
- Real LAN interoperability, crash/restart resume testing and cross-platform
  packaging still require manual validation.
- Internet WebRTC DataChannel and Rust-owned Internet receive/send storage.
- Cross-platform Windows/macOS build and real LAN/Internet interoperability.
- Removal of Electron, Java, Gradle and Node-only runtime components.

The current Tauri adapter intentionally reports unsupported operations instead
of silently pretending that resume, upload management or Internet transfer work.
Electron + Java remain intact as the reference implementation until the Rust
replacement passes feature and interoperability tests.

## Development

Install Tauri's system prerequisites for the current OS as described in the
official Tauri v2 prerequisites guide. Then install the CLI and start the shell:

    cargo install tauri-cli --version "^2.0.0" --locked
    pnpm install --frozen-lockfile
    pnpm run tauri:dev

Run Rust checks:

    cargo fmt --manifest-path src-tauri/Cargo.toml -- --check
    cargo test --manifest-path src-tauri/Cargo.toml
    cargo clippy --manifest-path src-tauri/Cargo.toml --all-targets --all-features -- -D warnings

Official references:
- https://tauri.app/start/create-project/
- https://v2.tauri.app/develop/calling-rust/
- https://v2.tauri.app/develop/state-management/
