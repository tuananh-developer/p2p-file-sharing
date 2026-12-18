# Rust + Tauri migration plan

This branch, rewrite/rust-tauri-desktop, is the migration track based on
feat/auto-lan-file-search. It does not replace or merge into main, and it does
not close PR #33.

## Target architecture

| Layer | Target | Responsibility |
|---|---|---|
| Desktop shell | Tauri 2 | Window lifecycle, native dialogs, permissions and packaging |
| Frontend | Existing React 19 + TypeScript + Vite | UI, search experience, WebRTC peer session and DataChannel |
| Native core | Rust | Peer lifecycle, UDP discovery, TLS 1.3, peer protocol, catalog, LAN transfer, resume and local persistence |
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
- Internet WebRTC remains browser-native initially. The file open/read/receive
  operations currently backed by Electron Main must move to safe Rust commands.
- Search results, peer snapshots, transfer snapshots and event names are kept
  compatible until the React-to-Tauri adapter has replaced every Electron bridge
  call. Only then should Electron and Java source trees be removed.

## Migration stages

1. **Tauri shell and native discovery:** establish the Tauri 2 project, Rust
   state/command boundary, native dialog plugin and a Rust UDP discovery service.
2. **Identity and TLS:** port RSA identity persistence, certificate fingerprints,
   mutual TLS 1.3 and bilateral trust. Add interoperability tests against the
   existing Java implementation before changing the LAN transport.
3. **Peer protocol and catalog:** port framing, request/response validation,
   shared-directory safety and parallel peer file search. Keep the wire protocol
   compatible where practical.
4. **Transfer engine:** port ranged transfers, multi-source scheduling,
   cancellation, upload monitoring, resume manifests and final SHA-256 checks.
5. **Tauri frontend adapter:** replace window.p2p Preload calls with typed
   invoke commands and Tauri events. Use Tauri channels or bounded chunk
   commands for data streams; do not push file bytes through high-volume global
   JSON events.
6. **Remove legacy runtime:** delete Java/Gradle, Electron Main/Preload and
   Node-only stores only after feature parity, tests and manual LAN/Internet
   transfer checks pass.
7. **Packaging:** build and test Linux first, then validate Windows and macOS
   separately. Tauri's WebView runtime and native dependencies differ by OS.

## Current implementation in this branch

- Tauri 2 bootstrap and capability boundary.
- Rust PeerDiscoveryService with directed IPv4 broadcast, bounded/validated
  announcements, self-peer rejection, source-IP selection, peer expiry and
  Tauri events.
- Rust shared-directory catalog with canonical paths, top-level regular-file
  listing, symlink exclusion, safe-name validation and preservation of the last
  valid directory after a failed selection.
- Unit tests for discovery announcement validation and shared-directory safety.

This is migration scaffolding, not feature parity yet. The existing Electron +
Java implementation remains intact in this branch as the reference until each
Rust subsystem replaces it and passes its own tests.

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
