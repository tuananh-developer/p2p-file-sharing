# Rust + Tauri 3 + CEF migration

The desktop runtime on this branch is Tauri 3 + CEF + Rust. The legacy Java backend, Electron Main/Preload runtime, Gradle build and JSON Lines child-process bridge have been removed. React + TypeScript remains the UI layer.

## Runtime layout

- `rust-core/`: independent Cargo package `p2p-core` for domain models, TCP protocol, sharing, TLS-authenticated peers and LAN transfers.
- `src-tauri/`: Tauri 3 desktop package using CEF/Chromium. It owns native commands, LAN discovery, settings, transfer history, download-directory history and safe Internet file storage.
- `src/renderer/`: React + TypeScript UI and WebRTC browser transport.
- `src/shared/contracts.ts`: renderer-facing API and event contracts.
- `src/renderer/tauriBridge.ts`: maps the typed `window.p2p` API to Tauri commands and `p2p:event`.

No Java process is spawned. All former Java P2P model, protocol, sharing, peer and transfer responsibilities have Rust implementations in `rust-core`; desktop-specific operating-system integration is in `src-tauri`.

## Implemented

- Domain models preserve the existing wire-format field names, enum values, UUID representation and default semantics.
- TCP newline-delimited JSON framing preserves protocol-v1 behavior, validates frame sizes and handles EOF/partial frames.
- Shared-directory access validates paths, rejects traversal/symlinks, computes SHA-256 and supports bounded range reads.
- Peer lifecycle, IPv4 interface discovery, TLS 1.3 mutual certificate authentication and fingerprint trust are implemented in Rust.
- LAN transfer orchestration supports range scheduling, multiple compatible sources, failover, cancellation, pause/resume, integrity checks and transfer history.
- Tauri commands expose peer lifecycle, discovery, sharing, search, TLS trust, LAN transfer, upload history and Internet file operations.
- The Rust app persists settings, upload/download history and recent download directories. Interrupted downloads recover as `PAUSED`; active uploads recover as `INTERRUPTED`.
- The bridge contract test audits every renderer command against its Rust implementation and `tauri::generate_handler!` registration.
- Internet file reads/writes use Rust-owned handles, bounded chunk I/O, persistent receive checkpoints, SHA-256 validation and collision-safe publication.

## Runtime boundary

The WebRTC peer connection, ICE negotiation, signaling client and DataChannel remain in `src/renderer/internetPeer.ts`, using Chromium's browser WebRTC APIs through the Tauri 3 CEF runtime. Rust owns file access, receive staging and durable checkpoints. This is not a Java dependency; it is the renderer's browser-networking layer.

## Parity status

| Area | Implementation | Verification still needed |
| --- | --- | --- |
| Model / protocol | Rust modules and wire-contract tests | Compare behavior against representative legacy fixtures |
| Sharing | Rust filesystem service and range reads | Real filesystem edge cases and symlink/path tests |
| Peer / TLS | Rust peer service and mutual trust | Two-device TLS trust/reconnect tests |
| LAN discovery | Rust IPv4 UDP discovery | Fedora/Ubuntu interface, VPN, subnet and firewall tests |
| LAN transfer | Rust transfer manager, ranges, multi-source, resume | Two-device loss/restart/cancel tests |
| Upload/download history | Persistent Rust stores | Restart recovery in packaged app |
| Tauri bridge | All public calls mapped to native commands | Run UI flows against actual desktop process |
| Internet transfer | Renderer WebRTC + Rust file adapter | CEF/Chromium Direct ICE and TURN relay tests |
| Packaging | Tauri Linux targets configured | Install and launch DEB/AppImage/RPM on target distros |

Source-level command parity and unit tests do not prove end-to-end behavior. Runtime validation on Linux remains necessary.

## Tauri 3 CEF runtime

- Pinned to `tauri` `3.0.0-alpha.7`, `tauri-build` `3.0.0-alpha.5`, `tauri-runtime-cef` `3.0.0-alpha.8`, and dialog plugin `3.0.0-alpha.0` so Linux uses bundled Chromium rather than WebKitGTK.
- The binary entry point uses `#[tauri_runtime_cef::cef_entry_point]` so Chromium renderer/GPU/network helper processes are dispatched before Tauri initializes.
- `tauri-plugin-dialog` is pinned to its Tauri 3 alpha and uses `xdg-portal` with default GTK 3 features disabled; CEF's Linux runtime uses GTK 4.
- The first build downloads the CEF distribution (about 1 GB) into `~/.cache/tauri-cef`; generated packages include Chromium and are substantially larger.
- WebRTC functionality is not considered fixed until `RTCPeerConnection`, ICE candidate gathering, DataChannel messaging and a real file transfer pass on both Fedora and the Ubuntu VM.

## Development on Linux

Install Node.js 24+, pnpm 12.17.0, Rust 1.95+, Tauri CLI 3.0 alpha and the Tauri Linux dependencies (GTK 4, `xdg-desktop-portal` plus a desktop portal backend, libxdo, OpenSSL, NSS/NSPR, CUPS, GBM, ALSA, xkbcommon-x11, librsvg and patchelf).

```bash
cargo install tauri-cli --version "^3.0.0-alpha" --locked --force
pnpm install --frozen-lockfile
pnpm dev
```

## Verification

```bash
pnpm run typecheck
pnpm run build:renderer
pnpm test
cargo test --manifest-path rust-core/Cargo.toml
cargo test --manifest-path src-tauri/Cargo.toml
cargo tauri build --bundles deb
```

A successful CI run is not a substitute for two-device LAN testing or WebRTC validation in the packaged Tauri CEF/Chromium.
