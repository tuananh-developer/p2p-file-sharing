# Tauri 2 migration

Tauri is an opt-in desktop shell that reuses the existing React + TypeScript renderer while replacing Electron Main and the Java backend with a native Rust application.

## Runtime layout

- src-tauri/: Tauri 2 application, native commands, LAN discovery, settings, transfer history, and Internet file storage.
- rust-core/: shared Rust peer, protocol, sharing, and transfer implementation.
- src/renderer/: shared React + TypeScript UI.
- src/renderer/tauriBridge.ts: adapts the existing window.p2p contract to Tauri commands and p2p:event.

The Tauri runtime reports runtime=TAURI_IN_PROCESS. Rust Core is embedded in the app process; it does not spawn or restart a separate Java backend process.

## Implemented in this branch

- Peer start/stop, manual connect/disconnect, peer status, and connected-peer listing.
- IPv4 UDP LAN announcements and peer discovery on active non-loopback interfaces.
- Shared-directory selection and local/remote file listing/search.
- TLS 1.3 trust/fingerprint commands.
- LAN download, multi-source download, cancellation, resume, and resumable-file scanning.
- Upload history and outgoing-upload cancellation.
- Rust Internet file handles and receive staging: bounded chunk reads/writes, checkpoint persistence, SHA-256 validation, and collision-safe publication.
- Renderer-side signaling and WebRTC DataChannel remain in src/renderer/internetPeer.ts; file access and receive persistence use the Rust adapter through window.p2p.internet.
- Peer, discovery, upload, transfer status/progress, and activity events are forwarded through p2p:event.
- Device name and shared-directory settings are persisted in Tauri app data. Transfer history is persisted and active download snapshots recover as PAUSED on app restart.

## Development on Linux

Install Node.js 24+, pnpm 12.17.0, stable Rust, and the Tauri Linux dependencies (WebKitGTK 4.1, AppIndicator, librsvg, and patchelf). Then run:

    cargo install tauri-cli --version ^2
    pnpm install --frozen-lockfile
    pnpm run dev:tauri

Validate renderer and native app:

    pnpm run typecheck
    pnpm run build:renderer
    pnpm run test:tauri-bridge
    cargo test --manifest-path src-tauri/Cargo.toml
    pnpm run build:tauri

## Still required before Tauri can replace Electron/Java

- Run the Tauri app on Fedora and Ubuntu and validate the full UI flow with two devices: discovery, TLS trust, search, single/multi-source download, upload progress/cancel, pause/resume, and restart recovery.
- Validate WebRTC signaling and DataChannel in the actual Tauri WebKitGTK/WebView runtime, including Direct ICE and TURN relay.
- Validate Windows and macOS builds, native dialogs, discovery, multi-interface/VPN behavior, firewall behavior, and packaging.
- Complete app-level parity checks before removing Electron Main/Preload and the Java backend.

CI success is not a substitute for two-device and WebRTC runtime checks. The packaged CSP allows the default signaling endpoint; when using a different VITE_SIGNALING_URL, update connect-src in src-tauri/tauri.conf.json.
