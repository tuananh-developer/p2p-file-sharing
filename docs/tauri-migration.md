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
- Persistent outgoing-upload history, progress updates, cancellation, and restart recovery as `INTERRUPTED`.
- Rust Internet file handles and receive staging: bounded chunk reads/writes, checkpoint persistence, SHA-256 validation, and collision-safe publication.
- Renderer-side signaling and WebRTC DataChannel remain in src/renderer/internetPeer.ts; file access and receive persistence use the Rust adapter through window.p2p.internet.
- Peer, discovery, upload, transfer status/progress, and activity events are forwarded through p2p:event.
- Device name and shared-directory settings are persisted in Tauri app data. Transfer history is persisted and active download snapshots recover as PAUSED on app restart.

## Runtime parity audit

The renderer-facing `window.p2p` contract is shared with the legacy Electron preload. The Tauri bridge maps all 37 native command invocations to Rust commands, and the bridge test checks that each invoked command is both implemented with `#[tauri::command]` and registered in `tauri::generate_handler!`. The resumable-download flow preserves Electron's default prompting behavior: it checks saved download folders first, asks for one only when no saved destination exists, and resumes from the folder associated with the partial file.

| Capability | Tauri/Rust implementation | Parity status |
| --- | --- | --- |
| Backend status | Reports the in-process Rust runtime; the UI checks status instead of restarting a child process | Adapted to in-process runtime |
| Peer lifecycle and connections | Rust `PeerService` commands | Code path present; two-device validation pending |
| LAN discovery | Rust IPv4 UDP discovery on active interfaces | Code path present; subnet/VPN/firewall validation pending |
| Shared folders and file search | Rust sharing and peer commands | Code path present; two-device validation pending |
| TLS trust | Rust TLS 1.3 fingerprint/trust commands | Code path present; trust/reconnect validation pending |
| LAN transfers | Rust transfer manager, multi-source, cancel/resume, history | Code path present; fault/restart validation pending |
| Upload history | Rust upload-history store persists status/progress and recovers active uploads as `INTERRUPTED` | Code path and unit tests present; restart validation pending |
| Download locations | Rust persists the 12 most recent destination folders, scans saved locations for resumable downloads, and resumes from the discovered destination | Code path and unit/bridge tests present; restart validation pending |
| Internet transfers | Renderer WebRTC signaling/DataChannel with Rust file storage/checkpoint adapter | Not a full Rust transport port; WebKitGTK runtime validation pending |
| Desktop packaging | Tauri Linux bundle targets configured | Linux native build and Windows/macOS packaging validation pending |

This audit proves command wiring at source level, not behavioral equivalence. The final parity gate remains a real application run across at least two devices, plus WebRTC tests in the packaged Tauri WebView. Electron and Java must remain available until those checks pass.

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
