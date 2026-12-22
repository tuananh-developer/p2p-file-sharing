# Desktop architecture

## Runtime ownership

Tauri 3 with the CEF runtime is the only desktop shell; Linux embeds Chromium instead of relying on the system WebKitGTK. The React renderer runs in the Tauri CEF/Chromium and calls a typed `window.p2p` API. Tauri commands validate inputs and dispatch work to Rust application services and the independent `p2p-core` crate.

```text
React + TypeScript renderer
   ├── UI
   ├── WebRTC signaling / DataChannel
   └── window.p2p
          │ Tauri invoke / events
          ▼
Tauri 3 application process (CEF / Chromium)
   ├── Native commands, dialogs and app-data
   ├── LAN discovery and transfer-history stores
   ├── Internet file handle / receive store
   └── p2p-core Rust crate
          ├── model
          ├── protocol
          ├── sharing
          ├── peer
          └── transfer
```

The old Java child process, Electron Main/Preload, JSON Lines process bridge and Gradle build are not part of this runtime.

## Runtime choice

The app selects `tauri_runtime_cef::Cef` and annotates the actual binary entry point with `cef_entry_point`. This is required because Chromium re-launches the same executable for renderer, GPU, network and utility processes. On Linux the runtime uses GTK 4; the dialog plugin is configured for XDG Desktop Portal with its GTK 3 default backend disabled.

## Rust package boundaries

- `rust-core` is an independent Cargo package named `p2p-core`. It has no Tauri dependency and contains framework-neutral P2P domain and networking logic.
- `src-tauri` is the desktop integration package. It depends on `p2p-core` and provides the native application lifecycle, commands, app-data persistence and native dialogs.
- `src/shared/contracts.ts` contains only TypeScript data shapes shared by the renderer and bridge; it is not a backend implementation.
- `src/renderer` owns UI and browser APIs supplied by CEF/Chromium, including WebRTC negotiation and DataChannel.

## LAN data path

1. The renderer requests a native peer operation through `window.p2p`.
2. Tauri dispatches the command to the Rust app adapter.
3. Rust peer services establish TCP and TLS 1.3 mutual authentication.
4. The peer protocol exchanges JSON frames over the encrypted TCP stream.
5. The Rust transfer manager schedules ranges, validates source compatibility, retries alternate matching peers and verifies final SHA-256 before publishing the file.
6. Rust stores transfer snapshots and resume metadata in the app data or selected destination directory.

TCP peer traffic does not pass through the WebView. The renderer receives progress and state changes through the `p2p:event` event.

## Internet data path

The renderer uses WebRTC signaling and an ordered DataChannel inside the Tauri CEF/Chromium renderer. The signaling service carries room metadata, SDP and ICE messages only; it never receives file bytes. Both peers compare the safety code derived from DTLS certificate fingerprints before enabling file transfer.

The renderer asks Rust to open a file inside the configured shared directory. Rust returns a bounded file handle and exposes chunk reads. For incoming files, Rust writes chunks to restricted staging storage, persists checkpoints, validates the complete SHA-256 and publishes without overwriting an existing destination.

WebRTC itself remains renderer-side because the current transport uses Chromium's browser WebRTC APIs. This does not reintroduce Java or Electron.

On transient ICE loss, the renderer attempts an ICE restart and recreates the ordered DataChannel if required. Before the sender resumes, both peers synchronize against the receiver's durable byte offset so retransmitted or stale chunks cannot shift the file stream. Transfer cards show live throughput and ETA based on acknowledged sender bytes or receiver-written bytes; the same path is used for Direct ICE and TURN relay.

## Security boundaries

- Renderer code has no arbitrary filesystem or process access.
- Native filesystem operations are exposed only through explicit Tauri commands.
- Shared-file handles are scoped and bounded; path traversal and symlinks are rejected.
- LAN connections require TLS 1.3 mutual certificate authentication and explicit fingerprint trust.
- Internet transfers use WebRTC DTLS encryption and an out-of-band safety-code check.
- Transfer publication is collision-safe and never overwrites an existing destination.

## Shutdown and recovery

On application exit, Rust suspends active Internet receives, closes shared-file handles, stops transfer workers, discovery and the peer listener, and flushes transfer/upload history. On restart, active download snapshots recover as `PAUSED`; active upload snapshots recover as `INTERRUPTED`. The UI can scan remembered destination folders and resume using the folder associated with the partial file.
