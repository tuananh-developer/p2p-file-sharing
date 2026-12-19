# Tauri 2 migration foundation

The repository now has a second desktop shell target alongside Electron:

- `src-tauri/`: Tauri 2 application and Rust command handlers.
- `rust-core/`: shared Rust peer, protocol, sharing, and transfer core.
- `src/renderer/`: the existing React + TypeScript UI, reused by both shells.
- `src/renderer/tauriBridge.ts`: maps the existing `window.p2p` contract onto Tauri commands and events.

## Development

Install the Tauri 2 Linux prerequisites (WebKitGTK 4.1, AppIndicator, librsvg, and patchelf), Node 24, pnpm 12.17.0, and the stable Rust toolchain. Install the Tauri CLI once:

```bash
cargo install tauri-cli --version "^2"
pnpm install --frozen-lockfile
pnpm run dev:tauri
```

Build a Linux package with:

```bash
pnpm run build:tauri
```

The Electron scripts and Java JSONL backend remain unchanged. Tauri is an opt-in second shell while the migration proceeds.

## Current command coverage

The Tauri bridge currently supports peer lifecycle and connections, device name, shared-directory selection, file search, TLS trust management, LAN downloads/resume/cancel, upload session history/cancellation, and peer/transfer event forwarding.

The Internet/WebRTC bridge methods intentionally report that the transport is not migrated yet. LAN discovery is also not wired to the Rust shell yet. These remain separate migration slices; the legacy Electron shell remains the functional default until they are ported and validated.
