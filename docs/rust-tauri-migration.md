# Rust + Tauri migration

This is the migration branch `rewrite/rust-tauri-desktop`, based on
`feat/auto-lan-file-search`. It is deliberately isolated from `main`.
PR #33 remains open and is not merged by this work.

## Target architecture

| Layer | Implementation | Responsibility |
|---|---|---|
| Desktop shell | Tauri 2 | Window lifecycle, native dialogs, permissions, command/event bridge and packaging |
| UI | Existing React 19 + TypeScript + Vite | Reuses the existing desktop UI |
| Native runtime | Rust | LAN discovery, peer protocol, identity, TLS, shared files, uploads/downloads and native WebRTC |
| Internet rendezvous | Existing Cloudflare Worker + optional TURN | Short-lived room creation, SDP/ICE messages and TURN credentials; file bytes never go through signaling |

The intended runtime does not need Electron or a separately installed JVM.
The default `dev`, `build`, `test` and Linux packaging scripts now target
Tauri/Rust. Electron + Java remain available only through explicit
`legacy:*` scripts as a temporary behavior reference until cross-device
interoperability gates pass.

## Implemented in the Rust/Tauri branch

### Desktop and LAN

- Tauri 2 hosts the React renderer and exposes the `window.p2p` compatibility
  API through Tauri commands and events.
- Rust owns application and peer state.
- UDP discovery listens on port 37612. TCP peer connections use port 37611.
- Peer identity uses persistent RSA-3072 keys and SHA-256 fingerprints.
  LAN connections require TLS 1.3 mutual authentication and exact fingerprint
  trust; discovery announcements are treated only as endpoint hints.
- The Rust peer protocol is compatible with the existing Java protocol-v1
  JSON Lines framing.
- Shared-file listing is restricted to safe top-level regular files. Symlinks
  and remote filesystem paths are not exposed.
- Device name, shared folder and trust state are persisted by the native core.

### LAN transfers

- Native LAN downloads support up to eight concurrent 4 MiB ranges across
  peers advertising the same size and SHA-256.
- Failed ranges can move to another matching peer.
- Download cancellation is wired from the existing transfer UI into Rust and
  propagates to remote active range requests.
- Resumable LAN downloads keep verified per-range checkpoints and can restore
  partial transfers after restart.
- Incoming upload tracking, progress events and cancellation are implemented
  in the Rust peer service and exposed to the UI. Multi-range uploads remain
  active across idle gaps and are marked complete only after the receiver
  verifies the assembled file and confirms completion.
- Completed files are hash-verified and published without overwriting an
  existing destination.

### Internet transfers

- The Tauri build uses the Rust WebRTC implementation; it does not require
  WebRTC support from the WebView.
- Rust talks to the existing signaling Worker for short-lived invite creation,
  invite joining, SDP/ICE exchange and TURN REST credentials. The invite window
  remains short; after both peers join, authenticated polling renews the active
  rendezvous lease so large file transfers are not cut off by invite expiry.
- The creator can request ICE policy `all` or `relay`; the policy is carried
  in the invite so both peers use the same route policy.
- DTLS fingerprints are converted into a short safety code. Each side must
  confirm the matching code before file operations are enabled.
- Files are sent over a reliable ordered WebRTC DataChannel. The native
  protocol uses 16 KiB chunks and a bounded 1 MiB acknowledgement/checkpoint
  window.
- The receiver validates offer metadata, file names, chunk offsets and lengths,
  persists partial data, verifies the final SHA-256, and avoids overwriting a
  destination.
- Interrupted incoming downloads are suspended at a durable checkpoint and
  can be resumed with the same stable transfer identity.
- The renderer uses a native Tauri session adapter; the old browser-based
  WebRTC implementation remains available to Electron during the migration.

## Validation status and remaining gates

The implementation is not declared release-ready until all of these gates pass:

1. TypeScript typecheck and production renderer build.
2. Rust formatting, unit tests and Clippy with warnings denied.
3. Tauri Linux, Windows and macOS bundle generation with the committed source icon.
4. Two-device LAN testing: discovery, trust prompt, multi-source download,
   upload progress/cancel, interrupted resume and no-overwrite behavior.
6. Internet testing across independent networks in both Auto and relay-only
   modes, including wrong safety code, transfer cancellation, hash mismatch,
   session loss and resume after restart.
7. A final audit of the compatibility adapter so no required Electron API is
   left unsupported by the Tauri path.

A green CI run cannot prove NAT traversal through every router or firewall.
Direct ICE and TURN must be validated against a deployed signaling/TURN service
and real devices on independent networks. That validation is a release gate,
not something inferred from a successful compile.

Electron and Java will not be deleted until the Tauri branch has reached
feature parity and the manual interoperability tests above have been recorded.

## Development

Install the OS prerequisites from the official
[Tauri v2 prerequisites](https://v2.tauri.app/start/prerequisites/), then:

```bash
pnpm install --frozen-lockfile
cargo install tauri-cli --version "^2.0.0" --locked
pnpm run dev
```

Build the native desktop app for the current OS:

```bash
pnpm run build
```

Build the Linux `.deb` package:

```bash
pnpm run package:linux
```

The CI matrix builds Linux `.deb`, Windows NSIS `.exe` and macOS `.dmg`
artifacts on native GitHub-hosted runners.

Run Rust checks:

```bash
cargo fmt --manifest-path src-tauri/Cargo.toml -- --check
cargo test --manifest-path src-tauri/Cargo.toml
cargo clippy --manifest-path src-tauri/Cargo.toml --all-targets --all-features -- -D warnings
```

The build hook creates the platform icon set from
`src-tauri/icons/app-icon.svg` before packaging.
