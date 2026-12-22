# P2P File Sharing

[![Rust Core CI](https://github.com/tuananh-developer/p2p-file-sharing/actions/workflows/rust-core.yml/badge.svg?branch=main)](https://github.com/tuananh-developer/p2p-file-sharing/actions/workflows/rust-core.yml)
[![Tauri Shell CI](https://github.com/tuananh-developer/p2p-file-sharing/actions/workflows/tauri-shell.yml/badge.svg?branch=main)](https://github.com/tuananh-developer/p2p-file-sharing/actions/workflows/tauri-shell.yml)

Ứng dụng desktop chia sẻ tập tin ngang hàng (P2P). Desktop runtime dùng **Tauri 3 + CEF + Rust**; giao diện dùng **React + TypeScript**. Java backend, Electron runtime và Gradle build đã được loại khỏi ứng dụng.

Ứng dụng không lưu trữ nội dung file trên máy chủ trung tâm. Với LAN, các peer truyền file trực tiếp qua TCP/TLS 1.3. Với Internet, signaling chỉ hỗ trợ thiết lập phiên WebRTC; file được truyền trực tiếp qua DataChannel hoặc TURN relay khi topology mạng yêu cầu.

## Tính năng

### LAN — Rust P2P Core

- Phát hiện peer trong LAN bằng IPv4 UDP discovery.
- Kết nối thủ công bằng IP/port khi discovery bị firewall hoặc router chặn.
- TLS 1.3 mutual certificate authentication và xác thực fingerprint hai chiều.
- Liệt kê, tìm kiếm file trong thư mục chia sẻ của peer.
- Download một nguồn hoặc nhiều nguồn; chỉ ghép dữ liệu từ peer có cùng kích thước và SHA-256.
- Range transfer, progress, upload cancellation, download cancellation, pause/resume.
- Hiển thị tốc độ truyền và ETA theo tiến độ tải lên/tải xuống thực tế.
- Lưu lịch sử truyền file và phục hồi các download đang dở sau khi khởi động lại.
- Chặn traversal/symlink, không ghi đè file đích và xác minh SHA-256 trước khi publish.

### Internet — WebRTC

- Tạo/join invite room có thời hạn qua HTTPS signaling.
- Hỗ trợ ICE Auto và Force TURN Relay.
- Hiển thị candidate route Direct ICE hoặc TURN relay.
- WebRTC DataChannel truyền file theo chunk có ACK và backpressure.
- Tự ICE-restart, tạo lại DataChannel và đồng bộ offset nhận để tiếp tục file khi kết nối bị gián đoạn tạm thời.
- Hiển thị tốc độ và ETA trong phiên Internet; cùng cơ chế đo cho Direct ICE và TURN relay.
- Xác minh safety code từ DTLS fingerprints trước khi bật truyền file.
- Rust quản lý file handle, ghi nhận checkpoint nhận file, xác minh SHA-256 và publish an toàn.
- WebRTC API và signaling client vẫn chạy trong React renderer/Chromium; không còn phụ thuộc Java hoặc Electron.

## Kiến trúc

```text
React + TypeScript (Tauri CEF / Chromium)
  ├── UI và WebRTC signaling/DataChannel
  └── window.p2p
        │ Tauri invoke / events
        ▼
Tauri 3 desktop process (CEF / Chromium)
  ├── src-tauri: native commands, discovery, settings, history, file adapter
  └── rust-core (p2p-core)
        ├── model
        ├── protocol
        ├── sharing
        ├── peer
        └── transfer
              │ TCP + TLS 1.3
              ▼
        Remote Rust P2P Core
```

### Cấu trúc repository

```text
rust-core/
  src/
    model/
    protocol/
    sharing/
    peer/
    transfer/
  tests/

src-tauri/
  src/
    main.rs
    discovery.rs
    internet_files.rs
    transfer_history.rs
    upload_history.rs
    download_directories.rs

src/renderer/
  App.tsx
  tauriBridge.ts
  internetPeer.ts
  styles.css

src/shared/
  contracts.ts
```

- `rust-core` là Cargo package độc lập `p2p-core`, chứa domain model và P2P core.
- `src-tauri` là package desktop, sử dụng `rust-core` qua path dependency.
- `src/renderer` đảm nhiệm UI và WebRTC browser APIs.
- `src/shared/contracts.ts` định nghĩa hợp đồng TypeScript giữa renderer và Tauri bridge.

## Yêu cầu

- Node.js 24 trở lên.
- pnpm 12.17.0.
- Rust 1.95 trở lên (edition 2024).
- Tauri CLI 3.0 alpha.
- Linux: GTK 4, XDG Desktop Portal, libxdo, OpenSSL, NSS/NSPR, CUPS, GBM, ALSA, xkbcommon-x11, librsvg và patchelf.

**Không cần JDK, JVM, Gradle hoặc Electron.**

## Chạy trên Linux

Tauri 3 CEF đóng gói Chromium cùng ứng dụng. Lần build đầu tải khoảng 1 GB CEF vào `~/.cache/tauri-cef`; bundle lớn hơn runtime dùng WebKitGTK và cần GTK 4 cùng dịch vụ XDG Desktop Portal (`xdg-desktop-portal` và backend phù hợp desktop). Trên Linux, plugin dialog dùng `xdg-portal` để không nạp GTK 3 vào cùng tiến trình GTK 4.

Cài Tauri CLI:

```bash
cargo install tauri-cli --version "^3.0.0-alpha" --locked
```

Cài frontend dependencies:

```bash
corepack enable
corepack prepare pnpm@12.17.0 --activate
pnpm install --frozen-lockfile
```

Chạy ứng dụng desktop:

```bash
pnpm dev
```

## Build và kiểm thử

```bash
# TypeScript renderer
pnpm run typecheck
pnpm run build:renderer

# Rust core contract, protocol, peer, sharing và transfer tests
cargo test --manifest-path rust-core/Cargo.toml

# Tauri native commands, file stores và bridge contract
cargo test --manifest-path src-tauri/Cargo.toml
pnpm test

# Build desktop bundles
pnpm run build:tauri
```

Linux bundle targets được cấu hình trong `src-tauri/tauri.conf.json` (AppImage, DEB và RPM). CI build DEB trên Ubuntu.

## Kiểm thử P2P thực tế

Cần ít nhất hai thiết bị để kiểm tra đầy đủ:

1. Peer discovery và kết nối TCP.
2. Trust fingerprint TLS hai chiều.
3. Liệt kê, tìm kiếm và tải file qua LAN.
4. Multi-source, progress, cancel, pause/resume.
5. Khởi động lại ứng dụng và phục hồi transfer history.
6. Internet signaling, WebRTC DataChannel, Direct ICE và TURN relay trong Tauri CEF / Chromium.
7. File rỗng, file lớn, tên Unicode, file trùng tên, mất mạng và thư mục đích không còn truy cập được.

CI/unit tests không thay thế kiểm thử hai thiết bị và WebRTC trên CEF/Chromium. Trạng thái kiểm thử chi tiết nằm trong [docs/tauri-migration.md](docs/tauri-migration.md).

## Signaling và TURN

- Cloudflare signaling: [infra/cloudflare-signaling](infra/cloudflare-signaling).
- Self-hosted signaling/TURN: [infra/nat-traversal](infra/nat-traversal).
- Cấu hình signaling có thể override bằng `VITE_SIGNALING_URL`.
- Nếu dùng URL signaling khác, cập nhật CSP `connect-src` trong `src-tauri/tauri.conf.json`.

## Tài liệu

- [Tauri/Rust migration và parity checklist](docs/tauri-migration.md)
- [Desktop architecture](docs/desktop-architecture.md)
- [TCP protocol](docs/protocol.md)
- [Internet connectivity](docs/internet-connectivity.md)
- [LAN resumable downloads](docs/resumable-downloads.md)
- [Cloudflare signaling deployment](infra/cloudflare-signaling/README.md)
- [Self-hosted signaling/TURN deployment](infra/nat-traversal/README.md)
