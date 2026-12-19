## Unreleased — Rust + Tauri 2 migration

- Java P2P backend and Electron desktop runtime removed; Tauri 2 is the only desktop shell.
- Ported the model, protocol, sharing, peer, TLS and LAN transfer core into the independent Rust `p2p-core` package.
- Added Rust/Tauri native commands, LAN discovery, persistent transfer/upload history, resumable destination tracking and safe Internet file operations.
- Retained React + TypeScript for the UI and browser WebRTC signaling/DataChannel; no JDK/JVM or Gradle build is required.

# Changelog

Các thay đổi đáng chú ý của dự án được ghi lại tại đây.

## [1.0.0] - 2026-12-12

Bản stable đầu tiên, chốt luồng chia sẻ file desktop qua LAN và bổ sung đường truyền WebRTC cho Internet.

### Added
- Electron + React desktop application tích hợp Java P2P Core qua JSON Lines bridge.
- Peer connection qua TCP/TLS 1.3 với mutual certificate authentication và SHA-256 fingerprint trust.
- Chia sẻ file, tìm kiếm peer catalog, single-source và multi-source ranged downloads.
- LAN transfer theo range 4 MiB, tối đa 8 range song song, retry từ nguồn có cùng metadata.
- Per-range SHA-256 checkpoints, tự khôi phục partial download và Continue sau khi restart.
- Ghi nhớ thư mục tải gần đây, thư mục chia sẻ và tên thiết bị.
- Download history, outgoing upload monitoring và Stop upload từ sender.
- WebRTC DataChannel, signaling room, xác minh mã an toàn DTLS và durable Internet receive checkpoints.
- Kiểm tra SHA-256 toàn bộ file trước khi đánh dấu hoàn thành.

### Security
- TLS 1.3 mutual authentication cho LAN peer transport.
- RSA-3072 local peer identities và persistent explicit fingerprint trust.
- Allowlisted Electron preload/IPC boundary; không expose arbitrary filesystem/process access cho Renderer.
- Signaling không nhận file bytes hoặc private key material.

### Validation
- Java Core CI và P2P Desktop CI đã pass trên commit phát hành sau khi cập nhật phiên bản.
- Kiểm thử LAN thủ công giữa Fedora host và Ubuntu VM.

### Known limitations
- LAN shared directory chỉ publish file ở cấp đầu.
- Không có automatic peer discovery.
- Desktop package yêu cầu Java 27 cài trên máy và hiện build Linux target `dir`, chưa phải installer.
- Internet transfer cần public HTTPS signaling; restrictive NAT cần TURN. Cross-network/TURN validation cần deployment thực tế.

