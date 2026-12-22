## Unreleased — Rust + Tauri 3 CEF migration

- Replaced the Java/Electron desktop runtime and JSON Lines child-process bridge with a Tauri 3 + CEF desktop shell backed by Rust.
- Ported domain models, protocol, sharing, peer networking, TLS identity/trust and LAN transfer orchestration into the independent Rust `p2p-core` package.
- Added native Tauri commands, automatic IPv4 LAN peer discovery, persistent transfer/upload history, resumable LAN downloads and safe Internet receive operations.
- Kept React + TypeScript for the UI and Chromium WebRTC signaling/DataChannel; JDK/JVM, Gradle and Electron are no longer runtime requirements.
- Added automatic WebRTC ICE restart, DataChannel recovery and receiver-offset synchronization so interrupted Internet transfers can continue without re-sending already accepted bytes.
- Added live transfer speed and ETA to LAN and Internet transfer views, including both Direct ICE and TURN relay sessions.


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

