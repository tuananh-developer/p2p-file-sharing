# P2P File Sharing

[![Tauri Migration CI](https://github.com/tuananh-developer/p2p-file-sharing/actions/workflows/rust-tauri.yml/badge.svg?branch=rewrite%2Frust-tauri-desktop)](https://github.com/tuananh-developer/p2p-file-sharing/actions/workflows/rust-tauri.yml)
[![Legacy Java Core CI](https://github.com/tuananh-developer/p2p-file-sharing/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/tuananh-developer/p2p-file-sharing/actions/workflows/ci.yml)

Ứng dụng desktop **chia sẻ tập tin ngang hàng (P2P)**. Trên nhánh migration
`rewrite/rust-tauri-desktop`, desktop runtime mặc định là **Tauri 2 + Rust**,
UI dùng **React 19 + TypeScript + Vite**. Hai thiết bị truyền file trực tiếp
qua LAN hoặc WebRTC; signaling service chỉ hỗ trợ tìm đường kết nối, không
nhận nội dung file.

> **Trạng thái migration:** nhánh này tách biệt với `main`. Electron + Java
> vẫn được giữ bằng các lệnh `legacy:*` để đối chiếu trong giai đoạn kiểm
> chứng tương thích. Không xem migration là release-ready chỉ dựa vào CI;
> hai thiết bị thật và các mạng độc lập vẫn cần được kiểm thử trước khi bỏ
> runtime cũ. Chi tiết: [docs/rust-tauri-migration.md](docs/rust-tauri-migration.md).

## Tính năng

### Truyền file qua LAN

- Tự động phát hiện peer trong cùng mạng IPv4 bằng UDP discovery; vẫn hỗ trợ
  kết nối thủ công bằng IP và cổng khi discovery bị chặn.
- Xác thực peer bằng TLS 1.3 mutual authentication và fingerprint trust hai
  chiều; discovery chỉ cung cấp endpoint, không được xem là xác thực.
- Liệt kê và tìm kiếm file trong thư mục chia sẻ của peer. Chỉ publish file
  thường ở cấp đầu của thư mục; symbolic link và đường dẫn tùy ý không được
  expose.
- Download một nguồn hoặc nhiều nguồn. Các nguồn chỉ được ghép khi metadata
  kích thước và SHA-256 giống nhau; tối đa 16 source peer và 8 range worker
  đồng thời, mỗi range tối đa 4 MiB.
- Có failover cho range lỗi, progress, cancellation và resume sau khi ứng
  dụng hoặc kết nối bị gián đoạn.
- Lưu checkpoint SHA-256 theo từng range; xác minh SHA-256 toàn file trước
  khi publish và không ghi đè file đích đã tồn tại.
- Sender có upload history, tiến độ và khả năng hủy. Multi-range upload chỉ
  được báo hoàn tất sau khi receiver xác minh toàn bộ file và xác nhận.

Peer mặc định dùng **TCP 37611** cho kết nối TLS và **UDP 37612** cho discovery.
Firewall cần cho phép hai cổng này trên mạng LAN tin cậy.

### Truyền file qua Internet

- Native Rust WebRTC tạo/join invite và trao đổi SDP/ICE qua signaling HTTPS.
- Chế độ **Auto** cho phép ICE chọn đường trực tiếp hoặc TURN; **Force TURN
  Relay** yêu cầu TURN và không tự hạ cấp sang direct.
- Mã xác thực an toàn 8 chữ số được tạo từ DTLS SHA-256 fingerprints. Hai bên
  phải xác nhận đúng mã trước khi file transfer được bật.
- File được gửi qua reliable ordered DataChannel bằng chunk nhị phân 16 KiB,
  có giới hạn cửa sổ ACK/checkpoint 1 MiB.
- Receiver lưu partial bền vững, hỗ trợ resume sau khi mất phiên, xác minh
  SHA-256 toàn file và không ghi đè file đích.
- Giới hạn kích thước Internet transfer hiện tại là 50 GiB.

Cloudflare Worker chỉ làm rendezvous/signaling; nó không relay file bytes.
STUN không bảo đảm đi xuyên mọi NAT/firewall. Một số mạng cần TURN server
được cấu hình riêng, ví dụ coturn hoặc nhà cung cấp TURN phù hợp.

## Kiến trúc

```text
┌──────────────────────┐             ┌──────────────────────┐
│      Desktop A       │             │      Desktop B       │
│                      │  TCP/TLS    │                      │
│ React + TypeScript   │◄───────────►│ React + TypeScript   │
│          │           │   LAN P2P   │          │           │
│ Tauri 2 commands     │             │ Tauri 2 commands     │
│          │           │             │          │           │
│ Rust Core            │             │ Rust Core            │
└──────────┬───────────┘             └──────────┬───────────┘
           │                                    │
           └──────── WebRTC DataChannel ────────┘
                 │                       │
                 └── HTTPS signaling ────┘
                       Cloudflare Worker
                 (SDP/ICE only; no file data)
```

| Thành phần | Công nghệ |
|---|---|
| Desktop shell | Tauri 2 |
| Native P2P core | Rust, Tokio |
| LAN transport | UDP discovery, TCP, TLS 1.3 |
| Peer identity | RSA-3072, SHA-256 fingerprint trust |
| Internet transport | Native Rust WebRTC DataChannel |
| Signaling | Cloudflare Workers + Durable Objects |
| Optional relay | TURN service (ví dụ coturn / ExpressTURN) |
| UI | React 19, TypeScript 6, Vite 8 |
| Package manager | pnpm 12.17.0 |

## Yêu cầu môi trường

- Node.js 24 trở lên.
- pnpm 12.17.0.
- Rust stable; crate khai báo Rust tối thiểu 1.85.
- Tauri v2 system prerequisites theo hệ điều hành. Linux cần WebKitGTK 4.1
  và các development libraries; Windows cần MSVC Build Tools và WebView2;
  macOS cần Xcode Command Line Tools. Xem
  [Tauri v2 prerequisites](https://v2.tauri.app/start/prerequisites/).

Java 27 và Gradle chỉ cần khi chạy runtime Electron/Java legacy. Tauri build
mặc định không cần cài JVM.

## Bắt đầu nhanh với Tauri

Cài Tauri CLI và dependency:

```bash
corepack enable
corepack prepare pnpm@12.17.0 --activate
pnpm install --frozen-lockfile
cargo install tauri-cli --version "^2.0.0" --locked
```

Chạy ứng dụng development:

```bash
pnpm run dev
```

Build ứng dụng desktop cho hệ điều hành hiện tại:

```bash
pnpm run build
```

Tạo gói cài đặt Linux `.deb`:

```bash
pnpm run package:linux
```

CI migration build package trên runner native cho Linux `.deb`, Windows NSIS
`.exe` và macOS `.dmg`.

## Kiểm thử

Chạy toàn bộ kiểm tra mặc định:

```bash
pnpm test
```

Các kiểm tra riêng:

```bash
pnpm run typecheck
pnpm run build:renderer
cargo fmt --manifest-path src-tauri/Cargo.toml -- --check
cargo test --manifest-path src-tauri/Cargo.toml
cargo clippy --manifest-path src-tauri/Cargo.toml --all-targets --all-features -- -D warnings
node --test infra/nat-traversal/signaling/server.test.mjs infra/cloudflare-signaling/test/signaling.test.mjs
```

CI kiểm thử renderer, legacy compatibility adapters, signaling services và
Rust core; đồng thời tạo bundle trên cả ba hệ điều hành. CI không thể chứng
minh rằng NAT traversal hoạt động với mọi router/firewall.

## Dữ liệu và bảo mật

- Private key, device identity, trusted fingerprints, shared folder và
  preferences do native Rust core quản lý.
- LAN connections yêu cầu TLS 1.3 hai chiều; fingerprint phải được trust
  rõ ràng. Không có plaintext fallback.
- Invite Internet chứa room bearer secret có thời hạn; chỉ chia sẻ qua kênh
  riêng với đúng người nhận.
- File staging và resume metadata được lưu cục bộ; signaling service không
  nhận file bytes, private key hay local filesystem path.
- Destination được publish theo cơ chế không ghi đè; file hoàn chỉnh chỉ
  được công nhận khi SHA-256 khớp.

## Resume và lịch sử LAN

Partial download được lưu trong thư mục đích dưới dạng
`<filename>.part` cùng manifest `<filename>.part.resume.json`. Backend xác
minh lại các range đã lưu trước khi tiếp tục, rồi kiểm tra metadata nguồn
(tên, kích thước, SHA-256). Chỉ các range còn thiếu mới được tải lại.

- Network/source interruption giữ partial hợp lệ để resume.
- Đóng ứng dụng lưu các range đã xác minh trước khi dừng.
- Explicit cancellation xóa partial và manifest.
- File đích đã tồn tại sẽ không bị ghi đè.

Chi tiết: [docs/resumable-downloads.md](docs/resumable-downloads.md).

## Signaling và TURN

Signaling Worker nằm trong
[infra/cloudflare-signaling](infra/cloudflare-signaling). Hướng dẫn deploy,
cấu hình ExpressTURN hoặc coturn và các giới hạn free-plan nằm trong
[infra/cloudflare-signaling/README.md](infra/cloudflare-signaling/README.md).

Chi tiết luồng Internet, protocol và các tình huống cần kiểm thử xem tại
[docs/internet-connectivity.md](docs/internet-connectivity.md).

## Runtime legacy (chỉ để đối chiếu)

Các lệnh legacy không phải đường build mặc định:

```bash
pnpm run legacy:dev
pnpm run legacy:build
pnpm run legacy:test
pnpm run legacy:package:linux
```

Runtime này cần Java 27 và Gradle distribution. Có thể dựng Java backend bằng:

```bash
./gradlew --no-daemon clean test build installDist
```

Không xóa legacy implementation cho tới khi các test tương thích và kiểm thử
hai thiết bị ghi nhận đủ feature parity. Migration checklist được duy trì tại
[docs/rust-tauri-migration.md](docs/rust-tauri-migration.md).

## Tài liệu kỹ thuật

- [Rust + Tauri migration](docs/rust-tauri-migration.md)
- [LAN resumable downloads](docs/resumable-downloads.md)
- [Internet connectivity](docs/internet-connectivity.md)
- [Cloudflare signaling deployment](infra/cloudflare-signaling/README.md)
- [Self-hosted signaling/TURN deployment](infra/nat-traversal/README.md)
