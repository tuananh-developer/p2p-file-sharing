# P2P File Sharing

[![Java Core CI](https://github.com/tuananh-developer/p2p-file-sharing/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/tuananh-developer/p2p-file-sharing/actions/workflows/ci.yml)
[![P2P Desktop CI](https://github.com/tuananh-developer/p2p-file-sharing/actions/workflows/desktop.yml/badge.svg?branch=main)](https://github.com/tuananh-developer/p2p-file-sharing/actions/workflows/desktop.yml)
[![Release](https://img.shields.io/badge/release-v1.0.0-blue)](https://github.com/tuananh-developer/p2p-file-sharing/releases)

Ứng dụng desktop **chia sẻ tập tin ngang hàng (P2P)**, sử dụng Java cho truyền file qua LAN và WebRTC DataChannel cho kết nối Internet. Ứng dụng không lưu trữ file trên máy chủ trung tâm: signaling chỉ hỗ trợ thiết lập phiên WebRTC, còn dữ liệu file được truyền trực tiếp giữa hai thiết bị hoặc qua TURN relay khi cần.

Electron Main quản lý tiến trình Java, IPC và quyền truy cập hệ thống. React Renderer chỉ sử dụng API được giới hạn qua Preload.

## Tính năng chính

### Truyền file qua LAN

- Tự động phát hiện các thiết bị P2P đang hoạt động trong cùng LAN bằng UDP broadcast; người dùng có thể chọn thiết bị tìm thấy để kết nối mà không cần nhập IP thủ công.
- Vẫn hỗ trợ kết nối thủ công bằng địa chỉ IP và cổng TCP khi discovery bị firewall hoặc router chặn; hỗ trợ xem các địa chỉ mạng có thể dùng để kết nối.
- Discovery chỉ cung cấp endpoint gợi ý, không xác thực danh tính. TLS 1.3 và fingerprint trust hai chiều vẫn bắt buộc khi kết nối.
- Liệt kê và tìm kiếm file trong thư mục chia sẻ của peer.
- Truyền một nguồn hoặc nhiều nguồn; chỉ ghép dữ liệu từ những peer có cùng kích thước và SHA-256.
- Chia file thành các range 4 MiB, tối đa 8 range đồng thời; có thử lại từ peer tương thích khi một nguồn gặp lỗi.
- Hiển thị tiến độ download và outgoing upload. Sender có thể dừng một upload mà không cần ngắt kết nối peer.
- Resume download sau khi mất kết nối hoặc khởi động lại ứng dụng. Các range đã xác minh được giữ lại; app tự scan các thư mục tải xuống đã ghi nhớ.
- Xác minh SHA-256 toàn bộ file trước khi chuyển file tạm thành file hoàn chỉnh.

### Kết nối qua Internet

- Tạo invite có thời hạn để hai thiết bị thiết lập phiên WebRTC.
- Chọn ICE mode **Auto** (cho phép direct và TURN) hoặc **Force TURN Relay** để kiểm thử relay; mode được nhúng trong invite để cả hai peer áp dụng giống nhau.
- Hiển thị candidate pair đang được chọn, gồm đường **Direct ICE** hoặc **TURN relay** và loại candidate ở hai phía.
- DataChannel truyền file theo chunk nhị phân 48 KiB, với tối đa 4 chunk đang chờ ACK.
- Xác minh mã an toàn 8 chữ số được tạo từ DTLS SHA-256 fingerprints; cả hai phía phải xác nhận.
- Lưu checkpoint nhận file bền vững và hỗ trợ tiếp tục Internet transfer sau khi ứng dụng/phiên bị gián đoạn.
- Signaling chỉ chuyển tiếp metadata và thông điệp thiết lập kết nối; không nhận nội dung file.

### Bảo mật và trải nghiệm desktop

- LAN dùng TLS 1.3 mutual certificate authentication, RSA-3072 identity và explicit SHA-256 fingerprint trust hai chiều.
- Preload expose API allowlist; Renderer không được truy cập trực tiếp filesystem, process hoặc arbitrary IPC.
- Ghi nhớ thư mục chia sẻ, tên thiết bị, các thư mục tải gần đây và lịch sử download/upload.
- Không ghi đè file đích đã tồn tại; tên file xung đột được xử lý an toàn.

## Kiến trúc

```text
                         LAN / TCP + TLS 1.3
┌─────────────────────┐                         ┌─────────────────────┐
│     Desktop A       │                         │     Desktop B       │
│                     │                         │                     │
│ React Renderer      │                         │ Java P2P Core      │
│       │             │                         └──────────▲──────────┘
│ Preload API         │                                    │
│       │             │                                    │
│ Electron Main       ├── Java process ── Java P2P Core ────┘
└─────────────────────┘

                    Internet / WebRTC DataChannel
┌─────────────────────┐                         ┌─────────────────────┐
│     Desktop A       │                         │     Desktop B       │
│ React + WebRTC      ├──── DataChannel ────────┤ React + WebRTC      │
└──────────┬──────────┘                         └──────────▲──────────┘
           │                                               │
           └──────── HTTPS signaling / SDP / ICE ─────────┘
                    (không truyền file bytes)
```

- **Java Core:** peer lifecycle, TCP/TLS, file catalog, ranged transfer, per-range checkpoint và final SHA-256.
- **Electron Main/Preload:** quản lý Java child process, native dialogs, lưu trữ cục bộ, security boundary và UDP LAN peer discovery (port 37612).
- **React Renderer:** giao diện, trạng thái truyền file và WebRTC DataChannel.
- **Signaling/TURN:** hạ tầng tùy chọn cho Internet connectivity; signaling không lưu hay relay file bytes.

## Công nghệ

| Thành phần | Công nghệ |
|---|---|
| Backend P2P | Java 27, TCP sockets, TLS 1.3 |
| Build backend | Gradle Wrapper 9.8.2 |
| Desktop | Electron 45 |
| UI | React 19, TypeScript 6, Vite 8 |
| LAN peer discovery | Node.js dgram, UDP broadcast (port 37612) |
| Internet transport | WebRTC DataChannel, ICE/STUN/TURN |
| Bridge | JSON Lines, Jackson |
| Tests | JUnit Jupiter, Node.js test runner |

## Yêu cầu môi trường

- JDK 27 (Temurin hoặc OpenJDK tương thích).
- Node.js 24 trở lên.
- pnpm 12.17.0.
- Linux là nền tảng build và kiểm thử desktop chính hiện tại. Quy trình CI đóng gói trên Ubuntu; kiểm thử LAN thủ công được thực hiện trong môi trường Fedora và Ubuntu VM.

Ứng dụng desktop hiện **không bundle JVM**. Máy chạy app cần có Java 27 và có thể tìm thấy Java qua `JAVA_HOME` hoặc `PATH`.

Kiểm tra môi trường:

```bash
java -version
node --version
pnpm --version
./gradlew --version
```

## Bắt đầu nhanh

Clone repository và cài dependency:

```bash
git clone https://github.com/tuananh-developer/p2p-file-sharing.git
cd p2p-file-sharing

corepack enable
corepack prepare pnpm@12.17.0 --activate
pnpm install
```

Build và test Java Core, sau đó tạo runtime distribution mà Electron sử dụng:

```bash
./gradlew --no-daemon clean test build installDist
```

Kiểm tra và chạy desktop app:

```bash
pnpm run typecheck
pnpm test
pnpm run dev
```

Electron tự khởi chạy Java Core từ `build/install/file_sharing/lib`. Trong môi trường phát triển có thể override đường dẫn Java bằng `P2P_JAVA_EXECUTABLE` hoặc thư mục backend bằng `P2P_BACKEND_LIB_DIR`.

## Build desktop Linux

Sau khi đã chạy `./gradlew --no-daemon installDist`:

```bash
pnpm run package:linux
```

Cấu hình hiện tại dùng electron-builder target `dir`, tạo thư mục ứng dụng Linux đã đóng gói thay vì file cài đặt `.deb` hoặc `.AppImage`. Thư mục output nằm dưới `release/`.

## Kết nối và tìm file tự động qua LAN

1. Khởi chạy ứng dụng trên các thiết bị cùng mạng và cấu hình thư mục chia sẻ trên mỗi thiết bị muốn cung cấp file.
2. Hai thiết bị cần trao đổi SHA-256 certificate fingerprint qua một kênh riêng đáng tin cậy, sau đó mỗi bên thêm fingerprint của bên kia vào trusted peers. Đây là bước xác nhận danh tính lần đầu; ứng dụng không tự tin cậy một máy chỉ vì nó xuất hiện trên cùng Wi-Fi.
3. Nhấn **Start peer**. Ứng dụng tự bật UDP LAN discovery, chuyển thẳng tới trang **Find files on your network** và tìm danh sách file từ những peer đã kết nối.
4. Những thiết bị LAN được phát hiện sẽ được thử kết nối tự động nếu fingerprint của chúng đã được tin cậy. Khi một peer kết nối thành công, danh sách file được làm mới tự động.
5. Tìm theo tên file và lọc theo định dạng (PDF, Office, ảnh, video, archive, source code...). Chọn **Download** để bắt đầu tải; ứng dụng không tự tải file chỉ vì tìm thấy nó.
6. Nếu không thể discovery hoặc auto-connect, mở **Nearby devices** để kiểm tra và kết nối thủ công, hoặc nhập IP ở mục kết nối.

Desktop peer mặc định lắng nghe trên **TCP port `37611`**, bind vào `0.0.0.0` (mọi interface IPv4). Discovery sử dụng **UDP port `37612`** để quảng bá endpoint trong cùng IPv4 broadcast domain. Cần cho phép UDP 37612 và TCP 37611 qua firewall để khám phá và kết nối trên LAN. UDP discovery không vượt VLAN/router, Wi-Fi client isolation hoặc các mạng chỉ cho phép unicast. Có thể giới hạn bind address trong cấu hình nâng cao. Nếu firewall đang chặn kết nối đến, chỉ mở TCP port này trên interface/zone cần thiết.

Ví dụ với Fedora host và VM dùng libvirt default network, khi VM cần truy cập peer trên host:

```bash
sudo firewall-cmd --permanent --zone=libvirt --add-port=37611/tcp
sudo firewall-cmd --reload
```

Thư mục chia sẻ hiện publish các file trực tiếp ở cấp đầu của thư mục đã chọn; không duyệt đệ quy thư mục con. Symbolic link và file không hợp lệ không được publish.

Desktop peer mặc định lắng nghe trên **TCP port `37611`**, bind vào `0.0.0.0` (mọi interface IPv4). Discovery sử dụng **UDP port `37612`** để quảng bá endpoint trong cùng IPv4 broadcast domain. Cần cho phép UDP 37612 và TCP 37611 qua firewall để khám phá và kết nối trên LAN. UDP discovery không vượt VLAN/router, Wi-Fi client isolation hoặc các mạng chỉ cho phép unicast. Có thể giới hạn bind address trong cấu hình nâng cao. Nếu firewall đang chặn kết nối đến, chỉ mở TCP port này trên interface/zone cần thiết.

Ví dụ với Fedora host và VM dùng libvirt default network, khi VM cần truy cập peer trên host:

```bash
sudo firewall-cmd --permanent --zone=libvirt --add-port=37611/tcp
sudo firewall-cmd --reload
```

Thư mục chia sẻ hiện publish các file trực tiếp ở cấp đầu của thư mục đã chọn; không duyệt đệ quy thư mục con. Symbolic link và file không hợp lệ không được publish.

### Resume và lịch sử truyền file

Với LAN transfer, file đang tải được ghi vào `<filename>.part` và metadata resume vào `<filename>.part.resume` trong thư mục tải đích. Khi app khởi động, các thư mục tải gần đây đã ghi nhớ (tối đa 12) được scan để tìm partial download. Người dùng cũng có thể bấm **Scan for partials** trong Download queue.

- **Stop upload** từ sender: receiver chuyển download sang `PAUSED`, giữ các range đã xác minh để có thể Continue.
- **Cancel download** từ receiver: chủ động hủy và xóa partial cùng resume manifest.
- **Completed** chỉ được báo sau khi toàn bộ file có kích thước đúng và SHA-256 khớp với nguồn.

Desktop lưu metadata và cấu hình cục bộ trong Electron `userData` (ví dụ `shared-directory.json`, `download-directories.json`, `transfer-history.json`, `upload-history.json`, `device-name.json`). File được chia sẻ và file tải về vẫn nằm trong các thư mục do người dùng chọn; lịch sử không chứa nội dung file.

Chi tiết định dạng manifest LAN: [docs/resumable-downloads.md](docs/resumable-downloads.md).

## Kết nối peer qua Internet

Internet transport sử dụng WebRTC DataChannel và cần signaling service công khai qua HTTPS:

1. Triển khai một signaling service từ [infra/cloudflare-signaling](infra/cloudflare-signaling) hoặc [infra/nat-traversal](infra/nat-traversal).
2. Cấu hình URL HTTPS trong Internet Connectivity panel; khi build có thể đặt `VITE_SIGNALING_URL` trong file `.env`.
3. Hai người dùng tạo/join invite. Invite chứa room bearer secret có thời hạn, cần được chia sẻ riêng tư.
4. Đợi WebRTC kết nối, sau đó so sánh mã an toàn 8 chữ số qua kênh riêng và xác nhận trên cả hai thiết bị.
5. Sender chọn file; receiver chấp nhận và chọn thư mục đích.

Ở chế độ **Auto**, ICE được phép chọn đường trực tiếp hoặc TURN relay tùy khả năng kết nối. Chế độ **Force TURN Relay** giới hạn candidate được sử dụng vào relay để kiểm thử TURN; nếu signaling không cấp TURN server, ứng dụng báo lỗi thay vì âm thầm chuyển sang direct. Mode do người tạo invite chọn và được nhúng trong invite để peer tham gia tự động áp dụng cùng policy. STUN hỗ trợ khám phá candidate nhưng không đảm bảo kết nối trực tiếp với mọi NAT/firewall. Cloudflare Worker chỉ đóng vai trò signaling, **không phải TURN server**. Hãy xem [docs/internet-connectivity.md](docs/internet-connectivity.md) và tài liệu triển khai tương ứng.

WebRTC receiver lưu partial và checkpoint trong vùng user-data riêng của ứng dụng. Khi resume, app kiểm tra lại danh tính transfer (tên, kích thước và SHA-256), chỉ tiếp tục từ checkpoint đã ghi bền vững và xác minh SHA-256 cuối cùng trước khi publish file. Giới hạn kích thước hiện tại của Internet transfer là 50 GiB.

Kiểm thử kết nối qua các mạng độc lập và TURN fallback phụ thuộc vào signaling/TURN deployment thực tế; CI không thể thay thế việc kiểm tra với hạ tầng public đó.

## Bảo mật và lưu ý mạng

- LAN peer traffic chỉ chạy trên TLS 1.3 với mutual certificate authentication; không có plaintext fallback.
- Trao đổi fingerprint bằng một kênh khác trước khi trust. Không tin fingerprint chỉ vì nó được gửi qua chính kết nối đang xác minh.
- WebRTC dùng DTLS encryption. Mã an toàn cần được so sánh ngoài băng trước khi bật file transfer.
- Invite code chứa bearer secret. Không đăng trong issue, log công khai hoặc kênh chat công cộng.
- Không port-forward TCP port 37611 trực tiếp từ router ra Internet. Dùng WebRTC + signaling/TURN cho kết nối ngoài LAN.
- Signaling service không được nhận private key, local path hoặc nội dung file.

## Kiểm thử

Các workflow GitHub Actions chạy kiểm tra Java Core, desktop bridge/UI và build package Linux:

```bash
# Java unit/integration tests và build
./gradlew --no-daemon clean test build

# Desktop typecheck, bridge tests và Linux packaging
pnpm run typecheck
pnpm test
pnpm run package:linux
```

Workflow:
- [Java Core CI](https://github.com/tuananh-developer/p2p-file-sharing/actions/workflows/ci.yml)
- [P2P Desktop CI](https://github.com/tuananh-developer/p2p-file-sharing/actions/workflows/desktop.yml)
- [Signaling Service CI](https://github.com/tuananh-developer/p2p-file-sharing/actions/workflows/signaling.yml)

## Giới hạn hiện tại

- Chia sẻ file trong LAN chỉ liệt kê file ở cấp đầu của thư mục chia sẻ.
- Peer discovery chưa tự động; người dùng cần nhập endpoint/IP của peer.
- Java 27 phải được cài riêng trên máy chạy desktop app; package hiện chưa bundle JVM.
- Linux packaging hiện tạo thư mục ứng dụng (target `dir`), chưa phát hành installer `.deb`/`.AppImage`.
- Internet connectivity cần signaling HTTPS; một số topology cần TURN relay. Khả năng kết nối thực tế phụ thuộc mạng và cấu hình hạ tầng.
- CI desktop build chạy trên Ubuntu; các nền tảng desktop khác chưa được xác nhận tương đương.

## Tài liệu kỹ thuật

- [Desktop architecture](docs/desktop-architecture.md)
- [TCP protocol](docs/protocol.md)
- [Internet connectivity](docs/internet-connectivity.md)
- [LAN resumable downloads](docs/resumable-downloads.md)
- [Cloudflare signaling deployment](infra/cloudflare-signaling/README.md)
- [Self-hosted signaling/TURN deployment](infra/nat-traversal/README.md)

## Release

Xem [GitHub Releases](https://github.com/tuananh-developer/p2p-file-sharing/releases) và [CHANGELOG.md](CHANGELOG.md) để biết lịch sử phiên bản.
