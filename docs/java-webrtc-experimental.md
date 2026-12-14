# Experimental Java WebRTC transport

This branch moves Internet peer transport and file-byte handling into the Java P2P process while keeping the Electron desktop shell and the existing HTTPS signaling service.

## Responsibilities

- React Renderer keeps the invite UI, room lifecycle, HTTPS long-poll signaling, SDP/ICE message routing, DTLS-fingerprint comparison and safety-code presentation. It does not construct a browser RTCPeerConnection or send file bytes.
- Electron Preload exposes only explicit Internet transport methods. Electron Main validates shared-file paths, opens the native save dialog and invokes fixed Java bridge commands.
- Java InternetWebRtcService owns native WebRTC PeerConnection, ICE policy, DTLS, the control DataChannel and the binary file DataChannel.
- The webrtc-java library supplies the native WebRTC implementation through JNI. Its SDP/ICE JSON shapes are compatible with browser WebRTC, so the existing signaling Worker can continue relaying room metadata, SDP and ICE without seeing file bytes.
- Java sends 48 KiB binary chunks with a 192 KiB acknowledgement window. The receiver acknowledges only after the partial file and manifest checkpoint have been forced to disk. SHA-256 is checked over the complete file before publication.

## Resume and publication

- The transfer ID is deterministic from the file name, size and SHA-256. Re-sending the same file after reconnect or application restart gives the receiver the same ID.
- Partial files and manifests are stored under the Java process working directory's internet-transfer-resume folder. Electron starts Java with its working directory set to the application userData directory, matching the previous receive-store location and manifest format.
- A checkpoint is committed after four 48 KiB chunks or at end-of-file. When the Java process starts again, it truncates any uncommitted tail to the manifest offset and rebuilds the SHA-256 state from the durable prefix.
- The final file is copied to a temporary file in the destination directory, fsynced, and published with an exclusive hard link. An existing destination is never overwritten. If publication fails, the verified partial remains available so the user can choose another destination and retry.
- To resume after application restart, reconnect the peers and send the exact same file again. The receiver detects the existing partial and shows the available offset before acceptance.
- Explicit cancellation removes the partial data. A disconnect or app shutdown preserves the last durable checkpoint.

## Build

The native dependency is declared in build.gradle.kts and is included in the Gradle installDist runtime distribution.

    ./gradlew --no-daemon clean test build installDist
    pnpm install --no-frozen-lockfile
    pnpm run typecheck
    pnpm test
    pnpm run package:linux

The native WebRTC runtime is loaded lazily when an Internet session is created. It is configured in headless mode because this application uses data channels only.

## Behavior and validation limits

- Auto allows direct and relay ICE candidates. Force TURN Relay configures the native peer as relay-only and fails when TURN URLs or credentials are missing.
- The control DataChannel is separate from the file DataChannel. Both peers must confirm the matching eight-digit safety code before the Java file-transfer protocol accepts file operations.
- LAN remains on the existing Java TCP/TLS transport. No LAN code or protocol is replaced by this branch.
- ICE route diagnostics report DIRECT/RELAY from the selected native transport. The Java client API exposes the local selected candidate type; remote candidate type is currently unknown.
- This branch still requires end-to-end tests with two independent devices/networks. A same-host VM test does not prove Internet NAT traversal. Force TURN Relay must be separately tested with a reachable TURN server and valid credentials.
- The native runtime must be exercised on the actual target OS and architecture; CI compiling and packaging the dependency does not prove that the native shared library will load on every machine.

This branch is experimental. Keep it separate from main until native runtime, restart/resume, Auto ICE and Force TURN Relay have been tested on the target devices and networks.
