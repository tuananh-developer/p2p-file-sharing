# Experimental Java WebRTC transport

This branch moves the Internet transport implementation into the Java P2P process while keeping the current desktop shell and signaling service.

## Responsibilities

- React Renderer keeps the invite UI, room lifecycle, HTTPS long-poll signaling, SDP/ICE message routing, DTLS fingerprint comparison and safety-code presentation.
- Electron Preload exposes only explicit Internet transport methods. Electron Main validates shared-file paths, opens the native save dialog and invokes fixed Java bridge commands.
- Java InternetWebRtcService owns WebRTC PeerConnection, ICE policy, DTLS, the control DataChannel and file DataChannel.
- The webrtc-java library supplies the native WebRTC implementation through JNI. The signaling messages use the same JSON shapes as browser WebRTC, so the existing signaling Worker does not need to understand or relay file contents.
- Java FileTransfers sends files in 48 KiB chunks with a 192 KiB acknowledgement window and performs SHA-256 verification before reporting completion.

## Build

The Java dependency is declared in build.gradle.kts and is included in the existing Gradle installDist distribution. The Electron Linux package already copies the complete runtime library directory into resources/backend/lib.

    ./gradlew --no-daemon clean test build installDist
    pnpm install --no-frozen-lockfile
    pnpm run typecheck
    pnpm test
    pnpm run package:linux

The native WebRTC runtime is loaded lazily when an Internet session is created. It is configured in headless mode because this application uses data channels only.

## Behavior and current limitations

- Auto allows direct and relay ICE candidates. Force TURN Relay configures the native peer as relay-only and fails when TURN URLs/credentials are missing.
- The control DataChannel is separate from the file DataChannel. The safety-code confirmation must be received from both peers before the Java file-transfer service accepts file operations.
- LAN remains on the existing Java TCP/TLS transport.
- The file transfer library verifies SHA-256 and supports resuming a resumable transfer while the Java process retains its outgoing transfer handle. Durable resume of the sender after the desktop application itself has restarted is not implemented in this experimental branch yet; do not describe it as equivalent to the current Electron receive-store resume behavior.
- ICE route diagnostics report DIRECT/RELAY from the selected native transport. Candidate type reported by the Java client API is the local selected candidate type; remote candidate type is currently unavailable from the simplified client API and is shown as unknown.
- Local end-to-end tests still need two independent networks and a separately configured TURN service to validate Force TURN Relay. A same-host VM test only proves the tested topology.

This branch is experimental and must not be merged into main until the native runtime has been exercised on the supported desktop platforms and the resume behavior has been reconciled with the existing application.
