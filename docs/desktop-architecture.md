# Desktop integration architecture

## Runtime ownership

The Electron Main process owns the Java child process and all privileged desktop APIs. React runs in the sandboxed Renderer and never reads files, starts processes, or opens P2P sockets directly.

```text
React Renderer
    │ allowlisted window.p2p API
    ▼
Preload (contextBridge)
    │ fixed ipcRenderer.invoke channels
    ▼
Electron Main
    │ JsonLineClient: request ID ↔ response ID
    │ spawn(java, -cp build/install/file_sharing/lib/*, main class)
    ▼
Java P2P Core
    │ TCP/TLS 1.3
    ▼
Remote Java P2P Core
```

LAN file bytes flow directly between Java peers over TCP/TLS. Internet file bytes flow over a WebRTC DataChannel; the signaling service carries only short-lived room metadata and SDP/ICE signaling.

## Startup and Java distribution

1. Electron Main resolves Java from `P2P_JAVA_EXECUTABLE`, then `JAVA_HOME/bin/java`, then `PATH`.
2. In development, the classpath is `build/install/file_sharing/lib/*`; in a packaged Linux app, Gradle runtime libraries are copied to `resources/backend/lib`.
3. The Java main class is `com.tanh.file_sharing.FileSharingApplication`.
4. Electron waits up to 15 seconds for the JSON Lines event `backendStatusChanged: READY`. A process spawn error, invalid stdout frame, startup timeout or unexpected exit updates backend status to FAILED.
5. Java stdout is a protocol stream. Java diagnostics are read from stderr and are never parsed as JSON Lines.

The app requires Java 27 to be installed on the host. The package contains the Java application and its runtime dependencies, not a bundled JVM.

## JSON Lines request handling

Every command is serialized as one newline-terminated JSON object with a generated UUID `id`. `JsonLineClient` stores a pending promise per ID and resolves it only when a matching response arrives. Requests have finite timeouts; pending promises are rejected if the process exits. Java events are emitted separately and forwarded to the Renderer on the single `p2p:event` channel.

The client rejects oversized (>1 MiB) stdout lines and treats malformed JSON as a transport diagnostic. The Java bridge remains responsible for command validation, P2P protocol state and LAN file transfer behavior.

## IPC allowlist

Preload exposes typed methods only:

- Backend: get status, restart backend.
- Peer: start, stop, get local status, list, connect, disconnect.
- Share: choose a directory using a native dialog, get configuration, list local files.
- Files: list one peer's files and search connected peers.
- Security: read the local TLS identity fingerprint, add a verified remote SHA-256 fingerprint to the trust list, and revoke a fingerprint.
- Transfers: choose a destination folder and queue single- or multi-source ranged downloads, cancel, resume, list transfers and list recoverable partials.
- Uploads: inspect outgoing upload history and stop an active outgoing upload.
- Internet transport: create/join an expiring invite room, obtain TURN credentials, open/read shared-file chunks, choose a save location, write/verify received chunks, suspend/restore receive checkpoints and clean up temporary file handles.
- Events: subscribe to backend and transfer events and receive an unsubscribe callback.

There is no generic `send(command, payload)` or arbitrary channel argument exposed to the Renderer. Main validates ports, endpoint strings, UUIDs and file names again before dispatch. Native dialogs own the share and LAN download directory selections.

## Internet DataChannel file path

The Renderer owns the WebRTC peer connection and ordered DataChannel. The HTTPS signaling service relays room metadata and signaling messages (offer, answer, ICE candidates and hangup); it never receives file bytes. Before file operations are enabled, both users compare the eight-digit safety code derived from the DTLS certificate fingerprints and confirm it. Each confirmation carries that code so the other peer rejects mismatched or premature confirmations.

For sending, the Renderer asks Electron Main to open a file by name inside the configured shared directory. Main canonicalizes that directory, rejects traversal and symlinks, hashes the file and exposes bounded chunk reads through allowlisted IPC handles.

For receiving, Electron Main uses `InternetReceiveStore` in the private application user-data directory. The store writes to a restricted temporary file and persists a sidecar checkpoint with the transfer identity, source file name, size, SHA-256 and committed byte offset. Acknowledged chunks are synced before the checkpoint advances. When the app restarts, the same transfer is resumed only if the saved identity matches; uncommitted tail bytes are truncated and the running hash is rebuilt from the durable prefix. Completion verifies the full SHA-256, copies the verified file beside the chosen destination and publishes it with an exclusive hard link, so an existing destination is never overwritten.

Internet resume is independent of Java TCP/LAN resume state. The receiver's temporary Internet partials are stored under app user-data; the final output is written to the destination selected by the user.

## BrowserWindow security

- `contextIsolation: true`
- `sandbox: true`
- `nodeIntegration: false`
- `webSecurity: true`
- a restrictive Content Security Policy; inline styles are allowed for the Renderer progress indicator, while inline scripts remain disallowed
- all renderer-initiated navigation and new windows are denied

The preload imports Electron only; Node process and filesystem APIs remain in Main.

## Shutdown and failure behavior

On app close, Main prevents immediate quit, sends `app.shutdown` to Java, closes stdin and waits for a bounded grace period. If the child does not exit, Main escalates to SIGTERM and then SIGKILL. An unexpected process exit rejects outstanding requests and publishes a backend failure event; the UI must not retain a stale RUNNING peer state. Active Java LAN downloads are paused with their verified ranges retained. Active WebRTC receives persist their latest durable checkpoint before handles are closed.

The P2P listener defaults to Auto IPv4 binding (`0.0.0.0`) and the desktop command uses the fixed listening port `37611/TCP`. The Java service can support port `0` for automatic allocation when embedded directly, but the desktop bridge maps a request for `0` to the fixed desktop port. The Java peer snapshot contains interface-aware address metadata (interface name, display name, category and virtual-interface flag). The desktop labels LAN/Wi-Fi/Ethernet, VM bridges and generic VPN/tunnel interfaces. Container-only and overlay-VPN-only interfaces are omitted from the suggested endpoint list. This metadata is a routing hint only: actual reachability still depends on network topology, routing and host firewall.

P2P traffic uses TLS 1.3 mutual certificate authentication. Each installation stores an RSA-3072 private key and self-signed X.509 certificate under `~/.p2p-file-sharing`; the Renderer sees only the SHA-256 fingerprint, never private-key material. Peers are accepted only when each side has explicitly pinned the other side's certificate fingerprint. Fingerprints must be exchanged over a separate trusted channel. There is no plaintext fallback.

Auto binding listens on all local IPv4 interfaces, so operators should choose an address whose interface matches the peer's path. Use a LAN adapter for other devices on the same LAN or a libvirt/VM bridge address for guests attached to that bridge. TLS does not mitigate denial-of-service; keep the listener on a trusted network and do not expose it directly to the public Internet.

## Multi-source LAN transfer behavior

The Renderer groups search hits by filename and advertised size and passes candidate peer IDs to `transfer.downloadMulti`. Java independently requests source metadata and only assembles bytes from peers with matching complete-file SHA-256. The Electron layer never handles LAN file bytes. The transfer service uses 4 MiB logical ranges, at most eight concurrent range workers, offset-based writes into the existing `.part` staging file, retry-on-another-matching-peer, and a final full-file SHA-256 check before the no-overwrite rename.

## Internet transport

The desktop renderer uses Chromium's WebRTC implementation for Internet sessions. It creates a short-lived rendezvous room through the HTTPS signaling API and exchanges SDP/ICE signaling messages. WebRTC DataChannels carry file-control messages and bounded binary chunks; the signaling service never receives file bytes or local filesystem paths.

The Java Core's peer UUID identifies each running backend session and is available even when its TCP listener is stopped. Internet-only sessions do not start the Java TCP listener. The Java TCP/TLS transport remains available for LAN and other directly reachable peers.

Before file operations, each renderer reads the SHA-256 DTLS certificate fingerprints from its local and remote SDP, derives an eight-digit safety code, and requires both users to confirm the matching code over a separate trusted channel. WebRTC DTLS encrypts the DataChannel. The safety-code comparison is the application-layer check against a signaling intermediary substituting SDP. WebRTC safety-code approvals are session-scoped; the persistent RSA certificate pin store continues to protect the Java TLS transport.

File sends use a reliable ordered DataChannel with 48 KiB binary chunks and at most four chunks outstanding. Receiver state is persisted in the private app user-data directory with durable checkpoints; after a restart, resume requires an exact match of transfer ID, file name, size and source SHA-256. The receiver validates the complete SHA-256 before publishing the file beside the selected destination. Internet transfer size is currently limited to 50 GiB. A public signaling service is required for Internet sessions; networks where direct ICE cannot succeed also require a reachable TURN relay.
