# Internet connectivity

## Architecture

LAN peer connections use the Rust `p2p-core` TCP/TLS 1.3 implementation. Internet connectivity uses WebRTC DataChannels from the React renderer running inside the Tauri 3 CEF/Chromium renderer. The renderer owns the browser WebRTC peer connection, ICE negotiation and HTTPS signaling client; Rust owns file access, receive staging and durable checkpoints.

This is separate from the LAN TCP listener. STUN discovers candidate addresses. TURN is used when direct ICE connectivity cannot succeed.

## Signaling and transport

- The signaling service exchanges expiring room metadata, SDP offers/answers, ICE candidates and hangup messages.
- The signaling service must not receive file bytes, local paths or private keys.
- ICE mode is Auto or Force TURN Relay. The selected mode is carried in the invite so both peers use the same policy.
- The renderer creates an ordered DataChannel and applies bounded chunk flow control.
- Before file operations are enabled, both users compare and confirm the safety code derived from the DTLS certificate fingerprints.
- Rust opens shared files through validated handles and performs bounded reads. Incoming chunks are written through the Rust receive store with durable checkpoints.
- On completion Rust verifies the full SHA-256 and publishes the file without overwriting an existing destination.

## Current implementation

- [x] Renderer WebRTC ICE negotiation and signaling.
- [x] Auto and Force TURN Relay policies.
- [x] DTLS fingerprint safety code confirmation.
- [x] Ordered DataChannel transfer with bounded binary chunks and ACK window.
- [x] Automatic ICE restart and DataChannel recovery after transient connection loss.
- [x] Receiver-authoritative byte-offset synchronization before a resumed sender continues, preventing stale chunks from corrupting the partial file.
- [x] Live transfer speed and ETA from actual transfer progress; the same metrics work over Direct ICE and TURN relay.
- [x] Rust shared-file handles and bounded source reads.
- [x] Rust receive staging, persistent checkpoints, restart recovery and SHA-256 verification.
- [ ] Validate WebRTC behavior in packaged Tauri CEF/Chromium on Fedora and Ubuntu.
- [ ] Test Direct ICE across independent networks.
- [ ] Test TURN/UDP and TURN/TLS fallback on restrictive networks.
- [ ] Verify transfer cancellation and restart recovery with two real devices.

## Recovery and transfer metrics

When ICE enters a temporary `disconnected` or `failed` state, the peer attempts an ICE restart. If the old DataChannel is no longer usable, the sender waits for the receiver to report its durable byte offset on the new channel before sending more file data. The receiver treats already-written bytes as authoritative; stale duplicate data is ignored and gaps are resynchronized instead of being appended blindly.

The UI reports transfer speed and estimated time remaining from observed progress. Sender-side Internet speed is based on acknowledged bytes; receiver-side speed is based on bytes written by the Rust receive store. Metrics pause while reconnecting and restart from the recovered offset. Direct ICE and TURN relay use the same DataChannel progress path, so the metrics do not depend on which route ICE selected.

A Force TURN Relay invite requires a reachable TURN service with valid credentials. It intentionally does not fall back to a direct ICE route. The ICE policy is embedded in the invite, so create a new invite to change the policy.

## Running a session

1. Deploy a signaling service from `infra/cloudflare-signaling` or `infra/nat-traversal`.
2. Configure the HTTPS URL using `VITE_SIGNALING_URL`; update `connect-src` in `src-tauri/tauri.conf.json` if the URL differs from the default.
3. Both users launch the Tauri desktop app and exchange the temporary invite code over a separate trusted channel.
4. The creator selects Auto or Force TURN Relay before creating the invite. The mode is embedded in the invite.
5. The recipient joins the invite. Both users compare and confirm the eight-digit safety code out of band.
6. The sender selects a file and the receiver accepts it and selects a destination.

The invite contains a short-lived room bearer secret and must be treated like a password. The room expires after ten minutes. Internet-only sessions do not need to start the LAN TCP listener.

## Network notes

- STUN does not guarantee direct connectivity through every NAT/firewall.
- A TURN relay must be configured and reachable for restrictive topologies.
- Cloudflare Worker signaling is not a TURN server.
- Do not expose the LAN TCP listener directly to the public Internet; use WebRTC and signaling/TURN for Internet peers.
- The signaling service should only relay session setup messages and must never be trusted with file contents or private key material.
