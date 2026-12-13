# Internet peer connectivity design

## Decision

Keep the current Java TCP/TLS protocol for reachable LAN peers. Add an Internet transport based on WebRTC DataChannels:

1. The desktop app joins a short-lived two-peer room on the signaling service.
2. The peers exchange SDP offers/answers and ICE candidates through the signaling API.
3. The invite creator selects an ICE policy. **Auto** uses `iceTransportPolicy: "all"`, allowing direct host/server-reflexive candidates and TURN relay candidates. **Force TURN Relay** uses `iceTransportPolicy: "relay"` to restrict the session to TURN candidates for testing.
4. The selected policy is embedded in the invite, so the joining peer applies the same policy. Older invite codes without a policy default to Auto.
5. Once connected, the app transfers bounded file chunks over a WebRTC DataChannel.
6. The peers compare an authentication string derived from both DTLS certificate fingerprints out-of-band before accepting file transfer.

This is separate from the existing Java TCP listener. STUN discovers candidate addresses; it does not open a TCP port or convert a Java `SSLSocket` into a NAT-traversal-capable transport. TURN is the fallback when direct ICE connectivity fails. coturn supports TURN over UDP/TCP/TLS and TCP relay allocations; WebRTC typically uses UDP candidates first and can use TURN/TLS when restrictive networks block UDP.

## Current implementation status

- [x] Server-side two-party room creation and join.
- [x] Offer/answer signaling through the rendezvous API.
- [x] Short-lived TURN REST credential issuance.
- [x] coturn/Caddy Docker deployment examples.
- [x] Electron renderer WebRTC ICE negotiation using gathered SDP candidates.
- [x] Auto and Force TURN Relay ICE policies, carried by the invite so both peers use the same mode.
- [x] Active selected candidate-pair status in the desktop UI (Direct ICE or TURN relay).
- [x] Fail-fast feedback when Force TURN Relay is requested but no TURN server credentials are provided.
- [x] Reliable ordered DataChannel file streaming with a four-chunk acknowledgement window.
- [x] File offers, recipient save dialog, cancellation and final SHA-256 verification.
- [x] DTLS fingerprint-derived eight-digit safety code; both users must confirm the same code before file operations.
- [x] WebRTC interrupted-transfer resume using durable receiver checkpoints. The existing TCP/LAN transfer resume remains available.
- [ ] Deploy the Cloudflare Workers signaling backend and manually validate connections across independent networks.
- [ ] Validate direct ICE and, separately, TURN fallback on restrictive networks.

## Hosted rendezvous with Cloudflare Workers

The no-VPS deployment is in `infra/cloudflare-signaling/`. It uses a Cloudflare Worker as the public HTTPS API and SQLite-backed Durable Objects as short-lived room coordinators. It preserves the current desktop API, so the app can keep using its existing invite flow and long polling.

The Worker is only the rendezvous point: it stores room metadata and forwards small SDP/ICE control messages. It never receives file contents. After ICE establishes a viable candidate pair, file chunks flow over the WebRTC DataChannel either directly between the two peers or through a separately operated TURN relay. Neither the sender's nor receiver's computer has to run a public signaling server or stay online as a server 24/7; both devices only need to stay online during their own transfer session.

STUN helps discover usable network candidates but cannot guarantee direct connectivity through every NAT/firewall. When direct ICE fails, a separate TURN service such as coturn is required to relay traffic. Cloudflare Workers is not a TURN service. See `infra/cloudflare-signaling/README.md` for deployment and Free-plan limits.

The desktop now has the client-side WebRTC path, but public connectivity depends on deploying a signaling service at a reachable HTTPS hostname. In **Auto** mode, ICE can select a direct host/server-reflexive path when the network permits it and can use TURN relay candidates when configured. **Force TURN Relay** is intended for demonstration and validation: it restricts ICE to relay candidates and requires a reachable TURN service with valid credentials. If no TURN URLs are returned, the app rejects the relay-only session early. The sample public STUN fallback is best-effort, not a service-level guarantee.

To create a connection, both users run the desktop app and exchange the temporary invite code through a separate channel. The creator selects Auto or Force TURN Relay before creating the invite. The selected policy is carried inside the invite, so the recipient automatically applies the same policy rather than choosing a conflicting local setting. The Java backend provides the local peer ID; the TCP listener does not need to be started for an Internet-only session. The invite code contains a room bearer secret and must be treated like a password. The room expires after ten minutes. The recipient must accept each file and select a save location.

## Security requirements for the client

- Use HTTPS for signaling and request room-scoped, 10-minute TURN credentials.
- Never send file bytes, file names, local paths, private keys, or trusted fingerprint lists to signaling.
- Treat room IDs as identifiers and room secrets as bearer credentials.
- Enforce a human-verifiable authentication string from the two DTLS fingerprints before file transfer. A malicious signaling service can otherwise substitute SDP and perform a man-in-the-middle attack.
- Keep the existing Java TLS mutual-authentication trust store for the current TCP/LAN transport; do not weaken it or add a plaintext fallback.
- Apply file-size limits, a bounded four-chunk acknowledgement window, sequential chunk offsets, cancellation, final SHA-256 checks and durable receiver checkpoints to the DataChannel transfer protocol.