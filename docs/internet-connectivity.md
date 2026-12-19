# Internet peer connectivity

## Architecture

The Internet transport uses WebRTC DataChannels. The signaling service is
only a rendezvous point: it creates a short-lived two-peer room and forwards
SDP offers/answers and ICE candidates. File contents do not pass through the
Cloudflare Worker.

1. The desktop app creates an invite or joins a room using the invite.
2. Peers exchange SDP and trickled ICE candidates through the signaling API.
3. ICE attempts direct host/server-reflexive connectivity and configured TURN
   relays in `all` mode. `relay` mode requires TURN and restricts ICE to relay
   candidates.
4. DTLS establishes the encrypted DataChannel. Each peer displays an
   authentication code derived from both DTLS certificate SHA-256
   fingerprints. Both users must confirm the same code.
5. After mutual confirmation, the file protocol runs over the reliable,
   ordered DataChannel.

STUN helps discover candidate addresses; it does not guarantee traversal of
every NAT or firewall. TURN is a separate relay service and is required on
networks where direct ICE cannot connect. Cloudflare Workers is not a TURN
service.

## Client implementations

- **Tauri:** native Rust WebRTC. The Rust side owns signaling, ICE/DTLS state,
  DataChannel messages, file reads/writes, progress and cancellation. It does
  not depend on WebView WebRTC support.
- **Electron reference:** the existing renderer WebRTC implementation remains
  in place while the Tauri migration is being validated. The two clients use
  the same invite/signaling service but have separate native/browser transfer
  implementations.

## Tauri DataChannel file protocol

- A sender offers the file name, size, SHA-256 and a stable transfer ID.
- The receiver validates the metadata and safe file name, checks whether a
  matching partial transfer can be resumed, then accepts or rejects the offer.
- File bytes are sent as 16 KiB binary chunks. A JSON header precedes each
  binary chunk and carries the transfer ID, offset and expected length.
- The receiver accepts only the next expected offset and a bounded chunk
  length. It writes into a private staging file and saves a durable checkpoint
  at the 1 MiB acknowledgement window.
- The sender cannot run arbitrarily far ahead: it waits for receiver ACKs.
  Both sides emit progress and terminal status events.
- On normal completion, the receiver checks the complete SHA-256 and performs
  no-overwrite publication. A hash mismatch discards the invalid staging file.
- On cancellation, the staging data is aborted. On an interrupted session,
  the receiver suspends the staging file and preserves the last verified
  checkpoint for a future resume.

The Tauri implementation currently caps individual Internet transfers at
50 GiB. It uses 16 KiB chunks with a 1 MiB application acknowledgement window.
The Electron reference currently uses its own chunk/window configuration; do
not assume its progress granularity is identical.

## Signaling and deployment

The signaling Worker is under `infra/cloudflare-signaling/`. It uses
Cloudflare Durable Objects to coordinate short-lived rooms and long-polling
messages. A coturn service can provide relay allocations and short-lived TURN
REST credentials.

The creator selects Auto (`all`) or Force TURN Relay (`relay`) before
creating the invite. The ICE policy is stored in the invite so the joining
device uses the same policy. The invite contains a room bearer secret and must
be shared only with the intended recipient. The room has a limited lifetime.

## Manual validation required before release

- Connect two real devices on the same LAN and confirm a direct ICE route.
- Connect devices on independent networks using Auto; record whether ICE
  selects a direct path or TURN relay.
- Force relay-only mode and verify the selected candidate pair is TURN.
- Verify that relay-only mode fails clearly when TURN credentials are absent.
- Enter a wrong safety code and confirm both peers cannot transfer files.
- Transfer empty, small, multi-megabyte and large files; compare SHA-256.
- Cancel in the middle of both sending and receiving.
- Interrupt the session/process, restart, then resume from the durable
  checkpoint without duplicating or overwriting data.
- Test a destination that already exists and a corrupted/incomplete transfer.

CI validates compilation and deterministic unit tests; it does not replace
these independent-network tests.
