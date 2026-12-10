# Cloudflare Workers signaling backend

This is the hosted rendezvous/signaling service for Internet P2P sessions. It is deliberately **not** a file-transfer server.

- The Worker exposes the same HTTP API consumed by `src/renderer/internetPeer.ts`.
- One SQLite-backed Durable Object owns each short-lived two-peer room and stores only room metadata plus bounded SDP/ICE signaling messages.
- A separate Durable Object applies per-client invite-creation throttling.
- The desktop peers exchange SDP/ICE through this service, then establish a WebRTC DataChannel. File chunks travel directly between peers when ICE finds a viable direct path.
- STUN helps peers discover server-reflexive candidates. It does not guarantee that every pair of networks can connect directly. Configure a separately hosted TURN service (for example coturn) only for restrictive NAT/firewall cases where direct ICE fails.

## Deploy on the free Workers plan

Prerequisites: a Cloudflare account and Node.js/pnpm. The default `workers.dev` hostname is sufficient for testing; no personal VPS or always-on home computer is required.

```bash
cd infra/cloudflare-signaling
pnpm run login
pnpm run deploy
```

Wrangler creates the Worker and its SQLite-backed Durable Object namespaces from the `v1` migration. The command prints a URL similar to `https://p2p-file-sharing-signaling.<account>.workers.dev`.

Verify the deployment:

```bash
curl -fsS https://<your-worker>.workers.dev/healthz
```

Use that HTTPS URL in the desktop app's **Signaling HTTPS URL** field. The invite code carries the rendezvous room ID and room-scoped bearer secret; share it only with the intended recipient.

## Optional configuration

The default response advertises Google's public STUN endpoint and no TURN relay. To supply coturn's REST shared-secret configuration, set the secret as a Worker secret and the remaining values as variables:

```bash
pnpm run secret:turn
```

Set the non-secret `TURN_PUBLIC_HOST`, `TURN_REALM`, `TURN_PORT`, and `TURN_TLS_PORT` values in `wrangler.jsonc` under `vars`, then redeploy. `TURN_PUBLIC_HOST` must point to a separately hosted TURN server; a Cloudflare Worker is not a TURN relay.

Optional non-secret variables are `TURN_PORT` (default `3478`), `TURN_TLS_PORT` (default `5349`; set `0` to omit TURN/TLS), `TURN_REALM`, and `STUN_URL`. `ALLOWED_ORIGINS` may be a comma-separated allowlist; it defaults to `*` because the current desktop renderer runs as an Electron origin. The service never returns the TURN shared secret to a desktop client.

Cloudflare Workers cannot act as a general TURN relay. A TURN server is separate infrastructure and is not needed when direct ICE works.

## API compatibility

The Worker keeps the current client endpoints:

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/healthz` | Health check |
| `POST` | `/v1/rooms` | Create a two-peer room |
| `POST` | `/v1/rooms/{roomId}/join` | Join with the invite's bearer secret |
| `GET` | `/v1/rooms/{roomId}/messages?after={sequence}&wait=20000` | Long-poll queued signaling messages |
| `POST` | `/v1/rooms/{roomId}/messages` | Send offer, answer, ICE candidate, or hangup |
| `POST` | `/v1/rooms/{roomId}/turn-credentials` | Get STUN/TURN ICE server config |
| `POST` | `/v1/rooms/{roomId}/leave` | Leave and notify the other peer |

Limits enforced by the service: two peers per room, ten-minute room TTL, 64 KiB request body, 48 KiB signaling payload, 512 queued messages and 6 MiB of queued signaling payload per room, 240 sent messages per peer per minute, and ten room creations per client IP per minute. Room secrets are SHA-256 hashed at rest. The Worker does not accept file chunks or file contents.

## Free-plan notes

Cloudflare currently documents 100,000 Worker requests/day, 100,000 Durable Object requests/day, and 13,000 GB-seconds/day of Durable Object duration on Workers Free. The existing desktop client long-polls at up to one request per peer every 20 seconds; each active room therefore consumes request quota and keeps its room object active while a poll is outstanding. Long polls keep their room Durable Object active while a client is waiting, so the free duration allowance can be the practical bottleneck for long-running or many simultaneous sessions. The endpoint is suitable for personal testing and small-scale use, not unlimited public traffic. Cloudflare also documents 10 ms Worker CPU per request, 5 million SQLite rows read/day, 100,000 rows written/day, and 5 GB total SQLite storage on the Free plan. Track usage in the Cloudflare dashboard before sharing the endpoint widely. See the official [Workers limits](https://developers.cloudflare.com/workers/platform/limits/), [Durable Objects limits](https://developers.cloudflare.com/durable-objects/platform/limits/), and [pricing](https://developers.cloudflare.com/workers/platform/pricing/) pages for current quotas.

## Local tests

No Cloudflare account is required for the unit tests:

```bash
node --test infra/cloudflare-signaling/test/signaling.test.mjs
```

For a local runtime preview, run `pnpm run dev` from this directory. `pnpm run deploy` publishes to the Cloudflare account selected by `pnpm run login`.