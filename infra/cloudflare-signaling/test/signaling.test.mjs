import test from "node:test";
import assert from "node:assert/strict";
import worker, { RateLimiter, RendezvousRoom } from "../src/index.mjs";

const A = "a0a0a0a0-0000-4000-8000-000000000001";
const B = "b0b0b0b0-0000-4000-8000-000000000002";
const C = "c0c0c0c0-0000-4000-8000-000000000003";

class Storage {
  constructor() { this.values = new Map(); this.alarmAt = null; }
  async get(key) { return structuredClone(this.values.get(key)); }
  async put(key, value) { this.values.set(key, structuredClone(value)); }
  async delete(key) { return this.values.delete(key); }
  async setAlarm(value) { this.alarmAt = value; }
  async deleteAlarm() { this.alarmAt = null; }
}
class Namespace {
  constructor(Type, env) { this.Type = Type; this.env = env; this.instances = new Map(); }
  idFromName(name) { return { name }; }
  get(id) {
    if (!this.instances.has(id.name)) {
      const state = { storage: new Storage() };
      this.instances.set(id.name, new this.Type(state, this.env));
    }
    const instance = this.instances.get(id.name);
    return { fetch: (input, init) => instance.fetch(input instanceof Request ? input : new Request(input, init)) };
  }
}
function env(extra = {}) {
  const value = { STUN_URL: "stun:stun.example.test:3478", ...extra };
  value.ROOMS = new Namespace(RendezvousRoom, value);
  value.RATE_LIMITERS = new Namespace(RateLimiter, value);
  return value;
}
function request(path, { method = "GET", body, headers = {}, ip = "203.0.113.10" } = {}) {
  const h = new Headers(headers);
  h.set("cf-connecting-ip", ip);
  if (body !== undefined && !h.has("content-type")) h.set("content-type", "application/json");
  return new Request("https://signaling.example.test" + path, {
    method, headers: h, body: body === undefined ? undefined : JSON.stringify(body)
  });
}
function auth(room, peer) {
  return { authorization: "Bearer " + room.roomSecret, "x-peer-id": peer };
}
async function createRoom(e, peer = A, ip) {
  const response = await worker.fetch(request("/v1/rooms", { method: "POST", body: { peerId: peer }, ip }), e);
  assert.equal(response.status, 201);
  return response.json();
}
async function joinRoom(e, room, peer = B) {
  return worker.fetch(request(`/v1/rooms/${room.roomId}/join`, {
    method: "POST", headers: auth(room, A), body: { peerId: peer }
  }), e);
}

test("creates a hosted room and responds to health checks", async () => {
  const e = env();
  const room = await createRoom(e);
  assert.match(room.roomId, /^[A-Za-z0-9_-]{20,40}$/);
  assert.match(room.roomSecret, /^[A-Za-z0-9_-]{40,64}$/);
  assert.ok(room.expiresAt > Date.now());
  const health = await worker.fetch(request("/healthz"), e);
  assert.deepEqual(await health.json(), { status: "ok", service: "cloudflare-workers-signaling" });
});

test("requires the bearer secret and allows exactly two peers", async () => {
  const e = env();
  const room = await createRoom(e);
  const unauthorized = await worker.fetch(request(`/v1/rooms/${room.roomId}/messages?wait=0`, {
    headers: { "x-peer-id": A }
  }), e);
  assert.equal(unauthorized.status, 401);
  const joined = await joinRoom(e, room);
  assert.equal(joined.status, 200);
  assert.equal((await joined.json()).otherPeerId, A);
  const full = await joinRoom(e, room, C);
  assert.equal(full.status, 409);
  assert.equal((await full.json()).error.code, "ROOM_FULL");
});

test("long-polls peer-joined and relays SDP without accepting file bytes", async () => {
  const e = env();
  const room = await createRoom(e);
  const pending = worker.fetch(request(`/v1/rooms/${room.roomId}/messages?after=0&wait=5000`, {
    headers: auth(room, A)
  }), e);
  await new Promise(resolve => setTimeout(resolve, 0));
  assert.equal((await joinRoom(e, room)).status, 200);
  const joined = await pending;
  const joinBody = await joined.json();
  assert.equal(joinBody.messages[0].type, "peer-joined");

  const sent = await worker.fetch(request(`/v1/rooms/${room.roomId}/messages`, {
    method: "POST", headers: auth(room, A),
    body: { toPeerId: B, type: "offer", payload: { sdp: "v=0\\r\\no=peer" } }
  }), e);
  assert.equal(sent.status, 202);
  const received = await worker.fetch(request(`/v1/rooms/${room.roomId}/messages?after=1&wait=0`, {
    headers: auth(room, B)
  }), e);
  const body = await received.json();
  assert.equal(body.messages[0].type, "offer");
  assert.equal(body.messages[0].payload.sdp, "v=0\\r\\no=peer");
  assert.equal("payloadBytes" in body.messages[0], false);
});

test("rejects invalid recipients and oversized signaling payloads", async () => {
  const e = env();
  const room = await createRoom(e);
  await joinRoom(e, room);
  const invalid = await worker.fetch(request(`/v1/rooms/${room.roomId}/messages`, {
    method: "POST", headers: auth(room, A),
    body: { toPeerId: C, type: "offer", payload: {} }
  }), e);
  assert.equal(invalid.status, 400);
  const oversized = await worker.fetch(request(`/v1/rooms/${room.roomId}/messages`, {
    method: "POST", headers: auth(room, A),
    body: { toPeerId: B, type: "offer", payload: { sdp: "x".repeat(50 * 1024) } }
  }), e);
  assert.equal(oversized.status, 413);
});

test("returns ExpressTURN long-term credentials to an authorized room member", async () => {
  const urls = [
    "turn:free.expressturn.com:3478?transport=udp",
    "turn:free.expressturn.com:3478?transport=tcp"
  ];
  const e = env({
    TURN_URLS: urls.join(","),
    TURN_USERNAME: "express-turn-test-user",
    TURN_PASSWORD: "express-turn-test-password"
  });
  const room = await createRoom(e);
  await joinRoom(e, room);

  const result = await worker.fetch(request(`/v1/rooms/${room.roomId}/turn-credentials`, {
    method: "POST", headers: auth(room, B)
  }), e);
  assert.equal(result.status, 200);

  const body = await result.json();
  assert.equal(body.turnAvailable, true);
  assert.equal(body.authType, "long-term");
  assert.equal(body.expiresAt, null);
  assert.ok(body.iceServers.some(server => server.urls === "stun:stun.example.test:3478"));
  const turnServer = body.iceServers.find(server => Array.isArray(server.urls));
  assert.deepEqual(turnServer.urls, urls);
  assert.equal(turnServer.username, "express-turn-test-user");
  assert.equal(turnServer.credential, "express-turn-test-password");
  assert.equal(turnServer.credentialType, "password");
});

test("rejects incomplete ExpressTURN configuration instead of silently omitting TURN", async () => {
  const e = env({
    TURN_URLS: "turn:free.expressturn.com:3478?transport=udp",
    TURN_USERNAME: "express-turn-test-user"
  });
  const room = await createRoom(e);
  await joinRoom(e, room);

  const result = await worker.fetch(request(`/v1/rooms/${room.roomId}/turn-credentials`, {
    method: "POST", headers: auth(room, B)
  }), e);
  assert.equal(result.status, 503);
  const body = await result.json();
  assert.equal(body.error.code, "TURN_CONFIGURATION_INCOMPLETE");
});

test("returns STUN-only by default and short-lived TURN REST credentials when configured", async () => {
  const e = env({
    TURN_SHARED_SECRET: "turn-shared-secret",
    TURN_PUBLIC_HOST: "turn.example.test",
    TURN_REALM: "example.test",
    TURN_PORT: "3478",
    TURN_TLS_PORT: "5349"
  });
  const room = await createRoom(e);
  await joinRoom(e, room);
  const result = await worker.fetch(request(`/v1/rooms/${room.roomId}/turn-credentials`, {
    method: "POST", headers: auth(room, B)
  }), e);
  const body = await result.json();
  assert.equal(body.turnAvailable, true);
  assert.ok(body.iceServers.some(server => server.urls === "stun:stun.example.test:3478"));
  assert.equal(JSON.stringify(body).includes("turn-shared-secret"), false);
});

test("keeps joined rendezvous rooms alive for long transfers but preserves the short invite window", async () => {
  const e = env({ ROOM_TTL_MS: "1000", ACTIVE_ROOM_TTL_MS: "2000" });
  const room = await createRoom(e);
  const joined = await joinRoom(e, room);
  assert.equal(joined.status, 200);
  const joinedBody = await joined.json();
  assert.ok(joinedBody.expiresAt > room.expiresAt);

  const poll = () => worker.fetch(request(
    `/v1/rooms/${room.roomId}/messages?after=100&wait=0`,
    { headers: auth(room, A) }
  ), e);

  // The invite expires, but the authenticated two-peer session is active.
  await new Promise(resolve => setTimeout(resolve, 1100));
  assert.equal((await poll()).status, 200);

  // Long-lived sessions renew their lease as either peer continues polling.
  await new Promise(resolve => setTimeout(resolve, 1100));
  assert.equal((await poll()).status, 200);
  await new Promise(resolve => setTimeout(resolve, 1100));
  assert.equal((await poll()).status, 200);
});

test("does not let an unauthenticated request renew an active room lease", async () => {
  const e = env({ ROOM_TTL_MS: "5000", ACTIVE_ROOM_TTL_MS: "800" });
  const room = await createRoom(e);
  assert.equal((await joinRoom(e, room)).status, 200);

  await new Promise(resolve => setTimeout(resolve, 450));
  const unauthorized = await worker.fetch(request(
    `/v1/rooms/${room.roomId}/messages?after=0&wait=0`,
    { headers: { "x-peer-id": A } }
  ), e);
  assert.equal(unauthorized.status, 401);

  await new Promise(resolve => setTimeout(resolve, 400));
  const expired = await worker.fetch(request(
    `/v1/rooms/${room.roomId}/messages?after=0&wait=0`,
    { headers: auth(room, A) }
  ), e);
  assert.equal(expired.status, 404);
});

test("shortens an active room lease after one peer leaves", async () => {
  const e = env({ ROOM_TTL_MS: "500", ACTIVE_ROOM_TTL_MS: "5000" });
  const room = await createRoom(e);
  assert.equal((await joinRoom(e, room)).status, 200);

  const left = await worker.fetch(request(`/v1/rooms/${room.roomId}/leave`, {
    method: "POST",
    headers: auth(room, B)
  }), e);
  assert.equal(left.status, 200);

  const peerLeft = await worker.fetch(request(
    `/v1/rooms/${room.roomId}/messages?after=1&wait=0`,
    { headers: auth(room, A) }
  ), e);
  const body = await peerLeft.json();
  assert.equal(body.messages.length, 1);
  assert.equal(body.messages[0].type, "peer-left");

  await new Promise(resolve => setTimeout(resolve, 550));
  const expired = await worker.fetch(request(
    `/v1/rooms/${room.roomId}/messages?after=1&wait=0`,
    { headers: auth(room, A) }
  ), e);
  assert.equal(expired.status, 404);
});

test("limits room creation per client IP and expires rooms", async () => {
  const e = env();
  for (let i = 0; i < 10; i++) await createRoom(e, A, "198.51.100.24");
  const limited = await worker.fetch(request("/v1/rooms", {
    method: "POST", body: { peerId: A }, ip: "198.51.100.24"
  }), e);
  assert.equal(limited.status, 429);

  const short = env({ ROOM_TTL_MS: "15" });
  const room = await createRoom(short);
  await new Promise(resolve => setTimeout(resolve, 25));
  const expired = await worker.fetch(request(`/v1/rooms/${room.roomId}/messages?wait=0`, {
    headers: auth(room, A)
  }), short);
  assert.equal(expired.status, 404);
});
