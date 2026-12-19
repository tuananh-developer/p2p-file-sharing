const PEER_ID = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;
const ROOM_ID = /^[A-Za-z0-9_-]{20,40}$/;
const SECRET = /^[A-Za-z0-9_-]{40,64}$/;
const TYPES = new Set(["offer", "answer", "ice-candidate", "hangup"]);
const MAX_BODY = 64 * 1024;
const MAX_PAYLOAD = 48 * 1024;
const MAX_MESSAGES = 512;
const MAX_SIGNAL_BYTES = 6 * 1024 * 1024;
const MAX_MESSAGES_PER_MINUTE = 240;
const MAX_ROOMS_PER_MINUTE = 10;
const ROOM_TTL = 10 * 60 * 1000; // Unjoined invite window.
const ACTIVE_ROOM_TTL = 24 * 60 * 60 * 1000; // Renewed while both peers poll.
const MAX_POLL = 20_000;
const encoder = new TextEncoder();

class HttpError extends Error {
  constructor(status, code, message) {
    super(message);
    this.status = status;
    this.code = code;
  }
}

function json(status, value, headers = {}) {
  return new Response(JSON.stringify(value), {
    status,
    headers: {
      "cache-control": "no-store",
      "content-type": "application/json; charset=utf-8",
      "x-content-type-options": "nosniff",
      ...headers
    }
  });
}

function fail(error) {
  const status = error instanceof HttpError ? error.status : 500;
  const code = error instanceof HttpError ? error.code : "INTERNAL_ERROR";
  const message = error instanceof HttpError ? error.message : "The signaling service could not process the request.";
  if (status >= 500) console.error("Signaling request failed:", error);
  return json(status, { error: { code, message } });
}

async function readJson(request) {
  if (!(request.headers.get("content-type") ?? "").toLowerCase().startsWith("application/json")) {
    throw new HttpError(415, "UNSUPPORTED_MEDIA_TYPE", "Content-Type must be application/json.");
  }
  const text = await request.text();
  if (!text) throw new HttpError(400, "EMPTY_BODY", "A JSON request body is required.");
  if (encoder.encode(text).byteLength > MAX_BODY) throw new HttpError(413, "BODY_TOO_LARGE", "Request body exceeds the 64 KiB limit.");
  try {
    const value = JSON.parse(text);
    if (!value || typeof value !== "object" || Array.isArray(value)) throw new Error("Expected object.");
    return value;
  } catch {
    throw new HttpError(400, "INVALID_JSON", "Request body must be a valid JSON object.");
  }
}

function peerId(value) {
  if (typeof value !== "string" || !PEER_ID.test(value)) throw new HttpError(400, "INVALID_PEER_ID", "peerId must be a UUID.");
  return value.toLowerCase();
}

function bearer(request) {
  const match = /^Bearer ([A-Za-z0-9_-]{40,64})$/.exec(request.headers.get("authorization") ?? "");
  if (!match) throw new HttpError(401, "UNAUTHORIZED", "A valid room bearer token is required.");
  return match[1];
}

function randomToken(length) {
  const bytes = crypto.getRandomValues(new Uint8Array(length));
  let binary = "";
  for (const byte of bytes) binary += String.fromCharCode(byte);
  return btoa(binary).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/g, "");
}

function hex(bytes) {
  return Array.from(bytes, byte => byte.toString(16).padStart(2, "0")).join("");
}

async function hash(value) {
  return hex(new Uint8Array(await crypto.subtle.digest("SHA-256", encoder.encode(value))));
}

function equal(a, b) {
  if (typeof a !== "string" || typeof b !== "string" || a.length !== b.length) return false;
  let diff = 0;
  for (let i = 0; i < a.length; i++) diff |= a.charCodeAt(i) ^ b.charCodeAt(i);
  return diff === 0;
}

function messagesFor(room, recipient, after) {
  return room.messages
    .filter(item => item.sequence > after && item.toPeerId === recipient)
    .map(({ payloadBytes, ...item }) => item);
}

function pollResponse(room, recipient, after) {
  const messages = messagesFor(room, recipient, after);
  return json(200, {
    messages,
    cursor: messages.length ? messages[messages.length - 1].sequence : after,
    expiresAt: room.expiresAt
  });
}

function pollCursor(url) {
  const a = url.searchParams.get("after") ?? "0";
  const w = url.searchParams.get("wait") ?? "20000";
  if (!/^\d+$/.test(a) || !/^\d+$/.test(w)) throw new HttpError(400, "INVALID_CURSOR", "after and wait must be non-negative integers.");
  const after = Number(a);
  const wait = Math.min(MAX_POLL, Number(w));
  if (!Number.isSafeInteger(after) || !Number.isSafeInteger(wait)) throw new HttpError(400, "INVALID_CURSOR", "Polling cursor or wait duration is out of range.");
  return { after, wait };
}

function corsOrigin(request, env) {
  const origin = request.headers.get("origin") ?? "";
  const allowed = typeof env.ALLOWED_ORIGINS === "string"
    ? env.ALLOWED_ORIGINS.split(",").map(value => value.trim()).filter(Boolean)
    : [];
  if (!allowed.length) return "*";
  if (!origin) return allowed[0];
  return allowed.includes(origin) ? origin : "null";
}

function withCors(response, origin) {
  const headers = new Headers(response.headers);
  headers.set("access-control-allow-origin", origin);
  headers.set("access-control-allow-headers", "authorization, content-type, x-peer-id");
  headers.set("access-control-allow-methods", "GET, POST, OPTIONS");
  headers.set("access-control-max-age", "600");
  headers.append("vary", "origin");
  return new Response(response.body, { status: response.status, headers });
}

async function turnConfig(peer, env) {
  const stun = typeof env.STUN_URL === "string" ? env.STUN_URL : "stun:stun.l.google.com:19302";
  const iceServers = stun ? [{ urls: stun }] : [];

  // ExpressTURN Free uses long-term username/password credentials.
  // These values are stored as Worker secrets and returned only to an
  // authenticated member of the short-lived rendezvous room.
  const turnUrls = typeof env.TURN_URLS === "string"
    ? env.TURN_URLS.split(",").map(value => value.trim()).filter(Boolean)
    : [];
  const turnUsername = typeof env.TURN_USERNAME === "string" ? env.TURN_USERNAME.trim() : "";
  const turnPassword = typeof env.TURN_PASSWORD === "string" ? env.TURN_PASSWORD : "";
  const hasStaticTurnConfig = turnUrls.length > 0 || turnUsername.length > 0 || turnPassword.length > 0;

  if (hasStaticTurnConfig) {
    if (!turnUrls.length || !turnUsername || !turnPassword) {
      throw new HttpError(
        503,
        "TURN_CONFIGURATION_INCOMPLETE",
        "Configure TURN_URLS, TURN_USERNAME and TURN_PASSWORD together."
      );
    }
    if (turnUrls.some(value => !/^turns?:[^\s,]+$/i.test(value))) {
      throw new HttpError(503, "TURN_URL_INVALID", "TURN_URLS must contain comma-separated turn: or turns: URLs.");
    }

    iceServers.push({
      urls: turnUrls,
      username: turnUsername,
      credential: turnPassword,
      credentialType: "password"
    });
    return {
      iceServers,
      turnAvailable: true,
      authType: "long-term",
      expiresAt: null
    };
  }

  // Backward compatibility for self-hosted coturn using REST shared-secret auth.
  const secret = typeof env.TURN_SHARED_SECRET === "string" ? env.TURN_SHARED_SECRET : "";
  const host = typeof env.TURN_PUBLIC_HOST === "string" ? env.TURN_PUBLIC_HOST : "";
  if (!secret || !host) return { iceServers, turnAvailable: false, expiresAt: null };

  const expiresAt = Math.floor(Date.now() / 1000) + 600;
  const username = expiresAt + ":" + peer;
  const key = await crypto.subtle.importKey("raw", encoder.encode(secret), { name: "HMAC", hash: "SHA-1" }, false, ["sign"]);
  const signature = new Uint8Array(await crypto.subtle.sign("HMAC", key, encoder.encode(username)));
  let binary = "";
  for (const byte of signature) binary += String.fromCharCode(byte);
  const port = Number(env.TURN_PORT ?? 3478);
  const tlsPort = Number(env.TURN_TLS_PORT ?? 5349);
  const urls = [
    `turn:${host}:${port}?transport=udp`,
    `turn:${host}:${port}?transport=tcp`
  ];
  if (tlsPort > 0) urls.push(`turns:${host}:${tlsPort}?transport=tcp`);
  iceServers.push({ urls, username, credential: btoa(binary), credentialType: "password" });
  return {
    iceServers,
    turnAvailable: true,
    authType: "shared-secret",
    realm: typeof env.TURN_REALM === "string" && env.TURN_REALM ? env.TURN_REALM : host,
    expiresAt: expiresAt * 1000
  };
}

export class RendezvousRoom {
  constructor(state, env) {
    this.storage = state.storage;
    this.env = env;
    this.pollers = new Map();
    this.queue = Promise.resolve();
  }

  async locked(fn) {
    const before = this.queue;
    let release;
    this.queue = new Promise(resolve => { release = resolve; });
    await before;
    try { return await fn(); } finally { release(); }
  }

  async fetch(request) {
    try {
      const url = new URL(request.url);
      if (url.pathname === "/_create" && request.method === "POST") {
        return await this.locked(() => this.create(request));
      }
      const action = url.pathname.slice(1);
      if (!["join", "messages", "leave", "turn-credentials"].includes(action)) {
        throw new HttpError(404, "NOT_FOUND", "Endpoint does not exist.");
      }
      if (action === "join" && request.method === "POST") {
        return await this.locked(async () => this.join(request, await this.room()));
      }
      if (action === "join") throw new HttpError(405, "METHOD_NOT_ALLOWED", "Use POST to join a room.");

      const peer = peerId(request.headers.get("x-peer-id"));
      if (action === "messages" && request.method === "POST") {
        return await this.locked(async () => {
          const room = await this.room();
          await this.authorize(request, room, peer);
          await this.renewActiveRoom(room);
          return this.send(request, room, peer);
        });
      }
      if (action === "leave" && request.method === "POST") {
        return await this.locked(async () => {
          const room = await this.room();
          await this.authorize(request, room, peer);
          return this.leave(room, peer);
        });
      }
      let room = await this.room();
      await this.authorize(request, room, peer);
      // Do not let unauthenticated requests extend an active room's lease.
      room = await this.renewActiveRoom(room);
      if (action === "messages" && request.method === "GET") return this.poll(request, room, peer, url);
      if (action === "turn-credentials" && request.method === "POST") return json(200, await turnConfig(peer, this.env));
      throw new HttpError(405, "METHOD_NOT_ALLOWED", "HTTP method is not supported for this endpoint.");
    } catch (error) {
      return fail(error);
    }
  }

  async create(request) {
    const body = await readJson(request);
    const peer = peerId(body.peerId);
    if (typeof body.roomId !== "string" || !ROOM_ID.test(body.roomId)) throw new HttpError(400, "INVALID_ROOM_ID", "A valid generated room ID is required.");
    if (typeof body.roomSecret !== "string" || !SECRET.test(body.roomSecret)) throw new HttpError(400, "INVALID_ROOM_SECRET", "A valid generated room secret is required.");
    const now = Date.now();
    const ttl = Number(this.env.ROOM_TTL_MS ?? ROOM_TTL);
    const inviteExpiresAt = now + (Number.isSafeInteger(ttl) && ttl > 0 ? ttl : ROOM_TTL);
    const room = {
      roomId: body.roomId,
      secretHash: await hash(body.roomSecret),
      createdAt: now,
      inviteExpiresAt,
      expiresAt: inviteExpiresAt,
      members: [{ peerId: peer, joinedAt: now }],
      messages: [],
      messageBytes: 0,
      messageTimes: {},
      nextSequence: 1
    };
    await this.storage.put("room", room);
    await this.storage.setAlarm(room.expiresAt);
    return json(201, { roomId: room.roomId, roomSecret: body.roomSecret, peerId: peer, expiresAt: room.inviteExpiresAt });
  }

  async room() {
    const room = await this.storage.get("room");
    if (!room || room.expiresAt <= Date.now()) {
      if (room) await this.expire();
      throw new HttpError(404, "ROOM_NOT_FOUND", "Rendezvous room does not exist or has expired.");
    }
    return room;
  }

  async renewActiveRoom(room) {
    if (room.members.length !== 2) return room;
    const activeTtl = Number(this.env.ACTIVE_ROOM_TTL_MS ?? ACTIVE_ROOM_TTL);
    const ttl = Number.isSafeInteger(activeTtl) && activeTtl > 0
      ? activeTtl
      : ACTIVE_ROOM_TTL;
    if (room.expiresAt < Date.now() + ttl / 2) {
      room.expiresAt = Date.now() + ttl;
      await this.storage.put("room", room);
      await this.storage.setAlarm(room.expiresAt);
    }
    return room;
  }

  async authorize(request, room, peer) {
    if (!equal(await hash(bearer(request)), room.secretHash)) throw new HttpError(401, "UNAUTHORIZED", "Room token is invalid.");
    if (!room.members.some(member => member.peerId === peer)) throw new HttpError(403, "NOT_A_ROOM_MEMBER", "This peer has not joined the rendezvous room.");
  }

  async join(request, room) {
    const body = await readJson(request);
    const peer = peerId(body.peerId);
    if (!equal(await hash(bearer(request)), room.secretHash)) throw new HttpError(401, "UNAUTHORIZED", "Room token is invalid.");
    if ((room.inviteExpiresAt ?? room.expiresAt) <= Date.now()) {
      throw new HttpError(410, "INVITE_EXPIRED", "This invite is no longer valid.");
    }
    const host = room.members[0]?.peerId;
    if (room.members.some(member => member.peerId === peer)) throw new HttpError(409, "PEER_ALREADY_JOINED", "This peer is already a room member.");
    if (room.members.length >= 2) throw new HttpError(409, "ROOM_FULL", "Rendezvous rooms support exactly two peers.");
    room.members.push({ peerId: peer, joinedAt: Date.now() });
    const activeTtl = Number(this.env.ACTIVE_ROOM_TTL_MS ?? ACTIVE_ROOM_TTL);
    room.expiresAt = Date.now() + (Number.isSafeInteger(activeTtl) && activeTtl > 0 ? activeTtl : ACTIVE_ROOM_TTL);
    await this.storage.put("room", room);
    await this.storage.setAlarm(room.expiresAt);
    await this.append(room, { fromPeerId: peer, toPeerId: host, type: "peer-joined", payload: {} });
    return json(200, { roomId: room.roomId, peerId: peer, otherPeerId: host, expiresAt: room.expiresAt });
  }

  async append(room, message) {
    const bytes = encoder.encode(JSON.stringify(message.payload ?? {})).byteLength;
    if (room.messageBytes + bytes > MAX_SIGNAL_BYTES) throw new HttpError(503, "SIGNALING_CAPACITY_REACHED", "The rendezvous room message buffer is full.");
    const stored = { sequence: room.nextSequence++, sentAt: Date.now(), ...message, payloadBytes: bytes };
    room.messages.push(stored);
    room.messageBytes += bytes;
    while (room.messages.length > MAX_MESSAGES) {
      const removed = room.messages.shift();
      room.messageBytes = Math.max(0, room.messageBytes - (removed?.payloadBytes ?? 0));
    }
    await this.storage.put("room", room);
    const waiter = this.pollers.get(stored.toPeerId);
    if (waiter && messagesFor(room, stored.toPeerId, waiter.after).length) {
      this.finish(stored.toPeerId, pollResponse(room, stored.toPeerId, waiter.after));
    }
    return stored;
  }

  async poll(request, room, peer, url) {
    const { after, wait } = pollCursor(url);
    if (messagesFor(room, peer, after).length || wait === 0) return pollResponse(room, peer, after);
    if (this.pollers.has(peer)) throw new HttpError(409, "POLL_ALREADY_ACTIVE", "Only one long-poll request per peer is allowed.");
    return new Promise(resolve => {
      const waiter = { after, resolve, timer: null, signal: request.signal, onAbort: null };
      waiter.onAbort = () => this.finish(peer, new Response(null, { status: 204 }));
      this.pollers.set(peer, waiter);
      waiter.signal?.addEventListener("abort", waiter.onAbort, { once: true });
      waiter.timer = setTimeout(async () => {
        try { this.finish(peer, pollResponse(await this.room(), peer, after)); }
        catch (error) { this.finish(peer, fail(error)); }
      }, wait);
      void this.room().then(latest => {
        if (messagesFor(latest, peer, after).length) this.finish(peer, pollResponse(latest, peer, after));
      }).catch(error => this.finish(peer, fail(error)));
    });
  }

  finish(peer, response) {
    const waiter = this.pollers.get(peer);
    if (!waiter) return;
    this.pollers.delete(peer);
    if (waiter.timer !== null) clearTimeout(waiter.timer);
    waiter.signal?.removeEventListener("abort", waiter.onAbort);
    waiter.resolve(response);
  }

  async send(request, room, peer) {
    const body = await readJson(request);
    const toPeer = typeof body.toPeerId === "string" ? body.toPeerId.toLowerCase() : "";
    if (!toPeer || toPeer === peer || !room.members.some(member => member.peerId === toPeer)) throw new HttpError(400, "INVALID_RECIPIENT", "toPeerId must identify the other room member.");
    if (typeof body.type !== "string" || !TYPES.has(body.type)) throw new HttpError(400, "INVALID_MESSAGE_TYPE", "Only offer, answer, ice-candidate and hangup are allowed.");
    if (!body.payload || typeof body.payload !== "object" || Array.isArray(body.payload)) throw new HttpError(400, "INVALID_PAYLOAD", "payload must be a JSON object.");
    if (encoder.encode(JSON.stringify(body.payload)).byteLength > MAX_PAYLOAD) throw new HttpError(413, "PAYLOAD_TOO_LARGE", "Signaling payload exceeds the 48 KiB limit.");

    const now = Date.now();
    const recent = (room.messageTimes[peer] ?? []).filter(time => time > now - 60_000);
    if (recent.length >= MAX_MESSAGES_PER_MINUTE) throw new HttpError(429, "MESSAGE_RATE_LIMITED", "This peer is sending signaling messages too quickly.");
    recent.push(now);
    room.messageTimes[peer] = recent;
    const message = await this.append(room, { fromPeerId: peer, toPeerId: toPeer, type: body.type, payload: body.payload });
    return json(202, { accepted: true, sequence: message.sequence });
  }

  async leave(room, peer) {
    room.members = room.members.filter(member => member.peerId !== peer);
    const remaining = room.members[0]?.peerId;
    if (remaining) {
      // Once a member leaves, there is no active two-peer transfer to renew.
      // Keep the room briefly so the remaining peer can receive peer-left,
      // but do not retain an otherwise dead room for the full active lease.
      const configuredTtl = Number(this.env.ROOM_TTL_MS ?? ROOM_TTL);
      const inviteTtl = Number.isSafeInteger(configuredTtl) && configuredTtl > 0
        ? configuredTtl
        : ROOM_TTL;
      room.expiresAt = Math.min(room.expiresAt, Date.now() + inviteTtl);
      await this.storage.put("room", room);
      await this.storage.setAlarm(room.expiresAt);
      await this.append(room, { fromPeerId: peer, toPeerId: remaining, type: "peer-left", payload: {} });
    } else {
      await this.expire();
    }
    return json(200, { left: true });
  }

  async expire() {
    await this.storage.delete("room");
    await this.storage.deleteAlarm();
    for (const [peer] of this.pollers) {
      this.finish(peer, json(410, { error: { code: "ROOM_EXPIRED", message: "This rendezvous room has expired." } }));
    }
  }

  async alarm() {
    return this.locked(async () => {
      const room = await this.storage.get("room");
      if (!room) return;
      if (room.expiresAt > Date.now()) return this.storage.setAlarm(room.expiresAt);
      await this.expire();
    });
  }
}

export class RateLimiter {
  constructor(state) {
    this.storage = state.storage;
    this.queue = Promise.resolve();
  }

  async fetch(request) {
    if (new URL(request.url).pathname !== "/_consume" || request.method !== "POST") return json(404, { error: { code: "NOT_FOUND", message: "Endpoint does not exist." } });
    const before = this.queue;
    let release;
    this.queue = new Promise(resolve => { release = resolve; });
    await before;
    try {
      const now = Date.now();
      const events = (await this.storage.get("events") ?? []).filter(time => time > now - 60_000);
      if (events.length >= MAX_ROOMS_PER_MINUTE) {
        await this.storage.put("events", events);
        await this.storage.setAlarm(events[0] + 60_000);
        return json(429, { error: { code: "ROOM_CREATION_RATE_LIMITED", message: "Too many invite rooms were created from this client. Try again later." } });
      }
      events.push(now);
      await this.storage.put("events", events);
      await this.storage.setAlarm(events[0] + 60_000);
      return json(200, { accepted: true });
    } finally { release(); }
  }

  async alarm() {
    const now = Date.now();
    const events = (await this.storage.get("events") ?? []).filter(time => time > now - 60_000);
    if (!events.length) {
      await this.storage.delete("events");
      await this.storage.deleteAlarm();
      return;
    }
    await this.storage.put("events", events);
    await this.storage.setAlarm(events[0] + 60_000);
  }
}

export default {
  async fetch(request, env) {
    const origin = corsOrigin(request, env);
    try {
      if (request.method === "OPTIONS") return withCors(new Response(null, { status: 204 }), origin);
      const url = new URL(request.url);
      if (request.method === "GET" && url.pathname === "/healthz") return withCors(json(200, { status: "ok", service: "cloudflare-workers-signaling" }), origin);

      if (request.method === "POST" && url.pathname === "/v1/rooms") {
        const body = await readJson(request);
        const peer = peerId(body.peerId);
        const ip = request.headers.get("cf-connecting-ip") ?? "unknown";
        const limiterId = env.RATE_LIMITERS.idFromName(ip);
        const limited = await env.RATE_LIMITERS.get(limiterId).fetch("https://rate-limiter.internal/_consume", { method: "POST" });
        if (!limited.ok) return withCors(limited, origin);

        const id = randomToken(18);
        const secret = randomToken(32);
        const stub = env.ROOMS.get(env.ROOMS.idFromName(id));
        const created = await stub.fetch("https://room.internal/_create", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ peerId: peer, roomId: id, roomSecret: secret })
        });
        if (!created.ok) return withCors(created, origin);
        return withCors(json(201, { ...(await created.json()), roomId: id, roomSecret: secret, peerId: peer }), origin);
      }

      const match = /^\/v1\/rooms\/([A-Za-z0-9_-]{20,40})\/(join|messages|leave|turn-credentials)$/.exec(url.pathname);
      if (!match || !ROOM_ID.test(match[1])) return withCors(json(404, { error: { code: "NOT_FOUND", message: "Endpoint does not exist." } }), origin);
      const stub = env.ROOMS.get(env.ROOMS.idFromName(match[1]));
      const internal = new URL(request.url);
      internal.protocol = "https:";
      internal.host = "room.internal";
      internal.pathname = "/" + match[2];
      const forwarded = new Request(internal, request);
      return withCors(await stub.fetch(forwarded), origin);
    } catch (error) {
      return withCors(fail(error), origin);
    }
  }
};
