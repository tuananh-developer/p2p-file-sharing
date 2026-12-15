import { isIPv4 } from "node:net";
import { createSocket, type RemoteInfo, type Socket } from "node:dgram";
import { networkInterfaces } from "node:os";

export interface DiscoveredPeerSnapshot {
  peerId: string;
  deviceName: string;
  host: string;
  port: number;
  lastSeenAt: string;
}

interface DiscoveryIdentity {
  peerId: string;
  deviceName: string;
  port: number;
}

interface DiscoveryAnnouncement {
  protocol: "p2p-file-sharing";
  version: 1;
  type: "announce";
  peerId: string;
  deviceName: string;
  port: number;
}

const DISCOVERY_PORT = 37_612;
const ANNOUNCE_INTERVAL_MS = 3_000;
const PEER_TTL_MS = 15_000;
const MAX_DATAGRAM_BYTES = 4_096;
const MAX_DISCOVERED_PEERS = 100;
const UUID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;

function ipv4ToNumber(address: string): number | null {
  if (!isIPv4(address)) return null;
  return address.split(".").reduce((value, octet) => {
    const part = Number(octet);
    if (!Number.isInteger(part) || part < 0 || part > 255) return Number.NaN;
    return ((value * 256) + part) >>> 0;
  }, 0);
}

function numberToIpv4(value: number): string {
  return [
    (value >>> 24) & 255,
    (value >>> 16) & 255,
    (value >>> 8) & 255,
    value & 255,
  ].join(".");
}

function getBroadcastAddresses(): string[] {
  const addresses = new Set<string>();
  const interfaces = networkInterfaces();

  for (const entries of Object.values(interfaces)) {
    for (const entry of entries ?? []) {
      if (entry.internal || entry.family !== "IPv4") continue;
      const ip = ipv4ToNumber(entry.address);
      const mask = ipv4ToNumber(entry.netmask);
      if (ip === null || mask === null || mask === 0xffff_ffff) continue;

      const broadcast = numberToIpv4(((ip & mask) | (~mask >>> 0)) >>> 0);
      if (broadcast !== entry.address && broadcast !== "0.0.0.0") {
        addresses.add(broadcast);
      }
    }
  }

  // Fall back to the limited broadcast only when no interface supplied a
  // usable directed-broadcast address. Prefer per-interface broadcasts so a
  // multihomed host does not send duplicate announcements to every network.
  if (addresses.size === 0) addresses.add("255.255.255.255");
  return [...addresses];
}

function isSafeDeviceName(value: unknown): value is string {
  return typeof value === "string" &&
    value.trim().length > 0 &&
    value.length <= 64 &&
    !/[\u0000-\u001f\u007f]/.test(value);
}

export class PeerDiscoveryService {
  private socket: Socket | null = null;
  private announceTimer: NodeJS.Timeout | null = null;
  private expiryTimer: NodeJS.Timeout | null = null;
  private identity: DiscoveryIdentity | null = null;
  private lastErrorAtMs = 0;
  private readonly discovered = new Map<string, {
    snapshot: DiscoveredPeerSnapshot;
    lastSeenMs: number;
    lastPublishedMs: number;
  }>();

  constructor(
    private readonly publish: (event: string, data: Record<string, unknown>) => void,
  ) {}

  async start(identity: DiscoveryIdentity): Promise<void> {
    if (!UUID_PATTERN.test(identity.peerId) ||
        !isSafeDeviceName(identity.deviceName) ||
        !Number.isInteger(identity.port) ||
        identity.port < 1 ||
        identity.port > 65_535) {
      throw new Error("Invalid local identity for LAN peer discovery.");
    }

    await this.stop();
    this.identity = {
      peerId: identity.peerId.toLowerCase(),
      deviceName: identity.deviceName.trim(),
      port: identity.port,
    };

    // One application instance owns the discovery port. Do not share it with
    // unrelated processes, which could otherwise consume discovery datagrams.
    const socket = createSocket("udp4");
    this.socket = socket;
    socket.on("message", (message, remote) => this.handleMessage(message, remote));
    socket.on("error", (error) => {
      this.reportError(error);
      void this.stop();
    });

    await new Promise<void>((resolve, reject) => {
      const onListening = () => {
        socket.removeListener("error", onBindError);
        try {
          socket.setBroadcast(true);
          this.announce();
          this.announceTimer = setInterval(
            () => this.announce(),
            ANNOUNCE_INTERVAL_MS,
          );
          this.expiryTimer = setInterval(
            () => this.expireStalePeers(),
            ANNOUNCE_INTERVAL_MS,
          );
          this.publishSnapshot();
          resolve();
        } catch (error) {
          void this.stop();
          reject(error);
        }
      };
      const onBindError = (error: Error) => {
        socket.removeListener("listening", onListening);
        void this.stop();
        reject(error);
      };

      socket.once("listening", onListening);
      socket.once("error", onBindError);
      socket.bind(DISCOVERY_PORT, "0.0.0.0");
    });
  }

  updateDeviceName(deviceName: string): void {
    if (!this.identity || !isSafeDeviceName(deviceName)) return;
    this.identity = { ...this.identity, deviceName: deviceName.trim() };
    this.announce();
  }

  list(): DiscoveredPeerSnapshot[] {
    this.expireStalePeers(false);
    return [...this.discovered.values()]
      .map((entry) => entry.snapshot)
      .sort((left, right) =>
        left.deviceName.localeCompare(right.deviceName) ||
        left.host.localeCompare(right.host),
      );
  }

  async stop(): Promise<void> {
    if (this.announceTimer) clearInterval(this.announceTimer);
    if (this.expiryTimer) clearInterval(this.expiryTimer);
    this.announceTimer = null;
    this.expiryTimer = null;
    this.identity = null;

    const socket = this.socket;
    this.socket = null;
    if (socket) {
      await new Promise<void>((resolve) => {
        try {
          socket.close(() => resolve());
        } catch {
          resolve();
        }
      });
    }

    const hadPeers = this.discovered.size > 0;
    this.discovered.clear();
    if (hadPeers) this.publishSnapshot();
  }

  private announce(): void {
    const socket = this.socket;
    const identity = this.identity;
    if (!socket || !identity) return;

    const announcement: DiscoveryAnnouncement = {
      protocol: "p2p-file-sharing",
      version: 1,
      type: "announce",
      peerId: identity.peerId,
      deviceName: identity.deviceName,
      port: identity.port,
    };
    const packet = Buffer.from(JSON.stringify(announcement), "utf8");
    if (packet.byteLength > MAX_DATAGRAM_BYTES) return;

    for (const address of getBroadcastAddresses()) {
      socket.send(packet, DISCOVERY_PORT, address, (error) => {
        if (error) this.reportError(error);
      });
    }
  }

  private handleMessage(message: Buffer, remote: RemoteInfo): void {
    if (message.byteLength === 0 ||
        message.byteLength > MAX_DATAGRAM_BYTES ||
        !isIPv4(remote.address)) {
      return;
    }

    let value: unknown;
    try {
      value = JSON.parse(message.toString("utf8")) as unknown;
    } catch {
      return;
    }
    if (!value || typeof value !== "object" || Array.isArray(value)) return;

    const announcement = value as Partial<DiscoveryAnnouncement>;
    const identity = this.identity;
    if (!identity ||
        announcement.protocol !== "p2p-file-sharing" ||
        announcement.version !== 1 ||
        announcement.type !== "announce" ||
        typeof announcement.peerId !== "string" ||
        !UUID_PATTERN.test(announcement.peerId) ||
        announcement.peerId.toLowerCase() === identity.peerId ||
        !isSafeDeviceName(announcement.deviceName) ||
        !Number.isInteger(announcement.port) ||
        (announcement.port as number) < 1 ||
        (announcement.port as number) > 65_535) {
      return;
    }

    const peerId = announcement.peerId.toLowerCase();
    const now = Date.now();
    const existing = this.discovered.get(peerId);
    if (!existing && this.discovered.size >= MAX_DISCOVERED_PEERS) return;

    const deviceName = announcement.deviceName.trim();
    const changed = !existing ||
      existing.snapshot.deviceName !== deviceName ||
      existing.snapshot.host !== remote.address ||
      existing.snapshot.port !== announcement.port;
    if (existing) {
      existing.lastSeenMs = now;
      if (!changed && now - existing.lastPublishedMs < 1_000) return;
    }

    this.discovered.set(peerId, {
      lastSeenMs: now,
      lastPublishedMs: now,
      snapshot: {
        peerId,
        deviceName,
        // Use the actual UDP packet source address, not an address supplied
        // inside an unauthenticated discovery message.
        host: remote.address,
        port: announcement.port as number,
        lastSeenAt: new Date(now).toISOString(),
      },
    });
    this.publishSnapshot();
  }

  private expireStalePeers(emit = true): void {
    const now = Date.now();
    let changed = false;
    for (const [peerId, entry] of this.discovered) {
      if (now - entry.lastSeenMs > PEER_TTL_MS) {
        this.discovered.delete(peerId);
        changed = true;
      }
    }
    if (changed && emit) this.publishSnapshot();
  }

  private reportError(error: Error): void {
    const now = Date.now();
    if (now - this.lastErrorAtMs < 10_000) return;
    this.lastErrorAtMs = now;
    this.publish("peerDiscoveryError", { message: error.message });
  }

  private publishSnapshot(): void {
    this.publish("peerDiscoveryChanged", { peers: this.list() });
  }
}
