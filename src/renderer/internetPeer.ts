import type {
  InternetReceiveHandle,
  InternetSharedFileHandle,
} from "../shared/contracts";

const PREFIX = "p2pfs1.";
const CHUNK_BYTES = 48 * 1024;
// A chunk is one ordered DataChannel message. Keeping its identity, offset,
// and bytes in the same frame prevents a disconnect between a JSON header and
// its binary payload from poisoning the next resumed chunk.
const CHUNK_FRAME_MAGIC = 0x3153464d; // "MFS1" in little-endian byte order.
const CHUNK_FRAME_HEADER_BYTES = 4 + 8 + 36; // magic + float64 offset + UUID.
const WINDOW_BYTES = CHUNK_BYTES * 4;
const MAX_FILE_BYTES = 50 * 1024 * 1024 * 1024;
const CONNECTION_LOSS_GRACE_MS = 12_000;
const TRANSFER_STALL_TIMEOUT_MS = 45_000;

export type IceTransportPolicyMode = "all" | "relay";
export type IceSelectedRoute = "DIRECT" | "RELAY" | "UNKNOWN";

export interface InternetSessionSnapshot {
  status:
    | "IDLE"
    | "SIGNALING"
    | "CONNECTING"
    | "VERIFYING"
    | "RECONNECTING"
    | "CONNECTED"
    | "CLOSED"
    | "FAILED";
  invite: string | null;
  authenticationCode: string | null;
  localConfirmed: boolean;
  remoteConfirmed: boolean;
  secure: boolean;
  detail: string;
  iceTransportPolicy: IceTransportPolicyMode;
  selectedRoute: IceSelectedRoute;
  localCandidateType: string | null;
  remoteCandidateType: string | null;
}

export interface InternetIncomingFileOffer {
  transferId: string;
  fileName: string;
  size: number;
  sha256: string;
  resumeOffset: number;
}

export interface InternetTransferProgress {
  transferId: string;
  fileName: string;
  direction: "SENDING" | "RECEIVING";
  transferredBytes: number;
  totalBytes: number;
  status:
    | "OFFERED"
    | "TRANSFERRING"
    | "RECONNECTING"
    | "COMPLETED"
    | "FAILED"
    | "CANCELLED"
    | "INTERRUPTED";
  detail: string;
}

interface Invite {
  version: 1;
  signalingUrl: string;
  roomId: string;
  roomSecret: string;
  hostPeerId: string;
  expiresAt: number;
  iceTransportPolicy?: IceTransportPolicyMode;
}

interface SignalMessage {
  sequence: number;
  type: string;
  fromPeerId: string;
  toPeerId: string;
  payload: Record<string, unknown>;
}

interface FileAdapter {
  openSharedFile(fileName: string): Promise<InternetSharedFileHandle>;
  readSharedFileChunk(input: {
    handleId: string;
    offset: number;
    length: number;
  }): Promise<Uint8Array>;
  closeSharedFile(handleId: string): Promise<void>;
  getResumeOffset(input: {
    transferId: string;
    fileName: string;
    size: number;
    sha256: string;
  }): Promise<number>;
  beginReceive(input: {
    transferId: string;
    fileName: string;
    size: number;
    sha256: string;
  }): Promise<InternetReceiveHandle | null>;
  writeReceivedChunk(input: {
    handleId: string;
    offset: number;
    chunk: Uint8Array;
  }): Promise<{
    nextOffset: number;
    committedOffset: number;
  }>;
  completeReceive(input: {
    handleId: string;
    sha256: string;
  }): Promise<{ fileName: string; size: number; sha256: string }>;
  abortReceive(handleId: string): Promise<void>;
  suspendReceive(handleId: string): Promise<void>;
}

interface Callbacks {
  onState(snapshot: InternetSessionSnapshot): void;
  onIncomingFile(offer: InternetIncomingFileOffer | null): void;
  onProgress(progress: InternetTransferProgress | null): void;
  onError(message: string): void;
}

interface Outgoing {
  id: string;
  handleId: string;
  name: string;
  size: number;
  hash: string;
  offset: number;
  acked: number;
  pumping: boolean;
  cancelled: boolean;
  endSent: boolean;
}

interface Incoming {
  id: string;
  handleId: string;
  name: string;
  size: number;
  hash: string;
  offset: number;
  acknowledgedOffset: number;
  resumeRequestPending: boolean;
}

function normalizeUrl(value: string): string {
  let url: URL;
  try {
    url = new URL(value.trim());
  } catch {
    throw new Error("Signaling URL must be a valid HTTPS URL.");
  }
  const localHttp =
    url.protocol === "http:" &&
    (url.hostname === "localhost" || url.hostname === "127.0.0.1");
  if (url.protocol !== "https:" && !localHttp) {
    throw new Error(
      "Signaling URL must use HTTPS (HTTP is allowed only for localhost testing).",
    );
  }
  if (url.username || url.password || url.search || url.hash) {
    throw new Error(
      "Signaling URL must not contain credentials, query parameters or a fragment.",
    );
  }
  return url.origin + url.pathname.replace(/\/+$/, "");
}

function encodeInvite(invite: Invite): string {
  const bytes = new TextEncoder().encode(JSON.stringify(invite));
  let binary = "";
  for (const byte of bytes) binary += String.fromCharCode(byte);
  return (
    PREFIX +
    btoa(binary).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/g, "")
  );
}

function decodeInvite(value: string): Invite {
  const text = value.trim();
  if (!text.startsWith(PREFIX) || text.length > 4096) {
    throw new Error("Invite code is invalid or too long.");
  }
  const encoded = text
    .slice(PREFIX.length)
    .replace(/-/g, "+")
    .replace(/_/g, "/");
  let valueObject: unknown;
  try {
    const binary = atob(encoded + "=".repeat((4 - (encoded.length % 4)) % 4));
    const bytes = Uint8Array.from(binary, (item) => item.charCodeAt(0));
    valueObject = JSON.parse(new TextDecoder().decode(bytes));
  } catch {
    throw new Error("Invite code could not be decoded.");
  }
  if (!valueObject || typeof valueObject !== "object")
    throw new Error("Invite payload is invalid.");
  const invite = valueObject as Partial<Invite>;
  if (
    invite.version !== 1 ||
    typeof invite.signalingUrl !== "string" ||
    typeof invite.roomId !== "string" ||
    !/^[A-Za-z0-9_-]{20,40}$/.test(invite.roomId) ||
    typeof invite.roomSecret !== "string" ||
    !/^[A-Za-z0-9_-]{40,64}$/.test(invite.roomSecret) ||
    typeof invite.hostPeerId !== "string" ||
    !/^[0-9a-f-]{36}$/i.test(invite.hostPeerId) ||
    (invite.iceTransportPolicy !== undefined &&
      invite.iceTransportPolicy !== "all" &&
      invite.iceTransportPolicy !== "relay") ||
    typeof invite.expiresAt !== "number" ||
    !Number.isSafeInteger(invite.expiresAt) ||
    invite.expiresAt <= Date.now()
  ) {
    throw new Error("Invite code is malformed or expired.");
  }
  return {
    version: 1,
    signalingUrl: normalizeUrl(invite.signalingUrl),
    roomId: invite.roomId,
    roomSecret: invite.roomSecret,
    hostPeerId: invite.hostPeerId.toLowerCase(),
    expiresAt: invite.expiresAt,
    // Older invite codes do not contain a policy; keep them compatible with Auto.
    iceTransportPolicy: invite.iceTransportPolicy ?? "all",
  };
}

function errorText(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function isTurnServer(server: RTCIceServer): boolean {
  const urls = Array.isArray(server.urls) ? server.urls : [server.urls];
  return urls.some(
    (url) => typeof url === "string" && /^turns?:/i.test(url.trim()),
  );
}

async function stableTransferId(
  fileName: string,
  size: number,
  sha256: string,
): Promise<string> {
  const identity = new TextEncoder().encode(
    "p2p-file-sharing-internet-resume-v1\\0" +
      fileName +
      "\\0" +
      size +
      "\\0" +
      sha256.toLowerCase(),
  );
  const digest = new Uint8Array(
    await crypto.subtle.digest("SHA-256", identity),
  );
  const hex = Array.from(digest, (byte) =>
    byte.toString(16).padStart(2, "0"),
  ).join("");
  const value = hex.slice(0, 32).split("");
  value[12] = "4";
  value[16] = ((Number.parseInt(value[16] ?? "0", 16) & 0x3) | 0x8).toString(
    16,
  );
  const compact = value.join("");
  return (
    compact.slice(0, 8) +
    "-" +
    compact.slice(8, 12) +
    "-" +
    compact.slice(12, 16) +
    "-" +
    compact.slice(16, 20) +
    "-" +
    compact.slice(20)
  );
}

export type ChunkDeliveryDisposition = "NEXT" | "DUPLICATE" | "RESYNC" | "INVALID";

/**
 * Classify a frame against the receiver's current contiguous byte offset.
 * A reliable DataChannel can still expose an already-in-flight message around
 * an ICE/DataChannel recovery boundary, so duplicate ranges must be idempotent.
 */
export function classifyChunkDelivery(
  expectedOffset: number,
  receivedOffset: number,
  chunkLength: number,
): ChunkDeliveryDisposition {
  if (
    !Number.isSafeInteger(expectedOffset) ||
    expectedOffset < 0 ||
    !Number.isSafeInteger(receivedOffset) ||
    receivedOffset < 0 ||
    !Number.isSafeInteger(chunkLength) ||
    chunkLength < 1
  ) {
    return "INVALID";
  }
  const end = receivedOffset + chunkLength;
  if (!Number.isSafeInteger(end)) return "INVALID";
  if (receivedOffset === expectedOffset) return "NEXT";
  if (end <= expectedOffset) return "DUPLICATE";
  return "RESYNC";
}

/**
 * Cumulative ACKs are monotonic within a transfer window. An older ACK or an
 * ACK beyond the current send window may have crossed a resume boundary.
 */
export function classifyCumulativeAck(
  acknowledgedOffset: number,
  sentOffset: number,
  nextOffset: number,
): "ADVANCE" | "STALE" | "FUTURE" | "INVALID" {
  if (
    !Number.isSafeInteger(acknowledgedOffset) ||
    acknowledgedOffset < 0 ||
    !Number.isSafeInteger(sentOffset) ||
    sentOffset < 0 ||
    !Number.isSafeInteger(nextOffset) ||
    nextOffset < 0
  ) {
    return "INVALID";
  }
  if (nextOffset <= acknowledgedOffset) return "STALE";
  if (nextOffset > sentOffset) return "FUTURE";
  return "ADVANCE";
}

function parseFingerprint(sdp: string): string {
  const match = /^a=fingerprint:sha-256\s+([0-9a-f:]+)\s*$/im.exec(sdp);
  if (!match?.[1])
    throw new Error("Could not read the DTLS SHA-256 fingerprint.");
  const value = match[1].replace(/:/g, "").toUpperCase();
  if (!/^[0-9A-F]{64}$/.test(value))
    throw new Error("The DTLS fingerprint is invalid.");
  return value;
}

async function safetyCode(first: string, second: string): Promise<string> {
  const data = new TextEncoder().encode([first, second].sort().join(":"));
  const digest = new Uint8Array(await crypto.subtle.digest("SHA-256", data));
  const digits = (new DataView(digest.buffer).getUint32(0, false) % 100_000_000)
    .toString()
    .padStart(8, "0");
  return digits.slice(0, 4) + "-" + digits.slice(4);
}

interface IceDiagnosticStats {
  id: string;
  type: string;
  state?: string;
  nominated?: boolean;
  selectedCandidatePairId?: string;
  localCandidateId?: string;
  remoteCandidateId?: string;
  candidateType?: string;
  address?: string;
  ip?: string;
  port?: number;
  protocol?: string;
  url?: string;
  relayProtocol?: string;
  relatedAddress?: string;
  relatedPort?: number;
  tcpType?: string;
  foundation?: string;
  priority?: number;
  usernameFragment?: string;
  bytesSent?: number;
  bytesReceived?: number;
  packetsSent?: number;
  packetsReceived?: number;
  requestsSent?: number;
  requestsReceived?: number;
  responsesSent?: number;
  responsesReceived?: number;
  consentRequestsSent?: number;
  totalRoundTripTime?: number;
  currentRoundTripTime?: number;
  availableOutgoingBitrate?: number;
  writable?: boolean;
  readable?: boolean;
  iceRole?: string;
  dtlsState?: string;
}

interface IceCandidateLogRow {
  foundation?: string;
  component?: string;
  protocol?: string;
  priority?: number;
  address?: string;
  port?: number;
  candidateType?: string;
  relatedAddress?: string;
  relatedPort?: number;
  tcpType?: string;
}

function parseIceCandidate(candidate: string): IceCandidateLogRow | null {
  const fields = candidate.trim().replace(/^a=/, "").split(/\s+/);
  const foundation = fields[0];
  const component = fields[1];
  const protocol = fields[2];
  const address = fields[4];
  const port = fields[5];
  const candidateType = fields[7];

  if (
    !foundation?.startsWith("candidate:") ||
    !component ||
    !protocol ||
    !address ||
    !port ||
    fields[6] !== "typ" ||
    !candidateType
  ) {
    return null;
  }

  const extensions: Record<string, string> = {};
  for (let index = 8; index + 1 < fields.length; index += 2) {
    const key = fields[index];
    const value = fields[index + 1];
    if (key && value) extensions[key] = value;
  }

  const priority = Number(fields[3]);
  const portNumber = Number(port);
  const relatedPort = extensions.rport ? Number(extensions.rport) : undefined;

  return {
    foundation: foundation.slice("candidate:".length),
    component,
    protocol: protocol.toLowerCase(),
    priority: Number.isFinite(priority) ? priority : undefined,
    address,
    port: Number.isFinite(portNumber) ? portNumber : undefined,
    candidateType,
    relatedAddress: extensions.raddr,
    relatedPort:
      relatedPort !== undefined && Number.isFinite(relatedPort)
        ? relatedPort
        : undefined,
    tcpType: extensions.tcptype,
  };
}

function readSdpCandidates(sdp: string | undefined): IceCandidateLogRow[] {
  if (!sdp) return [];
  return sdp
    .split(/\r?\n/)
    .filter((line) => line.startsWith("a=candidate:"))
    .map(parseIceCandidate)
    .filter((candidate): candidate is IceCandidateLogRow => candidate !== null);
}

function stripSdpCandidates(sdp: string): string {
  return sdp
    .split(/\r?\n/)
    .filter(
      (line) =>
        !/^a=candidate:/i.test(line) && !/^a=end-of-candidates\s*$/i.test(line),
    )
    .join("\r\n");
}

function summarizeCandidateTypes(
  candidates: IceCandidateLogRow[],
): Record<string, number> {
  return candidates.reduce<Record<string, number>>((counts, candidate) => {
    const type = candidate.candidateType ?? "unknown";
    counts[type] = (counts[type] ?? 0) + 1;
    return counts;
  }, {});
}

function logSdpIceCandidates(
  connection: RTCPeerConnection,
  reason: string,
): void {
  const localRows = readSdpCandidates(connection.localDescription?.sdp);
  const remoteRows = readSdpCandidates(connection.remoteDescription?.sdp);

  console.info("[ICE SDP candidate summary]", {
    reason,
    signalingState: connection.signalingState,
    localCandidateCount: localRows.length,
    localCandidateTypes: summarizeCandidateTypes(localRows),
    remoteCandidateCount: remoteRows.length,
    remoteCandidateTypes: summarizeCandidateTypes(remoteRows),
    localEndOfCandidates:
      connection.localDescription?.sdp?.includes("a=end-of-candidates") ??
      false,
    remoteEndOfCandidates:
      connection.remoteDescription?.sdp?.includes("a=end-of-candidates") ??
      false,
  });

  if (localRows.length > 0) {
    console.info("[ICE local SDP candidates]");
    console.table(localRows);
  }
  if (remoteRows.length > 0) {
    console.info("[ICE remote SDP candidates]");
    console.table(remoteRows);
  }
}

function logIceDiagnostics(
  connection: RTCPeerConnection,
  reason: string,
): void {
  void connection
    .getStats()
    .then((report) => {
      const records = Array.from(
        report.values(),
      ) as unknown as IceDiagnosticStats[];
      const recordsById = new Map(records.map((record) => [record.id, record]));
      const selectedPairIds = new Set(
        records
          .filter((record) => record.type === "transport")
          .map((record) => record.selectedCandidatePairId)
          .filter((id): id is string => typeof id === "string"),
      );

      const pairs = records.filter(
        (record) => record.type === "candidate-pair",
      );
      const pairRows = pairs.map((pair) => {
        const local = pair.localCandidateId
          ? recordsById.get(pair.localCandidateId)
          : undefined;
        const remote = pair.remoteCandidateId
          ? recordsById.get(pair.remoteCandidateId)
          : undefined;
        const selected =
          selectedPairIds.has(pair.id) ||
          (selectedPairIds.size === 0 &&
            pair.nominated === true &&
            pair.state === "succeeded");

        return {
          id: pair.id,
          selected,
          state: pair.state ?? "unknown",
          nominated: pair.nominated ?? false,
          writable: pair.writable,
          readable: pair.readable,
          localType: local?.candidateType ?? "unknown",
          localAddress: local?.address ?? local?.ip ?? "unavailable",
          localPort: local?.port,
          localProtocol: local?.protocol,
          localRelayProtocol: local?.relayProtocol,
          remoteType: remote?.candidateType ?? "unknown",
          remoteAddress: remote?.address ?? remote?.ip ?? "unavailable",
          remotePort: remote?.port,
          remoteProtocol: remote?.protocol,
          requestsSent: pair.requestsSent,
          requestsReceived: pair.requestsReceived,
          responsesSent: pair.responsesSent,
          responsesReceived: pair.responsesReceived,
          consentRequestsSent: pair.consentRequestsSent,
          packetsSent: pair.packetsSent,
          packetsReceived: pair.packetsReceived,
          bytesSent: pair.bytesSent,
          bytesReceived: pair.bytesReceived,
          totalRoundTripTime: pair.totalRoundTripTime,
          currentRoundTripTime: pair.currentRoundTripTime,
          availableOutgoingBitrate: pair.availableOutgoingBitrate,
          priority: pair.priority,
        };
      });

      const candidateRows = records
        .filter(
          (record) =>
            record.type === "local-candidate" ||
            record.type === "remote-candidate",
        )
        .map((candidate) => ({
          side: candidate.type === "local-candidate" ? "local" : "remote",
          id: candidate.id,
          type: candidate.candidateType,
          address: candidate.address ?? candidate.ip ?? "unavailable",
          port: candidate.port,
          protocol: candidate.protocol,
          relayProtocol: candidate.relayProtocol,
          relatedAddress: candidate.relatedAddress,
          relatedPort: candidate.relatedPort,
          tcpType: candidate.tcpType,
          foundation: candidate.foundation,
          priority: candidate.priority,
          url: candidate.url,
        }));

      const transportRows = records
        .filter((record) => record.type === "transport")
        .map((transport) => ({
          id: transport.id,
          selectedCandidatePairId: transport.selectedCandidatePairId,
          iceRole: transport.iceRole,
          dtlsState: transport.dtlsState,
          bytesSent: transport.bytesSent,
          bytesReceived: transport.bytesReceived,
          packetsSent: transport.packetsSent,
          packetsReceived: transport.packetsReceived,
        }));

      const pairStateCounts = pairs.reduce<Record<string, number>>(
        (counts, pair) => {
          const state = pair.state ?? "unknown";
          counts[state] = (counts[state] ?? 0) + 1;
          return counts;
        },
        {},
      );

      console.info("[ICE diagnostics]", {
        reason,
        timestamp: new Date().toISOString(),
        signalingState: connection.signalingState,
        iceGatheringState: connection.iceGatheringState,
        iceConnectionState: connection.iceConnectionState,
        connectionState: connection.connectionState,
        candidatePairCount: pairs.length,
        candidatePairStates: pairStateCounts,
        succeededPairCount: pairs.filter((pair) => pair.state === "succeeded")
          .length,
        nominatedPairCount: pairs.filter((pair) => pair.nominated === true)
          .length,
        selectedPairCount: pairRows.filter((pair) => pair.selected).length,
      });

      console.info("[ICE candidate stats]");
      console.table(candidateRows);
      console.info("[ICE candidate-pair stats]");
      console.table(pairRows);
      console.info("[ICE transport stats]");
      console.table(transportRows);

      const selectedRows = pairRows.filter((pair) => pair.selected);
      if (selectedRows.length > 0) {
        console.info("[ICE selected candidate pair]", selectedRows);
      } else {
        console.warn(
          "[ICE selected candidate pair] No selected pair is available yet.",
          {
            candidatePairCount: pairs.length,
            succeededPairCount: pairs.filter(
              (pair) => pair.state === "succeeded",
            ).length,
            nominatedPairCount: pairs.filter((pair) => pair.nominated === true)
              .length,
          },
        );
      }
    })
    .catch((error: unknown) => {
      console.warn("[ICE diagnostics] getStats() failed:", error);
    });
}

function scheduleIceDiagnostics(
  connection: RTCPeerConnection,
  reason: string,
): void {
  for (const delay of [0, 1_000, 3_000]) {
    window.setTimeout(() => {
      const label = delay === 0 ? reason : reason + " (+" + delay + "ms)";
      logIceDiagnostics(connection, label);
      logSdpIceCandidates(connection, label);
    }, delay);
  }
}

export class InternetPeerSession {
  private readonly peerId: string;
  private readonly files: FileAdapter;
  private readonly callbacks: Callbacks;
  private serverUrl = "";
  private roomId = "";
  private roomSecret = "";
  private remotePeerId = "";
  private inviteCode: string | null = null;
  private iceTransportPolicy: IceTransportPolicyMode = "all";
  private selectedRoute: IceSelectedRoute = "UNKNOWN";
  private localCandidateType: string | null = null;
  private remoteCandidateType: string | null = null;
  private pc: RTCPeerConnection | null = null;
  private channel: RTCDataChannel | null = null;
  private pollAbort: AbortController | null = null;
  private closed = false;
  private isInitiator = false;
  private reconnecting = false;
  private reconnectAttempts = 0;
  private reconnectInFlight = false;
  private forceIceRestart = false;
  private iceGeneration = 0;
  private channelRecoveryNeeded = false;
  private transferSyncPending = false;
  private transferSyncInFlight = false;
  private outgoingPumpPending = false;
  // A sender must not emit another chunk after reconnect until the receiver
  // has supplied the authoritative resume offset for the recovered channel.
  private outgoingResumePending = false;
  // Transfer messages that race a DTLS identity refresh are deferred instead
  // of being treated as a fatal peer/protocol violation.
  private deferredControlMessages: Record<string, unknown>[] = [];
  private failureMessage: string | null = null;
  private readonly completedTransferIds = new Set<string>();
  private offerStarted = false;
  private cursor = 0;
  private messageQueue: Promise<void> = Promise.resolve();
  private safetyRefreshPromise: Promise<void> | null = null;
  private safetyRefreshQueue: Promise<void> = Promise.resolve();
  private authCode: string | null = null;
  private localConfirmed = false;
  private remoteConfirmed = false;
  private incomingOffer: InternetIncomingFileOffer | null = null;
  private incoming: Incoming | null = null;
  private outgoing: Outgoing | null = null;
  private pendingChunk: { id: string; offset: number; length: number } | null =
    null;
  private localDescriptionSignaled = false;
  private pendingLocalCandidates: Array<RTCIceCandidateInit | null> = [];
  private localCandidateSendQueue: Promise<void> = Promise.resolve();
  private signalSendQueue: Promise<void> = Promise.resolve();
  private connectionLossTimer: number | null = null;
  private transferStallTimer: number | null = null;

  constructor(peerId: string, files: FileAdapter, callbacks: Callbacks) {
    if (!/^[0-9a-f-]{36}$/i.test(peerId))
      throw new Error("Local peer ID is invalid.");
    this.peerId = peerId.toLowerCase();
    this.files = files;
    this.callbacks = callbacks;
  }

  snapshot(): InternetSessionSnapshot {
    const verified = this.localConfirmed && this.remoteConfirmed;
    const connected = this.channel?.readyState === "open";
    const secure = verified && !this.reconnecting && connected;
    return {
      status: this.closed
        ? "CLOSED"
        : this.reconnecting
          ? "RECONNECTING"
          : secure
            ? "CONNECTED"
            : this.authCode
              ? "VERIFYING"
              : connected
                ? "CONNECTING"
                : this.roomId
                  ? "SIGNALING"
                  : "IDLE",
      invite: this.inviteCode,
      authenticationCode: this.authCode,
      localConfirmed: this.localConfirmed,
      remoteConfirmed: this.remoteConfirmed,
      secure,
      iceTransportPolicy: this.iceTransportPolicy,
      selectedRoute: this.selectedRoute,
      localCandidateType: this.localCandidateType,
      remoteCandidateType: this.remoteCandidateType,
      detail: this.closed
        ? "Internet peer session closed."
        : this.reconnecting
          ? "Network interrupted. Automatically restoring the secure peer connection."
          : secure
            ? "DTLS-encrypted DataChannel verified by matching safety codes."
            : this.authCode
              ? "Compare the safety code with the other person before confirming."
              : connected
                ? "Data channel open; waiting for peer identity verification."
                : this.roomId
                  ? "Waiting for peer and ICE connectivity."
                  : "No Internet peer session.",
    };
  }

  private publish(): void {
    this.callbacks.onState(this.snapshot());
  }

  private clearConnectionLossTimer(): void {
    if (this.connectionLossTimer === null) return;
    window.clearTimeout(this.connectionLossTimer);
    this.connectionLossTimer = null;
  }

  private scheduleIceRestart(delayMs: number): void {
    if (
      this.closed ||
      !this.isInitiator ||
      !this.reconnecting ||
      this.connectionLossTimer !== null
    ) {
      return;
    }

    this.connectionLossTimer = window.setTimeout(() => {
      this.connectionLossTimer = null;
      void this.attemptIceRestart();
    }, delayMs);
  }

  private beginReconnect(
    message: string,
    immediate = false,
    forceIceRestart = false,
  ): void {
    if (this.closed) return;
    console.warn("[WebRTC reconnect]", message);

    this.forceIceRestart = this.forceIceRestart || forceIceRestart;
    if (this.outgoing || this.incoming) {
      this.transferSyncPending = true;
    }
    if (this.outgoing) this.outgoingResumePending = true;
    if (this.incoming) this.incoming.resumeRequestPending = false;

    if (!this.reconnecting) {
      this.reconnecting = true;
      this.publish();
      if (this.outgoing) {
        this.callbacks.onProgress({
          transferId: this.outgoing.id,
          fileName: this.outgoing.name,
          direction: "SENDING",
          transferredBytes: this.outgoing.acked,
          totalBytes: this.outgoing.size,
          status: "RECONNECTING",
          detail: "Network interrupted. Waiting to reconnect automatically.",
        });
      }
      if (this.incoming) {
        this.callbacks.onProgress({
          transferId: this.incoming.id,
          fileName: this.incoming.name,
          direction: "RECEIVING",
          transferredBytes: this.incoming.offset,
          totalBytes: this.incoming.size,
          status: "RECONNECTING",
          detail: "Network interrupted. Keeping the partial file while reconnecting.",
        });
      }
    }

    if (this.isInitiator) {
      this.scheduleIceRestart(immediate ? 0 : CONNECTION_LOSS_GRACE_MS);
    }
  }

  private async attemptIceRestart(): Promise<void> {
    const connection = this.pc;
    if (
      this.closed ||
      !this.reconnecting ||
      !this.isInitiator ||
      !connection ||
      this.reconnectInFlight
    ) {
      return;
    }

    if (
      connection.connectionState === "connected" &&
      !this.forceIceRestart
    ) {
      if (
        !this.channel ||
        this.channel.readyState === "closed" ||
        this.channel.readyState === "closing"
      ) {
        this.channelRecoveryNeeded = true;
        this.ensureDataChannel();
        return;
      }
      if (this.channel.readyState === "connecting") return;
      if (this.channel.readyState === "open") {
        this.onTransportConnected(connection);
        return;
      }
    }

    this.reconnectInFlight = true;
    try {
      if (
        connection.signalingState === "have-local-offer" &&
        connection.localDescription?.type === "offer" &&
        connection.localDescription.sdp
      ) {
        // The previous POST may have failed after the local offer was created.
        // Re-send the same generation instead of creating a colliding offer.
        await this.sendSignal("offer", {
          sdp: connection.localDescription.sdp,
          generation: this.iceGeneration,
        });
        await this.flushPendingLocalCandidates();
        this.forceIceRestart = false;
      } else if (connection.signalingState === "stable") {
        await this.makeOffer(true);
        this.forceIceRestart = false;
      } else {
        console.info(
          "[WebRTC reconnect] Waiting for the current negotiation to settle:",
          connection.signalingState,
        );
      }
    } catch (error) {
      console.warn("[WebRTC reconnect] ICE restart attempt failed:", error);
    } finally {
      this.reconnectInFlight = false;
    }

    if (this.reconnecting) {
      const delay = Math.min(
        15_000,
        3_000 * Math.pow(2, Math.min(this.reconnectAttempts, 2)),
      );
      this.reconnectAttempts += 1;
      this.scheduleIceRestart(delay);
    }
  }

  private onTransportConnected(connection: RTCPeerConnection): void {
    if (this.closed || this.pc !== connection) return;

    if (
      !this.channel ||
      this.channel.readyState === "closed" ||
      this.channel.readyState === "closing"
    ) {
      this.channelRecoveryNeeded = true;
      this.ensureDataChannel();
      return;
    }
    if (this.channel.readyState !== "open") return;

    const wasReconnecting = this.reconnecting;
    this.clearConnectionLossTimer();
    this.reconnecting = false;
    this.reconnectAttempts = 0;
    if (wasReconnecting) {
      this.publish();
      this.scheduleTransferSync();
    }
    this.resumeDeferredOutgoingPump();
    void this.refreshSelectedIceRoute(connection);
  }

  private ensureDataChannel(): void {
    if (
      this.closed ||
      !this.isInitiator ||
      !this.pc ||
      (this.channel !== null &&
        this.channel.readyState !== "closed" &&
        this.channel.readyState !== "closing")
    ) {
      return;
    }

    try {
      this.attachChannel(
        this.pc.createDataChannel("p2p-file-transfer", { ordered: true }),
      );
    } catch (error) {
      console.warn("[WebRTC reconnect] Could not recreate DataChannel:", error);
      this.scheduleIceRestart(3_000);
    }
  }

  private scheduleTransferSync(): void {
    // Run outside the current DataChannel message handler. The async sync waits
    // for any in-flight durable writes before it advertises the receiver offset.
    window.setTimeout(() => {
      void this.syncTransferAfterChannelRecovery();
    }, 0);
  }

  private async syncTransferAfterChannelRecovery(): Promise<void> {
    if (
      !this.transferSyncPending ||
      !this.isInitiator ||
      this.transferSyncInFlight
    ) {
      return;
    }

    const channel = this.channel;
    if (
      !this.secure() ||
      !channel ||
      channel.readyState !== "open"
    ) {
      return;
    }

    this.transferSyncInFlight = true;
    try {
      // Wait until any old-channel file writes/ACK processing has settled.
      await this.messageQueue.catch(() => undefined);
      if (
        this.closed ||
        !this.transferSyncPending ||
        this.channel !== channel ||
        !this.secure() ||
        channel.readyState !== "open"
      ) {
        return;
      }

      // The invite creator is the deterministic sync coordinator. It either
      // re-offers its outgoing file or reports its incoming offset.
      if (this.outgoing) {
        this.sendControl({
          type: "file-offer",
          transferId: this.outgoing.id,
          fileName: this.outgoing.name,
          size: this.outgoing.size,
          sha256: this.outgoing.hash,
        });
      } else if (this.incoming) {
        this.sendReceiverResume(this.incoming);
      } else if (this.incomingOffer) {
        // The initiator can be the receiver while the sender's offer is still
        // waiting for acceptance. Ask the sender to re-send that offer.
        this.sendControl({ type: "transfer-sync-needed" });
      }
      this.transferSyncPending = false;
    } catch (error) {
      this.beginReconnect(
        "The recovered DataChannel was not ready for transfer-state synchronization: " +
          errorText(error),
        true,
      );
    } finally {
      this.transferSyncInFlight = false;
      if (
        this.transferSyncPending &&
        !this.closed &&
        this.isInitiator &&
        this.secure() &&
        this.channel?.readyState === "open"
      ) {
        this.scheduleTransferSync();
      }
    }
  }

  private clearTransferStallTimer(): void {
    if (this.transferStallTimer === null) return;
    window.clearTimeout(this.transferStallTimer);
    this.transferStallTimer = null;
  }

  private refreshTransferStallTimer(): void {
    this.clearTransferStallTimer();
    if (this.closed || (!this.outgoing && !this.incoming)) return;

    this.transferStallTimer = window.setTimeout(() => {
      this.transferStallTimer = null;
      if (this.closed || (!this.outgoing && !this.incoming)) return;
      if (this.reconnecting) {
        this.refreshTransferStallTimer();
        return;
      }
      this.beginReconnect(
        "Internet file transfer made no progress. Restarting ICE and synchronizing the saved transfer offset.",
        true,
        true,
      );
      this.refreshTransferStallTimer();
    }, TRANSFER_STALL_TIMEOUT_MS);
  }

  private fail(error: unknown): void {
    const message = errorText(error);
    if (this.closed) return;
    this.failureMessage = message;
    console.error("[WebRTC session failure]", message, error);
    this.callbacks.onError(message);
    this.callbacks.onState({
      ...this.snapshot(),
      status: "FAILED",
      detail: message,
    });
    void this.close(false);
  }

  async createInvite(
    signalingUrl: string,
    iceTransportPolicy: IceTransportPolicyMode = "all",
  ): Promise<string> {
    this.assertFresh();
    this.isInitiator = true;
    this.iceTransportPolicy = iceTransportPolicy;
    this.selectedRoute = "UNKNOWN";
    this.localCandidateType = null;
    this.remoteCandidateType = null;
    this.serverUrl = normalizeUrl(signalingUrl);
    this.publish();
    try {
      const room = await this.request<{
        roomId: string;
        roomSecret: string;
        peerId: string;
        expiresAt: number;
      }>(
        "/v1/rooms",
        {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ peerId: this.peerId }),
        },
        false,
      );
      this.roomId = room.roomId;
      this.roomSecret = room.roomSecret;
      this.inviteCode = encodeInvite({
        version: 1,
        signalingUrl: this.serverUrl,
        roomId: room.roomId,
        roomSecret: room.roomSecret,
        hostPeerId: this.peerId,
        expiresAt: room.expiresAt,
        iceTransportPolicy: this.iceTransportPolicy,
      });

      // Show the invite as soon as the signaling room exists. TURN/WebRTC setup
      // may take longer or fail independently; it must not hide a valid room code.
      this.publish();

      await this.createConnection(true);
      this.startPolling();
      this.publish();
      return this.inviteCode;
    } catch (error) {
      // Keep a successfully created invite visible so the user can inspect/copy it
      // and see the separate WebRTC setup error in the session status.
      this.fail(error);
      throw error;
    }
  }

  async joinInvite(code: string): Promise<void> {
    this.assertFresh();
    try {
      const invite = decodeInvite(code);
      if (invite.hostPeerId === this.peerId)
        throw new Error("You cannot join an invite created by this device.");
      this.isInitiator = false;
      this.serverUrl = invite.signalingUrl;
      this.roomId = invite.roomId;
      this.roomSecret = invite.roomSecret;
      this.remotePeerId = invite.hostPeerId;
      this.iceTransportPolicy = invite.iceTransportPolicy ?? "all";
      this.selectedRoute = "UNKNOWN";
      this.localCandidateType = null;
      this.remoteCandidateType = null;
      this.publish();
      await this.request("/v1/rooms/" + this.roomId + "/join", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ peerId: this.peerId }),
      });
      await this.createConnection(false);
      this.startPolling();
      this.publish();
    } catch (error) {
      this.fail(error);
      throw error;
    }
  }

  private assertFresh(): void {
    if (this.closed || this.roomId)
      throw new Error("An Internet peer session is already active.");
  }

  private async request<T>(
    path: string,
    init: RequestInit = {},
    authorized = true,
  ): Promise<T> {
    const headers = new Headers(init.headers);
    if (authorized) {
      headers.set("authorization", "Bearer " + this.roomSecret);
      headers.set("x-peer-id", this.peerId);
    }
    const response = await fetch(this.serverUrl + path, {
      ...init,
      headers,
      cache: "no-store",
      credentials: "omit",
      redirect: "error",
    });
    const body = (await response.json().catch(() => null)) as
      | { error?: { message?: string } }
      | T
      | null;
    if (!response.ok) {
      const errorBody = body as { error?: { message?: string } } | null;
      throw new Error(
        errorBody?.error?.message ??
          "Signaling server returned HTTP " + response.status + ".",
      );
    }
    if (!body || typeof body !== "object")
      throw new Error("Signaling server returned an invalid response.");
    return body as T;
  }

  private async refreshSelectedIceRoute(
    connection: RTCPeerConnection,
  ): Promise<void> {
    try {
      const report = await connection.getStats();
      if (this.closed || this.pc !== connection) return;

      const records = Array.from(
        report.values(),
      ) as unknown as IceDiagnosticStats[];
      const recordsById = new Map(records.map((record) => [record.id, record]));
      const selectedPairIds = new Set(
        records
          .filter((record) => record.type === "transport")
          .map((record) => record.selectedCandidatePairId)
          .filter((id): id is string => typeof id === "string"),
      );
      const selectedPair =
        records.find(
          (record) =>
            record.type === "candidate-pair" && selectedPairIds.has(record.id),
        ) ??
        records.find(
          (record) =>
            record.type === "candidate-pair" &&
            record.state === "succeeded" &&
            record.nominated === true,
        );

      if (!selectedPair) return;

      const local = selectedPair.localCandidateId
        ? recordsById.get(selectedPair.localCandidateId)
        : undefined;
      const remote = selectedPair.remoteCandidateId
        ? recordsById.get(selectedPair.remoteCandidateId)
        : undefined;
      const localType = local?.candidateType ?? null;
      const remoteType = remote?.candidateType ?? null;
      if (!localType || !remoteType) return;

      const selectedRoute: IceSelectedRoute =
        localType === "relay" || remoteType === "relay" ? "RELAY" : "DIRECT";
      const changed =
        this.selectedRoute !== selectedRoute ||
        this.localCandidateType !== localType ||
        this.remoteCandidateType !== remoteType;

      this.selectedRoute = selectedRoute;
      this.localCandidateType = localType;
      this.remoteCandidateType = remoteType;

      if (changed) {
        console.info("[ICE selected path]", {
          policy: this.iceTransportPolicy,
          selectedRoute,
          localCandidateType: localType,
          remoteCandidateType: remoteType,
        });
        this.publish();
      }
    } catch (error) {
      console.warn(
        "[ICE route] Could not read selected ICE candidate pair:",
        error,
      );
    }
  }

  private async createConnection(initiator: boolean): Promise<void> {
    let iceServers: RTCIceServer[] = [{ urls: "stun:stun.l.google.com:19302" }];
    let turnConfigError: unknown = null;
    try {
      const config = await this.request<{ iceServers?: RTCIceServer[] }>(
        "/v1/rooms/" + this.roomId + "/turn-credentials",
        { method: "POST" },
      );
      if (Array.isArray(config.iceServers) && config.iceServers.length) {
        iceServers = config.iceServers;
      }
    } catch (error) {
      turnConfigError = error;
    }

    const turnAvailable = iceServers.some(isTurnServer);
    if (!turnAvailable) {
      const detail = turnConfigError
        ? errorText(turnConfigError)
        : "The signaling service did not return any TURN server URLs.";
      if (this.iceTransportPolicy === "relay") {
        throw new Error(
          "Force TURN Relay was selected, but TURN is unavailable. Configure a reachable TURN server and valid credentials. " +
            detail,
        );
      }
      this.callbacks.onError(
        "TURN relay is unavailable; continuing with direct ICE candidates only. " +
          detail,
      );
    }

    const connection = new RTCPeerConnection({
      iceServers,
      iceCandidatePoolSize: 2,
      iceTransportPolicy: this.iceTransportPolicy,
    });
    this.pc = connection;

    console.info("[ICE configuration]", {
      iceTransportPolicy: this.iceTransportPolicy,
      iceCandidatePoolSize: 2,
      iceServers: iceServers.map((server) => ({
        urls: server.urls,
        usernameConfigured: Boolean(server.username),
        credentialConfigured: Boolean(server.credential),
      })),
    });

    connection.onicecandidate = (event) => {
      if (!event.candidate) {
        console.info("[ICE local candidate event] End of candidate gathering.");
        this.queueLocalIceCandidate(null);
        return;
      }
      console.info("[ICE local candidate event]", {
        sdpMid: event.candidate.sdpMid,
        sdpMLineIndex: event.candidate.sdpMLineIndex,
        usernameFragment: event.candidate.usernameFragment,
        ...parseIceCandidate(event.candidate.candidate),
      });
      this.queueLocalIceCandidate(event.candidate.toJSON());
    };

    connection.onicecandidateerror = (event) => {
      console.warn("[ICE candidate gathering error]", {
        url: event.url,
        address: event.address,
        port: event.port,
        errorCode: event.errorCode,
        errorText: event.errorText,
      });
    };

    connection.onicegatheringstatechange = () => {
      console.info("[ICE gathering state]", connection.iceGatheringState);
      if (connection.iceGatheringState === "complete") {
        logSdpIceCandidates(connection, "local ICE gathering complete");
      }
    };

    connection.onsignalingstatechange = () => {
      console.info("[ICE signaling state]", connection.signalingState);
    };

    connection.onconnectionstatechange = () => {
      const state = connection.connectionState;
      console.info("[ICE connection state]", state);
      if (state === "failed") {
        this.beginReconnect("Peer connection entered the failed state.", true);
      } else if (state === "disconnected") {
        this.beginReconnect("Peer connection is temporarily disconnected.");
      } else if (state === "connected") {
        this.onTransportConnected(connection);
      } else {
        this.publish();
      }
      void this.refreshSelectedIceRoute(connection);
    };

    connection.oniceconnectionstatechange = () => {
      const state = connection.iceConnectionState;
      console.info("[ICE state]", state);
      scheduleIceDiagnostics(connection, state);
      void this.refreshSelectedIceRoute(connection);

      if (state === "failed") {
        this.beginReconnect("ICE connectivity checks failed.", true);
      } else if (state === "disconnected") {
        this.beginReconnect("ICE connectivity is temporarily disconnected.");
      } else if (
        (state === "connected" || state === "completed") &&
        connection.connectionState === "connected"
      ) {
        this.onTransportConnected(connection);
      }
    };

    connection.ondatachannel = (event) => this.attachChannel(event.channel);
    if (initiator) {
      this.attachChannel(
        connection.createDataChannel("p2p-file-transfer", { ordered: true }),
      );
    }
  }

  private attachChannel(channel: RTCDataChannel): void {
    if (
      this.channel &&
      this.channel !== channel &&
      this.channel.readyState !== "closed" &&
      this.channel.readyState !== "closing"
    ) {
      channel.close();
      return;
    }

    this.channel = channel;
    channel.binaryType = "arraybuffer";
    channel.onopen = () => {
      const recovered = this.channelRecoveryNeeded || this.reconnecting;
      this.clearConnectionLossTimer();
      this.reconnecting = false;
      this.reconnectAttempts = 0;
      if (recovered) {
        this.channelRecoveryNeeded = false;
        this.transferSyncPending = true;
        if (this.outgoing) this.outgoingResumePending = true;
        // Discard any incomplete legacy two-message chunk. New peers use
        // atomic binary frames, so a reconnect cannot split a chunk header
        // from its payload.
        this.pendingChunk = null;
      }
      this.publish();
      if (this.pc) void this.refreshSelectedIceRoute(this.pc);
      // Re-check the DTLS fingerprint before processing messages from the
      // reopened channel. The serialized message queue awaits this promise, so
      // an old confirmation cannot race a changed peer certificate.
      const safetyRefresh = this.refreshSafetyCode();
      void safetyRefresh.then(
        () => {
          if (this.safetyRefreshPromise === safetyRefresh) {
            this.safetyRefreshPromise = null;
          }
          if (recovered) this.scheduleTransferSync();
          this.resumeDeferredOutgoingPump();
        },
        (error: unknown) => {
          if (this.safetyRefreshPromise === safetyRefresh) {
            this.safetyRefreshPromise = null;
          }
          this.fail(error);
        },
      );
    };
    channel.onclose = () => {
      if (this.channel !== channel) return;
      this.channel = null;
      if (this.closed) return;
      this.channelRecoveryNeeded = true;
      this.beginReconnect("WebRTC DataChannel closed unexpectedly.", true);
      if (this.isInitiator && this.pc?.connectionState === "connected") {
        this.ensureDataChannel();
      }
      this.publish();
    };
    channel.onerror = () => {
      if (!this.closed && this.channel === channel) {
        this.beginReconnect("WebRTC DataChannel reported an error.", true);
      }
    };
    channel.onmessage = (event) => {
      if (this.channel !== channel) return;
      this.messageQueue = this.messageQueue
        .then(async () => {
          // The event may have been queued before the old channel was replaced.
          // Drop it now, or stale headers/bytes can corrupt the resumed stream.
          if (this.closed || this.channel !== channel) return;
          const safetyRefresh = this.safetyRefreshPromise;
          if (safetyRefresh) await safetyRefresh;
          if (this.closed || this.channel !== channel) return;
          return this.handleData(event.data);
        })
        .catch((error: unknown) => {
          if (
            this.closed ||
            this.channel !== channel ||
            channel.readyState === "closed" ||
            channel.readyState === "closing"
          ) {
            console.warn(
              "[WebRTC] Deferring an in-flight message because its DataChannel was replaced or closed:",
              error,
            );
            if (
              !this.closed &&
              this.channel === channel &&
              (channel.readyState === "closed" ||
                channel.readyState === "closing")
            ) {
              this.beginReconnect(
                "DataChannel closed while handling an in-flight transfer message; the saved offset will be synchronized after recovery.",
                true,
              );
            }
            return;
          }
          this.fail(error);
        });
    };
  }

  private async makeOffer(iceRestart = false): Promise<void> {
    if (!this.pc || (!iceRestart && this.offerStarted)) return;
    if (
      iceRestart &&
      (!this.isInitiator || this.pc.signalingState !== "stable")
    ) {
      throw new Error("The peer connection is not ready for an ICE restart offer.");
    }

    this.offerStarted = true;
    if (iceRestart) {
      this.iceGeneration += 1;
      this.localDescriptionSignaled = false;
      this.pendingLocalCandidates = [];
      this.localCandidateSendQueue = Promise.resolve();
    }

    try {
      const offer = await this.pc.createOffer(
        iceRestart ? { iceRestart: true } : undefined,
      );
      await this.pc.setLocalDescription(offer);
      const localSdp = this.pc.localDescription?.sdp;
      if (!localSdp) throw new Error("WebRTC did not produce an SDP offer.");
      logSdpIceCandidates(
        this.pc,
        iceRestart ? "ICE restart offer ready to send" : "offer ready to send",
      );
      await this.sendSignal("offer", {
        sdp: iceRestart ? localSdp : stripSdpCandidates(localSdp),
        generation: this.iceGeneration,
      });
      await this.flushPendingLocalCandidates();
      this.publish();
    } catch (error) {
      if (!iceRestart) {
        this.offerStarted = false;
        this.beginReconnect(
          "Initial signaling was interrupted; retrying the peer negotiation.",
          true,
        );
      }
      throw error;
    }
  }

  private async sendSignal(
    type: string,
    payload: Record<string, unknown>,
  ): Promise<void> {
    if (!this.remotePeerId)
      throw new Error("The other peer has not joined the room.");

    const send = async () => {
      const sdp = typeof payload.sdp === "string" ? payload.sdp : undefined;
      const candidateRows = readSdpCandidates(sdp);
      await this.request("/v1/rooms/" + this.roomId + "/messages", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ toPeerId: this.remotePeerId, type, payload }),
      });
      console.info("[Signaling] Sent WebRTC message", {
        type,
        toPeerId: this.remotePeerId,
        sdpCandidateCount: sdp ? candidateRows.length : undefined,
        sdpCandidateTypes: sdp
          ? summarizeCandidateTypes(candidateRows)
          : undefined,
        candidate: type === "ice-candidate" ? payload.candidate : undefined,
      });
    };

    // Serialize signaling writes so the offer/answer always precedes ICE candidates.
    const pending = this.signalSendQueue.then(send);
    this.signalSendQueue = pending.catch(() => undefined);
    await pending;
  }

  private enqueueLocalIceCandidate(
    candidate: RTCIceCandidateInit | null,
  ): Promise<void> {
    const pending = this.localCandidateSendQueue.then(() =>
      this.sendSignal("ice-candidate", {
        candidate,
        generation: this.iceGeneration,
      }),
    );
    this.localCandidateSendQueue = pending.catch(() => undefined);
    return pending;
  }

  private queueLocalIceCandidate(candidate: RTCIceCandidateInit | null): void {
    if (!this.localDescriptionSignaled) {
      this.pendingLocalCandidates.push(candidate);
      return;
    }
    void this.enqueueLocalIceCandidate(candidate).catch((error: unknown) => {
      if (this.closed) return;
      this.pendingLocalCandidates.push(candidate);
      this.localDescriptionSignaled = false;
      this.beginReconnect(
        "Signaling could not deliver an ICE candidate; retrying automatically: " +
          errorText(error),
        true,
      );
    });
  }

  private async flushPendingLocalCandidates(): Promise<void> {
    this.localDescriptionSignaled = true;
    const candidates = this.pendingLocalCandidates.splice(0);
    // Enqueue the complete pre-SDP batch synchronously to preserve ICE event order.
    const sends = candidates.map((candidate) =>
      this.enqueueLocalIceCandidate(candidate),
    );
    await Promise.all(sends);
  }

  private async addRemoteIceCandidate(value: unknown): Promise<void> {
    const connection = this.pc;
    if (!connection)
      throw new Error(
        "Received an ICE candidate before the WebRTC connection was created.",
      );

    if (value === null) {
      await connection.addIceCandidate(null);
      console.info("[ICE remote candidate] End of remote candidate gathering.");
      return;
    }
    if (!value || typeof value !== "object" || Array.isArray(value)) {
      throw new Error("Received an invalid remote ICE candidate payload.");
    }

    const candidate = value as Partial<RTCIceCandidateInit>;
    const candidateString = candidate.candidate;
    if (typeof candidateString !== "string") {
      throw new Error(
        "Received a remote ICE candidate without a candidate string.",
      );
    }

    const init: RTCIceCandidateInit = { candidate: candidateString };
    if (typeof candidate.sdpMid === "string" || candidate.sdpMid === null)
      init.sdpMid = candidate.sdpMid;
    if (
      typeof candidate.sdpMLineIndex === "number" ||
      candidate.sdpMLineIndex === null
    ) {
      init.sdpMLineIndex = candidate.sdpMLineIndex;
    }
    if (
      typeof candidate.usernameFragment === "string" ||
      candidate.usernameFragment === null
    ) {
      init.usernameFragment = candidate.usernameFragment;
    }

    const remoteUfrag = /^a=ice-ufrag:([^\r\n]+)$/im.exec(
      connection.remoteDescription?.sdp ?? "",
    )?.[1]?.trim();
    if (
      init.usernameFragment &&
      remoteUfrag &&
      init.usernameFragment !== remoteUfrag
    ) {
      console.info("[ICE remote candidate] Ignoring a stale ICE generation.");
      return;
    }

    await connection.addIceCandidate(init);
    console.info("[ICE remote candidate] Added", {
      ...parseIceCandidate(candidateString),
      sdpMid: init.sdpMid,
      sdpMLineIndex: init.sdpMLineIndex,
      usernameFragment: init.usernameFragment,
    });
  }

  private startPolling(): void {
    if (this.pollAbort) return;
    const controller = new AbortController();
    this.pollAbort = controller;
    void (async () => {
      while (!this.closed && !controller.signal.aborted) {
        try {
          const response = await fetch(
            this.serverUrl +
              "/v1/rooms/" +
              this.roomId +
              "/messages?after=" +
              this.cursor +
              "&wait=20000",
            {
              headers: {
                authorization: "Bearer " + this.roomSecret,
                "x-peer-id": this.peerId,
              },
              cache: "no-store",
              credentials: "omit",
              redirect: "error",
              signal: controller.signal,
            },
          );
          const body = (await response.json().catch(() => null)) as {
            messages?: SignalMessage[];
            error?: { message?: string };
          } | null;
          if (!response.ok) {
            const message =
              body?.error?.message ??
              "Signaling poll failed (" + response.status + ").";
            if ([401, 403, 404, 410].includes(response.status)) {
              this.callbacks.onError(
                "The Internet invite session is no longer available: " + message,
              );
              await this.close(false);
              break;
            }
            throw new Error(message);
          }
          if (!body || !Array.isArray(body.messages))
            throw new Error("Signaling poll response was invalid.");
          for (const message of body.messages) {
            if (message.sequence > this.cursor) this.cursor = message.sequence;
            await this.handleSignal(message);
          }
        } catch (error) {
          if (controller.signal.aborted || this.closed) break;
          this.callbacks.onError(
            "Signaling connection interrupted: " + errorText(error),
          );
          await new Promise((resolve) => window.setTimeout(resolve, 1_000));
        }
      }
    })();
  }

  private async handleSignal(message: SignalMessage): Promise<void> {
    if (message.toPeerId !== this.peerId || message.fromPeerId === this.peerId)
      return;
    if (!this.remotePeerId) this.remotePeerId = message.fromPeerId;
    if (message.fromPeerId !== this.remotePeerId) return;

    const generation =
      typeof message.payload.generation === "number" &&
      Number.isSafeInteger(message.payload.generation) &&
      message.payload.generation >= 0
        ? message.payload.generation
        : 0;
    const incomingSdp =
      typeof message.payload.sdp === "string" ? message.payload.sdp : undefined;
    const incomingCandidates = readSdpCandidates(incomingSdp);
    console.info("[Signaling] Received WebRTC message", {
      type: message.type,
      sequence: message.sequence,
      fromPeerId: message.fromPeerId,
      sdpCandidateCount: incomingSdp ? incomingCandidates.length : undefined,
      sdpCandidateTypes: incomingSdp
        ? summarizeCandidateTypes(incomingCandidates)
        : undefined,
    });

    if (message.type === "peer-joined") {
      await this.makeOffer();
    } else if (message.type === "offer") {
      if (generation < this.iceGeneration) return;
      if (generation > this.iceGeneration) {
        this.iceGeneration = generation;
        this.localDescriptionSignaled = false;
        this.pendingLocalCandidates = [];
        this.localCandidateSendQueue = Promise.resolve();
      }
      if (!this.pc || typeof message.payload.sdp !== "string")
        throw new Error("Received an invalid WebRTC offer.");
      await this.pc.setRemoteDescription({
        type: "offer",
        sdp: message.payload.sdp,
      });
      logSdpIceCandidates(this.pc, "remote offer applied");
      await this.pc.setLocalDescription(await this.pc.createAnswer());
      const localSdp = this.pc.localDescription?.sdp;
      if (!localSdp) throw new Error("WebRTC did not produce an SDP answer.");
      logSdpIceCandidates(this.pc, "answer ready to send");
      await this.sendSignal("answer", {
        sdp: generation > 0 ? localSdp : stripSdpCandidates(localSdp),
        generation: this.iceGeneration,
      });
      await this.flushPendingLocalCandidates();
      await this.refreshSafetyCode();
    } else if (message.type === "answer") {
      if (
        generation !== this.iceGeneration ||
        this.pc?.signalingState !== "have-local-offer"
      ) {
        return;
      }
      if (!this.pc || typeof message.payload.sdp !== "string")
        throw new Error("Received an invalid WebRTC answer.");
      await this.pc.setRemoteDescription({
        type: "answer",
        sdp: message.payload.sdp,
      });
      logSdpIceCandidates(this.pc, "remote answer applied");
      await this.refreshSafetyCode();
    } else if (message.type === "ice-candidate") {
      if (generation !== this.iceGeneration) return;
      await this.addRemoteIceCandidate(message.payload.candidate);
    } else if (message.type === "hangup" || message.type === "peer-left") {
      await this.close(false);
      this.callbacks.onError("The other peer left the Internet session.");
    }
    this.publish();
  }

  /**
   * Serialize every DTLS fingerprint refresh and expose the whole operation
   * through safetyRefreshPromise. Otherwise ICE signaling can refresh the
   * fingerprint while peerVerified() still returns true for the old code.
   */
  private refreshSafetyCode(): Promise<void> {
    const update = this.safetyRefreshQueue
      .catch(() => undefined)
      .then(() => this.updateSafetyCode());
    const tracked = update.then(
      () => {
        if (this.safetyRefreshPromise === tracked) {
          this.safetyRefreshPromise = null;
        }
        if (!this.safetyRefreshPromise && this.peerVerified()) {
          void this.flushDeferredControlMessages().catch((error: unknown) => this.fail(error));
        }
      },
      (error: unknown) => {
        if (this.safetyRefreshPromise === tracked) {
          this.safetyRefreshPromise = null;
        }
        throw error;
      },
    );
    this.safetyRefreshQueue = tracked.catch(() => undefined);
    this.safetyRefreshPromise = tracked;
    return tracked;
  }

  private async updateSafetyCode(): Promise<void> {
    const local = this.pc?.localDescription?.sdp;
    const remote = this.pc?.remoteDescription?.sdp;
    if (!local || !remote) return;
    const nextCode = await safetyCode(
      parseFingerprint(local),
      parseFingerprint(remote),
    );
    if (this.authCode && this.authCode !== nextCode) {
      // ICE restart must retain the original DTLS certificate. If it changed,
      // do not silently trust a new endpoint: require the users to verify again.
      this.authCode = nextCode;
      this.localConfirmed = false;
      this.remoteConfirmed = false;
      this.callbacks.onError(
        "The DTLS identity changed during reconnection. Compare and confirm the new safety code before transferring.",
      );
    } else {
      this.authCode = nextCode;
    }
    this.publish();
  }

  confirmSafetyCode(): void {
    if (!this.authCode || this.channel?.readyState !== "open") {
      throw new Error(
        "The WebRTC connection is not ready for safety-code verification.",
      );
    }
    if (this.localConfirmed) return;
    this.sendControl({
      type: "security-confirm",
      authenticationCode: this.authCode,
    });
    this.localConfirmed = true;
    this.publish();
    if (this.remoteConfirmed) {
      void this.flushDeferredControlMessages().catch((error: unknown) => this.fail(error));
    }
  }

  private peerVerified(): boolean {
    return (
      Boolean(this.authCode) &&
      !this.safetyRefreshPromise &&
      this.localConfirmed &&
      this.remoteConfirmed
    );
  }

  private deferTransferUntilVerified(message: string): void {
    if (this.outgoing || this.incoming || this.incomingOffer) {
      this.transferSyncPending = true;
      console.warn(
        "[WebRTC transfer] Deferring transfer traffic until the current safety code is verified:",
        {
          message,
          isInitiator: this.isInitiator,
          hasSafetyCode: Boolean(this.authCode),
          localConfirmed: this.localConfirmed,
          remoteConfirmed: this.remoteConfirmed,
          safetyRefreshPending: Boolean(this.safetyRefreshPromise),
          channelState: this.channel?.readyState ?? "missing",
        },
      );
    }
  }

  private async flushDeferredControlMessages(): Promise<void> {
    if (!this.peerVerified()) return;
    const pending = this.deferredControlMessages.splice(0);
    for (const message of pending) {
      await this.handleControl(message);
    }
    this.resumeTransferSyncAfterVerification();
  }

  private resumeTransferSyncAfterVerification(): void {
    if (
      !this.transferSyncPending ||
      !this.peerVerified() ||
      this.channel?.readyState !== "open"
    ) {
      return;
    }
    if (this.isInitiator) {
      this.scheduleTransferSync();
      return;
    }
    this.sendControl({ type: "transfer-sync-needed" });
    this.transferSyncPending = false;
  }

  private sendReceiverResume(transfer: Incoming): void {
    if (transfer.resumeRequestPending) return;
    transfer.resumeRequestPending = true;
    try {
      this.sendControl({
        type: "file-resume",
        transferId: transfer.id,
        nextOffset: transfer.offset,
      });
    } catch (error) {
      transfer.resumeRequestPending = false;
      this.beginReconnect(
        "Could not send the receiver's resume offset: " + errorText(error),
        true,
      );
    }
  }

  private secure(): boolean {
    return (
      !this.reconnecting &&
      this.peerVerified() &&
      this.channel?.readyState === "open"
    );
  }

  private resumeDeferredOutgoingPump(): void {
    if (
      !this.outgoingPumpPending ||
      this.isInitiator ||
      !this.outgoing ||
      this.outgoingResumePending ||
      !this.secure()
    ) {
      return;
    }
    this.outgoingPumpPending = false;
    void this.pump().catch((error: unknown) => this.fail(error));
  }

  private sendControl(value: Record<string, unknown>): void {
    if (!this.channel || this.channel.readyState !== "open")
      throw new Error("WebRTC DataChannel is not open.");
    this.channel.send(JSON.stringify(value));
  }

  async sendFile(fileName: string): Promise<void> {
    if (!this.secure())
      throw new Error(
        "Both devices must confirm the matching safety code first.",
      );
    if (this.outgoing || this.incoming || this.incomingOffer)
      throw new Error("Finish the current Internet transfer first.");
    const source = await this.files.openSharedFile(fileName);
    let transferId: string;
    try {
      transferId = await stableTransferId(
        source.fileName,
        source.size,
        source.sha256,
      );
    } catch (error) {
      await this.files.closeSharedFile(source.handleId).catch(() => undefined);
      throw error;
    }
    this.outgoing = {
      id: transferId,
      handleId: source.handleId,
      name: source.fileName,
      size: source.size,
      hash: source.sha256,
      offset: 0,
      acked: 0,
      pumping: false,
      cancelled: false,
      endSent: false,
    };
    this.callbacks.onProgress({
      transferId,
      fileName: source.fileName,
      direction: "SENDING",
      transferredBytes: 0,
      totalBytes: source.size,
      status: "OFFERED",
      detail: "Waiting for the recipient to accept.",
    });
    try {
      this.sendControl({
        type: "file-offer",
        transferId,
        fileName: source.fileName,
        size: source.size,
        sha256: source.sha256,
      });
    } catch (error) {
      this.outgoing = null;
      await this.files.closeSharedFile(source.handleId).catch(() => undefined);
      throw error;
    }
  }

  async acceptIncomingFile(): Promise<void> {
    const offer = this.incomingOffer;
    if (!offer || !this.secure())
      throw new Error("There is no verified incoming file offer.");
    const target = await this.files.beginReceive({
      transferId: offer.transferId,
      fileName: offer.fileName,
      size: offer.size,
      sha256: offer.sha256,
    });
    if (!target) return;
    this.incoming = {
      id: offer.transferId,
      handleId: target.handleId,
      name: target.fileName,
      size: target.size,
      hash: offer.sha256,
      offset: target.offset,
      acknowledgedOffset: target.offset,
      resumeRequestPending: false,
    };
    this.incomingOffer = null;
    this.callbacks.onIncomingFile(null);
    this.callbacks.onProgress({
      transferId: offer.transferId,
      fileName: target.fileName,
      direction: "RECEIVING",
      transferredBytes: target.offset,
      totalBytes: offer.size,
      status: "TRANSFERRING",
      detail:
        target.offset > 0
          ? "Resuming from a durable checkpoint saved by an earlier session."
          : "Receiving file from the remote peer.",
    });
    this.sendControl({
      type: "file-accept",
      transferId: offer.transferId,
      nextOffset: target.offset,
    });
    this.refreshTransferStallTimer();
  }

  rejectIncomingFile(): void {
    const offer = this.incomingOffer;
    if (!offer) return;
    this.incomingOffer = null;
    this.callbacks.onIncomingFile(null);
    this.callbacks.onProgress({
      transferId: offer.transferId,
      fileName: offer.fileName,
      direction: "RECEIVING",
      transferredBytes: offer.resumeOffset,
      totalBytes: offer.size,
      status: "CANCELLED",
      detail: "Incoming file offer declined.",
    });
    this.sendControl({ type: "file-reject", transferId: offer.transferId });
  }

  async cancelTransfer(): Promise<void> {
    await this.messageQueue.catch(() => undefined);
    if (this.outgoing) {
      const transfer = this.outgoing;
      transfer.cancelled = true;
      this.outgoing = null;
      this.clearTransferStallTimer();
      await this.files
        .closeSharedFile(transfer.handleId)
        .catch(() => undefined);
      this.sendControl({ type: "file-cancel", transferId: transfer.id });
      this.callbacks.onProgress({
        transferId: transfer.id,
        fileName: transfer.name,
        direction: "SENDING",
        transferredBytes: transfer.acked,
        totalBytes: transfer.size,
        status: "CANCELLED",
        detail: "Outgoing transfer cancelled.",
      });
      return;
    }
    if (this.incoming) {
      const transfer = this.incoming;
      this.incoming = null;
      this.clearTransferStallTimer();
      await this.files.abortReceive(transfer.handleId).catch(() => undefined);
      this.sendControl({ type: "file-cancel", transferId: transfer.id });
      this.callbacks.onProgress({
        transferId: transfer.id,
        fileName: transfer.name,
        direction: "RECEIVING",
        transferredBytes: transfer.offset,
        totalBytes: transfer.size,
        status: "CANCELLED",
        detail: "Incoming transfer cancelled.",
      });
      return;
    }
    if (this.incomingOffer) {
      const offer = this.incomingOffer;
      this.incomingOffer = null;
      this.callbacks.onIncomingFile(null);
      this.sendControl({ type: "file-reject", transferId: offer.transferId });
      this.callbacks.onProgress({
        transferId: offer.transferId,
        fileName: offer.fileName,
        direction: "RECEIVING",
        transferredBytes: offer.resumeOffset,
        totalBytes: offer.size,
        status: "CANCELLED",
        detail: "Incoming file offer declined.",
      });
    }
  }

  private async handleData(data: unknown): Promise<void> {
    if (typeof data === "string") {
      let message: Record<string, unknown>;
      try {
        message = JSON.parse(data) as Record<string, unknown>;
      } catch {
        throw new Error("Remote peer sent invalid DataChannel control JSON.");
      }
      await this.handleControl(message);
      return;
    }

    if (!(data instanceof ArrayBuffer))
      throw new Error("Unsupported DataChannel message type.");
    if (!this.peerVerified()) {
      // Do not write unverified data, but do not kill the session if a frame
      // crosses the verification refresh during reconnect. Re-sync afterwards.
      this.deferTransferUntilVerified("Binary file frame arrived before verification completed.");
      return;
    }

    const transfer = this.incoming;
    if (!transfer)
      throw new Error("File bytes arrived without an active incoming transfer.");

    let offset: number;
    let chunk: Uint8Array;
    const view = new DataView(data);
    const isFramedChunk =
      data.byteLength >= 4 &&
      view.getUint32(0, true) === CHUNK_FRAME_MAGIC;

    if (isFramedChunk) {
      if (
        data.byteLength <= CHUNK_FRAME_HEADER_BYTES ||
        data.byteLength > CHUNK_FRAME_HEADER_BYTES + CHUNK_BYTES
      ) {
        throw new Error(
          "Remote peer sent a malformed atomic file chunk frame.",
        );
      }

      const transferId = String.fromCharCode(
        ...new Uint8Array(data, 12, 36),
      );
      if (transferId !== transfer.id) {
        throw new Error(
          "Remote peer sent a file chunk for a different transfer.",
        );
      }

      offset = view.getFloat64(4, true);
      chunk = new Uint8Array(data, CHUNK_FRAME_HEADER_BYTES);
    } else {
      // Compatibility with peers running the previous two-message protocol.
      const header = this.pendingChunk;
      if (!header || header.id !== transfer.id)
        throw new Error("File bytes arrived without a matching chunk header.");
      offset = header.offset;
      chunk = new Uint8Array(data);
      if (chunk.byteLength !== header.length) {
        throw new Error("File chunk payload was truncated.");
      }
    }

    const disposition = classifyChunkDelivery(
      transfer.offset,
      offset,
      chunk.byteLength,
    );
    if (
      disposition === "INVALID" ||
      chunk.byteLength > CHUNK_BYTES ||
      offset + chunk.byteLength > transfer.size
    ) {
      throw new Error(
        `Remote peer sent an invalid chunk range (expected offset ${transfer.offset}, received ${offset}, length ${chunk.byteLength}).`,
      );
    }
    if (disposition === "DUPLICATE") {
      // The entire range is already present in the receiver's contiguous file.
      // Re-acknowledge its current watermark instead of failing the session.
      this.sendControl({
        type: "file-ack",
        transferId: transfer.id,
        nextOffset: transfer.offset,
      });
      return;
    }
    if (disposition === "RESYNC") {
      console.warn(
        "[WebRTC transfer] Received a gap/overlap; requesting the receiver's authoritative offset.",
        {
          expectedOffset: transfer.offset,
          receivedOffset: offset,
          chunkLength: chunk.byteLength,
        },
      );
      this.sendReceiverResume(transfer);
      return;
    }

    const writeResult = await this.files.writeReceivedChunk({
      handleId: transfer.handleId,
      offset,
      chunk,
    });
    transfer.offset = writeResult.nextOffset;
    transfer.resumeRequestPending = false;
    this.pendingChunk = null;
    this.refreshTransferStallTimer();
    if (writeResult.committedOffset > transfer.acknowledgedOffset) {
      transfer.acknowledgedOffset = writeResult.committedOffset;
      this.sendControl({
        type: "file-ack",
        transferId: transfer.id,
        nextOffset: writeResult.committedOffset,
      });
    }
    this.callbacks.onProgress({
      transferId: transfer.id,
      fileName: transfer.name,
      direction: "RECEIVING",
      transferredBytes: transfer.offset,
      totalBytes: transfer.size,
      status: "TRANSFERRING",
      detail: "Receiving file from the remote peer.",
    });
  }

  private async handleControl(message: Record<string, unknown>): Promise<void> {
    if (message.type === "security-confirm") {
      if (!this.authCode || message.authenticationCode !== this.authCode) {
        throw new Error(
          "The remote peer confirmed a different or unverified DTLS safety code.",
        );
      }
      this.remoteConfirmed = true;
      this.publish();
      if (this.localConfirmed && this.peerVerified()) {
        await this.flushDeferredControlMessages();
      }
      return;
    }
    // Verification remains mandatory, but a transfer-control message that
    // races the fingerprint refresh is deferred rather than closing the peer
    // session. Once both confirmations are current, the file state is synced.
    if (!this.peerVerified()) {
      if (message.type === "file-offer") {
        const transferId = message.transferId;
        const alreadyQueued = this.deferredControlMessages.some(
          (item) => item.type === "file-offer" && item.transferId === transferId,
        );
        if (!alreadyQueued && this.deferredControlMessages.length < 8) {
          this.deferredControlMessages.push(message);
        }
      }
      this.deferTransferUntilVerified(
        "Control message " + String(message.type) + " arrived before verification completed.",
      );
      return;
    }

    switch (message.type) {
      case "transfer-sync-needed": {
        // The receiver may be the invite creator while the sender is not.
        // Let whichever peer owns the active side of the transfer answer.
        if (this.outgoing) {
          this.sendControl({
            type: "file-offer",
            transferId: this.outgoing.id,
            fileName: this.outgoing.name,
            size: this.outgoing.size,
            sha256: this.outgoing.hash,
          });
        } else if (this.incoming) {
          this.sendReceiverResume(this.incoming);
        } else if (this.isInitiator) {
          this.transferSyncPending = true;
          this.scheduleTransferSync();
        }
        this.transferSyncPending = false;
        break;
      }
      case "file-offer": {
        const transferId =
          typeof message.transferId === "string" ? message.transferId : "";
        const fileName =
          typeof message.fileName === "string" ? message.fileName : "";
        const size = message.size;
        const sha256 =
          typeof message.sha256 === "string"
            ? message.sha256.toLowerCase()
            : "";
        if (
          !/^[0-9a-f-]{36}$/i.test(transferId) ||
          !fileName ||
          fileName.length > 255 ||
          fileName === "." ||
          fileName === ".." ||
          fileName.includes("/") ||
          fileName.includes("\\") ||
          typeof size !== "number" ||
          !Number.isSafeInteger(size) ||
          size < 0 ||
          size > MAX_FILE_BYTES ||
          !/^[0-9a-f]{64}$/.test(sha256)
        ) {
          this.sendControl({ type: "file-reject", transferId });
          return;
        }

        if (this.completedTransferIds.has(transferId)) {
          this.sendControl({ type: "file-complete", transferId });
          break;
        }

        if (this.incoming) {
          const sameTransfer =
            this.incoming.id === transferId &&
            this.incoming.name === fileName &&
            this.incoming.size === size &&
            this.incoming.hash === sha256;
          if (sameTransfer) {
            this.sendReceiverResume(this.incoming);
          } else {
            this.sendControl({ type: "file-reject", transferId });
          }
          break;
        }

        if (this.incomingOffer) {
          const sameOffer =
            this.incomingOffer.transferId === transferId &&
            this.incomingOffer.fileName === fileName &&
            this.incomingOffer.size === size &&
            this.incomingOffer.sha256 === sha256;
          if (sameOffer) this.callbacks.onIncomingFile(this.incomingOffer);
          else this.sendControl({ type: "file-reject", transferId });
          break;
        }

        if (this.outgoing) {
          this.sendControl({ type: "file-reject", transferId });
          break;
        }

        let resumeOffset = 0;
        try {
          resumeOffset = await this.files.getResumeOffset({
            transferId,
            fileName,
            size,
            sha256,
          });
        } catch (error) {
          this.callbacks.onError(
            "Could not validate the saved partial transfer: " +
              errorText(error),
          );
          this.sendControl({ type: "file-reject", transferId });
          return;
        }
        if (
          !Number.isSafeInteger(resumeOffset) ||
          resumeOffset < 0 ||
          resumeOffset > size ||
          (resumeOffset !== size && resumeOffset % CHUNK_BYTES !== 0)
        ) {
          this.callbacks.onError(
            "The saved partial transfer has an invalid checkpoint and was not resumed.",
          );
          this.sendControl({ type: "file-reject", transferId });
          return;
        }
        this.incomingOffer = {
          transferId,
          fileName,
          size,
          sha256,
          resumeOffset,
        };
        this.callbacks.onIncomingFile(this.incomingOffer);
        this.callbacks.onProgress({
          transferId,
          fileName,
          direction: "RECEIVING",
          transferredBytes: resumeOffset,
          totalBytes: size,
          status: "OFFERED",
          detail:
            resumeOffset > 0
              ? "A saved partial transfer is available to resume."
              : "Waiting for you to accept the incoming file.",
        });
        break;
      }
      case "file-accept": {
        const transfer = this.outgoing;
        if (!transfer || transfer.id !== message.transferId) break;
        const nextOffset =
          message.nextOffset === undefined ? 0 : message.nextOffset;
        if (
          typeof nextOffset !== "number" ||
          !Number.isSafeInteger(nextOffset) ||
          nextOffset < transfer.acked ||
          nextOffset > transfer.size ||
          (nextOffset !== transfer.size && nextOffset % CHUNK_BYTES !== 0)
        ) {
          throw new Error("The recipient requested an invalid resume offset.");
        }
        if (transfer.offset > 0 && nextOffset > transfer.offset) {
          throw new Error(
            "The recipient requested bytes that have not been sent in this session.",
          );
        }
        transfer.offset = nextOffset;
        transfer.acked = nextOffset;
        transfer.endSent = false;
        this.outgoingResumePending = false;
        this.outgoingPumpPending = false;
        this.transferSyncPending = false;
        await this.pump();
        this.refreshTransferStallTimer();
        break;
      }
      case "file-resume": {
        const transfer = this.outgoing;
        const nextOffset = message.nextOffset;
        if (!transfer || transfer.id !== message.transferId) break;
        if (
          typeof nextOffset !== "number" ||
          !Number.isSafeInteger(nextOffset) ||
          nextOffset < 0 ||
          nextOffset > transfer.size ||
          (nextOffset !== transfer.size && nextOffset % CHUNK_BYTES !== 0)
        ) {
          throw new Error("The recipient returned an invalid resume offset.");
        }
        // The receiver's contiguous file offset is authoritative. It may be
        // behind our last observed ACK if an in-flight frame was discarded.
        transfer.offset = nextOffset;
        transfer.acked = nextOffset;
        transfer.endSent = false;
        this.outgoingResumePending = false;
        this.outgoingPumpPending = false;
        this.transferSyncPending = false;
        this.callbacks.onProgress({
          transferId: transfer.id,
          fileName: transfer.name,
          direction: "SENDING",
          transferredBytes: nextOffset,
          totalBytes: transfer.size,
          status: "TRANSFERRING",
          detail: "Connection restored. Resuming from the recipient's confirmed offset.",
        });
        await this.pump();
        this.refreshTransferStallTimer();
        break;
      }
      case "file-reject":
        {
          const transfer = this.outgoing;
          if (!transfer || transfer.id !== message.transferId) break;
          transfer.cancelled = true;
          this.outgoing = null;
          this.clearTransferStallTimer();
          await this.files
            .closeSharedFile(transfer.handleId)
            .catch(() => undefined);
          this.callbacks.onProgress({
            transferId: transfer.id,
            fileName: transfer.name,
            direction: "SENDING",
            transferredBytes: 0,
            totalBytes: transfer.size,
            status: "FAILED",
            detail: "The recipient declined the file.",
          });
        }
        break;
      case "file-chunk": {
        // Legacy compatibility: newer peers send the complete frame as one
        // binary message and do not emit this JSON header.
        const transfer = this.incoming;
        const offset = message.offset;
        const length = message.length;
        if (
          !transfer ||
          transfer.id !== message.transferId ||
          this.pendingChunk ||
          typeof offset !== "number" ||
          !Number.isSafeInteger(offset) ||
          typeof length !== "number" ||
          !Number.isInteger(length) ||
          length < 1 ||
          length > CHUNK_BYTES ||
          offset !== transfer.offset ||
          offset + length > transfer.size
        ) {
          throw new Error(
            `Remote peer sent an invalid legacy chunk header (expected offset ${transfer?.offset ?? "none"}, received ${String(offset)}, length ${String(length)}).`,
          );
        }
        this.pendingChunk = { id: transfer.id, offset, length };
        break;
      }
      case "file-ack": {
        const transfer = this.outgoing;
        const nextOffset = message.nextOffset;
        if (!transfer || transfer.id !== message.transferId) break;
        if (
          typeof nextOffset !== "number" ||
          !Number.isSafeInteger(nextOffset) ||
          nextOffset < 0 ||
          nextOffset > transfer.size
        ) {
          throw new Error("Remote peer sent a malformed file acknowledgement.");
        }
        const acknowledgement = classifyCumulativeAck(
          transfer.acked,
          transfer.offset,
          nextOffset,
        );
        if (acknowledgement !== "ADVANCE") {
          console.info("[WebRTC transfer] Ignoring stale/out-of-window ACK.", {
            nextOffset,
            acknowledgedOffset: transfer.acked,
            sentOffset: transfer.offset,
            classification: acknowledgement,
          });
          break;
        }
        transfer.acked = nextOffset;
        this.refreshTransferStallTimer();
        this.callbacks.onProgress({
          transferId: transfer.id,
          fileName: transfer.name,
          direction: "SENDING",
          transferredBytes: nextOffset,
          totalBytes: transfer.size,
          status: "TRANSFERRING",
          detail: "Sending file to the remote peer.",
        });
        await this.pump();
        break;
      }
      case "file-end": {
        const transfer = this.incoming;
        if (!transfer && this.completedTransferIds.has(String(message.transferId))) {
          this.sendControl({ type: "file-complete", transferId: message.transferId });
          break;
        }
        if (!transfer || transfer.id !== message.transferId) {
          // A file-end from an earlier completed/cancelled transfer can cross a
          // recovery boundary. It must not terminate the current peer session.
          console.info("[WebRTC transfer] Ignoring file-end for an inactive transfer.");
          break;
        }
        if (this.pendingChunk || transfer.offset !== transfer.size) {
          console.warn(
            "[WebRTC transfer] Received file-end before the receiver reached EOF; requesting resume.",
            {
              receivedOffset: transfer.offset,
              expectedSize: transfer.size,
              pendingChunk: Boolean(this.pendingChunk),
            },
          );
          this.sendReceiverResume(transfer);
          break;
        }
        const completed = await this.files.completeReceive({
          handleId: transfer.handleId,
          sha256: transfer.hash,
        });
        this.completedTransferIds.add(transfer.id);
        this.incoming = null;
        this.sendControl({ type: "file-complete", transferId: transfer.id });
        this.callbacks.onProgress({
          transferId: transfer.id,
          fileName: completed.fileName,
          direction: "RECEIVING",
          transferredBytes: completed.size,
          totalBytes: completed.size,
          status: "COMPLETED",
          detail: "File received and SHA-256 verified.",
        });
        break;
      }
      case "file-complete": {
        const transfer = this.outgoing;
        if (
          !transfer ||
          transfer.id !== message.transferId ||
          transfer.acked !== transfer.size
        ) {
          throw new Error(
            "Remote peer reported completion before all bytes were acknowledged.",
          );
        }
        await this.files.closeSharedFile(transfer.handleId);
        this.outgoing = null;
        this.clearTransferStallTimer();
        this.callbacks.onProgress({
          transferId: transfer.id,
          fileName: transfer.name,
          direction: "SENDING",
          transferredBytes: transfer.size,
          totalBytes: transfer.size,
          status: "COMPLETED",
          detail: "Recipient verified the file SHA-256.",
        });
        break;
      }
      case "file-cancel": {
        const outgoing = this.outgoing;
        if (outgoing && outgoing.id === message.transferId) {
          outgoing.cancelled = true;
          this.clearTransferStallTimer();
          await this.files
            .closeSharedFile(outgoing.handleId)
            .catch(() => undefined);
          this.outgoing = null;
          this.callbacks.onProgress({
            transferId: outgoing.id,
            fileName: outgoing.name,
            direction: "SENDING",
            transferredBytes: outgoing.acked,
            totalBytes: outgoing.size,
            status: "CANCELLED",
            detail: "The remote peer cancelled the transfer.",
          });
        }
        const incoming = this.incoming;
        if (incoming && incoming.id === message.transferId) {
          this.clearTransferStallTimer();
          await this.files
            .abortReceive(incoming.handleId)
            .catch(() => undefined);
          this.incoming = null;
          this.callbacks.onProgress({
            transferId: incoming.id,
            fileName: incoming.name,
            direction: "RECEIVING",
            transferredBytes: incoming.offset,
            totalBytes: incoming.size,
            status: "CANCELLED",
            detail: "The remote peer cancelled the transfer.",
          });
        }
        break;
      }
      default:
        throw new Error(
          "Remote peer sent an unsupported file-transfer message.",
        );
    }
  }

  private async pump(): Promise<void> {
    const transfer = this.outgoing;
    if (!transfer) return;
    if (!this.secure() || this.outgoingResumePending) {
      this.outgoingPumpPending = true;
      return;
    }
    const channel = this.channel;
    if (!channel || channel.readyState !== "open" || transfer.pumping)
      return;
    this.outgoingPumpPending = false;
    transfer.pumping = true;
    try {
      while (
        !transfer.cancelled &&
        this.secure() &&
        !this.outgoingResumePending &&
        transfer.offset < transfer.size &&
        transfer.offset - transfer.acked < WINDOW_BYTES
      ) {
        const chunkOffset = transfer.offset;
        const length = Math.min(CHUNK_BYTES, transfer.size - chunkOffset);
        let chunk: Uint8Array;
        try {
          chunk = await this.files.readSharedFileChunk({
            handleId: transfer.handleId,
            offset: chunkOffset,
            length,
          });
        } catch (error) {
          if (transfer.cancelled) return;
          throw error;
        }
        if (transfer.cancelled) return;
        if (
          this.outgoing !== transfer ||
          this.channel !== channel ||
          channel.readyState !== "open" ||
          !this.secure() ||
          this.outgoingResumePending ||
          transfer.offset !== chunkOffset
        ) {
          // A reconnect handshake may have moved the send offset while this
          // disk read was pending. Discard the stale buffer and read again.
          return;
        }
        if (chunk.byteLength !== length)
          throw new Error("Could not read a complete shared-file chunk.");
        const frame = new ArrayBuffer(
          CHUNK_FRAME_HEADER_BYTES + chunk.byteLength,
        );
        const frameView = new DataView(frame);
        frameView.setUint32(0, CHUNK_FRAME_MAGIC, true);
        frameView.setFloat64(4, chunkOffset, true);
        new Uint8Array(frame, 12, 36).set(
          new TextEncoder().encode(transfer.id),
        );
        new Uint8Array(frame, CHUNK_FRAME_HEADER_BYTES).set(chunk);
        // Header and payload are atomic with respect to DataChannel delivery.
        channel.send(frame);
        transfer.offset = chunkOffset + length;
      }
      if (
        !transfer.cancelled &&
        transfer.offset === transfer.size &&
        transfer.acked === transfer.size &&
        !transfer.endSent
      ) {
        transfer.endSent = true;
        this.sendControl({ type: "file-end", transferId: transfer.id });
      }
    } catch (error) {
      if (
        this.reconnecting ||
        this.channel !== channel ||
        channel.readyState !== "open"
      ) {
        console.warn(
          "[WebRTC transfer] Pausing the current pump until the channel is restored:",
          error,
        );
        return;
      }
      throw error;
    } finally {
      transfer.pumping = false;
      if (
        this.outgoing === transfer &&
        !transfer.cancelled &&
        !this.secure()
      ) {
        this.outgoingPumpPending = true;
      }
      if (
        this.outgoing === transfer &&
        !transfer.cancelled &&
        this.secure() &&
        ((transfer.offset < transfer.size &&
          transfer.offset - transfer.acked < WINDOW_BYTES) ||
          (transfer.offset === transfer.size &&
            transfer.acked === transfer.size &&
            !transfer.endSent))
      ) {
        window.setTimeout(() => {
          void this.pump().catch((error: unknown) => this.fail(error));
        }, 0);
      }
    }
  }

  async close(notifyRemote = true): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    this.reconnecting = false;
    this.forceIceRestart = false;
    this.clearConnectionLossTimer();
    this.clearTransferStallTimer();
    this.pollAbort?.abort();
    this.pollAbort = null;
    await this.messageQueue.catch(() => undefined);

    // Signaling cleanup is best-effort. It must not delay local teardown or
    // checkpointing when the network is exactly what caused this close.
    void (async () => {
      if (notifyRemote && this.roomId && this.remotePeerId) {
        await this.request("/v1/rooms/" + this.roomId + "/messages", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({
            toPeerId: this.remotePeerId,
            type: "hangup",
            payload: {},
          }),
        }).catch(() => undefined);
      }
      if (this.roomId) {
        await this.request("/v1/rooms/" + this.roomId + "/leave", {
          method: "POST",
        }).catch(() => undefined);
      }
    })();
    let interrupted: InternetTransferProgress | null = null;
    if (this.outgoing) {
      const transfer = this.outgoing;
      transfer.cancelled = true;
      interrupted = {
        transferId: transfer.id,
        fileName: transfer.name,
        direction: "SENDING",
        transferredBytes: transfer.acked,
        totalBytes: transfer.size,
        status: this.failureMessage ? "FAILED" : "INTERRUPTED",
        detail: this.failureMessage
          ? "Transfer stopped because: " + this.failureMessage
          : "Session closed before the outgoing transfer completed.",
      };
      await this.files
        .closeSharedFile(transfer.handleId)
        .catch(() => undefined);
      this.outgoing = null;
    }
    if (this.incoming) {
      const transfer = this.incoming;
      interrupted = {
        transferId: transfer.id,
        fileName: transfer.name,
        direction: "RECEIVING",
        transferredBytes: transfer.offset,
        totalBytes: transfer.size,
        status: this.failureMessage ? "FAILED" : "INTERRUPTED",
        detail: this.failureMessage
          ? "Transfer stopped because: " + this.failureMessage
          : "Session closed. The verified partial download was kept for a later resume.",
      };
      await this.files.suspendReceive(transfer.handleId).catch(() => undefined);
      this.incoming = null;
    }
    if (this.incomingOffer) {
      const offer = this.incomingOffer;
      interrupted = {
        transferId: offer.transferId,
        fileName: offer.fileName,
        direction: "RECEIVING",
        transferredBytes: offer.resumeOffset,
        totalBytes: offer.size,
        status: this.failureMessage ? "FAILED" : "INTERRUPTED",
        detail: this.failureMessage
          ? "Transfer stopped because: " + this.failureMessage
          : "Session closed before the incoming file was accepted.",
      };
      this.incomingOffer = null;
    }
    this.channel?.close();
    this.pc?.close();
    this.callbacks.onIncomingFile(null);
    if (interrupted) this.callbacks.onProgress(interrupted);
    this.publish();
  }
}
