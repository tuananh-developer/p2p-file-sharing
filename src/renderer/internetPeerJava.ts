import type { BackendEvent } from "../../electron/shared/contracts";

const PREFIX = "p2pfs1.";
const MAX_FILE_BYTES = 50 * 1024 * 1024 * 1024;

export type IceTransportPolicyMode = "all" | "relay";
export type IceSelectedRoute = "DIRECT" | "RELAY" | "UNKNOWN";

export interface InternetSessionSnapshot {
  status:
    | "IDLE"
    | "SIGNALING"
    | "CONNECTING"
    | "VERIFYING"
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

interface IceServerConfig {
  urls: string | string[];
  username?: string;
  credential?: string;
}

interface JavaPeerAdapter {
  createPeer(input: {
    sessionId: string;
    polite: boolean;
    iceTransportPolicy: IceTransportPolicyMode;
    iceServers: IceServerConfig[];
  }): Promise<unknown>;
  signal(input: { sessionId: string; message: string }): Promise<unknown>;
  setSafetyCode(input: { sessionId: string; code: string }): Promise<unknown>;
  confirmSafetyCode(input: {
    sessionId: string;
    code: string;
  }): Promise<unknown>;
  sendFile(input: { sessionId: string; fileName: string }): Promise<unknown>;
  acceptFile(input: {
    sessionId: string;
    transferId: string;
    fileName: string;
  }): Promise<unknown>;
  rejectFile(input: {
    sessionId: string;
    transferId: string;
  }): Promise<unknown>;
  cancelTransfer(input: { sessionId: string }): Promise<unknown>;
  closePeer(input: { sessionId: string }): Promise<unknown>;
  onEvent(listener: (event: BackendEvent) => void): () => void;
}

interface Callbacks {
  onState(snapshot: InternetSessionSnapshot): void;
  onIncomingFile(offer: InternetIncomingFileOffer | null): void;
  onProgress(progress: InternetTransferProgress | null): void;
  onError(message: string): void;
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
  let raw: unknown;
  try {
    const binary = atob(encoded + "=".repeat((4 - (encoded.length % 4)) % 4));
    const bytes = Uint8Array.from(binary, (item) => item.charCodeAt(0));
    raw = JSON.parse(new TextDecoder().decode(bytes));
  } catch {
    throw new Error("Invite code could not be decoded.");
  }
  if (!raw || typeof raw !== "object")
    throw new Error("Invite payload is invalid.");
  const invite = raw as Partial<Invite>;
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
    iceTransportPolicy: invite.iceTransportPolicy ?? "all",
  };
}

function errorText(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function parseFingerprint(sdp: string): string {
  const match = /^a=fingerprint:sha-256\s+([0-9a-f:]+)\s*$/im.exec(sdp);
  if (!match?.[1])
    throw new Error(
      "Could not read the DTLS SHA-256 fingerprint from Java WebRTC SDP.",
    );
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

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function isTurnServer(server: IceServerConfig): boolean {
  const urls = Array.isArray(server.urls) ? server.urls : [server.urls];
  return urls.some((url) => /^turns?:/i.test(url.trim()));
}

/**
 * The Renderer keeps invitation/signaling orchestration and presentation.
 * PeerConnection, ICE, DTLS, DataChannels and file bytes are owned by Java.
 */
export class InternetPeerSession {
  private readonly peerId: string;
  private readonly files: JavaPeerAdapter;
  private readonly callbacks: Callbacks;
  private readonly sessionId = crypto.randomUUID();
  private unsubscribe: (() => void) | null = null;
  private serverUrl = "";
  private roomId = "";
  private roomSecret = "";
  private remotePeerId = "";
  private inviteCode: string | null = null;
  private iceTransportPolicy: IceTransportPolicyMode = "all";
  private selectedRoute: IceSelectedRoute = "UNKNOWN";
  private localCandidateType: string | null = null;
  private remoteCandidateType: string | null = null;
  private pollAbort: AbortController | null = null;
  private closed = false;
  private cursor = 0;
  private localFingerprint: string | null = null;
  private remoteFingerprint: string | null = null;
  private authCode: string | null = null;
  private localConfirmed = false;
  private remoteConfirmed = false;
  private controlChannelOpen = false;
  private connected = false;
  private incomingOffer: InternetIncomingFileOffer | null = null;
  private pendingSignals: string[] = [];
  private signalSendQueue: Promise<void> = Promise.resolve();
  private safetyCodePromise: Promise<void> | null = null;

  constructor(peerId: string, files: JavaPeerAdapter, callbacks: Callbacks) {
    if (!/^[0-9a-f-]{36}$/i.test(peerId))
      throw new Error("Local peer ID is invalid.");
    this.peerId = peerId.toLowerCase();
    this.files = files;
    this.callbacks = callbacks;
    this.unsubscribe = this.files.onEvent((event) =>
      this.handleBackendEvent(event),
    );
  }

  snapshot(): InternetSessionSnapshot {
    const secure = this.localConfirmed && this.remoteConfirmed;
    return {
      status: this.closed
        ? "CLOSED"
        : secure
          ? "CONNECTED"
          : this.authCode
            ? "VERIFYING"
            : this.connected
              ? "CONNECTING"
              : this.roomId
                ? "SIGNALING"
                : "IDLE",
      invite: this.inviteCode,
      authenticationCode: this.authCode,
      localConfirmed: this.localConfirmed,
      remoteConfirmed: this.remoteConfirmed,
      secure,
      detail: this.closed
        ? "Internet peer session closed."
        : secure
          ? "Java WebRTC DTLS DataChannels verified by matching safety codes."
          : this.authCode
            ? "Compare the safety code with the other person before confirming."
            : this.connected
              ? "Java WebRTC transport connected; waiting for peer identity verification."
              : this.roomId
                ? "Waiting for peer and ICE connectivity."
                : "No Internet peer session.",
      iceTransportPolicy: this.iceTransportPolicy,
      selectedRoute: this.selectedRoute,
      localCandidateType: this.localCandidateType,
      remoteCandidateType: this.remoteCandidateType,
    };
  }

  private publish(): void {
    this.callbacks.onState(this.snapshot());
  }

  private fail(error: unknown): void {
    const message = errorText(error);
    this.callbacks.onError(message);
    this.callbacks.onState({
      ...this.snapshot(),
      status: "FAILED",
      detail: message,
    });
  }

  async createInvite(
    signalingUrl: string,
    iceTransportPolicy: IceTransportPolicyMode = "all",
  ): Promise<string> {
    this.assertFresh();
    this.iceTransportPolicy = iceTransportPolicy;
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
      await this.createJavaPeer(false);
      this.startPolling();
      this.publish();
      return this.inviteCode;
    } catch (error) {
      this.inviteCode = null;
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
      this.serverUrl = invite.signalingUrl;
      this.roomId = invite.roomId;
      this.roomSecret = invite.roomSecret;
      this.remotePeerId = invite.hostPeerId;
      this.iceTransportPolicy = invite.iceTransportPolicy ?? "all";
      await this.request("/v1/rooms/" + this.roomId + "/join", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ peerId: this.peerId }),
      });
      await this.createJavaPeer(true);
      this.startPolling();
      this.publish();
    } catch (error) {
      this.fail(error);
      throw error;
    }
  }

  private async createJavaPeer(polite: boolean): Promise<void> {
    let iceServers: IceServerConfig[] = [
      { urls: "stun:stun.l.google.com:19302" },
    ];
    let turnError: unknown = null;
    try {
      const config = await this.request<{ iceServers?: IceServerConfig[] }>(
        "/v1/rooms/" + this.roomId + "/turn-credentials",
        { method: "POST" },
      );
      if (Array.isArray(config.iceServers) && config.iceServers.length > 0) {
        iceServers = config.iceServers;
      }
    } catch (error) {
      turnError = error;
    }
    const turnAvailable = iceServers.some(isTurnServer);
    if (!turnAvailable && this.iceTransportPolicy === "relay") {
      throw new Error(
        "Force TURN Relay was selected, but TURN is unavailable. Configure a reachable TURN server and valid credentials. " +
          (turnError
            ? errorText(turnError)
            : "The signaling service did not return TURN URLs."),
      );
    }
    if (!turnAvailable) {
      this.callbacks.onError(
        "TURN relay is unavailable; Java WebRTC will try direct ICE candidates only. " +
          (turnError ? errorText(turnError) : ""),
      );
    }
    await this.files.createPeer({
      sessionId: this.sessionId,
      polite,
      iceTransportPolicy: this.iceTransportPolicy,
      iceServers,
    });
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

  private handleBackendEvent(event: BackendEvent): void {
    if (!isRecord(event.data) || event.data.sessionId !== this.sessionId)
      return;
    const data = event.data;
    if (event.event === "internetSignal" && typeof data.message === "string") {
      void this.handleLocalSignal(data.message).catch((error) =>
        this.fail(error),
      );
    } else if (event.event === "internetPeerState") {
      const state = typeof data.state === "string" ? data.state : "NEW";
      this.connected = state === "CONNECTED";
      if (state === "FAILED")
        this.fail(new Error("Java WebRTC peer connection failed."));
      else this.publish();
    } else if (event.event === "internetControlChannelState") {
      this.controlChannelOpen = data.state === "OPEN";
      void this.updateSafetyCode().catch((error) => this.fail(error));
      this.publish();
    } else if (event.event === "internetRemoteSafetyConfirmed") {
      this.remoteConfirmed = true;
      this.publish();
    } else if (event.event === "internetLocalSafetyConfirmed") {
      this.localConfirmed = true;
      this.publish();
    } else if (event.event === "internetIceStats") {
      this.localCandidateType =
        typeof data.localCandidateType === "string"
          ? data.localCandidateType
          : null;
      this.remoteCandidateType =
        typeof data.remoteCandidateType === "string"
          ? data.remoteCandidateType
          : null;
      if (data.selectedRoute === "DIRECT" || data.selectedRoute === "RELAY") {
        this.selectedRoute = data.selectedRoute;
      } else {
        this.selectedRoute = "UNKNOWN";
      }
      this.publish();
    } else if (event.event === "internetIncomingFileOffer") {
      const offer: InternetIncomingFileOffer = {
        transferId: String(data.transferId ?? ""),
        fileName: String(data.fileName ?? ""),
        size: Number(data.size ?? 0),
        sha256: typeof data.sha256 === "string" ? data.sha256 : "",
        resumeOffset: Number(data.resumeOffset ?? 0),
      };
      if (
        !/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i.test(
          offer.transferId,
        ) ||
        !offer.fileName ||
        !Number.isSafeInteger(offer.size) ||
        offer.size < 0 ||
        offer.size > MAX_FILE_BYTES ||
        !/^[0-9a-f]{64}$/i.test(offer.sha256) ||
        !Number.isSafeInteger(offer.resumeOffset) ||
        offer.resumeOffset < 0 ||
        offer.resumeOffset > offer.size
      ) {
        this.callbacks.onError(
          "Java WebRTC reported an invalid incoming file offer.",
        );
        return;
      }
      this.incomingOffer = offer;
      this.callbacks.onIncomingFile(offer);
    } else if (event.event === "internetTransferProgress") {
      const status = data.status;
      if (
        status === "OFFERED" ||
        status === "TRANSFERRING" ||
        status === "COMPLETED" ||
        status === "FAILED" ||
        status === "CANCELLED" ||
        status === "INTERRUPTED"
      ) {
        this.callbacks.onProgress({
          transferId: String(data.transferId ?? ""),
          fileName: String(data.fileName ?? ""),
          direction: data.direction === "SENDING" ? "SENDING" : "RECEIVING",
          transferredBytes: Number(data.transferredBytes ?? 0),
          totalBytes: Number(data.totalBytes ?? 0),
          status,
          detail: String(data.detail ?? ""),
        });
        if (
          status === "COMPLETED" ||
          status === "FAILED" ||
          status === "CANCELLED" ||
          status === "INTERRUPTED"
        ) {
          this.incomingOffer = null;
          this.callbacks.onIncomingFile(null);
        }
      }
    } else if (
      event.event === "internetError" ||
      event.event === "internetRuntimeError"
    ) {
      this.callbacks.onError(
        String(data.message ?? "Java WebRTC reported an unknown error."),
      );
    }
  }

  private async handleLocalSignal(json: string): Promise<void> {
    let signal: Record<string, unknown>;
    try {
      signal = JSON.parse(json) as Record<string, unknown>;
    } catch {
      throw new Error("Java WebRTC produced an invalid signaling message.");
    }
    if (
      (signal.type === "offer" || signal.type === "answer") &&
      typeof signal.sdp === "string"
    ) {
      this.localFingerprint = parseFingerprint(signal.sdp);
      await this.updateSafetyCode();
      const type = signal.type;
      const pending = this.queueSignal(type, { sdp: signal.sdp });
      await pending;
      return;
    }
    if (typeof signal.candidate === "string") {
      const candidate = signal.candidate.length === 0 ? null : signal;
      await this.queueSignal("ice-candidate", { candidate });
      return;
    }
    throw new Error("Java WebRTC produced an unsupported signaling message.");
  }

  private queueSignal(
    type: string,
    payload: Record<string, unknown>,
  ): Promise<void> {
    if (!this.remotePeerId) {
      this.pendingSignals.push(JSON.stringify({ type, payload }));
      return Promise.resolve();
    }
    return this.enqueueSignal(type, payload);
  }

  private enqueueSignal(
    type: string,
    payload: Record<string, unknown>,
  ): Promise<void> {
    const send = async () => {
      await this.request("/v1/rooms/" + this.roomId + "/messages", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ toPeerId: this.remotePeerId, type, payload }),
      });
    };
    const pending = this.signalSendQueue.then(send);
    this.signalSendQueue = pending.catch(() => undefined);
    return pending;
  }

  private async flushPendingSignals(): Promise<void> {
    if (!this.remotePeerId || this.pendingSignals.length === 0) return;
    const queued = this.pendingSignals.splice(0);
    for (const value of queued) {
      const item = JSON.parse(value) as {
        type: string;
        payload: Record<string, unknown>;
      };
      await this.enqueueSignal(item.type, item.payload);
    }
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
          if (!response.ok)
            throw new Error(
              body?.error?.message ??
                "Signaling poll failed (" + response.status + ").",
            );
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
    if (!this.remotePeerId) {
      this.remotePeerId = message.fromPeerId;
      await this.flushPendingSignals();
    }
    if (message.fromPeerId !== this.remotePeerId) return;

    if (message.type === "peer-joined") {
      await this.flushPendingSignals();
      return;
    }
    if (message.type === "offer" || message.type === "answer") {
      const sdp = message.payload.sdp;
      if (typeof sdp !== "string")
        throw new Error("Received an invalid WebRTC SDP message.");
      this.remoteFingerprint = parseFingerprint(sdp);
      await this.updateSafetyCode();
      await this.files.signal({
        sessionId: this.sessionId,
        message: JSON.stringify({
          type: message.type,
          sdp,
        }),
      });
      return;
    }
    if (message.type === "ice-candidate") {
      const candidate = message.payload.candidate;
      const candidateMessage =
        candidate === null ? { candidate: "" } : candidate;
      await this.files.signal({
        sessionId: this.sessionId,
        message: JSON.stringify(candidateMessage),
      });
      return;
    }
    if (message.type === "hangup" || message.type === "peer-left") {
      await this.close(false);
      this.callbacks.onError("The other peer left the Internet session.");
    }
  }

  private async updateSafetyCode(): Promise<void> {
    if (
      !this.localFingerprint ||
      !this.remoteFingerprint ||
      this.authCode ||
      this.safetyCodePromise
    )
      return;
    this.safetyCodePromise = (async () => {
      const code = await safetyCode(
        this.localFingerprint as string,
        this.remoteFingerprint as string,
      );
      if (this.closed) return;
      this.authCode = code;
      await this.files.setSafetyCode({ sessionId: this.sessionId, code });
      this.publish();
    })();
    try {
      await this.safetyCodePromise;
    } finally {
      this.safetyCodePromise = null;
    }
  }

  async confirmSafetyCode(): Promise<void> {
    if (!this.authCode || !this.controlChannelOpen) {
      throw new Error(
        "The Java WebRTC connection is not ready for safety-code verification.",
      );
    }
    if (this.localConfirmed) return;
    await this.files.confirmSafetyCode({
      sessionId: this.sessionId,
      code: this.authCode,
    });
    this.localConfirmed = true;
    this.publish();
  }

  async sendFile(fileName: string): Promise<void> {
    if (!this.isSecure())
      throw new Error(
        "Both devices must confirm the matching safety code first.",
      );
    await this.files.sendFile({ sessionId: this.sessionId, fileName });
  }

  async acceptIncomingFile(): Promise<boolean> {
    const offer = this.incomingOffer;
    if (!offer || !this.isSecure())
      throw new Error("There is no verified incoming file offer.");
    const accepted = await this.files.acceptFile({
      sessionId: this.sessionId,
      transferId: offer.transferId,
      fileName: offer.fileName,
    });
    if (!accepted) return false;
    this.incomingOffer = null;
    this.callbacks.onIncomingFile(null);
    return true;
  }

  async rejectIncomingFile(): Promise<void> {
    const offer = this.incomingOffer;
    if (!offer) return;
    await this.files.rejectFile({
      sessionId: this.sessionId,
      transferId: offer.transferId,
    });
    this.incomingOffer = null;
    this.callbacks.onIncomingFile(null);
  }

  async cancelTransfer(): Promise<void> {
    await this.files.cancelTransfer({ sessionId: this.sessionId });
  }

  private isSecure(): boolean {
    return this.localConfirmed && this.remoteConfirmed;
  }

  async close(notifyRemote = true): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    this.pollAbort?.abort();
    this.pollAbort = null;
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
    await this.files
      .closePeer({ sessionId: this.sessionId })
      .catch(() => undefined);
    this.unsubscribe?.();
    this.unsubscribe = null;
    this.callbacks.onIncomingFile(null);
    this.publish();
  }
}
