export type BackendState = "STARTING" | "READY" | "FAILED" | "STOPPED";

export interface BackendStatusSnapshot {
  status: BackendState;
  error?: string;
}

export interface NetworkAddressSnapshot {
  address: string;
  interfaceName: string;
  displayName: string;
  category: string;
  virtual: boolean;
}

export interface PeerSnapshot {
  peerId: string;
  status: "STOPPED" | "STARTING" | "RUNNING" | "STOPPING";
  bindAddress: string;
  port: number;
  addresses: string[];
  networkAddresses?: NetworkAddressSnapshot[];
}

export interface SecuritySnapshot {
  protocol: "TLSv1.3";
  localFingerprint: string;
  trustedFingerprints: string[];
}

export interface RemotePeerSnapshot {
  peerId: string;
  host: string;
  port: number;
  direction: "INCOMING" | "OUTGOING";
  status: "CONNECTING" | "CONNECTED" | "DISCONNECTED";
  connectedAt: string;
  deviceName: string;
}

export interface DiscoveredPeerSnapshot {
  peerId: string;
  deviceName: string;
  host: string;
  port: number;
  lastSeenAt: string;
}

export interface SharedDirectorySnapshot {
  configured: boolean;
  path: string | null;
}

export interface SharedFileSnapshot {
  fileName: string;
  size: number;
}

export interface RemoteFileSearchResult extends SharedFileSnapshot {
  peerId: string;
  host: string;
  port: number;
}

export interface FileSearchError {
  peerId: string | null;
  code: string;
  message: string;
}

export interface FileSearchResponse {
  results: RemoteFileSearchResult[];
  errors: FileSearchError[];
}

export interface DownloadAccepted {
  taskId: string;
  targetFileName: string;
  status: TransferStatus;
}

export type TransferStatus =
  | "QUEUED"
  | "CONNECTING"
  | "TRANSFERRING"
  | "VERIFYING"
  | "COMPLETED"
  | "FAILED"
  | "CANCELLED"
  | "PAUSED";

export interface ResumableDownloadSnapshot {
  taskId: string;
  fileName: string;
  targetFileName: string;
  totalBytes: number;
  receivedBytes: number;
  totalChunks: number;
  completedChunks: number;
  destinationDir?: string;
}

export interface TransferSnapshot {
  taskId: string;
  peerId: string;
  fileName: string;
  targetFileName: string;
  status: TransferStatus;
  receivedBytes: number;
  totalBytes: number;
  detail: string;
  sourcePeerIds?: string[];
  totalChunks?: number;
  completedChunks?: number;
}

export type UploadTransferStatus =
  | "TRANSFERRING"
  | "COMPLETED"
  | "FAILED"
  | "CANCELLED"
  | "PAUSED"
  | "INTERRUPTED";

export interface UploadTransferSnapshot {
  transferId: string;
  peerId: string;
  peerName: string;
  peerHost: string;
  fileName: string;
  sentBytes: number;
  totalBytes: number;
  status: UploadTransferStatus;
  detail: string;
  startedAt: string;
  updatedAt: string;
}

export interface InternetSharedFileHandle {
  handleId: string;
  fileName: string;
  size: number;
  sha256: string;
}

export interface InternetReceiveHandle {
  handleId: string;
  fileName: string;
  size: number;
  offset: number;
}

export interface InternetSessionSnapshot {
  status: "IDLE" | "SIGNALING" | "CONNECTING" | "VERIFYING" | "CONNECTED" | "CLOSED" | "FAILED";
  invite: string | null;
  authenticationCode: string | null;
  localConfirmed: boolean;
  remoteConfirmed: boolean;
  secure: boolean;
  detail: string;
  iceTransportPolicy: "all" | "relay";
  selectedRoute: "DIRECT" | "RELAY" | "UNKNOWN";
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
  status: "OFFERED" | "TRANSFERRING" | "COMPLETED" | "FAILED" | "CANCELLED" | "INTERRUPTED";
  detail: string;
}

export interface BackendEvent {
  event: string;
  data: Record<string, unknown>;
}

export interface P2PBridgeApi {
  backend: {
    getStatus(): Promise<BackendStatusSnapshot>;
    restart(): Promise<BackendStatusSnapshot>;
  };
  peer: {
    start(input: { bindAddress: string; port: number }): Promise<PeerSnapshot>;
    stop(): Promise<PeerSnapshot>;
    getStatus(): Promise<PeerSnapshot>;
    list(): Promise<RemotePeerSnapshot[]>;
    discoveredList(): Promise<DiscoveredPeerSnapshot[]>;
    connect(input: { host: string; port: number }): Promise<RemotePeerSnapshot>;
    disconnect(peerId: string): Promise<RemotePeerSnapshot>;
    getDeviceName(): Promise<string>;
    setDeviceName(name: string): Promise<string>;
  };
  share: {
    chooseAndSetDirectory(): Promise<SharedDirectorySnapshot | null>;
    getDirectory(): Promise<SharedDirectorySnapshot>;
    listLocalFiles(): Promise<SharedFileSnapshot[]>;
  };
  files: {
    listRemote(peerId: string): Promise<RemoteFileSearchResult[]>;
    search(keyword: string): Promise<FileSearchResponse>;
  };
  security: {
    getStatus(): Promise<SecuritySnapshot>;
    trustPeer(fingerprint: string): Promise<SecuritySnapshot>;
    untrustPeer(fingerprint: string): Promise<SecuritySnapshot>;
  };
  transfer: {
    download(peerId: string, fileName: string): Promise<DownloadAccepted | null>;
    downloadMulti(peerIds: string[], fileName: string): Promise<DownloadAccepted | null>;
    cancel(taskId: string): Promise<TransferSnapshot>;
    list(): Promise<TransferSnapshot[]>;
    listResumable(promptForDirectory?: boolean): Promise<ResumableDownloadSnapshot[] | null>;
    resume(taskId: string, peerIds: string[]): Promise<DownloadAccepted>;
  };
  uploadTransfers: {
    list(): Promise<UploadTransferSnapshot[]>;
    cancel(transferId: string, peerId: string): Promise<UploadTransferSnapshot>;
  };
  internetSession?: {
    createInvite(input: { signalingUrl: string; iceTransportPolicy: "all" | "relay" }): Promise<string>;
    joinInvite(inviteCode: string): Promise<void>;
    confirmSafetyCode(): Promise<InternetSessionSnapshot>;
    snapshot(): Promise<InternetSessionSnapshot>;
    sendFile(fileName: string): Promise<void>;
    acceptIncomingFile(fileName: string): Promise<InternetReceiveHandle | null>;
    rejectIncomingFile(): Promise<void>;
    cancelTransfer(): Promise<void>;
    close(): Promise<void>;
  };
  internet: {
    openSharedFile(fileName: string): Promise<InternetSharedFileHandle>;
    getResumeOffset(input: { transferId: string; fileName: string; size: number; sha256: string }): Promise<number>;
    readSharedFileChunk(input: { handleId: string; offset: number; length: number }): Promise<Uint8Array>;
    closeSharedFile(handleId: string): Promise<void>;
    beginReceive(input: { transferId: string; fileName: string; size: number; sha256: string }): Promise<InternetReceiveHandle | null>;
    writeReceivedChunk(input: { handleId: string; offset: number; chunk: Uint8Array }): Promise<{
      nextOffset: number;
      committedOffset: number;
    }>;
    completeReceive(input: { handleId: string; sha256: string }): Promise<{ fileName: string; size: number; sha256: string }>;
    abortReceive(handleId: string): Promise<void>;
    suspendReceive(handleId: string): Promise<void>;
  };
  onEvent(listener: (event: BackendEvent) => void): () => void;
}
