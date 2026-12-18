import type {
  BackendEvent,
  BackendStatusSnapshot,
  DownloadAccepted,
  FileSearchResponse,
  DiscoveredPeerSnapshot,
  P2PBridgeApi,
  PeerSnapshot,
  RemoteFileSearchResult,
  RemotePeerSnapshot,
  ResumableDownloadSnapshot,
  SecuritySnapshot,
  SharedDirectorySnapshot,
  SharedFileSnapshot,
  TransferSnapshot,
  UploadTransferSnapshot,
} from "../../electron/shared/contracts";

interface DownloadedFileSnapshot {
  peerId: string;
  fileName: string;
  path: string;
  size: number;
  sha256: string;
}

const DEVICE_NAME_KEY = "p2p-file-sharing.device-name";
const transfers = new Map<string, TransferSnapshot>();
const eventSubscribers = new Set<(event: BackendEvent) => void>();
let nativeEventSetup: Promise<void> | null = null;

function errorText(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function publish(event: string, data: Record<string, unknown>): void {
  for (const subscriber of eventSubscribers) {
    try {
      subscriber({ event, data });
    } catch (error) {
      console.error("[TauriBridge] Event subscriber failed:", error);
    }
  }
}

function ensureNativeEvents(): void {
  if (nativeEventSetup) return;

  nativeEventSetup = (async () => {
    const unlisten = await Promise.all([
      window.__TAURI__.event.listen<{ peers: DiscoveredPeerSnapshot[] }>(
        "peerDiscoveryChanged",
        ({ payload }) => publish("peerDiscoveryChanged", { peers: payload.peers }),
      ),
      window.__TAURI__.event.listen<{ message: string }>(
        "peerDiscoveryError",
        ({ payload }) => publish("peerDiscoveryError", { message: payload.message }),
      ),
    ]);

    // The root React application lives for the lifetime of this WebView.
    // Retain the native listeners and let App unsubscribe its local callback.
    void unlisten;
  })().catch((error: unknown) => {
    nativeEventSetup = null;
    publish("peerDiscoveryError", {
      message: "Could not subscribe to native peer events: " + errorText(error),
    });
  });
}

function updateTransfer(snapshot: TransferSnapshot): void {
  transfers.set(snapshot.taskId, snapshot);
  publish("transferStatusChanged", snapshot as unknown as Record<string, unknown>);
}

function unsupported<T>(feature: string): Promise<T> {
  return Promise.reject(
    new Error(feature + " has not been migrated to the Rust Core yet."),
  );
}

async function pickDirectory(title: string): Promise<string | null> {
  const selected = await window.__TAURI__.dialog.open({
    title,
    directory: true,
    multiple: false,
  });
  if (Array.isArray(selected)) {
    return selected[0] ?? null;
  }
  return selected;
}

async function getDeviceName(): Promise<string> {
  let saved: string | null = null;
  try {
    saved = window.localStorage.getItem(DEVICE_NAME_KEY);
  } catch {
    // Storage may be disabled by the WebView profile. The native default
    // remains usable and no secrets are stored in localStorage.
  }

  if (saved?.trim()) {
    const normalized = await window.__TAURI__.core.invoke<string>(
      "set_device_name",
      { deviceName: saved },
    );
    return normalized;
  }

  return window.__TAURI__.core.invoke<string>("get_device_name");
}

async function setDeviceName(value: string): Promise<string> {
  const normalized = await window.__TAURI__.core.invoke<string>(
    "set_device_name",
    { deviceName: value },
  );
  try {
    window.localStorage.setItem(DEVICE_NAME_KEY, normalized);
  } catch {
    // The native state is already updated for this application session.
  }
  return normalized;
}

async function startDownload(
  peerIds: string[],
  fileName: string,
): Promise<DownloadAccepted | null> {
  const candidates = [...new Set(peerIds.filter((peerId) => peerId.trim()))];
  if (candidates.length === 0) {
    throw new Error("At least one connected source peer is required.");
  }

  const destinationDirectory = await pickDirectory("Choose the download folder");
  if (!destinationDirectory) return null;

  const taskId = crypto.randomUUID();
  const initial: TransferSnapshot = {
    taskId,
    peerId: candidates[0],
    fileName,
    targetFileName: fileName,
    status: "QUEUED",
    receivedBytes: 0,
    totalBytes: 0,
    detail: candidates.length > 1
      ? "Queued. Rust currently downloads from one verified source at a time and retries another candidate if needed."
      : "Queued for a verified single-source download.",
    sourcePeerIds: candidates,
  };
  updateTransfer(initial);

  // Rust owns the socket, TLS session, file writes and SHA-256 verification.
  // Run the command after returning the task ID so the existing React UI can
  // display the transfer and receive terminal status events.
  void (async () => {
    const failures: string[] = [];
    for (const peerId of candidates) {
      updateTransfer({
        ...initial,
        peerId,
        status: "TRANSFERRING",
        detail: "Downloading from " + peerId + " over TLS 1.3.",
        sourcePeerIds: [peerId],
      });
      try {
        const downloaded = await window.__TAURI__.core.invoke<DownloadedFileSnapshot>(
          "download_peer_file",
          { peerId, fileName, destinationDirectory },
        );
        updateTransfer({
          ...initial,
          peerId: downloaded.peerId,
          fileName: downloaded.fileName,
          targetFileName: downloaded.fileName,
          status: "COMPLETED",
          receivedBytes: downloaded.size,
          totalBytes: downloaded.size,
          detail: "SHA-256 verified. Saved to " + downloaded.path,
          sourcePeerIds: [downloaded.peerId],
        });
        return;
      } catch (error) {
        failures.push(peerId + ": " + errorText(error));
      }
    }

    updateTransfer({
      ...initial,
      status: "FAILED",
      detail: failures.join(" | ") || "No source peer was available.",
    });
  })().catch((error: unknown) => {
    updateTransfer({
      ...initial,
      status: "FAILED",
      detail: errorText(error),
    });
  });

  return {
    taskId,
    targetFileName: fileName,
    status: "QUEUED",
  };
}

export function installTauriBridge(): void {
  const invoke = window.__TAURI__.core.invoke;

  const api: P2PBridgeApi = {
    backend: {
      getStatus: async (): Promise<BackendStatusSnapshot> => {
        const health = await invoke<{ ready: boolean }>("app_health");
        return health.ready
          ? { status: "READY" }
          : { status: "FAILED", error: "The native Rust Core is not ready." };
      },
      restart: async (): Promise<BackendStatusSnapshot> => {
        const health = await invoke<{ ready: boolean }>("app_health");
        return health.ready
          ? { status: "READY" }
          : { status: "FAILED", error: "The native Rust Core is not ready." };
      },
    },
    peer: {
      start: async (input) => {
        const deviceName = await getDeviceName();
        const snapshot = await invoke<Awaited<ReturnType<P2PBridgeApi["peer"]["start"]>>>(
          "start_peer",
          {
            bindAddress: input.bindAddress,
            port: input.port,
            deviceName,
          },
        );
        publish("peerStatusChanged", snapshot as unknown as Record<string, unknown>);
        return snapshot;
      },
      stop: async () => {
        const snapshot = await invoke<Awaited<ReturnType<P2PBridgeApi["peer"]["stop"]>>>("stop_peer");
        publish("peerStatusChanged", snapshot as unknown as Record<string, unknown>);
        publish("connectionStatusChanged", {});
        return snapshot;
      },
      getStatus: () => invoke<PeerSnapshot>("peer_status"),
      list: () => invoke<RemotePeerSnapshot[]>("list_peers"),
      discoveredList: () => invoke<DiscoveredPeerSnapshot[]>("list_lan_discovered_peers"),
      connect: async (input) => {
        const nearby = await invoke<DiscoveredPeerSnapshot[]>("list_lan_discovered_peers");
        const match = nearby.find((peer) =>
          peer.host === input.host && peer.port === input.port
        );
        const connected = await invoke<RemotePeerSnapshot>("connect_peer", {
          host: input.host,
          port: input.port,
          expectedPeerId: match?.peerId ?? null,
        });
        publish("connectionStatusChanged", {});
        return connected;
      },
      disconnect: async (peerId) => {
        const result = await invoke<RemotePeerSnapshot>("disconnect_peer", { peerId });
        publish("connectionStatusChanged", {});
        return result;
      },
      getDeviceName,
      setDeviceName,
    },
    share: {
      chooseAndSetDirectory: async (): Promise<SharedDirectorySnapshot | null> => {
        const path = await pickDirectory("Choose a folder to share");
        if (!path) return null;
        const snapshot = await invoke<SharedDirectorySnapshot>(
          "set_shared_directory",
          { path },
        );
        publish("sharedDirectoryChanged", snapshot as unknown as Record<string, unknown>);
        return snapshot;
      },
      getDirectory: () => invoke<SharedDirectorySnapshot>("get_shared_directory"),
      listLocalFiles: () => invoke<SharedFileSnapshot[]>("list_local_shared_files"),
    },
    files: {
      listRemote: (peerId) => invoke<RemoteFileSearchResult[]>("list_remote_files", { peerId }),
      search: (keyword) => invoke<FileSearchResponse>("search_peer_files", { keyword }),
    },
    security: {
      getStatus: () => invoke<SecuritySnapshot>("security_status"),
      trustPeer: (fingerprint) => invoke<SecuritySnapshot>("trust_peer", { fingerprint }),
      untrustPeer: (fingerprint) => invoke<SecuritySnapshot>("untrust_peer", { fingerprint }),
    },
    transfer: {
      download: (peerId, fileName) => startDownload([peerId], fileName),
      downloadMulti: (peerIds, fileName) => startDownload(peerIds, fileName),
      cancel: async (_taskId): Promise<TransferSnapshot> => unsupported("Transfer cancellation"),
      list: async () => [...transfers.values()].sort((a, b) => b.taskId.localeCompare(a.taskId)),
      listResumable: async (_promptForDirectory?: boolean): Promise<ResumableDownloadSnapshot[]> => [],
      resume: async (_taskId, _peerIds) => unsupported<DownloadAccepted>("Resumable LAN downloads"),
    },
    uploadTransfers: {
      list: async (): Promise<UploadTransferSnapshot[]> => [],
      cancel: async (_transferId, _peerId) => unsupported<UploadTransferSnapshot>("Outgoing upload cancellation"),
    },
    internet: {
      openSharedFile: async (_fileName) => unsupported("Internet file sending") as Promise<never>,
      getResumeOffset: async (_input) => unsupported("Internet transfer resume"),
      readSharedFileChunk: async (_input) => unsupported("Internet file sending"),
      closeSharedFile: async (_handleId) => unsupported("Internet file sending cleanup"),
      beginReceive: async (_input) => unsupported("Internet file receiving"),
      writeReceivedChunk: async (_input) => unsupported("Internet file receiving"),
      completeReceive: async (_input) => unsupported("Internet file receiving"),
      abortReceive: async (_handleId) => unsupported("Internet file receiving cleanup"),
      suspendReceive: async (_handleId) => unsupported("Internet transfer checkpoint"),
    },
    onEvent: (listener) => {
      eventSubscribers.add(listener);
      ensureNativeEvents();
      return () => eventSubscribers.delete(listener);
    },
  };

  window.p2p = api;
}
