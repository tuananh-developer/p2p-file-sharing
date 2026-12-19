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
  InternetSessionSnapshot,
  InternetTransferProgress,
  InternetIncomingFileOffer,
  InternetReceiveHandle,
} from "../../electron/shared/contracts";

interface DownloadedFileSnapshot {
  peerId: string;
  fileName: string;
  path: string;
  size: number;
  sha256: string;
}

const transfers = new Map<string, TransferSnapshot>();
const resumableDirectories = new Map<string, string>();
let lastDownloadDirectory: string | null = null;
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
      window.__TAURI__.event.listen<Record<string, unknown>>(
        "transferProgress",
        ({ payload }) => {
          const snapshot = payload as unknown as TransferSnapshot;
          const previous = transfers.get(snapshot.taskId);
          transfers.set(snapshot.taskId, { ...previous, ...snapshot });
          publish("transferProgress", payload);
        },
      ),
      window.__TAURI__.event.listen<Record<string, unknown>>(
        "transferStatusChanged",
        ({ payload }) => {
          const snapshot = payload as unknown as TransferSnapshot;
          transfers.set(snapshot.taskId, snapshot);
          publish("transferStatusChanged", payload);
        },
      ),
      window.__TAURI__.event.listen<Record<string, unknown>>(
        "uploadTransferProgress",
        ({ payload }) => publish("uploadTransferProgress", payload),
      ),
      window.__TAURI__.event.listen<Record<string, unknown>>(
        "uploadTransferStatusChanged",
        ({ payload }) => publish("uploadTransferStatusChanged", payload),
      ),
      window.__TAURI__.event.listen<InternetSessionSnapshot>(
        "internetStateChanged",
        ({ payload }) => publish("internetStateChanged", payload as unknown as Record<string, unknown>),
      ),
      window.__TAURI__.event.listen<InternetIncomingFileOffer | null>(
        "internetIncomingFileOffer",
        ({ payload }) => publish("internetIncomingFileOffer", payload
          ? payload as unknown as Record<string, unknown>
          : {}),
      ),
      window.__TAURI__.event.listen<InternetTransferProgress>(
        "internetTransferProgress",
        ({ payload }) => publish("internetTransferProgress", payload as unknown as Record<string, unknown>),
      ),
      window.__TAURI__.event.listen<{ message: string }>(
        "internetError",
        ({ payload }) => publish("internetError", { message: payload.message }),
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

async function waitForNativeEvents(): Promise<void> {
  ensureNativeEvents();
  await nativeEventSetup;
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
  return window.__TAURI__.core.invoke<string>("get_device_name");
}

async function setDeviceName(value: string): Promise<string> {
  return window.__TAURI__.core.invoke<string>("set_device_name", {
    deviceName: value,
  });
}

async function startDownload(
  peerIds: string[],
  fileName: string,
): Promise<DownloadAccepted | null> {
  ensureNativeEvents();
  await nativeEventSetup;

  const candidates = [...new Set(peerIds.filter((peerId) => peerId.trim()))];
  const firstPeerId = candidates[0];
  if (!firstPeerId) {
    throw new Error("At least one connected source peer is required.");
  }

  const destinationDirectory = await pickDirectory("Choose the download folder");
  if (!destinationDirectory) return null;

  lastDownloadDirectory = destinationDirectory;
  const taskId = crypto.randomUUID();
  const initial: TransferSnapshot = {
    taskId,
    peerId: firstPeerId,
    fileName,
    targetFileName: fileName,
    status: "QUEUED",
    receivedBytes: 0,
    totalBytes: 0,
    detail: candidates.length > 1
      ? "Queued for concurrent, integrity-checked ranges across matching LAN peers."
      : "Queued for a verified single-source download.",
    sourcePeerIds: candidates,
  };
  updateTransfer(initial);

  // Rust owns source validation, concurrent range scheduling, TLS sessions,
  // file writes, cancellation and final SHA-256 verification.
  void window.__TAURI__.core.invoke<DownloadedFileSnapshot>(
    "download_peer_files",
    { taskId, peerIds: candidates, fileName, destinationDirectory },
  ).then((downloaded) => {
    updateTransfer({
      ...initial,
      peerId: downloaded.peerId,
      fileName: downloaded.fileName,
      targetFileName: downloaded.fileName,
      status: "COMPLETED",
      receivedBytes: downloaded.size,
      totalBytes: downloaded.size,
      detail: "SHA-256 verified. Saved to " + downloaded.path,
      sourcePeerIds: candidates,
    });
  }).catch((error: unknown) => {
    if (transfers.get(taskId)?.status === "CANCELLED") return;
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
      cancel: async (taskId): Promise<TransferSnapshot> => {
        const current = transfers.get(taskId);
        if (!current) {
          throw new Error("The requested download is not present in this session.");
        }
        await invoke<void>("cancel_peer_download", { taskId });
        const cancelled: TransferSnapshot = {
          ...current,
          status: "CANCELLED",
          detail: "Cancellation requested. Waiting for native transfer shutdown.",
        };
        updateTransfer(cancelled);
        return cancelled;
      },
      list: async () => [...transfers.values()].sort((a, b) => b.taskId.localeCompare(a.taskId)),
      listResumable: async (promptForDirectory = true): Promise<ResumableDownloadSnapshot[] | null> => {
        let destinationDirectory = lastDownloadDirectory;
        if (promptForDirectory) {
          destinationDirectory = await pickDirectory("Choose the download folder to scan");
          if (!destinationDirectory) return null;
          lastDownloadDirectory = destinationDirectory;
        } else if (!destinationDirectory) {
          return [];
        }
        const snapshots = await invoke<ResumableDownloadSnapshot[]>(
          "list_resumable_peer_downloads",
          { destinationDirectory },
        );
        for (const snapshot of snapshots) {
          snapshot.destinationDir = destinationDirectory;
          resumableDirectories.set(snapshot.taskId, destinationDirectory);
        }
        return snapshots;
      },
      resume: async (taskId, peerIds): Promise<DownloadAccepted> => {
        const destinationDirectory = resumableDirectories.get(taskId);
        if (!destinationDirectory) {
          throw new Error("Scan the download folder for partial files before continuing this transfer.");
        }
        const snapshot = (await invoke<ResumableDownloadSnapshot[]>(
          "list_resumable_peer_downloads",
          { destinationDirectory },
        )).find((item) => item.taskId === taskId);
        if (!snapshot) {
          throw new Error("The saved partial download is no longer available.");
        }
        const candidates = [...new Set(peerIds.filter((peerId) => peerId.trim()))];
        const firstPeerId = candidates[0];
        if (!firstPeerId) {
          throw new Error("At least one connected source peer is required to resume.");
        }
        const initial: TransferSnapshot = {
          taskId,
          peerId: firstPeerId,
          fileName: snapshot.fileName,
          targetFileName: snapshot.targetFileName,
          status: "QUEUED",
          receivedBytes: snapshot.receivedBytes,
          totalBytes: snapshot.totalBytes,
          detail: "Revalidating saved ranges and source SHA-256 before resuming.",
          sourcePeerIds: candidates,
          totalChunks: snapshot.totalChunks,
          completedChunks: snapshot.completedChunks,
        };
        updateTransfer(initial);
        void invoke<DownloadedFileSnapshot>("resume_peer_download", {
          taskId,
          peerIds: candidates,
          destinationDirectory,
        }).then((downloaded) => {
          updateTransfer({
            ...initial,
            peerId: downloaded.peerId,
            fileName: downloaded.fileName,
            targetFileName: downloaded.fileName,
            status: "COMPLETED",
            receivedBytes: downloaded.size,
            totalBytes: downloaded.size,
            detail: "SHA-256 verified. Resumed download saved to " + downloaded.path,
            completedChunks: snapshot.totalChunks,
          });
          resumableDirectories.delete(taskId);
        }).catch((error: unknown) => {
          if (transfers.get(taskId)?.status === "CANCELLED") return;
          updateTransfer({
            ...initial,
            status: "FAILED",
            detail: errorText(error),
          });
        });
        return {
          taskId,
          targetFileName: snapshot.targetFileName,
          status: "QUEUED",
        };
      },
    },
    uploadTransfers: {
      list: () => invoke<UploadTransferSnapshot[]>("list_peer_upload_transfers"),
      cancel: (transferId, peerId) => invoke<UploadTransferSnapshot>(
        "cancel_peer_upload_transfer",
        { transferId, peerId },
      ),
    },
    internetSession: {
      createInvite: async (input) => {
        await waitForNativeEvents();
        return invoke<string>("create_native_internet_session", {
          signalingUrl: input.signalingUrl,
          iceTransportPolicy: input.iceTransportPolicy,
        });
      },
      joinInvite: async (inviteCode) => {
        await waitForNativeEvents();
        return invoke("join_native_internet_session", { inviteCode });
      },
      confirmSafetyCode: () => invoke<InternetSessionSnapshot>("confirm_native_internet_safety_code"),
      snapshot: () => invoke<InternetSessionSnapshot>("get_native_internet_session_snapshot"),
      sendFile: (fileName) => invoke("send_native_internet_file", { fileName }),
      acceptIncomingFile: async (fileName) => {
        const targetPath = await (window as unknown as {
          __TAURI__?: { dialog?: { save?: (options: Record<string, unknown>) => Promise<string | null> } }
        }).__TAURI__?.dialog?.save?.({
          title: "Save incoming file",
          defaultPath: fileName,
        });
        if (!targetPath) return null;
        return invoke<InternetReceiveHandle>("accept_native_internet_file", { targetPath });
      },
      rejectIncomingFile: () => invoke("reject_native_internet_file"),
      cancelTransfer: () => invoke("cancel_native_internet_transfer"),
      close: () => invoke("close_native_internet_session"),
    },
    internet: {
      openSharedFile: (fileName) => invoke("open_internet_shared_file", { fileName }),
      getResumeOffset: (input) => invoke("get_internet_receive_resume_offset", input),
      readSharedFileChunk: async (input) => {
        const bytes = await invoke<number[]>("read_internet_shared_file_chunk", input);
        return Uint8Array.from(bytes);
      },
      closeSharedFile: (handleId) => invoke("close_internet_shared_file", { handleId }),
      beginReceive: async (input) => {
        const targetPath = await (window as unknown as {
          __TAURI__?: { dialog?: { save?: (options: Record<string, unknown>) => Promise<string | null> } }
        }).__TAURI__?.dialog?.save?.({ defaultPath: input.fileName });
        if (!targetPath) return null;
        return invoke("begin_internet_receive", { ...input, targetPath });
      },
      writeReceivedChunk: (input) => invoke("write_internet_receive_chunk", {
        handleId: input.handleId,
        offset: input.offset,
        chunk: Array.from(input.chunk),
      }),
      completeReceive: (input) => invoke("complete_internet_receive", input),
      abortReceive: (handleId) => invoke("abort_internet_receive", { handleId }),
      suspendReceive: (handleId) => invoke("suspend_internet_receive", { handleId }),
    },
    onEvent: (listener) => {
      eventSubscribers.add(listener);
      ensureNativeEvents();
      return () => eventSubscribers.delete(listener);
    },
  };

  window.p2p = api;
}
