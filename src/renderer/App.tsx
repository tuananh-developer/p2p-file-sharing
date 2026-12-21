import {
  useCallback,
  useEffect,
  useMemo,
  useRef,
  useState,
  type ClipboardEvent,
  type FormEvent,
  type ReactNode,
} from "react";
import type {
  BackendEvent,
  BackendStatusSnapshot,
  DiscoveredPeerSnapshot,
  FileSearchResponse,
  PeerSnapshot,
  RemoteFileSearchResult,
  RemotePeerSnapshot,
  SharedDirectorySnapshot,
  SharedFileSnapshot,
  TransferSnapshot,
  UploadTransferSnapshot,
  ResumableDownloadSnapshot,
  SecuritySnapshot,
} from "../shared/contracts";
import {
  InternetPeerSession,
  type InternetIncomingFileOffer,
  type InternetSessionSnapshot,
  type InternetTransferProgress,
  type IceTransportPolicyMode,
} from "./internetPeer";
import { CustomSelect } from "./CustomSelect";
import {
  TransferRateTracker,
  formatTransferEta,
  formatTransferSpeed,
  type TransferRateEstimate,
} from "./transferMetrics";

type WorkspacePage =
  | "home"
  | "my-files"
  | "shared"
  | "devices"
  | "transfers"
  | "recent"
  | "security"
  | "settings";

interface ActivityItem {
  id: string;
  message: string;
  level: string;
  category: string;
  time: string;
}

interface RecentPeerEndpoint {
  host: string;
  port: number;
}

const DEFAULT_P2P_LISTENING_PORT = 37_611;
const SIGNALING_URL =
  import.meta.env.VITE_SIGNALING_URL?.trim() ||
  "https://p2p-file-sharing-signaling.p2p-share-vn.workers.dev";
const INTERNET_TRANSFER_HISTORY_KEY = "p2p-file-sharing.internet-transfer-history";
const MAX_INTERNET_TRANSFER_HISTORY = 100;

interface InternetTransferRecord extends InternetTransferProgress {
  recordId: string;
  createdAt: string;
  updatedAt: string;
}

function isTerminalInternetTransfer(status: InternetTransferProgress["status"]): boolean {
  return ["COMPLETED", "FAILED", "CANCELLED", "INTERRUPTED"].includes(status);
}

function loadInternetTransferHistory(): InternetTransferRecord[] {
  try {
    const raw = window.localStorage.getItem(INTERNET_TRANSFER_HISTORY_KEY);
    if (!raw) return [];
    const parsed: unknown = JSON.parse(raw);
    if (!Array.isArray(parsed)) return [];

    const now = new Date().toISOString();
    return parsed
      .filter((item): item is Record<string, unknown> => !!item && typeof item === "object")
      .filter((item) =>
        typeof item.recordId === "string" &&
        typeof item.transferId === "string" &&
        typeof item.fileName === "string" &&
        (item.direction === "SENDING" || item.direction === "RECEIVING") &&
        Number.isSafeInteger(item.transferredBytes) &&
        Number.isSafeInteger(item.totalBytes) &&
        typeof item.status === "string" &&
        ["OFFERED", "TRANSFERRING", "RECONNECTING", "COMPLETED", "FAILED", "CANCELLED", "INTERRUPTED"].includes(item.status) &&
        typeof item.detail === "string"
      )
      .slice(0, MAX_INTERNET_TRANSFER_HISTORY)
      .map((item) => {
        const interrupted =
          item.status === "OFFERED" ||
          item.status === "TRANSFERRING" ||
          item.status === "RECONNECTING";
        return {
          recordId: item.recordId as string,
          transferId: item.transferId as string,
          fileName: item.fileName as string,
          direction: item.direction as InternetTransferProgress["direction"],
          transferredBytes: Math.max(0, item.transferredBytes as number),
          totalBytes: Math.max(0, item.totalBytes as number),
          status: interrupted ? "INTERRUPTED" : item.status as InternetTransferProgress["status"],
          detail: interrupted
            ? "The application was closed before this transfer finished."
            : item.detail as string,
          createdAt: typeof item.createdAt === "string" ? item.createdAt : now,
          updatedAt: interrupted ? now : typeof item.updatedAt === "string" ? item.updatedAt : now,
        };
      });
  } catch {
    return [];
  }
}

function saveInternetTransferHistory(history: InternetTransferRecord[]): void {
  try {
    window.localStorage.setItem(
      INTERNET_TRANSFER_HISTORY_KEY,
      JSON.stringify(history.slice(0, MAX_INTERNET_TRANSFER_HISTORY)),
    );
  } catch {
    // The live transfer remains functional when local history storage is unavailable.
  }
}

function mergeInternetTransferHistory(
  current: InternetTransferRecord[],
  progress: InternetTransferProgress,
): InternetTransferRecord[] {
  const now = new Date().toISOString();
  const existingIndex = current.findIndex((item) =>
    item.transferId === progress.transferId &&
    item.direction === progress.direction &&
    !isTerminalInternetTransfer(item.status)
  );

  if (existingIndex >= 0) {
    const next = [...current];
    const existing = next[existingIndex];
    if (!existing) return current;
    next[existingIndex] = { ...existing, ...progress, updatedAt: now };
    return next.slice(0, MAX_INTERNET_TRANSFER_HISTORY);
  }

  const record: InternetTransferRecord = {
    ...progress,
    recordId: crypto.randomUUID(),
    createdAt: now,
    updatedAt: now,
  };
  return [record, ...current].slice(0, MAX_INTERNET_TRANSFER_HISTORY);
}

function App() {
  const [backend, setBackend] = useState<BackendStatusSnapshot>({
    status: "STARTING",
    runtime: "TAURI_IN_PROCESS",
  });
  const [activePage, setActivePage] = useState<WorkspacePage>("home");
  const [fileLayout, setFileLayout] = useState<"list" | "grid">("list");
  const [peer, setPeer] = useState<PeerSnapshot | null>(null);
  const [peers, setPeers] = useState<RemotePeerSnapshot[]>([]);
  const [discoveredPeers, setDiscoveredPeers] = useState<DiscoveredPeerSnapshot[]>([]);
  const [directory, setDirectory] = useState<SharedDirectorySnapshot | null>(
    null,
  );
  const [localFiles, setLocalFiles] = useState<SharedFileSnapshot[]>([]);
  const [keyword, setKeyword] = useState("");
  const [fileCategory, setFileCategory] = useState<FileCategory>("ALL");
  const [searchResults, setSearchResults] = useState<RemoteFileSearchResult[]>(
    [],
  );
  const [searchErrors, setSearchErrors] = useState<
    FileSearchResponse["errors"]
  >([]);
  const [transfers, setTransfers] = useState<TransferSnapshot[]>([]);
  const [uploadTransfers, setUploadTransfers] = useState<UploadTransferSnapshot[]>([]);
  const [deviceName, setDeviceName] = useState("");
  const [deviceNameInput, setDeviceNameInput] = useState("");
  const [resumableDownloads, setResumableDownloads] = useState<
    ResumableDownloadSnapshot[]
  >([]);
  const [activities, setActivities] = useState<ActivityItem[]>([]);
  const [security, setSecurity] = useState<SecuritySnapshot | null>(null);
  const [bindAddress, setBindAddress] = useState("0.0.0.0");
  const [remoteHost, setRemoteHost] = useState("");
  const [recentEndpoints, setRecentEndpoints] = useState<RecentPeerEndpoint[]>(
    loadRecentPeerEndpoints,
  );
  const [busy, setBusy] = useState<Record<string, boolean>>({});
  const autoScanInFlight = useRef(false);
  const [notice, setNotice] = useState<{
    kind: "success" | "error" | "info";
    message: string;
  } | null>(null);
  const [inviteInput, setInviteInput] = useState("");
  const [iceTransportPolicy, setIceTransportPolicy] =
    useState<IceTransportPolicyMode>("all");
  const [internetState, setInternetState] = useState<InternetSessionSnapshot>({
    status: "IDLE",
    invite: null,
    authenticationCode: null,
    localConfirmed: false,
    remoteConfirmed: false,
    secure: false,
    detail: "No Internet peer session.",
    iceTransportPolicy: "all",
    selectedRoute: "UNKNOWN",
    localCandidateType: null,
    remoteCandidateType: null,
  });
  const [incomingInternetFile, setIncomingInternetFile] =
    useState<InternetIncomingFileOffer | null>(null);
  const [internetProgress, setInternetProgress] =
    useState<InternetTransferProgress | null>(null);
  const [internetTransfers, setInternetTransfers] = useState<InternetTransferRecord[]>(
    loadInternetTransferHistory,
  );
  const [transferRates, setTransferRates] = useState<Record<string, TransferRateEstimate>>({});
  const transferRateTracker = useRef(new TransferRateTracker());
  const updateTransferRate = useCallback((
    key: string,
    transferredBytes: unknown,
    totalBytes: unknown,
    status: unknown,
  ) => {
    if (
      typeof transferredBytes !== "number" ||
      typeof totalBytes !== "number" ||
      typeof status !== "string"
    ) {
      return;
    }
    const estimate = transferRateTracker.current.update(
      key,
      transferredBytes,
      totalBytes,
      status,
    );
    setTransferRates((current) => {
      if (["COMPLETED", "FAILED", "CANCELLED", "INTERRUPTED", "PAUSED"].includes(status)) {
        if (!(key in current)) return current;
        const next = { ...current };
        delete next[key];
        return next;
      }
      return { ...current, [key]: estimate };
    });
  }, []);
  const internetSession = useRef<InternetPeerSession | null>(null);

  const internetHistoryPersistRef = useRef<{
    recordId: string;
    status: InternetTransferProgress["status"];
    transferredBytes: number;
    persistedAt: number;
  } | null>(null);

  useEffect(() => {
    const latest = internetTransfers[0];
    const previous = internetHistoryPersistRef.current;
    const shouldPersist =
      !latest ||
      !previous ||
      latest.recordId !== previous.recordId ||
      latest.status !== previous.status ||
      Math.abs(latest.transferredBytes - previous.transferredBytes) >= 1024 * 1024 ||
      Date.now() - previous.persistedAt >= 1_000;

    if (!shouldPersist) return;

    saveInternetTransferHistory(internetTransfers);
    internetHistoryPersistRef.current = latest
      ? {
          recordId: latest.recordId,
          status: latest.status,
          transferredBytes: latest.transferredBytes,
          persistedAt: Date.now(),
        }
      : null;
  }, [internetTransfers]);

  const addActivity = useCallback(
    (
      message: string,
      level = "INFO",
      timestamp?: string,
      id?: string,
      category = "APPLICATION",
    ) => {
      const parsedTime = timestamp ? new Date(timestamp) : new Date();
      const time = Number.isNaN(parsedTime.getTime())
        ? new Date().toLocaleTimeString()
        : parsedTime.toLocaleTimeString();
      setActivities((current) => {
        const entryId = id && id.length > 0 ? id : crypto.randomUUID();
        if (current.some((item) => item.id === entryId)) {
          return current;
        }
        return [
          {
            id: entryId,
            message,
            level,
            category,
            time,
          },
          ...current,
        ].slice(0, 100);
      });
    },
    [],
  );

  const refreshAll = useCallback(async () => {
    const [status, uploadList, localDeviceName] = await Promise.all([
      window.p2p.backend.getStatus(),
      window.p2p.uploadTransfers.list().catch(() => []),
      window.p2p.peer.getDeviceName().catch(() => ""),
    ]);
    setBackend(status);
    setUploadTransfers(uploadList);
    if (localDeviceName) {
      setDeviceName(localDeviceName);
      setDeviceNameInput((current) => current || localDeviceName);
    }
    if (status.status !== "READY") {
      setPeer(null);
      setPeers([]);
      setDiscoveredPeers([]);
      setDirectory(null);
      setLocalFiles([]);
      setTransfers([]);
      setResumableDownloads([]);
      setSecurity(null);
      return;
    }

    const [peerState, knownPeers, nearbyPeers, shareState, transferList, securityState, resumableList] =
      await Promise.all([
        window.p2p.peer.getStatus().catch(() => null),
        window.p2p.peer.list().catch(() => []),
        window.p2p.peer.discoveredList().catch(() => []),
        window.p2p.share.getDirectory().catch(() => null),
        window.p2p.transfer.list().catch(() => []),
        window.p2p.security.getStatus().catch(() => null),
        window.p2p.transfer.listResumable(false).catch(() => []),
      ]);

    setPeer(peerState);
    setPeers(knownPeers);
    setDiscoveredPeers(nearbyPeers);
    setDirectory(shareState);
    setTransfers(transferList);
    setSecurity(securityState);
    setResumableDownloads(resumableList ?? []);

    if (shareState?.configured) {
      const files = await window.p2p.share.listLocalFiles().catch(() => []);
      setLocalFiles(files);
    } else {
      setLocalFiles([]);
    }
  }, []);

  useEffect(() => {
    let active = true;

    const handleEvent = (event: BackendEvent) => {
      const data = event.data;
      switch (event.event) {
        case "backendStatusChanged":
          if (data.status === "READY") {
            void refreshAll().catch((error: unknown) =>
              addActivity(errorMessage(error), "ERROR"),
            );
          }
          break;
        case "peerStatusChanged":
          void window.p2p.peer
            .getStatus()
            .then(setPeer)
            .catch(() => setPeer(null));
          break;
        case "connectionStatusChanged":
          void window.p2p.peer
            .list()
            .then(setPeers)
            .catch(() => setPeers([]));
          break;
        case "peerDiscoveryChanged":
          setDiscoveredPeers(
            Array.isArray(data.peers)
              ? data.peers as unknown as DiscoveredPeerSnapshot[]
              : [],
          );
          break;
        case "peerDiscoveryError":
          addActivity(
            typeof data.message === "string"
              ? "LAN peer discovery: " + data.message
              : "LAN peer discovery encountered an error.",
            "WARNING",
          );
          break;
        case "sharedDirectoryChanged": {
          const next = data as unknown as SharedDirectorySnapshot;
          setDirectory(next);
          if (next.configured) {
            void window.p2p.share
              .listLocalFiles()
              .then(setLocalFiles)
              .catch(() => setLocalFiles([]));
          } else {
            setLocalFiles([]);
          }
          break;
        }
        case "transferProgress":
          updateTransferRate(
            "download:" + String(data.taskId ?? ""),
            data.receivedBytes,
            data.totalBytes,
            "TRANSFERRING",
          );
          setTransfers((current) => mergeTransferProgress(current, data));
          break;
        case "transferStatusChanged":
          updateTransferRate(
            "download:" + String(data.taskId ?? ""),
            data.receivedBytes,
            data.totalBytes,
            data.status,
          );
          setTransfers((current) => mergeTransferSnapshot(current, data));
          break;
        case "uploadTransferStatusChanged":
          updateTransferRate(
            "upload:" + String(data.transferId ?? "") + ":" + String(data.peerId ?? ""),
            data.sentBytes,
            data.totalBytes,
            data.status,
          );
          setUploadTransfers((current) => mergeUploadTransferSnapshot(current, data));
          break;
        case "uploadTransferProgress":
          updateTransferRate(
            "upload:" + String(data.transferId ?? "") + ":" + String(data.peerId ?? ""),
            data.sentBytes,
            data.totalBytes,
            "TRANSFERRING",
          );
          setUploadTransfers((current) => mergeUploadTransferProgress(current, data));
          break;
        case "activityLogged":
          addActivity(
            typeof data.message === "string"
              ? data.message
              : "Activity event received.",
            typeof data.level === "string" ? data.level : "INFO",
            typeof data.timestamp === "string" ? data.timestamp : undefined,
            typeof data.id === "string" ? data.id : undefined,
            typeof data.category === "string" ? data.category : "APPLICATION",
          );
          break;
        default:
          break;
      }
    };

    const unsubscribe = window.p2p.onEvent(handleEvent);
    void refreshAll().catch((error: unknown) => {
      if (active) {
        setBackend({ status: "FAILED", error: errorMessage(error) });
      }
    });

    return () => {
      active = false;
      unsubscribe();
    };
  }, [addActivity, refreshAll, updateTransferRate]);

  // Keep the local shared-file catalog fresh while the app is open.
  // This updates the Internet send list without touching the active WebRTC session.
  useEffect(() => {
    if (backend.status !== "READY" || !directory?.configured) return;

    let active = true;
    let refreshInFlight = false;

    const refreshSharedFiles = async () => {
      if (!active || refreshInFlight) return;
      refreshInFlight = true;
      try {
        const nextFiles = await window.p2p.share.listLocalFiles();
        if (!active) return;
        setLocalFiles((current) => {
          const unchanged =
            current.length === nextFiles.length &&
            current.every((file, index) =>
              file.fileName === nextFiles[index]?.fileName &&
              file.size === nextFiles[index]?.size
            );
          return unchanged ? current : nextFiles;
        });
      } catch {
        // Keep the last successful list during temporary filesystem errors.
      } finally {
        refreshInFlight = false;
      }
    };

    void refreshSharedFiles();
    const timer = window.setInterval(() => void refreshSharedFiles(), 3_000);
    return () => {
      active = false;
      window.clearInterval(timer);
    };
  }, [backend.status, directory?.configured]);

  const connectedPeers = useMemo(
    () => peers.filter((item) => item.status === "CONNECTED"),
    [peers],
  );

  const visibleSearchResults = useMemo(() => {
    const query = keyword.trim().toLocaleLowerCase();
    return searchResults.filter((file) => {
      const matchesName = !query || file.fileName.toLocaleLowerCase().includes(query);
      const matchesType = fileCategory === "ALL" || getFileCategory(file.fileName) === fileCategory;
      return matchesName && matchesType;
    });
  }, [searchResults, keyword, fileCategory]);

  // Keep a live remote catalog while the local peer is running. The backend
  // discovers peers, authenticates them, and refreshes their shared-file lists.
  useEffect(() => {
    if (peer?.status !== "RUNNING") {
      setSearchResults([]);
      setSearchErrors([]);
      return;
    }

    let active = true;
    const scan = async () => {
      if (!active || autoScanInFlight.current || busy["file-search"]) return;
      autoScanInFlight.current = true;
      try {
        const [catalog, activePeers] = await Promise.all([
          window.p2p.files.search(""),
          window.p2p.peer.list(),
        ]);
        if (!active) return;
        setSearchResults(catalog.results);
        setSearchErrors(catalog.errors);
        setPeers(activePeers);
      } catch (error) {
        if (active) addActivity("Automatic shared-file scan failed: " + errorMessage(error), "WARNING");
      } finally {
        autoScanInFlight.current = false;
      }
    };

    void scan();
    const timer = window.setInterval(() => void scan(), 10_000);
    return () => {
      active = false;
      window.clearInterval(timer);
    };
  }, [peer?.status, busy["file-search"], addActivity]);

  const runAction = useCallback(
    async (key: string, action: () => Promise<void>) => {
      setBusy((current) => ({ ...current, [key]: true }));
      setNotice(null);
      try {
        await action();
      } catch (error) {
        const message = errorMessage(error);
        setNotice({ kind: "error", message });
        addActivity(message, "ERROR");
      } finally {
        setBusy((current) => ({ ...current, [key]: false }));
      }
    },
    [addActivity],
  );

  const handleSaveDeviceName = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    const nextName = deviceNameInput.trim();
    if (!nextName) {
      setNotice({ kind: "error", message: "Enter a device name before saving." });
      return;
    }
    void runAction("device-name-save", async () => {
      const saved = await window.p2p.peer.setDeviceName(nextName);
      setDeviceName(saved);
      setDeviceNameInput(saved);
      setNotice({
        kind: "success",
        message: "Device name saved. Connected peers will see it after reconnecting.",
      });
    });
  };

  const handleStartPeer = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    void runAction("peer-start", async () => {
      const snapshot = await window.p2p.peer.start({
        bindAddress,
        port: DEFAULT_P2P_LISTENING_PORT,
      });
      setPeer(snapshot);
      setDiscoveredPeers(await window.p2p.peer.discoveredList().catch(() => []));
      const addressCount =
        snapshot.networkAddresses?.length ?? snapshot.addresses.length;
      setNotice({
        kind: "success",
        message:
          `Peer is listening on port ${snapshot.port}. ${addressCount} interface address(es) are listed below; choose the address whose network matches the other device (LAN, VM bridge, or an authorized VPN).`,
      });
    });
  };

  const handleBlockPeer = (peerId: string) => {
    const device = peers.find((item) => item.peerId === peerId);
    const label = device?.deviceName || peerId;
    if (!window.confirm(
      `Block ${label}? This disconnects the device and rejects this Peer ID until you restore it.`,
    )) return;

    void runAction("security-block-" + peerId, async () => {
      const snapshot = await window.p2p.security.revokePeer(peerId);
      setSecurity(snapshot);
      setPeers(await window.p2p.peer.list());
      setNotice({
        kind: "info",
        message: "Device blocked. Its connection was closed and this Peer ID will be rejected until restored.",
      });
    });
  };

  const handleForgetPeer = (peerId: string) => {
    const device = peers.find((item) => item.peerId === peerId);
    const label = device?.deviceName || peerId;
    if (!window.confirm(
      `Forget ${label}? This disconnects it and removes the saved public-key pin, but does not block it.`,
    )) return;

    void runAction("security-forget-" + peerId, async () => {
      const snapshot = await window.p2p.security.forgetPeer(peerId);
      setSecurity(snapshot);
      setPeers(await window.p2p.peer.list());
      setNotice({
        kind: "success",
        message: "Device forgotten. It is not blocked; its next connection will be treated as a first-use TOFU connection.",
      });
    });
  };

  const handleRestorePeer = (peerId: string) => {
    void runAction("security-restore-" + peerId, async () => {
      const snapshot = await window.p2p.security.restorePeer(peerId);
      setSecurity(snapshot);
      setNotice({
        kind: "success",
        message: "Device unblocked. Its identity will be checked and pinned again on the next successful connection.",
      });
    });
  };

  const handleStopPeer = () => {
    void runAction("peer-stop", async () => {
      const snapshot = await window.p2p.peer.stop();
      setPeer(snapshot);
      setPeers([]);
      setDiscoveredPeers([]);
      setNotice({ kind: "success", message: "Local peer stopped." });
    });
  };

  const handleRemoteHostPaste = (event: ClipboardEvent<HTMLInputElement>) => {
    const pasted = event.clipboardData.getData("text");
    const parsed = parseRemoteEndpoint(pasted);
    if (parsed.port === null) {
      return;
    }
    event.preventDefault();
    if (Number(parsed.port) !== DEFAULT_P2P_LISTENING_PORT) {
      setRemoteHost(pasted.trim());
      setNotice({
        kind: "error",
        message: `This version uses fixed TCP port ${DEFAULT_P2P_LISTENING_PORT}. Use ${formatPeerEndpoint(parsed.host, DEFAULT_P2P_LISTENING_PORT)}.`,
      });
      return;
    }
    setRemoteHost(parsed.host);
  };

  const handleCopyLocalEndpoint = async (address: string, port: number) => {
    const endpoint = formatPeerEndpoint(address, port);
    try {
      await navigator.clipboard.writeText(endpoint);
      setNotice({ kind: "success", message: "Copied " + endpoint + " to clipboard." });
    } catch {
      setNotice({
        kind: "error",
        message: "Could not access the clipboard. Copy this address manually: " + endpoint,
      });
    }
  };

  const handleConnect = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    const parsedEndpoint = parseRemoteEndpoint(remoteHost);
    const host = parsedEndpoint.host.trim();
    if (!host) {
      setNotice({
        kind: "error",
        message: "Enter the other device's LAN or VPN IP address.",
      });
      return;
    }
    if (parsedEndpoint.port !== null && Number(parsedEndpoint.port) !== DEFAULT_P2P_LISTENING_PORT) {
      setNotice({
        kind: "error",
        message: `All peers in this version use fixed TCP port ${DEFAULT_P2P_LISTENING_PORT}. Update the endpoint port.`,
      });
      return;
    }
    if (parsedEndpoint.port !== null) {
      setRemoteHost(host);
    }
    const port = DEFAULT_P2P_LISTENING_PORT;
    void runAction("peer-connect", async () => {
      const connected = await window.p2p.peer.connect({
        host,
        port,
      });
      setPeers(await window.p2p.peer.list());
      const nextRecent = rememberPeerEndpoint(recentEndpoints, host, port);
      setRecentEndpoints(nextRecent);
      saveRecentPeerEndpoints(nextRecent);
      setNotice({
        kind: "success",
        message: "Connected to " + formatPeerEndpoint(connected.host, connected.port) + ".",
      });
    });
  };

  const handleConnectDiscovered = (candidate: DiscoveredPeerSnapshot) => {
    const actionKey = "peer-discover-connect-" + candidate.peerId;
    void runAction(actionKey, async () => {
      const connected = await window.p2p.peer.connect({
        host: candidate.host,
        port: candidate.port,
      });

      // Discovery packets are unauthenticated hints. Confirm that the TLS
      // handshake identifies the same peer that advertised this endpoint.
      if (connected.peerId.toLowerCase() !== candidate.peerId.toLowerCase()) {
        await window.p2p.peer.disconnect(connected.peerId).catch(() => undefined);
        throw new Error(
          "The discovered endpoint announced a different peer identity. The connection was closed.",
        );
      }

      setPeers(await window.p2p.peer.list());
      const nextRecent = rememberPeerEndpoint(
        recentEndpoints,
        candidate.host,
        candidate.port,
      );
      setRecentEndpoints(nextRecent);
      saveRecentPeerEndpoints(nextRecent);
      setNotice({
        kind: "success",
        message: "Connected to " + candidate.deviceName + " at " +
          formatPeerEndpoint(candidate.host, candidate.port) + ".",
      });
    });
  };

  const handleDisconnect = (peerId: string) => {
    void runAction("peer-disconnect-" + peerId, async () => {
      await window.p2p.peer.disconnect(peerId);
      setPeers(await window.p2p.peer.list());
      setNotice({ kind: "success", message: "Peer disconnected." });
    });
  };

  const handleChooseDirectory = () => {
    void runAction("share-directory", async () => {
      const result = await window.p2p.share.chooseAndSetDirectory();
      if (!result) {
        return;
      }
      setDirectory(result);
      setLocalFiles(await window.p2p.share.listLocalFiles());
      setNotice({ kind: "success", message: "Shared directory updated." });
    });
  };

  const handleSearch = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    void runAction("file-search", async () => {
      const result = await window.p2p.files.search("");
      const activePeers = await window.p2p.peer.list();
      setPeers(activePeers);
      setSearchResults(result.results);
      setSearchErrors(result.errors);
      const authenticatedPeerCount = activePeers.filter(
        (item) => item.status === "CONNECTED",
      ).length;
      setNotice({
        kind: result.errors.length > 0 ? "info" : "success",
        message:
          result.results.length +
          " shared file(s) indexed from " +
          authenticatedPeerCount +
          " authenticated peer(s)." +
          (result.errors.length > 0
            ? " " + result.errors.length + " discovered peer(s) could not be queried."
            : ""),
      });
    });
  };

  const matchingSourceIds = (file: RemoteFileSearchResult) =>
    [
      ...new Set(
        searchResults
          .filter(
            (candidate) =>
              candidate.fileName === file.fileName &&
              candidate.size === file.size,
          )
          .map((candidate) => candidate.peerId),
      ),
    ].slice(0, 16);

  const handleDownload = (file: RemoteFileSearchResult) => {
    const sourcePeerIds = matchingSourceIds(file);
    void runAction("download-" + file.fileName, async () => {
      const accepted =
        sourcePeerIds.length > 1
          ? await window.p2p.transfer.downloadMulti(
              sourcePeerIds,
              file.fileName,
            )
          : await window.p2p.transfer.download(file.peerId, file.fileName);
      if (!accepted) {
        return;
      }
      setTransfers(await window.p2p.transfer.list());
      setNotice({
        kind: "success",
        message:
          "Download queued as " +
          accepted.targetFileName +
          (sourcePeerIds.length > 1
            ? " using " + sourcePeerIds.length + " candidate peer(s)."
            : "."),
      });
    });
  };

  const handleDownloadFromThisPeer = (file: RemoteFileSearchResult) => {
    void runAction(
      "download-single-" + file.peerId + "-" + file.fileName,
      async () => {
        const accepted = await window.p2p.transfer.download(
          file.peerId,
          file.fileName,
        );
        if (!accepted) {
          return;
        }
        setTransfers(await window.p2p.transfer.list());
        setNotice({
          kind: "success",
          message: "Download queued as " + accepted.targetFileName + ".",
        });
      },
    );
  };

  const handleFindResumable = () => {
    void runAction("transfer-resumable", async () => {
      const found = await window.p2p.transfer.listResumable();
      setResumableDownloads(found ?? []);
      addActivity("Scanned remembered download folders for interrupted downloads.");
      setNotice({
        kind: "info",
        message:
          found === null
            ? "Folder selection cancelled."
            : found.length === 0
              ? "No valid interrupted downloads were found."
              : "Found " + found.length + " interrupted download(s).",
      });
    });
  };

  const handleResumeTransfer = (taskId: string) => {
    if (connectedPeers.length === 0) {
      setNotice({
        kind: "error",
        message: "Connect to at least one source peer before resuming.",
      });
      return;
    }
    void runAction("resume-" + taskId, async () => {
      await window.p2p.transfer.resume(
        taskId,
        connectedPeers.map((item) => item.peerId),
      );
      setTransfers(await window.p2p.transfer.list());
      setResumableDownloads((current) =>
        current.filter((item) => item.taskId !== taskId),
      );
      setNotice({
        kind: "success",
        message:
          "Resume queued. Sources will be checked against the saved SHA-256.",
      });
    });
  };

  const handleCancelTransfer = (taskId: string) => {
    void runAction("cancel-" + taskId, async () => {
      await window.p2p.transfer.cancel(taskId);
      setTransfers(await window.p2p.transfer.list());
      setNotice({
        kind: "success",
        message: "Transfer cancellation requested.",
      });
    });
  };

  const handleCancelUpload = (upload: UploadTransferSnapshot) => {
    const actionId = "upload-cancel-" + upload.transferId;
    void runAction(actionId, async () => {
      const stopped = await window.p2p.uploadTransfers.cancel(upload.transferId, upload.peerId);
      setUploadTransfers((current) => current.map((item) =>
        item.transferId === stopped.transferId && item.peerId === stopped.peerId
          ? { ...item, ...stopped }
          : item
      ));
      setNotice({
        kind: "success",
        message: "Upload stopped. The receiver can continue later from its verified ranges.",
      });
    });
  };

  const handleCheckBackend = () => {
    void runAction("backend-check", async () => {
      const status = await window.p2p.backend.getStatus();
      setBackend(status);
      if (status.status !== "READY") {
        throw new Error(status.error ?? "Rust Core is not ready.");
      }
      await refreshAll();
      setNotice({ kind: "success", message: "Rust Core is ready." });
    });
  };

  const createInternetSession = (): InternetPeerSession => {
    if (!peer?.peerId) {
      const backendLabel = backend.runtime === "TAURI_IN_PROCESS" ? "Rust Core" : "Rust Core";
      throw new Error(
        "The local peer identity is not available. Check that the " + backendLabel + " is ready.",
      );
    }
    if (internetSession.current) {
      throw new Error(
        "Close the current Internet session before starting another one.",
      );
    }

    setInternetProgress(null);
    setIncomingInternetFile(null);
    const session = new InternetPeerSession(
      peer.peerId,
      {
        openSharedFile: (fileName) =>
          window.p2p.internet.openSharedFile(fileName),
        readSharedFileChunk: (input) =>
          window.p2p.internet.readSharedFileChunk(input),
        closeSharedFile: (handleId) =>
          window.p2p.internet.closeSharedFile(handleId),
        getResumeOffset: (input) =>
          window.p2p.internet.getResumeOffset(input),
        beginReceive: (input) => window.p2p.internet.beginReceive(input),
        writeReceivedChunk: (input) =>
          window.p2p.internet.writeReceivedChunk(input),
        completeReceive: (input) => window.p2p.internet.completeReceive(input),
        abortReceive: (handleId) => window.p2p.internet.abortReceive(handleId),
        suspendReceive: (handleId) => window.p2p.internet.suspendReceive(handleId),
      },
      {
        onState: setInternetState,
        onIncomingFile: setIncomingInternetFile,
        onProgress: (progress) => {
          setInternetProgress(progress);
          if (progress) {
            updateTransferRate(
              "internet:" + progress.transferId + ":" + progress.direction,
              progress.transferredBytes,
              progress.totalBytes,
              progress.status,
            );
            setInternetTransfers((current) =>
              mergeInternetTransferHistory(current, progress),
            );
          }
        },
        onError: (message) =>
          addActivity(message, "WARN", undefined, undefined, "INTERNET"),
      },
    );
    internetSession.current = session;
    return session;
  };

  const handleCreateInternetInvite = () => {
    void runAction("internet-create", async () => {
      const session = createInternetSession();
      const invite = await session.createInvite(SIGNALING_URL, iceTransportPolicy);
      setNotice({
        kind: "success",
        message:
          "Invite created. Send the complete code to the other peer through a trusted channel.",
      });
    });
  };

  const handleJoinInternetInvite = () => {
    void runAction("internet-join", async () => {
      const session = createInternetSession();
      await session.joinInvite(inviteInput);
      setNotice({
        kind: "success",
        message: "Joined the rendezvous room. Waiting for ICE connectivity.",
      });
    });
  };

  const handleConfirmInternetIdentity = () => {
    void runAction("internet-confirm", async () => {
      if (!internetSession.current)
        throw new Error("No Internet session is active.");
      internetSession.current.confirmSafetyCode();
      setNotice({
        kind: "info",
        message:
          "Your side confirmed the safety code. File transfer unlocks after the other peer confirms too.",
      });
    });
  };

  const handleSendInternetFile = (fileName: string) => {
    void runAction("internet-send-" + fileName, async () => {
      if (!internetSession.current)
        throw new Error("No Internet session is active.");
      await internetSession.current.sendFile(fileName);
      setNotice({
        kind: "success",
        message: "File offer sent to the remote peer.",
      });
    });
  };

  const handleAcceptInternetFile = () => {
    void runAction("internet-accept-file", async () => {
      if (!internetSession.current)
        throw new Error("No Internet session is active.");
      await internetSession.current.acceptIncomingFile();
      setNotice({
        kind: "success",
        message: "Download destination selected. Receiving file.",
      });
    });
  };

  const handleRejectInternetFile = () => {
    void runAction("internet-reject-file", async () => {
      internetSession.current?.rejectIncomingFile();
      setNotice({ kind: "info", message: "Incoming file offer rejected." });
    });
  };

  const handleCancelInternetTransfer = () => {
    void runAction("internet-cancel-transfer", async () => {
      await internetSession.current?.cancelTransfer();
      setNotice({ kind: "info", message: "Internet file transfer cancelled." });
    });
  };

  const handleCloseInternetSession = () => {
    void runAction("internet-close", async () => {
      const session = internetSession.current;
      internetSession.current = null;
      await session?.close();
      setInternetState({
        status: "CLOSED",
        invite: null,
        authenticationCode: null,
        localConfirmed: false,
        remoteConfirmed: false,
        secure: false,
        detail: "Internet peer session closed.",
        iceTransportPolicy: "all",
        selectedRoute: "UNKNOWN",
        localCandidateType: null,
        remoteCandidateType: null,
      });
      setIncomingInternetFile(null);
    });
  };

  const title = (
    {
      home: "Overview",
      "my-files": "Local library",
      shared: "Find files",
      devices: "Network",
      transfers: "Transfers",
      recent: "Activity log",
      security: "Trust & security",
      settings: "Preferences",
    } as const
  )[activePage];
  const activeTransferCount =
    transfers.filter(
      (item) =>
        !["COMPLETED", "FAILED", "CANCELLED", "PAUSED"].includes(item.status),
    ).length +
    uploadTransfers.filter((item) => item.status === "TRANSFERRING").length +
    internetTransfers.filter((item) =>
      ["OFFERED", "TRANSFERRING"].includes(item.status),
    ).length;
  const completedTransfers =
    transfers.filter((item) => item.status === "COMPLETED").length +
    uploadTransfers.filter((item) => item.status === "COMPLETED").length +
    internetTransfers.filter((item) => item.status === "COMPLETED").length;
  const totalTransferCount = transfers.length + uploadTransfers.length + internetTransfers.length;

  return (
    <div className="mesh-app">
      <header className="mesh-topbar">
        <button
          className="mesh-brand"
          type="button"
          onClick={() => setActivePage("home")}
          aria-label="Mesh home"
        >
          <span className="mesh-mark">
            <i />
            <i />
            <i />
          </span>
          <span className="mesh-brand-copy">
            <b>MESH</b>
            <small>PRIVATE FILE NETWORK</small>
          </span>
        </button>
        <form
          className="mesh-search"
          onSubmit={(event) => {
            handleSearch(event);
            setActivePage("shared");
          }}
        >
          <Icon name="search" />
          <input
            value={keyword}
            onChange={(event) => setKeyword(event.target.value)}
            placeholder="Search across discovered LAN devices…"
            aria-label="Search files on discovered LAN devices"
            disabled={backend.status !== "READY" || peer?.status !== "RUNNING"}
          />
          {keyword && (
            <button
              type="button"
              className="icon-button"
              onClick={() => setKeyword("")}
              aria-label="Clear search"
            >
              <Icon name="x" />
            </button>
          )}
          <kbd>↵</kbd>
        </form>
        <div className="mesh-top-actions">
          <span className={"engine-status " + backend.status.toLowerCase()}>
            <i />
            {backend.status === "READY" ? "Engine online" : backend.status}
          </span>
          <button
            className="icon-button"
            type="button"
            onClick={() => void refreshAll()}
            disabled={backend.status !== "READY"}
            title="Refresh network"
          >
            <Icon name="refresh" />
          </button>
          <span className="mesh-avatar">M</span>
        </div>
      </header>

      <div className="mesh-layout">
        <aside className="mesh-sidebar">
          <div className="side-section-label">WORKSPACE</div>
          <nav className="side-nav" aria-label="Workspace navigation">
            {(
              [
                { id: "home", label: "Overview", icon: "home" },
                { id: "my-files", label: "Local library", icon: "folder" },
                { id: "shared", label: "Find files", icon: "search" },
                { id: "devices", label: "Network", icon: "nodes" },
                { id: "transfers", label: "Transfers", icon: "transfer" },
              ] as const
            ).map((item) => (
              <button
                key={item.id}
                className={
                  "nav-item " + (activePage === item.id ? "active" : "")
                }
                type="button"
                onClick={() => setActivePage(item.id)}
              >
                <Icon name={item.icon} />
                <span>{item.label}</span>
                {item.id === "my-files" && localFiles.length > 0 && (
                  <small>{localFiles.length}</small>
                )}
                {item.id === "devices" && connectedPeers.length > 0 && (
                  <small>{connectedPeers.length}</small>
                )}
                {item.id === "transfers" && activeTransferCount > 0 && (
                  <i className="nav-dot" />
                )}
              </button>
            ))}
          </nav>

          <div className="side-section-label side-section-secondary">
            SYSTEM
          </div>
          <nav className="side-nav" aria-label="System navigation">
            <button
              className={
                "nav-item " + (activePage === "recent" ? "active" : "")
              }
              type="button"
              onClick={() => setActivePage("recent")}
            >
              <Icon name="activity" />
              <span>Activity log</span>
            </button>
            <button
              className={
                "nav-item " + (activePage === "security" ? "active" : "")
              }
              type="button"
              onClick={() => setActivePage("security")}
            >
              <Icon name="shield" />
              <span>Trust & security</span>
            </button>
            <button
              className={
                "nav-item " + (activePage === "settings" ? "active" : "")
              }
              type="button"
              onClick={() => setActivePage("settings")}
            >
              <Icon name="settings" />
              <span>Preferences</span>
            </button>
          </nav>

          <div className="sidebar-spacer" />
          <section className="local-node-card">
            <div className="node-card-top">
              <span className="node-pulse" />
              <span>LOCAL NODE</span>
              <b className={peer?.status === "RUNNING" ? "online" : ""}>
                {peer?.status === "RUNNING" ? "ACTIVE" : "IDLE"}
              </b>
            </div>
            <div className="node-card-id">
              {peer?.peerId
                ? peer.peerId.slice(0, 16) + "…"
                : "Node not started"}
            </div>
            <div className="node-card-meta">
              <span>JAVA CORE</span>
              <span>{backend.status}</span>
            </div>
            <button type="button" onClick={() => setActivePage("devices")}>
              Manage node <Icon name="arrow" />
            </button>
          </section>
          <div className="sidebar-footer">
            <span className="footer-mark">M</span>
            <span>
              <b>Mesh workspace</b>
              <small>Direct device-to-device</small>
            </span>
          </div>
        </aside>

        <main className="mesh-main">
          {backend.status !== "READY" && (
            <div className="backend-banner">
              <Icon name="alert" />
              <div>
                <strong>
                  {backend.status === "STARTING"
                    ? "Starting your desktop engine"
                    : "Rust Core is unavailable"}
                </strong>
                <p>
                  {backend.error ??
                    "Waiting for the native Rust service to become ready."}
                </p>
              </div>
              {backend.status === "FAILED" && (
                <button
                  className="button primary"
                  onClick={handleCheckBackend}
                  disabled={!!busy["backend-check"]}
                >
                  Try again
                </button>
              )}
            </div>
          )}
          {notice && (
            <div className={"toast " + notice.kind}>
              <Icon
                name={
                  notice.kind === "error"
                    ? "alert"
                    : notice.kind === "success"
                      ? "check"
                      : "info"
                }
              />
              <span>{notice.message}</span>
              <button
                className="icon-button"
                type="button"
                aria-label="Dismiss"
                onClick={() => setNotice(null)}
              >
                <Icon name="x" />
              </button>
            </div>
          )}

          <div className="screen-heading">
            <div>
              <div className="screen-eyebrow">
                <span className="eyebrow-line" />
                {activePage === "home"
                  ? "NETWORK OVERVIEW"
                  : activePage === "my-files"
                    ? "LOCAL STORAGE"
                    : activePage === "shared"
                      ? "PEER DISCOVERY"
                      : activePage === "devices"
                        ? "CONNECTION MANAGER"
                        : activePage === "transfers"
                          ? "TRANSFER CENTER"
                          : activePage === "recent"
                            ? "EVENT STREAM"
                            : activePage === "security"
                              ? "IDENTITY & TRUST"
                              : "SYSTEM CONFIGURATION"}
              </div>
              <h1>{title}</h1>
              <p>
                {activePage === "home"
                  ? "A live view of your private, peer-to-peer workspace."
                  : activePage === "my-files"
                    ? "Files exposed by this device to peers you trust."
                    : activePage === "shared"
                      ? "Discover files available from devices in your network."
                      : activePage === "devices"
                        ? "Bring devices together over LAN, VPN or the public Internet."
                        : activePage === "transfers"
                          ? "Monitor every incoming and outgoing file transfer."
                          : activePage === "recent"
                            ? "A local timeline of connection and transfer events."
                            : activePage === "security"
                              ? "Review the identities allowed to communicate with this device."
                              : "Tune how this device participates in your private network."}
              </p>
            </div>
            <div className="page-actions">
              {activePage === "my-files" && (
                <button
                  className="button primary"
                  onClick={handleChooseDirectory}
                  disabled={backend.status !== "READY"}
                >
                  <Icon name="plus" />
                  Add shared folder
                </button>
              )}

              {activePage === "devices" && (
                <span className="state-chip">
                  <i className={connectedPeers.length ? "online" : ""} />
                  {connectedPeers.length} peers online
                </span>
              )}
            </div>
          </div>

          {activePage === "home" && (
            <div className="page-content">
              <section className="network-hero">
                <div className="hero-copy">
                  <div className="hero-kicker">
                    <span className="hero-kicker-dot" /> PRIVATE BY DESIGN{" "}
                    <span className="hero-kicker-divider">/</span> PEER TO PEER
                  </div>
                  <h2>
                    Your devices.
                    <br />
                    <em>One private network.</em>
                  </h2>
                  <p>
                    Move files directly between trusted devices. Your data
                    travels peer to peer, not through a cloud drive.
                  </p>
                  <div className="hero-actions">
                    <button
                      className="button hero-primary"
                      onClick={() => setActivePage("devices")}
                    >
                      <Icon name="nodes" />
                      Open network <Icon name="arrow" />
                    </button>
                    <button
                      className="button hero-quiet"
                      onClick={() => setActivePage("my-files")}
                    >
                      <Icon name="folder" />
                      Browse library
                    </button>
                  </div>
                </div>
                <div
                  className="topology-panel"
                  aria-label="Network topology illustration"
                >
                  <div className="topology-orbit orbit-outer" />
                  <div className="topology-orbit orbit-inner" />
                  <svg
                    className="topology-lines"
                    viewBox="0 0 420 260"
                    aria-hidden="true"
                  >
                    <path d="M210 130 L91 58 M210 130 L329 58 M210 130 L92 211 M210 130 L330 211" />
                    <circle cx="91" cy="58" r="3" />
                    <circle cx="329" cy="58" r="3" />
                    <circle cx="92" cy="211" r="3" />
                    <circle cx="330" cy="211" r="3" />
                  </svg>
                  <div className="topology-core">
                    <span className="core-halo" />
                    <Icon name="monitor" />
                    <b>THIS DEVICE</b>
                    <small>
                      {peer?.status === "RUNNING"
                        ? "LISTENING"
                        : "NOT LISTENING"}
                    </small>
                  </div>
                  <div className="topology-node node-a">
                    <Icon name="laptop" />
                    <span>
                      {connectedPeers[0] ? "PEER 01" : "PEER SLOT 01"}
                    </span>
                    <small>
                      {connectedPeers[0] ? "CONNECTED" : "AVAILABLE"}
                    </small>
                  </div>
                  <div className="topology-node node-b">
                    <Icon name="phone" />
                    <span>
                      {connectedPeers[1] ? "PEER 02" : "PEER SLOT 02"}
                    </span>
                    <small>
                      {connectedPeers[1] ? "CONNECTED" : "AVAILABLE"}
                    </small>
                  </div>
                  <div className="topology-node node-c">
                    <Icon name="server" />
                    <span>
                      {connectedPeers[2] ? "PEER 03" : "PEER SLOT 03"}
                    </span>
                    <small>
                      {connectedPeers[2] ? "CONNECTED" : "AVAILABLE"}
                    </small>
                  </div>
                  <div className="topology-node node-d">
                    <Icon name="monitor" />
                    <span>
                      {connectedPeers[3] ? "PEER 04" : "PEER SLOT 04"}
                    </span>
                    <small>
                      {connectedPeers[3] ? "CONNECTED" : "AVAILABLE"}
                    </small>
                  </div>
                  <div className="topology-caption">
                    <span className="legend-dot connected" />{" "}
                    {connectedPeers.length} ACTIVE{" "}
                    <span className="legend-dot idle" /> DIRECT LINKS
                  </div>
                </div>
                <div className="hero-status-strip">
                  <span>
                    <i
                      className={backend.status === "READY" ? "status-on" : ""}
                    />{" "}
                    ENGINE <b>{backend.status}</b>
                  </span>
                  <span>
                    TRANSPORT <b>TCP / TLS</b>
                  </span>
                  <span>
                    INTERNET <b>WEBRTC</b>
                  </span>
                  <span>
                    IDENTITY <b>{peer?.peerId ? "ESTABLISHED" : "PENDING"}</b>
                  </span>
                </div>
              </section>

              <section className="metric-grid">
                <button
                  className="metric-card metric-accent"
                  onClick={() => setActivePage("my-files")}
                >
                  <span className="metric-label">LOCAL LIBRARY</span>
                  <b>{localFiles.length.toString().padStart(2, "0")}</b>
                  <small>
                    Files shared from this device <Icon name="arrow" />
                  </small>
                  <span className="metric-glyph">
                    <Icon name="folder" />
                  </span>
                </button>
                <button
                  className="metric-card"
                  onClick={() => setActivePage("devices")}
                >
                  <span className="metric-label">LIVE PEERS</span>
                  <b>{connectedPeers.length.toString().padStart(2, "0")}</b>
                  <small>
                    Devices connected now <Icon name="arrow" />
                  </small>
                  <span className="metric-glyph">
                    <Icon name="nodes" />
                  </span>
                </button>
                <button
                  className="metric-card"
                  onClick={() => setActivePage("transfers")}
                >
                  <span className="metric-label">IN FLIGHT</span>
                  <b>{activeTransferCount.toString().padStart(2, "0")}</b>
                  <small>
                    Transfers in progress <Icon name="arrow" />
                  </small>
                  <span className="metric-glyph">
                    <Icon name="transfer" />
                  </span>
                </button>
                <button
                  className="metric-card"
                  onClick={() => setActivePage("transfers")}
                >
                  <span className="metric-label">COMPLETED</span>
                  <b>{completedTransfers.toString().padStart(2, "0")}</b>
                  <small>
                    Successful transfers <Icon name="arrow" />
                  </small>
                  <span className="metric-glyph">
                    <Icon name="check" />
                  </span>
                </button>
              </section>

              <section className="home-content-grid">
                <article className="surface library-surface">
                  <div className="surface-heading">
                    <div>
                      <span className="surface-overline">ON THIS DEVICE</span>
                      <h2>Shared library</h2>
                      <p>Files your trusted peers can discover.</p>
                    </div>
                    <button
                      className="text-link"
                      onClick={() => setActivePage("my-files")}
                    >
                      Open library <Icon name="arrow" />
                    </button>
                  </div>
                  {!directory?.configured ? (
                    <Empty
                      icon="folder"
                      title="Set up your shared library"
                      detail="Choose a local folder. Only its top-level files will be offered to connected peers."
                      action="Choose shared folder"
                      onAction={handleChooseDirectory}
                    />
                  ) : localFiles.length === 0 ? (
                    <Empty
                      icon="file"
                      title="Nothing in the library yet"
                      detail="Add files to your selected folder to make them available."
                    />
                  ) : (
                    <FileTable
                      files={localFiles.slice(0, 6)}
                      onSend={handleSendInternetFile}
                      canSend={internetState.secure}
                      busy={busy}
                    />
                  )}
                </article>
                <article className="surface activity-surface">
                  <div className="surface-heading">
                    <div>
                      <span className="surface-overline">RECENT SIGNALS</span>
                      <h2>Activity stream</h2>
                      <p>Events from this desktop session.</p>
                    </div>
                    <button
                      className="icon-button"
                      onClick={() => setActivePage("recent")}
                      title="Open activity log"
                    >
                      <Icon name="arrow" />
                    </button>
                  </div>
                  {activities.length === 0 ? (
                    <Empty
                      icon="activity"
                      title="Waiting for activity"
                      detail="Peer discovery, connections and transfers will appear here."
                    />
                  ) : (
                    <ActivityList activities={activities.slice(0, 6)} />
                  )}
                </article>
              </section>
              <section className="surface peer-summary">
                <div className="surface-heading">
                  <div>
                    <span className="surface-overline">NETWORK MEMBERS</span>
                    <h2>Connected peers</h2>
                    <p>Devices currently known to this node.</p>
                  </div>
                  <button
                    className="text-link"
                    onClick={() => setActivePage("devices")}
                  >
                    Manage network <Icon name="arrow" />
                  </button>
                </div>
                {connectedPeers.length === 0 ? (
                  <div className="empty-line">
                    <Icon name="nodes" />
                    No peers connected. Start your node and connect another
                    device to begin.
                  </div>
                ) : (
                  <PeerList
                    peers={connectedPeers}
                    onDisconnect={handleDisconnect}
                    busy={busy}
                  />
                )}
              </section>
            </div>
          )}

          {activePage === "my-files" && (
            <div className="page-content">
              <section className="location-bar">
                <div>
                  <Icon name="folder" />
                  <span>
                    <b>Shared folder</b>
                    <small>{directory?.path ?? "No folder selected"}</small>
                  </span>
                </div>
                <div className="view-actions">
                  <small>{localFiles.length} item(s)</small>
                  <button
                    className={fileLayout === "list" ? "view-active" : ""}
                    onClick={() => setFileLayout("list")}
                    title="List view"
                  >
                    <Icon name="list" />
                  </button>
                  <button
                    className={fileLayout === "grid" ? "view-active" : ""}
                    onClick={() => setFileLayout("grid")}
                    title="Grid view"
                  >
                    <Icon name="grid" />
                  </button>
                </div>
              </section>
              {!directory?.configured ? (
                <Empty
                  icon="folder"
                  title="Your shared folder is waiting"
                  detail="Choose a local folder. Mesh will make its top-level files available to connected devices."
                  action="Choose a folder"
                  onAction={handleChooseDirectory}
                />
              ) : localFiles.length === 0 ? (
                <Empty
                  icon="file"
                  title="This folder is empty"
                  detail="Add files to the folder on your computer."
                />
              ) : fileLayout === "grid" ? (
                <div className="file-grid">
                  {localFiles.map((file) => (
                    <div className="file-tile" key={file.fileName}>
                      <FileTypeIcon name={file.fileName} large />
                      <b title={file.fileName}>{file.fileName}</b>
                      <small>{formatBytes(file.size)}</small>
                    </div>
                  ))}
                </div>
              ) : (
                <section className="surface file-browser">
                  <FileTable
                    files={localFiles}
                    onSend={handleSendInternetFile}
                    canSend={internetState.secure}
                    busy={busy}
                  />
                </section>
              )}
              {directory?.configured && (
                <p className="footnote">
                  <Icon name="shield" />
                  Only files inside this selected folder are exposed to peers.
                  Files elsewhere remain untouched.
                </p>
              )}
            </div>
          )}

          {activePage === "shared" && (
            <div className="page-content">
              <section className="surface">
                <div className="surface-heading">
                  <div>
                    <h2>Find files on your network</h2>
                    <p>Search all devices discovered on your LAN. Leave the field empty to list every shared file.</p>
                  </div>
                  <span className="count-chip">
                    {visibleSearchResults.length} results
                  </span>
                </div>
                <form className="search-in-page" onSubmit={handleSearch}>
                  <Icon name="search" />
                  <input
                    value={keyword}
                    onChange={(event) => setKeyword(event.target.value)}
                    placeholder="Enter a file name or leave empty to list all shared files"
                    disabled={backend.status !== "READY"}
                  />
                  <button
                    className="button primary"
                    type="submit"
                    disabled={
                      backend.status !== "READY" ||
                      peer?.status !== "RUNNING" ||
                      !!busy["file-search"]
                    }
                  >
                    {busy["file-search"] ? "Searching…" : "Search devices"}
                  </button>
                </form>
                <div className="search-filter-row">
                  <label htmlFor="file-category-filter">File type</label>
                  <CustomSelect
                    id="file-category-filter"
                    className="search-type-filter"
                    value={fileCategory}
                    onChange={(value) => setFileCategory(value as FileCategory)}
                    options={[
                      { value: "ALL", label: "All file types" },
                      { value: "IMAGES", label: "Images" },
                      { value: "VIDEOS", label: "Videos" },
                      { value: "AUDIO", label: "Audio" },
                      { value: "DOCUMENTS", label: "Documents" },
                      { value: "ARCHIVES", label: "Archives" },
                      { value: "CODE", label: "Code" },
                      { value: "OTHERS", label: "Others" },
                    ]}
                  />
                  <small>Catalog updates automatically while Peer is running.</small>
                </div>
                {searchErrors.length > 0 && (
                  <div className="inline-warning">
                    {searchErrors.length} peer(s) could not be refreshed.
                    Available results are still shown.
                  </div>
                )}
                {connectedPeers.length === 0 && discoveredPeers.length === 0 && (
                  <div className="empty-line">
                    <Icon name="monitor" />
                    No LAN devices discovered yet. Start Peer on the other devices and keep them on the same network.
                    <button
                      className="text-link"
                      onClick={() => setActivePage("devices")}
                    >
                      Go to devices
                    </button>
                  </div>
                )}
                {visibleSearchResults.length === 0 ? (
                  <Empty
                    icon="search"
                    title={searchResults.length > 0 ? "No matching files" : "Scanning shared files"}
                    detail={searchResults.length > 0
                      ? "Try another name or file type."
                      : "MESH automatically scans shared folders on authenticated devices. Results will appear here."}
                  />
                ) : (
                  <div className="remote-table">
                    <div className="table-head">
                      <span>Name</span>
                      <span>Device</span>
                      <span>Size</span>
                      <span>Actions</span>
                    </div>
                    {visibleSearchResults.map((file) => (
                      <div
                        className="table-row"
                        key={file.peerId + ":" + file.fileName}
                      >
                        <div className="file-cell">
                          <FileTypeIcon name={file.fileName} />
                          <span>
                            <b>{file.fileName}</b>
                            <small>Available from another device</small>
                          </span>
                        </div>
                        <span className="peer-address">
                          {file.host}:{file.port}
                        </span>
                        <small>{formatBytes(file.size)}</small>
                        <div className="row-actions">
                          <button
                            className="button primary small"
                            onClick={() => handleDownload(file)}
                            disabled={
                              backend.status !== "READY" ||
                              !!busy["download-" + file.fileName]
                            }
                          >
                            <Icon name="download" />
                            {matchingSourceIds(file).length > 1
                              ? "Multi-source"
                              : "Download"}
                          </button>
                          {matchingSourceIds(file).length > 1 && (
                            <button
                              className="icon-button"
                              title="This peer only"
                              onClick={() => handleDownloadFromThisPeer(file)}
                            >
                              <Icon name="more" />
                            </button>
                          )}
                        </div>
                      </div>
                    ))}
                  </div>
                )}
              </section>
            </div>
          )}

          {activePage === "devices" && (
            <div className="page-content">
              <section className="two-column">
                <article className="surface">
                  <div className="surface-heading">
                    <div>
                      <h2>This device</h2>
                      <p>Manage your local peer listener.</p>
                    </div>
                    <span
                      className={
                        "state-chip " +
                        (peer?.status === "RUNNING" ? "success" : "")
                      }
                    >
                      {peer?.status ?? "UNKNOWN"}
                    </span>
                  </div>
                  <form className="settings-form" onSubmit={handleStartPeer}>
                    <label>
                      Bind address
                      <input
                        value={bindAddress}
                        onChange={(event) => setBindAddress(event.target.value)}
                        placeholder="0.0.0.0"
                        disabled={backend.status !== "READY"}
                      />
                    </label>
                    <label>
                      Listening port
                      <input
                        type="number"
                        min="0"
                        max="65535"
                        value={DEFAULT_P2P_LISTENING_PORT}
                        readOnly
                        disabled={backend.status !== "READY"}
                      />
                    </label>
                    <small className="hint">
                      Every installation uses the same fixed TCP port {DEFAULT_P2P_LISTENING_PORT}. The default 0.0.0.0 bind listens on all local IPv4 interfaces; TLS peer sessions are authenticated against pinned public keys.
                    </small>
                    <div className="row-actions">
                      <button
                        className="button primary"
                        type="submit"
                        disabled={
                          backend.status !== "READY" ||
                          peer?.status === "RUNNING" ||
                          peer?.status === "STARTING" ||
                          peer?.status === "STOPPING" ||
                          !!busy["peer-start"]
                        }
                      >
                        {busy["peer-start"] ? "Starting…" : "Start peer"}
                      </button>
                      <button
                        className="button secondary"
                        type="button"
                        onClick={handleStopPeer}
                        disabled={
                          peer?.status !== "RUNNING" || !!busy["peer-stop"]
                        }
                      >
                        Stop
                      </button>
                    </div>
                  </form>
                  <div className="detail-line">
                    <small>Peer identity</small>
                    <code>{peer?.peerId ?? "Not started"}</code>
                  </div>
                  <div className="detail-line">
                    <small>Network interface addresses</small>
                    <div className="address-list">
                      {peer?.status === "RUNNING" &&
                      peer.networkAddresses?.length ? (
                        peer.networkAddresses.map((entry) => (
                          <div
                            className="address-entry"
                            key={`${entry.interfaceName}:${entry.address}`}
                          >
                            <div className="address-endpoint-row">
                              <code>{formatPeerEndpoint(entry.address, peer.port)}</code>
                              <button
                                className="text-link"
                                type="button"
                                onClick={() => void handleCopyLocalEndpoint(entry.address, peer.port)}
                              >
                                Copy
                              </button>
                            </div>
                            <small>
                              {entry.category} · {entry.interfaceName}
                              {entry.displayName !== entry.interfaceName
                                ? ` — ${entry.displayName}`
                                : ""}
                              {entry.virtual ? " · virtual" : ""}
                            </small>
                          </div>
                        ))
                      ) : peer?.status === "RUNNING" && peer.addresses.length > 0 ? (
                        peer.addresses.map((address) => (
                          <code key={address}>
                            {address}:{peer.port}
                          </code>
                        ))
                      ) : (
                        <small>Start your peer to inspect its network interfaces.</small>
                      )}
                    </div>
                    <small className="hint">
                      Choose Wi-Fi/Ethernet for another device on the same LAN,
                      or a VM bridge when connecting to a guest VM. Docker/container
                      and overlay-VPN-only interfaces are omitted from these suggestions.
                    </small>
                  </div>
                </article>
                <article className="surface" id="connect-device">
                  <div className="surface-heading">
                    <div>
                      <h2>Connect to a device</h2>
                      <p>Connect over a reachable LAN or VPN address.</p>
                    </div>
                    <span className="count-chip">
                      {connectedPeers.length} online
                    </span>
                  </div>
                  <form className="settings-form" onSubmit={handleConnect}>
                    <label>
                      Host or IP address
                      <input
                        value={remoteHost}
                        onChange={(event) => setRemoteHost(event.target.value)}
                        onPaste={handleRemoteHostPaste}
                        placeholder="192.168.1.10 or 192.168.1.10:37611"
                        disabled={backend.status !== "READY"}
                      />
                    </label>
                    <label htmlFor="recent-destinations">
                      Recent destinations
                      <CustomSelect
                        id="recent-destinations"
                        value=""
                        placeholder="Choose a previously connected device"
                        onChange={(value) => {
                          const selected = recentEndpoints[Number(value)];
                          if (selected) setRemoteHost(selected.host);
                        }}
                        disabled={backend.status !== "READY" || recentEndpoints.length === 0}
                        options={recentEndpoints.map((endpoint, index) => ({
                          value: String(index),
                          label: formatPeerEndpoint(endpoint.host, endpoint.port),
                        }))}
                      />
                    </label>
                    <label>
                      Peer port
                      <input
                        type="number"
                        min="1"
                        max="65535"
                        value={DEFAULT_P2P_LISTENING_PORT}
                        readOnly
                        disabled={backend.status !== "READY"}
                      />
                    </label>
                    <small className="hint">
                      All peers use TCP port {DEFAULT_P2P_LISTENING_PORT}. Paste an IP address or an endpoint ending in :{DEFAULT_P2P_LISTENING_PORT}. IPv6 with a port must use [address]:port. Successfully connected destinations are saved here.
                    </small>
                    <div className="row-actions">
                      <button
                        className="button primary"
                        type="submit"
                        disabled={
                          backend.status !== "READY" ||
                          peer?.status !== "RUNNING" ||
                          !!busy["peer-connect"]
                        }
                      >
                        {busy["peer-connect"] ? "Connecting…" : "Connect"}
                      </button>
                    </div>
                  </form>
                </article>
              </section>
              <section className="surface">
                <div className="surface-heading">
                  <div>
                    <h2>Nearby devices</h2>
                    <p>Devices advertising P2P File Sharing on this LAN.</p>
                  </div>
                  <button
                    className="button secondary small"
                    type="button"
                    onClick={() =>
                      void runAction("peer-discovery-refresh", async () =>
                        setDiscoveredPeers(await window.p2p.peer.discoveredList()),
                      )
                    }
                    disabled={backend.status !== "READY" || peer?.status !== "RUNNING"}
                  >
                    <Icon name="refresh" />
                    Refresh
                  </button>
                </div>
                {discoveredPeers.filter((candidate) =>
                  !connectedPeers.some((connected) => connected.peerId === candidate.peerId),
                ).length === 0 ? (
                  <Empty
                    icon="monitor"
                    title="No nearby devices found"
                    detail="Start the peer listener on another device connected to the same LAN. Discovery uses UDP broadcast on port 37612."
                  />
                ) : (
                  <div className="peer-list">
                    {discoveredPeers
                      .filter((candidate) =>
                        !connectedPeers.some((connected) => connected.peerId === candidate.peerId),
                      )
                      .map((candidate) => (
                        <div className="peer-row" key={candidate.peerId}>
                          <span className="peer-icon">
                            <Icon name="monitor" />
                          </span>
                          <div>
                            <b>{candidate.deviceName}</b>
                            <small>
                              {formatPeerEndpoint(candidate.host, candidate.port)} ·
                              Seen {new Date(candidate.lastSeenAt).toLocaleTimeString()}
                            </small>
                          </div>
                          <span className="state-chip">Discovered</span>
                          <button
                            className="button primary small"
                            type="button"
                            onClick={() => handleConnectDiscovered(candidate)}
                            disabled={
                              backend.status !== "READY" ||
                              peer?.status !== "RUNNING" ||
                              !!busy["peer-discover-connect-" + candidate.peerId]
                            }
                          >
                            {busy["peer-discover-connect-" + candidate.peerId]
                              ? "Connecting…"
                              : "Connect"}
                          </button>
                        </div>
                      ))}
                  </div>
                )}
                <small className="hint">
                  Discovery only finds a device endpoint; it does not authenticate the peer.
                  MESH verifies the certificate's public key against the peer's stable ID and pins it after the first successful handshake.
                  Manual IP connection remains available below.
                </small>
              </section>
              <section className="surface">
                <div className="surface-heading">
                  <div>
                    <h2>Connected devices</h2>
                    <p>Authenticated peers with their device name, IP address, TCP port and Peer ID.</p>
                  </div>
                  <button
                    className="button secondary small"
                    onClick={() =>
                      void runAction("peer-refresh", async () =>
                        setPeers(await window.p2p.peer.list()),
                      )
                    }
                    disabled={backend.status !== "READY"}
                  >
                    <Icon name="refresh" />
                    Refresh
                  </button>
                </div>
                {peers.length === 0 ? (
                  <Empty
                    icon="monitor"
                    title="No devices connected"
                    detail="Connect with a peer's IP address and port, or create an Internet invite below."
                  />
                ) : (
                  <PeerList
                    peers={peers}
                    onDisconnect={handleDisconnect}
                    busy={busy}
                  />
                )}
              </section>
              <section className="surface internet-card">
                <div className="surface-heading">
                  <div>
                    <h2>Connect over the Internet</h2>
                    <p>
                      Use a temporary invite when devices are on different
                      networks.
                    </p>
                  </div>
                  <span
                    className={
                      "state-chip " + (internetState.secure ? "success" : "")
                    }
                  >
                    {internetState.status}
                  </span>
                </div>
                <div className="info-strip">
                  <Icon name="shield" />
                  WebRTC encrypts the connection. Compare the safety code with
                  the other person over a separate trusted channel before
                  sharing files.
                </div>
                <p className="hint">Signaling is configured automatically by Mesh. No server URL needs to be entered.</p>
                <div className="ice-mode-control">
                  <label className="field-full" htmlFor="ice-transport-policy">
                    ICE connection mode for new invites
                    <CustomSelect
                      id="ice-transport-policy"
                      value={iceTransportPolicy}
                      onChange={(value) =>
                        setIceTransportPolicy(value as IceTransportPolicyMode)
                      }
                      disabled={
                        !!internetSession.current ||
                        !!busy["internet-create"] ||
                        !!busy["internet-join"]
                      }
                      options={[
                        { value: "all", label: "Auto — allow direct and TURN paths" },
                        { value: "relay", label: "Force TURN Relay — demo / testing" },
                      ]}
                    />
                  </label>
                  <p>
                    The selected mode is embedded in the invite code. The joining device automatically adopts
                    the sender's mode, so both peers use the same ICE policy.
                  </p>
                </div>
                <div className="two-column invite-columns">
                  <div className="invite-panel">
                    <h3>Create an invite</h3>
                    <p>
                      Generate a short-lived private code for the other device.
                    </p>
                    <button
                      className="button primary"
                      onClick={handleCreateInternetInvite}
                      disabled={
                        backend.status !== "READY" ||
                        !peer?.peerId ||
                        !!internetSession.current ||
                        !!busy["internet-create"]
                      }
                    >
                      {busy["internet-create"] ? "Creating…" : "Create invite"}
                    </button>
                    {internetState.invite && (
                      <label className="field-full">
                        Private invite code
                        <textarea
                          rows={3}
                          readOnly
                          value={internetState.invite}
                          onFocus={(event) => event.currentTarget.select()}
                        />
                      </label>
                    )}
                  </div>
                  <div className="invite-panel">
                    <h3>Join an invite</h3>
                    <p>
                      Paste the complete code shared by the other person. The ICE mode is read from the invite.
                    </p>
                    <label className="field-full">
                      <textarea
                        rows={3}
                        value={inviteInput}
                        onChange={(event) => setInviteInput(event.target.value)}
                        placeholder="Paste p2pfs1 invite code"
                        disabled={
                          internetState.status !== "IDLE" &&
                          internetState.status !== "CLOSED" &&
                          internetState.status !== "FAILED"
                        }
                      />
                    </label>
                    <button
                      className="button secondary"
                      onClick={handleJoinInternetInvite}
                      disabled={
                        backend.status !== "READY" ||
                        !peer?.peerId ||
                        !inviteInput.trim() ||
                        !!internetSession.current ||
                        !!busy["internet-join"]
                      }
                    >
                      {busy["internet-join"] ? "Joining…" : "Join device"}
                    </button>
                  </div>
                </div>
                <div className="session-footer">
                  <span>{internetState.detail}</span>
                  {internetSession.current && (
                    <button
                      className="button secondary small"
                      onClick={handleCloseInternetSession}
                      disabled={!!busy["internet-close"]}
                    >
                      Close session
                    </button>
                  )}
                </div>
                {internetState.status !== "IDLE" && (
                  <div className="ice-route-card">
                    <div className="ice-route-heading">
                      <strong>ICE transport diagnostics</strong>
                      <span className="state-chip">
                        {internetState.iceTransportPolicy === "relay"
                          ? "Force TURN Relay"
                          : "Auto"}
                      </span>
                    </div>
                    <div className="ice-route-grid">
                      <div className="ice-route-item">
                        <small>Selected path</small>
                        <b>
                          {internetState.selectedRoute === "RELAY"
                            ? "TURN relay"
                            : internetState.selectedRoute === "DIRECT"
                              ? "Direct ICE"
                              : "Waiting for selected pair"}
                        </b>
                      </div>
                      <div className="ice-route-item">
                        <small>Local candidate</small>
                        <b>{internetState.localCandidateType ?? "—"}</b>
                      </div>
                      <div className="ice-route-item">
                        <small>Remote candidate</small>
                        <b>{internetState.remoteCandidateType ?? "—"}</b>
                      </div>
                    </div>
                    <p>
                      The selected path is read from the active WebRTC candidate pair. A relay candidate on either
                      side means the connection is using TURN.
                    </p>
                  </div>
                )}
                {internetState.authenticationCode && (
                  <div className="safety-code">
                    <div>
                      <small>VERIFY THE OTHER DEVICE</small>
                      <b>{internetState.authenticationCode}</b>
                      <p>Both people must confirm that this code matches.</p>
                    </div>
                    <div>
                      <span>
                        {internetState.localConfirmed
                          ? "You confirmed"
                          : "Waiting for your confirmation"}
                      </span>
                      <span>
                        {internetState.remoteConfirmed
                          ? "Peer confirmed"
                          : "Waiting for peer"}
                      </span>
                      <button
                        className="button primary"
                        onClick={handleConfirmInternetIdentity}
                        disabled={
                          internetState.localConfirmed ||
                          !internetState.authenticationCode
                        }
                      >
                        Confirm code
                      </button>
                    </div>
                  </div>
                )}
                {internetState.secure && (
                  <div className="secure-send">
                    <div className="surface-heading">
                      <div>
                        <h3>Files ready to send</h3>
                        <p>
                          Only files from your configured shared folder are
                          listed.
                        </p>
                      </div>
                      <span className="state-chip success">Verified</span>
                    </div>
                    {localFiles.length === 0 ? (
                      <div className="empty-line">
                        Choose a shared folder and add files to send.
                      </div>
                    ) : (
                      localFiles.map((file) => (
                        <div className="table-row" key={file.fileName}>
                          <div className="file-cell">
                            <FileTypeIcon name={file.fileName} />
                            <b>{file.fileName}</b>
                          </div>
                          <small>{formatBytes(file.size)}</small>
                          <button
                            className="button secondary small"
                            onClick={() =>
                              handleSendInternetFile(file.fileName)
                            }
                            disabled={
                              !!busy["internet-send-" + file.fileName] ||
                              (!!internetProgress &&
                                (internetProgress.status === "OFFERED" ||
                                  internetProgress.status === "TRANSFERRING" ||
                                  internetProgress.status === "RECONNECTING"))
                            }
                          >
                            Send file
                          </button>
                        </div>
                      ))
                    )}
                  </div>
                )}
                {incomingInternetFile && (
                  <div className="incoming-offer">
                    <Icon name="file" />
                    <div>
                      <b>Incoming file: {incomingInternetFile.fileName}</b>
                      <small>
                        {formatBytes(incomingInternetFile.size)} · SHA-256
                        verification required
                      </small>
                      {incomingInternetFile.resumeOffset > 0 && (
                        <small className="resume-hint">
                          Resume available: {formatBytes(incomingInternetFile.resumeOffset)} already received
                          ({Math.floor(incomingInternetFile.resumeOffset / Math.max(1, incomingInternetFile.size) * 100)}%)
                        </small>
                      )}
                      <code>{incomingInternetFile.sha256}</code>
                    </div>
                    <div className="row-actions">
                      <button
                        className="button primary small"
                        onClick={handleAcceptInternetFile}
                        disabled={!!busy["internet-accept-file"]}
                      >
                        Accept
                      </button>
                      <button
                        className="button secondary small"
                        onClick={handleRejectInternetFile}
                      >
                        Decline
                      </button>
                    </div>
                  </div>
                )}
                {internetProgress && (
                  <TransferProgressCard
                    progress={internetProgress}
                    rate={transferRates["internet:" + internetProgress.transferId + ":" + internetProgress.direction]}
                    onCancel={handleCancelInternetTransfer}
                  />
                )}
              </section>
            </div>
          )}

          {activePage === "transfers" && (
            <div className="page-content">
              <section className="stats-grid">
                <div className="stat-card">
                  <span className="stat-icon blue">
                    <Icon name="transfer" />
                  </span>
                  <span>
                    <b>{totalTransferCount}</b>
                    <small>Total transfers</small>
                  </span>
                </div>
                <div className="stat-card">
                  <span className="stat-icon green">
                    <Icon name="activity" />
                  </span>
                  <span>
                    <b>{activeTransferCount}</b>
                    <small>In progress</small>
                  </span>
                </div>
                <div className="stat-card">
                  <span className="stat-icon purple">
                    <Icon name="check" />
                  </span>
                  <span>
                    <b>{completedTransfers}</b>
                    <small>Completed</small>
                  </span>
                </div>
                <div className="stat-card">
                  <span className="stat-icon yellow">
                    <Icon name="pause" />
                  </span>
                  <span>
                    <b>{resumableDownloads.length}</b>
                    <small>Ready to resume</small>
                  </span>
                </div>
              </section>
              <section className="surface">
                <div className="surface-heading">
                  <div>
                    <h2>Download queue</h2>
                    <p>Downloads, saved partials and continuation controls.</p>
                  </div>
                  <div className="row-actions">
                    <button
                      className="button secondary small"
                      onClick={handleFindResumable}
                      disabled={backend.status !== "READY" || !!busy["transfer-resumable"]}
                    >
                      <Icon name="search" />
                      Scan for partials
                    </button>
                    <button
                      className="button secondary small"
                      onClick={() =>
                        void runAction("transfer-refresh", async () => {
                          const [downloads, uploads, partials] = await Promise.all([
                            window.p2p.transfer.list(),
                            window.p2p.uploadTransfers.list(),
                            window.p2p.transfer.listResumable(false).catch(() => []),
                          ]);
                          setTransfers(downloads);
                          setUploadTransfers(uploads);
                          setResumableDownloads(partials ?? []);
                        })
                      }
                      disabled={backend.status !== "READY"}
                    >
                      <Icon name="refresh" />
                      Refresh
                    </button>
                  </div>
                </div>
                {transfers.length === 0 && resumableDownloads.length === 0 ? (
                  <Empty
                    icon="download"
                    title="No downloads yet"
                    detail="Downloads and verified interrupted partials will appear here."
                    action="Browse shared files"
                    onAction={() => setActivePage("shared")}
                  />
                ) : (
                  <div className="transfer-list">
                    {transfers.map((transfer) => {
                      const percent =
                        transfer.totalBytes > 0
                          ? Math.min(
                              100,
                              (transfer.receivedBytes / transfer.totalBytes) * 100,
                            )
                          : transfer.status === "COMPLETED"
                            ? 100
                            : 0;
                      const resumable = resumableDownloads.find(
                        (item) => item.taskId === transfer.taskId,
                      );
                      const displayPercent = resumable && resumable.totalBytes > 0
                        ? Math.min(100, resumable.receivedBytes / resumable.totalBytes * 100)
                        : percent;
                      const terminal = [
                        "COMPLETED",
                        "FAILED",
                        "CANCELLED",
                        "PAUSED",
                      ].includes(transfer.status);
                      return (
                        <div className="transfer-row" key={transfer.taskId}>
                          <FileTypeIcon
                            name={transfer.targetFileName || transfer.fileName}
                          />
                          <div className="transfer-main">
                            <div className="transfer-top">
                              <b>
                                {transfer.targetFileName || transfer.fileName}
                              </b>
                              <span
                                className={
                                  "state-chip " +
                                  (transfer.status === "COMPLETED"
                                    ? "success"
                                    : "")
                                }
                              >
                                {resumable ? "PAUSED · READY" : transfer.status}
                              </span>
                            </div>
                            <small>{transfer.detail}</small>
                            <div className="progress-track">
                              <div
                                className="progress-fill"
                                style={{ width: displayPercent.toFixed(1) + "%" }}
                              />
                            </div>
                            <TransferRateMeta
                              estimate={transferRates["download:" + transfer.taskId]}
                              status={resumable ? "PAUSED" : transfer.status}
                            />
                            <div className="transfer-meta">
                              <span>
                                {formatBytes(resumable?.receivedBytes ?? transfer.receivedBytes)} of{" "}
                                {formatBytes(transfer.totalBytes || resumable?.totalBytes || 0)} ·{" "}
                                {(resumable
                                  ? (resumable.totalBytes > 0
                                    ? resumable.receivedBytes / resumable.totalBytes * 100
                                    : 0)
                                  : percent).toFixed(1)}%
                                {resumable
                                  ? " · " + resumable.completedChunks + "/" + resumable.totalChunks + " verified ranges"
                                  : ""}
                              </span>
                              {resumable && (
                                <button
                                  className="text-link"
                                  onClick={() => handleResumeTransfer(transfer.taskId)}
                                  disabled={
                                    connectedPeers.length === 0 ||
                                    !!busy["resume-" + transfer.taskId]
                                  }
                                >
                                  Continue
                                </button>
                              )}
                              {!terminal && (
                                <button
                                  className="text-link danger"
                                  onClick={() => handleCancelTransfer(transfer.taskId)}
                                  disabled={!!busy["cancel-" + transfer.taskId]}
                                >
                                  Cancel
                                </button>
                              )}
                            </div>
                          </div>
                        </div>
                      );
                    })}
                    {resumableDownloads
                      .filter((item) => !transfers.some((transfer) => transfer.taskId === item.taskId))
                      .map((item) => {
                        const percent = item.totalBytes > 0
                          ? Math.min(100, item.receivedBytes / item.totalBytes * 100)
                          : 0;
                        return (
                          <div className="transfer-row" key={item.taskId}>
                            <FileTypeIcon name={item.targetFileName} />
                            <div className="transfer-main">
                              <div className="transfer-top">
                                <b>{item.targetFileName}</b>
                                <span className="state-chip">PAUSED · READY</span>
                              </div>
                              <small>
                                {item.completedChunks}/{item.totalChunks} verified ranges saved
                              </small>
                              <div className="progress-track">
                                <div className="progress-fill" style={{ width: percent.toFixed(1) + "%" }} />
                              </div>
                              <div className="transfer-meta">
                                <span>
                                  {formatBytes(item.receivedBytes)} of {formatBytes(item.totalBytes)} · {percent.toFixed(1)}%
                                </span>
                                <button
                                  className="text-link"
                                  onClick={() => handleResumeTransfer(item.taskId)}
                                  disabled={
                                    connectedPeers.length === 0 ||
                                    !!busy["resume-" + item.taskId]
                                  }
                                >
                                  Continue
                                </button>
                              </div>
                            </div>
                          </div>
                        );
                      })}
                  </div>
                )}
              </section>
              <section className="surface">
                <div className="surface-heading">
                  <div>
                    <h2>Outgoing uploads</h2>
                    <p>Files this device is sending to connected peers.</p>
                  </div>
                  <span className="count-chip">{uploadTransfers.length} total</span>
                </div>
                {uploadTransfers.length === 0 ? (
                  <Empty
                    icon="transfer"
                    title="No outgoing uploads yet"
                    detail="When another peer downloads a shared file, its device name, IP address and send progress will appear here."
                  />
                ) : (
                  <div className="transfer-list">
                    {uploadTransfers.map((upload) => (
                      <UploadTransferCard
                        key={upload.transferId + ":" + upload.peerId}
                        upload={upload}
                        rate={transferRates["upload:" + upload.transferId + ":" + upload.peerId]}
                        onCancel={() => handleCancelUpload(upload)}
                        cancelDisabled={!!busy["upload-cancel-" + upload.transferId]}
                      />
                    ))}
                  </div>
                )}
              </section>
              <section className="surface">
                <div className="surface-heading">
                  <div>
                    <h2>Internet transfer</h2>
                    <p>Incoming and outgoing WebRTC DataChannel transfers, including completed and interrupted files.</p>
                  </div>
                  <button
                    className="button secondary small"
                    onClick={() => setInternetTransfers([])}
                    disabled={internetTransfers.length === 0}
                  >
                    Clear history
                  </button>
                </div>
                {internetTransfers.length === 0 ? (
                  <Empty
                    icon="transfer"
                    title="No Internet transfers yet"
                    detail="Files sent or received through verified Internet sessions will appear here."
                  />
                ) : (
                  <div className="transfer-list">
                    {internetTransfers.map((transfer) => (
                      <TransferProgressCard
                        key={transfer.recordId}
                        progress={transfer}
                        rate={transferRates["internet:" + transfer.transferId + ":" + transfer.direction]}
                        onCancel={handleCancelInternetTransfer}
                      />
                    ))}
                  </div>
                )}
                {incomingInternetFile && (
                  <div className="incoming-offer">
                    <Icon name="file" />
                    <div>
                      <b>{incomingInternetFile.fileName}</b>
                      <small>
                        {formatBytes(incomingInternetFile.size)} · Incoming file offer
                      </small>
                    </div>
                    <div className="row-actions">
                      <button
                        className="button primary small"
                        onClick={handleAcceptInternetFile}
                        disabled={!!busy["internet-accept-file"]}
                      >
                        Accept
                      </button>
                      <button
                        className="button secondary small"
                        onClick={handleRejectInternetFile}
                        disabled={!!busy["internet-reject-file"]}
                      >
                        Decline
                      </button>
                    </div>
                  </div>
                )}
              </section>
            </div>
          )}

          {activePage === "recent" && (
            <div className="page-content">
              <section className="surface">
                <div className="surface-heading">
                  <div>
                    <h2>Activity timeline</h2>
                    <p>Events recorded by this desktop session.</p>
                  </div>
                  <button
                    className="button secondary small"
                    onClick={() => setActivities([])}
                    disabled={activities.length === 0}
                  >
                    Clear history
                  </button>
                </div>
                {activities.length === 0 ? (
                  <Empty
                    icon="clock"
                    title="Nothing here yet"
                    detail="Peer and transfer activity will show up as you use Mesh."
                  />
                ) : (
                  <ActivityList activities={activities} />
                )}
              </section>
            </div>
          )}

          {activePage === "security" && (
            <div className="page-content">
              <section className="security-banner">
                <Icon name="shield" />
                <div>
                  <b>Your connections are protected</b>
                  <p>
                    LAN peer sessions use TLS 1.3 mutual authentication and
                    persistent public-key identity pins.
                  </p>
                </div>
                <span>TLS 1.3</span>
              </section>
              <section className="surface">
                <div className="surface-heading">
                  <div>
                    <h2>This device identity</h2>
                    <p>
                      Stable Peer ID derived from this installation's public key.
                    </p>
                  </div>
                  <span className="count-chip">
                    {security?.protocol ?? "Loading…"}
                  </span>
                </div>
                <div className="fingerprint-box">
                  <small>Local Peer ID</small>
                  <code>{security?.localPeerId ?? "Loading local identity…"}</code>
                </div>
                <p className="hint">
                  MESH pins each peer's public key on first successful connection (TOFU).
                  This detects identity changes on later connections, but cannot prevent
                  impersonation during the very first connection.
                </p>
              </section>
              <section className="surface">
                <div className="surface-heading">
                  <div>
                    <h2>Trusted devices</h2>
                    <p>
                      Saved public-key pins. Disconnect keeps trust, Forget removes the pin,
                      and Block rejects the Peer ID until you restore it.
                    </p>
                  </div>
                  <span className="count-chip">
                    {security?.trustedPeerIds.length ?? 0} trusted
                  </span>
                </div>
                {security?.trustedPeerIds.length ? (
                  <div className="trusted-list">
                    {security.trustedPeerIds.map((peerId) => {
                      const device = peers.find((item) => item.peerId === peerId);
                      const isConnected = device?.status === "CONNECTED";
                      return (
                        <div className="trusted-row" key={peerId}>
                          <Icon name="monitor" />
                          <div className="trusted-device-meta">
                            <b>{device?.deviceName || "Saved device"}</b>
                            <small>
                              {device
                                ? `${device.host}:${device.port} · ${device.status}`
                                : "Not currently connected"}
                            </small>
                            <code>{peerId}</code>
                          </div>
                          <div className="trusted-actions">
                            {isConnected && (
                              <button
                                className="button secondary small"
                                onClick={() => handleDisconnect(peerId)}
                                disabled={!!busy["peer-disconnect-" + peerId]}
                              >
                                {busy["peer-disconnect-" + peerId] ? "Disconnecting…" : "Disconnect"}
                              </button>
                            )}
                            <button
                              className="button secondary small"
                              onClick={() => handleForgetPeer(peerId)}
                              disabled={!!busy["security-forget-" + peerId]}
                            >
                              {busy["security-forget-" + peerId] ? "Forgetting…" : "Forget"}
                            </button>
                            <button
                              className="button secondary small"
                              onClick={() => handleBlockPeer(peerId)}
                              disabled={!!busy["security-block-" + peerId]}
                            >
                              {busy["security-block-" + peerId] ? "Blocking…" : "Block"}
                            </button>
                          </div>
                        </div>
                      );
                    })}
                  </div>
                ) : (
                  <div className="empty-line">
                    <Icon name="shield" />
                    No trusted devices have connected yet.
                  </div>
                )}
              </section>
              <section className="surface">
                <div className="surface-heading">
                  <div>
                    <h2>Blocked devices</h2>
                    <p>These Peer IDs are rejected until you explicitly restore them.</p>
                  </div>
                  <span className="count-chip">
                    {security?.revokedPeerIds.length ?? 0} blocked
                  </span>
                </div>
                {security?.revokedPeerIds.length ? (
                  <div className="trusted-list">
                    {security.revokedPeerIds.map((peerId) => (
                      <div className="trusted-row" key={peerId}>
                        <Icon name="alert" />
                        <code>{peerId}</code>
                        <button
                          className="button secondary small"
                          onClick={() => handleRestorePeer(peerId)}
                          disabled={!!busy["security-restore-" + peerId]}
                        >
                          {busy["security-restore-" + peerId] ? "Restoring…" : "Restore"}
                        </button>
                      </div>
                    ))}
                  </div>
                ) : (
                  <div className="empty-line">
                    <Icon name="shield" />
                    No blocked devices.
                  </div>
                )}
              </section>
              <div className="info-strip">
                Internet sessions also require both peers to compare and confirm
                the DTLS fingerprint-derived safety code.
              </div>
            </div>
          )}

          {activePage === "settings" && (
            <div className="page-content">
              <section className="surface">
                <div className="surface-heading">
                  <div>
                    <h2>Device identity</h2>
                    <p>Name shown to other peers when they connect to this device.</p>
                  </div>
                  <span className="count-chip">LAN identity</span>
                </div>
                <form className="settings-form" onSubmit={handleSaveDeviceName}>
                  <label>
                    Device display name
                    <input
                      value={deviceNameInput}
                      onChange={(event) => setDeviceNameInput(event.target.value)}
                      placeholder="e.g. Laptop ABC"
                      maxLength={64}
                      disabled={backend.status !== "READY"}
                    />
                  </label>
                  <div className="row-actions">
                    <button
                      className="button primary"
                      type="submit"
                      disabled={
                        backend.status !== "READY" ||
                        !deviceNameInput.trim() ||
                        deviceNameInput.trim() === deviceName ||
                        !!busy["device-name-save"]
                      }
                    >
                      Save device name
                    </button>
                  </div>
                </form>
                <p className="hint">
                  Defaults to this computer's hostname. A name change is shown to other peers after they reconnect.
                </p>
              </section>
              <section className="surface">
                <div className="surface-heading">
                  <div>
                    <h2>This device network interfaces</h2>
                    <p>
                      Local addresses this device listens on for direct connections. These are not remote devices.
                    </p>
                  </div>
                  <span
                    className={
                      "state-chip " +
                      (peer?.status === "RUNNING" ? "success" : "")
                    }
                  >
                    {peer?.status ?? "UNKNOWN"}
                  </span>
                </div>
                <form className="settings-form" onSubmit={handleStartPeer}>
                  <label>
                    Bind address
                    <input
                      value={bindAddress}
                      onChange={(event) => setBindAddress(event.target.value)}
                      placeholder="0.0.0.0"
                      disabled={backend.status !== "READY"}
                    />
                  </label>
                  <label>
                    Listening port
                    <input
                      type="number"
                      min="0"
                      max="65535"
                      value={DEFAULT_P2P_LISTENING_PORT}
                      readOnly
                      disabled={backend.status !== "READY"}
                    />
                  </label>
                  <small className="hint">
                    Every desktop peer listens on fixed TCP port {DEFAULT_P2P_LISTENING_PORT}. Use a specific local IP to restrict the listener to one interface; otherwise 0.0.0.0 listens on all local IPv4 interfaces.
                  </small>
                  <div className="row-actions">
                    <button
                      className="button primary"
                      type="submit"
                      disabled={
                        backend.status !== "READY" ||
                        peer?.status === "RUNNING" ||
                        peer?.status === "STARTING" ||
                        peer?.status === "STOPPING" ||
                        !!busy["peer-start"]
                      }
                    >
                      Start peer
                    </button>
                    <button
                      className="button secondary"
                      type="button"
                      onClick={handleStopPeer}
                      disabled={
                        peer?.status !== "RUNNING" || !!busy["peer-stop"]
                      }
                    >
                      Stop
                    </button>
                  </div>
                </form>
              </section>
              <section className="surface">
                <div className="surface-heading">
                  <div>
                    <h2>Internet connectivity</h2>
                    <p>HTTPS rendezvous service used by WebRTC.</p>
                  </div>
                  <span className="count-chip">WebRTC / ICE / TURN</span>
                </div>
                <p className="hint">Signaling is configured automatically by Mesh. No server URL needs to be entered.</p>
                <p className="hint">
                  Do not put TURN shared secrets or server credentials in this
                  field.
                </p>
                <div className="detail-line">
                  <small>Current session</small>
                  <span>{internetState.detail}</span>
                </div>
                <button
                  className="button secondary small"
                  onClick={() => setActivePage("devices")}
                >
                  Manage Internet session
                </button>
              </section>
              <section className="surface">
                <div className="surface-heading">
                  <div>
                    <h2>Desktop engine</h2>
                    <p>Native Tauri runtime and Rust Core status.</p>
                  </div>
                  <span
                    className={
                      "state-chip " +
                      (backend.status === "READY" ? "success" : "")
                    }
                  >
                    {backend.status}
                  </span>
                </div>
                <div className="detail-line">
                  <small>Rust P2P Core</small>
                  <span>
                    {backend.error ?? "Tauri command bridge is available."}
                  </span>
                </div>
                <div className="detail-line">
                  <small>Shared directory</small>
                  <span>{directory?.path ?? "No directory selected"}</span>
                </div>
                {backend.status === "FAILED" && (
                  <button
                    className="button primary"
                    onClick={handleCheckBackend}
                    disabled={!!busy["backend-check"]}
                  >
                    {backend.runtime === "TAURI_IN_PROCESS" ? "Check Rust Core" : "Restart backend"}
                  </button>
                )}
              </section>
            </div>
          )}
          <footer className="workspace-footer">
            <span>Mesh · Files move directly between your devices</span>
            <span>
              Rust + Tauri 2 <i /> TCP/TLS <i /> WebRTC
            </span>
          </footer>
        </main>
      </div>
    </div>
  );
}

function Icon({ name }: { name: string }) {
  const glyphs: Record<string, ReactNode> = {
    nodes: (
      <>
        <circle cx="12" cy="12" r="3" />
        <circle cx="5" cy="5" r="2" />
        <circle cx="19" cy="5" r="2" />
        <circle cx="5" cy="19" r="2" />
        <circle cx="19" cy="19" r="2" />
        <path d="m7 7 3 3m4 4 3 3m0-10-3 3m-4 4-3 3" />
      </>
    ),
    laptop: (
      <>
        <rect x="4" y="4" width="16" height="12" rx="1.8" />
        <path d="M2 20h20l-2-4H4z" />
      </>
    ),
    phone: (
      <>
        <rect x="7" y="2.5" width="10" height="19" rx="2" />
        <path d="M10 5h4M11 18.5h2" />
      </>
    ),
    server: (
      <>
        <rect x="3" y="4" width="18" height="7" rx="1.5" />
        <rect x="3" y="13" width="18" height="7" rx="1.5" />
        <path d="M7 7.5h.01M7 16.5h.01M11 7.5h6M11 16.5h6" />
      </>
    ),
    search: (
      <>
        <circle cx="10.8" cy="10.8" r="6.8" />
        <path d="m16 16 4.5 4.5" />
      </>
    ),
    x: <path d="m6 6 12 12M18 6 6 18" />,
    refresh: (
      <>
        <path d="M20 7v5h-5" />
        <path d="M19 12a7.5 7.5 0 1 1-2-5.1L20 12" />
      </>
    ),
    plus: <path d="M12 5v14M5 12h14" />,
    home: (
      <>
        <path d="m3 10 9-7 9 7" />
        <path d="M5.5 9v11h13V9M9.5 20v-6h5v6" />
      </>
    ),
    folder: (
      <path d="M3 7.5A2.5 2.5 0 0 1 5.5 5H10l2 2h6.5A2.5 2.5 0 0 1 21 9.5v8a2.5 2.5 0 0 1-2.5 2.5h-13A2.5 2.5 0 0 1 3 17.5z" />
    ),
    users: (
      <>
        <path d="M16 20v-1.5a3.5 3.5 0 0 0-3.5-3.5h-5A3.5 3.5 0 0 0 4 18.5V20" />
        <circle cx="10" cy="8" r="3.2" />
        <path d="M17 4.8a3.3 3.3 0 0 1 0 6.4M20 20v-1.5a3.5 3.5 0 0 0-2.6-3.4" />
      </>
    ),
    monitor: (
      <>
        <rect x="3" y="4" width="18" height="13" rx="2" />
        <path d="M8 21h8M12 17v4" />
      </>
    ),
    transfer: (
      <>
        <path d="M7 7h13l-3.5-3.5M20 7l-3.5 3.5" />
        <path d="M17 17H4l3.5-3.5M4 17l3.5 3.5" />
      </>
    ),
    clock: (
      <>
        <circle cx="12" cy="12" r="9" />
        <path d="M12 7v5l3.5 2" />
      </>
    ),
    shield: (
      <>
        <path d="M12 22s8-3.8 8-10V5l-8-3-8 3v7c0 6.2 8 10 8 10Z" />
        <path d="m9 12 2 2 4-4" />
      </>
    ),
    settings: (
      <>
        <circle cx="12" cy="12" r="3" />
        <path
          d="m19.4 15 .1.1 1.4 1.1-1.4 2.4-1.7-.7a8 8 0 0 1-1.7 1l-.3 1.8h-2.8l-.3-1.8a8 8 0 0 1-1.7-1l-1.7.7-1.4-2.4 1.4-1.1a7 7 0 0 1 0-2l-1.4-1.1 1.4-2.4 1.7.7a8 8 0 0 1 1.7-1l.3-1.8h2.8l.3 1.8a8 8 0 0 1 1.7 1l1.7-.7 1.4 2.4-1.4 1.1a7 7 0 0 1 0 2Z"
          transform="translate(-1 -1) scale(1.08)"
        />
      </>
    ),
    alert: (
      <>
        <path d="M12 3 2.7 19.2A1.2 1.2 0 0 0 3.8 21h16.4a1.2 1.2 0 0 0 1.1-1.8Z" />
        <path d="M12 9v4.5M12 17h.01" />
      </>
    ),
    check: <path d="m5 12.5 4.3 4.2L19 7" />,
    info: (
      <>
        <circle cx="12" cy="12" r="9" />
        <path d="M12 11v5M12 7.5h.01" />
      </>
    ),
    chevron: <path d="m9 5 7 7-7 7" />,
    arrow: (
      <>
        <path d="M7 17 17 7M8 7h9v9" />
      </>
    ),
    file: (
      <>
        <path d="M6 3h8l5 5v13H6z" />
        <path d="M14 3v5h5M9 13h7M9 17h7" />
      </>
    ),
    download: (
      <>
        <path d="M12 3v12M7 10l5 5 5-5" />
        <path d="M5 20h14" />
      </>
    ),
    activity: <path d="M3 12h4l3-8 4 16 3-8h4" />,
    pause: (
      <>
        <path d="M8 5v14M16 5v14" />
      </>
    ),
    list: (
      <>
        <path d="M9 6h12M9 12h12M9 18h12" />
        <path d="M4 6h.01M4 12h.01M4 18h.01" />
      </>
    ),
    grid: (
      <>
        <rect x="4" y="4" width="6" height="6" rx="1" />
        <rect x="14" y="4" width="6" height="6" rx="1" />
        <rect x="4" y="14" width="6" height="6" rx="1" />
        <rect x="14" y="14" width="6" height="6" rx="1" />
      </>
    ),
    more: (
      <>
        <circle cx="12" cy="5" r="1" />
        <circle cx="12" cy="12" r="1" />
        <circle cx="12" cy="19" r="1" />
      </>
    ),
  };
  return (
    <span className="ui-glyph" aria-hidden="true">
      <svg
        viewBox="0 0 24 24"
        fill="none"
        stroke="currentColor"
        strokeWidth="1.8"
        strokeLinecap="round"
        strokeLinejoin="round"
      >
        {glyphs[name] ?? <circle cx="12" cy="12" r="2" />}
      </svg>
    </span>
  );
}

type FileCategory = "ALL" | "IMAGES" | "VIDEOS" | "AUDIO" | "DOCUMENTS" | "ARCHIVES" | "CODE" | "OTHERS";

function getFileCategory(fileName: string): Exclude<FileCategory, "ALL"> {
  const extension = fileName.toLowerCase().split(".").pop() ?? "";
  if (/^(png|jpe?g|gif|webp|svg|heic|bmp|tiff?)$/.test(extension)) return "IMAGES";
  if (/^(mp4|m4v|mov|mkv|avi|webm|wmv|flv)$/.test(extension)) return "VIDEOS";
  if (/^(mp3|wav|flac|aac|ogg|m4a|wma|opus)$/.test(extension)) return "AUDIO";
  if (/^(pdf|doc|docx|odt|rtf|txt|md|xls|xlsx|csv|ppt|pptx|odp)$/.test(extension)) return "DOCUMENTS";
  if (/^(zip|7z|rar|tar|gz|bz2|xz|zst)$/.test(extension)) return "ARCHIVES";
  if (/^(js|jsx|ts|tsx|java|kt|kts|py|rs|go|c|h|cpp|hpp|cs|php|rb|swift|json|yaml|yml|toml|xml|html|css|scss|sql|sh|bat|ps1)$/.test(extension)) return "CODE";
  return "OTHERS";
}

function FileTypeIcon({
  name,
  large = false,
}: {
  name: string;
  large?: boolean;
}) {
  const lower = name.toLowerCase();
  const extension = lower.split(".").pop() ?? "file";
  const kind = /\.(png|jpe?g|gif|webp|svg|heic)$/.test(lower)
    ? "image"
    : /\.(zip|7z|rar|tar|gz)$/.test(lower)
      ? "archive"
      : /\.(xls|xlsx|csv)$/.test(lower)
        ? "sheet"
        : /\.(ppt|pptx)$/.test(lower)
          ? "slide"
          : /\.(js|jsx|ts|tsx|java|kt|py|json|html|css|xml)$/.test(lower)
            ? "code"
            : "document";
  const mark =
    kind === "image"
      ? "IMG"
      : kind === "sheet"
        ? "XLS"
        : kind === "code"
          ? extension.slice(0, 3).toUpperCase()
          : kind === "archive"
            ? "ZIP"
            : kind === "slide"
              ? "PPT"
              : extension === "pdf"
                ? "PDF"
                : "DOC";
  return (
    <span
      className={"file-type " + kind + (large ? " large" : "")}
      aria-hidden="true"
    >
      <span>{mark}</span>
    </span>
  );
}

function Empty({
  icon,
  title,
  detail,
  action,
  onAction,
}: {
  icon: string;
  title: string;
  detail: string;
  action?: string;
  onAction?: () => void;
}) {
  return (
    <div className="empty-state">
      <span className="empty-icon">
        <Icon name={icon} />
      </span>
      <b>{title}</b>
      <p>{detail}</p>
      {action && onAction && (
        <button className="button primary" onClick={onAction}>
          {action}
        </button>
      )}
    </div>
  );
}

function FileTable({
  files,
  onSend,
  canSend,
  busy,
}: {
  files: SharedFileSnapshot[];
  onSend: (fileName: string) => void;
  canSend: boolean;
  busy: Record<string, boolean>;
}) {
  return (
    <div className="file-table">
      <div className="table-head">
        <span>Name</span>
        <span>Size</span>
        <span>Availability</span>
        <span>Actions</span>
      </div>
      {files.map((file) => (
        <div className="table-row" key={file.fileName}>
          <div className="file-cell">
            <FileTypeIcon name={file.fileName} />
            <span>
              <b title={file.fileName}>{file.fileName}</b>
              <small>Local shared file</small>
            </span>
          </div>
          <small>{formatBytes(file.size)}</small>
          <small className="shared-label">
            <i />
            Shared
          </small>
          <div className="row-actions">
            {canSend && (
              <button
                className="button secondary small"
                onClick={() => onSend(file.fileName)}
                disabled={!!busy["internet-send-" + file.fileName]}
              >
                Send
              </button>
            )}
          </div>
        </div>
      ))}
    </div>
  );
}

function PeerList({
  peers,
  onDisconnect,
  busy,
}: {
  peers: RemotePeerSnapshot[];
  onDisconnect: (peerId: string) => void;
  busy: Record<string, boolean>;
}) {
  return (
    <div className="peer-list">
      {peers.map((item) => (
        <div className="peer-row" key={item.peerId}>
          <span className="peer-icon">
            <Icon name="monitor" />
          </span>
          <div className="peer-main">
            <b>{item.deviceName || "Unknown device"}</b>
            <small>
              IP address: {item.host} · TCP port: {item.port}
            </small>
            <small>
              Peer ID: <code>{item.peerId}</code>
            </small>
            <small>
              {item.direction === "INCOMING" ? "Incoming connection" : "Outgoing connection"}
              {item.connectedAt
                ? " · Connected " + new Date(item.connectedAt).toLocaleString()
                : ""}
            </small>
          </div>
          <span
            className={
              "state-chip " + (item.status === "CONNECTED" ? "success" : "")
            }
          >
            {item.status}
          </span>
          <button
            className="button secondary small"
            onClick={() => onDisconnect(item.peerId)}
            disabled={
              item.status !== "CONNECTED" ||
              !!busy["peer-disconnect-" + item.peerId]
            }
          >
            Disconnect
          </button>
        </div>
      ))}
    </div>
  );
}

function ActivityList({ activities }: { activities: ActivityItem[] }) {
  return (
    <div className="activity-list">
      {activities.map((activity) => (
        <div className="activity-row" key={activity.id}>
          <span
            className={"activity-indicator " + activity.level.toLowerCase()}
          />
          <div>
            <b>{activity.message}</b>
            <small>
              {activity.category} · {activity.time}
            </small>
          </div>
        </div>
      ))}
    </div>
  );
}

function TransferProgressCard({
  progress,
  rate,
  onCancel,
}: {
  progress: InternetTransferProgress;
  rate?: TransferRateEstimate;
  onCancel: () => void;
}) {
  const percent =
    progress.totalBytes > 0
      ? Math.min(100, (progress.transferredBytes / progress.totalBytes) * 100)
      : progress.status === "COMPLETED"
        ? 100
        : 0;
  return (
    <div className="transfer-row">
      <FileTypeIcon name={progress.fileName} />
      <div className="transfer-main">
        <div className="transfer-top">
          <b>{progress.fileName}</b>
          <span
            className={
              "state-chip " + (progress.status === "COMPLETED" ? "success" : "")
            }
          >
            {progress.status}
          </span>
        </div>
        <small>
          {progress.direction === "SENDING" ? "Outgoing" : "Incoming"} · WebRTC DataChannel · {progress.detail}
        </small>
        <div className="progress-track">
          <div
            className="progress-fill"
            style={{ width: percent.toFixed(1) + "%" }}
          />
        </div>
        <TransferRateMeta estimate={rate} status={progress.status} />
        <div className="transfer-meta">
          <span>
            {formatBytes(progress.transferredBytes)} of{" "}
            {formatBytes(progress.totalBytes)} · {percent.toFixed(1)}%
          </span>
          {["OFFERED", "TRANSFERRING", "RECONNECTING"].includes(progress.status) && (
            <button className="text-link danger" onClick={onCancel}>
              Cancel
            </button>
          )}
        </div>
      </div>
    </div>
  );
}

const RECENT_PEER_ENDPOINTS_KEY = "p2p-file-sharing.recent-peer-endpoints";
const MAX_RECENT_PEER_ENDPOINTS = 8;

function loadRecentPeerEndpoints(): RecentPeerEndpoint[] {
  try {
    const raw = window.localStorage.getItem(RECENT_PEER_ENDPOINTS_KEY);
    if (!raw) return [];
    const parsed: unknown = JSON.parse(raw);
    if (!Array.isArray(parsed)) return [];

    const endpoints: RecentPeerEndpoint[] = [];
    const seen = new Set<string>();
    for (const item of parsed) {
      if (!item || typeof item !== "object") continue;
      const candidate = item as Record<string, unknown>;
      const host = typeof candidate.host === "string" ? candidate.host.trim() : "";
      const storedPort = Number(candidate.port);
      if (!host || host.length > 253 || !Number.isInteger(storedPort) || storedPort < 1 || storedPort > 65_535) {
        continue;
      }
      // Normalize endpoints saved by older builds to the fixed peer port.
      const key = host.toLowerCase() + ":" + DEFAULT_P2P_LISTENING_PORT;
      if (seen.has(key)) continue;
      seen.add(key);
      endpoints.push({ host, port: DEFAULT_P2P_LISTENING_PORT });
      if (endpoints.length >= MAX_RECENT_PEER_ENDPOINTS) break;
    }
    return endpoints;
  } catch {
    return [];
  }
}

function saveRecentPeerEndpoints(endpoints: RecentPeerEndpoint[]): void {
  try {
    window.localStorage.setItem(RECENT_PEER_ENDPOINTS_KEY, JSON.stringify(endpoints));
  } catch {
    // Connection remains successful even when browser storage is unavailable.
  }
}

function rememberPeerEndpoint(
  current: RecentPeerEndpoint[],
  host: string,
  port: number,
): RecentPeerEndpoint[] {
  return [
    { host, port },
    ...current.filter(
      (endpoint) =>
        endpoint.host.toLowerCase() !== host.toLowerCase() || endpoint.port !== port,
    ),
  ].slice(0, MAX_RECENT_PEER_ENDPOINTS);
}

function parseRemoteEndpoint(value: string): { host: string; port: string | null } {
  const input = value.trim();
  if (!input) return { host: "", port: null };

  if (input.startsWith("[")) {
    const closingBracket = input.indexOf("]");
    if (closingBracket > 0) {
      const host = input.slice(1, closingBracket).trim();
      const suffix = input.slice(closingBracket + 1);
      if (suffix === "") return { host, port: null };
      if (suffix.startsWith(":")) {
        return { host, port: suffix.slice(1).trim() };
      }
    }
  }

  const firstColon = input.indexOf(":");
  if (firstColon > 0 && firstColon === input.lastIndexOf(":")) {
    return {
      host: input.slice(0, firstColon).trim(),
      port: input.slice(firstColon + 1).trim(),
    };
  }

  // An unbracketed IPv6 literal is treated as a host without an embedded port.
  return { host: input, port: null };
}

function formatPeerEndpoint(host: string, port: number): string {
  const displayHost = host.includes(":") && !host.startsWith("[") ? "[" + host + "]" : host;
  return displayHost + ":" + port;
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function mergeUploadTransferSnapshot(
  current: UploadTransferSnapshot[],
  data: Record<string, unknown>,
): UploadTransferSnapshot[] {
  if (typeof data.transferId !== "string" || typeof data.peerId !== "string") {
    return current;
  }
  const next = data as unknown as UploadTransferSnapshot;
  const index = current.findIndex((item) =>
    item.transferId === next.transferId && item.peerId === next.peerId
  );
  if (index < 0) return [next, ...current].slice(0, 500);
  return current.map((item, itemIndex) => itemIndex === index ? { ...item, ...next } : item);
}

function mergeUploadTransferProgress(
  current: UploadTransferSnapshot[],
  data: Record<string, unknown>,
): UploadTransferSnapshot[] {
  if (typeof data.transferId !== "string" || typeof data.peerId !== "string") {
    return current;
  }
  const index = current.findIndex((item) =>
    item.transferId === data.transferId && item.peerId === data.peerId
  );
  if (index < 0) return current;
  return current.map((item, itemIndex) => itemIndex === index
    ? {
        ...item,
        sentBytes: typeof data.sentBytes === "number" ? data.sentBytes : item.sentBytes,
        totalBytes: typeof data.totalBytes === "number" ? data.totalBytes : item.totalBytes,
        updatedAt: typeof data.updatedAt === "string" ? data.updatedAt : item.updatedAt,
        detail: typeof data.detail === "string" ? data.detail : item.detail,
      }
    : item);
}

function UploadTransferCard({
  upload,
  rate,
  onCancel,
  cancelDisabled,
}: {
  upload: UploadTransferSnapshot;
  rate?: TransferRateEstimate;
  onCancel: () => void;
  cancelDisabled: boolean;
}) {
  const completed = upload.status === "COMPLETED";
  const percent = completed
    ? 100
    : upload.totalBytes > 0
      ? Math.min(100, upload.sentBytes / upload.totalBytes * 100)
      : 0;
  return (
    <div className="transfer-row">
      <FileTypeIcon name={upload.fileName} />
      <div className="transfer-main">
        <div className="transfer-top">
          <b>{upload.fileName}</b>
          <span className={"state-chip " + (completed ? "success" : "")}>
            {upload.status}
          </span>
        </div>
        <small className="upload-peer-context">
          To {upload.peerName} · {upload.peerHost}
        </small>
        <small>{upload.detail}</small>
        <div className="progress-track">
          <div className="progress-fill" style={{ width: percent.toFixed(1) + "%" }} />
        </div>
        <TransferRateMeta estimate={rate} status={upload.status} />
        <div className="transfer-meta">
          <span>
            {completed
              ? formatBytes(upload.sentBytes) + " sent · receiver verified the download"
              : formatBytes(upload.sentBytes) + " of " + formatBytes(upload.totalBytes) + " · " + percent.toFixed(1) + "%"}
          </span>
          <span>{new Date(upload.updatedAt).toLocaleString()}</span>
          {upload.status === "TRANSFERRING" && (
            <button
              className="text-link danger"
              onClick={onCancel}
              disabled={cancelDisabled}
            >
              Stop upload
            </button>
          )}
        </div>
      </div>
    </div>
  );
}

function TransferRateMeta({
  estimate,
  status,
}: {
  estimate?: TransferRateEstimate;
  status: string;
}) {
  if (status === "RECONNECTING") {
    return (
      <div className="transfer-rate paused">
        <span>Speed paused</span>
        <span>ETA paused while reconnecting</span>
      </div>
    );
  }
  if (status !== "TRANSFERRING") return null;
  return (
    <div className="transfer-rate">
      <span>
        <b>{formatTransferSpeed(estimate?.bytesPerSecond ?? null)}</b>
      </span>
      <span>{formatTransferEta(estimate?.remainingSeconds ?? null)}</span>
    </div>
  );
}

function formatBytes(value: number): string {
  if (!Number.isFinite(value) || value <= 0) {
    return "0 B";
  }
  const units = ["B", "KB", "MB", "GB", "TB"];
  const index = Math.min(
    Math.floor(Math.log(value) / Math.log(1024)),
    units.length - 1,
  );
  return (
    (value / Math.pow(1024, index)).toFixed(index === 0 ? 0 : 1) +
    " " +
    (units[index] ?? "B")
  );
}

function mergeTransferProgress(
  current: TransferSnapshot[],
  data: Record<string, unknown>,
): TransferSnapshot[] {
  if (typeof data.taskId !== "string") {
    return current;
  }
  const existing = current.find((item) => item.taskId === data.taskId);
  if (!existing) {
    return current;
  }
  return current.map((item) =>
    item.taskId === data.taskId
      ? {
          ...item,
          receivedBytes:
            typeof data.receivedBytes === "number"
              ? data.receivedBytes
              : item.receivedBytes,
          totalBytes:
            typeof data.totalBytes === "number"
              ? data.totalBytes
              : item.totalBytes,
          completedChunks:
            typeof data.completedChunks === "number"
              ? data.completedChunks
              : item.completedChunks,
          totalChunks:
            typeof data.totalChunks === "number"
              ? data.totalChunks
              : item.totalChunks,
        }
      : item,
  );
}

function mergeTransferSnapshot(
  current: TransferSnapshot[],
  data: Record<string, unknown>,
): TransferSnapshot[] {
  if (typeof data.taskId !== "string") {
    return current;
  }
  const next = data as unknown as TransferSnapshot;
  const existing = current.some((item) => item.taskId === next.taskId);
  return existing
    ? current.map((item) =>
        item.taskId === next.taskId ? { ...item, ...next } : item,
      )
    : [next, ...current];
}

export default App;
