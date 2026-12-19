import type {
  BackendEvent,
  BackendStatusSnapshot,
  DownloadAccepted,
  P2PBridgeApi,
  ResumableDownloadSnapshot,
  SharedDirectorySnapshot,
} from "../../electron/shared/contracts";

type TauriRuntime = NonNullable<Window["__TAURI__"]>;

function runtime(): TauriRuntime {
  const api = window.__TAURI__;
  if (!api) throw new Error("Tauri runtime is not available.");
  return api;
}

function invoke<T = any>(command: string, args?: Record<string, unknown>): Promise<T> {
  return runtime().core.invoke<T>(command, args);
}

async function chooseDirectory(title: string): Promise<string | null> {
  const selected = await runtime().dialog.open({
    title,
    directory: true,
    multiple: false,
  });
  return typeof selected === "string" ? selected : null;
}

export function createTauriBridge(): P2PBridgeApi {
  const resumableDirectories = new Map<string, string>();
  const api: P2PBridgeApi = {
    backend: {
      getStatus: () => invoke<BackendStatusSnapshot>("backend_get_status"),
      restart: () => invoke<BackendStatusSnapshot>("backend_restart"),
    },
    peer: {
      start: (input) => invoke("peer_start", input),
      stop: () => invoke("peer_stop"),
      getStatus: () => invoke("peer_get_status"),
      list: () => invoke("peer_list"),
      discoveredList: () => invoke("peer_discovered_list"),
      connect: (input) => invoke("peer_connect", input),
      disconnect: (peerId) => invoke("peer_disconnect", { peerId }),
      getDeviceName: () => invoke("peer_get_device_name"),
      setDeviceName: (name) => invoke("peer_set_device_name", { name }),
    },
    share: {
      chooseAndSetDirectory: async (): Promise<SharedDirectorySnapshot | null> => {
        const path = await chooseDirectory("Choose the folder to share");
        if (!path) return null;
        return invoke("share_set_directory", { path });
      },
      getDirectory: () => invoke("share_get_directory"),
      listLocalFiles: () => invoke("share_list_local_files"),
    },
    files: {
      listRemote: (peerId) => invoke("files_list_remote", { peerId }),
      search: (keyword) => invoke("files_search", { keyword }),
    },
    security: {
      getStatus: () => invoke("security_get_status"),
      trustPeer: (fingerprint) => invoke("security_trust_peer", { fingerprint }),
      untrustPeer: (fingerprint) => invoke("security_untrust_peer", { fingerprint }),
    },
    transfer: {
      download: async (peerId, fileName): Promise<DownloadAccepted | null> => {
        const destinationDir = await chooseDirectory("Choose the download folder");
        if (!destinationDir) return null;
        return invoke("transfer_download", { peerId, fileName, destinationDir });
      },
      downloadMulti: async (peerIds, fileName): Promise<DownloadAccepted | null> => {
        const destinationDir = await chooseDirectory("Choose the download folder");
        if (!destinationDir) return null;
        return invoke("transfer_download_multi", { peerIds, fileName, destinationDir });
      },
      cancel: (taskId) => invoke("transfer_cancel", { taskId }),
      list: () => invoke("transfer_list"),
      listResumable: async (promptForDirectory): Promise<ResumableDownloadSnapshot[] | null> => {
        let directory: string | undefined;
        if (promptForDirectory !== false) {
          const knownDirectories = await invoke<string[]>("download_directories_list");
          if (!knownDirectories?.length) {
            const selected = await chooseDirectory("Choose the folder containing interrupted downloads");
            if (!selected) return null;
            directory = selected;
          }
        }
        const snapshots = await invoke<ResumableDownloadSnapshot[]>("transfer_list_resumable", { directory });
        resumableDirectories.clear();
        for (const snapshot of snapshots ?? []) {
          if (typeof snapshot.destinationDir === "string" && snapshot.destinationDir.trim()) {
            resumableDirectories.set(snapshot.taskId, snapshot.destinationDir);
          }
        }
        return snapshots ?? [];
      },
      resume: async (taskId, peerIds) => {
        let directory = resumableDirectories.get(taskId) ?? null;
        if (!directory) {
          directory = await chooseDirectory("Choose the folder containing the interrupted download");
          if (!directory) throw new Error("Resume cancelled because no destination folder was selected.");
        }
        const accepted = await invoke("transfer_resume", { taskId, peerIds, directory });
        resumableDirectories.delete(taskId);
        return accepted;
      },
    },
    uploadTransfers: {
      list: () => invoke("upload_transfer_list"),
      cancel: (transferId, peerId) => invoke("upload_transfer_cancel", { transferId, peerId }),
    },
    internet: {
      openSharedFile: (fileName) => invoke("internet_open_shared_file", { fileName }),
      getResumeOffset: (input) => invoke("internet_get_resume_offset", input),
      readSharedFileChunk: async (input) => {
        const encoded = await invoke<string>("internet_read_shared_file_chunk", input);
        const binary = atob(encoded);
        const bytes = new Uint8Array(binary.length);
        for (let index = 0; index < binary.length; index += 1) {
          bytes[index] = binary.charCodeAt(index);
        }
        return bytes;
      },
      closeSharedFile: (handleId) => invoke("internet_close_shared_file", { handleId }),
      beginReceive: async (input) => {
        const targetPath = await runtime().dialog.save({
          title: "Save incoming peer file",
          defaultPath: input.fileName,
          buttonLabel: "Save file",
        });
        if (!targetPath) return null;
        return invoke("internet_begin_receive", { ...input, targetPath });
      },
      writeReceivedChunk: (input) => {
        let binary = "";
        for (let index = 0; index < input.chunk.length; index += 1) {
          binary += String.fromCharCode(input.chunk[index] ?? 0);
        }
        return invoke("internet_write_received_chunk", {
          handleId: input.handleId,
          offset: input.offset,
          chunkBase64: btoa(binary),
        });
      },
      completeReceive: (input) => invoke("internet_complete_receive", input),
      abortReceive: (handleId) => invoke("internet_abort_receive", { handleId }),
      suspendReceive: (handleId) => invoke("internet_suspend_receive", { handleId }),
    },
    onEvent: (listener) => {
      let disposed = false;
      let unlisten: (() => void) | undefined;
      void runtime().event.listen<BackendEvent>("p2p:event", (event) => listener(event.payload))
        .then((stop) => {
          if (disposed) stop();
          else unlisten = stop;
        });
      return () => {
        disposed = true;
        unlisten?.();
      };
    },
  };
  return api;
}
