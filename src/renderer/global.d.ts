import type { P2PBridgeApi } from "../../electron/shared/contracts";

interface TauriEvent<T> {
  event: string;
  id: number;
  payload: T;
}

interface TauriGlobalApi {
  core: {
    invoke<T>(command: string, args?: Record<string, unknown>): Promise<T>;
  };
  event: {
    listen<T>(
      event: string,
      handler: (event: TauriEvent<T>) => void,
    ): Promise<() => void>;
  };
  dialog: {
    open(options?: {
      title?: string;
      directory?: boolean;
      multiple?: boolean;
    }): Promise<string | string[] | null>;
  };
}

declare global {
  interface Window {
    p2p: P2PBridgeApi;
    __TAURI_INTERNALS__?: unknown;
    __TAURI__: TauriGlobalApi;
  }
}

export {};
