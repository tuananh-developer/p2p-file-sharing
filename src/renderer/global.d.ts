import type { P2PBridgeApi } from "../../electron/shared/contracts";

declare global {
  interface Window {
    p2p: P2PBridgeApi;
    __TAURI__?: {
      core: {
        invoke<T>(command: string, args?: Record<string, unknown>): Promise<T>;
      };
      event: {
        listen<T>(event: string, handler: (event: { payload: T }) => void): Promise<() => void>;
      };
      dialog: {
        open(options: { title?: string; directory?: boolean; multiple?: boolean }): Promise<string | string[] | null>;
        save(options: { title?: string; defaultPath?: string; buttonLabel?: string }): Promise<string | null>;
      };
    };
  }
}

export {};
