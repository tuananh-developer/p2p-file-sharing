import { randomUUID } from "node:crypto";
import { mkdir, readFile, rename, rm, writeFile } from "node:fs/promises";
import { dirname } from "node:path";
import type { TransferSnapshot, TransferStatus } from "./shared/contracts";

const HISTORY_VERSION = 1;
const MAX_HISTORY_ITEMS = 500;
const ACTIVE_STATUSES = new Set<TransferStatus>([
  "QUEUED",
  "CONNECTING",
  "TRANSFERRING",
  "VERIFYING"
]);
const VALID_STATUSES = new Set<TransferStatus>([
  "QUEUED",
  "CONNECTING",
  "TRANSFERRING",
  "VERIFYING",
  "COMPLETED",
  "FAILED",
  "CANCELLED",
  "PAUSED"
]);

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function isNonEmptyString(value: unknown): value is string {
  return typeof value === "string" && value.trim().length > 0;
}

function isCounter(value: unknown): value is number {
  return typeof value === "number" && Number.isFinite(value) && value >= 0;
}

function normalizeSnapshot(value: unknown): TransferSnapshot | null {
  if (!isRecord(value) ||
      !isNonEmptyString(value.taskId) ||
      !isNonEmptyString(value.peerId) ||
      !isNonEmptyString(value.fileName) ||
      !isNonEmptyString(value.targetFileName) ||
      !VALID_STATUSES.has(value.status as TransferStatus) ||
      !isCounter(value.receivedBytes) ||
      !isCounter(value.totalBytes) ||
      typeof value.detail !== "string") {
    return null;
  }

  const snapshot: TransferSnapshot = {
    taskId: value.taskId,
    peerId: value.peerId,
    fileName: value.fileName,
    targetFileName: value.targetFileName,
    status: value.status as TransferStatus,
    receivedBytes: value.receivedBytes,
    totalBytes: value.totalBytes,
    detail: value.detail,
    sourcePeerIds: Array.isArray(value.sourcePeerIds)
      ? value.sourcePeerIds.filter((item): item is string => typeof item === "string")
      : []
  };

  if (isCounter(value.totalChunks)) snapshot.totalChunks = value.totalChunks;
  if (isCounter(value.completedChunks)) snapshot.completedChunks = value.completedChunks;
  return snapshot;
}

/**
 * Stores LAN transfer metadata in Electron's user-data directory.
 * File contents remain in the user-selected download directory; this store
 * contains only the task snapshots needed to rebuild the Transfer Center.
 */
export class TransferHistoryStore {
  private history: TransferSnapshot[] = [];
  private loadPromise: Promise<void> | null = null;
  private writeQueue: Promise<void> = Promise.resolve();

  constructor(private readonly filePath: string) {}

  async load(): Promise<void> {
    if (!this.loadPromise) {
      this.loadPromise = this.loadFromDisk();
    }
    await this.loadPromise;
  }

  async list(liveTransfers: TransferSnapshot[] = []): Promise<TransferSnapshot[]> {
    await this.load();
    if (liveTransfers.length > 0) {
      await this.enqueueWrite(() => {
        let changed = false;
        for (const item of liveTransfers) {
          const snapshot = normalizeSnapshot(item);
          if (snapshot) changed = this.upsertInMemory(snapshot) || changed;
        }
        return changed;
      });
    }
    await this.writeQueue;
    return this.history.map((item) => ({
      ...item,
      sourcePeerIds: [...(item.sourcePeerIds ?? [])]
    }));
  }

  async upsert(value: unknown): Promise<void> {
    await this.load();
    const snapshot = normalizeSnapshot(value);
    if (!snapshot) return;
    await this.enqueueWrite(() => this.upsertInMemory(snapshot));
  }

  async recordProgress(value: Record<string, unknown>): Promise<void> {
    await this.load();
    if (!isNonEmptyString(value.taskId)) return;

    await this.enqueueWrite(() => {
      const index = this.history.findIndex((item) => item.taskId === value.taskId);
      if (index < 0) return false;

      const current = this.history[index];
      if (!current) return false;
      const updated: TransferSnapshot = { ...current };
      let changed = false;

      if (isCounter(value.receivedBytes) && value.receivedBytes !== current.receivedBytes) {
        updated.receivedBytes = value.receivedBytes;
        changed = true;
      }
      if (isCounter(value.totalBytes) && value.totalBytes !== current.totalBytes) {
        updated.totalBytes = value.totalBytes;
        changed = true;
      }
      if (isCounter(value.totalChunks) && value.totalChunks !== current.totalChunks) {
        updated.totalChunks = value.totalChunks;
        changed = true;
      }
      if (isCounter(value.completedChunks) && value.completedChunks !== current.completedChunks) {
        updated.completedChunks = value.completedChunks;
        changed = true;
      }

      if (changed) this.history[index] = updated;
      return changed;
    });
  }

  async flush(): Promise<void> {
    await this.load();
    await this.writeQueue;
  }

  private async loadFromDisk(): Promise<void> {
    try {
      const raw = await readFile(this.filePath, "utf8");
      const parsed: unknown = JSON.parse(raw);
      if (isRecord(parsed) && parsed.version === HISTORY_VERSION && Array.isArray(parsed.transfers)) {
        this.history = parsed.transfers
          .map(normalizeSnapshot)
          .filter((item): item is TransferSnapshot => item !== null)
          .slice(0, MAX_HISTORY_ITEMS);
      }
    } catch (error) {
      if (!isRecord(error) || error.code !== "ENOENT") {
        console.warn("[TransferHistoryStore] Could not read transfer history:", error);
      }
    }

    let recoveredActiveTask = false;
    this.history = this.history.map((item) => {
      if (!ACTIVE_STATUSES.has(item.status)) return item;
      recoveredActiveTask = true;
      return {
        ...item,
        status: "PAUSED",
        detail: "The previous app session ended while this download was active. Scan for partial files to check whether it can resume."
      };
    });

    if (recoveredActiveTask) {
      await this.persistBestEffort();
    }
  }

  private upsertInMemory(snapshot: TransferSnapshot): boolean {
    const previous = this.history.find((item) => item.taskId === snapshot.taskId);
    if (previous && JSON.stringify(previous) === JSON.stringify(snapshot)) return false;
    this.history = [
      snapshot,
      ...this.history.filter((item) => item.taskId !== snapshot.taskId)
    ].slice(0, MAX_HISTORY_ITEMS);
    return true;
  }

  private async enqueueWrite(mutation: () => boolean): Promise<void> {
    const operation = this.writeQueue.then(async () => {
      if (mutation()) await this.persistBestEffort();
    });
    this.writeQueue = operation.catch((error: unknown) => {
      console.warn("[TransferHistoryStore] Could not update transfer history:", error);
    });
    await this.writeQueue;
  }

  private async persistBestEffort(): Promise<void> {
    const temporaryPath = this.filePath + "." + randomUUID() + ".tmp";
    try {
      await mkdir(dirname(this.filePath), { recursive: true });
      await writeFile(temporaryPath, JSON.stringify({
        version: HISTORY_VERSION,
        transfers: this.history
      }), { encoding: "utf8", mode: 0o600 });
      await rename(temporaryPath, this.filePath);
    } catch (error) {
      await rm(temporaryPath, { force: true }).catch(() => undefined);
      console.warn("[TransferHistoryStore] Could not persist transfer history:", error);
    }
  }
}
