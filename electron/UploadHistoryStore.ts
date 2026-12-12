import { randomUUID } from "node:crypto";
import { mkdir, readFile, rename, rm, writeFile } from "node:fs/promises";
import { dirname } from "node:path";
import type { UploadTransferSnapshot, UploadTransferStatus } from "./shared/contracts";

const HISTORY_VERSION = 1;
const MAX_HISTORY_ITEMS = 500;
const VALID_STATUSES = new Set<UploadTransferStatus>([
  "TRANSFERRING",
  "COMPLETED",
  "FAILED",
  "CANCELLED",
  "PAUSED",
  "INTERRUPTED"
]);

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function isText(value: unknown): value is string {
  return typeof value === "string" && value.trim().length > 0;
}

function isCounter(value: unknown): value is number {
  return typeof value === "number" && Number.isFinite(value) && value >= 0;
}

function normalize(value: unknown): UploadTransferSnapshot | null {
  if (!isRecord(value) ||
      !isText(value.transferId) ||
      !isText(value.peerId) ||
      !isText(value.peerName) ||
      !isText(value.peerHost) ||
      !isText(value.fileName) ||
      !isCounter(value.sentBytes) ||
      !isCounter(value.totalBytes) ||
      !VALID_STATUSES.has(value.status as UploadTransferStatus) ||
      typeof value.detail !== "string" ||
      !isText(value.startedAt) ||
      !isText(value.updatedAt)) {
    return null;
  }
  return {
    transferId: value.transferId,
    peerId: value.peerId,
    peerName: value.peerName,
    peerHost: value.peerHost,
    fileName: value.fileName,
    sentBytes: value.sentBytes,
    totalBytes: value.totalBytes,
    status: value.status as UploadTransferStatus,
    detail: value.detail,
    startedAt: value.startedAt,
    updatedAt: value.updatedAt
  };
}

/** Persists metadata for files sent by this device; file contents are never stored here. */
export class UploadHistoryStore {
  private history: UploadTransferSnapshot[] = [];
  private loadPromise: Promise<void> | null = null;
  private writeQueue: Promise<void> = Promise.resolve();

  constructor(private readonly filePath: string) {}

  async load(): Promise<void> {
    if (!this.loadPromise) this.loadPromise = this.loadFromDisk();
    await this.loadPromise;
  }

  async list(): Promise<UploadTransferSnapshot[]> {
    await this.load();
    await this.writeQueue;
    return this.history.map((item) => ({ ...item }));
  }

  async upsert(value: unknown): Promise<void> {
    await this.load();
    const snapshot = normalize(value);
    if (!snapshot) return;
    await this.enqueueWrite(() => this.upsertInMemory(snapshot));
  }

  async recordProgress(value: Record<string, unknown>): Promise<void> {
    await this.load();
    if (!isText(value.transferId) || !isText(value.peerId)) return;
    await this.enqueueWrite(() => {
      const index = this.history.findIndex((item) =>
        item.transferId === value.transferId && item.peerId === value.peerId
      );
      const current = this.history[index];
      if (!current || current.status !== "TRANSFERRING") return false;
      const updated: UploadTransferSnapshot = { ...current };
      let changed = false;
      if (isCounter(value.sentBytes) && value.sentBytes !== current.sentBytes) {
        updated.sentBytes = value.sentBytes;
        changed = true;
      }
      if (isCounter(value.totalBytes) && value.totalBytes !== current.totalBytes) {
        updated.totalBytes = value.totalBytes;
        changed = true;
      }
      if (isText(value.updatedAt) && value.updatedAt !== current.updatedAt) {
        updated.updatedAt = value.updatedAt;
        changed = true;
      }
      if (typeof value.detail === "string" && value.detail !== current.detail) {
        updated.detail = value.detail;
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
      const parsed: unknown = JSON.parse(await readFile(this.filePath, "utf8"));
      if (isRecord(parsed) && parsed.version === HISTORY_VERSION && Array.isArray(parsed.transfers)) {
        this.history = parsed.transfers
          .map(normalize)
          .filter((item): item is UploadTransferSnapshot => item !== null)
          .slice(0, MAX_HISTORY_ITEMS);
      }
    } catch (error) {
      if (!isRecord(error) || error.code !== "ENOENT") {
        console.warn("[UploadHistoryStore] Could not read outgoing-transfer history:", error);
      }
    }

    let recovered = false;
    this.history = this.history.map((item) => {
      if (item.status !== "TRANSFERRING") return item;
      recovered = true;
      return {
        ...item,
        status: "INTERRUPTED",
        detail: "The previous app session ended before this upload was confirmed complete."
      };
    });
    if (recovered) await this.persistBestEffort();
  }

  private upsertInMemory(snapshot: UploadTransferSnapshot): boolean {
    const index = this.history.findIndex((item) =>
      item.transferId === snapshot.transferId && item.peerId === snapshot.peerId
    );
    const previous = this.history[index];
    if (previous && JSON.stringify(previous) === JSON.stringify(snapshot)) return false;
    this.history = [
      snapshot,
      ...this.history.filter((item) =>
        item.transferId !== snapshot.transferId || item.peerId !== snapshot.peerId
      )
    ].slice(0, MAX_HISTORY_ITEMS);
    return true;
  }

  private async enqueueWrite(mutation: () => boolean): Promise<void> {
    const operation = this.writeQueue.then(async () => {
      if (mutation()) await this.persistBestEffort();
    });
    this.writeQueue = operation.catch((error: unknown) => {
      console.warn("[UploadHistoryStore] Could not update outgoing-transfer history:", error);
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
      console.warn("[UploadHistoryStore] Could not persist outgoing-transfer history:", error);
    }
  }
}
