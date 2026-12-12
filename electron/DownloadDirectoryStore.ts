import { randomUUID } from "node:crypto";
import { mkdir, readFile, rename, rm, writeFile } from "node:fs/promises";
import { dirname, resolve } from "node:path";

const STORE_VERSION = 1;
const MAX_DIRECTORIES = 12;

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function normalizeDirectory(value: unknown): string | null {
  if (typeof value !== "string" || !value.trim() || value.includes("\\0")) return null;
  try {
    return resolve(value.trim());
  } catch {
    return null;
  }
}

/** Remembers recent destination folders so interrupted downloads can be discovered without repeated folder pickers. */
export class DownloadDirectoryStore {
  private directories: string[] = [];
  private loadPromise: Promise<void> | null = null;
  private writeQueue: Promise<void> = Promise.resolve();

  constructor(private readonly filePath: string) {}

  async list(): Promise<string[]> {
    await this.load();
    await this.writeQueue;
    return [...this.directories];
  }

  async remember(directory: string): Promise<void> {
    const normalized = normalizeDirectory(directory);
    if (!normalized) throw new Error("A valid download directory is required.");
    await this.load();

    const operation = this.writeQueue.then(async () => {
      this.directories = [
        normalized,
        ...this.directories.filter((item) => item !== normalized)
      ].slice(0, MAX_DIRECTORIES);
      await this.persist();
    });
    this.writeQueue = operation.catch((error: unknown) => {
      console.warn("[DownloadDirectoryStore] Could not persist download directories:", error);
    });
    await this.writeQueue;
  }

  private async load(): Promise<void> {
    if (!this.loadPromise) {
      this.loadPromise = (async () => {
        try {
          const parsed: unknown = JSON.parse(await readFile(this.filePath, "utf8"));
          if (isRecord(parsed) && parsed.version === STORE_VERSION && Array.isArray(parsed.directories)) {
            const seen = new Set<string>();
            this.directories = parsed.directories
              .map(normalizeDirectory)
              .filter((item): item is string => {
                if (!item || seen.has(item)) return false;
                seen.add(item);
                return true;
              })
              .slice(0, MAX_DIRECTORIES);
          }
        } catch (error) {
          if (!isRecord(error) || error.code !== "ENOENT") {
            console.warn("[DownloadDirectoryStore] Could not read saved download directories:", error);
          }
        }
      })();
    }
    await this.loadPromise;
  }

  private async persist(): Promise<void> {
    const temporaryPath = this.filePath + "." + randomUUID() + ".tmp";
    try {
      await mkdir(dirname(this.filePath), { recursive: true });
      await writeFile(temporaryPath, JSON.stringify({
        version: STORE_VERSION,
        directories: this.directories
      }), { encoding: "utf8", mode: 0o600 });
      await rename(temporaryPath, this.filePath);
    } catch (error) {
      await rm(temporaryPath, { force: true }).catch(() => undefined);
      throw error;
    }
  }
}
