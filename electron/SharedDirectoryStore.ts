import { randomUUID } from "node:crypto";
import { mkdir, readFile, rename, rm, writeFile } from "node:fs/promises";
import { dirname } from "node:path";

const STORE_VERSION = 1;

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/**
 * Remembers the user's explicitly selected shared directory.
 * The Java core remains responsible for validating that the directory exists
 * and is readable each time the application starts.
 */
export class SharedDirectoryStore {
  constructor(private readonly filePath: string) {}

  async getPath(): Promise<string | null> {
    try {
      const raw = await readFile(this.filePath, "utf8");
      const parsed: unknown = JSON.parse(raw);
      if (!isRecord(parsed) ||
          parsed.version !== STORE_VERSION ||
          typeof parsed.path !== "string" ||
          parsed.path.trim().length === 0) {
        console.warn("[SharedDirectoryStore] Saved shared-directory settings are invalid.");
        return null;
      }
      return parsed.path;
    } catch (error) {
      if (isRecord(error) && error.code === "ENOENT") return null;
      console.warn("[SharedDirectoryStore] Could not read shared-directory settings:", error);
      return null;
    }
  }

  async setPath(directoryPath: string): Promise<void> {
    if (typeof directoryPath !== "string" || directoryPath.trim().length === 0) {
      throw new Error("A valid shared directory path is required.");
    }

    const temporaryPath = this.filePath + "." + randomUUID() + ".tmp";
    try {
      await mkdir(dirname(this.filePath), { recursive: true });
      await writeFile(temporaryPath, JSON.stringify({
        version: STORE_VERSION,
        path: directoryPath
      }), { encoding: "utf8", mode: 0o600 });
      await rename(temporaryPath, this.filePath);
    } catch (error) {
      await rm(temporaryPath, { force: true }).catch(() => undefined);
      throw error;
    }
  }
}
