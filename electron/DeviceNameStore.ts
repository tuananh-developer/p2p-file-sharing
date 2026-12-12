import { randomUUID } from "node:crypto";
import { mkdir, readFile, rename, rm, writeFile } from "node:fs/promises";
import { dirname } from "node:path";

const STORE_VERSION = 1;
const MAX_DEVICE_NAME_LENGTH = 64;

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function validateDeviceName(value: string): string {
  const name = value.trim();
  if (!name || name.length > MAX_DEVICE_NAME_LENGTH ||
      Array.from(name).some((character) => /[\u0000-\u001f\u007f]/.test(character))) {
    throw new Error("Device name must contain 1 to 64 printable characters.");
  }
  return name;
}

/** Stores only a user override; the OS hostname is the default when no override exists. */
export class DeviceNameStore {
  constructor(private readonly filePath: string) {}

  async getName(): Promise<string | null> {
    try {
      const parsed: unknown = JSON.parse(await readFile(this.filePath, "utf8"));
      if (!isRecord(parsed) || parsed.version !== STORE_VERSION || typeof parsed.name !== "string") {
        console.warn("[DeviceNameStore] Saved device-name settings are invalid.");
        return null;
      }
      try {
        return validateDeviceName(parsed.name);
      } catch {
        console.warn("[DeviceNameStore] Saved device name is invalid.");
        return null;
      }
    } catch (error) {
      if (isRecord(error) && error.code === "ENOENT") return null;
      console.warn("[DeviceNameStore] Could not read device-name settings:", error);
      return null;
    }
  }

  async setName(value: string): Promise<string> {
    const name = validateDeviceName(value);
    const temporaryPath = this.filePath + "." + randomUUID() + ".tmp";
    try {
      await mkdir(dirname(this.filePath), { recursive: true });
      await writeFile(temporaryPath, JSON.stringify({
        version: STORE_VERSION,
        name
      }), { encoding: "utf8", mode: 0o600 });
      await rename(temporaryPath, this.filePath);
      return name;
    } catch (error) {
      await rm(temporaryPath, { force: true }).catch(() => undefined);
      throw error;
    }
  }
}
