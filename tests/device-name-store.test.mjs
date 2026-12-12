import test from "node:test";
import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createRequire } from "node:module";

const require = createRequire(import.meta.url);
const { DeviceNameStore } = require("../dist/electron/DeviceNameStore.js");

test("persists a custom device name across store instances", async () => {
  const root = await mkdtemp(join(tmpdir(), "p2p-device-name-"));
  const filePath = join(root, "settings", "device-name.json");
  try {
    const first = new DeviceNameStore(filePath);
    assert.equal(await first.setName("Laptop ABC"), "Laptop ABC");
    const reopened = new DeviceNameStore(filePath);
    assert.equal(await reopened.getName(), "Laptop ABC");
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("returns null when no custom device name has been saved", async () => {
  const root = await mkdtemp(join(tmpdir(), "p2p-device-name-"));
  try {
    const store = new DeviceNameStore(join(root, "missing.json"));
    assert.equal(await store.getName(), null);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("rejects blank, overly long and control-character names", async () => {
  const root = await mkdtemp(join(tmpdir(), "p2p-device-name-"));
  const filePath = join(root, "device-name.json");
  try {
    const store = new DeviceNameStore(filePath);
    await store.setName("Valid device");
    await assert.rejects(store.setName("   "), /1 to 64 printable/);
    await assert.rejects(store.setName("a".repeat(65)), /1 to 64 printable/);
    await assert.rejects(store.setName("bad\nname"), /1 to 64 printable/);
    assert.equal(await store.getName(), "Valid device");
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});
