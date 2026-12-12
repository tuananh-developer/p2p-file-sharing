import test from "node:test";
import assert from "node:assert/strict";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createRequire } from "node:module";

const require = createRequire(import.meta.url);
const { DownloadDirectoryStore } = require("../dist/electron/DownloadDirectoryStore.js");

test("remembers recent download directories across store instances", async () => {
  const root = await mkdtemp(join(tmpdir(), "p2p-download-directories-"));
  const filePath = join(root, "state", "download-directories.json");
  try {
    const first = new DownloadDirectoryStore(filePath);
    await first.remember(join(root, "downloads-a"));
    await first.remember(join(root, "downloads-b"));
    const reopened = new DownloadDirectoryStore(filePath);
    assert.deepEqual(await reopened.list(), [
      resolve(join(root, "downloads-b")),
      resolve(join(root, "downloads-a"))
    ]);
    const persisted = JSON.parse(await readFile(filePath, "utf8"));
    assert.equal(persisted.version, 1);
    assert.equal(persisted.directories.length, 2);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("moves a remembered directory to the front without duplicating it", async () => {
  const root = await mkdtemp(join(tmpdir(), "p2p-download-directories-"));
  const filePath = join(root, "download-directories.json");
  try {
    const store = new DownloadDirectoryStore(filePath);
    const first = join(root, "downloads-a");
    const second = join(root, "downloads-b");
    await store.remember(first);
    await store.remember(second);
    await store.remember(first);
    assert.deepEqual(await store.list(), [resolve(first), resolve(second)]);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("rejects an empty directory path", async () => {
  const root = await mkdtemp(join(tmpdir(), "p2p-download-directories-"));
  try {
    const store = new DownloadDirectoryStore(join(root, "saved.json"));
    await assert.rejects(store.remember("   "), /valid download directory/);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});
