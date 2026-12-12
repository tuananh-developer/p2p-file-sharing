import test from "node:test";
import assert from "node:assert/strict";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createRequire } from "node:module";

const require = createRequire(import.meta.url);
const { UploadHistoryStore } = require("../dist/electron/UploadHistoryStore.js");

const transferId = "123e4567-e89b-42d3-a456-426614174000";
const peerId = "123e4567-e89b-42d3-a456-426614174001";

function snapshot(overrides = {}) {
  return {
    transferId,
    peerId,
    peerName: "Ubuntu VM",
    peerHost: "192.168.122.50",
    fileName: "large.bin",
    sentBytes: 8 * 1024 * 1024,
    totalBytes: 64 * 1024 * 1024,
    status: "TRANSFERRING",
    detail: "Transferring large.bin to Ubuntu VM.",
    startedAt: "2026-12-12T10:00:00.000Z",
    updatedAt: "2026-12-12T10:00:01.000Z",
    ...overrides
  };
}

async function withHistory(callback) {
  const root = await mkdtemp(join(tmpdir(), "p2p-upload-history-"));
  const filePath = join(root, "state", "upload-history.json");
  try {
    await callback({ root, filePath });
  } finally {
    await rm(root, { recursive: true, force: true });
  }
}

test("persists outgoing upload progress and final status across store instances", async () => {
  await withHistory(async ({ filePath }) => {
    const first = new UploadHistoryStore(filePath);
    await first.upsert(snapshot());
    await first.recordProgress({
      transferId,
      peerId,
      sentBytes: 32 * 1024 * 1024,
      updatedAt: "2026-12-12T10:00:05.000Z"
    });
    await first.upsert(snapshot({
      sentBytes: 64 * 1024 * 1024,
      status: "COMPLETED",
      detail: "Receiver verified the file and completed the download.",
      updatedAt: "2026-12-12T10:00:10.000Z"
    }));
    await first.flush();

    const reopened = new UploadHistoryStore(filePath);
    const [saved] = await reopened.list();
    assert.equal(saved.status, "COMPLETED");
    assert.equal(saved.sentBytes, 64 * 1024 * 1024);
    assert.equal(saved.peerName, "Ubuntu VM");
    assert.equal(JSON.parse(await readFile(filePath, "utf8")).transfers.length, 1);
  });
});

test("marks in-progress uploads interrupted after app restart", async () => {
  await withHistory(async ({ filePath }) => {
    const first = new UploadHistoryStore(filePath);
    await first.upsert(snapshot());
    await first.flush();

    const reopened = new UploadHistoryStore(filePath);
    const [saved] = await reopened.list();
    assert.equal(saved.status, "INTERRUPTED");
    assert.match(saved.detail, /previous app session/);
    assert.equal(saved.sentBytes, 8 * 1024 * 1024);
  });
});

test("keeps concurrent uploads to different devices as separate entries", async () => {
  await withHistory(async ({ filePath }) => {
    const store = new UploadHistoryStore(filePath);
    await store.upsert(snapshot());
    await store.upsert(snapshot({
      peerId: "123e4567-e89b-42d3-a456-426614174002",
      peerName: "Laptop B",
      peerHost: "192.168.1.20"
    }));
    assert.equal((await store.list()).length, 2);
  });
});
