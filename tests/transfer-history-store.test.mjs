import test from "node:test";
import assert from "node:assert/strict";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createRequire } from "node:module";

const require = createRequire(import.meta.url);
const { TransferHistoryStore } = require("../dist/electron/TransferHistoryStore.js");

const TASK_ID = "123e4567-e89b-42d3-a456-426614174000";
const PEER_ID = "123e4567-e89b-42d3-a456-426614174001";

function snapshot(overrides = {}) {
  return {
    taskId: TASK_ID,
    peerId: PEER_ID,
    fileName: "large.bin",
    targetFileName: "large.bin",
    status: "TRANSFERRING",
    receivedBytes: 4 * 1024 * 1024,
    totalBytes: 256 * 1024 * 1024,
    detail: "Downloading file ranges.",
    sourcePeerIds: [PEER_ID],
    totalChunks: 64,
    completedChunks: 1,
    ...overrides
  };
}

async function withHistory(callback) {
  const root = await mkdtemp(join(tmpdir(), "p2p-lan-history-"));
  const filePath = join(root, "state", "transfer-history.json");
  try {
    await callback({ root, filePath });
  } finally {
    await rm(root, { recursive: true, force: true });
  }
}

test("persists completed LAN transfers and progress across store instances", async () => {
  await withHistory(async ({ filePath }) => {
    const first = new TransferHistoryStore(filePath);
    await first.upsert(snapshot());
    await first.recordProgress({
      taskId: TASK_ID,
      receivedBytes: 32 * 1024 * 1024,
      completedChunks: 8
    });
    await first.upsert(snapshot({
      status: "COMPLETED",
      receivedBytes: 256 * 1024 * 1024,
      completedChunks: 64,
      detail: "Download completed and SHA-256 verified."
    }));
    await first.flush();

    const reopened = new TransferHistoryStore(filePath);
    const [saved] = await reopened.list();
    assert.equal(saved.status, "COMPLETED");
    assert.equal(saved.receivedBytes, 256 * 1024 * 1024);
    assert.equal(saved.completedChunks, 64);
    assert.equal(saved.detail, "Download completed and SHA-256 verified.");

    const persisted = JSON.parse(await readFile(filePath, "utf8"));
    assert.equal(persisted.version, 1);
    assert.equal(persisted.transfers.length, 1);
  });
});

test("recovers transfers that were active at restart as paused history entries", async () => {
  await withHistory(async ({ filePath }) => {
    const first = new TransferHistoryStore(filePath);
    await first.upsert(snapshot());
    await first.flush();

    const reopened = new TransferHistoryStore(filePath);
    const [saved] = await reopened.list();
    assert.equal(saved.status, "PAUSED");
    assert.match(saved.detail, /Scan for partial files/);
    assert.equal(saved.receivedBytes, 4 * 1024 * 1024);
  });
});

test("merges live backend tasks into persisted history without duplicating task IDs", async () => {
  await withHistory(async ({ filePath }) => {
    const store = new TransferHistoryStore(filePath);
    await store.upsert(snapshot({ status: "COMPLETED" }));
    const live = snapshot({
      status: "TRANSFERRING",
      receivedBytes: 48 * 1024 * 1024
    });

    const entries = await store.list([live, snapshot({
      taskId: "123e4567-e89b-42d3-a456-426614174002",
      fileName: "other.bin",
      targetFileName: "other.bin",
      status: "COMPLETED",
      receivedBytes: 10,
      totalBytes: 10
    })]);

    assert.equal(entries.length, 2);
    const savedLiveTask = entries.find((item) => item.taskId === live.taskId);
    assert.equal(savedLiveTask.receivedBytes, 48 * 1024 * 1024);
    assert.equal(entries.filter((item) => item.taskId === TASK_ID).length, 1);
  });
});
