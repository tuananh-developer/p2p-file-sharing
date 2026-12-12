import test from "node:test";
import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createRequire } from "node:module";

const require = createRequire(import.meta.url);
const { SharedDirectoryStore } = require("../dist/electron/SharedDirectoryStore.js");

async function withStore(callback) {
  const root = await mkdtemp(join(tmpdir(), "p2p-shared-directory-"));
  const filePath = join(root, "settings", "shared-directory.json");
  try {
    await callback({ root, filePath });
  } finally {
    await rm(root, { recursive: true, force: true });
  }
}

test("persists the selected shared directory across store instances", async () => {
  await withStore(async ({ filePath }) => {
    const selectedPath = "/home/test-user/Shared Files";
    const first = new SharedDirectoryStore(filePath);
    await first.setPath(selectedPath);

    const reopened = new SharedDirectoryStore(filePath);
    assert.equal(await reopened.getPath(), selectedPath);
  });
});

test("returns no saved directory when settings do not exist", async () => {
  await withStore(async ({ filePath }) => {
    const store = new SharedDirectoryStore(filePath);
    assert.equal(await store.getPath(), null);
  });
});

test("does not accept malformed or unsupported settings", async () => {
  await withStore(async ({ filePath }) => {
    const { mkdir, writeFile } = await import("node:fs/promises");
    await mkdir(join(filePath, ".."), { recursive: true });
    await writeFile(filePath, JSON.stringify({
      version: 999,
      path: "/tmp/should-not-be-restored"
    }), "utf8");

    const store = new SharedDirectoryStore(filePath);
    assert.equal(await store.getPath(), null);
  });
});

test("rejects blank paths rather than overwriting a valid selection", async () => {
  await withStore(async ({ filePath }) => {
    const store = new SharedDirectoryStore(filePath);
    await store.setPath("/home/test-user/Shared");
    await assert.rejects(store.setPath("   "), /valid shared directory path/);
    assert.equal(await store.getPath(), "/home/test-user/Shared");
  });
});
