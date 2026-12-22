import assert from "node:assert/strict";
import test from "node:test";

import { createTauriBridge } from "../src/renderer/tauriBridge.ts";

function installRuntime(options = {}) {
  const calls = [];
  const openResults = [...(options.openResults ?? [])];
  const openOptions = [];
  const saveOptions = [];
  let listener;
  let unlistenCount = 0;

  globalThis.window = {
    __TAURI__: {
      core: {
        invoke: async (command, args) => {
          calls.push({ command, args });
          if (command === "internet_read_shared_file_chunk") return "AQID/w==";
          if (command === "backend_get_status") return { status: "READY", runtime: "TAURI_IN_PROCESS" };
          return undefined;
        },
      },
      dialog: {
        open: async (args) => {
          openOptions.push(args);
          return openResults.length ? openResults.shift() : "/tmp/chosen";
        },
        save: async (args) => {
          saveOptions.push(args);
          return options.saveResult === undefined ? "/tmp/incoming.bin" : options.saveResult;
        },
      },
      event: {
        listen: async (name, handler) => {
          assert.equal(name, "p2p:event");
          listener = handler;
          return () => { unlistenCount += 1; };
        },
      },
    },
  };

  return {
    calls,
    openOptions,
    saveOptions,
    emit(payload) {
      assert.ok(listener, "event listener must be registered before emitting");
      listener({ payload });
    },
    get unlistenCount() { return unlistenCount; },
  };
}

test("Tauri bridge maps every public bridge method to the native API", async (t) => {
  const runtime = installRuntime({
    openResults: ["/tmp/shared", "/tmp/downloads", "/tmp/multi", "/tmp/partials", "/tmp/resume"],
  });
  t.after(() => { delete globalThis.window; });

  const api = createTauriBridge();
  assert.deepEqual(await api.backend.getStatus(), { status: "READY", runtime: "TAURI_IN_PROCESS" });
  await api.peer.start({ bindAddress: "0.0.0.0", port: 37611 });
  await api.peer.stop();
  await api.peer.getStatus();
  await api.peer.list();
  await api.peer.discoveredList();
  await api.peer.connect({ host: "192.168.1.20", port: 37611 });
  await api.peer.disconnect("peer-id");
  await api.peer.getDeviceName();
  await api.peer.setDeviceName("Fedora laptop");
  await api.share.chooseAndSetDirectory();
  await api.share.getDirectory();
  await api.share.listLocalFiles();
  await api.files.listRemote("peer-id");
  await api.files.search("report");
  await api.security.getStatus();
  await api.security.revokePeer("peer-id");
  await api.security.forgetPeer("peer-id");
  await api.security.restorePeer("peer-id");
  await api.transfer.download("peer-id", "report.pdf");
  await api.transfer.downloadMulti(["peer-a", "peer-b"], "report.pdf");
  await api.transfer.cancel("task-id");
  await api.transfer.list();
  await api.transfer.listResumable(false);
  await api.transfer.listResumable(true);
  await api.transfer.resume("task-id", ["peer-a"]);
  await api.uploadTransfers.list();
  await api.uploadTransfers.cancel("transfer-id", "peer-id");
  await api.internet.openSharedFile("report.pdf");
  await api.internet.getResumeOffset({ transferId: "transfer-id", fileName: "report.pdf", size: 4, sha256: "a".repeat(64) });
  assert.deepEqual([...await api.internet.readSharedFileChunk({ handleId: "source-handle", offset: 0, length: 4 })], [1, 2, 3, 255]);
  await api.internet.closeSharedFile("source-handle");
  await api.internet.beginReceive({ transferId: "transfer-id", fileName: "report.pdf", size: 4, sha256: "a".repeat(64) });
  await api.internet.writeReceivedChunk({ handleId: "receive-handle", offset: 0, chunk: new Uint8Array([0, 1, 127, 255]) });
  await api.internet.completeReceive({ handleId: "receive-handle", sha256: "a".repeat(64) });
  await api.internet.abortReceive("receive-handle");
  await api.internet.suspendReceive("receive-handle");

  assert.deepEqual(runtime.calls.map((call) => call.command), [
    "backend_get_status",
    "peer_start", "peer_stop", "peer_get_status", "peer_list", "peer_discovered_list",
    "peer_connect", "peer_disconnect", "peer_get_device_name", "peer_set_device_name",
    "share_set_directory", "share_get_directory", "share_list_local_files",
    "files_list_remote", "files_search",
    "security_get_status", "security_revoke_peer", "security_forget_peer", "security_restore_peer",
    "transfer_download", "transfer_download_multi", "transfer_cancel", "transfer_list",
    "transfer_list_resumable", "download_directories_list", "transfer_list_resumable", "transfer_resume",
    "upload_transfer_list", "upload_transfer_cancel",
    "internet_open_shared_file", "internet_get_resume_offset", "internet_read_shared_file_chunk",
    "internet_close_shared_file", "internet_begin_receive", "internet_write_received_chunk",
    "internet_complete_receive", "internet_abort_receive", "internet_suspend_receive",
  ]);

  const call = (command) => runtime.calls.find((entry) => entry.command === command);
  assert.deepEqual(call("share_set_directory").args, { path: "/tmp/shared" });
  assert.deepEqual(call("transfer_download").args, { peerId: "peer-id", fileName: "report.pdf", destinationDir: "/tmp/downloads" });
  assert.deepEqual(call("transfer_download_multi").args, { peerIds: ["peer-a", "peer-b"], fileName: "report.pdf", destinationDir: "/tmp/multi" });
  const resumableCalls = runtime.calls.filter((entry) => entry.command === "transfer_list_resumable");
  assert.deepEqual(resumableCalls[0].args, { directory: undefined });
  assert.deepEqual(resumableCalls[1].args, { directory: "/tmp/partials" });
  assert.deepEqual(call("transfer_resume").args, { taskId: "task-id", peerIds: ["peer-a"], directory: "/tmp/resume" });
  assert.equal(call("internet_write_received_chunk").args.chunkBase64, Buffer.from([0, 1, 127, 255]).toString("base64"));
  assert.equal(runtime.openOptions.length, 5);
  assert.equal(runtime.saveOptions.length, 1);
});

test("cancelled native dialogs do not invoke filesystem commands", async (t) => {
  const runtime = installRuntime({ openResults: [null, null], saveResult: null });
  t.after(() => { delete globalThis.window; });

  const api = createTauriBridge();
  assert.equal(await api.share.chooseAndSetDirectory(), null);
  assert.equal(await api.transfer.download("peer-id", "file.bin"), null);
  assert.equal(await api.internet.beginReceive({
    transferId: "transfer-id", fileName: "file.bin", size: 1, sha256: "a".repeat(64),
  }), null);
  assert.deepEqual(runtime.calls, []);
});

test("event forwarding preserves payloads and invokes Tauri cleanup", async (t) => {
  const runtime = installRuntime();
  t.after(() => { delete globalThis.window; });

  const api = createTauriBridge();
  const received = [];
  const unsubscribe = api.onEvent((event) => received.push(event));
  await Promise.resolve();
  const payload = { event: "peerDiscoveryChanged", data: { peers: [] } };
  runtime.emit(payload);
  assert.deepEqual(received, [payload]);
  unsubscribe();
  await Promise.resolve();
  assert.equal(runtime.unlistenCount, 1);
});

test("unsubscribe before Tauri resolves the listener still cleans it up", async (t) => {
  let resolveListen;
  let unlistenCount = 0;
  globalThis.window = {
    __TAURI__: {
      core: { invoke: async () => undefined },
      dialog: { open: async () => null, save: async () => null },
      event: {
        listen: () => new Promise((resolve) => { resolveListen = resolve; }),
      },
    },
  };
  t.after(() => { delete globalThis.window; });

  const api = createTauriBridge();
  const unsubscribe = api.onEvent(() => {});
  unsubscribe();
  resolveListen(() => { unlistenCount += 1; });
  await Promise.resolve();
  assert.equal(unlistenCount, 1);
});


test("Tauri bridge commands are implemented and registered by the Rust runtime", async () => {
  const [bridgeSource, rustSource] = await Promise.all([
    import("node:fs/promises").then(({ readFile }) =>
      readFile(new URL("../src/renderer/tauriBridge.ts", import.meta.url), "utf8")),
    import("node:fs/promises").then(({ readFile }) =>
      readFile(new URL("../src-tauri/src/main.rs", import.meta.url), "utf8")),
  ]);

  const bridgeCommands = new Set(
    [...bridgeSource.matchAll(/\binvoke(?:<[^>]+>)?\(\s*"([a-z][a-z0-9_]*)"/g)]
      .map((match) => match[1]),
  );
  const handler = rustSource.match(/tauri::generate_handler!\s*\[([\s\S]*?)\]/);
  assert.ok(handler, "Rust runtime must register its Tauri command handler");

  const registeredCommands = new Set(
    [...handler[1].matchAll(/\b([a-z][a-z0-9_]*)\b/g)].map((match) => match[1]),
  );
  const commandImplementations = new Set(
    [...rustSource.matchAll(/#\[tauri::command(?:\([^\]]*\))?\]\s*(?:async\s+)?fn\s+([a-z][a-z0-9_]*)/g)]
      .map((match) => match[1]),
  );

  const missingRegistration = [...bridgeCommands].filter((command) => !registeredCommands.has(command));
  const missingImplementation = [...bridgeCommands].filter((command) => !commandImplementations.has(command));

  assert.deepEqual(missingRegistration, [], "every bridge invocation must be registered in generate_handler!");
  assert.deepEqual(missingImplementation, [], "every bridge invocation must have a #[tauri::command] Rust implementation");
  assert.equal(bridgeCommands.size, 37, "update the parity audit when the public bridge contract changes");
});


test("resuming a discovered download reuses its remembered destination directory", async (t) => {
  const calls = [];
  let dialogOpenCount = 0;
  globalThis.window = {
    __TAURI__: {
      core: {
        invoke: async (command, args) => {
          calls.push({ command, args });
          if (command === "download_directories_list") return ["/tmp/remembered-downloads"];
          if (command === "transfer_list_resumable") {
            return [{
              taskId: "resume-task",
              fileName: "archive.zip",
              targetFileName: "archive.zip",
              totalBytes: 100,
              receivedBytes: 50,
              totalChunks: 2,
              completedChunks: 1,
              destinationDir: "/tmp/remembered-downloads",
            }];
          }
          if (command === "transfer_resume") {
            return { taskId: "resume-task", targetFileName: "archive.zip", status: "QUEUED" };
          }
          return undefined;
        },
      },
      dialog: {
        open: async () => { dialogOpenCount += 1; return "/tmp/unexpected"; },
        save: async () => null,
      },
      event: { listen: async () => () => {} },
    },
  };
  t.after(() => { delete globalThis.window; });

  const api = createTauriBridge();
  const resumable = await api.transfer.listResumable(true);
  assert.equal(resumable[0].destinationDir, "/tmp/remembered-downloads");

  await api.transfer.resume("resume-task", ["peer-a"]);
  const resumeCall = calls.find((call) => call.command === "transfer_resume");
  assert.deepEqual(resumeCall.args, {
    taskId: "resume-task",
    peerIds: ["peer-a"],
    directory: "/tmp/remembered-downloads",
  });
  assert.equal(dialogOpenCount, 0);
});


test("resumable scan prompts by default only when no saved destination exists", async (t) => {
  let dialogOpenCount = 0;
  const calls = [];
  globalThis.window = {
    __TAURI__: {
      core: {
        invoke: async (command, args) => {
          calls.push({ command, args });
          if (command === "download_directories_list") return [];
          if (command === "transfer_list_resumable") return [];
          return undefined;
        },
      },
      dialog: {
        open: async () => { dialogOpenCount += 1; return "/tmp/new-downloads"; },
        save: async () => null,
      },
      event: { listen: async () => () => {} },
    },
  };
  t.after(() => { delete globalThis.window; });

  const api = createTauriBridge();
  assert.deepEqual(await api.transfer.listResumable(), []);
  assert.equal(dialogOpenCount, 1);
  assert.deepEqual(calls.map((call) => call.command), [
    "download_directories_list",
    "transfer_list_resumable",
  ]);
  assert.deepEqual(calls[1].args, { directory: "/tmp/new-downloads" });
});
