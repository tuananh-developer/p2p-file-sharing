import test from "node:test";
import assert from "node:assert/strict";

import {
  TransferRateTracker,
  formatTransferEta,
  formatTransferSpeed,
} from "../src/renderer/transferMetrics.ts";

test("measures throughput and estimates remaining time", () => {
  const tracker = new TransferRateTracker();
  assert.deepEqual(
    tracker.update("download:1", 0, 10_000_000, "TRANSFERRING", 1_000),
    { bytesPerSecond: null, remainingSeconds: null },
  );
  const estimate = tracker.update("download:1", 2_000_000, 10_000_000, "TRANSFERRING", 2_000);
  assert.equal(estimate.bytesPerSecond, 2_000_000);
  assert.equal(estimate.remainingSeconds, 4);
});

test("smooths short-term throughput changes", () => {
  const tracker = new TransferRateTracker();
  tracker.update("upload:1", 0, 20_000_000, "TRANSFERRING", 0);
  assert.equal(
    tracker.update("upload:1", 1_000_000, 20_000_000, "TRANSFERRING", 1_000).bytesPerSecond,
    1_000_000,
  );
  const smoothed = tracker.update("upload:1", 3_000_000, 20_000_000, "TRANSFERRING", 2_000);
  assert.equal(smoothed.bytesPerSecond, 1_300_000);
});

test("hides speed during reconnect and re-measures after recovery", () => {
  const tracker = new TransferRateTracker();
  tracker.update("internet:1", 0, 8_000_000, "TRANSFERRING", 0);
  tracker.update("internet:1", 1_000_000, 8_000_000, "TRANSFERRING", 1_000);
  assert.deepEqual(
    tracker.update("internet:1", 1_000_000, 8_000_000, "RECONNECTING", 1_100),
    { bytesPerSecond: null, remainingSeconds: null },
  );
  assert.deepEqual(
    tracker.update("internet:1", 1_000_000, 8_000_000, "TRANSFERRING", 10_000),
    { bytesPerSecond: null, remainingSeconds: null },
  );
  const estimate = tracker.update("internet:1", 2_000_000, 8_000_000, "TRANSFERRING", 11_000);
  assert.equal(estimate.bytesPerSecond, 1_000_000);
  assert.equal(estimate.remainingSeconds, 6);
});

test("resets when a resumed transfer moves backwards to the receiver checkpoint", () => {
  const tracker = new TransferRateTracker();
  tracker.update("download:2", 0, 8_000_000, "TRANSFERRING", 0);
  tracker.update("download:2", 2_000_000, 8_000_000, "TRANSFERRING", 1_000);
  const reset = tracker.update("download:2", 1_800_000, 8_000_000, "TRANSFERRING", 1_200);
  assert.deepEqual(reset, { bytesPerSecond: null, remainingSeconds: null });
  assert.equal(
    tracker.update("download:2", 2_800_000, 8_000_000, "TRANSFERRING", 2_200).bytesPerSecond,
    1_000_000,
  );
});

test("formats rates and time estimates", () => {
  assert.equal(formatTransferSpeed(1_572_864), "1.5 MB/s");
  assert.equal(formatTransferSpeed(null), "Calculating speed…");
  assert.equal(formatTransferEta(59), "59s remaining");
  assert.equal(formatTransferEta(125), "2m 5s remaining");
  assert.equal(formatTransferEta(null), "Estimating time remaining…");
});
