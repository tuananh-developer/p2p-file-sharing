import test from "node:test";
import assert from "node:assert/strict";

import {
  classifyChunkDelivery,
  classifyCumulativeAck,
} from "../src/renderer/internetPeer.ts";

test("accepts a chunk exactly at the receiver offset", () => {
  assert.equal(classifyChunkDelivery(48_000, 48_000, 48_000), "NEXT");
});

test("recognizes a complete duplicate chunk already written", () => {
  assert.equal(classifyChunkDelivery(96_000, 48_000, 48_000), "DUPLICATE");
});

test("requests resynchronization for a gap or partial overlap", () => {
  assert.equal(classifyChunkDelivery(96_000, 144_000, 48_000), "RESYNC");
  assert.equal(classifyChunkDelivery(96_000, 72_000, 48_000), "RESYNC");
});

test("rejects invalid chunk ranges", () => {
  assert.equal(classifyChunkDelivery(0, -1, 48_000), "INVALID");
  assert.equal(classifyChunkDelivery(0, 0, 0), "INVALID");
  assert.equal(classifyChunkDelivery(Number.MAX_SAFE_INTEGER, Number.MAX_SAFE_INTEGER, 1), "INVALID");
});

test("advances only a new cumulative acknowledgement within the send window", () => {
  assert.equal(classifyCumulativeAck(48_000, 96_000, 96_000), "ADVANCE");
});

test("ignores duplicate or delayed acknowledgements after resume", () => {
  assert.equal(classifyCumulativeAck(96_000, 144_000, 48_000), "STALE");
  assert.equal(classifyCumulativeAck(96_000, 96_000, 96_000), "STALE");
});

test("ignores acknowledgements that exceed the current send window", () => {
  assert.equal(classifyCumulativeAck(48_000, 96_000, 144_000), "FUTURE");
});

test("rejects malformed cumulative acknowledgements", () => {
  assert.equal(classifyCumulativeAck(0, 0, -1), "INVALID");
});
