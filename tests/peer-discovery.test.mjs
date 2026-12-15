import assert from "node:assert/strict";
import { createSocket } from "node:dgram";
import { test } from "node:test";
import { PeerDiscoveryService } from "../dist/electron/PeerDiscoveryService.js";

const DISCOVERY_PORT = 37_612;
const LOCAL_PEER_ID = "11111111-1111-4111-8111-111111111111";
const REMOTE_PEER_ID = "22222222-2222-4222-8222-222222222222";

function send(socket, message) {
  const packet = Buffer.from(JSON.stringify(message), "utf8");
  return new Promise((resolve, reject) => {
    socket.send(packet, DISCOVERY_PORT, "127.0.0.1", (error) => {
      if (error) reject(error);
      else resolve();
    });
  });
}

test("discovers valid LAN announcements, ignores self announcements and trusts the UDP source address", async (context) => {
  let resolveDiscovered;
  const discovered = new Promise((resolve) => {
    resolveDiscovered = resolve;
  });
  const service = new PeerDiscoveryService((event, data) => {
    if (event === "peerDiscoveryChanged" &&
        Array.isArray(data.peers) &&
        data.peers.some((peer) => peer.peerId === REMOTE_PEER_ID)) {
      resolveDiscovered(data.peers.find((peer) => peer.peerId === REMOTE_PEER_ID));
    }
  });
  const sender = createSocket("udp4");

  context.after(async () => {
    try {
      sender.close();
    } catch {
      // The socket may already be closed after a failed test.
    }
    await service.stop();
  });

  await service.start({
    peerId: LOCAL_PEER_ID,
    deviceName: "Local test device",
    port: 37_611,
  });

  await new Promise((resolve, reject) => {
    sender.once("error", reject);
    sender.bind(0, "127.0.0.1", resolve);
  });

  await send(sender, {
    protocol: "p2p-file-sharing",
    version: 1,
    type: "announce",
    peerId: LOCAL_PEER_ID,
    deviceName: "Self",
    port: 37_611,
  });
  await new Promise((resolve) => setTimeout(resolve, 50));
  assert.deepEqual(service.list(), []);

  await send(sender, {
    protocol: "p2p-file-sharing",
    version: 1,
    type: "announce",
    peerId: REMOTE_PEER_ID,
    deviceName: "Remote test device",
    host: "203.0.113.50",
    port: 37_611,
  });

  const peer = await Promise.race([
    discovered,
    new Promise((_, reject) =>
      setTimeout(() => reject(new Error("Timed out waiting for the UDP discovery announcement.")), 2_000),
    ),
  ]);

  assert.equal(peer.peerId, REMOTE_PEER_ID);
  assert.equal(peer.deviceName, "Remote test device");
  assert.equal(peer.host, "127.0.0.1");
  assert.equal(peer.port, 37_611);
  assert.equal(service.list().length, 1);
});
