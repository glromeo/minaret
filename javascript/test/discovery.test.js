import assert from "node:assert/strict";
import { createServer } from "node:net";
import { test } from "node:test";
import { discover, pipePath } from "../src/discovery/broker-discovery.js";

/**
 * Discovery against a stand-in publisher that serves exactly what the Broker does: {"port":N}, then
 * end of stream. The path is the contract; the Broker's own e2e DiscoveryTest pins the other side.
 */
test("discover reads the port published on the realm's path", async () => {
    const realm = `TEST${crypto.randomUUID()}`;
    const server = createServer(socket => socket.end('{"port":5443}'));
    await new Promise(resolve => server.listen(pipePath(realm), resolve));
    try {
        assert.deepEqual(await discover(realm), { port: 5443 });
        assert.deepEqual(await discover(realm), { port: 5443 }, "one client after another");
    } finally {
        await new Promise(resolve => server.close(resolve));
    }
});

test("discover fails, naming the realm, when nothing publishes", async () => {
    await assert.rejects(discover(`NO_SUCH_REALM_${crypto.randomUUID()}`), /NO_SUCH_REALM_/);
});

test("the path is a named pipe on Windows and a /tmp socket elsewhere", () => {
    const expected = process.platform === "win32"
        ? "\\\\.\\pipe\\MessageBus.Broker.ConnectionInfo.RED"
        : "/tmp/MessageBus.Broker.ConnectionInfo.RED";
    assert.equal(pipePath("Red"), expected);
});
