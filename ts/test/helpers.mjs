import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { once } from 'node:events';
import { WebSocketServer } from 'ws';
import { BackendError, Client, protocol } from '../dist/index.js';

export const refA = 'at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/space/com.example.board/a';
export const refB = 'at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/space/com.example.board/b';
export const refC = 'at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/space/com.example.board/c';
export const emptyBackend = () => ({
  listManagedSpaces: () => [],
  authorize: () => { throw new BackendError('NoEligibleGrant'); },
});
export const deferred = () => Promise.withResolvers();
export const tick = () => new Promise((resolve) => setImmediate(resolve));
export const code = (expected) => (error) => error?.code === expected;

export class Daemon {
  nextID = 0n;
  pending = new Map();
  messages = [];
  hints = [];
  onHint;
  constructor(socket) {
    this.socket = socket;
    socket.on('message', (data) => {
      const message = JSON.parse(data.toString());
      this.messages.push(message);
      if (message.method) {
        this.hints.push(message);
        if (this.onHint) this.onHint(message);
        else socket.send(JSON.stringify({ id: message.id, result: {} }));
      } else {
        this.pending.get(message.id)?.resolve(message);
        this.pending.delete(message.id);
      }
    });
    socket.on('close', () => {
      for (const pending of this.pending.values()) pending.reject(new Error('connection closed'));
      this.pending.clear();
    });
  }
  request(method, params = {}, id = String(++this.nextID)) {
    const promise = deferred();
    this.pending.set(id, promise);
    this.socket.send(JSON.stringify({ id, method, params }));
    return promise.promise;
  }
}

export async function harness(t, backend = emptyBackend()) {
  const server = createServer();
  const upgrades = [];
  const sockets = new Set();
  const wss = new WebSocketServer({
    server, path: protocol.path,
    verifyClient: ({ req }) => {
      upgrades.push(req.headers);
      return req.headers.authorization === 'Bearer test-secret';
    },
    handleProtocols: (protocols) => protocols.has(protocol.subprotocol) ? protocol.subprotocol : false,
  });
  wss.on('connection', (socket) => {
    sockets.add(socket);
    socket.once('close', () => sockets.delete(socket));
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const root = `http://127.0.0.1:${server.address().port}`;
  const client = new Client({ syncURL: root, brokerSecret: 'test-secret', backend });
  const stop = new AbortController();
  const connected = once(wss, 'connection');
  const running = client.run(stop.signal);
  t.after(async () => {
    stop.abort();
    await running;
    for (const socket of sockets) socket.terminate();
    await new Promise((resolve) => wss.close(resolve));
    await new Promise((resolve) => server.close(resolve));
  });
  const [socket] = await connected;
  // The server can finish its handshake before the client receives it.
  const readyBy = Date.now() + 1000;
  while (!client.peer && Date.now() < readyBy) await tick();
  assert.ok(client.peer, 'client did not finish its handshake');
  assert.equal(upgrades[0].origin, undefined);
  return { client, daemon: new Daemon(socket), wss, upgrades, stop, running, root };
}
