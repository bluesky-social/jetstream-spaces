import assert from 'node:assert/strict';
import { EventEmitter, once } from 'node:events';
import test from 'node:test';
import { Client, protocol } from '../dist/index.js';
import { Peer } from '../dist/peer.js';
import { parseEnvelope } from '../dist/protocol.js';
import { code, deferred, harness, refA, tick } from './helpers.mjs';

class Socket extends EventEmitter {
  readyState = 1;
  sends = [];
  events = [];
  send(data, _options, callback) { this.sends.push({ message: JSON.parse(data), callback }); }
  ping(data, _mask, callback) { this.events.push('ping'); this.emit('pong', data); callback(); }
  terminate() {
    if (this.readyState === 3) return;
    this.events.push('terminate'); this.readyState = 3; this.emit('close');
  }
  close(code) { this.events.push(code); this.terminate(); }
  request(id, method = 'listManagedSpaces', params = {}) {
    this.emit('message', Buffer.from(JSON.stringify({ id, method, params })), false);
  }
}

test('authorization holds its policy guard until the send callback completes', async (t) => {
  const socket = new Socket();
  let guarded = false;
  const client = new Client({ syncURL: 'http://localhost', brokerSecret: 'secret', backend: {
    listManagedSpaces: () => [],
    authorize: async (_request, respond) => {
      guarded = true;
      try { await respond({ delegationToken: 'fresh-proof', grantId: 'consent' }); }
      finally { guarded = false; socket.events.push('guard released'); }
    },
  } });
  const peer = new Peer(socket, (...args) => client.handle(...args));
  t.after(async () => { peer.close(); await peer.done; });
  socket.request('1', 'getAuthorization', { space: refA });
  await tick();
  assert.equal(guarded, true);
  assert.equal(socket.sends.length, 1);
  assert.equal(socket.sends[0].message.result.grantId, 'consent');
  socket.sends[0].callback();
  await tick();
  assert.equal(guarded, false);
});

test('expiration terminates an unfinished write before the policy guard releases', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const socket = new Socket();
  const peer = new Peer(socket, async (_method, _params, respond) => {
    try { await respond({ proof: 'fresh' }); }
    finally { socket.events.push('guard released'); }
  });
  socket.request('1');
  await Promise.resolve();
  assert.equal(socket.sends.length, 1);
  t.mock.timers.tick(protocol.requestTimeoutMs);
  await peer.done;
  assert.deepEqual(socket.events, ['terminate', 'guard released']);
});

test('incoming and outgoing work are bounded independently', async (t) => {
  const socket = new Socket();
  const peer = new Peer(socket, async (_method, _params, _respond, signal) => {
    await new Promise((resolve) => signal.addEventListener('abort', resolve, { once: true }));
  });
  t.after(async () => { peer.close(); await peer.done; });
  for (let id = 1; id <= 257; id++) socket.request(String(id));
  assert.equal(socket.sends[0].message.error, 'Unavailable');
  assert.equal(socket.sends[0].message.id, '257');
  socket.sends[0].callback();
  const calls = Array.from({ length: 256 }, () => peer.call('notifySpaceAvailable', { space: refA }));
  // Attach rejection handlers before closing, so cancellation is observed.
  const results = Promise.allSettled(calls);
  await assert.rejects(peer.call('notifySpaceAvailable', { space: refA }), code('Unavailable'));
  assert.equal(socket.sends[1].message.id, '1');
  assert.equal(socket.sends.at(-1).message.id, '256');
  peer.close();
  assert.ok((await results).every((result) => result.status === 'rejected'));
});

test('heartbeat uses control frames and closes on a missing pong', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout', 'setInterval'] });
  const socket = new Socket();
  const peer = new Peer(socket, async () => {});
  t.mock.timers.tick(protocol.pingIntervalMs);
  assert.deepEqual(socket.events, ['ping']);
  assert.equal(peer.closed, false);
  socket.ping = () => socket.events.push('unanswered ping');
  t.mock.timers.tick(protocol.pingIntervalMs);
  t.mock.timers.tick(protocol.pongTimeoutMs);
  await peer.done;
  assert.equal(peer.closed, true);
});

test('write saturation rejects calls without consuming an unsent ID or closing the socket', async (t) => {
  const socket = new Socket();
  const peer = new Peer(socket, async () => {});
  t.after(async () => { peer.close(); await peer.done; });
  for (let id = 1; id <= 2 * protocol.maxOperations; id++) {
    const call = peer.call('notifySpaceAvailable', { space: refA });
    // A reply can be read before the send callback runs locally.
    socket.emit('message', Buffer.from(JSON.stringify({ id: String(id), result: {} })), false);
    await call;
  }
  await assert.rejects(peer.call('notifySpaceAvailable', { space: refA }), code('Unavailable'));
  assert.equal(peer.closed, false);
  socket.sends[0].callback();
  const call = peer.call('notifySpaceAvailable', { space: refA });
  assert.equal(socket.sends.at(-1).message.id, '513');
  socket.emit('message', Buffer.from('{"id":"513","result":{}}'), false);
  await call;
});

test('wire parser rejects invalid envelopes without rounding uint64 IDs', () => {
  assert.equal(parseEnvelope('{"id":"18446744073709551615","result":{}}').id, 18446744073709551615n);
  for (const raw of ['[]', '{}', '{"id":1,"result":{}}', '{"id":"01","result":{}}', '{"id":"1\\n","result":{}}',
    '{"id":"18446744073709551616","result":{}}', '{"id":"1","id":"2","result":{}}',
    '{"id":"1","result":{},"params":{}}', '{"id":"1","error":"Private details"}',
    '{"id":"1","result":null}', '{"id":"1","result":{},}', '{"id":"1","result":{}} {}',
    '{/* comment */"id":"1","result":{}}', '{"id":"1","method":"listManagedSpaces"}']) {
    assert.throws(() => parseEnvelope(raw), raw);
  }
});

test('duplicate method parameters return InvalidRequest; malformed envelopes close the connection', { timeout: 5000 }, async (t) => {
  const { daemon } = await harness(t);
  const reply = once(daemon.socket, 'message');
  daemon.socket.send('{"id":"1","method":"getAuthorization","params":{"space":"bad","space":"also bad"}}');
  assert.equal(JSON.parse((await reply)[0].toString()).error, 'InvalidRequest');
  const closed = once(daemon.socket, 'close');
  daemon.socket.send('{"id":"1","id":"2","method":"listManagedSpaces","params":{}}');
  assert.equal((await closed)[0], 1002);
});

test('binary, oversized, reused, and unsent messages close with protocol status codes', { timeout: 10000 }, async (t) => {
  for (const [name, send, status] of [
    ['binary', (socket) => socket.send(Buffer.from('{}')), 1003],
    ['oversized', (socket) => socket.send('x'.repeat(protocol.maxMessageBytes + 1)), 1009],
    ['reused ID', (socket) => { socket.send('{"id":"1","method":"unknown","params":{}}'); socket.send('{"id":"1","method":"unknown","params":{}}'); }, 1002],
    ['unsent response', (socket) => socket.send('{"id":"1","result":{}}'), 1002],
  ]) {
    await t.test(name, async (t) => {
      const { daemon } = await harness(t);
      const closed = once(daemon.socket, 'close');
      send(daemon.socket);
      assert.equal((await closed)[0], status);
    });
  }
});
