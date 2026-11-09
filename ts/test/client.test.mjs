import assert from 'node:assert/strict';
import { once } from 'node:events';
import test from 'node:test';
import { BackendError, Client } from '../dist/index.js';
import { Daemon, code, deferred, emptyBackend, harness, refA, refB, tick } from './helpers.mjs';

const options = { timeout: 5000 };

test('constructor validates local roots and secrets without dialing', () => {
  for (const syncURL of ['http://localhost:3002', 'http://192.168.1.2:3002', 'https://127.0.0.1',
    'http://[::1]:3002', 'http://[::ffff:127.0.0.1]:3002', 'http://[fc00::1]:3002', 'http://169.254.1.2']) {
    assert.doesNotThrow(() => new Client({ syncURL, brokerSecret: 'secret', backend: emptyBackend() }));
  }
  for (const syncURL of ['https://public.example', 'http://8.8.8.8', 'http://0.0.0.0', 'http://[::]',
    'http://127.0.0.1:0', 'http://user:secret@localhost', 'http://localhost/path', 'http://localhost?',
    'http://localhost#', 'http://localhost/../', 'http://localhost/%2f', 'http://127.1', 'http://localhost:',
    'http://[::ffff:8.8.8.8]', 'http://[2001:db8::1]', 'http://[localhost]', 'http://[127.0.0.1]', 'ws://localhost', 'http://localhost\n']) {
    assert.throws(() => new Client({ syncURL, brokerSecret: 'secret', backend: emptyBackend() }), syncURL);
  }
  for (const brokerSecret of ['', 'bad secret', 'bad\tsecret', 'secret\n', 'secret\r', '\x7f', '界']) {
    assert.throws(() => new Client({ syncURL: 'http://localhost', brokerSecret, backend: emptyBackend() }));
  }
});

test('catalogue, authorization and hints share independent ID sequences', options, async (t) => {
  const backend = {
    listManagedSpaces: () => [refB, refA],
    authorize: async (request, respond) => {
      assert.equal(request.space, refA);
      assert.deepEqual(request.excludeGrantIds, ['old']);
      await respond({ delegationToken: 'fresh-proof', grantId: 'current', clientAttestation: 'fresh-attestation' });
    },
  };
  const { client, daemon, upgrades } = await harness(t, backend);
  assert.equal(upgrades[0].authorization, 'Bearer test-secret');
  assert.equal(upgrades[0]['sec-websocket-protocol'], 'spacesync.app.v1');
  const list = daemon.request('listManagedSpaces', { limit: 1 });
  await client.notifySpaceAvailable(refA);
  assert.equal(daemon.hints[0].id, '1');
  const first = await list;
  assert.equal(first.id, '1');
  assert.deepEqual(first.result.spaces, [refA]);
  const last = await daemon.request('listManagedSpaces', { cursor: first.result.cursor });
  assert.deepEqual(last.result.spaces, [refB]);
  assert.equal(last.result.revision, first.result.revision);
  assert.equal(last.result.cursor, undefined);
  const auth = await daemon.request('getAuthorization', { space: refA, excludeGrantIds: ['old'] });
  assert.deepEqual(auth.result, { space: refA, delegationToken: 'fresh-proof', grantId: 'current', clientAttestation: 'fresh-attestation' });
});

test('out-of-order handlers and bigint IDs do not block the reader', options, async (t) => {
  const authorization = deferred();
  const { daemon } = await harness(t, {
    listManagedSpaces: () => [refA],
    authorize: async (_request, respond) => { await authorization.promise; await respond({ delegationToken: 'proof', grantId: 'g' }); },
  });
  const auth = daemon.request('getAuthorization', { space: refA }, '9007199254740993');
  const list = await daemon.request('listManagedSpaces', {}, '18446744073709551615');
  assert.deepEqual(list.result.spaces, [refA]);
  authorization.resolve();
  assert.equal((await auth).id, '9007199254740993');
});

test('backend failures are sanitized and exclusions are enforced', options, async (t) => {
  let behavior = async () => { throw new Error('secret OAuth session and private key'); };
  const { daemon } = await harness(t, { listManagedSpaces: () => [], authorize: (...args) => behavior(...args) });
  assert.equal((await daemon.request('getAuthorization', { space: refA })).error, 'InternalServerError');
  for (const refusal of ['NoEligibleGrant', 'SpaceNotManaged', 'InsufficientScope', 'Unavailable']) {
    behavior = () => { throw new BackendError(refusal); };
    assert.equal((await daemon.request('getAuthorization', { space: refA })).error, refusal);
  }
  behavior = async (_request, respond) => respond({ delegationToken: 'proof', grantId: 'excluded' });
  assert.equal((await daemon.request('getAuthorization', { space: refA, excludeGrantIds: ['excluded'] })).error, 'NoEligibleGrant');
  behavior = async (_request, respond) => {
    try { await respond({ delegationToken: 'proof', grantId: 'excluded' }); }
    catch { throw new BackendError('SpaceNotManaged'); }
  };
  assert.equal((await daemon.request('getAuthorization', { space: refA, excludeGrantIds: ['excluded'] })).error, 'SpaceNotManaged');
  assert.equal((await daemon.request('unknown', {})).error, 'MethodNotFound');
});

test('authorization validates UTF-8 byte limits, code-point limits, and callback lifetime', options, async (t) => {
  let value = { delegationToken: 'x'.repeat(8193), grantId: 'g' };
  let saved;
  const { daemon } = await harness(t, { listManagedSpaces: () => [], authorize: async (_req, respond) => { saved = respond; await respond(value); } });
  assert.equal((await daemon.request('getAuthorization', { space: refA })).error, 'Unavailable');
  value = { delegationToken: 'proof', grantId: '😀'.repeat(256) };
  assert.equal((await daemon.request('getAuthorization', { space: refA })).result.grantId, value.grantId);
  await assert.rejects(saved(value), /no longer available/);
  value = { delegationToken: 'proof', grantId: '😀'.repeat(257) };
  assert.equal((await daemon.request('getAuthorization', { space: refA })).error, 'InternalServerError');
  value = { delegationToken: 'proof', grantId: 'g', clientAttestation: '界'.repeat(2731) };
  assert.equal((await daemon.request('getAuthorization', { space: refA })).error, 'InternalServerError');
  for (const params of [{ space: refA, excludeGrantIds: null }, { space: refA, excludeGrantIds: [null] },
    { space: refA, excludeGrantIds: Array(9).fill('g') }, { space: refA, extra: true }, { space: `${refA}\n` }, { space: 'at://handle.example/space/com.example.board/a' }]) {
    assert.equal((await daemon.request('getAuthorization', params)).error, 'InvalidRequest');
  }
});

test('reconnect retires hints and cursors, and run rejects concurrent loops', options, async (t) => {
  const { client, daemon, wss, stop, running } = await harness(t, { ...emptyBackend(), listManagedSpaces: () => [refA, refB] });
  await assert.rejects(client.run(stop.signal), /already running/);
  const first = await daemon.request('listManagedSpaces', { limit: 1 });
  const hintStarted = deferred();
  daemon.onHint = () => hintStarted.resolve();
  const hint = client.notifySpaceAvailable(refA);
  const rejectedHint = assert.rejects(hint, code('Unavailable'));
  await hintStarted.promise;
  const connected = once(wss, 'connection');
  daemon.socket.terminate();
  await rejectedHint;
  const [socket] = await connected;
  const next = new Daemon(socket);
  await tick();
  assert.equal((await next.request('listManagedSpaces', { cursor: first.result.cursor })).error, 'InvalidRequest');
  assert.deepEqual((await next.request('listManagedSpaces')).result.spaces, [refA, refB]);
  assert.equal(next.hints.length, 0);
  stop.abort();
  await running;
  await assert.rejects(client.notifySpaceAvailable(refA), code('Unavailable'));
});

test('a shorter hint deadline retires its reply without disconnecting', options, async (t) => {
  const { client, daemon } = await harness(t);
  const received = deferred();
  daemon.onHint = (message) => received.resolve(message);
  const abort = new AbortController();
  const hint = client.notifySpaceAvailable(refA, abort.signal);
  const rejected = assert.rejects(hint, /short deadline/);
  const message = await received.promise;
  abort.abort(new Error('short deadline'));
  await rejected;
  daemon.socket.send(JSON.stringify({ id: message.id, result: {} }));
  assert.deepEqual((await daemon.request('listManagedSpaces')).result.spaces, []);
});
