import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createInterface } from 'node:readline';
import { promisify } from 'node:util';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { Client } from '../dist/index.js';
import { refA, refB } from './helpers.mjs';

test('TypeScript appclient interoperates with the Go appwire peer', { timeout: 30000 }, async (t) => {
  const temporary = await mkdtemp(join(tmpdir(), 'spacesync-ts-interop-'));
  t.after(() => rm(temporary, { recursive: true, force: true }));
  const binary = join(temporary, 'daemon');
  await promisify(execFile)('go', ['build', '-o', binary, './testdata/daemon.go'], { cwd: fileURLToPath(new URL('..', import.meta.url)) });
  const daemon = spawn(binary, { stdio: ['ignore', 'pipe', 'pipe'] });
  let diagnostics = '';
  daemon.stderr.setEncoding('utf8').on('data', (chunk) => { diagnostics += chunk; });
  t.after(async () => {
    if (daemon.exitCode === null) { daemon.kill('SIGTERM'); await once(daemon, 'exit'); }
    assert.equal(diagnostics, '');
  });
  const lines = createInterface({ input: daemon.stdout });
  const messages = lines[Symbol.asyncIterator]();
  const next = async (kind) => {
    const line = await messages.next();
    assert.equal(line.done, false, 'Go daemon exited unexpectedly');
    const message = JSON.parse(line.value);
    assert.equal(message.kind, kind, JSON.stringify(message));
    return message;
  };
  const { root } = await next('listening');
  let serial = 0;
  const client = new Client({ syncURL: root, brokerSecret: 'interop-secret', backend: {
    listManagedSpaces: () => [refB, refA],
    authorize: async (request, respond) => {
      assert.deepEqual(request.excludeGrantIds, ['old']);
      await respond({ delegationToken: `fresh-${++serial}`, grantId: 'current', clientAttestation: `attestation-${serial}` });
    },
  } });
  const stop = new AbortController();
  const running = client.run(stop.signal);
  t.after(async () => { stop.abort(); await running; });
  const ready = await next('ready');
  assert.deepEqual(ready.first.spaces, [refA]);
  assert.deepEqual(ready.last.spaces, [refB]);
  assert.equal(ready.first.revision, ready.last.revision);
  assert.equal(ready.last.cursor, undefined);
  assert.deepEqual(ready.proofs.map((value) => value.delegationToken), ['fresh-1', 'fresh-2']);
  await client.notifySpaceAvailable(refA);
  assert.equal((await next('hint')).space, refA);
});
