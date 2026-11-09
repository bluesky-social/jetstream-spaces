import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import test from 'node:test';
import { CataloguePages } from '../dist/catalogue.js';
import { code, deferred, refA, refB, refC } from './helpers.mjs';

async function page(catalogue, params = {}, respond) {
  let result;
  await catalogue.handle(JSON.stringify(params), respond ?? (async (value) => { result = value; }), new AbortController().signal);
  return result;
}

test('snapshot stays sorted and fixed until completion; cursors belong to a traversal', async (t) => {
  let managed = [refC, refB, refA], calls = 0;
  const catalogue = new CataloguePages(async () => { calls++; return managed; });
  t.after(() => catalogue.clear());
  const first = await page(catalogue, { limit: 1 });
  assert.deepEqual(first.spaces, [refA]);
  assert.deepEqual(managed, [refC, refB, refA]);
  assert.equal(first.revision, createHash('sha256').update(`\0${refA}\0${refB}\0${refC}`).digest('hex'));
  managed = [];
  const last = await page(catalogue, { cursor: first.cursor });
  assert.deepEqual(last.spaces, [refB, refC]);
  assert.equal(last.revision, first.revision);
  assert.equal(calls, 1);
  await assert.rejects(page(catalogue, { cursor: first.cursor }), code('InvalidRequest'));
  assert.deepEqual((await page(catalogue)).spaces, []);
  assert.equal(calls, 2);
  managed = [refA, refB];
  const old = await page(catalogue, { limit: 1 });
  const replacement = await page(catalogue, { limit: 1 });
  assert.notEqual(old.cursor, replacement.cursor);
  assert.equal(old.revision, replacement.revision);
  await assert.rejects(page(catalogue, { cursor: old.cursor }), code('InvalidRequest'));
});

test('only valid continuations renew the one-minute idle expiry', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'] });
  const catalogue = new CataloguePages(async () => [refA, refB, refC]);
  t.after(() => catalogue.clear());
  const first = await page(catalogue, { limit: 1 });
  t.mock.timers.tick(59_000);
  const second = await page(catalogue, { limit: 1, cursor: first.cursor });
  t.mock.timers.tick(59_000);
  await assert.rejects(page(catalogue, { cursor: 'garbage' }), code('InvalidRequest'));
  t.mock.timers.tick(1000);
  await assert.rejects(page(catalogue, { cursor: second.cursor }), code('InvalidRequest'));
});

test('overlapping loads fail promptly and replacement state survives an older failed write', async (t) => {
  const loaded = deferred();
  const catalogue = new CataloguePages(() => loaded.promise);
  t.after(() => catalogue.clear());
  const first = page(catalogue, { limit: 1 });
  await assert.rejects(page(catalogue), code('Unavailable'));
  loaded.resolve([refA, refB]);
  await first;
  let fresh;
  await assert.rejects(page(catalogue, { limit: 1 }, async () => {
    fresh = await page(catalogue, { limit: 1 });
    throw new Error('old write failed');
  }), /old write failed/);
  assert.deepEqual((await page(catalogue, { cursor: fresh.cursor })).spaces, [refB]);
});

test('invalid parameters and backend catalogues produce fixed errors', async () => {
  const catalogue = new CataloguePages(async () => []);
  for (const params of [{ limit: null }, { limit: 0 }, { limit: 1001 }, { limit: 1.5 }, { cursor: null }, { extra: true }]) {
    await assert.rejects(page(catalogue, params), code('InvalidRequest'));
  }
  for (const managed of [[refA, refA], ['not a space']]) {
    const bad = new CataloguePages(async () => managed);
    await assert.rejects(page(bad), code('InternalServerError'));
  }
});

test('cancellation while loading a snapshot is unavailable and retains no continuation', async () => {
  const started = deferred();
  const stop = new AbortController();
  const catalogue = new CataloguePages(async (signal) => {
    started.resolve();
    await new Promise((resolve) => signal.addEventListener('abort', resolve, { once: true }));
    signal.throwIfAborted();
  });
  const operation = catalogue.handle('{}', async () => assert.fail('cancelled load wrote a response'), stop.signal);
  const rejected = assert.rejects(operation, code('Unavailable'));
  await started.promise;
  stop.abort();
  await rejected;
});
