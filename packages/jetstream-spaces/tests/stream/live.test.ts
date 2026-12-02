import { cidForRawBytes, isCid } from '@atproto/lex-data'
import { LexValidationError } from '@atproto/lex-schema'
import { CloseError, HandshakeRejectedError } from '@atproto/ws-client'
import type { DidString, SpaceRef } from '@atproto/syntax'
import { describe, expect, expectTypeOf, it } from 'vitest'
import type { CollectionFilter } from '../../src/stream/collections.js'
import {
  ArchiveChangedError,
  MalformedError,
  RecordValidationError,
  XrpcSubscriptionError,
} from '../../src/stream/errors.js'
import { MemoryCursorStore } from '../../src/stream/cursor-store.js'
import {
  liveShouldReconnect,
  resolveLiveWebsocketOptions,
} from '../../src/stream/live/transport.js'
import { isCreate, isDelete, isPut } from '../../src/stream/narrow.js'
import { JetstreamSpacesStream } from '../../src/stream/stream.js'
import {
  AUTHOR,
  BOARD,
  BOARD_TWO,
  CID,
  FORUM,
  OTHER,
  TIME,
  accountFrame,
  board,
  cheer,
  collect,
  commitFrame,
  errorFrame,
  infoFrame,
  note,
  rkeyOf,
  scopeFrame,
  scriptedTransport,
  secret,
  syncFrame,
} from '../fixtures/stream.js'

const stream = new JetstreamSpacesStream({
  service: 'http://127.0.0.1:3002',
  compress: false,
})

/** One scripted session read with `options`: what it yields and reports. */
async function liveRead(
  frames: string[],
  options: Omit<
    JetstreamSpacesStream.LiveOptions<
      readonly CollectionFilter<typeof board>[]
    >,
    'liveTransport' | 'onError'
  > = {},
) {
  const { transport } = scriptedTransport([frames])
  const errors: Error[] = []
  const events = await collect(
    stream.live(board, {
      ...options,
      liveTransport: transport,
      onError: (err) => errors.push(err),
    }),
  )
  return { events, errors }
}

describe('JetstreamSpacesStream.live', () => {
  // S1
  it('subscribes to the Spaces endpoint with the filters, without protocolVersion', async () => {
    const { transport, urls } = scriptedTransport([[commitFrame(1)]])
    await collect(
      stream.live(board, {
        collections: [note, cheer],
        dids: [AUTHOR, OTHER],
        kinds: ['commit', 'scope'],
        liveTransport: transport,
      }),
    )
    const [url] = urls
    expect(url?.origin).toBe('ws://127.0.0.1:3002')
    expect(url?.pathname).toBe(
      '/xrpc/network.bsky.jetstream.spaces.subscribeEvents',
    )
    expect(url?.searchParams.has('protocolVersion')).toBe(false)
    expect(url?.searchParams.getAll('collections')).toEqual([
      note.$type,
      cheer.$type,
    ])
    expect(url?.searchParams.getAll('dids')).toEqual([AUTHOR, OTHER])
    expect(url?.searchParams.getAll('kinds')).toEqual(['commit', 'scope'])
    expect(url?.searchParams.getAll('spaceTypes')).toEqual([board.nsid])
    // No cursor: the live tip. No zstd frames.
    expect(url?.searchParams.has('cursor')).toBe(false)
    expect(url?.searchParams.has('zstdDictionary')).toBe(false)
  })

  // S4
  it('keeps events of the space type, and every account event', async () => {
    const { transport } = scriptedTransport([
      [
        commitFrame(1),
        commitFrame(2, { space: FORUM }),
        // A public (unscoped) record: no space type.
        commitFrame(3, { space: undefined }),
        syncFrame(4, { space: BOARD_TWO }),
        scopeFrame(5, { space: FORUM }),
        scopeFrame(6, { operation: 'spaceDeleted', did: undefined }),
        accountFrame(7),
      ],
    ])
    const events = await collect(
      stream.live(board, { liveTransport: transport }),
    )
    expect(events.map((e) => [e.seq, e.kind])).toEqual([
      [1, 'commit'],
      [4, 'sync'],
      [6, 'scope'],
      [7, 'account'],
    ])
    const [commit, sync, scope, account] = events
    expect(commit).toMatchObject({ did: AUTHOR, time: TIME })
    expect(String(commit?.kind === 'commit' && commit.space)).toBe(BOARD)
    expect(sync).toMatchObject({
      kind: 'sync',
      did: AUTHOR,
      sync: { did: AUTHOR, rev: '3l3qo2vutsw2b', time: TIME },
    })
    expect(sync?.kind === 'sync' && sync.space.skey).toBe('two')
    expect(scope).toMatchObject({
      kind: 'scope',
      scope: { operation: 'spaceDeleted', cause: 'catalogueWithdrawn' },
    })
    expect(account).toEqual({
      seq: 7,
      time: TIME,
      kind: 'account',
      did: AUTHOR,
      account: {
        did: AUTHOR,
        active: false,
        status: 'deactivated',
        time: TIME,
      },
    })
  })

  // S4
  it('types space as the space type ref and scope by operation', async () => {
    const { transport } = scriptedTransport([[scopeFrame(1)]])
    for await (const event of stream.live(board, {
      liveTransport: transport,
    })) {
      if (event.kind === 'account') continue
      expectTypeOf(event.space.spaceType).toEqualTypeOf<'com.example.board'>()
      expectTypeOf(event.space).toExtend<SpaceRef>()
      if (event.kind === 'scope' && event.scope.operation === 'repoRemoved') {
        expectTypeOf(event.scope.did).toEqualTypeOf<DidString>()
        expect(event.scope).toEqual({
          operation: 'repoRemoved',
          did: AUTHOR,
          cause: 'catalogueWithdrawn',
        })
      }
    }
  })

  // S5
  it('validates and types records for a lexicon filter, yielding invalid ones', async () => {
    const { transport } = scriptedTransport([
      [
        commitFrame(1),
        commitFrame(2, { record: { $type: note.$type, text: 'x'.repeat(21) } }),
        commitFrame(3, { rkey: 'not-a-tid' }),
        commitFrame(4, { record: [1, 2] }),
        commitFrame(5, { operation: 'delete' }),
      ],
    ])
    const errors: Error[] = []
    const events = await collect(
      stream.live(board, {
        collections: [note],
        liveTransport: transport,
        onError: (err) => errors.push(err),
      }),
    )
    // Failing the schema (2) or the record key (3) is yielded with the
    // reason; a record that is not a $type'd object (4) has no
    // representation: skipped and reported.
    expect(events.map((e) => e.seq)).toEqual([1, 2, 3, 5])
    expect(
      events.map((e) =>
        e.kind === 'commit' && e.commit.operation !== 'delete'
          ? e.commit.validationError?.name
          : undefined,
      ),
    ).toEqual([
      undefined,
      'LexValidationError',
      'LexValidationError',
      undefined,
    ])
    for (const event of events.slice(1, 3)) {
      expect(
        event.kind === 'commit' &&
          event.commit.operation !== 'delete' &&
          event.commit.validationError,
      ).toBeInstanceOf(LexValidationError)
    }
    // The converted record is kept, as is the commit's identity.
    expect(events[1]?.kind === 'commit' && events[1].commit).toMatchObject({
      operation: 'create',
      rkey: rkeyOf(2),
      cid: CID,
      record: { $type: note.$type, text: 'x'.repeat(21) },
      valid: false,
    })
    expect(errors.map((e) => e instanceof RecordValidationError)).toEqual([
      true,
    ])
    expect(errors.map((e) => (e as RecordValidationError).seq)).toEqual([4])
    const [put] = events
    if (
      put?.kind === 'commit' &&
      put.commit.operation !== 'delete' &&
      !put.commit.validationError
    ) {
      expectTypeOf(put.commit.record.text).toEqualTypeOf<string>()
      expect(put.commit).toEqual({
        operation: 'create',
        collection: note.$type,
        rkey: rkeyOf(1),
        rev: '3l3qo2vutsw2b',
        cid: CID,
        record: { $type: note.$type, text: 'note 1' },
        valid: true,
      })
    } else {
      expect.fail('expected a put commit')
    }
  })

  // S5
  it.each([
    ['without a filter', {}],
    ['with an NSID filter', { collections: ['com.example.note'] }],
    ['with a schema filter', { collections: [note] }],
  ] as const)(
    "skips and reports a record that is not $type'd atproto data, %s",
    async (_label, options) => {
      const { events, errors } = await liveRead(
        [
          commitFrame(1, { record: { text: 'no $type' } }),
          commitFrame(2, { record: { $type: '', text: 'empty $type' } }),
          // Not atproto data: a float, a malformed $link.
          commitFrame(3, { record: { $type: note.$type, text: 't', n: 1.5 } }),
          commitFrame(4, {
            record: { $type: note.$type, text: 't', link: { $link: 'nope' } },
          }),
          commitFrame(5, { record: 'a string' }),
          commitFrame(6, { record: null }),
          commitFrame(7, { record: [{ $type: note.$type, text: 't' }] }),
          commitFrame(8),
        ],
        options,
      )
      expect(events.map((e) => e.seq)).toEqual([8])
      expect(errors.map((e) => (e as RecordValidationError).seq)).toEqual([
        1, 2, 3, 4, 5, 6, 7,
      ])
      for (const [i, error] of errors.entries()) {
        const seq = i + 1
        expect(error).toBeInstanceOf(RecordValidationError)
        expect(error).toMatchObject({
          name: 'RecordValidationError',
          did: AUTHOR,
          collection: note.$type,
          rkey: rkeyOf(seq),
          seq,
          message: `record validation failed for ${note.$type} (${AUTHOR}/${note.$type}/${rkeyOf(seq)} seq=${seq})`,
        })
        expect(error.cause).toBeInstanceOf(MalformedError)
      }
    },
  )

  // S5
  it.each([
    ['without a filter', {}],
    ['with an NSID filter', { collections: ['com.example.note'] }],
  ] as const)(
    "yields a $type'd record unvalidated %s",
    async (_label, options) => {
      // The note schema would reject both the text and the record key.
      const record = { $type: note.$type, text: 'x'.repeat(21) }
      const { events, errors } = await liveRead(
        [commitFrame(1, { record, rkey: 'not-a-tid' })],
        options,
      )
      expect(errors).toEqual([])
      const [event] = events
      const commit = event?.kind === 'commit' ? event.commit : undefined
      expect(commit).toEqual({
        operation: 'create',
        collection: note.$type,
        rkey: 'not-a-tid',
        rev: '3l3qo2vutsw2b',
        cid: CID,
        record,
      })
      expect(commit && 'validationError' in commit).toBe(false)
    },
  )

  // S5: validation cannot be turned off.
  it('always validates records against a schema filter', async () => {
    const { transport } = scriptedTransport([
      [commitFrame(1, { record: { $type: note.$type, text: 'x'.repeat(21) } })],
    ])
    const [event] = await collect(
      stream.live(board, {
        collections: [note],
        // @ts-expect-error: there is no option to skip validation
        raw: true,
        liveTransport: transport,
      }),
    )
    expect(
      event?.kind === 'commit' &&
        event.commit.operation !== 'delete' &&
        event.commit.validationError,
    ).toBeInstanceOf(LexValidationError)
  })

  // S6
  it('keeps a blob a plain object, its ref converted to a Cid', async () => {
    const ref = await cidForRawBytes(new Uint8Array([1, 2, 3]))
    const blob = {
      $type: 'blob',
      ref: { $link: ref.toString() },
      mimeType: 'image/png',
      size: 3,
    }
    const { transport } = scriptedTransport([
      [commitFrame(1, { record: { $type: note.$type, text: 't', blob } })],
    ])
    const [event] = await collect(
      stream.live(board, { liveTransport: transport }),
    )
    const record =
      event?.kind === 'commit' && event.commit.operation !== 'delete'
        ? (event.commit.record as Record<string, unknown>)
        : undefined
    const converted = record?.['blob'] as Record<string, unknown> | undefined
    expect(Object.getPrototypeOf(converted)).toBe(Object.prototype)
    expect(converted).toMatchObject({
      $type: 'blob',
      mimeType: 'image/png',
      size: 3,
    })
    expect(isCid(converted?.['ref'])).toBe(true)
    expect(String(converted?.['ref'])).toBe(ref.toString())
  })

  // S6
  it('converts wire records to atproto data', async () => {
    const { transport } = scriptedTransport([
      [
        commitFrame(1, {
          record: {
            $type: note.$type,
            text: 't',
            link: { $link: CID },
            bytes: { $bytes: 'AQID' },
          },
        }),
      ],
    ])
    const [event] = await collect(
      stream.live(board, { liveTransport: transport }),
    )
    const record =
      event?.kind === 'commit' && event.commit.operation !== 'delete'
        ? (event.commit.record as Record<string, unknown>)
        : undefined
    expect(isCid(record?.['link'])).toBe(true)
    expect(String(record?.['link'])).toBe(CID)
    expect(record?.['bytes']).toEqual(new Uint8Array([1, 2, 3]))
  })

  // S7
  it('only accepts collections the space type declares', () => {
    expect(() =>
      // @ts-expect-error: not a collection of com.example.board
      stream.live(board, { collections: [secret] }),
    ).toThrow(TypeError)
    expect(() =>
      // @ts-expect-error: not a collection of com.example.board
      stream.live(board, { collections: ['com.example.secret'] }),
    ).toThrow('com.example.secret is not a collection of com.example.board')
    // Namespace wildcards name no record type.
    expect(() =>
      // @ts-expect-error: not a collection of com.example.board
      stream.live(board, { collections: ['com.example.*'] }),
    ).toThrow(TypeError)
    stream.live(board, { collections: [note, 'com.example.cheer'] })
    // Archive reads check them synchronously too, at the call.
    expect(() =>
      // @ts-expect-error: not a collection of com.example.board
      stream.snapshot(board, { collections: [secret] }),
    ).toThrow('com.example.secret is not a collection of com.example.board')
    expect(() =>
      // @ts-expect-error: not a collection of com.example.board
      stream.replay(board, { collections: ['com.example.secret'] }),
    ).toThrow('com.example.secret is not a collection of com.example.board')
    expect(() =>
      // @ts-expect-error: not a collection of com.example.board
      stream.snapshot(board, { collections: ['com.example.*'] }),
    ).toThrow(TypeError)
    expect(() =>
      // @ts-expect-error: not a collection of com.example.board
      stream.replay(board, { collections: ['com.example.*'] }),
    ).toThrow(TypeError)
  })

  // S7
  it('rejects a collections filter that kinds makes unsatisfiable', async () => {
    const { transport } = scriptedTransport([[commitFrame(1)]])
    await expect(
      collect(
        stream.live(board, {
          collections: [note],
          kinds: ['scope'],
          liveTransport: transport,
        }),
      ),
    ).rejects.toThrow(/collections filter can never apply/)
  })

  // S2
  it('resumes from the highest delivered seq across reconnects, without duplicates', async () => {
    const { transport, urls } = scriptedTransport([
      [commitFrame(1), commitFrame(2)],
      [commitFrame(2), commitFrame(3)],
      [],
    ])
    const events = await collect(
      stream.live(board, { liveTransport: transport }),
    )
    expect(events.map((e) => e.seq)).toEqual([1, 2, 3])
    expect(urls.map((u) => u.searchParams.get('cursor'))).toEqual([
      null,
      '2',
      '3',
    ])
  })

  // S3
  it('starts from the cursor store, dropping the stored seq itself', async () => {
    const cursor = new MemoryCursorStore()
    await cursor.save(5)
    const { transport, urls } = scriptedTransport([
      [commitFrame(5), commitFrame(6)],
    ])
    const events = await collect(
      stream.live(board, { cursor, liveTransport: transport }),
    )
    expect(urls[0]?.searchParams.get('cursor')).toBe('5')
    expect(events.map((e) => e.seq)).toEqual([6])
  })

  // S8
  it('fails with ArchiveChangedError on an event below the requested cursor', async () => {
    const cursor = new MemoryCursorStore()
    await cursor.save(500)
    const { transport } = scriptedTransport([[commitFrame(3)]])
    const error = await collect(
      stream.live(board, { cursor, liveTransport: transport }),
    ).catch((err: unknown) => err)
    expect(error).toBeInstanceOf(ArchiveChangedError)
    expect(error).toMatchObject({ expectedSeq: 500, receivedSeq: 3 })
  })

  // S8
  it('checks every reconnect against its own cursor', async () => {
    const { transport } = scriptedTransport([
      [commitFrame(10), commitFrame(11)],
      [commitFrame(1)],
    ])
    const seen: number[] = []
    const error = await (async () => {
      for await (const event of stream.live(board, {
        liveTransport: transport,
      })) {
        seen.push(event.seq)
      }
    })().catch((err: unknown) => err)
    expect(seen).toEqual([10, 11])
    expect(error).toBeInstanceOf(ArchiveChangedError)
    expect(error).toMatchObject({ expectedSeq: 11, receivedSeq: 1 })
  })

  // S9
  it('reports info frames, and error or malformed frames, without ending', async () => {
    const { transport } = scriptedTransport([
      [
        infoFrame('OutdatedCursor'),
        '{not json',
        commitFrame(1),
        errorFrame('ConsumerTooSlow'),
      ],
      [commitFrame(2)],
    ])
    const infos: unknown[] = []
    const errors: Error[] = []
    const events = await collect(
      stream.live(board, {
        liveTransport: transport,
        onInfo: (info) => infos.push(info),
        onError: (err) => errors.push(err),
      }),
    )
    expect(events.map((e) => e.seq)).toEqual([1, 2])
    expect(infos).toEqual([{ name: 'OutdatedCursor', message: 'clamped' }])
    expect(errors.map((e) => e.name)).toEqual([
      'MalformedError',
      'XrpcSubscriptionError',
    ])
    expect((errors[1] as XrpcSubscriptionError).error).toBe('ConsumerTooSlow')
  })

  // S10
  it('ends normally when the signal aborts', async () => {
    const controller = new AbortController()
    const { transport } = scriptedTransport([
      [commitFrame(1), commitFrame(2), commitFrame(3)],
    ])
    const seen: number[] = []
    for await (const event of stream.live(board, {
      liveTransport: transport,
      signal: controller.signal,
    })) {
      seen.push(event.seq)
      if (event.seq === 1) controller.abort()
    }
    // The scripted transport ignores the signal: the read checks it itself.
    expect(seen).toEqual([1])
  })

  // S10
  it('refuses a timestamp-domain cursor', async () => {
    const cursor = new MemoryCursorStore()
    await cursor.save(1_700_000_000_000_000)
    const { transport } = scriptedTransport([[]])
    await expect(
      collect(stream.live(board, { cursor, liveTransport: transport })),
    ).rejects.toThrow(RangeError)
    // The seq domain is [0, 1e15).
    for (const seq of [1e15, -1]) {
      await cursor.save(seq)
      const refused = scriptedTransport([[]])
      await expect(
        collect(
          stream.live(board, { cursor, liveTransport: refused.transport }),
        ),
      ).rejects.toThrow(`cursor ${seq} is not a seq`)
      expect(refused.urls).toEqual([])
    }
    await cursor.save(1e15 - 1)
    const accepted = scriptedTransport([[]])
    await collect(
      stream.live(board, { cursor, liveTransport: accepted.transport }),
    )
    expect(accepted.urls[0]?.searchParams.get('cursor')).toBe('999999999999999')
  })

  it('narrows events with the helpers', async () => {
    const { transport } = scriptedTransport([
      [commitFrame(1), commitFrame(2, { operation: 'delete' }), syncFrame(3)],
    ])
    const events = await collect(
      stream.live(board, { collections: [note], liveTransport: transport }),
    )
    const [create, del, sync] = events
    expect(create && isCreate(create, note)).toBe(true)
    expect(create && isPut(create)).toBe(true)
    expect(create && isCreate(create, cheer)).toBe(false)
    expect(del && isDelete(del, 'com.example.note')).toBe(true)
    expect(sync && isPut(sync)).toBe(false)
    if (create && isCreate(create, note) && !create.commit.validationError) {
      expectTypeOf(create.commit.record.text).toEqualTypeOf<string>()
    }
  })
})

describe('live transport defaults', () => {
  // S11
  it('reconnects on 5xx refusals and normal closes, not on 4xx', () => {
    const rejected = (status: number) =>
      new HandshakeRejectedError(status, new Headers())
    expect(liveShouldReconnect(rejected(400))).toBe(false)
    expect(liveShouldReconnect(rejected(404))).toBe(false)
    expect(liveShouldReconnect(rejected(503))).toBe(true)
    expect(liveShouldReconnect(new CloseError(1000, '', true))).toBe(true)
    expect(liveShouldReconnect(new CloseError(1006, '', false))).toBe(true)
    expect(liveShouldReconnect(new CloseError(1002, '', true))).toBe(false)
    expect(liveShouldReconnect(new TypeError('bug'))).toBe(false)
  })

  // S12
  it('disables idle detection by default and validates it', () => {
    expect(resolveLiveWebsocketOptions()).not.toHaveProperty('idleTimeoutMs')
    expect(resolveLiveWebsocketOptions({ idleTimeoutMs: 5 })).toMatchObject({
      idleTimeoutMs: 5,
    })
    expect(() => resolveLiveWebsocketOptions({ idleTimeoutMs: 0 })).toThrow(
      RangeError,
    )
  })
})

describe('MemoryCursorStore', () => {
  // S50
  it('starts empty and keeps the last save', async () => {
    const store = new MemoryCursorStore()
    expect(await store.load()).toBeUndefined()
    await store.save(3)
    await store.save(9)
    expect(await store.load()).toBe(9)
  })
})
