import { encode as cborEncode } from '@atproto/lex-cbor'
import { LexValidationError } from '@atproto/lex-schema'
import { describe, expect, expectTypeOf, it } from 'vitest'
import { type SpaceRefOf, readSpaceRef } from '../../src/space-type.js'
import { MalformedError } from '../../src/stream/errors.js'
import type { EventBatch, WireEvent } from '../../src/stream/events.js'
import {
  type DelEvent,
  type PutEvent,
  JetstreamSpacesIndexer,
} from '../../src/stream/indexer.js'
import { JetstreamSpacesStream } from '../../src/stream/stream.js'
import { floatNoteCbor } from '../fixtures/stream-archive.js'
import {
  AUTHOR,
  BOARD,
  BOARD_TWO,
  CID,
  OTHER,
  REV,
  TIME,
  board,
  cheer,
  note,
  rkeyOf,
  secret,
} from '../fixtures/stream.js'

type BoardEvent = WireEvent<typeof board>

const boardRef = (uri: string) => readSpaceRef(uri) as SpaceRefOf<typeof board>

const put = (
  seq: number,
  fields: {
    record?: unknown
    rkey?: string
    did?: string
    space?: string
    operation?: 'create' | 'update'
  } = {},
): BoardEvent =>
  ({
    seq,
    time: TIME,
    kind: 'commit',
    did: fields.did ?? AUTHOR,
    space: boardRef(fields.space ?? BOARD),
    commit: {
      operation: fields.operation ?? 'create',
      collection: note.$type,
      rkey: fields.rkey ?? rkeyOf(seq),
      rev: REV,
      cid: CID,
      record: fields.record ?? { $type: note.$type, text: `note ${seq}` },
    },
  }) as BoardEvent

const del = (seq: number, rkey = rkeyOf(seq)): BoardEvent =>
  ({
    seq,
    time: TIME,
    kind: 'commit',
    did: AUTHOR,
    space: boardRef(BOARD),
    commit: { operation: 'delete', collection: note.$type, rkey, rev: REV },
  }) as BoardEvent

const sync = (seq: number): BoardEvent =>
  ({
    seq,
    time: TIME,
    kind: 'sync',
    did: AUTHOR,
    space: boardRef(BOARD),
    sync: { did: AUTHOR, rev: REV },
  }) as BoardEvent

const account = (seq: number): BoardEvent => ({
  seq,
  time: TIME,
  kind: 'account',
  did: AUTHOR,
  account: { did: AUTHOR, active: false, status: 'deleted', time: TIME },
})

async function* batches(
  ...events: BoardEvent[]
): AsyncGenerator<EventBatch<BoardEvent>> {
  for (const event of events) yield { events: [event], lastCursor: event.seq }
}

async function* oneBatch(
  ...events: BoardEvent[]
): AsyncGenerator<EventBatch<BoardEvent>> {
  yield { events, lastCursor: events.at(-1)?.seq ?? 0 }
}

const spaceHandlers = () => ({
  deleted: () => {},
  authorRemoved: () => {},
  authorReset: () => {},
})

type Call = [string, Record<string, unknown>]

/** An indexer recording handler calls (plain objects, getters read). */
function recording(opts: { concurrency?: number } = {}) {
  const calls: Call[] = []
  const push =
    (name: string) =>
    (event: object): void => {
      calls.push([name, { ...event }])
    }
  const indexer = new JetstreamSpacesIndexer(board, opts)
    .commit(note, { put: push('note.put'), del: push('note.del') })
    .space({
      deleted: push('deleted'),
      authorRemoved: push('authorRemoved'),
      authorReset: push('authorReset'),
    })
    .account(push('account'))
  return { indexer, calls }
}

async function run(
  indexer: JetstreamSpacesIndexer<typeof board>,
  ...events: BoardEvent[]
): Promise<number[]> {
  const acked: number[] = []
  await indexer.run(batches(...events), { ack: (e) => acked.push(e.seq) })
  return acked
}

describe('JetstreamSpacesIndexer registration', () => {
  // S42
  it('requires both put and del for a collection', () => {
    const indexer = new JetstreamSpacesIndexer(board)
    expect(() =>
      // @ts-expect-error: del is required
      indexer.commit(note, { put: () => {} }),
    ).toThrow('.commit(com.example.note) requires a del handler')
    expect(() =>
      // @ts-expect-error: put is required
      indexer.commit(note, { del: () => {} }),
    ).toThrow('.commit(com.example.note) requires a put handler')
  })

  // S42
  it('only accepts collections the space type declares', () => {
    const indexer = new JetstreamSpacesIndexer(board)
    expect(() =>
      // @ts-expect-error: not a collection of com.example.board
      indexer.commit(secret, {}),
    ).toThrow('com.example.secret is not a collection of com.example.board')
    const handlers = { put: () => {}, del: () => {} }
    indexer.commit(note, handlers).commit(cheer, handlers)
    expect(indexer.collections).toEqual([note.$type, cheer.$type])
    expect(indexer.kinds).toEqual(['commit', 'sync', 'scope', 'account'])
    expect(new JetstreamSpacesIndexer(board).kinds).toEqual([
      'sync',
      'scope',
      'account',
    ])
  })

  // S42
  it('requires all three space handlers', () => {
    expect(() =>
      new JetstreamSpacesIndexer(board).space({
        deleted: () => {},
        authorRemoved: () => {},
      } as never),
    ).toThrow('.space() requires a authorReset handler')
  })

  // S42
  it('makes runner() throw without .space() or .account()', () => {
    const stream = new JetstreamSpacesStream({
      service: 'http://127.0.0.1:3002',
      compress: false,
    })
    const space = {
      deleted: () => {},
      authorRemoved: () => {},
      authorReset: () => {},
    }
    expect(() => stream.runner(new JetstreamSpacesIndexer(board))).toThrow(
      /needs \.space\(\) handlers/,
    )
    expect(() =>
      stream.runner(new JetstreamSpacesIndexer(board).space(space)),
    ).toThrow(/needs an \.account\(\) handler/)
    expect(() =>
      stream.runner(new JetstreamSpacesIndexer(board).account(() => {})),
    ).toThrow(TypeError)
    stream.runner(
      new JetstreamSpacesIndexer(board).space(space).account(() => {}),
    )
  })

  // S42
  it('types handler events by the space type and record schema', () => {
    new JetstreamSpacesIndexer(board).commit(note, {
      put: (e) => {
        expectTypeOf(e).toEqualTypeOf<PutEvent<typeof board, typeof note>>()
        expectTypeOf(e.record.text).toEqualTypeOf<string>()
        expectTypeOf(e.space.spaceType).toEqualTypeOf<'com.example.board'>()
      },
      del: (e) => {
        expectTypeOf(e).toEqualTypeOf<DelEvent<typeof board, typeof note>>()
        if (e.reason === 'invalid') expectTypeOf(e.error).toEqualTypeOf<Error>()
      },
    })
  })
})

describe('JetstreamSpacesIndexer dispatch', () => {
  // S43
  it('routes puts, deletes and lifecycle events, acking each', async () => {
    const { indexer, calls } = recording()
    const scope = (seq: number, operation: string): BoardEvent =>
      ({
        seq,
        time: TIME,
        kind: 'scope',
        space: boardRef(BOARD_TWO),
        scope:
          operation === 'repoRemoved'
            ? { operation, did: OTHER, cause: 'catalogueWithdrawn' }
            : { operation, cause: 'authenticatedAuthority', lastKnownRev: REV },
      }) as BoardEvent
    const acked = await run(
      indexer,
      put(1),
      del(2),
      sync(3),
      scope(4, 'repoRemoved'),
      scope(5, 'spaceDeleted'),
      account(6),
    )
    expect(acked).toEqual([1, 2, 3, 4, 5, 6])
    expect(calls.map(([name]) => name)).toEqual([
      'note.put',
      'note.del',
      'authorReset',
      'authorRemoved',
      'deleted',
      'account',
    ])
    const [[, putEvent], [, delEvent], [, reset], [, removed], [, deleted]] =
      calls as [Call, Call, Call, Call, Call, Call]
    expect(putEvent).toEqual({
      space: readSpaceRef(BOARD),
      did: AUTHOR,
      seq: 1,
      collection: note.$type,
      rkey: rkeyOf(1),
      rev: REV,
      uri: `${BOARD}/${AUTHOR}/${note.$type}/${rkeyOf(1)}`,
      operation: 'create',
      cid: CID,
      record: { $type: note.$type, text: 'note 1' },
    })
    expect(delEvent).toEqual({
      space: readSpaceRef(BOARD),
      did: AUTHOR,
      seq: 2,
      collection: note.$type,
      rkey: rkeyOf(2),
      rev: REV,
      uri: `${BOARD}/${AUTHOR}/${note.$type}/${rkeyOf(2)}`,
      reason: 'deleted',
      operation: 'delete',
    })
    expect(reset).toEqual({
      space: readSpaceRef(BOARD),
      did: AUTHOR,
      seq: 3,
      rev: REV,
    })
    expect(removed).toEqual({
      space: readSpaceRef(BOARD_TWO),
      did: OTHER,
      seq: 4,
      cause: 'catalogueWithdrawn',
    })
    expect(deleted).toEqual({
      space: readSpaceRef(BOARD_TWO),
      seq: 5,
      cause: 'authenticatedAuthority',
      lastKnownRev: REV,
    })
    expect(calls[5]?.[1]).toEqual({
      did: AUTHOR,
      active: false,
      status: 'deleted',
      time: TIME,
      seq: 6,
    })
  })

  // S44
  it('routes an invalid create or update to del with the error', async () => {
    const { indexer, calls } = recording()
    const acked = await run(
      indexer,
      put(1, { record: { $type: note.$type, text: 'x'.repeat(21) } }),
      put(2, { rkey: 'not a tid' }),
      put(3, { record: { $type: note.$type, text: 1.5 } }),
      put(4, { record: { text: 'no $type' } }),
    )
    expect(acked).toEqual([1, 2, 3, 4])
    expect(calls.map(([name]) => name)).toEqual([
      'note.del',
      'note.del',
      'note.del',
      'note.del',
    ])
    for (const [, event] of calls) {
      expect(event).toMatchObject({
        reason: 'invalid',
        operation: 'create',
        cid: CID,
      })
      expect(event['error']).toBeInstanceOf(Error)
    }
  })

  // S44
  it('validates archive (DAG-CBOR) records the same way', async () => {
    const { indexer, calls } = recording()
    const valid = cborEncode({ $type: note.$type, text: 'from cbor' })
    const invalid = cborEncode({ $type: note.$type, text: 'x'.repeat(21) })
    await run(indexer, put(1, { record: valid }), put(2, { record: invalid }))
    expect(calls[0]).toMatchObject([
      'note.put',
      { record: { $type: note.$type, text: 'from cbor' } },
    ])
    expect(calls[1]).toMatchObject(['note.del', { reason: 'invalid' }])
  })

  // S44
  it.each([
    [
      'from JSON',
      {
        schema: { $type: note.$type, text: 'x'.repeat(21) },
        float: { $type: note.$type, text: 'ok', score: 1.5 },
        untyped: { text: 'no $type' },
      },
    ],
    [
      'from DAG-CBOR',
      {
        schema: cborEncode({ $type: note.$type, text: 'x'.repeat(21) }),
        float: floatNoteCbor,
        untyped: cborEncode({ text: 'no $type' }),
      },
    ],
  ] as const)(
    'routes records failing their schema, key, conversion or $type to del, %s',
    async (_label, records) => {
      const { indexer, calls } = recording()
      const acked = await run(
        indexer,
        put(1, { record: records.schema }),
        put(2, { rkey: 'not a tid', operation: 'update' }),
        put(3, { record: records.float }),
        put(4, { record: records.untyped }),
      )
      expect(acked).toEqual([1, 2, 3, 4])
      expect(calls.map(([name]) => name)).toEqual([
        'note.del',
        'note.del',
        'note.del',
        'note.del',
      ])
      const rkeys = [rkeyOf(1), 'not a tid', rkeyOf(3), rkeyOf(4)]
      calls.forEach(([, event], i) => {
        expect(event).toEqual({
          space: readSpaceRef(BOARD),
          did: AUTHOR,
          seq: i + 1,
          collection: note.$type,
          rkey: rkeys[i],
          rev: REV,
          uri: `${BOARD}/${AUTHOR}/${note.$type}/${rkeys[i]}`,
          reason: 'invalid',
          operation: i === 1 ? 'update' : 'create',
          cid: CID,
          error: expect.any(Error),
        })
      })
      expect(calls.map(([, event]) => event['error'])).toEqual([
        expect.any(LexValidationError),
        expect.any(LexValidationError),
        expect.any(MalformedError),
        expect.any(MalformedError),
      ])
    },
  )

  // S44: validation cannot be turned off.
  it('always validates registered collections', async () => {
    const calls: string[] = []
    const indexer = new JetstreamSpacesIndexer(board)
      .commit(note, {
        put: () => void calls.push('put'),
        del: (e) => void calls.push(`del ${e.reason}`),
        // @ts-expect-error: there is no option to skip validation
        validateRecord: false,
      })
      .space(spaceHandlers())
      .account(() => {})
    await run(
      indexer,
      put(1, { record: { $type: note.$type, text: 'x'.repeat(21) } }),
    )
    expect(calls).toEqual(['del invalid'])
  })

  // S44
  it('acks commits of unregistered collections without a handler', async () => {
    const { indexer, calls } = recording()
    const other = put(1)
    if (other.kind === 'commit') {
      other.commit = { ...other.commit, collection: cheer.$type }
    }
    expect(await run(indexer, other)).toEqual([1])
    expect(calls).toEqual([])
  })

  // S45
  it('orders handlers per (space, did, collection, rkey), concurrently across records', async () => {
    const log: string[] = []
    const gates = new Map<number, () => void>()
    const indexer = new JetstreamSpacesIndexer(board)
      .commit(note, {
        put: async (e) => {
          log.push(`start ${e.seq}`)
          await new Promise<void>((resolve) => gates.set(e.seq, resolve))
          log.push(`end ${e.seq}`)
        },
        del: () => {},
      })
      .space({
        deleted: () => {},
        authorRemoved: () => {},
        authorReset: () => {},
      })
      .account(() => {})
    const same = rkeyOf(1)
    const running = run(
      indexer,
      put(1, { rkey: same }),
      put(2, { rkey: same }),
      put(3, { rkey: same, space: BOARD_TWO }),
      put(4, { rkey: same, did: OTHER }),
    )
    await waitFor(() => log.length === 3)
    // 1, 3 and 4 are distinct records (space or author differ); 2 waits for 1.
    expect(log).toEqual(['start 1', 'start 3', 'start 4'])
    gates.get(1)?.()
    await waitFor(() => log.includes('start 2'))
    for (const seq of [2, 3, 4]) gates.get(seq)?.()
    expect((await running).sort()).toEqual([1, 2, 3, 4])
    expect(log.indexOf('end 1')).toBeLessThan(log.indexOf('start 2'))
  })

  // S45
  it('runs sync, scope and account events as barriers', async () => {
    const log: string[] = []
    const later = () => new Promise((resolve) => setTimeout(resolve, 5))
    const indexer = new JetstreamSpacesIndexer(board)
      .commit(note, {
        put: async (e) => {
          log.push(`start ${e.seq}`)
          await later()
          log.push(`end ${e.seq}`)
        },
        del: () => {},
      })
      .space({
        deleted: () => {},
        authorRemoved: () => {},
        authorReset: async (e) => {
          log.push(`start reset ${e.seq}`)
          await later()
          log.push(`end reset ${e.seq}`)
        },
      })
      .account(async (e) => {
        log.push(`account ${e.seq}`)
      })
    await run(indexer, put(1), put(2), sync(3), put(4), account(5), put(6))
    expect(log).toEqual([
      'start 1',
      'start 2',
      'end 1',
      'end 2',
      'start reset 3',
      'end reset 3',
      'start 4',
      'end 4',
      'account 5',
      'start 6',
      'end 6',
    ])
  })

  // S45
  it('bounds concurrency', async () => {
    let active = 0
    let peak = 0
    const indexer = new JetstreamSpacesIndexer(board, { concurrency: 2 })
      .commit(note, {
        put: async () => {
          peak = Math.max(peak, ++active)
          await new Promise((resolve) => setTimeout(resolve, 2))
          active--
        },
        del: () => {},
      })
      .space({
        deleted: () => {},
        authorRemoved: () => {},
        authorReset: () => {},
      })
      .account(() => {})
    await run(indexer, put(1), put(2), put(3), put(4), put(5))
    expect(peak).toBe(2)
  })

  // S46
  it('stops at the first handler error, without acking it', async () => {
    const failure = new Error('db down')
    const seen: number[] = []
    const indexer = new JetstreamSpacesIndexer(board)
      .commit(note, {
        put: async (e) => {
          seen.push(e.seq)
          if (e.seq === 2) throw failure
        },
        del: () => {},
      })
      .space({
        deleted: () => {},
        authorRemoved: () => {},
        authorReset: () => {},
      })
      .account(() => {})
    const acked: number[] = []
    await expect(
      indexer.run(batches(put(1), put(2), sync(3), put(4)), {
        ack: (e) => acked.push(e.seq),
      }),
    ).rejects.toBe(failure)
    expect(seen).toEqual([1, 2])
    expect(acked).toEqual([1])
  })

  // S46
  it('rejects once in-flight handlers settle, acking them but neither the failure nor what queued behind it', async () => {
    const failure = new Error('db down')
    const seen: number[] = []
    let release!: () => void
    const gate = new Promise<void>((resolve) => (release = resolve))
    const indexer = new JetstreamSpacesIndexer(board)
      .commit(note, {
        put: (e) => {
          seen.push(e.seq)
          if (e.seq === 1) return gate
          if (e.seq === 3) throw failure
          return undefined
        },
        del: () => {},
      })
      .space(spaceHandlers())
      .account(() => {})
    const acked: number[] = []
    let settled = false
    const same = rkeyOf(1)
    const running = indexer
      .run(
        oneBatch(
          put(1, { rkey: same }), // in flight
          put(2, { rkey: same }), // queued behind 1
          put(3), // fails
          put(4), // after the failure: never dispatched
        ),
        { ack: (e) => acked.push(e.seq) },
      )
      .finally(() => (settled = true))
    running.catch(() => {})
    await waitFor(() => seen.includes(3))
    await new Promise((resolve) => setImmediate(resolve))
    expect(settled).toBe(false)
    release()
    await expect(running).rejects.toBe(failure)
    expect(seen).toEqual([1, 3])
    expect(acked).toEqual([1])
  })

  // S46
  it('rejects with a read error only once in-flight handlers settle, aborting their signal', async () => {
    const readError = new Error('read failed')
    let release!: () => void
    const gate = new Promise<void>((resolve) => (release = resolve))
    let signal: AbortSignal | undefined
    const indexer = new JetstreamSpacesIndexer(board)
      .commit(note, {
        put: (_e, ctx) => {
          signal = ctx.signal
          return gate
        },
        del: () => {},
      })
      .space(spaceHandlers())
      .account(() => {})
    async function* failing(): AsyncGenerator<EventBatch<BoardEvent>> {
      yield { events: [put(1)], lastCursor: 1 }
      throw readError
    }
    const acked: number[] = []
    let settled = false
    const running = indexer
      .run(failing(), { ack: (e) => acked.push(e.seq) })
      .finally(() => (settled = true))
    running.catch(() => {})
    await waitFor(() => signal?.aborted === true)
    await new Promise((resolve) => setImmediate(resolve))
    expect(settled).toBe(false)
    release()
    await expect(running).rejects.toBe(readError)
    expect(acked).toEqual([1])
  })

  // S46
  it('aborts the handler signal as soon as the caller aborts, stops dispatch, and resolves', async () => {
    const controller = new AbortController()
    const seen: number[] = []
    let cancelled = false
    const indexer = new JetstreamSpacesIndexer(board)
      .commit(note, {
        put: async (e, ctx) => {
          seen.push(e.seq)
          if (e.seq !== 1) return
          await new Promise((resolve) =>
            ctx.signal.addEventListener('abort', resolve),
          )
          cancelled = true
        },
        del: () => {},
      })
      .space(spaceHandlers())
      .account(() => {})
    let more!: () => void
    const next = new Promise<void>((resolve) => (more = resolve))
    async function* source(): AsyncGenerator<EventBatch<BoardEvent>> {
      yield { events: [put(1)], lastCursor: 1 }
      await next
      yield { events: [put(2)], lastCursor: 2 }
    }
    const acked: number[] = []
    const running = indexer.run(source(), {
      ack: (e) => acked.push(e.seq),
      signal: controller.signal,
    })
    await waitFor(() => seen.length === 1)
    controller.abort()
    // The in-flight handler sees the abort while the run is still going.
    await waitFor(() => cancelled)
    more()
    await expect(running).resolves.toBeUndefined()
    expect(seen).toEqual([1])
    expect(acked).toEqual([1])
  })

  // S46
  it('aborts the handler signal on wind-down, and stops dispatching on abort', async () => {
    const controller = new AbortController()
    const signals: AbortSignal[] = []
    const seen: number[] = []
    const indexer = new JetstreamSpacesIndexer(board)
      .commit(note, {
        put: (e, ctx) => {
          seen.push(e.seq)
          signals.push(ctx.signal)
          if (e.seq === 2) controller.abort()
        },
        del: () => {},
      })
      .space({
        deleted: () => {},
        authorRemoved: () => {},
        authorReset: () => {},
      })
      .account(() => {})
    async function* oneBatch(): AsyncGenerator<EventBatch<BoardEvent>> {
      yield { events: [put(1), put(2), put(3)], lastCursor: 3 }
    }
    await indexer.run(oneBatch(), { ack: () => {}, signal: controller.signal })
    expect(seen).toEqual([1, 2])
    expect(signals.every((s) => s.aborted)).toBe(true)
  })
})

async function waitFor(predicate: () => boolean): Promise<void> {
  for (let i = 0; i < 100 && !predicate(); i++) {
    await new Promise((resolve) => setTimeout(resolve, 1))
  }
  expect(predicate()).toBe(true)
}
