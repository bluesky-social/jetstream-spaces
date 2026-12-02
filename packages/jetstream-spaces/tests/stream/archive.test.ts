import { HandshakeRejectedError } from '@atproto/ws-client'
import { describe, expect, it } from 'vitest'
import type { CollectionFilter } from '../../src/stream/collections.js'
import { MemoryCursorStore } from '../../src/stream/cursor-store.js'
import {
  ArchiveChangedError,
  DownloadError,
  RecordValidationError,
} from '../../src/stream/errors.js'
import { JetstreamSpacesIndexer } from '../../src/stream/indexer.js'
import type { LiveTransport } from '../../src/stream/live/transport.js'
import { JetstreamSpacesStream } from '../../src/stream/stream.js'
import {
  blockFrame,
  blocksEntry,
  cbor,
  fakeArchive,
  floatNoteCbor,
  rows,
  sealedSegment,
  segmentEntry,
} from '../fixtures/stream-archive.js'
import {
  AUTHOR,
  FORUM,
  OTHER,
  accountFrame,
  board,
  collect,
  commitFrame,
  note,
  scriptedTransport,
  syncFrame,
} from '../fixtures/stream.js'

const SERVICE = 'http://127.0.0.1:3002'
type SnapshotFilters = JetstreamSpacesStream.SnapshotOptions<
  readonly CollectionFilter<typeof board>[]
>
const noRetry = { maxAttempts: 1 }

/** Seqs and kinds of events, compactly. */
const seqs = (events: { seq: number }[]) => events.map((e) => e.seq)

describe(JetstreamSpacesStream.prototype.snapshot, () => {
  // S35
  it.each([0, 1.5, Number.NaN, Number.POSITIVE_INFINITY])(
    'rejects blockConcurrency %s before any request',
    async (blockConcurrency) => {
      const archive = fakeArchive({ pages: [] })
      const stream = new JetstreamSpacesStream({
        compress: false,
        service: SERVICE,
        fetch: archive.fetch,
        blockConcurrency,
      })
      await expect(collect(stream.snapshot(board))).rejects.toThrow(
        new RangeError('blockConcurrency must be a positive integer'),
      )
      expect(archive.urls).toEqual([])
    },
  )

  // S28
  it('pages planSnapshot without protocolVersion, pinning the sealed tip', async () => {
    const archive = fakeArchive({
      pages: [
        {
          plannedThroughSeq: 2,
          sealedTipSeq: 4,
          segments: [blocksEntry('seg_a.jss', 1, 2, 1)],
        },
        {
          plannedThroughSeq: 4,
          sealedTipSeq: 4,
          segments: [blocksEntry('seg_b.jss', 3, 4, 1)],
        },
      ],
      blocks: {
        'seg_a.jss': [blockFrame([rows.create(1), rows.create(2)])],
        'seg_b.jss': [blockFrame([rows.sync(3), rows.account(4)])],
      },
    })
    const stream = new JetstreamSpacesStream({
      compress: false,
      service: SERVICE,
      fetch: archive.fetch,
    })
    const events = await collect(
      stream.snapshot(board, { collections: [note], dids: [AUTHOR] }),
    )
    expect(events.map((e) => [e.seq, e.kind])).toEqual([
      [1, 'commit'],
      [2, 'commit'],
      [3, 'sync'],
      [4, 'account'],
    ])
    // Exactly these fields: no protocolVersion, which the daemon rejects as
    // an unknown field, and no $type.
    expect(archive.plans).toEqual([
      { dids: [AUTHOR], collections: [note.$type] },
      {
        dids: [AUTHOR],
        collections: [note.$type],
        afterSeq: 2,
        beforeSeq: 4,
      },
    ])
    for (const plan of archive.plans) {
      expect(plan).not.toHaveProperty('protocolVersion')
      expect(plan).not.toHaveProperty('$type')
    }
    const planUrl = archive.urls[0]
    expect(planUrl?.pathname).toBe(
      '/xrpc/network.bsky.jetstream.spaces.planSnapshot',
    )
    expect(planUrl?.search).toBe('')
    const blockUrl = archive.urls[1]
    expect(blockUrl?.pathname).toBe(
      '/xrpc/network.bsky.jetstream.spaces.getBlock',
    )
    expect(Object.fromEntries(blockUrl?.searchParams ?? [])).toEqual({
      segment: 'seg_a.jss',
      blockIndex: '0',
    })
    expect(blockUrl?.searchParams.has('protocolVersion')).toBe(false)
    const [first] = events
    expect(first?.kind === 'commit' && first.commit).toMatchObject({
      record: { $type: note.$type, text: 'note 1' },
    })
  })

  // S28
  it('plans with a POST of a JSON body carrying only non-empty filters, no query, pinned to the first sealed tip', async () => {
    const archive = fakeArchive({
      pages: [
        { plannedThroughSeq: 2, sealedTipSeq: 6 },
        // The archive sealed further meanwhile: the read stays pinned at 6.
        { plannedThroughSeq: 4, sealedTipSeq: 9 },
        { plannedThroughSeq: 6, sealedTipSeq: 9 },
      ],
    })
    const stream = new JetstreamSpacesStream({
      compress: false,
      service: SERVICE,
      fetch: archive.fetch,
    })
    expect(
      await collect(
        stream.snapshot(board, { dids: [], kinds: [], collections: [] }),
      ),
    ).toEqual([])
    expect(archive.plans).toEqual([
      {},
      { afterSeq: 2, beforeSeq: 6 },
      { afterSeq: 4, beforeSeq: 6 },
    ])
    for (const plan of archive.plans) {
      expect(plan).not.toHaveProperty('protocolVersion')
      expect(plan).not.toHaveProperty('$type')
    }
    expect(archive.urls).toHaveLength(3)
    for (const [i, url] of archive.urls.entries()) {
      expect(url.pathname).toBe(
        '/xrpc/network.bsky.jetstream.spaces.planSnapshot',
      )
      expect(url.search).toBe('')
      expect(archive.requests[i]?.method).toBe('POST')
      expect(archive.requests[i]?.headers.get('content-type')).toMatch(
        /^application\/json\b/,
      )
    }

    // Every non-empty filter is sent, kinds included.
    const filtered = fakeArchive({
      pages: [{ plannedThroughSeq: 0, sealedTipSeq: 0 }],
    })
    await collect(
      new JetstreamSpacesStream({
        compress: false,
        service: SERVICE,
        fetch: filtered.fetch,
      }).snapshot(board, {
        kinds: ['commit', 'account'],
        dids: [AUTHOR],
        collections: ['com.example.note'],
      }),
    )
    expect(filtered.plans).toEqual([
      {
        kinds: ['commit', 'account'],
        dids: [AUTHOR],
        collections: [note.$type],
      },
    ])
  })

  // S29
  it('keeps the space type and the requested authors, kinds and collections client-side', async () => {
    const archive = fakeArchive({
      pages: [
        {
          plannedThroughSeq: 8,
          sealedTipSeq: 8,
          segments: [blocksEntry('seg.jss', 1, 8, 1)],
        },
      ],
      blocks: {
        'seg.jss': [
          blockFrame([
            rows.create(1),
            rows.create(2, { space: FORUM }),
            rows.create(3, { did: OTHER }),
            rows.create(4, { collection: 'com.example.cheer' }),
            rows.scope(5, {
              did: '',
              payload: cbor({ operation: 'spaceDeleted' }),
            }),
            rows.scope(6, { did: OTHER }),
            rows.account(7),
            rows.sync(8),
          ]),
        ],
      },
    })
    const stream = new JetstreamSpacesStream({
      compress: false,
      service: SERVICE,
      fetch: archive.fetch,
    })
    const events = await collect(
      stream.snapshot(board, {
        dids: [AUTHOR],
        collections: [note],
        kinds: ['commit', 'scope', 'account'],
      }),
    )
    expect(seqs(events)).toEqual([1, 5, 7])
    const [commit] = events
    // DAG-CBOR from the archive, converted to atproto data.
    expect(
      commit?.kind === 'commit' &&
        commit.commit.operation === 'create' &&
        commit.commit.record,
    ).toEqual({ $type: note.$type, text: 'note 1' })
    expect(String(commit?.kind === 'commit' && commit.space)).toContain(
      'com.example.board',
    )
  })

  // S30
  it('downloads whole segments with getSegment', async () => {
    const archive = fakeArchive({
      pages: [
        {
          plannedThroughSeq: 3,
          sealedTipSeq: 3,
          segments: [segmentEntry('seg.jss', 1, 3)],
        },
      ],
      segments: {
        'seg.jss': sealedSegment([
          blockFrame([rows.create(1), rows.create(2)]),
          blockFrame([rows.create(3)]),
        ]),
      },
    })
    const stream = new JetstreamSpacesStream({
      compress: false,
      service: SERVICE,
      fetch: archive.fetch,
    })
    expect(seqs(await collect(stream.snapshot(board)))).toEqual([1, 2, 3])
    expect(Object.fromEntries(archive.urls[1]?.searchParams ?? [])).toEqual({
      name: 'seg.jss',
    })
    expect(archive.urls[1]?.searchParams.has('protocolVersion')).toBe(false)
  })

  // S31
  it('resumes after the cursor store, and afterSeq wins over it', async () => {
    const pages = (body: Record<string, unknown>) => ({
      plannedThroughSeq: 9,
      sealedTipSeq: 9,
      segments: [blocksEntry('seg.jss', 1, 9, 1)],
      ...(body['afterSeq'] === undefined ? {} : {}),
    })
    const archive = fakeArchive({
      pages,
      blocks: {
        'seg.jss': [
          blockFrame([rows.create(4), rows.create(5), rows.create(6)]),
        ],
      },
    })
    const stream = new JetstreamSpacesStream({
      compress: false,
      service: SERVICE,
      fetch: archive.fetch,
    })
    const cursor = new MemoryCursorStore()
    await cursor.save(4)
    // The block straddles the cursor: rows at or below it are pruned.
    expect(seqs(await collect(stream.snapshot(board, { cursor })))).toEqual([
      5, 6,
    ])
    expect(
      seqs(await collect(stream.snapshot(board, { cursor, afterSeq: 5 }))),
    ).toEqual([6])
    expect(archive.plans.map((p) => p['afterSeq'])).toEqual([4, 5])
  })

  // S31
  it('bounds the read with beforeSeq, and plans nothing for an empty window', async () => {
    const archive = fakeArchive({
      pages: [
        {
          plannedThroughSeq: 5,
          sealedTipSeq: 5,
          segments: [blocksEntry('seg.jss', 1, 9, 1)],
        },
      ],
      blocks: {
        'seg.jss': [
          blockFrame([rows.create(4), rows.create(5), rows.create(6)]),
        ],
      },
    })
    const stream = new JetstreamSpacesStream({
      compress: false,
      service: SERVICE,
      fetch: archive.fetch,
    })
    expect(
      seqs(await collect(stream.snapshot(board, { beforeSeq: 5 }))),
    ).toEqual([4, 5])
    expect(archive.plans[0]).toEqual({ beforeSeq: 5 })
    expect(archive.plans[0]).not.toHaveProperty('protocolVersion')
    expect(
      await collect(stream.snapshot(board, { afterSeq: 5, beforeSeq: 5 })),
    ).toEqual([])
    expect(
      await collect(stream.snapshot(board, { afterSeq: 5, beforeSeq: 3 })),
    ).toEqual([])
    expect(archive.plans).toHaveLength(1)
    expect(archive.urls).toHaveLength(2)
  })

  // S5
  it.each<[string, SnapshotFilters]>([
    ['without a filter', {}],
    ['with an NSID filter', { collections: ['com.example.note'] }],
    ['with a schema filter', { collections: [note] }],
  ])(
    "skips and reports DAG-CBOR records that are not $type'd atproto data, %s",
    async (_label, options) => {
      const archive = fakeArchive({
        pages: [
          {
            plannedThroughSeq: 4,
            sealedTipSeq: 4,
            segments: [blocksEntry('seg.jss', 1, 4, 1)],
          },
        ],
        blocks: {
          'seg.jss': [
            blockFrame([
              rows.create(1, { payload: floatNoteCbor }),
              rows.create(2, { payload: cbor({ text: 'no $type' }) }),
              rows.create(3, { payload: new Uint8Array([0xff]) }),
              rows.create(4),
            ]),
          ],
        },
      })
      const errors: Error[] = []
      const events = await collect(
        new JetstreamSpacesStream({
          compress: false,
          service: SERVICE,
          fetch: archive.fetch,
        }).snapshot(board, { ...options, onError: (e) => errors.push(e) }),
      )
      expect(seqs(events)).toEqual([4])
      expect(errors.map((e) => e instanceof RecordValidationError)).toEqual([
        true,
        true,
        true,
      ])
      expect(errors.map((e) => (e as RecordValidationError).seq)).toEqual([
        1, 2, 3,
      ])
    },
  )

  // S5
  it('yields records failing their schema, and skips and reports untyped ones', async () => {
    const archive = fakeArchive({
      pages: [
        {
          plannedThroughSeq: 3,
          sealedTipSeq: 3,
          segments: [blocksEntry('seg.jss', 1, 3, 1)],
        },
      ],
      blocks: {
        'seg.jss': [
          blockFrame([
            rows.create(1, {
              payload: cbor({ $type: note.$type, text: 'x'.repeat(21) }),
            }),
            rows.create(2),
            rows.create(3, { payload: cbor({ text: 'no $type' }) }),
          ]),
        ],
      },
    })
    const stream = new JetstreamSpacesStream({
      compress: false,
      service: SERVICE,
      fetch: archive.fetch,
    })
    const errors: Error[] = []
    const events = await collect(
      stream.snapshot(board, {
        collections: [note],
        onError: (e) => errors.push(e),
      }),
    )
    expect(seqs(events)).toEqual([1, 2])
    const [invalid] = events
    expect(
      invalid?.kind === 'commit' &&
        invalid.commit.operation !== 'delete' &&
        invalid.commit.validationError?.name,
    ).toBe('LexValidationError')
    expect(errors).toHaveLength(1)
    expect(errors[0]).toBeInstanceOf(RecordValidationError)
    expect((errors[0] as RecordValidationError).seq).toBe(3)
  })

  // S32
  it('re-plans the residual range after a download failure, without gaps or duplicates', async () => {
    let failures = 0
    const archive = fakeArchive({
      pages: (body) => ({
        plannedThroughSeq: 4,
        sealedTipSeq: 4,
        segments:
          (body['afterSeq'] ?? 0) === 0
            ? [blocksEntry('seg.jss', 1, 4, 2)]
            : [
                {
                  ...blocksEntry('seg.jss', 1, 4, 2),
                  blocks: [{ first: 1, last: 1 }],
                },
              ],
      }),
      blocks: {
        'seg.jss': [
          blockFrame([rows.create(1), rows.create(2)]),
          blockFrame([rows.create(3), rows.create(4)]),
        ],
      },
      fail: (url) =>
        url.searchParams.get('blockIndex') === '1' && failures++ === 0
          ? new Response('busy', { status: 503 })
          : undefined,
    })
    const stream = new JetstreamSpacesStream({
      compress: false,
      service: SERVICE,
      fetch: archive.fetch,
      retry: noRetry,
    })
    const errors: Error[] = []
    const events = await collect(
      stream.snapshot(board, { onError: (e) => errors.push(e) }),
    )
    expect(seqs(events)).toEqual([1, 2, 3, 4])
    expect(errors).toHaveLength(1)
    expect(errors[0]).toBeInstanceOf(DownloadError)
    expect((errors[0] as DownloadError).entry?.name).toBe('seg.jss')
    expect(archive.plans.map((p) => p['afterSeq'])).toEqual([undefined, 2])
  })

  // S33
  it('fails with ArchiveChangedError when the sealed tip moves back mid-read', async () => {
    const archive = fakeArchive({
      pages: [
        { plannedThroughSeq: 2, sealedTipSeq: 100 },
        { plannedThroughSeq: 3, sealedTipSeq: 3 },
      ],
    })
    const stream = new JetstreamSpacesStream({
      compress: false,
      service: SERVICE,
      fetch: archive.fetch,
    })
    const error = await collect(stream.snapshot(board)).catch((e: unknown) => e)
    expect(error).toBeInstanceOf(ArchiveChangedError)
    expect(error).toMatchObject({ expectedSeq: 100, receivedSeq: 3 })
  })

  // S33
  it('ends normally when the signal aborts', async () => {
    const controller = new AbortController()
    const archive = fakeArchive({
      pages: [
        {
          plannedThroughSeq: 3,
          sealedTipSeq: 3,
          segments: [blocksEntry('seg.jss', 1, 3, 3)],
        },
      ],
      blocks: {
        'seg.jss': [
          blockFrame([rows.create(1)]),
          blockFrame([rows.create(2)]),
          blockFrame([rows.create(3)]),
        ],
      },
    })
    const stream = new JetstreamSpacesStream({
      compress: false,
      service: SERVICE,
      fetch: archive.fetch,
    })
    const seen: number[] = []
    for await (const event of stream.snapshot(board, {
      signal: controller.signal,
    })) {
      seen.push(event.seq)
      controller.abort()
    }
    expect(seen).toEqual([1])
  })
})

describe(JetstreamSpacesStream.prototype.replay, () => {
  const archive = () =>
    fakeArchive({
      pages: [
        {
          plannedThroughSeq: 3,
          sealedTipSeq: 3,
          segments: [blocksEntry('seg.jss', 1, 3, 1)],
        },
      ],
      blocks: {
        'seg.jss': [blockFrame([rows.create(1), rows.create(2), rows.sync(3)])],
      },
    })

  // S37
  it('backfills the whole archive, then hands off to live at the sealed tip', async () => {
    const a = archive()
    const { transport, urls } = scriptedTransport([
      [syncFrame(3), commitFrame(4), accountFrame(5)],
    ])
    const stream = new JetstreamSpacesStream({
      compress: false,
      service: SERVICE,
      fetch: a.fetch,
    })
    const events = await collect(
      stream.replay(board, { collections: [note], liveTransport: transport }),
    )
    expect(events.map((e) => [e.seq, e.kind])).toEqual([
      [1, 'commit'],
      [2, 'commit'],
      [3, 'sync'],
      [4, 'commit'],
      [5, 'account'],
    ])
    // No cursor: a full backfill from the start of the archive.
    expect(a.plans[0]).toEqual({ collections: [note.$type] })
    expect(a.plans[0]).not.toHaveProperty('protocolVersion')
    expect(urls[0]?.searchParams.get('cursor')).toBe('3')
    expect(urls[0]?.searchParams.getAll('collections')).toEqual([note.$type])
    expect(urls[0]?.searchParams.getAll('spaceTypes')).toEqual([board.nsid])
  })

  // S38
  it('goes live from a cursor beyond the sealed tip', async () => {
    const a = archive()
    const { transport, urls } = scriptedTransport([
      [commitFrame(10), commitFrame(11)],
    ])
    const stream = new JetstreamSpacesStream({
      compress: false,
      service: SERVICE,
      fetch: a.fetch,
    })
    const events = await collect(
      stream.replay(board, { afterSeq: 10, liveTransport: transport }),
    )
    expect(seqs(events)).toEqual([11])
    expect(urls[0]?.searchParams.get('cursor')).toBe('10')
  })

  // S39
  it('fails with ArchiveChangedError when live answers below the cutover', async () => {
    const a = archive()
    const { transport } = scriptedTransport([[commitFrame(2)]])
    const stream = new JetstreamSpacesStream({
      compress: false,
      service: SERVICE,
      fetch: a.fetch,
    })
    const cursor = new MemoryCursorStore()
    await cursor.save(500)
    const error = await collect(
      stream.replay(board, { cursor, liveTransport: transport }),
    ).catch((e: unknown) => e)
    expect(error).toBeInstanceOf(ArchiveChangedError)
    expect(error).toMatchObject({ expectedSeq: 500, receivedSeq: 2 })
  })

  // S40
  it('re-reads the archive after CursorTooOld, then reconnects', async () => {
    let sealedTip = 3
    const a = fakeArchive({
      pages: (body) => ({
        plannedThroughSeq: sealedTip,
        sealedTipSeq: sealedTip,
        segments:
          body['afterSeq'] === undefined
            ? [blocksEntry('seg_a.jss', 1, 3, 1)]
            : [blocksEntry('seg_b.jss', 4, 5, 1)],
      }),
      blocks: {
        'seg_a.jss': [
          blockFrame([rows.create(1), rows.create(2), rows.create(3)]),
        ],
        'seg_b.jss': [blockFrame([rows.create(4), rows.create(5)])],
      },
    })
    let connects = 0
    const urls: URL[] = []
    const transport: LiveTransport = {
      async *stream(getUrl) {
        urls.push(new URL(await getUrl()))
        if (connects++ === 0) {
          // The archive sealed further while the client was reading it.
          sealedTip = 5
          throw new HandshakeRejectedError(400, new Headers())
        }
        yield commitFrame(5)
        yield commitFrame(6)
      },
    }
    const stream = new JetstreamSpacesStream({
      compress: false,
      service: SERVICE,
      fetch: a.fetch,
    })
    const events = await collect(
      stream.replay(board, { liveTransport: transport }),
    )
    expect(seqs(events)).toEqual([1, 2, 3, 4, 5, 6])
    expect(urls.map((u) => u.searchParams.get('cursor'))).toEqual(['3', '5'])
  })

  // S41
  it('ends at beforeSeq after the archive when the sealed tip reaches it', async () => {
    const a = archive()
    const { transport, urls } = scriptedTransport([[commitFrame(4)]])
    const stream = new JetstreamSpacesStream({
      compress: false,
      service: SERVICE,
      fetch: a.fetch,
    })
    const events = await collect(
      stream.replay(board, {
        afterSeq: 0,
        beforeSeq: 3,
        liveTransport: transport,
      }),
    )
    expect(seqs(events)).toEqual([1, 2, 3])
    expect(urls).toHaveLength(0)
  })

  // S41
  it('ends at beforeSeq on the live tail, subscribing unfiltered', async () => {
    const a = archive()
    const { transport, urls } = scriptedTransport([
      [
        commitFrame(4),
        commitFrame(5, { collection: 'com.example.cheer' }),
        commitFrame(6),
        commitFrame(7),
      ],
    ])
    const stream = new JetstreamSpacesStream({
      compress: false,
      service: SERVICE,
      fetch: a.fetch,
    })
    const events = await collect(
      stream.replay(board, {
        afterSeq: 0,
        beforeSeq: 5,
        collections: [note],
        kinds: ['commit'],
        liveTransport: transport,
      }),
    )
    expect(seqs(events)).toEqual([1, 2, 4])
    expect(urls[0]?.searchParams.get('cursor')).toBe('3')
    expect(urls[0]?.searchParams.has('collections')).toBe(false)
    expect(urls[0]?.searchParams.has('spaceTypes')).toBe(false)
    expect(urls[0]?.searchParams.has('kinds')).toBe(false)
  })
})

describe('JetstreamSpacesRunner archive modes', () => {
  const indexer = (seen: number[]) =>
    new JetstreamSpacesIndexer(board)
      .commit(note, { put: (e) => void seen.push(e.seq), del: () => {} })
      .space({
        deleted: () => {},
        authorRemoved: () => {},
        authorReset: (e) => void seen.push(e.seq),
      })
      .account((e) => void seen.push(e.seq))

  // S51
  it('snapshot saves the watermark, past rows of other space types', async () => {
    const a = fakeArchive({
      pages: [
        {
          plannedThroughSeq: 3,
          sealedTipSeq: 3,
          segments: [blocksEntry('seg.jss', 1, 3, 1)],
        },
      ],
      blocks: {
        'seg.jss': [
          blockFrame([
            rows.create(1),
            rows.create(2),
            rows.create(3, { space: FORUM }),
          ]),
        ],
      },
    })
    const seen: number[] = []
    const cursor = new MemoryCursorStore()
    const stream = new JetstreamSpacesStream({
      compress: false,
      service: SERVICE,
      fetch: a.fetch,
    })
    await stream.runner(indexer(seen)).snapshot({ cursor })
    expect(seen).toEqual([1, 2])
    expect(await cursor.load()).toBe(3)
    expect(a.plans[0]).toEqual({
      kinds: ['commit', 'sync', 'scope', 'account'],
      collections: [note.$type],
    })
    expect(a.plans[0]).not.toHaveProperty('protocolVersion')
  })

  // S51
  it('replay resumes from the cursor and continues live', async () => {
    const a = fakeArchive({
      pages: [
        {
          plannedThroughSeq: 3,
          sealedTipSeq: 3,
          segments: [blocksEntry('seg.jss', 1, 3, 1)],
        },
      ],
      blocks: {
        'seg.jss': [blockFrame([rows.create(1), rows.create(2), rows.sync(3)])],
      },
    })
    const { transport } = scriptedTransport([[commitFrame(4), accountFrame(5)]])
    const seen: number[] = []
    const cursor = new MemoryCursorStore()
    await cursor.save(1)
    const stream = new JetstreamSpacesStream({
      compress: false,
      service: SERVICE,
      fetch: a.fetch,
    })
    await stream
      .runner(indexer(seen))
      .replay({ cursor, liveTransport: transport })
    expect(seen).toEqual([2, 3, 4, 5])
    expect(await cursor.load()).toBe(5)
    expect(a.plans[0]?.['afterSeq']).toBe(1)
  })
})
