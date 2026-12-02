import { describe, expect, it } from 'vitest'
import {
  CommitTracker,
  trackedStream,
} from '../../src/stream/commit-tracker.js'
import {
  type CursorStore,
  MemoryCursorStore,
} from '../../src/stream/cursor-store.js'
import type { EventBatch, SeqEvent } from '../../src/stream/events.js'
import { JetstreamSpacesIndexer } from '../../src/stream/indexer.js'
import { JetstreamSpacesStream } from '../../src/stream/stream.js'
import {
  FORUM,
  accountFrame,
  board,
  commitFrame,
  note,
  scriptedTransport,
  syncFrame,
} from '../fixtures/stream.js'

class RecordingStore implements CursorStore {
  readonly saved: number[] = []
  #value: number | undefined

  constructor(value?: number) {
    this.#value = value
  }

  async load() {
    return this.#value
  }

  async save(seq: number) {
    this.#value = seq
    this.saved.push(seq)
  }
}

const stream = new JetstreamSpacesStream({
  service: 'http://127.0.0.1:3002',
  compress: false,
})

function indexer(put: (seq: number) => unknown = () => {}) {
  return new JetstreamSpacesIndexer(board)
    .commit(note, { put: (e) => put(e.seq), del: () => {} })
    .space({
      deleted: () => {},
      authorRemoved: () => {},
      authorReset: () => {},
    })
    .account(() => {})
}

describe('JetstreamSpacesRunner', () => {
  // S47
  it('asks for the registered collections and the four kinds, and saves the watermark', async () => {
    const { transport, urls } = scriptedTransport([
      [commitFrame(4), syncFrame(5), accountFrame(6)],
    ])
    const cursor = new RecordingStore(3)
    await stream.runner(indexer()).live({ cursor, liveTransport: transport })
    const [url] = urls
    expect(url?.searchParams.get('cursor')).toBe('3')
    expect(url?.searchParams.getAll('collections')).toEqual([note.$type])
    expect(url?.searchParams.getAll('spaceTypes')).toEqual([board.nsid])
    expect(url?.searchParams.getAll('kinds')).toEqual([
      'commit',
      'sync',
      'scope',
      'account',
    ])
    expect(await cursor.load()).toBe(6)
  })

  // S48
  it('advances the watermark past events of other space types', async () => {
    const { transport } = scriptedTransport([
      [commitFrame(1), commitFrame(2, { space: FORUM })],
    ])
    const seen: number[] = []
    const cursor = new MemoryCursorStore()
    await stream
      .runner(indexer((seq) => seen.push(seq)))
      .live({ cursor, liveTransport: transport })
    expect(seen).toEqual([1])
    expect(await cursor.load()).toBe(2)
  })

  // S49
  it('flushes the watermark when a handler throws', async () => {
    const { transport } = scriptedTransport([
      [commitFrame(1), commitFrame(2), commitFrame(3)],
    ])
    const cursor = new MemoryCursorStore()
    const failure = new Error('db down')
    await expect(
      stream
        .runner(
          indexer((seq) => {
            if (seq === 2) throw failure
          }),
        )
        .live({ cursor, liveTransport: transport }),
    ).rejects.toBe(failure)
    expect(await cursor.load()).toBe(1)
  })

  // S49
  it('saves nothing when the first handler fails', async () => {
    const { transport } = scriptedTransport([[commitFrame(4), commitFrame(5)]])
    const cursor = new RecordingStore(3)
    const failure = new Error('db down')
    await expect(
      stream
        .runner(
          indexer(() => {
            throw failure
          }),
        )
        .live({ cursor, liveTransport: transport }),
    ).rejects.toBe(failure)
    expect(cursor.saved).toEqual([])
    expect(await cursor.load()).toBe(3)
  })

  // S49
  it('resolves after the signal aborts, once in-flight handlers settle', async () => {
    const controller = new AbortController()
    const { transport } = scriptedTransport([
      [commitFrame(1), commitFrame(2), commitFrame(3)],
    ])
    const settled: number[] = []
    const cursor = new MemoryCursorStore()
    await stream
      .runner(
        indexer(async (seq) => {
          if (seq === 2) controller.abort()
          await new Promise((resolve) => setTimeout(resolve, 5))
          settled.push(seq)
        }),
      )
      .live({ cursor, liveTransport: transport, signal: controller.signal })
    expect(settled.sort()).toEqual([1, 2])
    expect(await cursor.load()).toBe(2)
  })
})

describe('cursor tracking', () => {
  const ev = (seq: number): SeqEvent => ({ seq })
  async function* batches(...bs: EventBatch<SeqEvent>[]) {
    yield* bs
  }

  // S47
  it('saves only the highest contiguous completed seq', async () => {
    const store = new RecordingStore()
    const ts = trackedStream(
      batches({ events: [ev(1), ev(2), ev(3)], lastCursor: 3 }),
      store,
    )
    for await (const _ of ts.stream) void _
    ts.ack(ev(1))
    ts.ack(ev(3))
    await ts.flush()
    expect(store.saved.at(-1)).toBe(1)
    ts.ack(ev(2))
    await ts.flush()
    expect(store.saved.at(-1)).toBe(3)
  })

  // S48
  it('counts a filtered tail as done once its predecessors are', async () => {
    const store = new RecordingStore()
    const ts = trackedStream(
      batches(
        { events: [ev(1)], lastCursor: 4 },
        { events: [], lastCursor: 9 },
      ),
      store,
    )
    for await (const _ of ts.stream) void _
    await ts.flush()
    expect(store.saved).toEqual([])
    ts.ack(ev(1))
    await ts.flush()
    expect(store.saved.at(-1)).toBe(9)
  })

  // S49
  it('never saves when nothing completed', async () => {
    const store = new RecordingStore(42)
    const tracker = new CommitTracker(store)
    tracker.track(43)
    await tracker.flush()
    expect(store.saved).toEqual([])
    expect(tracker.watermark()).toBe(0)
  })

  // S49
  it('coalesces saves requested during a slow save', async () => {
    const saved: number[] = []
    let release: () => void = () => {}
    const store: CursorStore = {
      load: async () => undefined,
      save: async (seq) => {
        saved.push(seq)
        if (saved.length === 1) {
          await new Promise<void>((resolve) => (release = resolve))
        }
      },
    }
    const tracker = new CommitTracker(store)
    for (const seq of [1, 2, 3, 4]) tracker.track(seq)
    tracker.done(1)
    tracker.done(2)
    tracker.done(3)
    tracker.done(4)
    release()
    await tracker.flush()
    expect(saved).toEqual([1, 4])
  })
})
