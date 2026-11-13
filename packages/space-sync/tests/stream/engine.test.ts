import { buildAgent } from '@atproto/lex-client'
import { describe, expect, it } from 'vitest'
import { blockSource } from '../../src/stream/engine/block-source.js'
import { type PlanPin, planPages } from '../../src/stream/engine/planner.js'
import { ArchiveChangedError, DownloadError } from '../../src/stream/errors.js'
import type { Plan, PlanEntry } from '../../src/stream/xrpc/plan.js'
import {
  type PlanPage,
  blockFrame,
  blocksEntry,
  fakeArchive,
  rows,
  sealedSegment,
  segmentEntry,
} from '../fixtures/stream-archive.js'

const SERVICE = 'http://127.0.0.1:3002'
const agent = (fetch: typeof globalThis.fetch) =>
  buildAgent({ service: SERVICE, fetch })

async function pages(
  archivePages: PlanPage[] | ((body: Record<string, unknown>) => PlanPage),
  opts: { afterSeq?: number; beforeSeq?: number; pin?: PlanPin } = {},
) {
  const archive = fakeArchive({ pages: archivePages })
  const out: Plan[] = []
  for await (const page of planPages({
    agent: agent(archive.fetch),
    collections: [],
    afterSeq: opts.afterSeq ?? 0,
    beforeSeq: opts.beforeSeq,
    pin: opts.pin ?? {},
  })) {
    out.push(page)
  }
  return { out, plans: archive.plans }
}

describe('planPages', () => {
  // S34
  it('yields one page for an empty archive', async () => {
    const { out } = await pages([{ plannedThroughSeq: 0, sealedTipSeq: 0 }])
    expect(out).toHaveLength(1)
  })

  // S28
  it('pins the first sealed tip as beforeSeq for later pages', async () => {
    const pin: PlanPin = {}
    const { out, plans } = await pages(
      [
        { plannedThroughSeq: 10, sealedTipSeq: 30 },
        { plannedThroughSeq: 20, sealedTipSeq: 30 },
        { plannedThroughSeq: 30, sealedTipSeq: 30 },
      ],
      { pin },
    )
    expect(out).toHaveLength(3)
    expect(plans.map((p) => [p['afterSeq'], p['beforeSeq']])).toEqual([
      [undefined, undefined],
      [10, 30],
      [20, 30],
    ])
    expect(pin.sealedTip).toBe(30)
  })

  // S31
  it('forwards the caller beforeSeq on page 1 and caps the pinned tip by it', async () => {
    const { plans } = await pages(
      [
        // A server ignoring beforeSeq must not make us page past it.
        { plannedThroughSeq: 5, sealedTipSeq: 100 },
        { plannedThroughSeq: 8, sealedTipSeq: 100 },
      ],
      { beforeSeq: 8 },
    )
    expect(plans.map((p) => [p['afterSeq'], p['beforeSeq']])).toEqual([
      [undefined, 8],
      [5, 8],
    ])
  })

  // S34
  it('accepts a first sealed tip below afterSeq (a cursor from the live tail)', async () => {
    const { out, plans } = await pages(
      [{ plannedThroughSeq: 20, sealedTipSeq: 20 }],
      { afterSeq: 50 },
    )
    expect(out).toHaveLength(1)
    expect(plans[0]?.['afterSeq']).toBe(50)
  })

  // S31
  it('plans nothing for an empty window', async () => {
    const { out, plans } = await pages([], { afterSeq: 9, beforeSeq: 9 })
    expect(out).toEqual([])
    expect(plans).toEqual([])
  })

  // S34
  it('throws if the cursor fails to advance', async () => {
    await expect(
      pages([
        { plannedThroughSeq: 10, sealedTipSeq: 30 },
        { plannedThroughSeq: 10, sealedTipSeq: 30 },
      ]),
    ).rejects.toThrow(/made no progress/)
  })

  // S33
  it('detects a sealed tip moving back, within a read and across its re-plans', async () => {
    await expect(
      pages([
        { plannedThroughSeq: 10, sealedTipSeq: 30 },
        { plannedThroughSeq: 12, sealedTipSeq: 12 },
      ]),
    ).rejects.toBeInstanceOf(ArchiveChangedError)
    const error = await pages([{ plannedThroughSeq: 7, sealedTipSeq: 7 }], {
      afterSeq: 5,
      pin: { sealedTip: 30 },
    }).catch((err: unknown) => err)
    expect(error).toBeInstanceOf(ArchiveChangedError)
    expect(error).toMatchObject({ expectedSeq: 30, receivedSeq: 7 })
  })
})

describe('blockSource', () => {
  const frame = (n: number) => new Uint8Array([n])

  /** A fetch serving frames by segment, tracking concurrent downloads. */
  function server(opts: { delayMs?: number; fail?: (url: URL) => boolean }) {
    let active = 0
    let peak = 0
    const order: string[] = []
    const fetchImpl = (async (url: URL) => {
      active++
      peak = Math.max(peak, active)
      try {
        await new Promise((resolve) => setTimeout(resolve, opts.delayMs ?? 1))
        if (opts.fail?.(url)) return new Response('nope', { status: 400 })
        const index = Number(url.searchParams.get('blockIndex'))
        order.push(`${url.searchParams.get('segment')}#${index}`)
        return new Response(frame(index))
      } finally {
        active--
      }
    }) as unknown as typeof fetch
    return { fetchImpl, peak: () => peak, order }
  }

  async function frames(
    entries: PlanEntry[],
    fetchImpl: typeof fetch,
    blockConcurrency?: number,
  ) {
    const out: number[] = []
    for await (const chunk of blockSource({
      agent: agent(fetchImpl),
      entries,
      blockConcurrency,
      retry: { maxAttempts: 1 },
    })) {
      out.push(chunk.frame[0] as number)
    }
    return out
  }

  // S35
  it('emits frames in plan order while prefetching up to blockConcurrency', async () => {
    const s = server({ delayMs: 3 })
    const out = await frames([blocksEntry('a.jss', 1, 9, 6)], s.fetchImpl, 3)
    expect(out).toEqual([0, 1, 2, 3, 4, 5])
    expect(s.peak()).toBe(3)
  })

  // S35
  it('degrades to serial downloads with blockConcurrency 1', async () => {
    const s = server({})
    await frames([blocksEntry('a.jss', 1, 9, 4)], s.fetchImpl, 1)
    expect(s.peak()).toBe(1)
  })

  // S35
  it('surfaces a download error in order, annotated with its entry', async () => {
    const s = server({
      fail: (url) => url.searchParams.get('blockIndex') === '2',
    })
    const seen: number[] = []
    const error = await (async () => {
      for await (const chunk of blockSource({
        agent: agent(s.fetchImpl),
        entries: [blocksEntry('a.jss', 1, 9, 4)],
        retry: { maxAttempts: 1 },
      })) {
        seen.push(chunk.frame[0] as number)
      }
    })().catch((err: unknown) => err)
    expect(seen).toEqual([0, 1])
    expect(error).toBeInstanceOf(DownloadError)
    expect((error as DownloadError).entry?.name).toBe('a.jss')
  })

  // S35
  it('rejects an unknown plan entry mode instead of skipping its range', async () => {
    const s = server({})
    await expect(
      frames(
        [{ ...segmentEntry('a.jss', 1, 2), mode: 'carrier-pigeon' }],
        s.fetchImpl,
      ),
    ).rejects.toThrow(/unknown plan entry mode/)
  })

  // S35
  it('settles in-flight prefetches when the consumer stops early', async () => {
    const s = server({ delayMs: 2 })
    for await (const chunk of blockSource({
      agent: agent(s.fetchImpl),
      entries: [blocksEntry('a.jss', 1, 9, 6)],
      blockConcurrency: 4,
    })) {
      if (chunk.frame[0] === 0) break
    }
    // The break returned once the window's four downloads settled; nothing
    // past the window was started.
    expect(s.order.sort()).toEqual(['a.jss#0', 'a.jss#1', 'a.jss#2', 'a.jss#3'])
  })

  /**
   * A fetch holding every download until the test opens its gate: segments
   * by name, blocks as `<segment>#<index>` (answered with that index).
   */
  function gatedServer(segments: Record<string, Uint8Array> = {}) {
    const started: string[] = []
    const gates = new Map<string, () => void>()
    const fetchImpl = (async (input: string | URL | Request) => {
      const url = new URL(input instanceof Request ? input.url : String(input))
      const segment = url.searchParams.get('name')
      const name =
        segment ??
        `${url.searchParams.get('segment')}#${url.searchParams.get('blockIndex')}`
      started.push(name)
      await new Promise<void>((resolve) => gates.set(name, resolve))
      return segment === null
        ? new Response(
            new Uint8Array([Number(url.searchParams.get('blockIndex'))]),
          )
        : new Response(segments[segment]?.slice(), {
            headers: { etag: '"1"' },
          })
    }) as unknown as typeof fetch
    const open = (name: string) => {
      const gate = gates.get(name)
      if (!gate) throw new Error(`${name} not started`)
      gate()
    }
    return { fetchImpl, started, open }
  }

  // Lets every pending callback run: what has not started by then is held.
  const settle = async () => {
    for (let i = 0; i < 5; i++) {
      await new Promise((resolve) => setImmediate(resolve))
    }
  }

  // S35
  it('admits downloads in plan order, one segment and blockConcurrency blocks at a time, never skipping ahead', async () => {
    const s1 = [blockFrame([rows.create(1)]), blockFrame([rows.create(2)])]
    const s2 = [blockFrame([rows.create(3)])]
    const s = gatedServer({
      's1.jss': sealedSegment(s1),
      's2.jss': sealedSegment(s2),
    })
    const iterator = blockSource({
      agent: agent(s.fetchImpl),
      entries: [
        segmentEntry('s1.jss', 1, 2),
        segmentEntry('s2.jss', 3, 3),
        blocksEntry('b.jss', 4, 9, 4),
      ],
      blockConcurrency: 2,
      retry: { maxAttempts: 1 },
    })[Symbol.asyncIterator]()
    const frames: Uint8Array[] = []
    const pull = async () => {
      const result = await iterator.next()
      if (!result.done) frames.push(result.value.frame)
    }

    let pending = pull()
    await settle()
    // The second segment waits for the segment slot, and the blocks behind
    // it may not skip ahead.
    expect(s.started).toEqual(['s1.jss'])
    s.open('s1.jss')
    await pending
    await pull()
    expect(frames).toEqual(s1)
    expect(s.started).toEqual(['s1.jss'])

    // s1 is drained: s2 and two blocks start; the third block waits.
    pending = pull()
    await settle()
    expect(s.started).toEqual(['s1.jss', 's2.jss', 'b.jss#0', 'b.jss#1'])
    // Blocks finishing first are still delivered after the segment ahead.
    s.open('b.jss#0')
    s.open('b.jss#1')
    await settle()
    expect(s.started).toHaveLength(4)
    s.open('s2.jss')
    await pending
    expect(frames.slice(2)).toEqual(s2)

    await pull() // b.jss#0
    expect(s.started).toHaveLength(4)
    pending = pull() // b.jss#1, freeing b.jss#0's slot
    await pending
    await settle()
    expect(s.started).toEqual([
      's1.jss',
      's2.jss',
      'b.jss#0',
      'b.jss#1',
      'b.jss#2',
    ])
    s.open('b.jss#2')
    pending = pull()
    await settle()
    s.open('b.jss#3')
    await pending
    await pull()
    expect((await iterator.next()).done).toBe(true)
    expect(frames.slice(3).map((frame) => frame[0])).toEqual([0, 1, 2, 3])
  })

  // S35
  it('lets in-flight prefetches settle before an early stop returns', async () => {
    const s = gatedServer()
    const iterator = blockSource({
      agent: agent(s.fetchImpl),
      entries: [blocksEntry('a.jss', 1, 9, 6)],
      blockConcurrency: 4,
    })[Symbol.asyncIterator]()
    const first = iterator.next()
    await settle()
    expect(s.started).toEqual(['a.jss#0', 'a.jss#1', 'a.jss#2', 'a.jss#3'])
    s.open('a.jss#0')
    expect((await first).value?.frame[0]).toBe(0)

    let returned = false
    const stopping = iterator.return(undefined).then(() => (returned = true))
    s.open('a.jss#1')
    s.open('a.jss#2')
    await settle()
    expect(returned).toBe(false)
    s.open('a.jss#3')
    await stopping
    // Nothing past the window was started.
    expect(s.started).toEqual(['a.jss#0', 'a.jss#1', 'a.jss#2', 'a.jss#3'])
  })
})
