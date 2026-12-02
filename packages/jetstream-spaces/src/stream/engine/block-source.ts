import type { Agent } from '@atproto/lex-client'
import { DownloadError, MalformedError } from '../errors.js'
import { streamSegmentFrames } from '../segment/segment-reader.js'
import { getBlock, streamSegment } from '../xrpc/download.js'
import type { PlanEntry } from '../xrpc/plan.js'
import type { RetryPolicy } from '../xrpc/retry.js'

export interface BlockChunk {
  entryIndex: number
  entry: PlanEntry
  frame: Uint8Array
}

export interface BlockSourceOpts {
  agent: Agent
  entries: PlanEntry[]
  signal?: AbortSignal | undefined
  outstandingHwmBytes?: number | undefined
  tailHwmBytes?: number | undefined
  blockConcurrency?: number | undefined
  retry?: RetryPolicy | undefined
}

const DEFAULT_HWM = 32 * 1024 * 1024

// A "download" is one segment file or one block. The plan's downloads are
// processed in strict order (the "head"), each yielding its frames in order,
// while eligible next downloads are prefetched (the "tails") so the
// head-to-next handoff has no network gap. At most one segment and at most
// blockConcurrency blocks are in flight. Plan entries partition seq space
// ascending, so frames come out in seq order with no reorder buffer.
type Download =
  | { kind: 'segment'; entryIndex: number; entry: PlanEntry }
  | { kind: 'block'; entryIndex: number; entry: PlanEntry; blockIndex: number }

export async function* blockSource(
  opts: BlockSourceOpts,
): AsyncGenerator<BlockChunk> {
  const { agent, entries, signal, retry } = opts
  const outstandingHwm = opts.outstandingHwmBytes ?? DEFAULT_HWM
  const tailHwm = opts.tailHwmBytes ?? DEFAULT_HWM
  const maxBlocks = Math.max(1, opts.blockConcurrency ?? 4)

  // Flatten the plan into ordered downloads. An unknown mode throws: skipping
  // the entry would drop its seq range while the plan cursor moves past it.
  const downloads: Download[] = []
  entries.forEach((entry, entryIndex) => {
    if (entry.mode === 'segment') {
      downloads.push({ kind: 'segment', entryIndex, entry })
    } else if (entry.mode === 'blocks') {
      for (const br of entry.blocks ?? []) {
        for (let b = br.first; b <= br.last; b++) {
          downloads.push({ kind: 'block', entryIndex, entry, blockIndex: b })
        }
      }
    } else {
      throw new MalformedError(
        `unknown plan entry mode ${JSON.stringify(entry.mode)} (segment ${entry.name})`,
      )
    }
  })

  // Ordered frames for a single download. A download error propagates: it
  // surfaces from the head's drain() at its ordered position, so the
  // consumer can recover without a gap.
  async function* framesOf(d: Download): AsyncGenerator<Uint8Array> {
    if (d.kind === 'segment') {
      yield* streamSegmentFrames(
        streamSegment(agent, d.entry.name, signal, retry),
      )
    } else {
      yield await getBlock(agent, d.entry.name, d.blockIndex, signal, retry)
    }
  }

  // A single-slot look-ahead: once constructed it pumps the download's
  // frames into a buffer, pausing at limitBytes (byte-based backpressure)
  // and resuming as drain() consumes. The same object serves as the head.
  class Prefetch {
    readonly d: Download
    readonly #buf: Uint8Array[] = []
    readonly #limitBytes: number
    readonly #pump: Promise<void>
    #bytes = 0
    #done = false
    #err: unknown = undefined
    // Woken on every buffer transition (push, finish, consume).
    #wake: (() => void) | null = null

    constructor(d: Download, limitBytes: number) {
      this.d = d
      this.#limitBytes = limitBytes
      this.#pump = this.#run()
    }

    #notify() {
      const w = this.#wake
      this.#wake = null
      w?.()
    }

    #wait(): Promise<void> {
      return new Promise<void>((resolve) => {
        this.#wake = resolve
      })
    }

    async #run(): Promise<void> {
      try {
        for await (const f of framesOf(this.d)) {
          this.#buf.push(f)
          this.#bytes += f.length
          this.#notify()
          while (this.#bytes >= this.#limitBytes && !signal?.aborted) {
            await this.#wait()
          }
        }
      } catch (e) {
        // Kept so the pump never rejects unhandled; drain() rethrows it in
        // order after the buffered frames.
        this.#err = e
      } finally {
        this.#done = true
        this.#notify()
      }
    }

    // Buffered frames in order, awaiting the pump for more, until the
    // download is exhausted.
    async *drain(): AsyncGenerator<Uint8Array> {
      for (;;) {
        const f = this.#buf.shift()
        if (f) {
          this.#bytes -= f.length
          this.#notify() // room freed: the pump may resume
          yield f
          continue
        }
        if (this.#done) {
          if (this.#err) throw this.#err
          return
        }
        await this.#wait()
      }
    }

    // Let the pump finish without emitting (the drop path: abort, or healthy
    // tails after the head failed). A tail's own error is swallowed: it is
    // not the ordered failure being reported.
    async settle(): Promise<void> {
      try {
        for await (const _f of this.drain()) void _f
      } catch {
        // dropped prefetch
      }
      await this.#pump
    }
  }

  if (signal?.aborted || downloads.length === 0) return

  // window[0] is the head: it drains fully before being dequeued. Budgets
  // bound the in-flight set; `next` is the first download not launched.
  const window: Prefetch[] = []
  let next = 0
  const countKind = (kind: Download['kind']): number =>
    window.reduce((n, p) => (p.d.kind === kind ? n + 1 : n), 0)

  // Admit consecutive downloads while each one's budget allows; stop at the
  // first that would exceed it (never skip past: order must hold).
  const fill = () => {
    while (next < downloads.length) {
      const d = downloads[next] as Download
      if (
        d.kind === 'segment'
          ? countKind('segment') >= 1
          : countKind('block') >= maxBlocks
      ) {
        break
      }
      window.push(
        new Prefetch(d, window.length === 0 ? outstandingHwm : tailHwm),
      )
      next++
    }
  }

  fill()
  try {
    while (window.length > 0) {
      if (signal?.aborted) return
      const head = window[0] as Prefetch
      fill()
      try {
        for await (const frame of head.drain()) {
          if (signal?.aborted) return
          yield { entryIndex: head.d.entryIndex, entry: head.d.entry, frame }
        }
      } catch (err) {
        // The head failed after a clean ascending prefix: drop it, let the
        // finally settle the tails, and rethrow in order, annotated with the
        // failed plan entry (the one place it is known).
        window.shift()
        throw err instanceof DownloadError && !err.entry
          ? new DownloadError(err.message, {
              entry: head.d.entry,
              status: err.status,
              cause: err,
            })
          : err
      }
      window.shift()
      fill()
    }
  } finally {
    // On every exit (completion, abort, head error, consumer abandonment),
    // settle in-flight prefetches so no pump stays parked at its limit.
    for (let p = window.shift(); p; p = window.shift()) await p.settle()
  }
}
