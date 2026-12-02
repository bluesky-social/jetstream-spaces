import type { Agent } from '@atproto/lex-client'
import type { DidString } from '@atproto/syntax'
import { DownloadError } from '../errors.js'
import type { DecodedEvent, EventBatch, Kind } from '../events.js'
import { backfillBatches } from '../engine/backfill-pipeline.js'
import { type PlanPin, planPages } from '../engine/planner.js'
import { makeSelector } from '../engine/selector.js'
import type { WireRecord } from '../records.js'
import { SegKind } from '../segment/kind.js'
import type { RetryPolicy } from '../xrpc/retry.js'
import type { DictionaryCache } from './dictionary.js'
import { liveEvents } from './source.js'
import { type LiveTransport, handshakeRejectionStatus } from './transport.js'

export interface ArchiveReadParams {
  /** The service root: the live phase subscribes on its origin. */
  service: string
  /** Archive requests: the service URL and the stream's `fetch`. */
  agent: Agent
  spaceType: string
  collections: readonly string[]
  dids?: readonly DidString[] | undefined
  kinds?: readonly Kind[] | undefined
  /** Exclusive lower bound; 0 reads the archive from its start. */
  afterSeq: number
  /** Inclusive upper bound. */
  beforeSeq?: number | undefined
  outstandingHwmBytes?: number | undefined
  tailHwmBytes?: number | undefined
  blockConcurrency?: number | undefined
  signal?: AbortSignal | undefined
  onError?: ((err: Error) => void) | undefined
  maxReplans?: number | undefined
  retry?: RetryPolicy | undefined
}

export interface CutoverParams extends ArchiveReadParams {
  transport?: LiveTransport | undefined
  dictionary?: DictionaryCache | undefined
  onInfo?: ((info: { name: string; message?: string }) => void) | undefined
}

/**
 * Reads the sealed archive in `(afterSeq, beforeSeq]`, one batch per block,
 * in seq order. A DownloadError re-plans the residual range from the last
 * delivered seq (reported to `onError`, bounded by `maxReplans`); the seq
 * window, advanced to each re-plan's floor, prunes rows already delivered,
 * so recovery has no gap and no duplicate. Decode errors are fatal; abort
 * ends the read normally. Returns the pinned sealed tip.
 */
export async function* archiveBatches(
  ctx: ArchiveReadParams,
  pin: PlanPin,
  replans: { count: number },
): AsyncGenerator<EventBatch<DecodedEvent<WireRecord>>, number | undefined> {
  const maxReplans = ctx.maxReplans ?? 50
  let resume = ctx.afterSeq
  let lastEmitted = resume
  const window = { afterSeq: resume, beforeSeq: ctx.beforeSeq }
  const selector = makeSelector({
    spaceType: ctx.spaceType,
    kinds: ctx.kinds,
    dids: ctx.dids,
    collections: ctx.collections,
    window,
  })
  for (;;) {
    if (ctx.signal?.aborted) return pin.sealedTip
    window.afterSeq = resume // prune re-planned rows already delivered
    try {
      for await (const page of planPages({
        agent: ctx.agent,
        kinds: ctx.kinds,
        dids: ctx.dids,
        collections: ctx.collections,
        afterSeq: resume,
        beforeSeq: ctx.beforeSeq,
        signal: ctx.signal,
        pin,
      })) {
        for await (const batch of backfillBatches({
          agent: ctx.agent,
          entries: page.segments,
          selector,
          outstandingHwmBytes: ctx.outstandingHwmBytes,
          tailHwmBytes: ctx.tailHwmBytes,
          blockConcurrency: ctx.blockConcurrency,
          signal: ctx.signal,
          retry: ctx.retry,
        })) {
          if (batch.lastCursor > lastEmitted) lastEmitted = batch.lastCursor
          yield batch
        }
      }
      return pin.sealedTip
    } catch (err) {
      if (ctx.signal?.aborted) return pin.sealedTip
      if (!(err instanceof DownloadError)) throw err
      ctx.onError?.(err)
      const prev = resume
      resume = Math.max(lastEmitted, resume)
      // Bounded by maxReplans only: a failure before any batch keeps resume
      // pinned, so keying on progress would defeat fail-once recovery.
      if (++replans.count > maxReplans) {
        throw new Error(
          `jetstream-spaces: archive re-plan made no progress (resume=${resume} prev=${prev} cycles=${replans.count})`,
          { cause: err },
        )
      }
    }
  }
}

// Within a replay's live phase only the cursor changes between connects, and
// the filters were just accepted by planSnapshot, so a refused upgrade with
// exactly 400 is read as CursorTooOld (the archive read outran the live
// retention window) and re-enters the archive. The body naming the error is
// not available through the websocket transport, only the status; a genuine
// bad request still ends the read, after maxReplans.
function isCursorTooOld(err: unknown): boolean {
  return (
    handshakeRejectionStatus(err) === 400 ||
    (err instanceof Error && err.message.includes('CursorTooOld'))
  )
}

/**
 * Archive then live, without gaps or duplicates: pages the sealed archive,
 * then tails the live stream once at `cursor = max(sealedTip, resume)`
 * (inclusive, the overlap dropped). A CursorTooOld refusal re-reads the
 * archive from the last delivered seq and reconnects.
 *
 * With `beforeSeq` the replay ends there: after the archive when its sealed
 * tip reaches it, otherwise after the live event at or past it. That live
 * phase subscribes unfiltered (filtering client-side), so the event that
 * ends it arrives as soon as the daemon has one.
 */
export async function* cutoverReplay(
  ctx: CutoverParams,
): AsyncGenerator<EventBatch<DecodedEvent<WireRecord>>> {
  if (ctx.signal?.aborted) return
  const maxReplans = ctx.maxReplans ?? 50
  const bounded = ctx.beforeSeq !== undefined
  const keep = bounded ? wireFilter(ctx) : undefined
  const pin: PlanPin = {}
  const replans = { count: 0 }
  let resume = ctx.afterSeq

  for (;;) {
    // Archive phase, from its own resume so the live phase's stays put.
    let lastEmitted = resume
    const archive = archiveBatches({ ...ctx, afterSeq: resume }, pin, replans)
    let sealedTip: number | undefined
    try {
      for (;;) {
        const next = await archive.next()
        if (next.done) {
          sealedTip = next.value
          break
        }
        if (next.value.lastCursor > lastEmitted) {
          lastEmitted = next.value.lastCursor
        }
        yield next.value
      }
    } finally {
      // Closes the archive read (and its prefetches) if the consumer stops.
      await archive.return(undefined)
    }
    if (ctx.signal?.aborted) return

    // Live phase.
    const cutover = Math.max(sealedTip ?? 0, resume, lastEmitted)
    if (ctx.beforeSeq !== undefined && cutover >= ctx.beforeSeq) return
    let lastDelivered: number | undefined
    try {
      for await (const ev of liveEvents({
        service: ctx.service,
        // A bounded phase filters client-side (see above).
        ...(keep
          ? {}
          : {
              spaceTypes: [ctx.spaceType],
              collections: ctx.collections,
              dids: ctx.dids,
              kinds: ctx.kinds,
            }),
        cursor: cutover,
        // With an empty archive (cutover 0) every seq is new.
        dedupFloor: cutover === 0 ? undefined : cutover,
        transport: ctx.transport,
        dictionary: ctx.dictionary,
        signal: ctx.signal,
        onError: ctx.onError,
        onInfo: ctx.onInfo,
      })) {
        lastDelivered = ev.seq
        if (ctx.beforeSeq !== undefined && ev.seq > ctx.beforeSeq) return
        const kept = !keep || keep(ev)
        yield { events: kept ? [ev] : [], lastCursor: ev.seq }
        if (ctx.beforeSeq !== undefined && ev.seq >= ctx.beforeSeq) return
      }
      return // the transport ended cleanly, or the signal aborted
    } catch (err) {
      if (!isCursorTooOld(err)) throw err
      const prev = resume
      resume = Math.max(lastDelivered ?? cutover, cutover)
      if (++replans.count > maxReplans || resume <= prev) {
        throw new Error(
          `jetstream-spaces: replay re-plan made no progress (resume=${resume} prev=${prev} cycles=${replans.count})`,
          { cause: err },
        )
      }
    }
  }
}

// The archive selector's rules, for live events: kinds, authors (a
// spaceDeleted scope has none) and collections (commits only).
function wireFilter(
  ctx: ArchiveReadParams,
): (ev: DecodedEvent<WireRecord>) => boolean {
  const selector = makeSelector({
    spaceType: ctx.spaceType,
    kinds: ctx.kinds,
    dids: ctx.dids,
    collections: ctx.collections,
  })
  return (ev) => {
    switch (ev.kind) {
      case 'commit':
        return selector.keepRow(
          ev.commit.collection,
          ev.did,
          SegKind.Create,
          ev.seq,
          ev.space ?? '',
        )
      case 'sync':
        return selector.keepRow(
          '',
          ev.did,
          SegKind.Sync,
          ev.seq,
          ev.space ?? '',
        )
      case 'scope':
        return selector.keepRow(
          '',
          ev.scope.operation === 'repoRemoved' ? ev.scope.did : '',
          SegKind.Scope,
          ev.seq,
          ev.space,
        )
      case 'account':
        return selector.keepRow('', ev.did, SegKind.Account, ev.seq, '')
    }
  }
}
