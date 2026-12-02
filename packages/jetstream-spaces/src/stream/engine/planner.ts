import type { Agent } from '@atproto/lex-client'
import type { DidString } from '@atproto/syntax'
import { ArchiveChangedError } from '../errors.js'
import type { Kind } from '../events.js'
import { type Plan, planSnapshot } from '../xrpc/plan.js'

/**
 * The sealed tip pinned by a read's first plan page. Shared across the read's
 * re-plans: on the same archive the sealed tip never moves back.
 */
export interface PlanPin {
  sealedTip?: number | undefined
}

export interface PlanPagesOpts {
  agent: Agent
  dids?: readonly DidString[] | undefined
  collections: readonly string[]
  kinds?: readonly Kind[] | undefined
  afterSeq: number
  beforeSeq?: number | undefined
  signal?: AbortSignal | undefined
  pin: PlanPin
}

/**
 * Pages planSnapshot across the sealed archive in `(afterSeq, beforeSeq]`.
 * The first page's sealed tip is pinned as `beforeSeq` for later pages, so
 * the snapshot holds still while the live tip advances; paging ends when
 * `plannedThroughSeq` reaches it.
 *
 * A sealed tip below the pinned one means the archive was replaced
 * mid-read: {@link ArchiveChangedError}. The first page may legitimately
 * report a tip below `afterSeq` (a cursor saved from the live tail); nothing
 * is planned then.
 */
export async function* planPages(opts: PlanPagesOpts): AsyncGenerator<Plan> {
  const { pin } = opts
  let cursor = opts.afterSeq
  // The daemon rejects an empty window (beforeSeq <= afterSeq).
  if (opts.beforeSeq !== undefined && opts.beforeSeq <= cursor) return
  let pinned: number | undefined
  for (;;) {
    const page = await planSnapshot(
      opts.agent,
      {
        kinds: opts.kinds,
        dids: opts.dids,
        collections: opts.collections,
        afterSeq: cursor,
        beforeSeq: pinned ?? opts.beforeSeq,
      },
      opts.signal,
    )
    // The daemon caps the tip by beforeSeq; the min guards our bound anyway.
    const tip =
      opts.beforeSeq === undefined
        ? page.sealedTipSeq
        : Math.min(page.sealedTipSeq, opts.beforeSeq)
    if (pin.sealedTip !== undefined && tip < pin.sealedTip) {
      throw new ArchiveChangedError(pin.sealedTip, tip)
    }
    if (pinned === undefined) pin.sealedTip = pinned = tip
    yield page

    const prev = cursor
    cursor = page.plannedThroughSeq
    if (cursor >= pinned) return // planned through the pinned tip (or empty)
    if (cursor <= prev) {
      throw new Error(
        `jetstream-spaces: planSnapshot made no progress: afterSeq=${prev} plannedThroughSeq=${cursor} sealedTipSeq=${pinned}`,
      )
    }
  }
}
