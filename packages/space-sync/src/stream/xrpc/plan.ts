import { type Agent, xrpc } from '@atproto/lex-client'
import type { DidString } from '@atproto/syntax'
import planSnapshotMethod from '../../lexicons/network/bsky/jetstream/spaces/planSnapshot.js'
import type { Kind } from '../events.js'
import { assertWireFilters } from '../filter-limits.js'

export interface BlockRange {
  first: number
  last: number
}

/**
 * One planned download unit: a whole segment (`mode: 'segment'`) or block
 * ranges within one (`mode: 'blocks'`). `mode` stays an open string: an
 * unknown one fails the read rather than silently skipping its seq range.
 */
export interface PlanEntry {
  name: string
  index: number
  checksum: string
  /** 1 or 2; missing means 1. */
  formatVersion?: number
  minSeq: number
  maxSeq: number
  mode: string
  blocks?: BlockRange[]
}

/** One `planSnapshot` page (lexicons/.../spaces/planSnapshot.json). */
export interface Plan {
  /** The next page's `afterSeq`; the plan is complete at `sealedTipSeq`. */
  plannedThroughSeq: number
  /** The sealed archive's end, capped by `beforeSeq`: pinned for later pages. */
  sealedTipSeq: number
  segments: PlanEntry[]
  stats: {
    segmentsExamined: number
    segmentsMatched: number
    blocksMatched: number
    entries: number
  }
}

export interface PlanRequest {
  /**
   * Kinds to plan for. Omitted (or empty), the daemon also admits the
   * lifecycle marker blocks under a collections filter.
   */
  kinds?: readonly Kind[] | undefined
  dids?: readonly DidString[] | undefined
  collections?: readonly string[] | undefined
  afterSeq?: number | undefined
  beforeSeq?: number | undefined
}

/**
 * Plans sealed archive downloads. The body carries only the non-empty
 * filters, and no `$type`: the procedure accepts no query parameters, and
 * rejects unknown body fields and any `$type` but the public
 * `network.bsky.jetstream.planSnapshot`
 * (jetstream/internal/xrpcapi/protocol.go withPlanContract). The response is
 * trusted, not validated.
 *
 * @throws {XrpcFailure} as `xrpc()` reports it; not retried
 */
export async function planSnapshot(
  agent: Agent,
  req: PlanRequest,
  signal?: AbortSignal,
): Promise<Plan> {
  assertWireFilters(req)
  const res = await xrpc(agent, planSnapshotMethod, {
    body: {
      ...(req.kinds?.length ? { kinds: [...req.kinds] } : {}),
      ...(req.dids?.length ? { dids: [...req.dids] } : {}),
      ...(req.collections?.length ? { collections: [...req.collections] } : {}),
      ...(req.afterSeq ? { afterSeq: req.afterSeq } : {}),
      ...(req.beforeSeq !== undefined ? { beforeSeq: req.beforeSeq } : {}),
    },
    ...(signal ? { signal } : {}),
    validateResponse: false,
  })
  return res.body
}
