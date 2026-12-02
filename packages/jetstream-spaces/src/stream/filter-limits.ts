import type { Kind } from './events.js'

/**
 * Server-side caps on the filter axes, shared by the live wire
 * (`subscribeEvents` params) and the archive planner (`planSnapshot` input):
 * both lexicons declare the same maxLengths.
 */
export const MAX_FILTER_KINDS = 5
export const MAX_FILTER_DIDS = 10_000
export const MAX_FILTER_COLLECTIONS = 100

export interface WireFilters {
  kinds?: readonly Kind[] | undefined
  dids?: readonly string[] | undefined
  collections?: readonly string[] | undefined
}

/**
 * Checks a filter triple against the rules the daemon enforces, so a
 * violation fails locally with a message naming the fix. The live wire
 * rejects one before the upgrade with a 400 whose body the websocket
 * transport cannot read, and inside a replay a bare 400 reads as
 * cursor-too-old: a bad filter would burn the re-plan budget first.
 */
export function assertWireFilters(f: WireFilters): void {
  if ((f.kinds?.length ?? 0) > MAX_FILTER_KINDS) {
    throw new RangeError(
      `kinds filter exceeds the server limit of ${MAX_FILTER_KINDS}`,
    )
  }
  if ((f.dids?.length ?? 0) > MAX_FILTER_DIDS) {
    throw new RangeError(
      `dids filter exceeds the server limit of ${MAX_FILTER_DIDS}`,
    )
  }
  if ((f.collections?.length ?? 0) > MAX_FILTER_COLLECTIONS) {
    throw new RangeError(
      `collections filter exceeds the server limit of ${MAX_FILTER_COLLECTIONS}`,
    )
  }
  // The collections axis constrains commits only, so a kinds list without
  // 'commit' makes it unsatisfiable. The daemon rejects the pair rather than
  // silently ignoring either side, and so do we.
  if (f.collections?.length && f.kinds?.length && !f.kinds.includes('commit')) {
    throw new TypeError(
      "collections filter can never apply: kinds excludes 'commit' " +
        '(add commit to kinds, or drop the collections filter: it does not ' +
        'constrain sync, scope or account events)',
    )
  }
}
