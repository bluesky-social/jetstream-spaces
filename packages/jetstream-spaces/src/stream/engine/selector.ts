import { collectionMatches } from '../collections.js'
import type { Kind } from '../events.js'
import type { RowSelector } from '../segment/block.js'
import { SegKind, isCommitKind, streamKindOf } from '../segment/kind.js'
import { spaceTypeOf } from '../space-filter.js'

/**
 * Mutable seq bounds. The plan is one-sided at the seq level too: a block
 * straddling `afterSeq` is planned whole, so rows at or below the floor (and
 * above the ceiling) are pruned client-side. The floor is mutable because
 * re-plan recovery advances it mid-read.
 */
export interface SeqWindow {
  /** Exclusive floor. */
  afterSeq: number
  /** Inclusive ceiling. */
  beforeSeq?: number | undefined
}

/**
 * The client-side exact filter for archive rows: the plan has false
 * positives, and the archive has no space filter. Matches what the live wire
 * delivers for the same read: the space type (account rows always pass), the
 * kinds, the authors (a `spaceDeleted` scope has none and always passes) and
 * the collections (commits only).
 */
export function makeSelector(opts: {
  spaceType: string
  kinds?: readonly Kind[] | undefined
  dids?: readonly string[] | undefined
  collections: readonly string[]
  window?: SeqWindow
}): RowSelector {
  const kinds = opts.kinds?.length ? new Set(opts.kinds) : undefined
  const dids = opts.dids?.length ? new Set(opts.dids) : undefined
  const { window } = opts
  const inWindow = (seq: number): boolean =>
    !window ||
    (seq > window.afterSeq &&
      (window.beforeSeq === undefined || seq <= window.beforeSeq))
  return {
    inWindow,
    keepRow(collection, did, kind, seq, space) {
      if (!inWindow(seq)) return false
      const streamKind = streamKindOf(kind)
      if (!streamKind || (kinds && !kinds.has(streamKind))) return false
      if (kind !== SegKind.Account && spaceTypeOf(space) !== opts.spaceType) {
        return false
      }
      if (dids && (kind !== SegKind.Scope || did !== '') && !dids.has(did)) {
        return false
      }
      if (isCommitKind(kind) && collection !== '') {
        return collectionMatches(collection, opts.collections)
      }
      return true
    },
  }
}
