import type { Space } from '@atproto/lex-schema'
import type { SpaceRef } from '@atproto/syntax'
import { type SpaceRefOf, readSpaceRef } from '../space-type.js'
import type { DecodedEvent, WireEvent } from './events.js'
import type { WireRecord } from './records.js'

/**
 * The space type of a wire space reference,
 * `at://<authority>/space/<type>/<skey>`, split without validation (the
 * daemon is trusted). `undefined` for a public (empty) namespace.
 */
export function spaceTypeOf(space: string | undefined): string | undefined {
  return space ? space.split('/', 5)[4] : undefined
}

// Spaces repeat across events: parse each reference once. Cleared, rather
// than evicted, past the bound; a reparse is cheap.
const MAX_CACHED_REFS = 1024

/**
 * Archive plans have no space filter (live subscriptions ask the daemon for
 * one space type with `spaceTypes`, except a bounded replay's live phase), so
 * each read keeps the events of one space type itself: scoped events whose
 * `space` is of that type, and every account event
 * (accounts are unscoped and apply to the author in all spaces). Public
 * (unscoped) commits and syncs have no space, so they never match. Kept
 * events carry `space` as a {@link SpaceRef}.
 */
export function spaceFilter<S extends Space>(
  schema: S,
): <T extends WireRecord>(ev: DecodedEvent<T>) => WireEvent<S, T> | undefined {
  const refs = new Map<string, SpaceRef>()
  const refOf = (space: string): SpaceRefOf<S> => {
    let ref = refs.get(space)
    if (!ref) {
      if (refs.size >= MAX_CACHED_REFS) refs.clear()
      ref = readSpaceRef(space)
      refs.set(space, ref)
    }
    return ref as SpaceRefOf<S>
  }
  return <T extends WireRecord>(ev: DecodedEvent<T>) => {
    if (ev.kind === 'account') return ev
    if (spaceTypeOf(ev.space) !== schema.nsid) return undefined
    return { ...ev, space: refOf(ev.space as string) } as WireEvent<S, T>
  }
}
