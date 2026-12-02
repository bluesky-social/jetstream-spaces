import { SpaceRef, type SpaceRefString } from '@atproto/syntax'
import { JetstreamSpacesError } from './errors.js'
import {
  DEFAULT_CATALOGUE_LIMIT,
  type ListManagedSpacesParams,
  type ListManagedSpacesResult,
} from './protocol.js'
import type { Awaitable, SpaceRefLike } from './provider.js'

/** How long a snapshot outlives its last valid page request. */
export const CATALOGUE_IDLE_MS = 60_000

interface Snapshot {
  /** Identifies this traversal; cursors carry it. */
  readonly id: string
  /** Identifies the membership: equal catalogues share it. */
  readonly revision: string
  readonly spaces: readonly SpaceRefString[]
}

export interface CataloguePage {
  result: ListManagedSpacesResult
  /**
   * The page could not be written: retire its snapshot, unless a later page
   * of it (or a new traversal) has been served since.
   */
  writeFailed(): void
}

/**
 * Serves `listManagedSpaces` pages from one retained snapshot per connection,
 * so a traversal never mixes catalogue states: a request without a cursor
 * reads the catalogue once and starts a new traversal; its cursors address
 * that traversal only. The snapshot is released by the final page, a new
 * traversal, the connection closing, a page that failed to send, or
 * {@link CATALOGUE_IDLE_MS} without a valid page request. A cursor into a
 * released snapshot is `InvalidRequest`, which makes the daemon restart
 * pagination.
 *
 * One page is prepared at a time: a request that overlaps another (before
 * its response is handed to the socket) gets `Unavailable`.
 */
export class CataloguePager {
  #snapshot: Snapshot | undefined
  #idleTimer: ReturnType<typeof setTimeout> | undefined
  // Bumped whenever the snapshot is retained or released, so a failed write
  // only retires the state it served.
  #generation = 0
  #busy = false

  async page(
    params: ListManagedSpacesParams,
    load: () => Promise<readonly SpaceRefString[]>,
    signal: AbortSignal,
  ): Promise<CataloguePage> {
    if (this.#busy) throw new JetstreamSpacesError('Unavailable')
    this.#busy = true
    try {
      return await this.#page(params, load, signal)
    } finally {
      this.#busy = false
    }
  }

  release(): void {
    this.#generation++
    this.#snapshot = undefined
    clearTimeout(this.#idleTimer)
    this.#idleTimer = undefined
  }

  async #page(
    params: ListManagedSpacesParams,
    load: () => Promise<readonly SpaceRefString[]>,
    signal: AbortSignal,
  ): Promise<CataloguePage> {
    const limit = params.limit ?? DEFAULT_CATALOGUE_LIMIT
    let snapshot: Snapshot
    let offset = 0
    if (params.cursor === undefined) {
      this.release()
      const spaces = await load()
      snapshot = {
        id: crypto.randomUUID(),
        revision: await catalogueRevision(spaces),
        spaces,
      }
      // A cancelled read (deadline or disconnect) answers nothing: keep no
      // traversal for it.
      if (signal.aborted) throw new JetstreamSpacesError('Unavailable')
    } else {
      const current = this.#snapshot
      const resumed = current && parseCursor(params.cursor, current)
      if (current === undefined || resumed === undefined) {
        throw new JetstreamSpacesError('InvalidRequest')
      }
      snapshot = current
      offset = resumed
    }

    const { result, next } = this.#serve(snapshot, offset, limit)
    if (next < snapshot.spaces.length) this.#retain(snapshot)
    else this.release()
    const generation = this.#generation
    return {
      result,
      writeFailed: () => {
        if (this.#snapshot === snapshot && this.#generation === generation) {
          this.release()
        }
      },
    }
  }

  #serve(
    snapshot: Snapshot,
    offset: number,
    limit: number,
  ): { result: ListManagedSpacesResult; next: number } {
    const { id, revision, spaces } = snapshot
    const next = Math.min(offset + limit, spaces.length)
    const page = spaces.slice(offset, next)
    return next < spaces.length
      ? {
          result: { spaces: page, revision, cursor: formatCursor(id, next) },
          next,
        }
      : { result: { spaces: page, revision }, next }
  }

  #retain(snapshot: Snapshot): void {
    this.#snapshot = snapshot
    this.#generation++
    clearTimeout(this.#idleTimer)
    this.#idleTimer = setTimeout(() => this.release(), CATALOGUE_IDLE_MS)
  }
}

function formatCursor(snapshotId: string, offset: number): string {
  return `${snapshotId}.${offset}`
}

// A cursor this pager issued: it resumes only while its snapshot is
// retained. Anything else, a malformed offset included, is invalid
// (docs/APP_WEBSOCKET_PROTOCOL.md, listManagedSpaces).
function parseCursor(cursor: string, snapshot: Snapshot): number | undefined {
  const dot = cursor.lastIndexOf('.')
  if (dot < 0 || cursor.slice(0, dot) !== snapshot.id) return undefined
  const digits = cursor.slice(dot + 1)
  if (!/^[1-9][0-9]*$/.test(digits)) return undefined
  // Issued cursors point inside the snapshot: the final page has none.
  const offset = Number(digits)
  return offset < snapshot.spaces.length ? offset : undefined
}

/**
 * The revision of a sorted catalogue: the hex SHA-256 of its entries, each
 * preceded by a NUL byte, as the Go client computes it. Equal memberships
 * share a revision; any change of membership changes it.
 */
export async function catalogueRevision(
  spaces: readonly string[],
): Promise<string> {
  const bytes = new TextEncoder().encode(
    spaces.map((space) => `\0${space}`).join(''),
  )
  const digest = new Uint8Array(await crypto.subtle.digest('SHA-256', bytes))
  return Array.from(digest, (byte) => byte.toString(16).padStart(2, '0')).join(
    '',
  )
}

/**
 * Reads a provider's catalogue into the snapshot form: canonical space
 * references, sorted by code unit — which for these all-ASCII strings is the
 * byte order the daemon checks.
 *
 * @throws {TypeError} when an entry is not a valid space reference, or when
 * an entry is listed twice (a catalogue that repeats itself is not the
 * consistent snapshot the provider promised)
 */
export async function readCatalogue(
  entries: Awaitable<Iterable<SpaceRefLike> | AsyncIterable<SpaceRefLike>>,
): Promise<SpaceRefString[]> {
  const unique = new Set<SpaceRefString>()
  for await (const entry of await entries) {
    const space = canonicalSpaceRef(entry)
    if (unique.has(space)) {
      throw new TypeError(`Catalogue lists ${space} twice`)
    }
    unique.add(space)
  }
  return [...unique].sort()
}

/**
 * @throws {TypeError} when `space` is not a canonical space reference (a
 * `SpaceRef` built with its constructor is not validated, so it is too).
 */
export function canonicalSpaceRef(space: SpaceRefLike): SpaceRefString {
  const value = String(space)
  try {
    return SpaceRef.parse(value).toString()
  } catch (cause) {
    throw new TypeError(`Invalid space reference: ${value}`, { cause })
  }
}
