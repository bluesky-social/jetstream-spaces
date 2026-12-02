import type { DidString } from '@atproto/syntax'
import { ArchiveChangedError } from '../errors.js'
import type { DecodedEvent, Kind } from '../events.js'
import { assertWireFilters } from '../filter-limits.js'
import type { WireRecordJson } from '../records.js'
import { type LiveInfoFrame, SKIP_FRAME, decodeLiveFrame } from './decode.js'
import {
  type DictionaryCache,
  type ZstdDictionary,
  decompressLiveFrame,
} from './dictionary.js'
import { type LiveTransport, websocketLiveTransport } from './transport.js'

export const SUBSCRIBE_EVENTS_NSID =
  'network.bsky.jetstream.spaces.subscribeEvents'

// `cursor` has two domains split here (jetstream/internal/subscribe/
// cursor.go): below it a seq, at or above it a unix-µs timestamp. This
// client only speaks seqs.
const CURSOR_SEQ_MAX = 1e15

export interface LiveEventsOpts {
  service: string
  collections?: readonly string[] | undefined
  dids?: readonly DidString[] | undefined
  kinds?: readonly Kind[] | undefined
  /**
   * Space types the daemon delivers (`spaceTypes`); account events always
   * pass. Undefined: every space type.
   */
  spaceTypes?: readonly string[] | undefined
  /** Inclusive start; undefined: the live tip. */
  cursor?: number | undefined
  /** Drop seq <= floor; undefined: nothing delivered yet. */
  dedupFloor?: number | undefined
  transport?: LiveTransport | undefined
  /**
   * Compressed frames (binary mode): the dictionary is fetched before each
   * dial. Absent with `compress: false` (text mode).
   */
  dictionary?: DictionaryCache | undefined
  signal?: AbortSignal | undefined
  onError?: ((err: Error) => void) | undefined
  onInfo?: ((info: { name: string; message?: string }) => void) | undefined
}

/** `http(s)://` service root to the subscription's `ws(s)://` origin. */
function wsOrigin(service: string): string {
  const u = new URL(service)
  if (u.protocol === 'http:') u.protocol = 'ws:'
  else if (u.protocol === 'https:') u.protocol = 'wss:'
  return u.origin
}

/**
 * The live subscription: decoded events in seq order across reconnects, each
 * delivered once. A reconnect resumes from the highest delivered seq (the
 * wire cursor is inclusive; the overlap is dropped).
 *
 * The daemon never starts below the requested cursor on the same archive, so
 * an event below it means the archive was replaced: the stream fails with
 * {@link ArchiveChangedError}. Malformed and error frames are reported to
 * `onError` and skipped; the daemon closes after an error frame, and the
 * transport reconnects.
 */
export async function* liveEvents(
  opts: LiveEventsOpts,
): AsyncGenerator<DecodedEvent<WireRecordJson>> {
  assertWireFilters(opts)
  for (const value of [opts.cursor, opts.dedupFloor]) {
    if (value !== undefined && !(value >= 0 && value < CURSOR_SEQ_MAX)) {
      throw new RangeError(`cursor ${value} is not a seq`)
    }
  }
  const origin = wsOrigin(opts.service)
  const transport = opts.transport ?? websocketLiveTransport()
  const signal = opts.signal ?? new AbortController().signal
  // lastSeq is the highest delivered seq: the reconnect cursor and dedup
  // floor. requested is the cursor of the current connection: the daemon's
  // floor for every event it sends on it.
  let lastSeq = opts.dedupFloor
  let requested: number | undefined
  // This read's dictionaries, newest first.
  const dictionaries: ZstdDictionary[] = []

  const getUrl = async (): Promise<string> => {
    const u = new URL(`/xrpc/${SUBSCRIBE_EVENTS_NSID}`, origin)
    if (opts.dictionary) {
      // Before each dial: a daemon upgrade can change the dictionary.
      const dict = await opts.dictionary.current(signal)
      if (dictionaries[0]?.id !== dict.id) {
        const known = dictionaries.findIndex((d) => d.id === dict.id)
        if (known !== -1) dictionaries.splice(known, 1)
        dictionaries.unshift(dict)
      }
      u.searchParams.set('zstdDictionary', String(dict.id))
    }
    requested = lastSeq ?? opts.cursor
    if (requested !== undefined) {
      u.searchParams.set('cursor', String(requested))
    }
    for (const k of opts.kinds ?? []) u.searchParams.append('kinds', k)
    for (const d of opts.dids ?? []) u.searchParams.append('dids', d)
    for (const c of opts.collections ?? []) {
      u.searchParams.append('collections', c)
    }
    for (const t of opts.spaceTypes ?? [])
      u.searchParams.append('spaceTypes', t)
    return u.toString()
  }

  if (signal.aborted) return
  try {
    const dataMode = opts.dictionary ? 'binary' : 'text'
    for await (const chunk of transport.stream(getUrl, signal, dataMode)) {
      if (signal.aborted) return
      let ev: DecodedEvent<WireRecordJson> | LiveInfoFrame | typeof SKIP_FRAME
      try {
        ev = decodeLiveFrame(
          opts.dictionary && typeof chunk !== 'string'
            ? decompressLiveFrame(chunk, dictionaries)
            : chunk,
        )
      } catch (err) {
        opts.onError?.(err instanceof Error ? err : new Error(String(err)))
        continue
      }
      if (ev === SKIP_FRAME) continue
      if ('info' in ev) {
        // Seq-less advisory: not an error, and it does not move the cursor.
        opts.onInfo?.(ev.info)
        continue
      }
      if (requested !== undefined && ev.seq < requested) {
        throw new ArchiveChangedError(requested, ev.seq)
      }
      if (lastSeq !== undefined && ev.seq <= lastSeq) continue
      lastSeq = ev.seq
      yield ev
    }
  } catch (err) {
    // ws-client rejects with the abort reason; an aborted read ends normally.
    if (signal.aborted) return
    throw err
  }
}
