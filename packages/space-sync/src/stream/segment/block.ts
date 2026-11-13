import { MalformedError } from '../errors.js'
import { decompressBlock } from '../zstd.js'
import { type SegKind, isValidKind } from './kind.js'
import { ReadCursor } from './read-cursor.js'

/**
 * One decoded segment row (jetstream/segment/event.go). Strings are the wire
 * values: non-commit kinds carry '' in collection and rkey (and rev, except
 * sync); `space` is '' for unscoped rows (accounts, public records).
 *
 * Timestamps are unix microseconds: `witnessedAt` is when the daemon saw the
 * event; `indexedAt`, 0 unless an operator imported one, wins when nonzero.
 */
export interface SegEvent {
  seq: number
  witnessedAt: number
  indexedAt: number
  kind: SegKind
  space: string
  did: string
  collection: string
  rkey: string
  rev: string
  payload: Uint8Array | null
}

/** The client-side exact filter for archive rows, applied while decoding. */
export interface RowSelector {
  /** Whether to materialize the row. */
  keepRow(
    collection: string,
    did: string,
    kind: SegKind,
    seq: number,
    space: string,
  ): boolean
  /**
   * Whether the row is inside the read's seq window: the cursor watermark
   * may pass such a row even when keepRow() drops it.
   */
  inWindow(seq: number): boolean
}

export interface DecodedBlock {
  rows: SegEvent[]
  /** The highest in-window seq in the block, kept or not; 0 if none. */
  lastSeq: number
}

export const MAX_BLOCK_EVENTS = 1 << 18 // matches Go maxBlockEventsLimit

// The impossible v1 event count that opens a format 2 block
// (jetstream/segment/version.go blockVersionEscape).
const BLOCK_VERSION_ESCAPE = 0xffffffff

const td = new TextDecoder()

/**
 * Decodes a decompressed columnar block, format 1 or 2
 * (jetstream/segment/block.go). Format 2 opens with an escape, a version and
 * a space dictionary, adds a space-ID column after the kinds, and widens the
 * collection and record key lengths to 16 bits. Rows the selector rejects
 * are skipped without decoding their strings or copying their payloads, but
 * every row still advances the column walk.
 */
export function decodeBlock(
  buf: Uint8Array,
  selector?: RowSelector,
): DecodedBlock {
  const c = new ReadCursor(buf)
  let n = c.u32le()
  let version = 1
  let spaces: string[] = ['']
  if (n === BLOCK_VERSION_ESCAPE) {
    version = c.u16le()
    if (version !== 2) {
      throw new MalformedError(`unsupported block version ${version}`)
    }
    if (c.u16le() !== 0) throw new MalformedError('nonzero block reserved')
    n = c.u32le()
    if (n > MAX_BLOCK_EVENTS) throw new MalformedError('event_count too large')
    const count = c.u32le()
    if (count === 0 || count > n + 1) {
      throw new MalformedError(`invalid space dictionary size ${count}`)
    }
    spaces = new Array<string>(count)
    for (let i = 0; i < count; i++) spaces[i] = td.decode(c.take(c.u16le()))
    if (spaces[0] !== '') {
      throw new MalformedError('space dictionary entry 0 is not public')
    }
  } else if (n > MAX_BLOCK_EVENTS) {
    throw new MalformedError('event_count too large')
  }
  const wide = version >= 2
  if (c.bytesLeft() < n * (wide ? 40 : 34)) {
    throw new MalformedError('block shorter than fixed columns')
  }
  if (n === 0) {
    if (c.bytesLeft() !== 0) {
      throw new MalformedError('trailing bytes after empty block')
    }
    return { rows: [], lastSeq: 0 }
  }

  // Fixed columns, decoded for every row (cheap numerics).
  const column = (read: () => number): number[] => {
    const out = new Array<number>(n)
    for (let i = 0; i < n; i++) out[i] = read()
    return out
  }
  const seqs = column(() => c.u64leAsNumber())
  const witnessedAts = column(() => c.i64leAsNumber())
  const indexedAts = column(() => c.i64leAsNumber())
  const kinds = column(() => {
    const k = c.u8()
    if (!isValidKind(k, version)) throw new MalformedError(`invalid kind ${k}`)
    return k
  }) as SegKind[]
  const spaceIds = wide
    ? column(() => {
        const id = c.u32le()
        if (id >= spaces.length) {
          throw new MalformedError(`space id ${id} out of range`)
        }
        return id
      })
    : undefined
  const pathLen = wide ? () => c.u16le() : () => c.u8()
  const collLen = column(pathLen)
  const didLen = column(() => c.u16le())
  const rkeyLen = column(pathLen)
  const revLen = column(() => c.u8())
  const payLen = column(() => c.u32le())

  // Collection, did and space are decoded for every row: the selector needs
  // them.
  const spaceOf = (i: number): string =>
    spaceIds ? (spaces[spaceIds[i] as number] as string) : ''
  const strings = (lens: number[]): string[] => {
    const out = new Array<string>(n)
    for (let i = 0; i < n; i++) out[i] = td.decode(c.take(lens[i] as number))
    return out
  }
  const collections = strings(collLen)
  const dids = strings(didLen)

  const kept = new Array<boolean>(n)
  let lastSeq = 0
  for (let i = 0; i < n; i++) {
    const seq = seqs[i] as number
    if ((!selector || selector.inWindow(seq)) && seq > lastSeq) lastSeq = seq
    kept[i] = selector
      ? selector.keepRow(
          collections[i] as string,
          dids[i] as string,
          kinds[i] as SegKind,
          seq,
          spaceOf(i),
        )
      : true
  }

  const rkeys = new Array<string>(n)
  for (let i = 0; i < n; i++) {
    const b = c.take(rkeyLen[i] as number)
    if (kept[i]) rkeys[i] = td.decode(b)
  }
  const revs = new Array<string>(n)
  for (let i = 0; i < n; i++) {
    const b = c.take(revLen[i] as number)
    if (kept[i]) revs[i] = td.decode(b)
  }
  const rows: SegEvent[] = []
  for (let i = 0; i < n; i++) {
    const len = payLen[i] as number
    const b = len > 0 ? c.take(len) : null
    if (!kept[i]) continue
    rows.push({
      seq: seqs[i] as number,
      witnessedAt: witnessedAts[i] as number,
      indexedAt: indexedAts[i] as number,
      kind: kinds[i] as SegKind,
      space: spaceOf(i),
      did: dids[i] as string,
      collection: collections[i] as string,
      rkey: rkeys[i] as string,
      rev: revs[i] as string,
      // Copied out: the caller may retain the payload past the buffer's life.
      payload: b ? b.slice() : null,
    })
  }

  if (c.bytesLeft() !== 0)
    throw new MalformedError('trailing bytes after block')
  return { rows, lastSeq }
}

/** Decompresses one stored block frame and decodes it. */
export function decodeBlockFrame(
  frame: Uint8Array,
  selector?: RowSelector,
): DecodedBlock {
  return decodeBlock(decompressBlock(frame), selector)
}
