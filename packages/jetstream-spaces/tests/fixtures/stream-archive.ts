import { zstdCompressSync } from 'node:zlib'
import { encode as cborEncode } from '@atproto/lex-cbor'
import type { LexValue } from '@atproto/lex-data'
import { SegKind } from '../../src/stream/segment/kind.js'
import type { PlanEntry } from '../../src/stream/xrpc/plan.js'
import { AUTHOR, BOARD, REV, note, rkeyOf } from './stream.js'

// Archive fixtures: an encoder for the segment format
// (jetstream/segment/block.go encodeBlockIntoVersion, header.go), and a fake
// daemon serving planSnapshot, getBlock and getSegment over fetch.

export interface Row {
  seq: number
  witnessedAt?: number
  indexedAt?: number
  kind: SegKind
  space?: string
  did?: string
  collection?: string
  rkey?: string
  rev?: string
  payload?: Uint8Array | null
}

const te = new TextEncoder()

/**
 * Encodes an uncompressed block body, format 1 or 2. A format 2 block's
 * space dictionary is built from the rows, or is exactly `opts.spaces` (rows
 * then reference it by position).
 */
export function encodeBlock(
  rows: Row[],
  version: 1 | 2 = 2,
  opts: { spaces?: string[] } = {},
): Uint8Array {
  const out: number[] = []
  const u8 = (v: number) => out.push(v & 0xff)
  const u16 = (v: number) => {
    u8(v)
    u8(v >>> 8)
  }
  const u32 = (v: number) => {
    u16(v & 0xffff)
    u16(v >>> 16)
  }
  const u64 = (v: number) => {
    const big = BigInt.asUintN(64, BigInt(v))
    u32(Number(big & 0xffffffffn))
    u32(Number(big >> 32n))
  }
  const bytes = (b: Uint8Array) => out.push(...b)
  const spaces = opts.spaces ? [...opts.spaces] : ['']
  const spaceIds = rows.map((r) => {
    const space = r.space ?? ''
    let id = spaces.indexOf(space)
    if (id < 0 && opts.spaces) throw new Error(`${space} not in spaces`)
    if (id < 0) id = spaces.push(space) - 1
    return id
  })
  if (version === 2) {
    u32(0xffffffff)
    u16(2)
    u16(0)
  }
  u32(rows.length)
  if (version === 2) {
    u32(spaces.length)
    for (const space of spaces) {
      u16(te.encode(space).length)
      bytes(te.encode(space))
    }
  }
  const str = (f: (r: Row) => string | undefined) =>
    rows.map((r) => te.encode(f(r) ?? ''))
  const collections = str((r) => r.collection)
  const dids = str((r) => r.did)
  const rkeys = str((r) => r.rkey)
  const revs = str((r) => r.rev)
  const payloads = rows.map((r) => r.payload ?? new Uint8Array())
  for (const r of rows) u64(r.seq)
  for (const r of rows) u64(r.witnessedAt ?? 1_762_776_000_123_456)
  for (const r of rows) u64(r.indexedAt ?? 0)
  for (const r of rows) u8(r.kind)
  if (version === 2) for (const id of spaceIds) u32(id)
  const pathLen = version === 2 ? u16 : u8
  for (const b of collections) pathLen(b.length)
  for (const b of dids) u16(b.length)
  for (const b of rkeys) pathLen(b.length)
  for (const b of revs) u8(b.length)
  for (const b of payloads) u32(b.length)
  for (const column of [collections, dids, rkeys, revs, payloads]) {
    for (const b of column) bytes(b)
  }
  return new Uint8Array(out)
}

export const compress = (body: Uint8Array): Uint8Array =>
  new Uint8Array(zstdCompressSync(body))

/** A stored block frame (zstd). */
export const blockFrame = (rows: Row[], version: 1 | 2 = 2): Uint8Array =>
  compress(encodeBlock(rows, version))

/** A sealed segment file holding `blocks`, with its footer block index. */
export function sealedSegment(
  blocks: Uint8Array[],
  opts: { version?: number; checksum?: bigint } = {},
): Uint8Array {
  const header = new Uint8Array(256)
  const frames: Uint8Array[] = []
  const offsets: number[] = []
  let offset = 256
  for (const frame of blocks) {
    const prefixed = new Uint8Array(8 + frame.length)
    new DataView(prefixed.buffer).setBigUint64(0, BigInt(frame.length), true)
    prefixed.set(frame, 8)
    offsets.push(offset)
    frames.push(prefixed)
    offset += prefixed.length
  }
  const footer = new Uint8Array(52 * blocks.length)
  const fv = new DataView(footer.buffer)
  blocks.forEach((frame, i) => {
    fv.setBigUint64(i * 52, BigInt(offsets[i] as number), true)
    fv.setUint32(i * 52 + 8, frame.length, true)
  })
  header.set(te.encode('jss0'), 0)
  const hv = new DataView(header.buffer)
  hv.setBigUint64(4, opts.checksum ?? 0x1234n, true)
  hv.setUint16(12, opts.version ?? 2, true)
  hv.setUint32(14, blocks.length, true)
  hv.setBigUint64(58, BigInt(offset), true)
  hv.setBigUint64(90, BigInt(offset), true)
  const out = new Uint8Array(offset + footer.length)
  out.set(header, 0)
  let at = 256
  for (const f of frames) {
    out.set(f, at)
    at += f.length
  }
  out.set(footer, offset)
  return out
}

export const cbor = (value: LexValue): Uint8Array => cborEncode(value)

/**
 * A note record as DAG-CBOR that lex-cbor's encoder refuses to write, with a
 * float: `{ $type: 'com.example.note', text: 'ok', score: 1.5 }`.
 */
export const floatNoteCbor: Uint8Array = (() => {
  const text = (value: string) => {
    const bytes = te.encode(value)
    return [0x60 + bytes.length, ...bytes] // short strings only
  }
  return new Uint8Array([
    0xa3,
    ...text('$type'),
    ...text(note.$type),
    ...text('text'),
    ...text('ok'),
    ...text('score'),
    // float64 1.5
    ...[0xfb, 0x3f, 0xf8, 0, 0, 0, 0, 0, 0],
  ])
})()

/** Row builders, as the daemon writes them (jetstreamspaces/). */
export const rows = {
  create: (seq: number, fields: Partial<Row> = {}): Row => ({
    seq,
    kind: SegKind.Create,
    space: BOARD,
    did: AUTHOR,
    collection: note.$type,
    rkey: rkeyOf(seq),
    rev: REV,
    payload: cbor({ $type: note.$type, text: `note ${seq}` }),
    ...fields,
  }),
  del: (seq: number, fields: Partial<Row> = {}): Row => ({
    seq,
    kind: SegKind.Delete,
    space: BOARD,
    did: AUTHOR,
    collection: note.$type,
    rkey: rkeyOf(seq),
    rev: REV,
    ...fields,
  }),
  sync: (seq: number, fields: Partial<Row> = {}): Row => ({
    seq,
    kind: SegKind.Sync,
    space: BOARD,
    did: AUTHOR,
    rev: REV,
    payload: cbor({
      did: AUTHOR,
      rev: REV,
      seq: 0,
      time: '2026-11-10T12:00:00Z',
    }),
    ...fields,
  }),
  scope: (seq: number, fields: Partial<Row> = {}): Row => ({
    seq,
    kind: SegKind.Scope,
    space: BOARD,
    did: AUTHOR,
    payload: cbor({ cause: 'catalogueWithdrawn', operation: 'repoRemoved' }),
    ...fields,
  }),
  account: (seq: number, fields: Partial<Row> = {}): Row => ({
    seq,
    kind: SegKind.Account,
    did: AUTHOR,
    payload: cbor({
      did: AUTHOR,
      active: false,
      status: 'deactivated',
      seq: 9,
    }),
    ...fields,
  }),
}

export interface PlanPage {
  plannedThroughSeq: number
  sealedTipSeq: number
  segments?: PlanEntry[]
}

export interface FakeArchive {
  fetch: typeof fetch
  /** planSnapshot bodies, in order. */
  plans: Record<string, unknown>[]
  /** Every request URL, in order. */
  urls: URL[]
  /** Every request's method and headers, in order. */
  requests: { method: string; headers: Headers }[]
}

/**
 * A fake daemon: planSnapshot answers `pages` in order (the last one
 * repeats); getBlock and getSegment answer from `files` (by segment name),
 * or with `fail(url)` when it returns a Response.
 */
export function fakeArchive(opts: {
  pages: PlanPage[] | ((body: Record<string, unknown>) => PlanPage)
  blocks?: Record<string, Uint8Array[]>
  segments?: Record<string, Uint8Array>
  fail?: (url: URL) => Response | undefined
}): FakeArchive {
  const plans: Record<string, unknown>[] = []
  const urls: URL[] = []
  const requests: { method: string; headers: Headers }[] = []
  const fetchImpl = async (
    input: string | URL | Request,
    init?: RequestInit,
  ): Promise<Response> => {
    const url = new URL(input instanceof Request ? input.url : input)
    urls.push(url)
    requests.push({
      method: (
        init?.method ?? (input instanceof Request ? input.method : 'GET')
      ).toUpperCase(),
      headers: new Headers(
        init?.headers ?? (input instanceof Request ? input.headers : undefined),
      ),
    })
    const failure = opts.fail?.(url)
    if (failure) return failure
    const nsid = url.pathname.replace('/xrpc/', '')
    if (nsid === 'network.bsky.jetstream.spaces.planSnapshot') {
      const body = JSON.parse(String(init?.body)) as Record<string, unknown>
      plans.push(body)
      const page =
        typeof opts.pages === 'function'
          ? opts.pages(body)
          : (opts.pages[
              Math.min(plans.length - 1, opts.pages.length - 1)
            ] as PlanPage)
      return Response.json({
        segments: [],
        stats: {
          segmentsExamined: 0,
          segmentsMatched: 0,
          blocksMatched: 0,
          entries: 0,
        },
        ...page,
      })
    }
    if (nsid === 'network.bsky.jetstream.spaces.getBlock') {
      const frame =
        opts.blocks?.[url.searchParams.get('segment') ?? '']?.[
          Number(url.searchParams.get('blockIndex'))
        ]
      if (!frame) {
        return Response.json({ error: 'BlockNotFound' }, { status: 404 })
      }
      return new Response(frame.slice())
    }
    if (nsid === 'network.bsky.jetstream.spaces.getSegment') {
      const file = opts.segments?.[url.searchParams.get('name') ?? '']
      if (!file) {
        return Response.json({ error: 'SegmentNotFound' }, { status: 404 })
      }
      return new Response(file.slice(), { headers: { etag: '"1234"' } })
    }
    return new Response('not found', { status: 404 })
  }
  return { fetch: fetchImpl as typeof fetch, plans, urls, requests }
}

/** A plan entry downloading `blocks` block by block. */
export const blocksEntry = (
  name: string,
  minSeq: number,
  maxSeq: number,
  count: number,
): PlanEntry => ({
  name,
  index: 0,
  checksum: '0'.repeat(16),
  formatVersion: 2,
  minSeq,
  maxSeq,
  mode: 'blocks',
  blocks: [{ first: 0, last: count - 1 }],
})

/** A plan entry downloading a whole segment. */
export const segmentEntry = (
  name: string,
  minSeq: number,
  maxSeq: number,
): PlanEntry => ({
  name,
  index: 0,
  checksum: '0'.repeat(16),
  formatVersion: 2,
  minSeq,
  maxSeq,
  mode: 'segment',
})
