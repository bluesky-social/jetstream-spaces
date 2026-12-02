import { cidForLex } from '@atproto/lex-cbor'
import { describe, expect, it, vi } from 'vitest'
import { eventFromRow, cidForRecord } from '../../src/stream/decode-event.js'
import { makeSelector } from '../../src/stream/engine/selector.js'
import { MalformedError } from '../../src/stream/errors.js'
import {
  decodeBlock,
  decodeBlockFrame,
} from '../../src/stream/segment/block.js'
import { SegKind } from '../../src/stream/segment/kind.js'
import {
  decodeSegment,
  readSealedHeader,
  streamSegmentFrames,
} from '../../src/stream/segment/segment-reader.js'
import {
  MAX_DECODED_BLOCK_BYTES,
  decompressBlock,
} from '../../src/stream/zstd.js'
import {
  blockFrame,
  cbor,
  compress,
  encodeBlock,
  rows,
  sealedSegment,
} from '../fixtures/stream-archive.js'
import {
  AUTHOR,
  BOARD,
  BOARD_TWO,
  FORUM,
  OTHER,
  REV,
  note,
  rkeyOf,
} from '../fixtures/stream.js'

describe('block decoding', () => {
  // S21
  it('decodes a format 2 block: space dictionary, scope kind, wide paths', () => {
    const longRkey = 'k'.repeat(300)
    const block = encodeBlock([
      rows.create(1),
      rows.create(2, { space: BOARD_TWO, rkey: longRkey }),
      rows.account(3),
      rows.scope(4, { space: FORUM, did: '' }),
      rows.create(5),
    ])
    const { rows: decoded, lastSeq } = decodeBlock(block)
    expect(lastSeq).toBe(5)
    expect(decoded.map((r) => [r.seq, r.kind, r.space])).toEqual([
      [1, SegKind.Create, BOARD],
      [2, SegKind.Create, BOARD_TWO],
      [3, SegKind.Account, ''],
      [4, SegKind.Scope, FORUM],
      [5, SegKind.Create, BOARD],
    ])
    expect(decoded[1]?.rkey).toBe(longRkey)
    expect(decoded[0]).toMatchObject({
      did: AUTHOR,
      collection: note.$type,
      rkey: rkeyOf(1),
      rev: REV,
      witnessedAt: 1_762_776_000_123_456,
      indexedAt: 0,
    })
  })

  // S21
  it('still decodes format 1 blocks, which have no spaces or scopes', () => {
    const { rows: decoded } = decodeBlock(
      encodeBlock([rows.create(1, { space: '' }), rows.account(2)], 1),
    )
    expect(decoded.map((r) => [r.seq, r.space])).toEqual([
      [1, ''],
      [2, ''],
    ])
    expect(() =>
      decodeBlock(encodeBlock([rows.scope(1, { space: '' })], 1)),
    ).toThrow('invalid kind 8')
  })

  // S21
  it('decodes empty blocks of both formats', () => {
    expect(decodeBlock(encodeBlock([], 2))).toEqual({ rows: [], lastSeq: 0 })
    expect(decodeBlock(encodeBlock([], 1))).toEqual({ rows: [], lastSeq: 0 })
  })

  // S22
  it('rejects malformed format 2 blocks', () => {
    const good = encodeBlock([rows.create(1)])
    const patched = (at: number, value: number) => {
      const copy = good.slice()
      copy[at] = value
      return copy
    }
    expect(() => decodeBlock(patched(4, 3))).toThrow(
      'unsupported block version 3',
    )
    expect(() => decodeBlock(patched(4, 1))).toThrow(
      'unsupported block version 1',
    )
    expect(() => decodeBlock(patched(6, 1))).toThrow('nonzero block reserved')
    expect(() => decodeBlock(patched(7, 1))).toThrow('nonzero block reserved')
    // Dictionary of 3 entries for 1 event.
    expect(() => decodeBlock(patched(12, 3))).toThrow(MalformedError)
    expect(() => decodeBlock(patched(12, 3))).toThrow(
      'invalid space dictionary size 3',
    )
    expect(() => decodeBlock(patched(12, 0))).toThrow(
      'invalid space dictionary size 0',
    )
    expect(() => decodeBlock(new Uint8Array([...good, 0]))).toThrow(
      'trailing bytes after block',
    )
    expect(() =>
      decodeBlock(new Uint8Array([...encodeBlock([], 2), 0])),
    ).toThrow(MalformedError)
  })

  // S22
  it('bounds the space dictionary: n + 1 entries at most, entry 0 empty, ids in range', () => {
    const one = [rows.create(1)]
    // n + 1 entries, the largest allowed: decodes.
    expect(
      decodeBlock(encodeBlock(one, 2, { spaces: ['', BOARD] })).rows[0]?.space,
    ).toBe(BOARD)
    expect(
      decodeBlock(
        encodeBlock([rows.create(1), rows.create(2)], 2, {
          spaces: ['', BOARD, FORUM],
        }),
      ).rows.map((r) => r.space),
    ).toEqual([BOARD, BOARD])
    // n + 2 entries.
    expect(() =>
      decodeBlock(encodeBlock(one, 2, { spaces: ['', BOARD, FORUM] })),
    ).toThrow('invalid space dictionary size 3')
    // Entry 0 must be the public (empty) namespace.
    expect(() =>
      decodeBlock(encodeBlock(one, 2, { spaces: [BOARD, ''] })),
    ).toThrow('space dictionary entry 0 is not public')
    // A space id past the dictionary.
    const block = encodeBlock(one, 2, { spaces: ['', BOARD] })
    // escape, version, reserved, n, dictCount, entries, then the fixed
    // columns: seq, witnessedAt, indexedAt (8 bytes each), kind (1), space id.
    const spaceId = 16 + (2 + 0) + (2 + BOARD.length) + 3 * 8 + 1
    expect(new DataView(block.buffer).getUint32(spaceId, true)).toBe(1)
    const patched = block.slice()
    new DataView(patched.buffer).setUint32(spaceId, 2, true)
    expect(() => decodeBlock(patched)).toThrow('space id 2 out of range')
  })

  // S23
  it('skips rows the selector rejects, while the watermark covers the window', () => {
    const selector = makeSelector({
      spaceType: 'com.example.board',
      collections: [],
      dids: [AUTHOR],
      window: { afterSeq: 1, beforeSeq: 6 },
    })
    const { rows: decoded, lastSeq } = decodeBlock(
      encodeBlock([
        rows.create(1), // below the window
        rows.create(2, { space: FORUM }), // another space type
        rows.create(3, { did: OTHER }), // another author
        rows.scope(4, {
          did: '',
          payload: cbor({ operation: 'spaceDeleted' }),
        }),
        rows.account(5),
        rows.create(6, { space: '' }), // public record
        rows.create(7), // above the window
      ]),
      selector,
    )
    expect(decoded.map((r) => r.seq)).toEqual([4, 5])
    expect(lastSeq).toBe(6)
  })

  // S24
  it('guards against zstd bombs', () => {
    const frame = compress(new Uint8Array(1024))
    expect(() => decompressBlock(frame, 100)).toThrow(MalformedError)
    expect(() => decompressBlock(frame, 100)).toThrow('exceeds size cap')
    expect(decompressBlock(frame, MAX_DECODED_BLOCK_BYTES)).toHaveLength(1024)
    expect(() => decompressBlock(new Uint8Array([1, 2, 3]))).toThrow(
      'invalid zstd frame',
    )
  })
})

describe('segment files', () => {
  const blocks = [
    blockFrame([rows.create(1), rows.create(2)]),
    blockFrame([rows.sync(3)]),
  ]
  const file = sealedSegment(blocks)

  // S25
  it('reads the sealed header, format 1 or 2', () => {
    expect(readSealedHeader(file)).toMatchObject({ version: 2, blockCount: 2 })
    expect(
      readSealedHeader(sealedSegment(blocks, { version: 1 })).version,
    ).toBe(1)
    expect(() =>
      readSealedHeader(sealedSegment(blocks, { version: 3 })),
    ).toThrow('unsupported segment version 3')
    expect(() =>
      readSealedHeader(sealedSegment(blocks, { checksum: 0n })),
    ).toThrow('unsealed')
  })

  // S25
  it('decodes a whole segment through its footer index', () => {
    expect(decodeSegment(file).map((r) => r.seq)).toEqual([1, 2, 3])
  })

  // S26
  it('streams frames across arbitrary chunk boundaries', async () => {
    async function* chunks(size: number) {
      for (let i = 0; i < file.length; i += size)
        yield file.subarray(i, i + size)
    }
    for (const size of [1, 7, 300, file.length]) {
      const frames: Uint8Array[] = []
      for await (const frame of streamSegmentFrames(chunks(size)))
        frames.push(frame)
      expect(frames).toEqual(blocks)
    }
  })

  // S26
  it('fails on a truncated segment', async () => {
    async function* truncated() {
      yield file.subarray(0, file.length - 120) // into the last frame
    }
    await expect(
      (async () => {
        for await (const _ of streamSegmentFrames(truncated())) void _
      })(),
    ).rejects.toThrow(MalformedError)
  })
})

describe('segment rows as events', () => {
  const cidOf = cidForRecord
  const decode = (...input: Parameters<typeof rows.create>[]) =>
    decodeBlockFrame(blockFrame(input.map(([seq, f]) => rows.create(seq, f))))

  // S27
  it('renders commits like the live encoder, with a lazy cid', async () => {
    const value = { $type: note.$type, text: 'hello' }
    const [row] = decode([7, { payload: cbor(value), indexedAt: 0 }]).rows
    // Lazy and cached: computed on the first read only.
    const hash = vi.fn(cidOf)
    const lazy = eventFromRow(row!, hash)
    expect(hash).not.toHaveBeenCalled()
    const commit = lazy.kind === 'commit' ? lazy.commit : undefined
    expect(Object.getOwnPropertyDescriptor(commit, 'cid')).toMatchObject({
      enumerable: true,
      get: expect.any(Function),
    })
    const first = commit?.operation !== 'delete' && commit?.cid
    expect(commit?.operation !== 'delete' && commit?.cid).toBe(first)
    expect(hash).toHaveBeenCalledTimes(1)
    const ev = eventFromRow(row!, cidOf)
    expect(ev).toMatchObject({
      seq: 7,
      time: '2025-11-10T12:00:00.123456Z',
      kind: 'commit',
      did: AUTHOR,
      space: BOARD,
      commit: {
        operation: 'create',
        collection: note.$type,
        rkey: rkeyOf(7),
        rev: REV,
      },
    })
    expect(
      ev.kind === 'commit' && ev.commit.operation !== 'delete' && ev.commit.cid,
    ).toBe((await cidForLex(value)).toString())
  })

  // S27
  it('maps kinds: update, resync replacement (a create), delete', () => {
    const ops = [SegKind.Update, SegKind.CreateResync, SegKind.Delete].map(
      (kind, i) => {
        const [row] = decodeBlockFrame(
          blockFrame([
            kind === SegKind.Delete
              ? rows.del(i + 1)
              : rows.create(i + 1, { kind }),
          ]),
        ).rows
        const ev = eventFromRow(row!, cidOf)
        return ev.kind === 'commit' && ev.commit.operation
      },
    )
    expect(ops).toEqual(['update', 'create', 'delete'])
  })

  // S27
  it('prefers an imported display time', () => {
    const [row] = decode([1, { indexedAt: 1_000_000 }]).rows
    expect(eventFromRow(row!, cidOf).time).toBe('1970-01-01T00:00:01.000000Z')
  })

  // S27
  it('decodes sync, account and scope payloads', () => {
    const { rows: decoded } = decodeBlockFrame(
      blockFrame([
        rows.sync(1),
        rows.account(2),
        rows.scope(3, {
          payload: cbor({
            cause: 'catalogueWithdrawn',
            operation: 'repoRemoved',
            lastKnownRev: REV,
          }),
        }),
        rows.scope(4, {
          did: '',
          payload: cbor({
            cause: 'authenticatedAuthority',
            operation: 'spaceDeleted',
          }),
        }),
      ]),
    )
    const events = decoded.map((row) => eventFromRow(row, cidOf))
    expect(events[0]).toMatchObject({
      kind: 'sync',
      did: AUTHOR,
      space: BOARD,
      sync: { did: AUTHOR, rev: REV, time: '2026-11-10T12:00:00Z' },
    })
    expect(events[1]).toEqual({
      seq: 2,
      time: '2025-11-10T12:00:00.123456Z',
      kind: 'account',
      did: AUTHOR,
      account: { did: AUTHOR, active: false, status: 'deactivated' },
    })
    expect(events[2]).toMatchObject({
      kind: 'scope',
      space: BOARD,
      scope: {
        operation: 'repoRemoved',
        did: AUTHOR,
        cause: 'catalogueWithdrawn',
        lastKnownRev: REV,
      },
    })
    expect(events[3]).toMatchObject({
      kind: 'scope',
      scope: { operation: 'spaceDeleted', cause: 'authenticatedAuthority' },
    })
    expect(events[3]?.kind === 'scope' && 'did' in events[3].scope).toBe(false)
  })

  // S27
  it('refuses an account row without active', () => {
    const [row] = decodeBlockFrame(
      blockFrame([rows.account(1, { payload: cbor({ did: AUTHOR }) })]),
    ).rows
    expect(() => eventFromRow(row!, cidOf)).toThrow(
      /missing required field active/,
    )
  })
})
