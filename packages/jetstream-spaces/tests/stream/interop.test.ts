import {
  type ChildProcess,
  execFile,
  execFileSync,
  spawn,
} from 'node:child_process'
import { once } from 'node:events'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { createInterface } from 'node:readline'
import { promisify } from 'node:util'
import { buildAgent } from '@atproto/lex-client'
import { LexValidationError, l } from '@atproto/lex-schema'
import { afterAll, beforeAll, describe, expect, it } from 'vitest'
import { MemoryCursorStore } from '../../src/stream/cursor-store.js'
import { ArchiveChangedError } from '../../src/stream/errors.js'
import { JetstreamSpacesIndexer } from '../../src/stream/indexer.js'
import { dictionaryId } from '../../src/stream/live/dictionary.js'
import { websocketLiveTransport } from '../../src/stream/live/transport.js'
import { JetstreamSpacesStream } from '../../src/stream/stream.js'
import type { TypedEvent, UnvalidatedEvent } from '../../src/stream/events.js'
import { decodeBlockFrame } from '../../src/stream/segment/block.js'
import { getBlock } from '../../src/stream/xrpc/download.js'
import { planSnapshot } from '../../src/stream/xrpc/plan.js'

function hasGo(): boolean {
  try {
    execFileSync('go', ['version'], { stdio: 'ignore' })
    return true
  } catch {
    return false
  }
}

const note = l.record('tid', 'com.example.note', l.object({ text: l.string() }))
const board = l.space('any', 'com.example.board', [note.$type])

const OWNER = 'did:plc:aaaaaaaaaaaaaaaaaaaaaaaa'
const ALICE = 'did:plc:bbbbbbbbbbbbbbbbbbbbbbbb'
const BOB = 'did:plc:cccccccccccccccccccccccc'
const CAROL = 'did:plc:dddddddddddddddddddddddd'
const BOARD_A = `at://${OWNER}/space/com.example.board/one`
const BOARD_B = `at://${OWNER}/space/com.example.board/two`
const BOARD_C = `at://${OWNER}/space/com.example.board/three`

interface Written {
  label: string
  seq: number
}

// A compact view of an event, by the label the fixture wrote it under.
function describeEvent(
  event: UnvalidatedEvent<typeof board> | TypedEvent<typeof board, typeof note>,
  labels: Map<number, string>,
): unknown[] {
  const label = labels.get(event.seq)
  switch (event.kind) {
    case 'commit':
      return [
        label,
        'commit',
        event.commit.operation,
        String(event.space),
        event.did,
      ]
    case 'sync':
      return [label, 'sync', String(event.space), event.did, event.sync.rev]
    case 'scope':
      return [label, 'scope', String(event.space), event.scope]
    case 'account':
      return [label, 'account', event.account]
  }
}

const isAliceAccount = (event: { kind: string; did?: string }) =>
  event.kind === 'account' && event.did === ALICE

// Builds testdata/stream, which serves a real Spaces archive and live stream
// from the daemon's embedded Jetstream runtime (jetstream/ at the repository root).
describe.skipIf(!hasGo())('Go interop: stream and archive', () => {
  const cleanup: (() => Promise<unknown>)[] = []
  let fixture: ChildProcess
  let next: (kind: string) => Promise<Record<string, any>>
  let root: string
  let labels: Map<number, string>
  let seqOf: (label: string) => number
  let stream: JetstreamSpacesStream

  beforeAll(async () => {
    const temporary = await mkdtemp(join(tmpdir(), 'jetstream-spaces-stream-'))
    cleanup.push(() => rm(temporary, { recursive: true, force: true }))
    const binary = join(temporary, 'fixture')
    await promisify(execFile)(
      'go',
      ['build', '-o', binary, './testdata/stream'],
      {
        cwd: new URL('../..', import.meta.url).pathname,
      },
    )
    fixture = spawn(binary, { stdio: ['pipe', 'pipe', 'pipe'] })
    let diagnostics = ''
    fixture.stderr?.setEncoding('utf8').on('data', (chunk: string) => {
      diagnostics += chunk
    })
    cleanup.push(async () => {
      if (fixture.exitCode === null) {
        fixture.stdin?.end()
        await once(fixture, 'exit')
      }
      expect(diagnostics).toBe('')
    })
    const lines = createInterface({ input: fixture.stdout! })[
      Symbol.asyncIterator
    ]()
    next = async (kind) => {
      const line = await lines.next()
      expect(line.done, 'Go fixture exited unexpectedly').toBe(false)
      const message = JSON.parse(line.value as string) as Record<string, any>
      expect(message['kind'], JSON.stringify(message)).toBe(kind)
      return message
    }
    const ready = await next('ready')
    root = ready['root'] as string
    labels = new Map(
      (ready['events'] as Written[]).map(({ label, seq }) => [seq, label]),
    )
    seqOf = (label) => {
      for (const [seq, l] of labels) if (l === label) return seq
      throw new Error(`no event ${label}`)
    }
    expect(ready['sealedTip']).toBe(seqOf('n2-delete'))
    stream = new JetstreamSpacesStream(root)
  }, 180_000)

  afterAll(async () => {
    for (const step of cleanup.reverse()) await step()
  })

  const sealedHistory = () => [
    ['n1', 'commit', 'create', BOARD_A, ALICE],
    ['n2', 'commit', 'create', BOARD_A, BOB],
    ['n1-update', 'commit', 'update', BOARD_A, ALICE],
    ['sync', 'sync', BOARD_B, ALICE, '3l3qo2vutsw2b'],
    // A sync's replacement records arrive as creates.
    ['resync', 'commit', 'create', BOARD_B, ALICE],
    // Fails the note schema: yielded, with its validation error.
    ['n2-invalid', 'commit', 'update', BOARD_A, BOB],
    [
      'repoRemoved',
      'scope',
      BOARD_B,
      {
        operation: 'repoRemoved',
        did: ALICE,
        cause: 'catalogueWithdrawn',
        lastKnownRev: '3l3qo2vutsw2b',
      },
    ],
    [
      'account',
      'account',
      {
        did: CAROL,
        active: false,
        status: 'takendown',
        time: '2026-11-10T12:00:00Z',
      },
    ],
    [
      'spaceDeleted',
      'scope',
      BOARD_C,
      { operation: 'spaceDeleted', cause: 'authenticatedAuthority' },
    ],
    ['n2-delete', 'commit', 'delete', BOARD_A, BOB],
  ]

  // S52, S53
  it('snapshots the sealed archive: space type, typed records, scope, sync and account', async () => {
    const errors: Error[] = []
    const events = []
    for await (const event of stream.snapshot(board, {
      collections: [note],
      onError: (err) => errors.push(err),
    })) {
      events.push(event)
    }
    // The forum record is another space type; the deleted space's earlier
    // record was purged by the daemon.
    expect(events.map((e) => describeEvent(e, labels))).toEqual(sealedHistory())
    expect(errors).toEqual([])
    const invalid = events.find((e) => e.seq === seqOf('n2-invalid'))
    expect(
      invalid?.kind === 'commit' &&
        invalid.commit.operation !== 'delete' &&
        invalid.commit.validationError,
    ).toBeInstanceOf(LexValidationError)
    const update = events.find((e) => e.seq === seqOf('n1-update'))
    expect(update?.kind === 'commit' && update.commit).toMatchObject({
      record: { $type: note.$type, text: 'first, edited' },
      cid: expect.stringMatching(/^bafyrei/),
    })
    expect(update?.time).toMatch(/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{6}Z$/)
  })

  // S54
  it('converts DAG-CBOR records without validating them under an NSID filter', async () => {
    const events = []
    for await (const event of stream.snapshot(board, {
      kinds: ['commit'],
      collections: ['com.example.note'],
    })) {
      events.push(event)
    }
    expect(events.map((e) => labels.get(e.seq))).toEqual([
      'n1',
      'n2',
      'n1-update',
      'resync',
      'n2-invalid',
      'n2-delete',
    ])
    const records = events.map((e) =>
      e.kind === 'commit' && e.commit.operation !== 'delete'
        ? e.commit.record
        : undefined,
    )
    expect(records[0]).toEqual({ $type: 'com.example.note', text: 'first' })
    // No schema: the invalid record is converted, not validated.
    expect(records[4]).toEqual({ $type: 'com.example.note', text: 42 })
  })

  // S52, S55
  it('downloads single blocks with getBlock', async () => {
    // The daemon plans these one-block segments whole: fetch a block directly.
    const agent = buildAgent(root)
    const plan = await planSnapshot(agent, {})
    expect(plan.sealedTipSeq).toBe(seqOf('n2-delete'))
    const [entry] = plan.segments
    expect(entry).toMatchObject({ formatVersion: 2, minSeq: 1 })
    const frame = await getBlock(agent, entry!.name, 0)
    const { rows } = decodeBlockFrame(frame)
    expect(rows.map((r) => [labels.get(r.seq), r.space])).toEqual([
      ['n1', BOARD_A],
      ['n2', BOARD_A],
      ['forum', `at://${OWNER}/space/com.example.forum/one`],
      ['n1-update', BOARD_A],
    ])
  })

  // S56
  it("compresses the live stream with the daemon's dictionary", async () => {
    const res = await fetch(
      new URL('/xrpc/network.bsky.jetstream.spaces.getZstdDictionary', root),
    )
    expect(res.status).toBe(200)
    const id = dictionaryId(new Uint8Array(await res.arrayBuffer()))

    const urls: URL[] = []
    const ws = websocketLiveTransport()
    const cursor = new MemoryCursorStore()
    await cursor.save(0) // from the start: seq 1
    const controller = new AbortController()
    const seen: number[] = []
    for await (const ev of stream.live(board, {
      cursor,
      signal: controller.signal,
      liveTransport: {
        stream: (getUrl, signal, dataMode) =>
          ws.stream(
            async () => {
              const url = await getUrl()
              urls.push(new URL(url))
              return url
            },
            signal,
            dataMode,
          ),
      },
    })) {
      // Served from the archive by the live endpoint, compressed.
      seen.push(ev.seq)
      controller.abort()
    }
    expect(urls[0]?.searchParams.get('zstdDictionary')).toBe(String(id))
    expect(seen).toEqual([seqOf('n1')])
  })

  // S57
  it('bounds a replay that the sealed archive covers', async () => {
    const events = []
    for await (const event of stream.replay(board, {
      afterSeq: seqOf('repoRemoved'),
      beforeSeq: seqOf('n2-delete'),
    })) {
      events.push(labels.get(event.seq))
    }
    expect(events).toEqual(['account', 'spaceDeleted', 'n2-delete'])
  })

  // S58
  it('follows the live tail: replay hand-off, resume, bounded replay, runner, and a replaced archive', async () => {
    // Every reader below is on the live tail before the batch is written:
    // each one's transport reports its connection.
    const connections: Promise<void>[] = []
    const onTail = () => {
      let connected: () => void = () => {}
      connections.push(new Promise<void>((resolve) => (connected = resolve)))
      return websocketLiveTransport({ onConnect: () => connected() })
    }

    // A cursor from another archive: the daemon is behind it, so it starts at
    // its tip, below the cursor.
    const replaced = new MemoryCursorStore()
    await replaced.save(500)
    const changed = (async () => {
      for await (const _ of stream.live(board, {
        cursor: replaced,
        liveTransport: onTail(),
      })) {
        void _
      }
    })().catch((err: unknown) => err)

    const replay = new AbortController()
    const replayed = (async () => {
      const out: TypedEvent<typeof board, typeof note>[] = []
      for await (const event of stream.replay(board, {
        collections: [note],
        signal: replay.signal,
        liveTransport: onTail(),
      })) {
        out.push(event)
        if (isAliceAccount(event)) replay.abort()
      }
      return out
    })()

    const tail = new AbortController()
    const tailTransport = onTail()
    const resumed = (async () => {
      const cursor = new MemoryCursorStore()
      await cursor.save(seqOf('n2-delete'))
      const out: number[] = []
      for await (const event of stream.live(board, {
        cursor,
        signal: tail.signal,
        liveTransport: tailTransport,
      })) {
        out.push(event.seq)
        if (isAliceAccount(event)) tail.abort()
      }
      return out
    })()

    const bounded = (async () => {
      const out: number[] = []
      for await (const event of stream.replay(board, {
        afterSeq: seqOf('spaceDeleted'),
        beforeSeq: seqOf('n2-delete') + 1,
        liveTransport: onTail(),
      })) {
        out.push(event.seq)
      }
      return out
    })()

    const calls: unknown[] = []
    const runnerCursor = new MemoryCursorStore()
    const runner = new AbortController()
    const indexer = new JetstreamSpacesIndexer(board)
      .commit(note, {
        put: (e) => void calls.push(['put', e.seq, e.record.text]),
        del: (e) => void calls.push(['del', e.seq, e.reason, String(e.space)]),
      })
      .space({
        deleted: (e) => void calls.push(['deleted', String(e.space), e.cause]),
        authorRemoved: (e) =>
          void calls.push(['authorRemoved', String(e.space), e.did, e.cause]),
        authorReset: (e) =>
          void calls.push(['authorReset', String(e.space), e.did, e.rev]),
      })
      .account((e) => {
        calls.push(['account', e.did, e.active, e.status])
        if (e.did === ALICE) runner.abort()
      })
    const running = stream.runner(indexer).replay({
      cursor: runnerCursor,
      signal: runner.signal,
      liveTransport: onTail(),
    })

    expect(connections).toHaveLength(5)
    await Promise.all(connections)
    fixture.stdin?.write('live\n')
    const live = await next('live')
    for (const { label, seq } of live['events'] as Written[])
      labels.set(seq, label)

    const liveEvents = [
      ['n4', 'commit', 'create', BOARD_A, ALICE],
      [
        'account-live',
        'account',
        { did: ALICE, active: true, time: '2026-11-10T12:00:00Z' },
      ],
    ]
    expect((await replayed).map((e) => describeEvent(e, labels))).toEqual([
      ...sealedHistory(),
      ...liveEvents,
    ])
    expect((await resumed).map((seq) => labels.get(seq))).toEqual([
      'n4',
      'account-live',
    ])
    expect((await bounded).map((seq) => labels.get(seq))).toEqual([
      'n2-delete',
      'n4',
    ])

    const error = await changed
    expect(error).toBeInstanceOf(ArchiveChangedError)
    expect(error).toMatchObject({ expectedSeq: 500, receivedSeq: seqOf('n4') })

    await running
    const named = calls.map((call) =>
      Array.isArray(call) && (call[0] === 'put' || call[0] === 'del')
        ? [call[0], labels.get(call[1] as number), ...call.slice(2)]
        : call,
    )
    expect(named).toEqual([
      ['put', 'n1', 'first'],
      ['put', 'n2', 'second'],
      ['put', 'n1-update', 'first, edited'],
      ['authorReset', BOARD_B, ALICE, '3l3qo2vutsw2b'],
      ['put', 'resync', 'replacement'],
      ['del', 'n2-invalid', 'invalid', BOARD_A],
      ['authorRemoved', BOARD_B, ALICE, 'catalogueWithdrawn'],
      ['account', CAROL, false, 'takendown'],
      ['deleted', BOARD_C, 'authenticatedAuthority'],
      ['del', 'n2-delete', 'deleted', BOARD_A],
      ['put', 'n4', 'live'],
      ['account', ALICE, true, undefined],
    ])
    expect(await runnerCursor.load()).toBe(seqOf('account-live'))

    // The replay above stops at account-live, before forum-live arrives: a
    // replay bounded at forum-live passes it on the tail and ends there,
    // without yielding it (another space type).
    const throughForum: (string | undefined)[] = []
    for await (const event of stream.replay(board, {
      afterSeq: seqOf('n2-delete'),
      beforeSeq: seqOf('forum-live'),
      collections: [note],
    })) {
      throughForum.push(labels.get(event.seq))
    }
    expect(throughForum).toEqual(['n4', 'account-live'])
  }, 60_000)
})
