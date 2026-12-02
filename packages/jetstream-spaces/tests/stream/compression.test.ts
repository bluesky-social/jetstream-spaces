import { readFileSync } from 'node:fs'
import { zstdCompressSync } from 'node:zlib'
import { describe, expect, it } from 'vitest'
import {
  DictionaryFetchError,
  MalformedError,
} from '../../src/stream/errors.js'
import {
  type ZstdDictionary,
  decompressLiveFrame,
  dictionaryId,
} from '../../src/stream/live/dictionary.js'
import { JetstreamSpacesStream } from '../../src/stream/stream.js'
import {
  accountFrame,
  board,
  collect,
  commitFrame,
  errorFrame,
  infoFrame,
  scopeFrame,
  scriptedTransport,
  syncFrame,
} from '../fixtures/stream.js'

const SERVICE = 'http://127.0.0.1:3002'
const DICTIONARY_PATH = '/xrpc/network.bsky.jetstream.spaces.getZstdDictionary'

// The daemon's live-stream dictionary.
const DICT = new Uint8Array(
  readFileSync(
    new URL(
      '../fixtures/dictionaries/subscribe_events_20260811.zdict',
      import.meta.url,
    ),
  ),
)
const DICT_ID = 20260811

const compressed = (frame: string, dictionary = DICT): Uint8Array =>
  new Uint8Array(zstdCompressSync(Buffer.from(frame), { dictionary }))

interface DictionaryRequest {
  url: URL
  ifNoneMatch: string | null
}

/** A getZstdDictionary endpoint answering each request in turn. */
function dictionaryServer(
  answers: ((req: DictionaryRequest) => Response)[] = [],
): { fetch: typeof fetch; requests: DictionaryRequest[] } {
  const requests: DictionaryRequest[] = []
  const serve = (bytes: Uint8Array, id: number) =>
    new Response(bytes, {
      headers: {
        'content-type': 'application/octet-stream',
        etag: `"zstd-dict-${id}"`,
        'x-zstd-dictionary-id': String(id),
      },
    })
  const fetchImpl = (async (input: string | URL, init?: RequestInit) => {
    const url = new URL(String(input))
    expect(url.pathname).toBe(DICTIONARY_PATH)
    expect([...url.searchParams]).toEqual([])
    const headers = new Headers(init?.headers)
    const req = { url, ifNoneMatch: headers.get('if-none-match') }
    requests.push(req)
    const answer = answers[requests.length - 1]
    if (answer) return answer(req)
    if (req.ifNoneMatch === `"zstd-dict-${DICT_ID}"`) {
      return new Response(null, { status: 304 })
    }
    return serve(DICT, DICT_ID)
  }) as typeof fetch
  return { fetch: fetchImpl, requests }
}

describe('compressed live frames', () => {
  // S14, S15, S18
  it('fetches the dictionary before each dial, conditionally, and decodes binary frames', async () => {
    const dictionary = dictionaryServer()
    const { transport, urls, modes } = scriptedTransport([
      [compressed(commitFrame(1))],
      [compressed(commitFrame(2))],
    ])
    const stream = new JetstreamSpacesStream({
      service: SERVICE,
      fetch: dictionary.fetch,
    })
    const events = await collect(
      stream.live(board, { liveTransport: transport }),
    )
    expect(events.map((e) => e.seq)).toEqual([1, 2])
    expect(urls.map((u) => u.searchParams.get('zstdDictionary'))).toEqual([
      String(DICT_ID),
      String(DICT_ID),
    ])
    expect(dictionary.requests.map((r) => r.ifNoneMatch)).toEqual([
      null,
      `"zstd-dict-${DICT_ID}"`,
    ])
    // A compressed read runs the WebSocket in binary mode.
    expect(modes).toEqual(['binary'])
  })

  // S14
  it('sends If-None-Match on every attempt, retries included, and keeps the dictionary on a 304', async () => {
    const etag = `"zstd-dict-${DICT_ID}"`
    const retries: number[] = []
    const dictionary = dictionaryServer([
      () => new Response(DICT, { headers: { etag } }),
      () =>
        new Response(null, { status: 503, headers: { 'retry-after': '0' } }),
      // Then the default: 304 to a matching If-None-Match.
    ])
    const { transport, urls } = scriptedTransport([
      [compressed(commitFrame(1))],
      [compressed(commitFrame(2))],
    ])
    const events = await collect(
      new JetstreamSpacesStream({
        service: SERVICE,
        fetch: dictionary.fetch,
        retry: { onRetry: (_err, info) => retries.push(info.attempt) },
      }).live(board, { liveTransport: transport }),
    )
    expect(dictionary.requests.map((r) => r.ifNoneMatch)).toEqual([
      null,
      etag,
      etag,
    ])
    expect(retries).toEqual([1])
    expect(urls.map((u) => u.searchParams.get('zstdDictionary'))).toEqual([
      String(DICT_ID),
      String(DICT_ID),
    ])
    expect(events.map((e) => e.seq)).toEqual([1, 2])
  })

  // S15
  it('names the dictionary by the ID in its header, and decodes binary frames to the same events as text ones', async () => {
    // HTTP headers naming another ID: the dictionary's own header wins.
    const dictionary = dictionaryServer([
      () =>
        new Response(DICT, {
          headers: { etag: '"zstd-dict-1"', 'x-zstd-dictionary-id': '1' },
        }),
    ])
    const frames = [
      commitFrame(1),
      syncFrame(2),
      scopeFrame(3),
      accountFrame(4),
      commitFrame(5, { operation: 'delete' }),
      infoFrame('OutdatedCursor'),
      errorFrame('ConsumerTooSlow'),
    ]
    const read = async (
      stream: JetstreamSpacesStream,
      chunks: (string | Uint8Array)[],
    ) => {
      const script = scriptedTransport([chunks])
      const infos: unknown[] = []
      const errors: Error[] = []
      const events = await collect(
        stream.live(board, {
          liveTransport: script.transport,
          onInfo: (info) => infos.push(info),
          onError: (err) => errors.push(err),
        }),
      )
      return { events, infos, errors, ...script }
    }
    const binary = await read(
      new JetstreamSpacesStream({ service: SERVICE, fetch: dictionary.fetch }),
      frames.map((frame) => compressed(frame)),
    )
    const text = await read(
      new JetstreamSpacesStream({ service: SERVICE, compress: false }),
      frames,
    )
    expect(binary.urls[0]?.searchParams.get('zstdDictionary')).toBe(
      String(DICT_ID),
    )
    expect(binary.events.map((e) => e.seq)).toEqual([1, 2, 3, 4, 5])
    expect(binary.events).toEqual(text.events)
    expect(binary.infos).toEqual(text.infos)
    expect(binary.errors).toEqual(text.errors)
    expect([binary.modes, text.modes]).toEqual([['binary'], ['text']])
  })

  // S20
  it('fails the read, before any dial, on a dictionary that is not a structured one', async () => {
    const dictionary = dictionaryServer([
      () =>
        new Response(new Uint8Array(64), {
          headers: { etag: '"zstd-dict-0"' },
        }),
    ])
    const { transport, urls } = scriptedTransport([
      [compressed(commitFrame(1))],
    ])
    const error = await collect(
      new JetstreamSpacesStream({
        service: SERVICE,
        fetch: dictionary.fetch,
      }).live(board, { liveTransport: transport }),
    ).catch((err: unknown) => err)
    expect(error).toBeInstanceOf(MalformedError)
    expect(urls).toEqual([])
    expect(dictionary.requests).toHaveLength(1)
  })

  // S16
  it('keeps decoding a frame of the previous dictionary after a change', async () => {
    // A dictionary with a valid header and a new ID, but contents zstd
    // rejects: frames still compressed with the old one decode with it.
    const changed = new Uint8Array(64)
    new DataView(changed.buffer).setUint32(0, 0xec30a437, true)
    new DataView(changed.buffer).setUint32(4, 7, true)
    const dictionary = dictionaryServer([
      () => new Response(DICT, { headers: { etag: '"zstd-dict-20260811"' } }),
      () => new Response(changed, { headers: { etag: '"zstd-dict-7"' } }),
    ])
    const { transport, urls } = scriptedTransport([
      [compressed(commitFrame(1))],
      [compressed(commitFrame(2))],
    ])
    const stream = new JetstreamSpacesStream({
      service: SERVICE,
      fetch: dictionary.fetch,
    })
    const errors: Error[] = []
    const events = await collect(
      stream.live(board, {
        liveTransport: transport,
        onError: (e) => errors.push(e),
      }),
    )
    expect(urls.map((u) => u.searchParams.get('zstdDictionary'))).toEqual([
      String(DICT_ID),
      '7',
    ])
    expect(events.map((e) => e.seq)).toEqual([1, 2])
    expect(errors).toEqual([])
  })

  // S17
  it('reports and skips a frame no dictionary decodes', async () => {
    const dictionary = dictionaryServer()
    const { transport } = scriptedTransport([
      [
        new Uint8Array([1, 2, 3]),
        compressed(errorFrame('ConsumerTooSlow')),
        compressed(commitFrame(4)),
      ],
    ])
    const errors: Error[] = []
    const events = await collect(
      new JetstreamSpacesStream({
        service: SERVICE,
        fetch: dictionary.fetch,
      }).live(board, {
        liveTransport: transport,
        onError: (e) => errors.push(e),
      }),
    )
    expect(events.map((e) => e.seq)).toEqual([4])
    expect(errors.map((e) => e.name)).toEqual([
      'MalformedError',
      'XrpcSubscriptionError',
    ])
  })

  // S18
  it('sends no dictionary parameter and fetches nothing with compress: false', async () => {
    const dictionary = dictionaryServer()
    const { transport, urls, modes } = scriptedTransport([[commitFrame(1)]])
    const events = await collect(
      new JetstreamSpacesStream({
        service: SERVICE,
        fetch: dictionary.fetch,
        compress: false,
      }).live(board, { liveTransport: transport }),
    )
    expect(events.map((e) => e.seq)).toEqual([1])
    expect(urls[0]?.searchParams.has('zstdDictionary')).toBe(false)
    expect(dictionary.requests).toEqual([])
    // Text frames: the WebSocket runs in text mode.
    expect(modes).toEqual(['text'])
  })

  // S19
  it('retries a transient dictionary failure, and fails the read on a permanent one', async () => {
    const retries: unknown[] = []
    const flaky = dictionaryServer([
      () =>
        new Response(null, { status: 503, headers: { 'retry-after': '0' } }),
    ])
    const { transport } = scriptedTransport([[compressed(commitFrame(1))]])
    const events = await collect(
      new JetstreamSpacesStream({
        service: SERVICE,
        fetch: flaky.fetch,
        retry: { onRetry: (_err, info) => retries.push(info.target) },
      }).live(board, { liveTransport: transport }),
    )
    expect(events.map((e) => e.seq)).toEqual([1])
    expect(retries).toEqual([{ kind: 'dictionary' }])

    const missing = dictionaryServer([
      () => new Response(null, { status: 404 }),
    ])
    const refused = scriptedTransport([[compressed(commitFrame(1))]])
    const error = await collect(
      new JetstreamSpacesStream({
        service: SERVICE,
        fetch: missing.fetch,
      }).live(board, { liveTransport: refused.transport }),
    ).catch((err: unknown) => err)
    expect(error).toBeInstanceOf(DictionaryFetchError)
    expect((error as DictionaryFetchError).status).toBe(404)
    expect(refused.urls).toEqual([])
  })
})

describe('dictionaries', () => {
  // S15, S20
  it('reads the ID from the dictionary header', () => {
    expect(dictionaryId(DICT)).toBe(DICT_ID)
    expect(() => dictionaryId(new Uint8Array(8))).toThrow(MalformedError)
  })

  // S16
  it('tries dictionaries newest first', () => {
    const current: ZstdDictionary = {
      id: DICT_ID,
      bytes: DICT,
      etag: undefined,
    }
    const other: ZstdDictionary = {
      id: 1,
      bytes: new TextEncoder().encode('raw content, not this frame'),
      etag: undefined,
    }
    const frame = compressed('{"hello":"world"}')
    expect(
      new TextDecoder().decode(decompressLiveFrame(frame, [other, current])),
    ).toBe('{"hello":"world"}')
    expect(() => decompressLiveFrame(frame, [other])).toThrow(MalformedError)
  })
})
