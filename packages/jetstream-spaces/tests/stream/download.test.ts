import { buildAgent } from '@atproto/lex-client'
import { describe, expect, it } from 'vitest'
import { DownloadError } from '../../src/stream/errors.js'
import { getBlock, streamSegment } from '../../src/stream/xrpc/download.js'
import type { RetryInfo } from '../../src/stream/xrpc/retry.js'

const SERVICE = 'http://127.0.0.1:3002'
const fast = { baseDelayMs: 0, maxDelayMs: 0 }
const agent = (fetch: typeof globalThis.fetch) =>
  buildAgent({ service: SERVICE, fetch })

async function bytesOf(src: AsyncIterable<Uint8Array>): Promise<number[]> {
  const out: number[] = []
  for await (const chunk of src) out.push(...chunk)
  return out
}

/** A body that yields `bytes` and then fails, mid-stream. */
function breakingBody(bytes: Uint8Array): ReadableStream<Uint8Array> {
  let sent = false
  return new ReadableStream({
    pull(controller) {
      if (!sent) {
        sent = true
        controller.enqueue(bytes)
      } else {
        controller.error(new TypeError('connection reset'))
      }
    },
  })
}

describe('getBlock', () => {
  // S36
  it('retries transient failures, honoring the policy', async () => {
    let calls = 0
    const retries: RetryInfo[] = []
    const fetchImpl = (async (url: URL) => {
      calls++
      expect(Object.fromEntries(url.searchParams)).toEqual({
        segment: 'seg.jss',
        blockIndex: '4',
      })
      if (calls === 1) throw new TypeError('fetch failed')
      if (calls === 2) return new Response('busy', { status: 503 })
      return new Response(new Uint8Array([1, 2, 3]))
    }) as unknown as typeof fetch
    const frame = await getBlock(agent(fetchImpl), 'seg.jss', 4, undefined, {
      ...fast,
      onRetry: (_err, info) => retries.push(info),
    })
    expect([...frame]).toEqual([1, 2, 3])
    expect(retries.map((r) => [r.attempt, r.target])).toEqual([
      [1, { kind: 'block', name: 'seg.jss', blockIndex: 4 }],
      [2, { kind: 'block', name: 'seg.jss', blockIndex: 4 }],
    ])
  })

  // S36
  it('fails at once on a non-retryable status', async () => {
    let calls = 0
    const fetchImpl = (async () => {
      calls++
      return Response.json({ error: 'BlockNotFound' }, { status: 404 })
    }) as unknown as typeof fetch
    const error = await getBlock(agent(fetchImpl), 'seg.jss', 9, undefined, {
      ...fast,
      onRetry: () => expect.fail('a 404 is not retried'),
    }).catch((err: unknown) => err)
    expect(calls).toBe(1)
    expect(error).toBeInstanceOf(DownloadError)
    expect((error as DownloadError).status).toBe(404)
    expect(String((error as DownloadError).cause)).toContain('BlockNotFound')
  })
})

describe('streamSegment', () => {
  const file = new Uint8Array(Array.from({ length: 20 }, (_, i) => i))

  // S36
  it('resumes a broken download with Range and If-Range', async () => {
    const requests: Headers[] = []
    const fetchImpl = (async (_url: URL, init: RequestInit) => {
      const headers = new Headers(init.headers)
      requests.push(headers)
      if (requests.length === 1) {
        return new Response(breakingBody(file.subarray(0, 8)), {
          headers: { etag: '"abc"' },
        })
      }
      return new Response(file.slice(8), {
        status: 206,
        headers: { 'content-range': `bytes 8-19/20` },
      })
    }) as unknown as typeof fetch
    expect(
      await bytesOf(
        streamSegment(agent(fetchImpl), 'seg.jss', undefined, fast),
      ),
    ).toEqual([...file])
    expect(requests[1]?.get('range')).toBe('bytes=8-')
    expect(requests[1]?.get('if-range')).toBe('"abc"')
  })

  // S36
  it('retries a resume answered with a retryable status', async () => {
    const requests: Headers[] = []
    const fetchImpl = (async (_url: URL, init: RequestInit) => {
      requests.push(new Headers(init.headers))
      if (requests.length === 1) {
        return new Response(breakingBody(file.subarray(0, 8)), {
          headers: { etag: '"abc"' },
        })
      }
      if (requests.length === 2) return new Response(null, { status: 503 })
      return new Response(file.slice(8), {
        status: 206,
        headers: { 'content-range': `bytes 8-19/20` },
      })
    }) as unknown as typeof fetch
    expect(
      await bytesOf(
        streamSegment(agent(fetchImpl), 'seg.jss', undefined, fast),
      ),
    ).toEqual([...file])
    expect(requests.map((h) => h.get('range'))).toEqual([
      null,
      'bytes=8-',
      'bytes=8-',
    ])
  })

  // S36
  it('refuses to splice a resume that is not the same generation', async () => {
    let calls = 0
    const fetchImpl = (async () =>
      ++calls === 1
        ? new Response(breakingBody(file.subarray(0, 8)), {
            headers: { etag: '"abc"' },
          })
        : new Response(file.slice())) as unknown as typeof fetch
    await expect(
      bytesOf(streamSegment(agent(fetchImpl), 'seg.jss', undefined, fast)),
    ).rejects.toThrow(/cannot splice/)
  })
})
