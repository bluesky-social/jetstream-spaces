import { readFileSync } from 'node:fs'
import { type IncomingMessage, createServer } from 'node:http'
import type { AddressInfo } from 'node:net'
import type { Duplex } from 'node:stream'
import { zstdCompressSync } from 'node:zlib'
import { DataModeError, HandshakeRejectedError } from '@atproto/ws-client'
import { afterEach, describe, expect, it } from 'vitest'
import { type WebSocket, WebSocketServer } from 'ws'
import { websocketLiveTransport } from '../../src/stream/live/transport.js'
import { JetstreamSpacesStream } from '../../src/stream/stream.js'
import { board, commitFrame } from '../fixtures/stream.js'

type Handler = (
  socket: WebSocket | undefined,
  req: IncomingMessage,
  refuse: (status: number) => void,
) => void

/** A subscribeEvents endpoint that hands each upgrade to `handlers[n]`. */
async function serve(handlers: Handler[]) {
  const wss = new WebSocketServer({ noServer: true })
  const server = createServer((_req, res) => res.writeHead(404).end())
  const requests: URL[] = []
  server.on('upgrade', (req: IncomingMessage, raw: Duplex, head: Buffer) => {
    requests.push(new URL(req.url ?? '/', 'http://x'))
    const handler = handlers[requests.length - 1]
    const refuse = (status: number) => {
      raw.end(`HTTP/1.1 ${status} Nope\r\nContent-Length: 0\r\n\r\n`)
    }
    if (!handler) return refuse(503)
    let refused = false
    handler(undefined, req, (status) => {
      refused = true
      refuse(status)
    })
    if (refused) return
    wss.handleUpgrade(req, raw, head, (socket) => handler(socket, req, refuse))
  })
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
  const { port } = server.address() as AddressInfo
  return {
    url: `http://127.0.0.1:${port}`,
    requests,
    close: async () => {
      for (const client of wss.clients) client.terminate()
      await new Promise((resolve) => server.close(resolve))
    },
  }
}

const cleanups: (() => Promise<void>)[] = []
afterEach(async () => {
  for (const cleanup of cleanups.splice(0)) await cleanup()
})

const transport = () =>
  websocketLiveTransport({ maxReconnectSeconds: 0.01, heartbeat: false })

describe('live over a real WebSocket', () => {
  // S13
  it('reconnects after a clean close and resumes from its cursor', async () => {
    const server = await serve([
      (socket) => {
        if (!socket) return
        socket.send(commitFrame(1))
        socket.send(commitFrame(2))
        socket.close(1000)
      },
      (socket) => {
        if (!socket) return
        socket.send(commitFrame(2))
        socket.send(commitFrame(3))
      },
    ])
    cleanups.push(server.close)
    const controller = new AbortController()
    const seen: number[] = []
    for await (const event of new JetstreamSpacesStream({
      service: server.url,
      compress: false,
    }).live(board, {
      liveTransport: transport(),
      signal: controller.signal,
    })) {
      seen.push(event.seq)
      if (event.seq === 3) controller.abort()
    }
    expect(seen).toEqual([1, 2, 3])
    expect(server.requests.map((u) => u.searchParams.get('cursor'))).toEqual([
      null,
      '2',
    ])
    expect(server.requests[0]?.pathname).toBe(
      '/xrpc/network.bsky.jetstream.spaces.subscribeEvents',
    )
  })

  // S13
  it('retries a 503 and gives up on a 400', async () => {
    const server = await serve([
      (_socket, _req, refuse) => refuse(503),
      (_socket, _req, refuse) => refuse(400),
    ])
    cleanups.push(server.close)
    const error = await (async () => {
      for await (const _ of new JetstreamSpacesStream({
        service: server.url,
        compress: false,
      }).live(board, {
        liveTransport: transport(),
      })) {
        void _
      }
    })().catch((err: unknown) => err)
    expect(error).toBeInstanceOf(HandshakeRejectedError)
    expect((error as HandshakeRejectedError).status).toBe(400)
    expect(server.requests).toHaveLength(2)
  })

  // S18: each read runs ws-client in its own data mode, binary when
  // compressed, text otherwise; a frame of the other kind is fatal.
  it('runs a compressed read in binary mode and an uncompressed one in text mode', async () => {
    const DICT = new Uint8Array(
      readFileSync(
        new URL(
          '../fixtures/dictionaries/subscribe_events_20260811.zdict',
          import.meta.url,
        ),
      ),
    )
    const server = await serve([
      // A binary frame to a text read.
      (socket) => socket?.send(Buffer.from(commitFrame(1))),
      // A text frame to a binary read.
      (socket) => socket?.send(commitFrame(1)),
      // A compressed binary frame to a binary read.
      (socket) =>
        socket?.send(
          zstdCompressSync(Buffer.from(commitFrame(1)), { dictionary: DICT }),
        ),
    ])
    cleanups.push(server.close)
    const dictionary = (async () =>
      new Response(DICT, {
        headers: { etag: '"zstd-dict-20260811"' },
      })) as unknown as typeof fetch
    const read = async (stream: JetstreamSpacesStream) => {
      const controller = new AbortController()
      const seen: number[] = []
      const error = await (async () => {
        for await (const event of stream.live(board, {
          liveTransport: transport(),
          signal: controller.signal,
        })) {
          seen.push(event.seq)
          controller.abort()
        }
      })().catch((err: unknown) => err)
      return { seen, error }
    }
    const text = await read(
      new JetstreamSpacesStream({ service: server.url, compress: false }),
    )
    expect(text.error).toBeInstanceOf(DataModeError)
    expect(text.seen).toEqual([])
    const compressed = () =>
      new JetstreamSpacesStream({ service: server.url, fetch: dictionary })
    const mismatched = await read(compressed())
    expect(mismatched.error).toBeInstanceOf(DataModeError)
    expect(mismatched.seen).toEqual([])
    const binary = await read(compressed())
    expect(binary.error).toBeUndefined()
    expect(binary.seen).toEqual([1])
    expect(server.requests).toHaveLength(3)
    expect(server.requests[2]?.searchParams.get('zstdDictionary')).toBe(
      '20260811',
    )
  })
})
