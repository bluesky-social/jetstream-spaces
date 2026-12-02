import { CloseCode } from '@atproto/ws-client'
import { describe, expect, it } from 'vitest'
import {
  Connection,
  type IncomingOperation,
  type RequestHandler,
} from '../src/connection.js'
import { JetstreamSpacesError } from '../src/errors.js'
import type { JetstreamSpacesProvider } from '../src/provider.js'
import { JetstreamSpacesController } from '../src/controller.js'
import type {
  AppSender,
  AppTransport,
  AppTransportConnectOpts,
} from '../src/transport.js'
import { BOARD_A } from './fixtures/harness.js'

/** A sender whose writes flush only when told to, or never. */
class ManualSender implements AppSender {
  readonly sent: string[] = []
  readonly closes: number[] = []
  stalled = false
  onClose: (() => void) | undefined
  readonly #waiting: (() => void)[] = []

  close(code: number): void {
    this.closes.push(code)
    this.onClose?.()
  }

  send(message: string): Promise<void> {
    this.sent.push(message)
    if (!this.stalled) return Promise.resolve()
    return new Promise((resolve) => this.#waiting.push(resolve))
  }

  flushAll(): void {
    for (const resolve of this.#waiting.splice(0)) resolve()
  }
}

function connection(
  sender: AppSender,
  handler: RequestHandler,
  timeoutMs = 50,
): { connection: Connection; stalls: Error[] } {
  const stalls: Error[] = []
  return {
    connection: new Connection({
      sender,
      handlers: new Map([['getAuthorization', handler]]),
      requestTimeoutMs: timeoutMs,
      onError: () => {},
      onStall: (error) => stalls.push(error),
    }),
    stalls,
  }
}

const request = (id: number) =>
  JSON.stringify({ id: String(id), method: 'getAuthorization', params: {} })

describe('IncomingOperation deadlines', () => {
  it('reports a response write still in flight at the deadline as a stall', async () => {
    const sender = new ManualSender()
    sender.stalled = true
    let responded: Promise<void> | undefined
    let op: IncomingOperation | undefined
    const { connection: conn, stalls } = connection(sender, async (_p, o) => {
      op = o
      responded = o.respond({ ok: true })
      await responded
    })
    conn.receive(request(1))
    await waitFor(() => stalls.length === 1)
    expect(stalls[0]?.message).toMatch(/not flushed by its deadline/)
    expect((op?.signal.reason as DOMException).name).toBe('TimeoutError')

    // The runner closes the stalled connection: the write settles at once,
    // and the caller learns nothing reached the daemon.
    conn.close()
    await expect(responded).rejects.toEqual(
      new JetstreamSpacesError('Unavailable'),
    )
  })

  it('rejects a respond() after the deadline without writing', async () => {
    const sender = new ManualSender()
    let late: Promise<void> | undefined
    const { connection: conn } = connection(sender, async (_p, op) => {
      await new Promise((resolve) =>
        op.signal.addEventListener('abort', resolve),
      )
      late = op.respond({ ok: true })
      await late
    })
    conn.receive(request(1))
    await waitFor(() => late !== undefined)
    await expect(late).rejects.toEqual(new JetstreamSpacesError('Unavailable'))
    expect(sender.sent).toEqual(['{"id":"1","error":"Unavailable"}'])
  })
})

describe('writes', () => {
  it('settles respond() only once the write is flushed', async () => {
    const sender = new ManualSender()
    sender.stalled = true
    const events: string[] = []
    const { connection: conn } = connection(sender, async (_p, op) => {
      events.push('guard acquired')
      try {
        await op.respond({ ok: true })
      } finally {
        events.push('guard released')
      }
    })
    conn.receive(request(1))
    await waitFor(() => sender.sent.length === 1)
    await new Promise((resolve) => setTimeout(resolve, 10))
    expect(events).toEqual(['guard acquired'])
    sender.flushAll()
    await waitFor(() => events.length === 2)
    expect(events).toEqual(['guard acquired', 'guard released'])
    conn.close()
  })
})

/**
 * A transport the test drives by hand: one stream, carrying one connection
 * after another, as ws-client's does. Closing a connection disconnects it,
 * awaits `beforeReconnect` (with the close), and connects the next one.
 */
class ManualTransport implements AppTransport {
  readonly connections: {
    sender: ManualSender
    push: (message: string) => void
  }[] = []

  connect(_url: string, opts: AppTransportConnectOpts): AsyncIterable<string> {
    const queue: string[] = []
    let wake: (() => void) | undefined
    const push = (message: string) => {
      queue.push(message)
      wake?.()
    }
    const open = () => {
      const sender = new ManualSender()
      sender.onClose = () => {
        queue.length = 0
        opts.onDisconnect()
        void opts.beforeReconnect(new Error('connection closed')).then(open)
      }
      this.connections.push({ sender, push })
      opts.onConnect(sender)
    }
    return (async function* () {
      open()
      try {
        while (!opts.signal.aborted) {
          const message = queue.shift()
          if (message !== undefined) {
            yield message
            continue
          }
          await new Promise<void>((resolve) => {
            wake = resolve
            opts.signal.addEventListener('abort', () => resolve(), {
              once: true,
            })
          })
        }
        opts.signal.throwIfAborted()
      } finally {
        opts.onDisconnect()
      }
    })()
  }
}

describe('stalls', () => {
  // C19
  it('drops a stalled connection at once (1006), then the transport reconnects', async () => {
    const transport = new ManualTransport()
    let respond: Promise<void> | undefined
    let release!: () => void
    const cleanup = new Promise<void>((resolve) => (release = resolve))
    let returned = false
    const provider: JetstreamSpacesProvider = {
      listManagedSpaces: () => [],
      getAuthorization: async (_request, ctx) => {
        respond = ctx.respond({ delegationToken: 'jwt', grantId: 'grant' })
        await respond.catch(() => {})
        // Cleanup that outlives the drop, e.g. a storage rollback.
        await cleanup
        returned = true
      },
    }
    const errors: Error[] = []
    const controller = await JetstreamSpacesController.startWithProvider(
      {
        service: 'http://127.0.0.1:3002',
        brokerSecret: 'secret',
        transport,
        requestTimeoutMs: 50,
        onError: (error) => errors.push(error),
      },
      provider,
    )

    const [first] = transport.connections
    if (!first) throw new Error('no connection')
    first.sender.stalled = true
    first.push(
      JSON.stringify({
        id: '1',
        method: 'getAuthorization',
        params: { space: BOARD_A },
      }),
    )

    await waitFor(() => first.sender.closes.length > 0)
    expect(first.sender.closes).toEqual([CloseCode.Abnormal])
    await expect(respond).rejects.toEqual(
      new JetstreamSpacesError('Unavailable'),
    )
    // A stall is the transport's business, not a bug for the app.
    expect(errors).toEqual([])
    // The next connection waits for the cancelled handler to return.
    await new Promise((resolve) => setImmediate(resolve))
    expect(transport.connections).toHaveLength(1)
    release()
    await waitFor(() => transport.connections.length === 2)
    expect(returned).toBe(true)
    // Only the stalled response was ever written: no Unavailable after it on
    // the dropped connection, and nothing carried over to the next one.
    first.sender.flushAll()
    expect(first.sender.sent).toEqual([
      JSON.stringify({
        id: '1',
        result: {
          space: BOARD_A,
          delegationToken: 'jwt',
          grantId: 'grant',
        },
      }),
    ])
    expect(transport.connections[1]?.sender.sent).toEqual([])
    await controller.close()
  })
})

describe('unknown methods', () => {
  // C14, C19
  it('answers MethodNotFound under the deadline, dropping a connection that stalls', async () => {
    const transport = new ManualTransport()
    const controller = await JetstreamSpacesController.startWithProvider(
      {
        service: 'http://127.0.0.1:3002',
        brokerSecret: 'secret',
        transport,
        requestTimeoutMs: 50,
      },
      { listManagedSpaces: () => [], getAuthorization: async () => {} },
    )
    const [first] = transport.connections
    if (!first) throw new Error('no connection')
    first.sender.stalled = true
    first.push(JSON.stringify({ id: '1', method: 'nope', params: {} }))
    await waitFor(() => first.sender.closes.length > 0)
    expect(first.sender.closes).toEqual([CloseCode.Abnormal])
    first.sender.flushAll()
    expect(first.sender.sent).toEqual([
      JSON.stringify({ id: '1', error: 'MethodNotFound' }),
    ])
    await controller.close()
  })
})

/**
 * A transport whose every dial fails, as ws-client runs them: each failure
 * is handed to `beforeReconnect`, and a rejection ends the stream.
 */
function refusingTransport(): { transport: AppTransport; dials: Error[] } {
  const dials: Error[] = []
  return {
    dials,
    transport: {
      async *connect(_url, opts) {
        for (;;) {
          const error = new Error(`dial ${dials.length + 1} failed`)
          dials.push(error)
          await opts.beforeReconnect(error)
        }
      },
    },
  }
}

describe('start attempts', () => {
  const start = (transport: AppTransport, maxStartAttempts?: number) =>
    JetstreamSpacesController.startWithProvider(
      {
        service: 'http://127.0.0.1:3002',
        brokerSecret: 'secret',
        transport,
        ...(maxStartAttempts === undefined ? {} : { maxStartAttempts }),
      },
      { listManagedSpaces: () => [], getAuthorization: async () => {} },
    )

  // C4
  it('gives up after maxStartAttempts consecutive failed dials (default 10), with the last error, and dials no more', async () => {
    const byDefault = refusingTransport()
    const error = await start(byDefault.transport).catch((err: unknown) => err)
    expect(byDefault.dials).toHaveLength(10)
    expect(error).toBe(byDefault.dials[9])

    const three = refusingTransport()
    const third = await start(three.transport, 3).catch((err: unknown) => err)
    expect(three.dials).toHaveLength(3)
    expect(third).toBe(three.dials[2])

    const one = refusingTransport()
    const first = await start(one.transport, 1).catch((err: unknown) => err)
    expect(one.dials).toHaveLength(1)
    expect(first).toBe(one.dials[0])
  })
})

async function waitFor(
  condition: () => boolean,
  timeoutMs = 2_000,
): Promise<void> {
  const deadline = Date.now() + timeoutMs
  while (!condition()) {
    if (Date.now() > deadline)
      throw new Error('timed out waiting for condition')
    await new Promise((resolve) => setTimeout(resolve, 5))
  }
}
