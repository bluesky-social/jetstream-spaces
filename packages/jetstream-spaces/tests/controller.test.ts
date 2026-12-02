import {
  CloseCode,
  DataModeError,
  HandshakeRejectedError,
  HandshakeTimeoutError,
  HeartbeatTimeoutError,
  SocketError,
} from '@atproto/ws-client'
import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import { JetstreamSpacesController } from '../src/controller.js'
import { JetstreamSpacesError } from '../src/errors.js'
import { MAX_OPERATIONS, SUBPROTOCOL } from '../src/protocol.js'
import type { JetstreamSpacesProvider } from '../src/provider.js'
import { websocketTransport } from '../src/transport.js'
import { BROKER_SECRET, Daemon } from './fixtures/daemon.js'
import {
  BOARD_A,
  BOARD_B,
  type Harness,
  startHarness,
  staticProvider,
  waitFor,
} from './fixtures/harness.js'

let daemon: Daemon
let harness: Harness | undefined

beforeEach(async () => {
  daemon = await Daemon.start()
})

afterEach(async () => {
  await harness?.stop()
  harness = undefined
  await daemon.close()
})

function start(
  provider: JetstreamSpacesProvider = staticProvider(),
  opts = {},
) {
  harness = startHarness(daemon, provider, opts)
  return harness
}

describe('lifecycle', () => {
  // C1
  it('authenticates the upgrade and negotiates the subprotocol', async () => {
    await start().ready
    const connection = await daemon.nextConnection()
    expect(connection.protocol).toBe(SUBPROTOCOL)
    const [upgrade] = daemon.upgrades
    expect(upgrade?.status).toBe(101)
    expect(upgrade?.headers.authorization).toBe(`Bearer ${BROKER_SECRET}`)
    expect(upgrade?.headers['sec-websocket-protocol']).toBe(SUBPROTOCOL)
    expect(upgrade?.headers.origin).toBeUndefined()
  })

  // C2, C7
  it('resolves start() once connected, and closes cleanly', async () => {
    const controller = await JetstreamSpacesController.startWithProvider(
      { service: daemon.url, brokerSecret: BROKER_SECRET },
      staticProvider(),
    )
    expect(controller.connected).toBe(true)
    const connection = await daemon.nextConnection()
    await controller[Symbol.asyncDispose]()
    expect(controller.connected).toBe(false)
    expect((await connection.closed).code).toBe(CloseCode.Normal)
    await expect(controller.close()).resolves.toBeUndefined()
  })

  // C7
  it('closes when its signal aborts', async () => {
    const closer = new AbortController()
    const controller = await JetstreamSpacesController.startWithProvider(
      {
        service: daemon.url,
        brokerSecret: BROKER_SECRET,
        signal: closer.signal,
      },
      staticProvider(),
    )
    const connection = await daemon.nextConnection()
    closer.abort()
    expect((await connection.closed).code).toBe(CloseCode.Normal)
    await controller.close()
    expect(daemon.upgrades).toHaveLength(1)
  })

  // C3
  it('rejects start() on a wrong broker secret instead of retrying', async () => {
    const error = await JetstreamSpacesController.startWithProvider(
      { service: daemon.url, brokerSecret: 'wrong-secret' },
      staticProvider(),
    ).then(
      () => undefined,
      (err: unknown) => err,
    )
    expect(error).toBeInstanceOf(HandshakeRejectedError)
    expect((error as HandshakeRejectedError).status).toBe(401)
    expect(daemon.upgrades.map((u) => u.status)).toEqual([401])
  })

  // C3
  it.each([400, 403, 404])(
    'rejects start() on a %i refusal after one upgrade attempt',
    async (status) => {
      daemon.options.refuseWith = status
      const error = await start().ready.then(
        () => undefined,
        (err: unknown) => err,
      )
      expect(error).toBeInstanceOf(HandshakeRejectedError)
      expect((error as HandshakeRejectedError).status).toBe(status)
      expect(daemon.upgrades.map((u) => u.status)).toEqual([status])
    },
  )

  // C6
  it('rejects start() when its signal aborts before a connection', async () => {
    daemon.options.refuseWith = 503
    const closer = new AbortController()
    const started = JetstreamSpacesController.startWithProvider(
      {
        service: daemon.url,
        brokerSecret: BROKER_SECRET,
        transport: websocketTransport({ maxReconnectSeconds: 0.05 }),
        signal: closer.signal,
      },
      staticProvider(),
    )
    await waitFor(() => daemon.upgrades.length >= 2)
    closer.abort(new Error('shutting down'))
    await expect(started).rejects.toThrow('shutting down')
  })

  // C4
  it('keeps start() pending while another app connection is active (409)', async () => {
    daemon.options.refuseWith = 409
    let started = false
    const { ready } = start()
    void ready.then(
      () => (started = true),
      () => {},
    )
    await waitFor(() => daemon.upgrades.length >= 2)
    expect(daemon.upgrades.every((u) => u.status === 409)).toBe(true)
    expect(started).toBe(false)
    delete daemon.options.refuseWith
    const controller = await ready
    expect(controller.connected).toBe(true)
  })

  // C4
  it.each([409, 503])(
    'keeps start() pending through %i refusals below maxStartAttempts, and resolves on the accepted upgrade',
    async (status) => {
      daemon.options.refuseWith = status
      daemon.options.refuseCount = 2
      const { ready } = start(undefined, { maxStartAttempts: 3 })
      const statusesWhenStarted = await ready.then(() =>
        daemon.upgrades.map((u) => u.status),
      )
      expect(statusesWhenStarted).toEqual([status, status, 101])
      expect((await ready).connected).toBe(true)
    },
  )

  // C4
  it('rejects start() with the last error after maxStartAttempts failed dials', async () => {
    daemon.options.refuseWith = 503
    const error = await start(undefined, { maxStartAttempts: 3 }).ready.then(
      () => undefined,
      (err: unknown) => err,
    )
    expect(error).toBeInstanceOf(HandshakeRejectedError)
    expect((error as HandshakeRejectedError).status).toBe(503)
    expect(daemon.upgrades.map((u) => u.status)).toEqual([503, 503, 503])
  })

  // C5
  it('does not accept a server that ignores the subprotocol', async () => {
    daemon.options.omitSubprotocol = true
    let started = false
    void start().ready.then(
      () => (started = true),
      () => {},
    )
    await waitFor(() => daemon.upgrades.length >= 2)
    expect(started).toBe(false)
  })

  // C5
  it('gives up on a server that ignores the subprotocol after maxStartAttempts dials', async () => {
    daemon.options.omitSubprotocol = true
    // start() resolves on the first connection: a rejection means none.
    const error = await start(staticProvider(), {
      maxStartAttempts: 3,
    }).ready.then(
      () => undefined,
      (err: unknown) => err,
    )
    // The last dial's error: ws refuses an upgrade without the subprotocol.
    expect(error).toBeInstanceOf(SocketError)
    expect(String((error as SocketError).cause)).toMatch(/no subprotocol/)
    expect(daemon.upgrades).toHaveLength(3)
  })

  // C7
  it.each(['close()', 'disposal', 'its signal'] as const)(
    'stops on %s: closes with 1000, fails pending calls, and resolves once cancelled callbacks returned',
    async (how) => {
      const closer = new AbortController()
      const events: string[] = []
      let release!: () => void
      const cleanup = new Promise<void>((resolve) => (release = resolve))
      let handlerStarted!: () => void
      const handling = new Promise<void>(
        (resolve) => (handlerStarted = resolve),
      )
      const controller = await JetstreamSpacesController.startWithProvider(
        {
          service: daemon.url,
          brokerSecret: BROKER_SECRET,
          signal: closer.signal,
        },
        {
          listManagedSpaces: () => [],
          getAuthorization: async (_request, ctx) => {
            handlerStarted()
            await new Promise((resolve) =>
              ctx.signal.addEventListener('abort', resolve),
            )
            events.push('cancelled')
            // Cleanup that outlives the cancellation, e.g. a storage rollback.
            await cleanup
            events.push('handler returned')
          },
        },
      )
      const connection = await daemon.nextConnection()
      void connection.request('getAuthorization', { space: BOARD_A })
      await handling
      const hint = controller
        .notifySpaceAvailable(BOARD_A)
        .catch((err: unknown) => err)
      await connection.nextRequest()

      const stopping =
        how === 'close()'
          ? controller.close()
          : how === 'disposal'
            ? controller[Symbol.asyncDispose]()
            : (closer.abort(), controller.close())
      void stopping.then(() => events.push('resolved'))
      expect((await connection.closed).code).toBe(CloseCode.Normal)
      expect(await hint).toEqual(new JetstreamSpacesError('Unavailable'))
      await waitFor(() => events.includes('cancelled'))
      expect(events).toEqual(['cancelled'])

      release()
      await stopping
      expect(events).toEqual(['cancelled', 'handler returned', 'resolved'])
      expect(controller.connected).toBe(false)
      // The loop is over: no redial, then or later.
      expect(daemon.upgrades).toHaveLength(1)
      await expect(controller.close()).resolves.toBeUndefined()
    },
  )

  // C8
  it('reports a refusal that would recur after start, and stops', async () => {
    const { ready, errors } = start()
    const controller = await ready
    const first = await daemon.nextConnection()
    daemon.options.refuseWith = 401
    first.socket.terminate()
    await waitFor(() => errors.length > 0)
    expect(errors[0]).toBeInstanceOf(HandshakeRejectedError)
    expect(controller.connected).toBe(false)
    const upgrades = daemon.upgrades.length
    await new Promise((resolve) => setTimeout(resolve, 150))
    expect(daemon.upgrades).toHaveLength(upgrades)
  })

  // C9
  it('reconnects after the daemon closes, failing pending calls promptly', async () => {
    const controller = await start().ready
    const first = await daemon.nextConnection()
    const hint = controller.notifySpaceAvailable(BOARD_A)
    await first.nextRequest()
    void first.close(CloseCode.Normal)
    await expect(hint).rejects.toEqual(new JetstreamSpacesError('Unavailable'))

    const second = await daemon.nextConnection()
    await waitFor(() => controller.connected)
    // IDs restart with the connection.
    const next = controller.notifySpaceAvailable(BOARD_B)
    const request = await second.nextRequest()
    expect(request.id).toBe('1')
    second.respond(request.id, { result: {} })
    await expect(next).resolves.toBeUndefined()
  })

  it('passes notifySignedOut() to the authorizer', async () => {
    const signedOut: string[] = []
    const controller = await JetstreamSpacesController.startWithProvider(
      { service: daemon.url, brokerSecret: BROKER_SECRET },
      staticProvider(),
      (did) => signedOut.push(did),
    )
    controller.notifySignedOut('did:plc:aaaaaaaaaaaaaaaaaaaaaaaa')
    expect(signedOut).toEqual(['did:plc:aaaaaaaaaaaaaaaaaaaaaaaa'])
    await controller.close()
  })
})

describe('retired calls', () => {
  // C20
  it('ignores a late response for a retired call', async () => {
    const { ready, errors } = start(undefined, { requestTimeoutMs: 100 })
    const controller = await ready
    const connection = await daemon.nextConnection()
    const hint = controller.notifySpaceAvailable(BOARD_A)
    const request = await connection.nextRequest()
    await expect(hint).rejects.toEqual(new JetstreamSpacesError('Unavailable'))
    connection.respond(request.id, { result: {} })
    connection.respond(request.id, { result: {} })
    // Still connected: a retired ID is not a violation.
    const reply = await connection.request('noSuchMethod')
    expect(reply).toEqual({ id: '1', error: 'MethodNotFound' })
    expect(errors).toEqual([])
  })
})

describe('daemon requests', () => {
  // C14
  it('answers an unknown method with MethodNotFound, including prototype keys', async () => {
    start()
    const connection = await daemon.nextConnection()
    const methods = [
      'getStatus',
      'constructor',
      '__proto__',
      'toString',
      'hasOwnProperty',
      // The app's own method, which the daemon serves, not the app.
      'notifySpaceAvailable',
    ]
    for (const [i, method] of methods.entries()) {
      expect(await connection.request(method, { space: BOARD_A })).toEqual({
        id: String(i + 1),
        error: 'MethodNotFound',
      })
    }
  })

  // C15
  it('handles requests concurrently and answers out of order', async () => {
    const order: string[] = []
    let releaseSlow!: () => void
    const slow = new Promise<void>((resolve) => (releaseSlow = resolve))
    start({
      listManagedSpaces: () => [BOARD_A],
      getAuthorization: async (_req, ctx) => {
        await slow
        order.push('authorization')
        await ctx.respond({ delegationToken: 'token', grantId: 'grant' })
      },
    })
    const connection = await daemon.nextConnection()
    const authorization = connection.request('getAuthorization', {
      space: BOARD_A,
    })
    const catalogue = await connection.request('listManagedSpaces')
    order.push('catalogue')
    expect(catalogue).toMatchObject({ result: { spaces: [BOARD_A] } })
    releaseSlow()
    expect(await authorization).toMatchObject({ result: { grantId: 'grant' } })
    expect(order).toEqual(['catalogue', 'authorization'])
  })

  // C17
  it('answers Unavailable at the deadline, cancels the handler, and refuses a late respond()', async () => {
    let lateRespond: Promise<void> | undefined
    let aborted: unknown
    start(
      {
        listManagedSpaces: () => [],
        getAuthorization: async (_req, ctx) => {
          await new Promise<void>((resolve) =>
            ctx.signal.addEventListener('abort', () => resolve()),
          )
          aborted = ctx.signal.reason
          lateRespond = ctx.respond({ delegationToken: 't', grantId: 'g' })
          await lateRespond
        },
      },
      { requestTimeoutMs: 100 },
    )
    const connection = await daemon.nextConnection()
    const reply = await connection.request('getAuthorization', {
      space: BOARD_A,
    })
    expect(reply).toEqual({ id: '1', error: 'Unavailable' })
    await waitFor(() => lateRespond !== undefined)
    await expect(lateRespond).rejects.toEqual(
      new JetstreamSpacesError('Unavailable'),
    )
    expect((aborted as DOMException).name).toBe('TimeoutError')
    // Exactly one response went out for the request.
    await connection.request('noSuchMethod')
    expect(connection.received.filter((m) => m['id'] === '1')).toHaveLength(1)
  })

  // C18
  it('answers InternalServerError, without details, and reports when a callback throws or never responds', async () => {
    const { errors } = start({
      listManagedSpaces: () => {
        throw new Error('database password is hunter2')
      },
      getAuthorization: async () => {},
    })
    const connection = await daemon.nextConnection()
    expect(await connection.request('listManagedSpaces')).toEqual({
      id: '1',
      error: 'InternalServerError',
    })
    expect(
      await connection.request('getAuthorization', { space: BOARD_A }),
    ).toEqual({
      id: '2',
      error: 'InternalServerError',
    })
    expect(errors.map((e) => e.message)).toEqual([
      'database password is hunter2',
      'getAuthorization handler returned without responding',
    ])
  })
})

describe('conformance', () => {
  // C15, C16
  it('reads past a slow handler, with IDs beyond 2^53', async () => {
    let release!: () => void
    const slow = new Promise<void>((resolve) => (release = resolve))
    start({
      listManagedSpaces: () => [BOARD_A],
      getAuthorization: async (_request, ctx) => {
        await slow
        await ctx.respond({ delegationToken: 'proof', grantId: 'g' })
      },
    })
    const connection = await daemon.nextConnection()
    const authorization = connection.requestWithId(
      '9007199254740993',
      'getAuthorization',
      { space: BOARD_A },
    )
    const list = await connection.requestWithId(
      '18446744073709551615',
      'listManagedSpaces',
    )
    expect(list).toMatchObject({
      id: '18446744073709551615',
      result: { spaces: [BOARD_A] },
    })
    release()
    expect(await authorization).toMatchObject({ id: '9007199254740993' })
  })

  // C21
  it(`bounds outgoing calls at ${MAX_OPERATIONS}, apart from incoming work`, async () => {
    const controller = await start().ready
    const connection = await daemon.nextConnection()
    const hints = Array.from({ length: MAX_OPERATIONS }, () =>
      controller.notifySpaceAvailable(BOARD_A).catch((error: unknown) => error),
    )
    await expect(controller.notifySpaceAvailable(BOARD_A)).rejects.toEqual(
      new JetstreamSpacesError('Unavailable'),
    )
    await waitFor(() => connection.received.length === MAX_OPERATIONS)
    expect(connection.received.at(-1)).toMatchObject({
      id: String(MAX_OPERATIONS),
    })
    // Incoming work still runs while every outgoing slot is taken.
    expect(await connection.request('noSuchMethod')).toMatchObject({
      error: 'MethodNotFound',
    })
    connection.respond('1', { result: {} })
    expect(await hints[0]).toBeUndefined()
  })

  // C12
  it('pings with control frames, and replaces a daemon that stops answering them', async () => {
    await daemon.close()
    daemon = await Daemon.start({ ignorePings: true })
    const reconnects: unknown[] = []
    start(staticProvider(), {
      transport: websocketTransport({
        heartbeat: { intervalMs: 50 },
        maxReconnectSeconds: 0.05,
        onReconnect: (error) => reconnects.push(error),
      }),
    })
    const first = await daemon.nextConnection()
    await waitFor(() => first.pings > 0)
    expect(first.received).toEqual([]) // no JSON-level pings
    await daemon.nextConnection()
    expect(reconnects[0]).toBeInstanceOf(HeartbeatTimeoutError)
  })

  // C11
  it('abandons a dial whose upgrade never completes, then retries', async () => {
    daemon.options.stallUpgrades = true
    const reconnects: unknown[] = []
    start(staticProvider(), {
      transport: websocketTransport({
        handshakeTimeoutMs: 100,
        maxReconnectSeconds: 0.05,
        onReconnect: (error) => reconnects.push(error),
      }),
    })
    await waitFor(() => reconnects.length > 0)
    expect(reconnects[0]).toBeInstanceOf(HandshakeTimeoutError)
    delete daemon.options.stallUpgrades
    const connection = await daemon.nextConnection()
    expect(connection.protocol).toBe(SUBPROTOCOL)
  })

  // C7
  it('resolves close() only once cancelled handlers have returned', async () => {
    const events: string[] = []
    const controller = await JetstreamSpacesController.startWithProvider(
      { service: daemon.url, brokerSecret: BROKER_SECRET },
      {
        listManagedSpaces: () => [],
        getAuthorization: async (_request, ctx) => {
          await new Promise((resolve) =>
            ctx.signal.addEventListener('abort', resolve),
          )
          // Cleanup that outlives the cancellation, e.g. a storage rollback.
          await new Promise((resolve) => setTimeout(resolve, 50))
          events.push('handler returned')
        },
      },
    )
    const connection = await daemon.nextConnection()
    void connection.request('getAuthorization', { space: BOARD_A })
    await new Promise((resolve) => setTimeout(resolve, 20))
    await controller.close()
    events.push('close resolved')
    expect(events).toEqual(['handler returned', 'close resolved'])
  })

  // C10
  it('redials only once the handlers the lost connection cancelled have returned', async () => {
    const events: string[] = []
    start({
      listManagedSpaces: () => [],
      getAuthorization: async (_request, ctx) => {
        await new Promise((resolve) =>
          ctx.signal.addEventListener('abort', resolve),
        )
        // Cleanup that outlives the cancellation, e.g. a storage rollback.
        await new Promise((resolve) => setTimeout(resolve, 100))
        events.push('handler returned')
      },
    })
    const first = await daemon.nextConnection()
    void first.request('getAuthorization', { space: BOARD_A }).catch(() => {})
    await new Promise((resolve) => setTimeout(resolve, 20))
    first.socket.terminate()
    await daemon.nextConnection()
    events.push('reconnected')
    expect(events).toEqual(['handler returned', 'reconnected'])
  })

  // C9
  it('fails pending calls on a dropped connection, and replays no hint or proof on the next', async () => {
    let lateProof: Promise<void> | undefined
    let release!: () => void
    const held = new Promise<void>((resolve) => (release = resolve))
    const controller = await start({
      listManagedSpaces: () => [BOARD_A],
      getAuthorization: async (_request, ctx) => {
        await held
        lateProof = ctx.respond({ delegationToken: 'proof', grantId: 'g' })
        await lateProof
      },
    }).ready
    const first = await daemon.nextConnection()
    void first.request('getAuthorization', { space: BOARD_A })
    const hint = controller.notifySpaceAvailable(BOARD_A)
    await first.nextRequest()
    first.socket.terminate() // 1006
    await expect(hint).rejects.toEqual(new JetstreamSpacesError('Unavailable'))
    release()
    await waitFor(() => lateProof !== undefined)
    await expect(lateProof).rejects.toEqual(
      new JetstreamSpacesError('Unavailable'),
    )

    const second = await daemon.nextConnection()
    // A round trip on the new connection: anything replayed would precede
    // its answer on the wire.
    expect(await second.request('noSuchMethod')).toEqual({
      id: '1',
      error: 'MethodNotFound',
    })
    expect(second.received).toEqual([{ id: '1', error: 'MethodNotFound' }])
    expect(first.received.filter((m) => 'result' in m)).toEqual([])
    // Calls on the new connection number from "1" again.
    const next = controller.notifySpaceAvailable(BOARD_B)
    expect((await second.nextRequest()).id).toBe('1')
    second.respond('1', { result: {} })
    await expect(next).resolves.toBeUndefined()
  })
})

describe('notifySpaceAvailable', () => {
  // C40
  it('sends a hint with its own ID sequence', async () => {
    const controller = await start(staticProvider([BOARD_A])).ready
    const connection = await daemon.nextConnection()
    // The daemon's request "1" and the app's request "1" do not collide.
    await connection.request('listManagedSpaces')
    const hint = controller.notifySpaceAvailable(BOARD_B)
    const request = await connection.nextRequest()
    expect(request).toEqual({
      id: '1',
      method: 'notifySpaceAvailable',
      params: { space: BOARD_B },
    })
    connection.respond('1', { result: {} })
    await expect(hint).resolves.toBeUndefined()

    const second = controller.notifySpaceAvailable(BOARD_A)
    expect((await connection.nextRequest()).id).toBe('2')
    connection.respond('2', { error: 'InvalidRequest' })
    await expect(second).rejects.toEqual(
      new JetstreamSpacesError('InvalidRequest'),
    )
  })

  // C40
  it('rejects promptly with Unavailable when disconnected', async () => {
    const controller = await start().ready
    const connection = await daemon.nextConnection()
    daemon.options.refuseWith = 503
    connection.socket.terminate()
    await waitFor(() => !controller.connected)
    await expect(controller.notifySpaceAvailable(BOARD_A)).rejects.toEqual(
      new JetstreamSpacesError('Unavailable'),
    )
  })

  // C40
  it('rejects an invalid space reference locally', async () => {
    const controller = await start().ready
    await expect(
      controller.notifySpaceAvailable(
        'at://alice.example/space/com.example.board/one' as never,
      ),
    ).rejects.toThrow(TypeError)
  })

  // C40
  it('honors a caller signal without telling the daemon', async () => {
    const controller = await start().ready
    const connection = await daemon.nextConnection()
    const closer = new AbortController()
    const hint = controller.notifySpaceAvailable(BOARD_A, {
      signal: closer.signal,
    })
    await connection.nextRequest()
    closer.abort(new Error('shutting down'))
    await expect(hint).rejects.toThrow('shutting down')
    connection.respond('1', { result: {} }) // retired: ignored
    expect(await connection.request('noSuchMethod')).toMatchObject({
      error: 'MethodNotFound',
    })
  })
})

describe('transport', () => {
  // C13
  it('passes ws-client hooks through websocketTransport()', async () => {
    const reconnects: number[] = []
    daemon.options.refuseWith = 503
    start(staticProvider(), {
      transport: websocketTransport({
        maxReconnectSeconds: 0.05,
        onReconnect: (_error, { attempt }) => reconnects.push(attempt),
      }),
    })
    await waitFor(() => reconnects.length >= 2)
    expect(reconnects.slice(0, 2)).toEqual([0, 1])
  })

  // The control socket runs ws-client in text mode: a binary message fails
  // the connection (DataModeError), which is replaced.
  it('runs the control socket in text mode', async () => {
    const reconnects: unknown[] = []
    start(staticProvider(), {
      transport: websocketTransport({
        maxReconnectSeconds: 0.05,
        onReconnect: (error) => reconnects.push(error),
      }),
    })
    const first = await daemon.nextConnection()
    first.sendRaw(Buffer.from('{"id":"1","method":"noSuchMethod","params":{}}'))
    const second = await daemon.nextConnection()
    expect(reconnects[0]).toBeInstanceOf(DataModeError)
    expect(first.received).toEqual([])
    expect(await second.request('noSuchMethod')).toEqual({
      id: '1',
      error: 'MethodNotFound',
    })
  })
})
