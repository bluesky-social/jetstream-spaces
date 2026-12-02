import { type IncomingMessage, createServer } from 'node:http'
import type { AddressInfo } from 'node:net'
import type { Duplex } from 'node:stream'
import { type RawData, WebSocket, WebSocketServer } from 'ws'
import { APP_PATH, SUBPROTOCOL } from '../../src/protocol.js'

export const BROKER_SECRET = 'test-broker-secret'

export type Reply = { result: Record<string, unknown> } | { error: string }

export interface DaemonOptions {
  /** Refuse every upgrade with this HTTP status. */
  refuseWith?: number
  /** With `refuseWith`: refuse only this many upgrades, then accept. */
  refuseCount?: number
  /** Accept without selecting the subprotocol. */
  omitSubprotocol?: boolean
  /** Hold upgrades open without ever answering them. */
  stallUpgrades?: boolean
  /** Do not answer the app's pings (a daemon that stopped reading). */
  ignorePings?: boolean
}

export interface UpgradeRecord {
  headers: IncomingMessage['headers']
  status: number
}

/**
 * The daemon's side of the app control connection, per
 * docs/APP_WEBSOCKET_PROTOCOL.md: an authenticated upgrade at /app (Bearer
 * secret, no Origin, the jetstreamspaces.app.v1 subprotocol), one active app
 * connection at a time (409 otherwise), and raw message access for tests.
 */
export class Daemon {
  readonly upgrades: UpgradeRecord[] = []
  readonly #server = createServer((_req, res) => res.writeHead(404).end())
  readonly #wss: WebSocketServer
  readonly #waiting: ((connection: DaemonConnection) => void)[] = []
  readonly #connections: DaemonConnection[] = []
  readonly #stalled = new Set<Duplex>()
  #active: DaemonConnection | undefined
  options: DaemonOptions

  private constructor(options: DaemonOptions) {
    this.options = options
    this.#wss = new WebSocketServer({
      noServer: true,
      autoPong: !options.ignorePings,
      handleProtocols: (protocols) =>
        !this.options.omitSubprotocol && protocols.has(SUBPROTOCOL)
          ? SUBPROTOCOL
          : false,
    })
    this.#server.on('upgrade', (req, socket, head) =>
      this.#upgrade(req, socket, head),
    )
  }

  static async start(options: DaemonOptions = {}): Promise<Daemon> {
    const daemon = new Daemon(options)
    await new Promise<void>((resolve) =>
      daemon.#server.listen(0, '127.0.0.1', resolve),
    )
    return daemon
  }

  get url(): string {
    const { port } = this.#server.address() as AddressInfo
    return `http://127.0.0.1:${port}`
  }

  /** Resolves with the next accepted connection (or one already waiting). */
  nextConnection(): Promise<DaemonConnection> {
    const ready = this.#connections.shift()
    if (ready) return Promise.resolve(ready)
    return new Promise((resolve) => this.#waiting.push(resolve))
  }

  async close(): Promise<void> {
    for (const socket of this.#stalled) socket.destroy()
    for (const client of this.#wss.clients) client.terminate()
    this.#wss.close()
    await new Promise<void>((resolve) => this.#server.close(() => resolve()))
  }

  #upgrade(req: IncomingMessage, socket: Duplex, head: Buffer): void {
    // A client that gives up mid-upgrade (abort, handshake timeout) resets
    // the socket: not a failure of the test.
    socket.on('error', () => {})
    const refuse = (status: number) => {
      this.upgrades.push({ headers: req.headers, status })
      socket.end(`HTTP/1.1 ${status} Refused\r\nConnection: close\r\n\r\n`)
    }
    if (this.options.stallUpgrades) {
      this.upgrades.push({ headers: req.headers, status: 0 })
      this.#stalled.add(socket)
      return
    }
    if (this.options.refuseWith) {
      const status = this.options.refuseWith
      if (
        this.options.refuseCount !== undefined &&
        --this.options.refuseCount <= 0
      ) {
        delete this.options.refuseWith
      }
      return refuse(status)
    }
    if (req.url !== APP_PATH) return refuse(404)
    if (req.headers.authorization !== `Bearer ${BROKER_SECRET}`) {
      return refuse(401)
    }
    if (req.headers.origin !== undefined) return refuse(403)
    const offered = req.headers['sec-websocket-protocol'] ?? ''
    if (!offered.split(',').some((p) => p.trim() === SUBPROTOCOL)) {
      return refuse(400)
    }
    if (this.#active && !this.#active.isClosed) return refuse(409)

    this.upgrades.push({ headers: req.headers, status: 101 })
    this.#wss.handleUpgrade(req, socket, head, (ws) => {
      const connection = new DaemonConnection(ws)
      // Without the subprotocol it never becomes the app connection (the
      // client drops it at once).
      if (!this.options.omitSubprotocol) this.#active = connection
      const waiter = this.#waiting.shift()
      if (waiter) waiter(connection)
      else this.#connections.push(connection)
    })
  }
}

export interface ReceivedRequest {
  id: string
  method: string
  params: Record<string, unknown>
}

export class DaemonConnection {
  readonly socket: WebSocket
  /** Every text message the app sent, parsed. */
  readonly received: Record<string, unknown>[] = []
  readonly closed: Promise<{ code: number; reason: string }>
  /** WebSocket ping control frames received from the app. */
  pings = 0
  #nextId = 1n
  readonly #replies = new Map<string, (reply: Reply) => void>()
  readonly #requests: ReceivedRequest[] = []
  readonly #requestWaiters: ((request: ReceivedRequest) => void)[] = []
  #isClosed = false

  constructor(socket: WebSocket) {
    this.socket = socket
    this.closed = new Promise((resolve) => {
      socket.on('close', (code, reason) => {
        this.#isClosed = true
        resolve({ code, reason: reason.toString() })
      })
    })
    socket.on('ping', () => this.pings++)
    // A dropped connection (1006, terminate) can surface as ECONNRESET.
    socket.on('error', () => {})
    socket.on('message', (data: RawData, isBinary) => {
      if (isBinary) throw new Error('the app sent a binary message')
      const message = JSON.parse(data.toString()) as Record<string, unknown>
      this.received.push(message)
      if ('method' in message) {
        const request = message as unknown as ReceivedRequest
        const waiter = this.#requestWaiters.shift()
        if (waiter) waiter(request)
        else this.#requests.push(request)
      } else {
        this.#replies.get(message['id'] as string)?.(message as Reply)
      }
    })
  }

  get isClosed(): boolean {
    return this.#isClosed
  }

  get protocol(): string {
    return this.socket.protocol
  }

  /** Sends a request with the next daemon-side ID and waits for its reply. */
  request(
    method: string,
    params: Record<string, unknown> = {},
  ): Promise<Reply> {
    const id = String(this.#nextId++)
    return this.requestWithId(id, method, params)
  }

  requestWithId(
    id: string,
    method: string,
    params: Record<string, unknown> = {},
  ): Promise<Reply> {
    const reply = new Promise<Reply>((resolve) =>
      this.#replies.set(id, resolve),
    )
    this.send({ id, method, params })
    return reply
  }

  /** Resolves with the next request the app sent. */
  nextRequest(): Promise<ReceivedRequest> {
    const ready = this.#requests.shift()
    if (ready) return Promise.resolve(ready)
    return new Promise((resolve) => this.#requestWaiters.push(resolve))
  }

  respond(id: string, reply: Reply): void {
    this.send({ id, ...reply })
  }

  send(message: unknown): void {
    this.sendRaw(JSON.stringify(message))
  }

  sendRaw(data: string | Buffer): void {
    this.socket.send(data, { binary: typeof data !== 'string' })
  }

  close(code = 1000): Promise<{ code: number; reason: string }> {
    this.socket.close(code)
    return this.closed
  }
}
