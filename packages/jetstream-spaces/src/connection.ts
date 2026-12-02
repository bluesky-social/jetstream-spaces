import {
  type JsonObject,
  type RequestEnvelope,
  decodeEnvelope,
  encodeError,
  encodeRequest,
  encodeResult,
} from './envelope.js'
import { JetstreamSpacesError } from './errors.js'
import { type ErrorCode, MAX_OPERATIONS, MAX_REQUEST_ID } from './protocol.js'

/** Writes one complete message; resolves once it is flushed, not queued. */
export interface MessageSender {
  send(message: string): Promise<void>
}

export type RequestHandler = (
  params: unknown,
  operation: IncomingOperation,
) => Promise<void>

// An unknown method is answered like any other request: under its deadline,
// cancelled with its connection, and dropping a connection that stalls.
const methodNotFound: RequestHandler = (_params, operation) =>
  operation.fail('MethodNotFound')

export interface ConnectionOptions {
  sender: MessageSender
  /** Keyed by method. A Map, so `constructor` or `__proto__` never resolve. */
  handlers: ReadonlyMap<string, RequestHandler>
  requestTimeoutMs: number
  /**
   * Handler bugs: a handler that threw a non-protocol error or never
   * answered. A failed write is not reported: the connection is gone, and
   * the transport reconnects.
   */
  onError: (error: Error) => void
  /**
   * A response was still being written at its request deadline. The socket
   * is stalled: the caller must close the connection, which cancels the
   * operation so its late response can never reach the daemon.
   */
  onStall: (error: Error) => void
}

type Timer = ReturnType<typeof setTimeout>

interface PendingCall {
  resolve: (result: JsonObject) => void
  reject: (reason: unknown) => void
}

/**
 * One app connection's protocol state. Both ends send requests: each has its
 * own strictly increasing ID sequence, so outgoing calls and incoming
 * operations live in separate maps and never match each other's IDs.
 *
 * Nothing here survives the connection. {@link close} fails the pending calls
 * and cancels the incoming operations; a reconnect starts a new instance.
 */
export class Connection {
  readonly #sender: MessageSender
  readonly #handlers: ReadonlyMap<string, RequestHandler>
  readonly #timeoutMs: number
  readonly #onError: (error: Error) => void
  readonly #onStall: (error: Error) => void

  #nextOutgoingId = 1n
  readonly #pending = new Map<bigint, PendingCall>()

  readonly #active = new Map<bigint, IncomingOperation>()

  #closed = false
  readonly #dispatches = new Set<Promise<void>>()

  constructor(options: ConnectionOptions) {
    this.#sender = options.sender
    this.#handlers = options.handlers
    this.#timeoutMs = options.requestTimeoutMs
    this.#onError = options.onError
    this.#onStall = options.onStall
  }

  get closed(): boolean {
    return this.#closed
  }

  /**
   * Handles one text message. Handlers run concurrently: this never waits for
   * one, so the next message (and the socket's control frames) keep flowing.
   */
  receive(message: string): void {
    if (this.#closed) return
    const envelope = decodeEnvelope(message)
    switch (envelope.type) {
      case 'request':
        return this.#onRequest(envelope)
      case 'result':
        return this.#onResponse(envelope.id, (call) =>
          call.resolve(envelope.result),
        )
      case 'error':
        return this.#onResponse(envelope.id, (call) =>
          call.reject(new JetstreamSpacesError(envelope.error)),
        )
    }
  }

  /**
   * Calls `method` on the daemon. Rejects with `Unavailable` when closed, at
   * capacity, or past the deadline (which includes the write), and with the
   * daemon's code when it answers with an error. A local timeout or abort
   * retires the ID without telling the daemon: it may still do the work.
   */
  call(
    method: string,
    params: JsonObject,
    options: { signal?: AbortSignal | undefined } = {},
  ): Promise<JsonObject> {
    const { signal } = options
    if (signal?.aborted) return Promise.reject(signal.reason)
    if (this.#closed || this.#pending.size >= MAX_OPERATIONS) {
      return Promise.reject(new JetstreamSpacesError('Unavailable'))
    }
    if (this.#nextOutgoingId > MAX_REQUEST_ID) {
      // The contract wants a new connection rather than a reused ID.
      return Promise.reject(new JetstreamSpacesError('Unavailable'))
    }

    const id = this.#nextOutgoingId++
    const message = encodeRequest(id, method, params)

    return new Promise<JsonObject>((resolve, reject) => {
      const settle = () => {
        this.#pending.delete(id)
        clearTimeout(timer)
        signal?.removeEventListener('abort', onAbort)
      }
      const onAbort = () => {
        settle()
        reject(signal?.reason)
      }
      const timer: Timer = setTimeout(() => {
        settle()
        reject(
          new JetstreamSpacesError('Unavailable', {
            cause: new DOMException(`${method} timed out`, 'TimeoutError'),
          }),
        )
      }, this.#timeoutMs)
      signal?.addEventListener('abort', onAbort, { once: true })

      this.#pending.set(id, {
        resolve: (result) => {
          settle()
          resolve(result)
        },
        reject: (reason) => {
          settle()
          reject(reason)
        },
      })

      // Called synchronously, so IDs reach the wire in allocation order.
      this.#send(message).catch((cause: unknown) => {
        this.#pending
          .get(id)
          ?.reject(new JetstreamSpacesError('Unavailable', { cause }))
      })
    })
  }

  /**
   * The connection ended: fail every pending call with `Unavailable` and
   * cancel every incoming operation. Calls never move to a later connection.
   */
  close(): void {
    if (this.#closed) return
    this.#closed = true
    for (const call of [...this.#pending.values()]) {
      call.reject(new JetstreamSpacesError('Unavailable'))
    }
    for (const operation of [...this.#active.values()]) {
      operation.cancel(new JetstreamSpacesError('Unavailable'))
    }
  }

  /** Settles once every handler started on this connection has. */
  async settled(): Promise<void> {
    await Promise.allSettled([...this.#dispatches])
  }

  #onRequest({ id, method, params }: RequestEnvelope): void {
    const handler = this.#handlers.get(method) ?? methodNotFound

    const operation: IncomingOperation = new IncomingOperation(
      id,
      method,
      this.#timeoutMs,
      (message) => this.#send(message),
      () => this.#active.delete(id),
      this.#onStall,
    )
    this.#active.set(id, operation)
    const dispatch = this.#dispatch(handler, params, operation)
    this.#dispatches.add(dispatch)
    void dispatch.finally(() => this.#dispatches.delete(dispatch))
  }

  async #dispatch(
    handler: RequestHandler,
    params: unknown,
    operation: IncomingOperation,
  ): Promise<void> {
    try {
      await handler(params, operation)
      if (!operation.answered) {
        this.#onError(
          new Error(`${operation.method} handler returned without responding`),
        )
        await operation.fail('InternalServerError')
      }
    } catch (error) {
      // Answered already (or expired, or the connection closed): the error is
      // that of a late respond(), and there is nothing left to send.
      if (operation.answered) return
      if (error instanceof JetstreamSpacesError) {
        await operation.fail(error.error)
      } else {
        this.#onError(toError(error))
        await operation.fail('InternalServerError')
      }
    }
  }

  #onResponse(id: bigint, settle: (call: PendingCall) => void): void {
    // Timed out, aborted, or already answered: a late reply is ignored.
    const call = this.#pending.get(id)
    if (call) settle(call)
  }

  #send(message: string): Promise<void> {
    return this.#sender.send(message)
  }
}

/**
 * One admitted daemon request. It is answered exactly once: by the handler
 * through {@link respond}, by {@link fail}, or with `Unavailable` at the
 * deadline. Its `signal` aborts at the deadline and when the connection ends.
 */
export class IncomingOperation {
  readonly id: bigint
  readonly method: string
  readonly #controller = new AbortController()
  readonly #send: (message: string) => Promise<void>
  readonly #release: () => void
  readonly #onStall: (error: Error) => void
  readonly #timer: Timer

  // pending → (respond|fail) writing → done; cancel/expiry jump to done.
  #state: 'pending' | 'writing' | 'done' = 'pending'

  // Rejects on cancel(), so a write in flight settles without waiting on a
  // socket that may never drain.
  #stop!: (reason: unknown) => void
  readonly #stopped = new Promise<never>((_resolve, reject) => {
    this.#stop = reject
  })

  constructor(
    id: bigint,
    method: string,
    timeoutMs: number,
    send: (message: string) => Promise<void>,
    release: () => void,
    onStall: (error: Error) => void,
  ) {
    this.id = id
    this.method = method
    this.#send = send
    this.#release = release
    this.#onStall = onStall
    this.#stopped.catch(() => {})
    this.#timer = setTimeout(() => this.#expire(), timeoutMs)
  }

  get signal(): AbortSignal {
    return this.#controller.signal
  }

  /** Whether a response was written, is being written, or can no longer be. */
  get answered(): boolean {
    return this.#state !== 'pending'
  }

  /**
   * Writes `result`, resolving once it is flushed. Rejects with
   * `Unavailable` when the operation already answered, expired, or lost its
   * connection (including mid-write: then nothing reached the daemon).
   */
  async respond(result: JsonObject): Promise<void> {
    if (this.#state !== 'pending') throw new JetstreamSpacesError('Unavailable')
    const message = encodeResult(this.id, result)
    await this.#write(message)
  }

  /** Answers with `code` if nothing was answered yet. Never throws. */
  async fail(code: ErrorCode): Promise<void> {
    if (this.#state !== 'pending') return
    await this.#write(encodeError(this.id, code)).catch(() => {})
  }

  /** The connection ended: nothing can be written any more. */
  cancel(reason: unknown): void {
    this.#finish()
    this.#stop(new JetstreamSpacesError('Unavailable', { cause: reason }))
    this.#controller.abort(reason)
  }

  async #write(message: string): Promise<void> {
    this.#state = 'writing'
    try {
      await Promise.race([this.#send(message), this.#stopped])
    } finally {
      this.#finish()
    }
  }

  #expire(): void {
    const timeout = new DOMException(`${this.method} timed out`, 'TimeoutError')
    if (this.#state === 'writing') {
      // The deadline includes the write: a response still unflushed now sits
      // on a stalled socket, which gets closed (cancelling this operation).
      this.#onStall(
        new Error(`${this.method} response not flushed by its deadline`, {
          cause: timeout,
        }),
      )
    } else if (this.#state === 'pending') {
      // Too late for the daemon, whose call retired at the same deadline.
      // The slot frees now, not once the Unavailable write flushes.
      void this.fail('Unavailable')
      this.#finish()
    }
    this.#controller.abort(timeout)
  }

  #finish(): void {
    if (this.#state === 'done') return
    this.#state = 'done'
    clearTimeout(this.#timer)
    this.#release()
  }
}

function toError(error: unknown): Error {
  return error instanceof Error ? error : new Error(String(error))
}
