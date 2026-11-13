import { type LookupAddress, type LookupOptions, lookup } from 'node:dns'
import {
  BufferOverflowError,
  CloseError,
  DataModeError,
  HandshakeRejectedError,
  HandshakeTimeoutError,
  HeartbeatTimeoutError,
  IdleTimeoutError,
  MessageTooBigError,
  SocketError,
  type LookupFunction,
  type WebSocketOptions,
  websocket,
} from '@atproto/ws-client'
import {
  MAX_MESSAGE_BYTES,
  PING_INTERVAL_MS,
  PONG_TIMEOUT_MS,
  REQUEST_TIMEOUT_MS,
} from './protocol.js'
import { isPrivateAddress } from './service.js'

/** One connection's writer. */
export interface AppSender {
  /** Writes one complete text message; resolves once flushed (Node) or handed off. */
  send(message: string): Promise<void>
  /**
   * Ends this connection, not the stream, which reconnects. Code 1006 drops
   * the socket without a closing handshake.
   */
  close(code: number, reason?: string): void
}

export interface AppTransportConnectOpts {
  /** Ends the stream for good. */
  signal: AbortSignal
  /** Upgrade headers: `Authorization: Bearer <broker secret>`. */
  headers: Record<string, string>
  /** The subprotocols to offer; the server must select one of them. */
  protocols: readonly string[]
  /** A connection is up; messages yielded from now on belong to it. */
  onConnect: (sender: AppSender) => void
  /** That connection ended; its sender is dead. */
  onDisconnect: () => void
  /**
   * Awaited before each redial, with the error that ended the previous dial
   * or connection, so the previous connection's handlers can wind down. A
   * rejection ends the stream with that error.
   */
  beforeReconnect: (error: unknown) => Promise<void>
}

/**
 * Carries the app control connection. `connect()` yields text messages across
 * reconnects, bracketing each connection with `onConnect`/`onDisconnect`, and
 * ends only on abort, a declined reconnect, or a fatal error.
 */
export interface AppTransport {
  connect(url: string, opts: AppTransportConnectOpts): AsyncIterable<string>
}

/**
 * ws-client options for the control connection. The connection-scoped fields
 * are the runner's. `idleTimeoutMs` is not offered: the control channel is
 * legitimately silent between requests, and liveness comes from the
 * heartbeat (protocol pings) instead.
 */
export type WebsocketTransportOptions = Omit<
  WebSocketOptions<'text'>,
  | 'signal'
  | 'dataMode'
  | 'headers'
  | 'protocols'
  | 'onConnect'
  | 'onDisconnect'
  | 'beforeReconnect'
  | 'idleTimeoutMs'
>

// Refusals that recur on every attempt: a malformed upgrade (400), a wrong
// broker secret (401), a forbidden Origin (403), or no /app route (404).
// Anything else, notably 409 (another app connection is still active) and
// 503, is retried.
const PERMANENT_HANDSHAKE_STATUSES: ReadonlySet<number> = new Set([
  400, 401, 403, 404,
])

/**
 * The control connection's reconnect policy: the contract asks apps to
 * reconnect, with a capped delay, until shutdown. That includes closes that
 * ws-client treats as fatal by default (1000 when the daemon restarts) and
 * local receive failures. It gives up only on refusals that would recur, and
 * on errors outside ws-client's taxonomy (e.g. headers on a platform that
 * cannot send them).
 */
export function spaceSyncShouldReconnect(error: unknown): boolean {
  if (error instanceof HandshakeRejectedError) {
    return !PERMANENT_HANDSHAKE_STATUSES.has(error.status)
  }
  return (
    error instanceof CloseError ||
    error instanceof SocketError ||
    error instanceof HandshakeTimeoutError ||
    error instanceof HeartbeatTimeoutError ||
    error instanceof IdleTimeoutError ||
    error instanceof BufferOverflowError ||
    error instanceof DataModeError ||
    error instanceof MessageTooBigError
  )
}

/** The Go client's connection behavior, over the caller's options. */
export function resolveWebsocketOptions(
  options: WebsocketTransportOptions = {},
): WebsocketTransportOptions {
  const {
    // The Go client's dial deadline.
    handshakeTimeoutMs = REQUEST_TIMEOUT_MS,
    // The Go client caps its reconnect delay at 5s (the daemon cannot fetch
    // the catalogue or credentials while the app is away), and restarts the
    // backoff only after a connection that lived a ping interval.
    maxReconnectSeconds = 5,
    stableConnectionMs = PING_INTERVAL_MS,
    // The Go peer's cadence: a ping every 20s, answered within 10s.
    heartbeat = { intervalMs: PING_INTERVAL_MS, timeoutMs: PONG_TIMEOUT_MS },
    // ws-client counts text at two bytes per UTF-16 code unit: a maximal
    // (4 MiB) message must not pause the socket on its own, since a paused
    // socket stops answering the daemon's pings.
    highWaterMark = 2 * MAX_MESSAGE_BYTES,
    shouldReconnect = spaceSyncShouldReconnect,
    ...rest
  } = options
  // `localhost` must resolve to a local address, as the Go client requires.
  const lookup = rest.lookup ?? localLookup(isPrivateAddress)
  return {
    ...rest,
    handshakeTimeoutMs,
    maxReconnectSeconds,
    stableConnectionMs,
    heartbeat,
    highWaterMark,
    shouldReconnect,
    lookup,
  }
}

/** The default transport, on `@atproto/ws-client`. */
export function websocketTransport(
  options?: WebsocketTransportOptions,
): AppTransport {
  const resolved = resolveWebsocketOptions(options)
  return {
    connect(url, opts) {
      // ws-client hands the error to onReconnect, then awaits
      // beforeReconnect: carried from one to the other.
      let lastError: unknown
      return websocket(url, {
        ...resolved,
        dataMode: 'text',
        signal: opts.signal,
        headers: opts.headers,
        protocols: [...opts.protocols],
        onConnect: opts.onConnect,
        onDisconnect: opts.onDisconnect,
        onReconnect: (error, reconnect) => {
          lastError = error
          resolved.onReconnect?.(error, reconnect)
        },
        beforeReconnect: () => opts.beforeReconnect(lastError),
      })
    },
  }
}

/**
 * A `dns.lookup()` that fails unless every resolved address passes
 * `isLocal`: the control connection must stay on the local network, even
 * when a name like `localhost` resolves elsewhere.
 */
export function localLookup(
  isLocal: (address: string) => boolean,
): LookupFunction {
  return (hostname, options, callback) => {
    lookup(
      hostname,
      options as LookupOptions,
      (error, address: string | LookupAddress[], family?: number) => {
        if (error) return callback(error, address, family)
        const addresses = Array.isArray(address)
          ? address.map((entry) => entry.address)
          : [address]
        if (addresses.every(isLocal)) return callback(null, address, family)
        callback(
          new Error(`${hostname} resolves outside the local network`),
          address,
          family,
        )
      },
    )
  }
}
