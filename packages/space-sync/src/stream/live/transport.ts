import {
  CloseCode,
  CloseError,
  HandshakeRejectedError,
  type WebSocketOptions,
  defaultShouldReconnect,
  websocket,
} from '@atproto/ws-client'

/**
 * Carries the event subscription. `stream()` yields frames across
 * reconnects: binary ones as bytes in `'binary'` mode, which compressed reads
 * use, and text ones as strings in `'text'` mode (`compress: false`).
 * `getUrl()` is called, and awaited, once per (re)connection, so the resume
 * cursor reflects the highest delivered seq at connect time, and the
 * dictionary is current. The iterable ends only on abort or a
 * non-reconnectable error.
 */
export interface LiveTransport {
  stream(
    getUrl: () => Promise<string>,
    signal: AbortSignal,
    dataMode: 'binary' | 'text',
  ): AsyncIterable<Uint8Array | string>
}

/**
 * ws-client options for the subscription. The data mode is each read's
 * (ws-client fails a connection on a frame of the other kind); upgrade
 * `headers` pass through (Node).
 */
export type WebsocketLiveTransportOptions = Omit<
  WebSocketOptions<'binary'>,
  'signal' | 'dataMode' | 'idleTimeoutMs'
> & {
  /**
   * End (and redial) the connection when no message arrives within this
   * window. Default `false`: the daemon's stream is legitimately silent while
   * nothing changes, and on Node ws-client's protocol heartbeat detects a dead
   * connection. Must be > 0 when a number.
   */
  idleTimeoutMs?: number | false
}

/**
 * The status of a refused upgrade. The body naming `CursorTooOld` is not
 * available, only the status.
 */
export function handshakeRejectionStatus(error: unknown): number | undefined {
  return error instanceof HandshakeRejectedError ? error.status : undefined
}

/**
 * The subscription's reconnect policy. A daemon closing 1000 (restart) should
 * not end the stream: the resume cursor makes the redial seamless. A 4xx
 * refusal recurs, so it ends the stream; a 5xx (`ServiceUnavailable` while
 * the daemon warms up) is retried. Everything else keeps ws-client's
 * classification.
 */
export function liveShouldReconnect(error: unknown): boolean {
  const status = handshakeRejectionStatus(error)
  if (status !== undefined) return status >= 500
  return (
    (error instanceof CloseError && error.code === CloseCode.Normal) ||
    defaultShouldReconnect(error)
  )
}

/** The subscription's defaults over the caller's options. */
export function resolveLiveWebsocketOptions(
  options: WebsocketLiveTransportOptions = {},
): Omit<WebSocketOptions<'binary'>, 'signal' | 'dataMode'> {
  const {
    idleTimeoutMs = false,
    shouldReconnect = liveShouldReconnect,
    ...rest
  } = options
  if (idleTimeoutMs !== false && !(idleTimeoutMs > 0)) {
    throw new RangeError(
      'idleTimeoutMs must be > 0; use false to disable idle detection',
    )
  }
  return {
    ...rest,
    shouldReconnect,
    ...(idleTimeoutMs === false ? {} : { idleTimeoutMs }),
  }
}

/** The default transport, on `@atproto/ws-client`. */
export function websocketLiveTransport(
  options?: WebsocketLiveTransportOptions,
): LiveTransport {
  const resolved = resolveLiveWebsocketOptions(options)
  return {
    stream(getUrl, signal, dataMode) {
      // websocket() re-resolves a function url on every (re)connection,
      // which is exactly the resume-cursor contract stream() requires.
      if (dataMode === 'binary') {
        return websocket(getUrl, { ...resolved, dataMode, signal })
      }
      // The options differ by mode only in the sender handed to onConnect,
      // and nothing is ever sent on the subscription.
      const text = resolved as unknown as Omit<
        WebSocketOptions<'text'>,
        'signal' | 'dataMode'
      >
      return websocket(getUrl, { ...text, dataMode, signal })
    },
  }
}
