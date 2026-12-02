import type { ClientAttestationProvider } from '@atproto/lex-space'
import type { OAuthClient } from '@atproto/oauth-client'
import type { DidString, SpaceRef } from '@atproto/syntax'
import { CloseCode } from '@atproto/ws-client'
import { OAuthAuthorizer, type ReaderError } from './authorizer.js'
import {
  CataloguePager,
  canonicalSpaceRef,
  readCatalogue,
} from './catalogue.js'
import {
  Connection,
  type IncomingOperation,
  type RequestHandler,
} from './connection.js'
import type { JsonObject } from './envelope.js'
import { JetstreamSpacesError } from './errors.js'
import {
  type GetAuthorizationParams,
  type ListManagedSpacesParams,
  REQUEST_TIMEOUT_MS,
  SUBPROTOCOL,
  delegationTokenSchema,
  getAuthorizationResultSchema,
} from './protocol.js'
import type {
  Authorization,
  Awaitable,
  JetstreamSpacesProvider,
} from './provider.js'
import { appUrl, parseBrokerSecret } from './service.js'
import { readSpaceRef } from './space-type.js'
import {
  type AppSender,
  type AppTransport,
  websocketTransport,
} from './transport.js'

/** The connection-level options, without the authorizer's. */
export type ControllerOptions = Pick<
  JetstreamSpacesController.Options,
  | 'service'
  | 'brokerSecret'
  | 'onError'
  | 'requestTimeoutMs'
  | 'transport'
  | 'maxStartAttempts'
  | 'signal'
>

const DEFAULT_MAX_START_ATTEMPTS = 10

/** {@link ControllerOptions}, checked and with defaults applied. */
interface ControllerConfig {
  url: string
  authorization: string
  requestTimeoutMs: number
  maxStartAttempts: number
  transport: AppTransport
  onError: (error: Error) => void
  signal: AbortSignal | undefined
}

/**
 * @throws {TypeError} on an invalid service or broker secret
 * @throws {RangeError} on an invalid `requestTimeoutMs` or `maxStartAttempts`
 */
function resolveOptions(options: ControllerOptions): ControllerConfig {
  const url = appUrl(options.service)
  const authorization = `Bearer ${parseBrokerSecret(options.brokerSecret)}`
  const {
    requestTimeoutMs = REQUEST_TIMEOUT_MS,
    maxStartAttempts = DEFAULT_MAX_START_ATTEMPTS,
  } = options
  if (
    !Number.isFinite(requestTimeoutMs) ||
    requestTimeoutMs <= 0 ||
    requestTimeoutMs > REQUEST_TIMEOUT_MS
  ) {
    throw new RangeError(
      `jetstream-spaces: requestTimeoutMs must be in (0, ${REQUEST_TIMEOUT_MS}]`,
    )
  }
  if (!Number.isSafeInteger(maxStartAttempts) || maxStartAttempts < 1) {
    throw new RangeError(
      'jetstream-spaces: maxStartAttempts must be a positive integer',
    )
  }
  return {
    url,
    authorization,
    requestTimeoutMs,
    maxStartAttempts,
    transport: options.transport ?? websocketTransport(),
    onError:
      options.onError ??
      ((error) => {
        throw error
      }),
    signal: options.signal,
  }
}

/**
 * Holds a jetstream-spaces daemon's control connection (`/app`, subprotocol
 * `jetstreamspaces.app.v1`) for the app that manages its spaces: the daemon asks
 * over it for the catalogue and for fresh authorization, and the app sends
 * hints for new spaces. One controller per daemon: the daemon refuses a
 * second app connection while one is active.
 *
 * Record events do not use this connection: read them with
 * `JetstreamSpacesStream`.
 *
 * @example
 * ```ts
 * await using controller = await JetstreamSpacesController.start({
 *   service: 'http://127.0.0.1:3002',
 *   brokerSecret,
 *   oauthClient,
 *   getCatalog: () => db.listSyncedSpaces(),
 *   getReaders: (space) => db.listSpaceReaderDids(space),
 * })
 * ```
 */
export class JetstreamSpacesController implements AsyncDisposable {
  // The control WebSocket URL, derived from the service root.
  readonly #url: string
  readonly #requestTimeoutMs: number
  readonly #maxStartAttempts: number
  readonly #authorization: string
  readonly #transport: AppTransport
  readonly #provider: JetstreamSpacesProvider
  readonly #notifySignedOut: (did: DidString) => void
  readonly #onError: (error: Error) => void
  readonly #closer = new AbortController()
  #connection: Connection | undefined
  #catalogue: CataloguePager | undefined
  // Handlers of closed connections, still winding down after cancellation.
  readonly #draining = new Set<Promise<void>>()
  #done: Promise<void> = Promise.resolve()

  private constructor(
    config: ControllerConfig,
    provider: JetstreamSpacesProvider,
    notifySignedOut: (did: DidString) => void,
  ) {
    this.#url = config.url
    this.#requestTimeoutMs = config.requestTimeoutMs
    this.#maxStartAttempts = config.maxStartAttempts
    this.#authorization = config.authorization
    this.#transport = config.transport
    this.#provider = provider
    this.#notifySignedOut = notifySignedOut
    this.#onError = config.onError
  }

  /**
   * Validates `options`, creates the authorizer, then connects. Resolves once
   * the first control connection is established, retrying transient failures
   * (e.g. the daemon is not up yet) until then; from then on, reconnects
   * until closed.
   *
   * @throws on invalid options, on a refusal that would recur (a wrong broker
   * secret, a missing `/app` route), with the last dial's error once
   * `maxStartAttempts` consecutive dials have failed, or with the reason of
   * `options.signal` when it aborts first.
   */
  static async start(
    options: JetstreamSpacesController.Options,
  ): Promise<JetstreamSpacesController> {
    const config = resolveOptions(options)
    const authorizer = new OAuthAuthorizer(options)
    const controller = new JetstreamSpacesController(
      config,
      authorizer,
      (did) => authorizer.notifySignedOut(did),
    )
    await controller.#launch(config.signal)
    return controller
  }

  /**
   * {@link JetstreamSpacesController.start} over `provider` in place of the OAuth
   * authorizer.
   *
   * @internal
   */
  static async startWithProvider(
    options: ControllerOptions,
    provider: JetstreamSpacesProvider,
    notifySignedOut: (did: DidString) => void = () => {},
  ): Promise<JetstreamSpacesController> {
    const config = resolveOptions(options)
    const controller = new JetstreamSpacesController(
      config,
      provider,
      notifySignedOut,
    )
    await controller.#launch(config.signal)
    return controller
  }

  /** Whether a control connection is currently up. */
  get connected(): boolean {
    return this.#connection !== undefined
  }

  /**
   * Hints the daemon that `space` is now in the catalogue, so it does not
   * wait for the next reconciliation. Commit the space to the catalogue
   * first: the hint is not an enrollment, and a failed hint does not undo it.
   *
   * @throws {JetstreamSpacesError} `Unavailable` without a connection, at capacity,
   * or after the deadline; otherwise the daemon's error code.
   * @throws {TypeError} when `space` is not a valid space reference.
   */
  async notifySpaceAvailable(
    space: SpaceRef | string,
    options: { signal?: AbortSignal } = {},
  ): Promise<void> {
    const params = { space: canonicalSpaceRef(space) }
    const connection = this.#connection
    if (!connection) throw new JetstreamSpacesError('Unavailable')
    await connection.call('notifySpaceAvailable', params, options)
  }

  /**
   * The user signed out: their authorizations still in flight are dropped
   * before anything is written. Later requests restore their session again,
   * which fails once the OAuth client has deleted it.
   */
  notifySignedOut(did: DidString): void {
    this.#notifySignedOut(did)
  }

  /**
   * Stops reconnecting, closes the connection, and resolves once the
   * callbacks it cancelled have returned, so the app can release what they
   * use. Idempotent.
   */
  async close(): Promise<void> {
    this.#closer.abort()
    await this.#done.catch(() => {})
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close()
  }

  // Resolves once the first connection is up; the loop then runs on.
  #launch(signal: AbortSignal | undefined): Promise<void> {
    if (signal) {
      if (signal.aborted) this.#closer.abort(signal.reason)
      else {
        const onAbort = () => this.#closer.abort(signal.reason)
        signal.addEventListener('abort', onAbort, { once: true })
        this.#closer.signal.addEventListener('abort', () =>
          signal.removeEventListener('abort', onAbort),
        )
      }
    }
    return new Promise<void>((resolve, reject) => {
      let started = false
      this.#done = this.#run(() => {
        started = true
        resolve()
      })
      this.#done.then(
        () => {
          if (!started) reject(this.#closer.signal.reason)
        },
        (error: unknown) => {
          if (!started) reject(error)
          // Unhandled when onError rethrows, as documented.
          else this.#onError(toError(error))
        },
      )
    })
  }

  async #run(onFirstConnect: () => void): Promise<void> {
    const signal = this.#closer.signal
    let connected = false
    let failedDials = 0
    try {
      const messages = this.#transport.connect(this.#url, {
        signal,
        headers: { authorization: this.#authorization },
        protocols: [SUBPROTOCOL],
        onConnect: (sender) => {
          connected = true
          this.#attach(sender)
          onFirstConnect()
        },
        onDisconnect: () => this.#detach(),
        beforeReconnect: async (error) => {
          // Before the first connection, every redial follows a failed dial:
          // start() gives up with the last one's error.
          if (!connected && ++failedDials >= this.#maxStartAttempts) {
            throw error
          }
          // As the Go client: a new connection waits for the handlers the
          // previous one cancelled.
          await this.#drained()
        },
      })
      for await (const message of messages) {
        // Messages drained from a connection that already ended belong to no
        // live request state: dropped.
        this.#connection?.receive(message)
      }
      // Only reachable when the reconnect policy declined a normal close.
    } catch (error) {
      if (!signal.aborted) throw error
    } finally {
      this.#closer.abort()
      this.#detach()
      // As the Go client's Run(): shutdown completes once no callback is
      // left running.
      await this.#drained()
    }
  }

  #attach(sender: AppSender): void {
    this.#detach()
    // Per connection, like every other request state: a read left over from
    // a dropped connection can neither block nor feed the next one.
    const catalogue = new CataloguePager()
    const handlers = new Map<string, RequestHandler>([
      [
        'listManagedSpaces',
        // The daemon is trusted to follow the contract: typed, not validated.
        (params, op) =>
          this.#listManagedSpaces(
            catalogue,
            params as ListManagedSpacesParams,
            op,
          ),
      ],
      [
        'getAuthorization',
        (params, op) =>
          this.#getAuthorization(params as GetAuthorizationParams, op),
      ],
    ])
    const connection: Connection = new Connection({
      sender,
      handlers,
      requestTimeoutMs: this.#requestTimeoutMs,
      onError: (error) => this.#report(error),
      // The deadline includes the write: a response still unflushed sits on
      // a stalled socket, dropped at once (1006, no closing handshake) so it
      // can never reach the daemon. The transport then reconnects.
      onStall: () => {
        if (this.#connection === connection) sender.close(CloseCode.Abnormal)
      },
    })
    this.#connection = connection
    this.#catalogue = catalogue
  }

  #drained(): Promise<void> {
    return Promise.allSettled([...this.#draining]).then(() => {})
  }

  #detach(): void {
    const connection = this.#connection
    if (connection) {
      connection.close()
      const settled = connection.settled()
      this.#draining.add(settled)
      void settled.finally(() => this.#draining.delete(settled))
    }
    this.#connection = undefined
    this.#catalogue?.release()
    this.#catalogue = undefined
  }

  // A callback bug: answered as InternalServerError, reported to onError. A
  // rethrowing onError must not unwind the connection's dispatch, so its
  // throw surfaces as an unhandled rejection instead.
  #report(error: Error): void {
    try {
      this.#onError(error)
    } catch (thrown) {
      void Promise.reject(thrown)
    }
  }

  async #listManagedSpaces(
    catalogue: CataloguePager,
    params: ListManagedSpacesParams,
    op: IncomingOperation,
  ): Promise<void> {
    const page = await catalogue.page(
      params,
      () =>
        readCatalogue(this.#provider.listManagedSpaces({ signal: op.signal })),
      op.signal,
    )
    try {
      await op.respond({ ...page.result })
    } catch (error) {
      page.writeFailed()
      throw error
    }
  }

  async #getAuthorization(
    { space, excludeGrantIds = [] }: GetAuthorizationParams,
    op: IncomingOperation,
  ): Promise<void> {
    const ref: SpaceRef = readSpaceRef(space)
    const exclude: ReadonlySet<string> = new Set(excludeGrantIds)
    let called = false
    await this.#provider.getAuthorization(
      { space: ref, excludeGrantIds },
      {
        signal: op.signal,
        respond: async (authorization) => {
          if (called)
            throw new Error('jetstream-spaces: respond() called twice')
          called = true
          await op.respond(authorizationResult(space, authorization, exclude))
        },
      },
    )
  }
}

export declare namespace JetstreamSpacesController {
  export interface Options {
    /**
     * The daemon's private root (its `--addr` address), e.g.
     * `http://127.0.0.1:3002`, without credentials, path, query, or fragment.
     * The control connection goes to `/app` on it. The host is not
     * restricted: keep the daemon on loopback or an internal network.
     */
    service: string
    /**
     * The secret in the daemon's `--broker-token-file`, sent as
     * `Authorization: Bearer <brokerSecret>` on the upgrade. The daemon trims
     * the file; this does not, so pass the trimmed contents. Never logged or
     * included in errors.
     */
    brokerSecret: string
    /** The app's OAuth client: reader sessions are restored from it by DID. */
    oauthClient: OAuthClient
    /**
     * Every space the app wants the daemon to sync, as of one consistent
     * read, as `SpaceRef`s or `at://` strings. Called once per catalogue
     * traversal. Must not throw (see `onError`).
     */
    getCatalog(ctx: {
      signal: AbortSignal
    }): Awaitable<
      Iterable<SpaceRef | string> | AsyncIterable<SpaceRef | string>
    >
    /**
     * The DIDs of users whose sessions may read `space`, best candidates
     * first (e.g. its owner, then readers known from earlier access
     * decisions). `undefined` when the app does not manage `space`. Must not
     * throw.
     */
    getReaders(
      space: SpaceRef,
      ctx: { signal: AbortSignal },
    ): Awaitable<Iterable<DidString> | AsyncIterable<DidString> | undefined>
    /**
     * Errors the app must act on: a callback that threw, an invalid or
     * duplicated catalogue entry, a reader that is not a DID, a refusal that
     * would recur on a later reconnect (which stops the controller). Defaults
     * to rethrowing, which surfaces as an unhandled rejection: by default,
     * Node.js exits.
     */
    onError?: (error: Error) => void
    /** A reader was passed over: e.g. to drop a stale reader hint. */
    onReaderError?: (error: ReaderError) => void
    /**
     * Client attestations for spaces that admit specific apps only. By
     * default, signed with the OAuth client's keyset when it authenticates
     * with `private_key_jwt`, and omitted for public clients. `false` never
     * attaches one.
     */
    clientAttestation?: ClientAttestationProvider | false
    /**
     * Local deadline for each request, in both directions, including its
     * write. At most (and by default) the contract's 12 seconds.
     */
    requestTimeoutMs?: number
    /**
     * Carries the connection. Default {@link websocketTransport}(); pass
     * `websocketTransport(options)` to tune it.
     */
    transport?: AppTransport
    /**
     * Consecutive failed dials after which `start()` gives up, rejecting with
     * the last one's error. Default 10. Not applied once started: the
     * controller then reconnects until closed.
     */
    maxStartAttempts?: number
    /** Aborting it closes the controller (see {@link JetstreamSpacesController.close}). */
    signal?: AbortSignal
  }
}

/**
 * The wire result for `authorization`, checked before anything is written,
 * with the Go client's outcomes: a delegation token that is empty, too long,
 * or malformed came from upstream (`Unavailable`); an excluded grant is not
 * eligible (`NoEligibleGrant`); any other field violation is a bug
 * (`InternalServerError`). An empty attestation means none.
 *
 * @throws {JetstreamSpacesError | LexValidationError}
 */
function authorizationResult(
  space: string,
  { delegationToken, grantId, clientAttestation }: Authorization,
  exclude: ReadonlySet<string>,
): JsonObject {
  const token = delegationTokenSchema.safeValidate(delegationToken)
  if (!token.success) {
    throw new JetstreamSpacesError('Unavailable', { cause: token.reason })
  }
  const result = getAuthorizationResultSchema.parse({
    space,
    delegationToken,
    grantId,
    ...(clientAttestation ? { clientAttestation } : undefined),
  })
  if (exclude.has(grantId)) throw new JetstreamSpacesError('NoEligibleGrant')
  return result
}

function toError(error: unknown): Error {
  return error instanceof Error ? error : new Error(String(error))
}
