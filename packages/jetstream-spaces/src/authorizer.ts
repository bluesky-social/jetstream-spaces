import { XrpcFetchError, XrpcResponseError } from '@atproto/lex-client'
import { toBase64 } from '@atproto/lex-data'
import {
  type ClientAttestationProvider,
  clientAttestationProviderForOAuthClient,
  delegationTokenProviderFor,
} from '@atproto/lex-space'
import {
  type OAuthClient,
  type OAuthSession,
  isExpectedSessionError,
} from '@atproto/oauth-client'
import { spaceHostAud } from '@atproto/space'
import { type DidString, type SpaceRef, isValidDid } from '@atproto/syntax'
import { JetstreamSpacesError } from './errors.js'
import { delegationTokenSchema } from './protocol.js'
import type {
  AuthorizationContext,
  AuthorizationRequest,
  Awaitable,
  ProviderContext,
  SpaceRefLike,
  JetstreamSpacesProvider,
} from './provider.js'

export interface AuthorizerOptions {
  oauthClient: OAuthClient
  getCatalog(
    ctx: ProviderContext,
  ): Awaitable<Iterable<SpaceRefLike> | AsyncIterable<SpaceRefLike>>
  getReaders(
    space: SpaceRef,
    ctx: ProviderContext,
  ): Awaitable<Iterable<DidString> | AsyncIterable<DidString> | undefined>
  onReaderError?: ((error: ReaderError) => void) | undefined
  clientAttestation?: ClientAttestationProvider | false | undefined
}

export type ReaderErrorCode = 'NoEligibleGrant' | 'Unavailable'

/** Why a reader's session could not authorize a space. */
export class ReaderError extends JetstreamSpacesError {
  override name = 'ReaderError'
  declare readonly error: ReaderErrorCode
  readonly did: DidString
  readonly space: SpaceRef

  constructor(
    error: ReaderErrorCode,
    did: DidString,
    space: SpaceRef,
    options?: ErrorOptions,
  ) {
    super(error, options)
    this.did = did
    this.space = space
  }
}

// One authorization in flight for a reader: flagged when the reader signs out.
interface Attempt {
  signedOut: boolean
}

/**
 * Answers the daemon with the app's catalogue, and authorizes each space with
 * the first of its readers whose OAuth session yields a delegation token.
 */
export class OAuthAuthorizer implements JetstreamSpacesProvider {
  readonly #client: OAuthClient
  readonly #getCatalog: AuthorizerOptions['getCatalog']
  readonly #getReaders: AuthorizerOptions['getReaders']
  readonly #onReaderError: ((error: ReaderError) => void) | undefined
  readonly #attest: ClientAttestationProvider | undefined
  readonly #attempts = new Map<string, Set<Attempt>>()

  constructor(options: AuthorizerOptions) {
    this.#client = options.oauthClient
    this.#getCatalog = options.getCatalog
    this.#getReaders = options.getReaders
    this.#onReaderError = options.onReaderError
    this.#attest =
      options.clientAttestation === false
        ? undefined
        : (options.clientAttestation ??
          // A public client has no key to attest with.
          (options.oauthClient.clientMetadata.token_endpoint_auth_method ===
          'private_key_jwt'
            ? clientAttestationProviderForOAuthClient(options.oauthClient)
            : undefined))
  }

  listManagedSpaces(
    ctx: ProviderContext,
  ): Awaitable<Iterable<SpaceRefLike> | AsyncIterable<SpaceRefLike>> {
    return this.#getCatalog(ctx)
  }

  async getAuthorization(
    { space, excludeGrantIds }: AuthorizationRequest,
    ctx: AuthorizationContext,
  ): Promise<void> {
    const readers = await this.#getReaders(space, { signal: ctx.signal })
    if (readers === undefined) throw new JetstreamSpacesError('SpaceNotManaged')

    const exclude: ReadonlySet<string> = new Set(excludeGrantIds)
    const tried = new Set<string>()
    let failure: ReaderErrorCode = 'NoEligibleGrant'
    for await (const did of readers) {
      ctx.signal.throwIfAborted()
      if (!isValidDid(did)) {
        throw new TypeError(`jetstream-spaces: getReaders() returned ${did}`)
      }
      if (tried.has(did)) continue
      tried.add(did)
      try {
        if (await this.#authorize(space, did, exclude, ctx)) return
      } catch (error) {
        if (!(error instanceof ReaderError)) throw error
        // A transient failure is the more actionable answer: the daemon
        // retries soon.
        if (error.error === 'Unavailable') failure = 'Unavailable'
        this.#onReaderError?.(error)
      }
    }
    throw new JetstreamSpacesError(failure)
  }

  /** Drops the reader's in-flight authorizations before they are written. */
  notifySignedOut(did: DidString): void {
    for (const attempt of this.#attempts.get(did) ?? []) {
      attempt.signedOut = true
    }
  }

  // Resolves whether a response was written: false when the reader's grant is
  // excluded, or the reader signed out meanwhile. Throws a ReaderError when
  // the reader cannot authorize the space; anything else ends the request.
  async #authorize(
    space: SpaceRef,
    did: DidString,
    exclude: ReadonlySet<string>,
    ctx: AuthorizationContext,
  ): Promise<boolean> {
    const { signal } = ctx
    const fail = (error: ReaderErrorCode, cause?: unknown): ReaderError =>
      new ReaderError(error, did, space, { cause })

    const attempt: Attempt = { signedOut: false }
    let attempts = this.#attempts.get(did)
    if (!attempts) this.#attempts.set(did, (attempts = new Set()))
    attempts.add(attempt)
    try {
      let session: OAuthSession
      let grantId: string
      try {
        session = await this.#client.restore(did, 'auto')
        // A DPoP key it cannot identify is no session error: Unavailable.
        grantId = await grantIdOf(session)
      } catch (cause) {
        signal.throwIfAborted()
        throw fail(sessionFailure(cause), cause)
      }
      if (exclude.has(grantId)) return false
      signal.throwIfAborted()

      let delegationToken: string | undefined
      try {
        delegationToken = await delegationTokenProviderFor(session)(space, {
          signal,
        })
      } catch (cause) {
        signal.throwIfAborted()
        throw fail(delegationFailure(cause), cause)
      }
      // Malformed upstream output: as the Go client, transient.
      if (!delegationTokenSchema.matches(delegationToken)) {
        throw fail('Unavailable')
      }

      const clientAttestation = await this.#attest?.(
        spaceHostAud(space.spaceDid),
      )
      signal.throwIfAborted()

      if (attempt.signedOut) return false
      await ctx.respond({ delegationToken, grantId, clientAttestation })
      return true
    } finally {
      attempts.delete(attempt)
      if (!attempts.size) this.#attempts.delete(did)
    }
  }
}

// RFC 7638: the required members of a public JWK, by key type, in
// lexicographic order.
const THUMBPRINT_MEMBERS: Readonly<Record<string, readonly string[]>> = {
  EC: ['crv', 'kty', 'x', 'y'],
  OKP: ['crv', 'kty', 'x'],
  RSA: ['e', 'kty', 'n'],
}

/**
 * The grant ID of a session: stable across token refresh and restarts, and
 * replaced by new consent, which generates a new DPoP key, or by a narrowed
 * scope. The daemon only uses it to skip a grant when it retries.
 *
 * @throws {Error} when the session's DPoP key has an unsupported type, is
 * missing, or lacks one of its thumbprint members (its reader then fails
 * `Unavailable`)
 */
export async function grantIdOf(session: OAuthSession): Promise<string> {
  const { scope } = await session.getTokenInfo(false)
  // `bareJwk`, not `publicJwk`: the latter is undefined for a generated
  // private key without `key_ops`, which is what DPoP keys are.
  const jwk = session.server.dpopKey.bareJwk as
    Readonly<Record<string, unknown>> | undefined
  const kty = jwk?.['kty']
  const members = typeof kty === 'string' ? THUMBPRINT_MEMBERS[kty] : undefined
  if (!jwk || !members) {
    throw new Error('jetstream-spaces: the session has no usable DPoP key')
  }
  // Every member counts: JSON.stringify would silently drop a missing one.
  // They are strings in every JWK of these types.
  const missing = members.find((name) => typeof jwk[name] !== 'string')
  if (missing !== undefined) {
    throw new Error(
      `jetstream-spaces: the session's DPoP key has no ${missing}`,
    )
  }
  const key = JSON.stringify(
    Object.fromEntries(members.map((name) => [name, jwk[name]])),
  )
  const digest = await crypto.subtle.digest(
    'SHA-256',
    new TextEncoder().encode(JSON.stringify([session.did, key, scope])),
  )
  return toBase64(new Uint8Array(digest), 'base64url')
}

// The errors the OAuth client deletes the stored session for (revoked,
// refresh refused, unusable session) make the reader ineligible; anything
// else, such as an unreachable authorization server, is transient.
function sessionFailure(cause: unknown): ReaderErrorCode {
  return isExpectedSessionError(cause) ? 'NoEligibleGrant' : 'Unavailable'
}

function delegationFailure(cause: unknown): ReaderErrorCode {
  if (cause instanceof XrpcResponseError) {
    if (cause.shouldRetry()) return 'Unavailable'
    // Includes the PDS refusing a scope that does not cover the space.
    return cause.status < 500 ? 'NoEligibleGrant' : 'Unavailable'
  }
  // fetchHandler() failed: the OAuth session itself may have been the cause.
  return sessionFailure(cause instanceof XrpcFetchError ? cause.cause : cause)
}
