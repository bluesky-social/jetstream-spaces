import type { SpaceRef } from '@atproto/syntax'

export type Awaitable<T> = T | PromiseLike<T>

/**
 * A space reference, as an object or as an `at://` string. Either is checked
 * and canonicalized before use.
 */
export type SpaceRefLike = SpaceRef | string

// The controller's internal seam: what answers the daemon's requests. The
// OAuth authorizer is the only implementation; tests substitute their own.

export interface ProviderContext {
  /**
   * Aborts at the request deadline (12s, including the response write) and
   * when the connection closes.
   */
  signal: AbortSignal
}

export interface AuthorizationRequest {
  /** The space to authorize, with a DID authority. Not yet checked against the catalogue. */
  space: SpaceRef
  /** Grant IDs to skip for this acquisition attempt only. */
  excludeGrantIds: readonly string[]
}

export interface Authorization {
  /** A fresh, single-use delegation token from the reader's PDS. */
  delegationToken: string
  /** The opaque identifier of the consent the token was minted under. */
  grantId: string
  /** Confidential clients only: a fresh attestation for the space host. */
  clientAttestation?: string | undefined
}

export interface AuthorizationContext extends ProviderContext {
  /**
   * Writes the authorization, resolving once the message is flushed to the
   * socket (not merely queued). Call it at most once.
   *
   * Rejects, writing nothing, when the request already expired or the
   * connection closed (`JetstreamSpacesError` `Unavailable`), or when the
   * authorization breaks the contract's limits.
   */
  respond(authorization: Authorization): Promise<void>
}

/**
 * Answers the daemon's requests. Throw a `JetstreamSpacesError` to answer with its
 * code; any other error is answered as `InternalServerError` and reported.
 */
export interface JetstreamSpacesProvider {
  /** Every managed space, as of one consistent read. Called once per catalogue traversal. */
  listManagedSpaces(
    ctx: ProviderContext,
  ): Awaitable<Iterable<SpaceRefLike> | AsyncIterable<SpaceRefLike>>

  /** Answers through `ctx.respond()`, or throws a `JetstreamSpacesError`. */
  getAuthorization(
    request: AuthorizationRequest,
    ctx: AuthorizationContext,
  ): Promise<void>
}
