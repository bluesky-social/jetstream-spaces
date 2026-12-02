import { LexError } from '@atproto/lex-data'
import type { ErrorCode } from './protocol.js'

/**
 * A protocol error code, exchanged in either direction.
 *
 * Throw one from a provider handler to answer the daemon with that code (any
 * other error is reported as `InternalServerError`). `notifySpaceAvailable()`
 * rejects with one when the daemon refuses the hint, or with `Unavailable`
 * when there is no connection, no capacity, or no answer before the deadline.
 *
 * The message is the code itself: the contract forbids backend messages on the
 * wire, and the `cause` (never sent) carries local detail.
 */
export class JetstreamSpacesError extends LexError<ErrorCode> {
  override name = 'JetstreamSpacesError'

  constructor(error: ErrorCode, options?: ErrorOptions) {
    super(error, error, options)
  }
}
