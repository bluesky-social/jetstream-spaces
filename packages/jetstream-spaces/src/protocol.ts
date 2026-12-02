import { l } from '@atproto/lex-schema'
import type { SpaceRefString } from '@atproto/syntax'

// The app WebSocket contract, version 1 (docs/APP_WEBSOCKET_PROTOCOL.md).
//
// The daemon is trusted to follow it: its messages are typed, not validated,
// and message sizes are not asserted in either direction. What the app hands
// over (an authorization) is still checked, since it decides the answer.

export const APP_PATH = '/app'
export const SUBPROTOCOL = 'jetstreamspaces.app.v1'

/** The contract's whole-message cap, in UTF-8 bytes; sizes read buffers. */
export const MAX_MESSAGE_BYTES = 4 * 1024 * 1024
/**
 * The contract's cap on pending requests per direction. Enforced on outgoing
 * calls; the daemon is trusted to respect it, so incoming capacity is not.
 */
export const MAX_OPERATIONS = 256
/** Per-request deadline, including the response write. */
export const REQUEST_TIMEOUT_MS = 12_000
/** Protocol pings, in both directions. */
export const PING_INTERVAL_MS = 20_000
/** How long a ping may go unanswered. */
export const PONG_TIMEOUT_MS = 10_000

/** Request IDs are decimal strings in [1, 2^64 - 1]. */
export const MAX_REQUEST_ID = 0xffff_ffff_ffff_ffffn

export const DEFAULT_CATALOGUE_LIMIT = 100

export const METHODS = [
  'listManagedSpaces',
  'getAuthorization',
  'notifySpaceAvailable',
] as const
export type Method = (typeof METHODS)[number]

export const ERROR_CODES = [
  'InvalidRequest',
  'MethodNotFound',
  'InternalServerError',
  'Unavailable',
  'SpaceNotManaged',
  'NoEligibleGrant',
  'InsufficientScope',
] as const
export type ErrorCode = (typeof ERROR_CODES)[number]

// Lone surrogates survive JSON.parse/stringify as `\udXXX` escapes, but are
// not UTF-8: the daemon would see U+FFFD instead of what was sent.
const LONE_SURROGATE = /\p{Cs}/u

export function isWellFormed(value: string): boolean {
  return !LONE_SURROGATE.test(value)
}

export function codePointLength(value: string): number {
  let count = 0
  for (const _ of value) count++
  return count
}

/**
 * A nonempty, well-formed string of at most `max` Unicode code points: the
 * unit the contract uses for grant IDs (lex-schema bounds UTF-8 bytes or
 * graphemes, neither of which is a code point count).
 */
function codePointString(max: number) {
  return l.refine(l.string({ minLength: 1 }), {
    check: (value: string) =>
      isWellFormed(value) &&
      // Code points never outnumber UTF-16 code units: skip the count when
      // the string is short enough to pass regardless.
      (value.length <= max || codePointLength(value) <= max),
    message: `Expected well-formed text of at most ${max} code points`,
  })
}

function utf8String(options: { minLength?: number; maxLength: number }) {
  return l.refine(l.string(options), {
    check: isWellFormed,
    message: 'Expected well-formed UTF-8 text',
  })
}

const grantIdSchema = codePointString(256)

/** The daemon's catalogue page request. */
export interface ListManagedSpacesParams {
  limit?: number | undefined
  cursor?: string | undefined
}

export interface ListManagedSpacesResult {
  spaces: SpaceRefString[]
  revision: string
  cursor?: string
}

/** The daemon's authorization request. */
export interface GetAuthorizationParams {
  space: SpaceRefString
  excludeGrantIds?: string[]
}

export const delegationTokenSchema = utf8String({
  minLength: 1,
  maxLength: 8192,
})

export const getAuthorizationResultSchema = l.object({
  space: l.string({ format: 'space-ref' }),
  delegationToken: delegationTokenSchema,
  grantId: grantIdSchema,
  clientAttestation: l.optional(utf8String({ minLength: 1, maxLength: 8192 })),
})
export type GetAuthorizationResult = l.InferOutput<
  typeof getAuthorizationResultSchema
>

export interface NotifySpaceAvailableParams {
  space: SpaceRefString
}
