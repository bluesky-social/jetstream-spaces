import type { CidString } from '@atproto/lex-schema'
import type {
  DatetimeString,
  DidString,
  NsidString,
  RecordKeyString,
  TidString,
} from '@atproto/syntax'
import { MalformedError, XrpcSubscriptionError } from '../errors.js'
import type {
  AccountStatus,
  DecodedEvent,
  Scope,
  Sync,
  WireCommit,
} from '../events.js'
import type { WireRecordJson } from '../records.js'

export const SKIP_FRAME = Symbol('jetstream-spaces.skipFrame')

// Message payloads keep the public stream's `$type` identifiers
// (jetstream/lexicons/network/bsky/jetstream/spaces/subscribeEvents.json).
const NSID = 'network.bsky.jetstream.subscribeEvents'
const COMMIT = `${NSID}#commit`
const SYNC = `${NSID}#sync`
const SCOPE = `${NSID}#scope`
const ACCOUNT = `${NSID}#account`
const INFO = `${NSID}#info`

/**
 * A seq-less advisory (`OutdatedCursor`, sent only for timestamp cursors,
 * which this client never sends). Kept distinct from SKIP_FRAME so the source
 * can report it.
 */
export interface LiveInfoFrame {
  info: { name: string; message?: string }
}

// The payloads as the daemon encodes them
// (jetstream/internal/subscribe/encoder.go EncodeV2). The daemon is trusted:
// they are typed, not validated, beyond what decoding requires.
interface Envelope {
  seq: number
  time: DatetimeString
}
interface CommitPayload extends Envelope {
  $type: typeof COMMIT
  did: DidString
  space?: string
  rev: TidString
  operation: string
  collection: NsidString
  rkey: RecordKeyString
  record?: WireRecordJson
  cid?: CidString
}
interface SyncPayload extends Envelope {
  $type: typeof SYNC
  did: DidString
  space?: string
  sync: { did?: DidString; rev: TidString; time?: DatetimeString }
}
interface ScopePayload extends Envelope {
  $type: typeof SCOPE
  space: string
  operation: string
  did?: DidString
  cause?: string
  lastKnownRev?: string
}
interface AccountPayload extends Envelope {
  $type: typeof ACCOUNT
  did: DidString
  account: {
    did?: DidString
    active: boolean
    status?: string
    time?: DatetimeString
  }
}
type Payload = CommitPayload | SyncPayload | ScopePayload | AccountPayload

// Pre-discrimination peek: error frames, #info advisories, and unknown types
// are handled before the Payload cast.
interface PeekFrame {
  $type?: unknown
  error?: unknown
  message?: unknown
  payload?: { $type?: unknown; name?: unknown; message?: unknown }
}

const td = new TextDecoder()

/**
 * Decodes one `xrpc.v1.json` frame. Error frames throw
 * XrpcSubscriptionError; frames this client cannot decode throw
 * MalformedError; unknown message types (`#identity`, which the daemon does
 * not emit, or a newer lexicon's) are skipped.
 */
export function decodeLiveFrame(
  data: Uint8Array | string,
): DecodedEvent<WireRecordJson> | LiveInfoFrame | typeof SKIP_FRAME {
  let parsed: unknown
  try {
    parsed = JSON.parse(typeof data === 'string' ? data : td.decode(data))
  } catch (err) {
    throw new MalformedError('decode live frame', { cause: err })
  }
  if (typeof parsed !== 'object' || parsed === null) {
    throw new MalformedError('live frame is not an object')
  }

  const peek = parsed as PeekFrame
  if (peek.$type === 'error') {
    const code = String(peek.error ?? 'unknown')
    const message = peek.message == null ? '' : String(peek.message)
    throw new XrpcSubscriptionError(code, message)
  }
  if (peek.$type !== 'message') return SKIP_FRAME

  const payloadType = peek.payload?.$type
  if (payloadType === INFO) {
    const { name, message } = peek.payload ?? {}
    return {
      info: {
        name: name == null ? 'unknown' : String(name),
        ...(message == null ? {} : { message: String(message) }),
      },
    }
  }
  if (
    payloadType !== COMMIT &&
    payloadType !== SYNC &&
    payloadType !== SCOPE &&
    payloadType !== ACCOUNT
  ) {
    return SKIP_FRAME
  }

  const p = (parsed as { payload: Payload }).payload
  // seq is the cursor (dedup, resume, watermark), so it is checked even
  // though the daemon is trusted: seqs are 1-based, and a missing one would
  // otherwise be swallowed by the dedup floor.
  const { seq, time } = p
  if (!Number.isSafeInteger(seq) || seq <= 0) {
    throw new MalformedError(
      `live seq is not a positive safe integer (got ${String(seq)})`,
    )
  }

  switch (p.$type) {
    case COMMIT:
      return {
        seq,
        time,
        kind: 'commit',
        did: p.did,
        space: p.space || undefined,
        commit: liveCommit(p),
      }
    case SYNC: {
      const sync: Sync = {
        did: p.sync.did || p.did,
        rev: p.sync.rev,
        ...(p.sync.time === undefined ? {} : { time: p.sync.time }),
      }
      return {
        seq,
        time,
        kind: 'sync',
        did: p.did,
        space: p.space || undefined,
        sync,
      }
    }
    case SCOPE:
      return { seq, time, kind: 'scope', space: p.space, scope: decodeScope(p) }
    case ACCOUNT: {
      // `active` is the takedown/deactivation signal: defaulting a missing
      // value to false would fabricate "deactivated".
      if (typeof p.account?.active !== 'boolean') {
        throw new MalformedError(
          `live account event missing required field active (did=${p.did})`,
        )
      }
      const account: AccountStatus = {
        did: p.account.did || p.did,
        active: p.account.active,
        ...(p.account.status === undefined ? {} : { status: p.account.status }),
        ...(p.account.time === undefined ? {} : { time: p.account.time }),
      }
      return { seq, time, kind: 'account', did: p.did, account }
    }
  }
}

function liveCommit(p: CommitPayload): WireCommit<WireRecordJson> {
  const { operation: op, collection, rkey, rev } = p
  // Stricter than the lexicon's knownValues: WireCommit has no field to hold
  // an unrecognized operation's data.
  if (op === 'delete') return { operation: 'delete', collection, rkey, rev }
  if (op !== 'create' && op !== 'update') {
    throw new MalformedError(`unknown commit operation ${JSON.stringify(op)}`)
  }
  if (p.record === undefined || p.cid === undefined) {
    throw new MalformedError(
      `${op} commit missing record or cid (collection=${collection} rkey=${rkey})`,
    )
  }
  return { operation: op, collection, rkey, rev, cid: p.cid, record: p.record }
}

export function decodeScope(p: {
  operation: string
  did?: DidString | undefined
  cause?: string | undefined
  lastKnownRev?: string | undefined
}): Scope {
  const extra = {
    ...(p.cause ? { cause: p.cause } : {}),
    ...(p.lastKnownRev ? { lastKnownRev: p.lastKnownRev } : {}),
  }
  switch (p.operation) {
    case 'repoRemoved':
      if (!p.did) throw new MalformedError('repoRemoved scope missing did')
      return { operation: 'repoRemoved', did: p.did, ...extra }
    case 'spaceDeleted':
      return { operation: 'spaceDeleted', ...extra }
    default:
      throw new MalformedError(
        `unknown scope operation ${JSON.stringify(p.operation)}`,
      )
  }
}
