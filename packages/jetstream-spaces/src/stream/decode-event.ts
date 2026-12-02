import { createHash } from 'node:crypto'
import { decode as cborDecode } from '@atproto/lex-cbor'
import { CBOR_DATA_CODEC, SHA256_HASH_CODE, createCid } from '@atproto/lex-data'
import type { CidString } from '@atproto/lex-schema'
import type {
  DatetimeString,
  DidString,
  NsidString,
  RecordKeyString,
  TidString,
} from '@atproto/syntax'
import { MalformedError } from './errors.js'
import type {
  AccountStatus,
  DecodedEvent,
  Sync,
  WirePutCommit,
} from './events.js'
import { decodeScope } from './live/decode.js'
import type { WireRecordCbor } from './records.js'
import type { SegEvent } from './segment/block.js'
import { SegKind } from './segment/kind.js'

/** A DAG-CBOR record's CID (CIDv1, dag-cbor, sha2-256), computed synchronously. */
export function cidForRecord(payload: Uint8Array): CidString {
  const digest = new Uint8Array(createHash('sha256').update(payload).digest())
  return createCid(CBOR_DATA_CODEC, SHA256_HASH_CODE, digest).toString()
}

/**
 * Formats archive micros as the live wire does (RFC 3339 UTC, exactly six
 * fractional digits), so archive and live events carry the same `time`.
 */
export function microsToDatetime(us: number): DatetimeString {
  const seconds = Math.floor(us / 1_000_000)
  const frac = us - seconds * 1_000_000
  const iso = new Date(seconds * 1000).toISOString()
  return `${iso.slice(0, 19)}.${String(frac).padStart(6, '0')}Z` as DatetimeString
}

function decodePayload<T>(ev: SegEvent, what: string): Partial<T> {
  if (!ev.payload?.length) return {}
  try {
    return cborDecode(ev.payload) as Partial<T>
  } catch (err) {
    throw new MalformedError(`decode ${what} payload (seq=${ev.seq})`, {
      cause: err,
    })
  }
}

/**
 * Renders one decoded segment row as an event, as the live encoder renders
 * it (jetstream/internal/subscribe/encoder.go EncodeV2). The record stays
 * DAG-CBOR bytes; its `cid` is computed by `cidOf` on first read (most
 * consumers never read it). The caller has already dropped `identity` rows.
 */
export function eventFromRow(
  ev: SegEvent,
  cidOf: (payload: Uint8Array) => CidString,
): DecodedEvent<WireRecordCbor> {
  // An imported display time (nonzero) wins over the witnessed one.
  const base = {
    seq: ev.seq,
    time: microsToDatetime(ev.indexedAt !== 0 ? ev.indexedAt : ev.witnessedAt),
  }
  const did = ev.did as DidString
  const space = ev.space || undefined
  switch (ev.kind) {
    case SegKind.Create:
    case SegKind.Update:
    case SegKind.CreateResync:
    case SegKind.Delete: {
      const collection = ev.collection as NsidString
      const rkey = ev.rkey as RecordKeyString
      const rev = ev.rev as TidString
      if (ev.kind === SegKind.Delete) {
        return {
          ...base,
          kind: 'commit',
          did,
          space,
          commit: { operation: 'delete', collection, rkey, rev },
        }
      }
      const record = ev.payload
      if (!record)
        throw new MalformedError(`put commit missing payload (seq=${ev.seq})`)
      let cid: CidString | undefined
      const commit = {
        operation: ev.kind === SegKind.Update ? 'update' : 'create',
        collection,
        rkey,
        rev,
        record,
      } as WirePutCommit<WireRecordCbor>
      Object.defineProperty(commit, 'cid', {
        enumerable: true,
        configurable: true,
        get: () => (cid ??= cidOf(record)),
      })
      return { ...base, kind: 'commit', did, space, commit }
    }
    case SegKind.Sync: {
      const m = decodePayload<Sync>(ev, 'sync')
      const sync: Sync = {
        did: m.did ?? did,
        rev: m.rev ?? (ev.rev as TidString),
        ...(m.time === undefined ? {} : { time: m.time }),
      }
      return { ...base, kind: 'sync', did, space, sync }
    }
    case SegKind.Account: {
      const m = decodePayload<AccountStatus>(ev, 'account')
      // `active` is the takedown/deactivation signal: never default it.
      if (typeof m.active !== 'boolean') {
        throw new MalformedError(
          `account event missing required field active (did=${did} seq=${ev.seq})`,
        )
      }
      const account: AccountStatus = {
        did: m.did ?? did,
        active: m.active,
        ...(m.status === undefined ? {} : { status: m.status }),
        ...(m.time === undefined ? {} : { time: m.time }),
      }
      return { ...base, kind: 'account', did, account }
    }
    case SegKind.Scope: {
      const m = decodePayload<{
        operation: string
        cause: string
        lastKnownRev: string
      }>(ev, 'scope')
      if (!ev.space) {
        throw new MalformedError(`scope event missing space (seq=${ev.seq})`)
      }
      const scope = decodeScope({
        operation: String(m.operation),
        did: ev.did ? did : undefined,
        cause: m.cause,
        lastKnownRev: m.lastKnownRev,
      })
      return { ...base, kind: 'scope', space: ev.space, scope }
    }
    default:
      throw new MalformedError(`unexpected row kind ${ev.kind} (seq=${ev.seq})`)
  }
}
