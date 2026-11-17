import { decode as cborDecode } from '@atproto/lex-cbor'
import {
  type LexValue,
  type TypedLexMap,
  isLexValue,
  isPlainObject,
} from '@atproto/lex-data'
import { type JsonValue, jsonToLex } from '@atproto/lex-json'
import {
  type LexValidationError,
  type RecordSchema,
  type Space,
} from '@atproto/lex-schema'
import { MalformedError } from './errors.js'
import type {
  EventOf,
  InvalidPutCommit,
  UnvalidatedCommit,
  ValidPutCommit,
  WireEvent,
} from './events.js'

// Records are authored by arbitrary users and only forwarded by the daemon:
// unlike event envelopes, they are always converted and validated
// (docs/TYPESCRIPT_CLIENT_SPEC.md, Part 2 §8.2).

/** A record as the live stream sends it: atproto JSON (`$link`, `$bytes`). */
export type WireRecordJson = JsonValue

/** A record as the archive stores it: byte-exact DAG-CBOR. */
export type WireRecordCbor = Uint8Array

/**
 * A record in either wire representation. The wire event types are generic
 * over it so each source narrows to the one it produces.
 */
export type WireRecord = WireRecordJson | WireRecordCbor

// The top-level check of a value already known to be lex data (converted
// strictly, or checked with isLexValue): isTypedLexMap would walk the whole
// record again.
function isTypedLexMapShallow(lex: LexValue): lex is TypedLexMap {
  if (!isPlainObject(lex)) return false
  const type = lex['$type']
  return typeof type === 'string' && type.length > 0
}

/**
 * A converted event: a put's record is atproto data, validated when its
 * collection has a schema (an invalid one carries its `validationError`).
 */
export type ConvertedEvent<
  TSpace extends Space = Space,
  TRecordSchema extends RecordSchema = RecordSchema,
> = EventOf<
  TSpace,
  | InvalidPutCommit<TRecordSchema>
  | ValidPutCommit<TRecordSchema>
  | UnvalidatedCommit
>

/**
 * Converts a wire record (either representation) to atproto data. CBOR bytes
 * decode directly; JSON converts `$link` to a Cid and `$bytes` to a
 * Uint8Array (a blob stays a plain object, its `ref` a Cid), strictly
 * (non-integer numbers and malformed special objects are rejected).
 *
 * @throws {MalformedError} when the record is not valid atproto data, or not
 * a `$type`'d object
 */
export function parseWireRecord(record: WireRecord): TypedLexMap {
  let lex: LexValue
  try {
    if (record instanceof Uint8Array) {
      lex = cborDecode(record)
      // lex-cbor decodes values the data model excludes, which strict jsonToLex
      // rejects (floats; integers past 2^53, as BigInt): checked here.
      if (!isLexValue(lex)) {
        throw new TypeError('DAG-CBOR record outside the AT data model')
      }
    } else {
      lex = jsonToLex(record, { strict: true })
    }
  } catch (err) {
    throw new MalformedError('record is not valid atproto data', {
      cause: err,
    })
  }
  if (!isTypedLexMapShallow(lex)) {
    const got =
      lex === null ? 'null' : Array.isArray(lex) ? 'array' : typeof lex
    throw new MalformedError(`record is not a $type'd object (got ${got})`)
  }
  return lex
}

/**
 * Validates a converted record against its collection's schema, record key
 * included (reported at `$.rkey`). Returns the parsed value (defaults
 * applied), or the reason.
 */
export function validateRecord(
  schema: RecordSchema,
  rkey: string,
  value: TypedLexMap,
):
  | { success: true; value: TypedLexMap }
  | { success: false; error: LexValidationError } {
  const key = schema.keySchema.safeValidate(rkey, {
    path: ['rkey'],
  })
  if (!key.success) return { success: false, error: key.reason }
  const result = schema.safeParse(value)
  return result.success
    ? { success: true, value: result.value }
    : { success: false, error: result.reason }
}

/**
 * Converts a wire event: a put's record becomes atproto data and, when its
 * collection has a schema in `schemasByNsid`, is validated. A record the
 * schema rejects makes an invalid put commit, still returned.
 *
 * @throws {MalformedError} when a put's record cannot be converted: the event
 * has no representation, and the caller skips it
 */
export function toEvent<S extends Space>(
  ev: WireEvent<S>,
  schemasByNsid: ReadonlyMap<string, RecordSchema>,
): ConvertedEvent<S> {
  if (ev.kind !== 'commit') return ev
  const wire = ev.commit
  if (wire.operation === 'delete') return { ...ev, commit: wire }
  const { operation, collection, rkey, rev } = wire
  const record = parseWireRecord(wire.record)
  const schema = schemasByNsid.get(collection)
  const result = schema ? validateRecord(schema, rkey, record) : undefined
  const commit =
    result === undefined
      ? ({
          operation,
          collection,
          rkey,
          rev,
          record,
          valid: undefined,
        } as UnvalidatedCommit)
      : result.success
        ? ({
            operation,
            collection,
            rkey,
            rev,
            record: result.value,
            valid: true,
          } as ValidPutCommit)
        : ({
            operation,
            collection,
            rkey,
            rev,
            record,
            valid: false,
            validationError: result.error,
          } as InvalidPutCommit)
  // cid delegates through a getter so the archive's lazy hash is not forced
  // for every event; live cids are plain strings, free either way.
  Object.defineProperty(commit, 'cid', {
    enumerable: true,
    configurable: true,
    get: () => wire.cid,
  })
  return { ...ev, commit }
}
