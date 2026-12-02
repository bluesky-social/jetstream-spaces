import { LexError } from '@atproto/lex-data'
import type { PlanEntry } from './xrpc/plan.js'

/**
 * Data this client cannot decode: a malformed live frame (reported, skipped),
 * archive segment, block, zstd frame or row, plan entry mode, or dictionary
 * (thrown), or a record that is not valid atproto data or not a `$type`'d
 * object (the cause of a {@link RecordValidationError}). A plain Error, not a
 * LexError: it is a client-side decode failure, not part of any lex/xrpc
 * error taxonomy.
 */
export class MalformedError extends Error {
  override name = 'MalformedError'
}

/**
 * A terminal error frame on the subscription
 * (`{"$type":"error","error":…,"message":…}`), e.g. `ConsumerTooSlow`. The
 * daemon closes right after sending one; the stream reports it to `onError`
 * and reconnects from its cursor.
 */
export class XrpcSubscriptionError extends LexError {
  override name = 'XrpcSubscriptionError'
}

/**
 * The daemon's archive was replaced: it answered below the requested start (a
 * live event under the resume cursor, or a sealed tip under the one pinned for
 * this read). The cursor belongs to another archive, so the read stops; the
 * consumer must rebuild its projection from a full replay.
 *
 * Detection is by sequence regression only. It misses a replacement whose
 * history already passed the cursor.
 */
export class ArchiveChangedError extends Error {
  override name = 'ArchiveChangedError'
  /** The lowest seq the daemon may answer with on the same archive. */
  readonly expectedSeq: number
  /** What it answered with. */
  readonly receivedSeq: number

  constructor(expectedSeq: number, receivedSeq: number) {
    super(
      `jetstream-spaces: the archive changed (expected seq >= ${expectedSeq}, got ${receivedSeq})`,
    )
    this.expectedSeq = expectedSeq
    this.receivedSeq = receivedSeq
  }
}

/**
 * A put commit was skipped because its record is not valid atproto data, or
 * not a `$type`'d object (the `cause`, a {@link MalformedError}). Reported
 * through the read's `onError`; the indexer routes such records to `del`
 * instead. A record that fails its schema is not one: it is yielded with its
 * `validationError`.
 */
export class RecordValidationError extends Error {
  override name = 'RecordValidationError'
  readonly did: string
  readonly collection: string
  readonly rkey: string
  readonly seq: number

  constructor(opts: {
    did: string
    collection: string
    rkey: string
    seq: number
    cause: unknown
  }) {
    super(
      `record validation failed for ${opts.collection} (${opts.did}/${opts.collection}/${opts.rkey} seq=${opts.seq})`,
      { cause: opts.cause },
    )
    this.did = opts.did
    this.collection = opts.collection
    this.rkey = opts.rkey
    this.seq = opts.seq
  }
}

/**
 * A segment or block download that failed: a non-retryable status (e.g. 404),
 * a resume that cannot be spliced, or a transient failure (transport error or
 * retryable status) past the retry policy's attempts. Its `cause` is the
 * last failure, an `XrpcFailure` for an HTTP one. Archive reads recover by
 * re-planning the residual seq range (reported to `onError`, bounded by
 * `maxReplans`); contrast MalformedError (corrupt bytes), which is fatal.
 */
export class DownloadError extends Error {
  override name = 'DownloadError'
  /** The planned segment the failure belongs to, once known. */
  readonly entry: PlanEntry | undefined
  readonly status: number | undefined

  constructor(
    message: string,
    opts: {
      entry?: PlanEntry | undefined
      status?: number | undefined
      cause?: unknown
    } = {},
  ) {
    super(message, opts.cause === undefined ? undefined : { cause: opts.cause })
    this.entry = opts.entry
    this.status = opts.status
  }
}

/**
 * The live stream's zstd dictionary could not be fetched before a dial: a
 * permanent failure, or a transient one past the retry policy's attempts.
 * Its `cause` is the last `XrpcFailure`.
 */
export class DictionaryFetchError extends Error {
  override name = 'DictionaryFetchError'
  readonly status: number | undefined

  constructor(
    message: string,
    opts: { status?: number | undefined; cause?: unknown } = {},
  ) {
    super(message, opts.cause === undefined ? undefined : { cause: opts.cause })
    this.status = opts.status
  }
}
