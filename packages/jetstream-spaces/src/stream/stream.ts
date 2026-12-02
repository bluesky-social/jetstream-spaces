import { buildAgent } from '@atproto/lex-client'
import { type Space, getMain } from '@atproto/lex-schema'
import type { DidString } from '@atproto/syntax'
import type { SpaceSchema } from '../space-type.js'
import { type CollectionFilter, parseCollectionFilters } from './collections.js'
import type { CursorStore } from './cursor-store.js'
import type {
  DecodedEvent,
  EventBatch,
  Kind,
  SpaceEvent,
  WireEvent,
} from './events.js'
import type { JetstreamSpacesIndexer } from './indexer.js'
import {
  type ArchiveReadParams,
  archiveBatches,
  cutoverReplay,
} from './live/cutover.js'
import { DictionaryCache } from './live/dictionary.js'
import { liveEvents } from './live/source.js'
import type { LiveTransport } from './live/transport.js'
import type {
  ConvertedEvent,
  WireRecord,
  WireRecordCbor,
  WireRecordJson,
} from './records.js'
import { JetstreamSpacesRunner } from './runner.js'
import { shape } from './shape.js'
import { spaceFilter } from './space-filter.js'
import { type RetryPolicy, resolveRetry } from './xrpc/retry.js'

// Shared by LiveOptions, SnapshotOptions and ReplayOptions.
interface ReadOptions<C extends readonly CollectionFilter[]> {
  /**
   * Collections to receive commits for; only collections the space type
   * declares. A record schema validates and types its records (always: an
   * invalid one is yielded with its `validationError`); an NSID only checks
   * them to be `$type`'d objects. Constrains commits only.
   */
  collections?: C
  /** Authors to receive events for. A `spaceDeleted` scope always passes. */
  dids?: DidString[]
  /**
   * Event kinds to receive; omitted means all. A kinds list without
   * `'commit'` makes a collections filter unsatisfiable, and is rejected.
   */
  kinds?: Kind[]
  /**
   * Resume position: the seq of the last event already processed. Reads
   * only load it; saving is the runner's job.
   */
  cursor?: CursorStore
  /** Stops the read: the iterator ends normally. */
  signal?: AbortSignal
  /**
   * Recoverable problems: a malformed or error frame (skipped; the stream
   * reconnects), a re-planned archive download failure, and a
   * RecordValidationError per put skipped because its record is not valid
   * atproto data or not a `$type`'d object.
   */
  onError?: (err: Error) => void
}

/** One space type's events, read from the daemon's stream and archive. */
export class JetstreamSpacesStream {
  readonly service: string
  readonly #fetch: typeof globalThis.fetch | undefined
  readonly #retry: RetryPolicy | undefined
  readonly #snapshotBufferBytes: number | undefined
  readonly #blockConcurrency: number | undefined
  // Shared by every live read, so a dial asks only whether it changed.
  readonly #dictionary: DictionaryCache | undefined

  /** @throws {TypeError} unless `service` is an http(s) URL */
  constructor(service: string | JetstreamSpacesStream.Options) {
    const options = typeof service === 'string' ? { service } : service
    const { protocol } = new URL(options.service)
    if (protocol !== 'http:' && protocol !== 'https:') {
      throw new TypeError(
        `jetstream-spaces: service must be an http(s) URL (got ${options.service})`,
      )
    }
    this.service = options.service
    this.#fetch = options.fetch
    this.#retry = options.retry
    this.#snapshotBufferBytes = options.snapshotBufferBytes
    this.#blockConcurrency = options.blockConcurrency
    this.#dictionary =
      options.compress === false
        ? undefined
        : new DictionaryCache(
            options.service,
            options.fetch,
            resolveRetry(options.retry),
          )
  }

  /**
   * Follows the live tail from `cursor` (default: the tip), reconnecting and
   * resuming on its own. Events of other space types are dropped; account
   * events always pass.
   */
  live<
    S extends Space,
    const C extends readonly CollectionFilter<S>[] = readonly [],
  >(
    space: SpaceSchema<S>,
    options?: JetstreamSpacesStream.LiveOptions<C>,
  ): AsyncGenerator<SpaceEvent<S, C>>
  live(
    space: SpaceSchema<Space>,
    options: JetstreamSpacesStream.LiveOptions = {},
  ): AsyncGenerator<ConvertedEvent> {
    const schema = getMain(space)
    const { schemasByNsid } = parseCollectionFilters(
      schema,
      options.collections ?? [],
    )
    return shape(
      this.liveBatches(schema, options),
      schemasByNsid,
      options.onError,
    )
  }

  /**
   * The batch stream underlying live(), records still in their wire form;
   * {@link JetstreamSpacesRunner} drives it directly. One batch per event, with no
   * buffering. The daemon delivers only this space type (and accounts); an
   * event of another type that still arrives yields an empty batch, so the
   * cursor watermark passes it.
   *
   * @internal
   */
  async *liveBatches<S extends Space>(
    space: SpaceSchema<S>,
    options: JetstreamSpacesStream.LiveOptions<readonly CollectionFilter<S>[]>,
  ): AsyncGenerator<EventBatch<WireEvent<S, WireRecordJson>>> {
    const schema = getMain(space)
    const { nsids } = parseCollectionFilters(schema, options.collections ?? [])
    if (options.signal?.aborted) return
    const start = await options.cursor?.load()
    const keep = spaceFilter(schema)
    for await (const ev of liveEvents({
      service: this.service,
      spaceTypes: [schema.nsid],
      collections: nsids,
      dids: options.dids,
      kinds: options.kinds,
      cursor: start,
      dedupFloor: start, // a resume cursor is also the dedup floor
      transport: options.liveTransport,
      dictionary: this.#dictionary,
      signal: options.signal,
      onError: options.onError,
      onInfo: options.onInfo,
    })) {
      const kept = keep(ev)
      yield { events: kept ? [kept] : [], lastCursor: ev.seq }
    }
  }

  /** Drives `indexer` with cursor tracking. Throws if a required handler is missing. */
  runner<S extends Space>(
    indexer: JetstreamSpacesIndexer<S>,
  ): JetstreamSpacesRunner<S> {
    return new JetstreamSpacesRunner(this, indexer)
  }

  /**
   * Reads the sealed archive after the cursor (from its start without one),
   * up to `beforeSeq` or the sealed tip pinned by the first plan page, then
   * ends. The archive's last unsealed stretch is only on the live stream:
   * use replay() to continue there.
   */
  snapshot<
    S extends Space,
    const C extends readonly CollectionFilter<S>[] = readonly [],
  >(
    space: SpaceSchema<S>,
    options?: JetstreamSpacesStream.SnapshotOptions<C>,
  ): AsyncGenerator<SpaceEvent<S, C>>
  snapshot(
    space: SpaceSchema<Space>,
    options: JetstreamSpacesStream.SnapshotOptions = {},
  ): AsyncGenerator<ConvertedEvent> {
    const schema = getMain(space)
    const { schemasByNsid } = parseCollectionFilters(
      schema,
      options.collections ?? [],
    )
    return shape(
      this.snapshotBatches(schema, options),
      schemasByNsid,
      options.onError,
    )
  }

  /**
   * Reads the archive after the cursor, then hands off to the live tail
   * without gaps or duplicates. Without `afterSeq` or a cursor it is a full
   * backfill from the start of the archive: durable consumers use replay().
   * With `beforeSeq` it ends there (a bounded replay, e.g. for recovery).
   */
  replay<
    S extends Space,
    const C extends readonly CollectionFilter<S>[] = readonly [],
  >(
    space: SpaceSchema<S>,
    options?: JetstreamSpacesStream.ReplayOptions<C>,
  ): AsyncGenerator<SpaceEvent<S, C>>
  replay(
    space: SpaceSchema<Space>,
    options: JetstreamSpacesStream.ReplayOptions = {},
  ): AsyncGenerator<ConvertedEvent> {
    const schema = getMain(space)
    const { schemasByNsid } = parseCollectionFilters(
      schema,
      options.collections ?? [],
    )
    return shape(
      this.replayBatches(schema, options),
      schemasByNsid,
      options.onError,
    )
  }

  /**
   * The batch stream underlying snapshot(), records still in their wire form;
   * {@link JetstreamSpacesRunner} drives it directly. One batch per archive block,
   * in seq order.
   *
   * @internal
   */
  async *snapshotBatches<S extends Space>(
    space: SpaceSchema<S>,
    options: JetstreamSpacesStream.SnapshotOptions<
      readonly CollectionFilter<S>[]
    >,
  ): AsyncGenerator<EventBatch<WireEvent<S, WireRecordCbor>>> {
    const schema = getMain(space)
    if (options.signal?.aborted) return
    const params = await this.#archiveParams(schema, options)
    yield* keepSpace(
      schema,
      archiveBatches(params, {}, { count: 0 }) as AsyncIterable<
        EventBatch<DecodedEvent<WireRecordCbor>>
      >,
    )
  }

  /**
   * The batch stream underlying replay(), records still in their wire form;
   * {@link JetstreamSpacesRunner} drives it directly. Archive batches carry DAG-CBOR
   * records, live ones JSON.
   *
   * @internal
   */
  async *replayBatches<S extends Space>(
    space: SpaceSchema<S>,
    options: JetstreamSpacesStream.ReplayOptions<
      readonly CollectionFilter<S>[]
    >,
  ): AsyncGenerator<EventBatch<WireEvent<S>>> {
    const schema = getMain(space)
    if (options.signal?.aborted) return
    const params = await this.#archiveParams(schema, options)
    yield* keepSpace(
      schema,
      cutoverReplay({
        ...params,
        transport: options.liveTransport,
        dictionary: this.#dictionary,
        onInfo: options.onInfo,
      }),
    )
  }

  // Resolved per read, at its first pull, before any network work.
  async #archiveParams(
    schema: Space,
    options: JetstreamSpacesStream.SnapshotOptions<readonly CollectionFilter[]>,
  ): Promise<ArchiveReadParams> {
    const { nsids } = parseCollectionFilters(schema, options.collections ?? [])
    const budget = this.#snapshotBufferBytes ?? 64 * 1024 * 1024
    if (!(budget > 0)) throw new RangeError('snapshotBufferBytes must be > 0')
    const blockConcurrency = this.#blockConcurrency ?? 4
    if (!(Number.isSafeInteger(blockConcurrency) && blockConcurrency >= 1)) {
      throw new RangeError('blockConcurrency must be a positive integer')
    }
    const afterSeq = options.afterSeq ?? (await options.cursor?.load()) ?? 0
    for (const [name, value] of [
      ['afterSeq', afterSeq],
      ['beforeSeq', options.beforeSeq],
    ] as const) {
      if (value !== undefined && !(Number.isSafeInteger(value) && value >= 0)) {
        throw new RangeError(`${name} must be a nonnegative integer`)
      }
    }
    return {
      service: this.service,
      agent: buildAgent({
        service: this.service,
        fetch: this.#fetch ?? globalThis.fetch,
      }),
      spaceType: schema.nsid,
      collections: nsids,
      dids: options.dids,
      kinds: options.kinds,
      afterSeq,
      beforeSeq: options.beforeSeq,
      // Half for the download being delivered, half for prefetches.
      outstandingHwmBytes: Math.ceil(budget / 2),
      tailHwmBytes: Math.ceil(budget / 2),
      blockConcurrency,
      signal: options.signal,
      onError: options.onError,
      maxReplans: options.maxReplans,
      retry: this.#retry,
    }
  }
}

export declare namespace JetstreamSpacesStream {
  export type Options = {
    /** The daemon's private root (`--addr`), e.g. `http://127.0.0.1:3002`. */
    service: string
    /**
     * fetch for archive requests (planSnapshot, getSegment, getBlock) and the
     * live stream's dictionary. Default: the global fetch.
     */
    fetch?: typeof globalThis.fetch
    /**
     * Retry policy for archive downloads and dictionary fetches. Default:
     * unbounded full-jitter exponential backoff on transient failures.
     */
    retry?: RetryPolicy
    /**
     * Approximate per-download buffer budget for archive downloads, in bytes.
     * Default 64 MiB, split between the download being delivered and the
     * prefetched ones behind it.
     */
    snapshotBufferBytes?: number
    /** Concurrent block downloads while reading the archive. Default 4. */
    blockConcurrency?: number
    /**
     * Live frames compressed with zstd and the daemon's dictionary, fetched
     * (conditionally) before each dial. Default `true`; `false` reads text
     * frames.
     */
    compress?: boolean
  }

  export interface LiveOptions<
    C extends readonly CollectionFilter[] = readonly CollectionFilter[],
  > extends ReadOptions<C> {
    /** Seq-less advisories (`#info` frames). Dropped when omitted. */
    onInfo?: (info: { name: string; message?: string }) => void
    /** Connection tuning (`websocketLiveTransport()`), or a custom transport. */
    liveTransport?: LiveTransport
  }

  export interface SnapshotOptions<
    C extends readonly CollectionFilter[] = readonly CollectionFilter[],
  > extends ReadOptions<C> {
    /** Exclusive lower bound; wins over the cursor store. */
    afterSeq?: number
    /** Inclusive upper bound. */
    beforeSeq?: number
    /** Bound on re-plans after transient download failures. Default 50. */
    maxReplans?: number
  }

  export interface ReplayOptions<
    C extends readonly CollectionFilter[] = readonly CollectionFilter[],
  > extends SnapshotOptions<C> {
    /** Seq-less advisories (`#info` frames). Dropped when omitted. */
    onInfo?: (info: { name: string; message?: string }) => void
    /** Connection tuning (`websocketLiveTransport()`), or a custom transport. */
    liveTransport?: LiveTransport
  }
}

// Archive rows were selected by space type already; this converts `space`
// to a SpaceRef (and drops live events of other space types).
async function* keepSpace<S extends Space, T extends WireRecord>(
  schema: S,
  src: AsyncIterable<EventBatch<DecodedEvent<T>>>,
): AsyncGenerator<EventBatch<WireEvent<S, T>>> {
  const keep = spaceFilter(schema)
  for await (const batch of src) {
    const events: WireEvent<S, T>[] = []
    for (const ev of batch.events) {
      const kept = keep(ev)
      if (kept) events.push(kept)
    }
    yield { events, lastCursor: batch.lastCursor }
  }
}
