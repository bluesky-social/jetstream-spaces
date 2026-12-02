import type { Space } from '@atproto/lex-schema'
import { trackedStream } from './commit-tracker.js'
import type { CursorStore } from './cursor-store.js'
import type { EventBatch, WireEvent } from './events.js'
import type { JetstreamSpacesIndexer } from './indexer.js'
import type { LiveTransport } from './live/transport.js'
import type { JetstreamSpacesStream } from './stream.js'

export interface RunnerLiveOptions {
  /** Loaded to resume, saved as handling completes. */
  cursor?: CursorStore
  /** Stops the run; it resolves once in-flight handlers settle. */
  signal?: AbortSignal
  onError?: (err: Error) => void
  onInfo?: (info: { name: string; message?: string }) => void
  liveTransport?: LiveTransport
}

export interface RunnerSnapshotOptions {
  /** Loaded to resume, saved as handling completes. */
  cursor?: CursorStore
  /** Stops the run; it resolves once in-flight handlers settle. */
  signal?: AbortSignal
  /** Exclusive lower bound; wins over the cursor store. */
  afterSeq?: number
  /** Inclusive upper bound. */
  beforeSeq?: number
  onError?: (err: Error) => void
  /** Bound on re-plans after transient download failures. Default 50. */
  maxReplans?: number
}

export interface RunnerReplayOptions extends RunnerSnapshotOptions {
  onInfo?: (info: { name: string; message?: string }) => void
  liveTransport?: LiveTransport
}

/**
 * Drives a {@link JetstreamSpacesIndexer} from a {@link JetstreamSpacesStream} with
 * cursor tracking. It asks the source only for the registered collections
 * and the kinds the indexer handles, registers each event's seq before the
 * indexer sees it, and saves the watermark of contiguously completed events
 * (at-least-once: handlers must be idempotent). The cursor is flushed even
 * when a handler throws.
 */
export class JetstreamSpacesRunner<S extends Space = Space> {
  readonly #stream: JetstreamSpacesStream
  readonly #indexer: JetstreamSpacesIndexer<S>

  /** Throws a TypeError unless the indexer's required handlers are set. */
  constructor(
    stream: JetstreamSpacesStream,
    indexer: JetstreamSpacesIndexer<S>,
  ) {
    indexer.assertComplete()
    this.#stream = stream
    this.#indexer = indexer
  }

  /** Follows the live tail from the cursor (default: the tip). */
  async live(options: RunnerLiveOptions = {}): Promise<void> {
    await this.#drive(
      this.#stream.liveBatches(this.#indexer.schema, {
        ...options,
        ...this.#filters(),
      }),
      options,
    )
  }

  /** Reads the sealed archive after the cursor, then resolves. */
  async snapshot(options: RunnerSnapshotOptions = {}): Promise<void> {
    await this.#drive(
      this.#stream.snapshotBatches(this.#indexer.schema, {
        ...options,
        ...this.#filters(),
      }),
      options,
    )
  }

  /**
   * Reads the archive after the cursor (from its start without one), then
   * hands off to the live tail. With `beforeSeq`, ends there.
   */
  async replay(options: RunnerReplayOptions = {}): Promise<void> {
    await this.#drive(
      this.#stream.replayBatches(this.#indexer.schema, {
        ...options,
        ...this.#filters(),
      }),
      options,
    )
  }

  #filters() {
    return {
      collections: this.#indexer.collections,
      kinds: this.#indexer.kinds,
    }
  }

  async #drive(
    src: AsyncGenerator<EventBatch<WireEvent<S>>>,
    options: { cursor?: CursorStore; signal?: AbortSignal },
  ): Promise<void> {
    const ts = trackedStream(src, options.cursor)
    try {
      await this.#indexer.run(ts.stream, {
        ack: ts.ack,
        signal: options.signal,
      })
    } finally {
      await ts.flush()
    }
  }
}
