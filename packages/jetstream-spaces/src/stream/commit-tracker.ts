import type { CursorStore } from './cursor-store.js'
import type { EventBatch, SeqEvent } from './events.js'

/**
 * Tracks dispatched seqs and their completion, and saves the watermark: the
 * highest seq whose every predecessor (among tracked seqs) is done.
 */
export class CommitTracker {
  readonly #store: CursorStore | undefined
  readonly #tracked: number[] = []
  readonly #done = new Set<number>()
  // undefined until the first completion of a contiguous prefix. A run that
  // completes nothing must never save: a 0 would clobber a stored cursor.
  #mark: number | undefined
  #saving: Promise<void> | undefined

  constructor(store?: CursorStore) {
    this.#store = store
  }

  /** Registers a seq, in ascending order. */
  track(seq: number): void {
    this.#tracked.push(seq)
  }

  done(seq: number): void {
    this.#done.add(seq)
    let next = 0 // index into tracked of the next not-yet-confirmed seq
    while (next < this.#tracked.length) {
      const head = this.#tracked[next] as number
      if (!this.#done.has(head)) break
      this.#mark = head
      this.#done.delete(head)
      next++
    }
    // Trim the consumed prefix to bound memory.
    if (next > 0) this.#tracked.splice(0, next)
    this.#scheduleSave()
  }

  watermark(): number {
    return this.#mark ?? 0
  }

  async flush(): Promise<void> {
    if (!this.#store) return
    // Ensure a save covering the current mark is scheduled, then wait for it.
    this.#scheduleSave()
    await this.#saving
  }

  // Coalesced save: at most one in-flight store.save; the loop re-saves until
  // the saved value catches up with the latest watermark.
  #scheduleSave(): void {
    if (!this.#store || this.#mark === undefined) return
    this.#saving ??= this.#saveLoop()
  }

  async #saveLoop(): Promise<void> {
    try {
      let saved: number
      do {
        saved = this.#mark as number
        await (this.#store as CursorStore).save(saved)
      } while (saved !== this.#mark)
    } finally {
      this.#saving = undefined
    }
  }
}

export interface TrackedStream<E extends SeqEvent> {
  stream: AsyncGenerator<EventBatch<E>>
  /** Marks an event done. Retains only its seq. */
  ack(evt: SeqEvent): void
  flush(): Promise<void>
}

/**
 * Wraps a batch source with a {@link CommitTracker}. Each pulled event's
 * seq is registered (in ascending pull order) before the batch reaches the
 * consumer, which acks events as their handling completes. A batch whose
 * `lastCursor` lies past its last event (the source filtered events out) also
 * registers that seq, done at once, so the watermark advances past filtered
 * events once everything before them completes.
 */
export function trackedStream<E extends SeqEvent>(
  src: AsyncIterable<EventBatch<E>>,
  store?: CursorStore,
): TrackedStream<E> {
  const tracker = new CommitTracker(store)
  let last = 0

  async function* gen(): AsyncGenerator<EventBatch<E>> {
    for await (const batch of src) {
      for (const e of batch.events) {
        tracker.track(e.seq)
        last = e.seq
      }
      if (batch.lastCursor > last) {
        last = batch.lastCursor
        tracker.track(last)
        tracker.done(last)
      }
      yield batch
    }
  }

  return {
    stream: gen(),
    ack: (evt) => tracker.done(evt.seq),
    flush: () => tracker.flush(),
  }
}
