/**
 * Where a runner keeps its resume cursor: the seq of the last event whose
 * handling (and all before it) completed. Implement it over durable storage;
 * `load()` resolving `undefined` means "no cursor yet".
 */
export interface CursorStore {
  load(): Promise<number | undefined>
  save(seq: number): Promise<void>
}

/** A {@link CursorStore} in memory, for tests and throwaway consumers. */
export class MemoryCursorStore implements CursorStore {
  #value: number | undefined

  async load(): Promise<number | undefined> {
    return this.#value
  }

  async save(seq: number): Promise<void> {
    this.#value = seq
  }
}
