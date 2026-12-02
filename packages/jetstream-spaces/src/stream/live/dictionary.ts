import { zstdDecompressSync } from 'node:zlib'
import { XrpcInvalidResponseError, buildAgent, xrpc } from '@atproto/lex-client'
import getZstdDictionary from '../../lexicons/network/bsky/jetstream/spaces/getZstdDictionary.js'
import { DictionaryFetchError, MalformedError } from '../errors.js'
import {
  type ResolvedRetry,
  abortableDelay,
  backoffDelay,
  isAbortError,
  parseRetryAfter,
  responseOf,
  shouldRetry,
} from '../xrpc/retry.js'
import { MAX_DECODED_BLOCK_BYTES } from '../zstd.js'

// A zstd structured dictionary (RFC 8878 §5) starts with this magic, followed
// by its ID, both little-endian u32s.
const DICTIONARY_MAGIC = 0xec30a437

export interface ZstdDictionary {
  readonly id: number
  readonly bytes: Uint8Array
  readonly etag: string | undefined
}

/**
 * The daemon's current dictionary for compressed live frames, kept by the
 * `JetstreamSpacesStream`. `current()` asks the daemon on every call (with
 * `xrpc()`), since a daemon upgrade can change it, but conditionally: an
 * unchanged dictionary costs a 304. Transient failures are retried in place
 * (a dial must not fail on them: ws-client does not retry an error from its
 * url function).
 */
export class DictionaryCache {
  readonly #service: string
  readonly #fetch: typeof globalThis.fetch | undefined
  readonly #retry: ResolvedRetry
  #last: ZstdDictionary | undefined

  constructor(
    service: string,
    fetch: typeof globalThis.fetch | undefined,
    retry: ResolvedRetry,
  ) {
    this.#service = service
    this.#fetch = fetch
    this.#retry = retry
  }

  /**
   * @throws {DictionaryFetchError} on a permanent failure, or once the retry
   * policy's attempts are exhausted
   * @throws {MalformedError} when the daemon's answer is not a zstd
   * structured dictionary
   */
  async current(signal: AbortSignal): Promise<ZstdDictionary> {
    const agent = buildAgent({
      service: this.#service,
      fetch: this.#fetch ?? globalThis.fetch,
    })
    for (let attempt = 1; ; attempt++) {
      // Read on every attempt: a retry asks whether the daemon has a newer
      // dictionary than the one it holds.
      const last = this.#last
      try {
        const res = await xrpc(agent, getZstdDictionary, {
          headers: last?.etag ? { 'if-none-match': last.etag } : {},
          signal,
          validateResponse: false,
        })
        return (this.#last = {
          id: dictionaryId(res.body),
          bytes: res.body,
          etag: res.headers.get('etag') ?? undefined,
        })
      } catch (err) {
        if (signal.aborted || isAbortError(err)) throw err
        // A malformed dictionary does not get better by asking again.
        if (err instanceof MalformedError) throw err
        // xrpc() reports a 304 as an invalid response: unchanged.
        if (
          last &&
          err instanceof XrpcInvalidResponseError &&
          err.response.status === 304
        ) {
          return last
        }
        const status = responseOf(err)?.status
        if (!shouldRetry(err) || attempt >= this.#retry.maxAttempts) {
          throw new DictionaryFetchError(
            `jetstream-spaces: ${getZstdDictionary.nsid} failed${status === undefined ? '' : `: HTTP ${status}`}`,
            { status, cause: err },
          )
        }
        const delayMs = backoffDelay(
          attempt,
          this.#retry,
          parseRetryAfter(responseOf(err)?.headers),
        )
        this.#retry.onRetry?.(
          err instanceof Error ? err : new Error(String(err)),
          { attempt, delayMs, target: { kind: 'dictionary' } },
        )
        await abortableDelay(delayMs, signal)
      }
    }
  }
}

/** The ID of a zstd structured dictionary, from its header. */
export function dictionaryId(bytes: Uint8Array): number {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength)
  if (bytes.byteLength < 8 || view.getUint32(0, true) !== DICTIONARY_MAGIC) {
    throw new MalformedError('not a zstd structured dictionary')
  }
  return view.getUint32(4, true)
}

/**
 * Decompresses one live frame with the first of `dictionaries` (newest
 * first) that decodes it: a frame buffered from the previous connection can
 * still name the dictionary that connection used.
 */
export function decompressLiveFrame(
  frame: Uint8Array,
  dictionaries: readonly ZstdDictionary[],
): Uint8Array {
  let failure: unknown
  for (const { bytes } of dictionaries) {
    try {
      const out = zstdDecompressSync(frame, {
        dictionary: bytes,
        maxOutputLength: MAX_DECODED_BLOCK_BYTES,
      })
      return new Uint8Array(out.buffer, out.byteOffset, out.byteLength)
    } catch (err) {
      failure = err
    }
  }
  throw new MalformedError('undecodable compressed live frame', {
    cause: failure,
  })
}
