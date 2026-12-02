import {
  type Agent,
  XrpcFetchError,
  XrpcResponse,
  extractFetchErrorCause,
  xrpc,
} from '@atproto/lex-client'
import { main as getBlockMethod } from '../../lexicons/network/bsky/jetstream/spaces/getBlock.defs.js'
import { main as getSegment } from '../../lexicons/network/bsky/jetstream/spaces/getSegment.defs.js'
import { DownloadError } from '../errors.js'
import {
  type RetryPolicy,
  type RetryTarget,
  abortableDelay,
  backoffDelay,
  isAbortError,
  parseRetryAfter,
  resolveRetry,
  responseOf,
  shouldRetry,
} from './retry.js'

/**
 * Downloads one block's stored zstd frame with `xrpc()`, retrying transient
 * failures (an `XrpcFailure` whose `shouldRetry()` holds).
 *
 * @throws {DownloadError} on a non-retryable failure, or once the policy's
 * attempts are exhausted
 */
export async function getBlock(
  agent: Agent,
  segment: string,
  blockIndex: number,
  signal?: AbortSignal,
  retry?: RetryPolicy,
): Promise<Uint8Array> {
  const policy = resolveRetry(retry)
  const target: RetryTarget = { kind: 'block', name: segment, blockIndex }
  for (let attempt = 1; ; attempt++) {
    try {
      const res = await xrpc(agent, getBlockMethod, {
        params: { segment, blockIndex },
        ...(signal ? { signal } : {}),
        validateResponse: false,
      })
      return res.body
    } catch (err) {
      if (isAbortError(err) || signal?.aborted) throw err
      if (attempt >= policy.maxAttempts || !shouldRetry(err)) {
        throw new DownloadError(
          `jetstream-spaces: getBlock ${segment}#${blockIndex} failed`,
          { cause: err, status: responseOf(err)?.status },
        )
      }
      const delayMs = backoffDelay(
        attempt,
        policy,
        parseRetryAfter(responseOf(err)?.headers),
      )
      policy.onRetry?.(err instanceof Error ? err : new Error(String(err)), {
        attempt,
        delayMs,
        target,
      })
      await abortableDelay(delayMs, signal)
    }
  }
}

/**
 * Streams a sealed segment's bytes over the agent's fetch. A mid-stream break
 * resumes with `Range` and `If-Range` (the segment checksum ETag from the
 * first response), so the concatenation of yielded chunks is the file; a
 * resume that cannot be spliced fails instead. Transient failures (a
 * transport failure, or a status in `RETRYABLE_HTTP_STATUS_CODES`, resumes
 * included) are retried in place.
 *
 * NOTE: fetched without `xrpc()`, which buffers binary responses whole
 * (`XrpcResponse.fromFetchResponse` reads them with `arrayBuffer()`), while
 * segments are large (256 MiB by default, an operator setting) and resumable.
 * Its URL, and the failures it reports, still come from the generated
 * getSegment schema. Switch to `xrpc()` if and when it supports streaming
 * responses.
 *
 * @throws {DownloadError} on a non-retryable failure, or once the policy's
 * attempts are exhausted
 */
export async function* streamSegment(
  agent: Agent,
  name: string,
  signal?: AbortSignal,
  retry?: RetryPolicy,
): AsyncGenerator<Uint8Array> {
  // The URL xrpc() would build, from the generated schema.
  const query = getSegment.parameters.toURLSearchParams({ name })
  const path = `/xrpc/${getSegment.nsid}?${query}` as const
  const policy = resolveRetry(retry)
  const target: RetryTarget = { kind: 'segment', name }
  // bytesYielded counts only bytes yielded downstream: a resume asks for
  // `bytes=${bytesYielded}-`, and a 206 continues exactly there.
  let bytesYielded = 0
  let etag: string | undefined
  let attempt = 0

  const failure = (message: string, err?: unknown, status?: number) =>
    new DownloadError(`jetstream-spaces: getSegment ${name} ${message}`, {
      cause: err,
      status,
    })

  const wait = async (err: unknown, headers?: Headers) => {
    const delayMs = backoffDelay(attempt, policy, parseRetryAfter(headers))
    policy.onRetry?.(err instanceof Error ? err : new Error(String(err)), {
      attempt,
      delayMs,
      target,
    })
    await abortableDelay(delayMs, signal)
  }

  for (;;) {
    attempt++
    const resuming = bytesYielded > 0
    const headers: Record<string, string> = {}
    if (resuming) {
      headers['range'] = `bytes=${bytesYielded}-`
      // etag is defined here: a break with no captured etag fails below
      // rather than resuming (an unconditional Range could splice a
      // rewritten file).
      if (etag) headers['if-range'] = etag
    }
    let res: Response
    try {
      res = await agent.fetchHandler(path, {
        headers,
        ...(signal ? { signal } : {}),
      })
    } catch (cause) {
      if (isAbortError(cause) || signal?.aborted) throw cause
      // As xrpc() reports a transport failure: retryable.
      const err = new XrpcFetchError(getSegment, extractFetchErrorCause(cause))
      if (attempt >= policy.maxAttempts) throw failure('failed', err)
      await wait(err)
      continue
    }

    if (res.status < 200 || res.status >= 300) {
      // The XrpcFailure lex-client makes of the response (body consumed);
      // its shouldRetry() decides, on a resume as on the first request.
      const err = await XrpcResponse.fromFetchResponse(getSegment, res).then(
        () => undefined,
        (error: unknown) => error,
      )
      if (attempt >= policy.maxAttempts || !shouldRetry(err)) {
        throw failure('failed', err, res.status)
      }
      await wait(err, res.headers)
      continue
    }
    if (resuming) {
      // 206 is the same generation, safe to continue. A 200 full body (the
      // file was rewritten) or another range cannot be spliced.
      const contentRange = res.headers.get('content-range')
      const start = /^bytes (\d+)-/.exec(contentRange ?? '')?.[1]
      if (res.status !== 206 || Number(start) !== bytesYielded) {
        await res.body?.cancel()
        throw failure(
          `resume returned HTTP ${res.status} ${JSON.stringify(contentRange)} (expected 206 from ${bytesYielded}): cannot splice`,
          undefined,
          res.status,
        )
      }
    } else {
      etag = res.headers.get('etag') ?? undefined
    }
    if (!res.body) throw failure('has no body')

    const reader = res.body.getReader()
    let finished = false
    try {
      for (;;) {
        const { value, done } = await reader.read()
        if (done) {
          finished = true
          return
        }
        if (value.length) {
          bytesYielded += value.length
          yield value
        }
      }
    } catch (err) {
      if (isAbortError(err) || signal?.aborted) throw err
      // A broken body is a transport failure. Without a captured etag there
      // is no safe If-Range.
      if (!etag || attempt >= policy.maxAttempts) {
        throw failure('stream failed', err)
      }
      await wait(err)
    } finally {
      // An abandoned or broken body must not keep its connection checked out.
      if (!finished) await reader.cancel().catch(() => {})
      reader.releaseLock()
    }
  }
}
