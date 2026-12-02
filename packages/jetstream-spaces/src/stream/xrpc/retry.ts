import {
  XrpcError,
  XrpcInvalidResponseError,
  XrpcResponseError,
} from '@atproto/lex-client'

export type RetryTarget =
  | { kind: 'segment'; name: string }
  | { kind: 'block'; name: string; blockIndex: number }
  | { kind: 'dictionary' }

export interface RetryInfo {
  attempt: number
  delayMs: number
  target: RetryTarget
}

/**
 * Retry policy for archive downloads (getSegment, getBlock) and the live
 * stream's dictionary fetches.
 */
export interface RetryPolicy {
  /** Default Infinity: retry transient failures until abort. */
  maxAttempts?: number
  /** Default 250. */
  baseDelayMs?: number
  /** Default 30_000. */
  maxDelayMs?: number
  onRetry?: (err: Error, info: RetryInfo) => void
}

export interface ResolvedRetry {
  maxAttempts: number
  baseDelayMs: number
  maxDelayMs: number
  onRetry: ((err: Error, info: RetryInfo) => void) | undefined
}

export function resolveRetry(policy?: RetryPolicy): ResolvedRetry {
  return {
    maxAttempts: policy?.maxAttempts ?? Infinity,
    baseDelayMs: policy?.baseDelayMs ?? 250,
    maxDelayMs: policy?.maxDelayMs ?? 30_000,
    onRetry: policy?.onRetry,
  }
}

export function isAbortError(err: unknown): boolean {
  return err instanceof Error && err.name === 'AbortError'
}

/**
 * Whether a failure is transient, as lex-client classifies it: an
 * `XrpcFailure` whose `shouldRetry()` holds (a transport failure, or a status
 * in `RETRYABLE_HTTP_STATUS_CODES`).
 */
export function shouldRetry(err: unknown): boolean {
  return err instanceof XrpcError && err.shouldRetry()
}

/** The response an `XrpcFailure` was made of, when one was received. */
export function responseOf(err: unknown): Response | undefined {
  return err instanceof XrpcResponseError ||
    err instanceof XrpcInvalidResponseError
    ? err.response
    : undefined
}

export function parseRetryAfter(
  headers: Headers | undefined,
): number | undefined {
  const raw = headers?.get('retry-after')
  if (!raw) return undefined
  const secs = Number(raw)
  if (Number.isFinite(secs)) return Math.max(0, secs * 1000)
  const when = Date.parse(raw)
  if (!Number.isNaN(when)) return Math.max(0, when - Date.now())
  return undefined
}

/** Full-jitter exponential backoff; Retry-After (capped) wins when present. */
export function backoffDelay(
  attempt: number,
  policy: ResolvedRetry,
  retryAfterMs?: number,
): number {
  if (retryAfterMs !== undefined) {
    return Math.min(policy.maxDelayMs, retryAfterMs)
  }
  const ceil = Math.min(
    policy.maxDelayMs,
    policy.baseDelayMs * 2 ** Math.max(0, attempt - 1),
  )
  return Math.random() * ceil
}

export function abortableDelay(
  ms: number,
  signal?: AbortSignal,
): Promise<void> {
  if (signal?.aborted) {
    return Promise.reject(signal.reason ?? new Error('aborted'))
  }
  return new Promise<void>((resolve, reject) => {
    const onAbort = () => {
      clearTimeout(t)
      reject(signal?.reason ?? new Error('aborted'))
    }
    const t = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort)
      resolve()
    }, ms)
    signal?.addEventListener('abort', onAbort, { once: true })
  })
}
