import type { ErrorCode } from './protocol.js'

export type JsonObject = Record<string, unknown>

export interface RequestEnvelope {
  type: 'request'
  id: bigint
  method: string
  /** Typed by the method's handler, which reads them. */
  params: unknown
}

export type Envelope =
  | RequestEnvelope
  | { type: 'result'; id: bigint; result: JsonObject }
  | { type: 'error'; id: bigint; error: ErrorCode }

/** A message from the daemon, as the contract shapes it. */
type WireMessage =
  | { id: string; method: string; params: JsonObject }
  | { id: string; result: JsonObject }
  | { id: string; error: ErrorCode }

/**
 * Decodes one text message from the daemon. The daemon is a trusted internal
 * service: its messages are typed as the contract shapes them, not checked.
 */
export function decodeEnvelope(message: string): Envelope {
  const wire = JSON.parse(message) as WireMessage
  const id = BigInt(wire.id)
  if ('method' in wire) {
    return { type: 'request', id, method: wire.method, params: wire.params }
  }
  if ('result' in wire) return { type: 'result', id, result: wire.result }
  return { type: 'error', id, error: wire.error }
}

export function encodeRequest(
  id: bigint,
  method: string,
  params: JsonObject,
): string {
  return JSON.stringify({ id: String(id), method, params })
}

export function encodeResult(id: bigint, result: JsonObject): string {
  return JSON.stringify({ id: String(id), result })
}

export function encodeError(id: bigint, error: ErrorCode): string {
  return JSON.stringify({ id: String(id), error })
}
