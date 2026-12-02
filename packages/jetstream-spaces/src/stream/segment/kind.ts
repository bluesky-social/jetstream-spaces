import type { Kind } from '../events.js'

/** Event kind codes as stored in segment rows (jetstream/segment/event.go). */
export const SegKind = {
  Create: 1,
  Update: 2,
  Delete: 3,
  Identity: 4,
  Account: 5,
  Sync: 6,
  CreateResync: 7,
  /** Format 2 only. */
  Scope: 8,
} as const

export type SegKind = (typeof SegKind)[keyof typeof SegKind]

export function isValidKind(n: number, formatVersion: number): boolean {
  return (
    n >= SegKind.Create &&
    n <= (formatVersion >= 2 ? SegKind.Scope : SegKind.CreateResync)
  )
}

export function isCommitKind(k: number): boolean {
  return (
    k === SegKind.Create ||
    k === SegKind.Update ||
    k === SegKind.Delete ||
    k === SegKind.CreateResync
  )
}

/**
 * The stream kind a row renders as; `undefined` for `identity`, which the
 * daemon does not emit and this client does not model.
 */
export function streamKindOf(k: SegKind): Kind | undefined {
  if (isCommitKind(k)) return 'commit'
  switch (k) {
    case SegKind.Account:
      return 'account'
    case SegKind.Sync:
      return 'sync'
    case SegKind.Scope:
      return 'scope'
    default:
      return undefined
  }
}
