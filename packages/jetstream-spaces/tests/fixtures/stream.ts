import { l } from '@atproto/lex-schema'
import type { LiveTransport } from '../../src/stream/live/transport.js'

// Shared fixtures for the stream suites: two space types sharing a record
// type, frames as the daemon encodes them
// (jetstream/internal/subscribe/encoder.go EncodeV2), and a scripted live
// transport.

export const note = l.record(
  'tid',
  'com.example.note',
  l.object({ text: l.string({ maxLength: 20 }) }),
)
export const cheer = l.record(
  'any',
  'com.example.cheer',
  l.object({ subject: l.string() }),
)
export const secret = l.record(
  'any',
  'com.example.secret',
  l.object({ value: l.string() }),
)
export const board = l.space('any', 'com.example.board', [
  note.$type,
  cheer.$type,
])
export const forum = l.space('any', 'com.example.forum', [note.$type])

export const OWNER = 'did:plc:aaaaaaaaaaaaaaaaaaaaaaaa'
export const AUTHOR = 'did:plc:bbbbbbbbbbbbbbbbbbbbbbbb'
export const OTHER = 'did:plc:cccccccccccccccccccccccc'
export const BOARD = `at://${OWNER}/space/com.example.board/one`
export const BOARD_TWO = `at://${OWNER}/space/com.example.board/two`
export const FORUM = `at://${OWNER}/space/com.example.forum/one`
export const TIME = '2026-11-10T12:00:00.123456Z'
export const REV = '3l3qo2vutsw2b'
export const CID = 'bafyreidwaivazkwu67xztlmuobx35hs2lnfh3kolmgfmucldvhd3sgzcqi'

const NSID = 'network.bsky.jetstream.subscribeEvents'
const TID_CHARS = '234567abcdefghijklmnopqrstuvwxyz'

/** A valid TID record key per seq. */
export const rkeyOf = (seq: number): string =>
  `3l3qo2vuowo${TID_CHARS[(seq >> 5) % 32]}${TID_CHARS[seq % 32]}`

const message = (payload: Record<string, unknown>): string =>
  JSON.stringify({ $type: 'message', payload })

export function commitFrame(
  seq: number,
  fields: Record<string, unknown> = {},
): string {
  const operation = fields['operation'] ?? 'create'
  return message({
    $type: `${NSID}#commit`,
    seq,
    did: AUTHOR,
    space: BOARD,
    time: TIME,
    rev: REV,
    operation,
    collection: note.$type,
    rkey: rkeyOf(seq),
    ...(operation === 'delete'
      ? {}
      : { cid: CID, record: { $type: note.$type, text: `note ${seq}` } }),
    ...fields,
  })
}

export function syncFrame(
  seq: number,
  fields: Record<string, unknown> = {},
): string {
  return message({
    $type: `${NSID}#sync`,
    seq,
    did: AUTHOR,
    space: BOARD,
    time: TIME,
    sync: { did: AUTHOR, rev: REV, seq: 0, time: TIME },
    ...fields,
  })
}

export function scopeFrame(
  seq: number,
  fields: Record<string, unknown> = {},
): string {
  return message({
    $type: `${NSID}#scope`,
    seq,
    time: TIME,
    space: BOARD,
    operation: 'repoRemoved',
    did: AUTHOR,
    cause: 'catalogueWithdrawn',
    ...fields,
  })
}

export function accountFrame(
  seq: number,
  account: Record<string, unknown> = { active: false, status: 'deactivated' },
): string {
  return message({
    $type: `${NSID}#account`,
    seq,
    did: AUTHOR,
    time: TIME,
    account: { did: AUTHOR, seq: 7, time: TIME, ...account },
  })
}

export const infoFrame = (name: string): string =>
  message({ $type: `${NSID}#info`, name, message: 'clamped' })

export const errorFrame = (error: string): string =>
  JSON.stringify({ $type: 'error', error, message: 'go away' })

/**
 * Replays scripted sessions; each getUrl() call starts the next one, which
 * is how a reconnect looks from here. A session that is an Error throws it
 * (a refused dial that ends the stream).
 */
export function scriptedTransport(
  sessions: ((string | Uint8Array)[] | Error)[],
): {
  transport: LiveTransport
  urls: URL[]
  /** The data mode of each stream() call. */
  modes: ('binary' | 'text')[]
} {
  const urls: URL[] = []
  const modes: ('binary' | 'text')[] = []
  let i = 0
  const transport: LiveTransport = {
    async *stream(getUrl, _signal, dataMode) {
      modes.push(dataMode)
      while (i < sessions.length) {
        urls.push(new URL(await getUrl()))
        const session = sessions[i++] as (string | Uint8Array)[] | Error
        if (session instanceof Error) throw session
        yield* session
      }
    },
  }
  return { transport, urls, modes }
}

export async function collect<T>(iterable: AsyncIterable<T>): Promise<T[]> {
  const out: T[] = []
  for await (const value of iterable) out.push(value)
  return out
}
