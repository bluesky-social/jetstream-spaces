import { l } from '@atproto/lex-schema'

// The daemon's archive and dictionary methods as lex-schema definitions,
// transcribed from its lexicon documents
// (jetstream/lexicons/network/bsky/jetstream/spaces/{planSnapshot,getBlock,
// getSegment,getZstdDictionary}.json, and the plan entries planSnapshot
// references in jetstream/lexicons/network/bsky/jetstream/planSnapshot.json).
// Written with the builders rather than generated: `@atproto/lex` codegen
// types its objects with optional properties that exactOptionalPropertyTypes
// rejects (`formatVersion?: number` against `number | undefined`).

const PLAN_SNAPSHOT_DEFS = 'network.bsky.jetstream.planSnapshot'

const protocolVersion = l.integer({ minimum: 2, maximum: 2 })

const blockRange = l.typedObject(
  PLAN_SNAPSHOT_DEFS,
  'blockRange',
  l.object({
    first: l.integer({ minimum: 0 }),
    last: l.integer({ minimum: 0 }),
  }),
)

const segment = l.typedObject(
  PLAN_SNAPSHOT_DEFS,
  'segment',
  l.object({
    name: l.string(),
    index: l.integer({ minimum: 0 }),
    checksum: l.string({ minLength: 16, maxLength: 16 }),
    formatVersion: l.optional(l.integer({ minimum: 1, maximum: 2 })),
    minSeq: l.integer({ minimum: 0 }),
    maxSeq: l.integer({ minimum: 0 }),
    mode: l.string<{ knownValues: ['segment', 'blocks'] }>(),
    blocks: l.optional(l.array(blockRange)),
  }),
)

const stats = l.typedObject(
  PLAN_SNAPSHOT_DEFS,
  'stats',
  l.object({
    segmentsExamined: l.integer({ minimum: 0 }),
    segmentsMatched: l.integer({ minimum: 0 }),
    blocksMatched: l.integer({ minimum: 0 }),
    entries: l.integer({ minimum: 0 }),
  }),
)

/** `POST`: a download plan for the sealed archive. No query parameters. */
export const planSnapshot = l.procedure(
  'network.bsky.jetstream.spaces.planSnapshot',
  l.params(),
  l.jsonPayload({
    protocolVersion,
    kinds: l.optional(
      l.array(l.enum(['commit', 'identity', 'account', 'sync', 'scope']), {
        maxLength: 5,
      }),
    ),
    dids: l.optional(
      l.array(l.string({ format: 'did' }), { maxLength: 10000 }),
    ),
    collections: l.optional(l.array(l.string(), { maxLength: 100 })),
    afterSeq: l.optional(l.integer({ minimum: 0 })),
    beforeSeq: l.optional(l.integer({ minimum: 0 })),
  }),
  l.jsonPayload({
    plannedThroughSeq: l.integer({ minimum: 0 }),
    sealedTipSeq: l.integer({ minimum: 0 }),
    segments: l.array(segment),
    stats,
  }),
)

/** One stored zstd frame of a sealed segment, without its length prefix. */
export const getBlock = l.query(
  'network.bsky.jetstream.spaces.getBlock',
  l.params({
    protocolVersion,
    segment: l.string(),
    blockIndex: l.integer({ minimum: 0 }),
  }),
  l.payload('application/octet-stream'),
  ['SegmentNotFound', 'BlockNotFound'],
)

/** A whole sealed segment file. */
export const getSegment = l.query(
  'network.bsky.jetstream.spaces.getSegment',
  l.params({ protocolVersion, name: l.string() }),
  l.payload('application/octet-stream'),
  ['SegmentNotFound'],
)

/** The live stream's zstd dictionary: the current one without `id`. */
export const getZstdDictionary = l.query(
  'network.bsky.jetstream.spaces.getZstdDictionary',
  l.params({ id: l.optional(l.integer({ minimum: 1 })) }),
  l.payload('application/octet-stream'),
  ['DictionaryNotFound'],
)
