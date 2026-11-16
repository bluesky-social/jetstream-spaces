import type { TypedLexMap } from '@atproto/lex-data'
import type {
  CidString,
  InferOutput,
  LexValidationError,
  RecordSchema,
  Space,
} from '@atproto/lex-schema'
import type {
  DatetimeString,
  DidString,
  NsidString,
  RecordKeyString,
  TidString,
} from '@atproto/syntax'
import type { SpaceRefOf } from '../space-type.js'
import type { CollectionFilter } from './collections.js'
import type { WireRecord } from './records.js'

// The daemon's event stream (`network.bsky.jetstream.spaces.subscribeEvents`
// and the archive behind it), as this client yields it
// (docs/TYPESCRIPT_CLIENT_SPEC.md, Part 2 §3), then the internal shapes that
// precede it.

/** Event kinds, as the `kinds` filter names them. The daemon emits no `identity`. */
export type Kind = 'commit' | 'sync' | 'scope' | 'account'

export const KINDS: readonly Kind[] = ['commit', 'sync', 'scope', 'account']

/**
 * What every event carries. `seq` is the cursor; `time` is the wire datetime
 * (rendered the same way from the archive).
 */
export interface EventBase {
  kind: Kind
  seq: number
  time: DatetimeString
}

/** A record mutation in a space of the type `TSpace`. */
export interface CommitEvent<TSpace extends Space, TCommit> extends EventBase {
  kind: 'commit'
  /** The record's author, distinct from the space authority. */
  did: DidString
  space: SpaceRefOf<TSpace>
  commit: TCommit
}

/**
 * The author's repo in the space is being replaced: its full contents follow
 * (as `create` commits).
 */
export interface SyncEvent<TSpace extends Space> extends EventBase {
  kind: 'sync'
  did: DidString
  space: SpaceRefOf<TSpace>
  sync: Sync
}

/** A service-owned lifecycle statement about a space. */
export interface ScopeEvent<TSpace extends Space> extends EventBase {
  kind: 'scope'
  space: SpaceRefOf<TSpace>
  scope: Scope
}

/** An account status change. Unscoped: passes every space-type filter. */
export interface AccountEvent extends EventBase {
  kind: 'account'
  did: DidString
  account: AccountStatus
}

export type CommitOperation = 'create' | 'update' | 'delete'

interface CommitBase {
  operation: CommitOperation
}

export interface DeleteCommit<
  TCollection extends NsidString = NsidString,
> extends CommitBase {
  operation: 'delete'
  collection: TCollection
  rkey: RecordKeyString
  rev: TidString
}

/** A created or updated record, converted to atproto data. */
export interface PutCommit<
  TRecord extends TypedLexMap = TypedLexMap,
> extends CommitBase {
  operation: 'create' | 'update'
  /** The record's collection: the schema's NSID when validated. */
  collection: TRecord['$type'] & NsidString
  rkey: RecordKeyString
  rev: TidString
  cid: CidString
  record: TRecord
}

/** A record its schema accepted, record key included: the parsed value. */
export interface ValidPutCommit<
  TRecordSchema extends RecordSchema = RecordSchema,
> extends PutCommit<InferOutput<TRecordSchema>> {
  validationError?: never
  valid: true
}

/**
 * A record its schema rejected (or whose key it rejected), still yielded:
 * the converted value, with the reason.
 */
export interface InvalidPutCommit<
  TRecordSchema extends RecordSchema = RecordSchema,
> extends PutCommit<TypedLexMap<TRecordSchema['$type']>> {
  validationError: LexValidationError
  valid: false
}

/** Records checked to be `$type`'d objects only (no schema): weakly typed. */
export type UnvalidatedCommit = (PutCommit | DeleteCommit) & {
  validationError?: never
  valid?: undefined
}

/** The commits of a collection read with its record schema. */
export type TypedCommit<TRecordSchema extends RecordSchema = RecordSchema> =
  // If TRecordSchema is a union, distributes over each member.
  TRecordSchema extends unknown
    ? | ValidPutCommit<TRecordSchema>
      | InvalidPutCommit<TRecordSchema>
      | DeleteCommit<TRecordSchema['$type']>
    : never

/**
 * The author's repo in the space is being replaced. Upstream
 * `com.atproto.sync.subscribeRepos#sync`, without blocks.
 */
export interface Sync {
  did: DidString
  rev: TidString
  time?: DatetimeString
}

/**
 * An account status change, applying to the author in every space. Upstream
 * `com.atproto.sync.subscribeRepos#account`.
 */
export interface AccountStatus {
  did: DidString
  active: boolean
  status?: string
  time?: DatetimeString
}

/** Known `scope` causes; others may appear. */
export type ScopeCause =
  | 'catalogueWithdrawn'
  | 'authorityInventoryWithdrawn'
  | 'authenticatedAuthority'
  | (string & NonNullable<unknown>)

/**
 * A service-owned lifecycle statement about a space: an author's repo left it
 * (`repoRemoved`), or it was deleted (`spaceDeleted`).
 */
export type Scope =
  | {
      operation: 'repoRemoved'
      /** The removed author. */
      did: DidString
      cause?: ScopeCause
      /** Last observed source revision, not an authored one. */
      lastKnownRev?: string
    }
  | {
      operation: 'spaceDeleted'
      cause?: ScopeCause
      lastKnownRev?: string
    }

/** The events of a space type, with commits shaped `TCommit`. */
export type EventOf<TSpace extends Space, TCommit> =
  | CommitEvent<TSpace, TCommit>
  | SyncEvent<TSpace>
  | ScopeEvent<TSpace>
  | AccountEvent

/** Events whose records are `$type`'d objects, not validated against a schema. */
export type UnvalidatedEvent<TSpace extends Space> = EventOf<
  TSpace,
  UnvalidatedCommit
>

/** Events whose records were validated against `TRecordSchema`. */
export type TypedEvent<
  TSpace extends Space,
  TRecordSchema extends RecordSchema,
> = EventOf<TSpace, TypedCommit<TRecordSchema>>

// Unwrap Main<S> = S | { main: S } to the schema itself.
type MainOf<M> = M extends { main: infer S } ? S : M

// The commits one `collections` entry yields: a record schema types them as
// TypedCommit; an NSID as UnvalidatedCommit, narrowed to that collection.
type CommitForFilter<F> = F extends string
  ? F extends NsidString
    ? NsidString extends F
      ? UnvalidatedCommit
      : PutCommit<TypedLexMap<F>> | DeleteCommit<F>
    : UnvalidatedCommit
  : MainOf<F> extends infer S extends RecordSchema
    ? TypedCommit<S>
    : never

// Distributes over the filter's entries: checking `commit.collection`
// narrows `commit.record`. No filter: every commit is unvalidated.
type CommitFor<C extends readonly unknown[]> = C extends readonly []
  ? UnvalidatedCommit
  : CommitForFilter<C[number]>

/**
 * What a read of the space type `TSpace` yields for its `collections` filter
 * `C`: each record schema in `C` types its commits as {@link TypedCommit};
 * each NSID types its commits as {@link UnvalidatedCommit} narrowed to that
 * collection; with no filter, every commit is an `UnvalidatedCommit`.
 */
export type SpaceEvent<
  TSpace extends Space,
  C extends readonly CollectionFilter<TSpace>[] = readonly [],
> = EventOf<TSpace, CommitFor<C>>

// Internal: between decoding and the events a read yields.

/** The minimal envelope the cursor, dedup and tracking machinery needs. */
export interface SeqEvent {
  seq: number
}

/**
 * A put commit with its record in a wire representation: JSON on the live
 * stream, DAG-CBOR bytes from the archive.
 */
export interface WirePutCommit<T extends WireRecord = WireRecord> {
  operation: 'create' | 'update'
  collection: NsidString
  rkey: RecordKeyString
  rev: TidString
  cid: CidString
  record: T
}

export type WireCommit<T extends WireRecord = WireRecord> =
  WirePutCommit<T> | DeleteCommit

/**
 * An event of the space type `S` with its record still in a wire
 * representation: what the batch streams carry, before conversion (reads and
 * handlers only see converted records).
 */
export type WireEvent<
  S extends Space = Space,
  T extends WireRecord = WireRecord,
> = EventOf<S, WireCommit<T>>

/**
 * An event as decoded, before the space-type filter: `space` is the wire
 * string, absent for a public (unscoped) commit or sync.
 */
export type DecodedEvent<T extends WireRecord = WireRecord> =
  | (Omit<CommitEvent<Space, WireCommit<T>>, 'space'> & {
      space: string | undefined
    })
  | (Omit<SyncEvent<Space>, 'space'> & { space: string | undefined })
  | (Omit<ScopeEvent<Space>, 'space'> & { space: string })
  | AccountEvent

/**
 * The internal unit between sources and consumers. `lastCursor` is the
 * highest seq the source has passed, including events it filtered out, so the
 * cursor watermark can advance past them.
 */
export interface EventBatch<E> {
  events: E[]
  lastCursor: number
}
