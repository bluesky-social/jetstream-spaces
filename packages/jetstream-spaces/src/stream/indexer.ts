import {
  type CidString,
  type InferOutput,
  type Main,
  type RecordSchema,
  type Space,
  getMain,
} from '@atproto/lex-schema'
import type { SpaceCollectionSchema } from '@atproto/lex-space'
import type {
  AtUriString,
  DatetimeString,
  DidString,
  NsidString,
  RecordKeyString,
  TidString,
} from '@atproto/syntax'
import { type SpaceRefOf, type SpaceSchema } from '../space-type.js'
import type { SpaceCollection } from './collections.js'
import { MalformedError } from './errors.js'
import type {
  EventBatch,
  Kind,
  ScopeCause,
  SeqEvent,
  WireEvent,
} from './events.js'
import { type ConvertedEvent, toEvent } from './records.js'

/**
 * Shared per-run context, the second argument of every handler. `signal`
 * aborts when the run winds down (stream end, error, or caller abort): pass
 * it to cancellable work.
 */
export interface HandlerContext {
  signal: AbortSignal
}

interface RecordEvent<S extends Space, R extends RecordSchema> {
  space: SpaceRefOf<S>
  /** The record's author, distinct from the space authority. */
  did: DidString
  seq: number
  collection: R['$type']
  rkey: RecordKeyString
  rev: TidString
  /**
   * The record's address in its space,
   * `at://<authority>/space/<type>/<skey>/<author>/<collection>/<rkey>`. The
   * same author can use the same record path in several spaces: key
   * projections by it, or by `(space, did, collection, rkey)`.
   */
  uri: AtUriString
}

/**
 * A record was created or updated with a value valid for its schema (`V`
 * defaults to the schema's output).
 */
export interface PutEvent<
  S extends Space,
  R extends RecordSchema,
  V = InferOutput<R>,
> extends RecordEvent<S, R> {
  operation: 'create' | 'update'
  cid: CidString
  record: V
}

/**
 * A record left the app's view: its author deleted it (`reason: 'deleted'`),
 * or replaced it with a value that is not valid atproto data, not a `$type`'d
 * object, or fails its schema or record key (`reason: 'invalid'`, with the
 * `MalformedError` or `LexValidationError`). Remove the projected value
 * either way: keeping the previous valid one would show a record that is no
 * longer current.
 */
export type DelEvent<S extends Space, R extends RecordSchema> = RecordEvent<
  S,
  R
> &
  (
    | { reason: 'deleted'; operation: 'delete' }
    | {
        reason: 'invalid'
        operation: 'create' | 'update'
        cid: CidString
        error: Error
      }
  )

/** The space was deleted (`scope#spaceDeleted`). Remove it. */
export interface SpaceDeletedEvent<S extends Space> {
  space: SpaceRefOf<S>
  seq: number
  cause?: ScopeCause
  lastKnownRev?: string
}

/**
 * The author's repo left the space (`scope#repoRemoved`). Remove their
 * records in this space only.
 */
export interface AuthorRemovedEvent<S extends Space> {
  space: SpaceRefOf<S>
  did: DidString
  seq: number
  cause?: ScopeCause
  lastKnownRev?: string
}

/**
 * The author's repo in the space is being replaced (`sync`). Reset
 * `(space, did)`: its replacement records follow.
 */
export interface AuthorResetEvent<S extends Space> {
  space: SpaceRefOf<S>
  did: DidString
  seq: number
  rev: TidString
}

/**
 * An account's status changed, across every space: the account handler's
 * event (the stream's `account` payload, with its seq). `active: false` with
 * `status: 'deleted'` purges the author's contributions; another inactive
 * status hides them without deleting; reactivation needs a recovery replay.
 */
export interface AccountUpdate {
  did: DidString
  active: boolean
  status?: string
  time?: DatetimeString
  seq: number
}

type Handler<E> = (event: E, ctx: HandlerContext) => unknown

export interface CommitHandlers<
  S extends Space,
  R extends RecordSchema,
  V = InferOutput<R>,
> {
  /** A valid record was created or updated. */
  put: Handler<PutEvent<S, R, V>>
  /**
   * A record was deleted, or replaced by an invalid one: drop its previous
   * value. Required, like the lifecycle handlers: a projection that ignores
   * it keeps showing records that are no longer current.
   */
  del: Handler<DelEvent<S, R>>
}

/**
 * Space lifecycle handlers. All three are required: each changes which
 * records exist, and ignoring one leaves deleted or removed data visible.
 */
export interface SpaceHandlers<S extends Space> {
  deleted: Handler<SpaceDeletedEvent<S>>
  authorRemoved: Handler<AuthorRemovedEvent<S>>
  authorReset: Handler<AuthorResetEvent<S>>
}

export interface JetstreamSpacesIndexerOptions {
  /** Concurrent commit handlers. Default 16. */
  concurrency?: number
}

/** Marks an event done, for the cursor watermark. */
export type Ack = (evt: SeqEvent) => void

/** What the runner hands {@link JetstreamSpacesIndexer.run}. */
export interface ConsumerContext {
  ack: Ack
  signal?: AbortSignal | undefined
}

interface Registration {
  schema: RecordSchema
  put: Handler<PutEvent<Space, RecordSchema, unknown>>
  del: Handler<DelEvent<Space, RecordSchema>>
}

const isThenable = (v: unknown): v is PromiseLike<unknown> =>
  v !== null &&
  (typeof v === 'object' || typeof v === 'function') &&
  typeof (v as { then?: unknown }).then === 'function'

/**
 * Dispatches one space type's events to typed handlers: record commits per
 * collection (`.commit()`), space lifecycle (`.space()`, required) and
 * account changes (`.account()`, required). Drive it with
 * `stream.runner(indexer)`.
 *
 * Records are authored by arbitrary users, so they are always validated:
 * `put` only receives records that convert to atproto data and pass their
 * schema, record key included; an invalid create or update reaches `del`
 * with `reason: 'invalid'`.
 *
 * Commits run concurrently (`concurrency`), in order per record
 * `(space, did, collection, rkey)`. Sync, scope and account events are
 * barriers: everything before them settles, they run alone, then processing
 * resumes. A handler error stops the run (after in-flight handlers settle)
 * and rejects it; handlers must be idempotent, since delivery is at least
 * once.
 *
 * @example
 * ```ts
 * const indexer = new JetstreamSpacesIndexer(com.example.board)
 *   .commit(com.example.note, {
 *     put: (e) => db.upsertNote(e.space, e.did, e.rkey, e.record),
 *     del: (e) => db.deleteNote(e.space, e.did, e.rkey),
 *   })
 *   .space({
 *     deleted: (e) => db.deleteSpace(e.space),
 *     authorRemoved: (e) => db.deleteAuthorInSpace(e.space, e.did),
 *     authorReset: (e) => db.deleteAuthorInSpace(e.space, e.did),
 *   })
 *   .account((e) => db.setAuthorStatus(e.did, e.active, e.status))
 *
 * await stream.runner(indexer).replay({ cursor, signal })
 * ```
 */
export class JetstreamSpacesIndexer<S extends Space = Space> {
  readonly schema: S
  readonly concurrency: number
  readonly #collections = new Map<NsidString, Registration>()
  #space: SpaceHandlers<S> | undefined
  #account: Handler<AccountUpdate> | undefined

  constructor(space: SpaceSchema<S>, opts: JetstreamSpacesIndexerOptions = {}) {
    this.schema = getMain(space)
    this.concurrency = opts.concurrency ?? 16
  }

  /** The registered collections: the source-side `collections` filter. */
  get collections(): SpaceCollection<S>[] {
    return [...this.#collections.keys()] as SpaceCollection<S>[]
  }

  /** The kinds the handlers need: the source-side `kinds` filter. */
  get kinds(): Kind[] {
    const kinds: Kind[] = this.#collections.size > 0 ? ['commit'] : []
    kinds.push('sync', 'scope', 'account')
    return kinds
  }

  /**
   * Handles the records of a collection the space type declares, always
   * validated against `collection` (a record schema or its lexicon
   * namespace). Registering a collection again replaces its handlers.
   */
  commit<const R extends RecordSchema>(
    collection: SpaceCollectionSchema<S, R>,
    handlers: CommitHandlers<S, R>,
  ): this {
    const schema = getMain(collection as Main<RecordSchema>)
    if (!this.schema.collections.includes(schema.$type as never)) {
      throw new TypeError(
        `jetstream-spaces: ${schema.$type} is not a collection of ${this.schema.nsid}`,
      )
    }
    // Stored type-erased; the signature typed them.
    const erased = (handlers ?? {}) as CommitHandlers<
      Space,
      RecordSchema,
      unknown
    >
    for (const name of ['put', 'del'] as const) {
      if (typeof erased[name] !== 'function') {
        throw new TypeError(
          `jetstream-spaces: .commit(${schema.$type}) requires a ${name} handler`,
        )
      }
    }
    this.#collections.set(schema.$type, {
      schema,
      put: erased.put,
      del: erased.del,
    })
    return this
  }

  /** Space lifecycle handlers (required). */
  space(handlers: SpaceHandlers<S>): this {
    for (const name of ['deleted', 'authorRemoved', 'authorReset'] as const) {
      if (typeof handlers[name] !== 'function') {
        throw new TypeError(
          `jetstream-spaces: .space() requires a ${name} handler`,
        )
      }
    }
    this.#space = { ...handlers }
    return this
  }

  /** Account status changes, across every space (required). */
  account(handler: Handler<AccountUpdate>): this {
    this.#account = handler
    return this
  }

  /** Throws a TypeError unless the required handlers are registered. */
  assertComplete(): void {
    if (!this.#space) {
      throw new TypeError(
        `jetstream-spaces: the indexer for ${this.schema.nsid} needs .space() handlers`,
      )
    }
    if (!this.#account) {
      throw new TypeError(
        `jetstream-spaces: the indexer for ${this.schema.nsid} needs an .account() handler`,
      )
    }
  }

  /**
   * Consumes a batch stream (records in their wire form), acking each event
   * once handled (an event no handler wants is acked at once). Resolves when
   * the stream ends or the signal aborts, after in-flight handlers settle;
   * rejects with the first handler error.
   */
  async run(
    stream: AsyncIterable<EventBatch<WireEvent<S>>>,
    ctx: ConsumerContext,
  ): Promise<void> {
    this.assertComplete()
    const space = this.#space as SpaceHandlers<S>
    const account = this.#account as Handler<AccountUpdate>
    const concurrency = Math.max(1, this.concurrency)
    // Every registered collection validates against its schema.
    const schemasByNsid = new Map<string, RecordSchema>()
    for (const [nsid, r] of this.#collections) schemasByNsid.set(nsid, r.schema)

    // The handler signal fires at least when the run winds down; the
    // caller's signal is chained in.
    const runAbort = new AbortController()
    const onAbort = () => runAbort.abort()
    if (ctx.signal?.aborted) runAbort.abort()
    else ctx.signal?.addEventListener('abort', onAbort, { once: true })
    const hctx: HandlerContext = { signal: runAbort.signal }

    const keyTails = new Map<string, Promise<void>>()
    let inFlight = 0
    let stopped = false
    let firstError: Error | undefined
    const slotWaiters: (() => void)[] = []
    const releaseSlot = () => {
      inFlight--
      slotWaiters.shift()?.()
    }
    // Returns undefined (no promise) when a slot is free, the common case.
    const acquireSlot = (): Promise<void> | undefined => {
      if (inFlight < concurrency) {
        inFlight++
        return undefined
      }
      return new Promise<void>((res) => slotWaiters.push(res)).then(() => {
        inFlight++
      })
    }

    // Runs the event's handler, if any; returns its result (maybe a
    // thenable). Returning without calling one means handled-and-skipped.
    const handle = (evt: WireEvent<S>): unknown => {
      switch (evt.kind) {
        case 'account':
          return account(
            {
              did: evt.account.did,
              active: evt.account.active,
              ...(evt.account.status === undefined
                ? {}
                : { status: evt.account.status }),
              ...(evt.account.time === undefined
                ? {}
                : { time: evt.account.time }),
              seq: evt.seq,
            },
            hctx,
          )
        case 'sync':
          return space.authorReset(
            {
              space: evt.space,
              did: evt.did,
              seq: evt.seq,
              rev: evt.sync.rev,
            },
            hctx,
          )
        case 'scope': {
          const { scope } = evt
          const extra = {
            ...(scope.cause === undefined ? {} : { cause: scope.cause }),
            ...(scope.lastKnownRev === undefined
              ? {}
              : { lastKnownRev: scope.lastKnownRev }),
          }
          return scope.operation === 'repoRemoved'
            ? space.authorRemoved(
                { space: evt.space, did: scope.did, seq: evt.seq, ...extra },
                hctx,
              )
            : space.deleted({ space: evt.space, seq: evt.seq, ...extra }, hctx)
        }
        case 'commit':
          return handleCommit(evt)
      }
    }

    const handleCommit = (
      evt: Extract<WireEvent<S>, { kind: 'commit' }>,
    ): unknown => {
      const registration = this.#collections.get(evt.commit.collection)
      if (!registration) return undefined // unregistered collection: skip
      const { did, seq, space } = evt
      const { collection, rkey, rev } = evt.commit
      const uri = () => `${space}/${did}/${collection}/${rkey}` as AtUriString
      if (evt.commit.operation === 'delete') {
        return registration.del(
          {
            space,
            did,
            seq,
            collection,
            rkey,
            rev,
            get uri() {
              return uri()
            },
            reason: 'deleted',
            operation: 'delete',
          },
          hctx,
        )
      }
      // cid delegates to the commit getter: the archive's is a lazy hash.
      const wire = evt.commit
      const invalid = (error: Error) =>
        registration.del(
          {
            space,
            did,
            seq,
            collection,
            rkey,
            rev,
            get uri() {
              return uri()
            },
            reason: 'invalid',
            operation: wire.operation,
            get cid() {
              return wire.cid
            },
            error,
          },
          hctx,
        )
      let converted: ConvertedEvent<S>
      try {
        converted = toEvent(evt, schemasByNsid)
      } catch (err) {
        // Not valid atproto data, or not a $type'd object.
        if (err instanceof MalformedError) return invalid(err)
        throw err
      }
      if (
        converted.kind !== 'commit' ||
        converted.commit.operation === 'delete'
      ) {
        return undefined
      }
      const tc = converted.commit
      if ('validationError' in tc) return invalid(tc.validationError)
      return registration.put(
        {
          space,
          did,
          seq,
          collection,
          rkey,
          rev,
          get uri() {
            return uri()
          },
          operation: tc.operation,
          get cid() {
            return tc.cid
          },
          record: tc.record,
        },
        hctx,
      )
    }

    // On success ack the event; on error record firstError once and stop
    // (never ack: the watermark holds below it). A stopped-skip releases the
    // slot without acking. Always releases the slot exactly once.
    const settle = (evt: WireEvent<S>, err: unknown, skipAck = false): void => {
      if (err === undefined) {
        if (!skipAck) ctx.ack(evt)
      } else {
        firstError ??= err instanceof Error ? err : new Error(String(err))
        stopped = true
      }
      releaseSlot()
    }

    const runOne = (evt: WireEvent<S>): Promise<void> | undefined => {
      if (stopped) {
        settle(evt, undefined, true)
        return undefined
      }
      let result: unknown
      try {
        result = handle(evt)
      } catch (err) {
        settle(evt, err)
        return undefined
      }
      if (!isThenable(result)) {
        settle(evt, undefined)
        return undefined
      }
      return Promise.resolve(result).then(
        () => settle(evt, undefined),
        (err: unknown) => settle(evt, err),
      )
    }

    // Commits: inline when the record has no pending tail and the handler
    // completes synchronously (no promise allocated); otherwise chained
    // behind the record's tail.
    const dispatch = (evt: Extract<WireEvent<S>, { kind: 'commit' }>): void => {
      const key = `${evt.space}/${evt.did}/${evt.commit.collection}/${evt.commit.rkey}`
      const prev = keyTails.get(key)
      const run = prev
        ? prev.then(() => runOne(evt))
        : (runOne(evt) ?? undefined)
      if (!run) return
      keyTails.set(key, run)
      void run.finally(() => {
        if (keyTails.get(key) === run) keyTails.delete(key)
      })
    }

    const settleAll = () => Promise.allSettled([...keyTails.values()])

    try {
      outer: for await (const batch of stream) {
        for (const evt of batch.events) {
          if (stopped || ctx.signal?.aborted) break outer
          if (evt.kind !== 'commit') {
            // Barrier: everything before it settles, it runs alone.
            await settleAll()
            if (stopped) break outer
            inFlight++
            await runOne(evt)
            continue
          }
          const p = acquireSlot()
          if (p) await p
          if (stopped) {
            releaseSlot()
            break outer
          }
          dispatch(evt)
        }
      }
      await settleAll()
      if (firstError) throw firstError
    } finally {
      ctx.signal?.removeEventListener('abort', onAbort)
      runAbort.abort() // guarantee the handler signal fires on wind-down
      // A failed read skips the drain above: never settle while dispatched
      // handlers still run (they would ack, or write, after the flush).
      await settleAll()
    }
  }
}
