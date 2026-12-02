// The public surface of JetstreamSpacesStream (docs/TYPESCRIPT_CLIENT_SPEC.md,
// Part 2), re-exported by the package index.

export { JetstreamSpacesStream } from './stream.js'
export { JetstreamSpacesIndexer } from './indexer.js'
export type {
  AccountUpdate,
  AuthorRemovedEvent,
  AuthorResetEvent,
  CommitHandlers,
  DelEvent,
  HandlerContext,
  PutEvent,
  SpaceDeletedEvent,
  SpaceHandlers,
  JetstreamSpacesIndexerOptions,
} from './indexer.js'
export { JetstreamSpacesRunner } from './runner.js'
export type {
  RunnerLiveOptions,
  RunnerReplayOptions,
  RunnerSnapshotOptions,
} from './runner.js'
export { MemoryCursorStore } from './cursor-store.js'
export type { CursorStore } from './cursor-store.js'
export { isCreate, isDelete, isPut, isUpdate } from './narrow.js'
export type { EventLexicon, NarrowedEvent } from './narrow.js'
export {
  liveShouldReconnect,
  websocketLiveTransport,
} from './live/transport.js'
export type {
  LiveTransport,
  WebsocketLiveTransportOptions,
} from './live/transport.js'
export {
  ArchiveChangedError,
  DictionaryFetchError,
  DownloadError,
  MalformedError,
  RecordValidationError,
  XrpcSubscriptionError,
} from './errors.js'
export type {
  AccountEvent,
  AccountStatus,
  CommitEvent,
  CommitOperation,
  DeleteCommit,
  EventBase,
  InvalidPutCommit,
  Kind,
  PutCommit,
  Scope,
  ScopeCause,
  ScopeEvent,
  SpaceEvent,
  Sync,
  SyncEvent,
  TypedCommit,
  TypedEvent,
  UnvalidatedCommit,
  UnvalidatedEvent,
  ValidPutCommit,
} from './events.js'
export type { CollectionFilter, SpaceCollection } from './collections.js'
export type { BlockRange, PlanEntry } from './xrpc/plan.js'
export type { RetryInfo, RetryPolicy, RetryTarget } from './xrpc/retry.js'
