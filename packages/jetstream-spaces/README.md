# @bsky/jetstream-spaces

TypeScript clients for a [jetstream-spaces](../../README.md) daemon, for the Node.js app that manages its spaces:

- **`JetstreamSpacesController`** holds the daemon's control connection (`/app`). The daemon asks over it for the spaces to sync (the catalogue) and for fresh authorization to read each one, which the controller answers with the app's OAuth client.
- **`JetstreamSpacesStream`** reads what the daemon synced: its event stream and archive (`network.bsky.jetstream.spaces.*`), with typed, validated records, an indexer and a cursor-tracking runner. Its API follows `@bsky/jetstream`, but it is a separate client: it does not use that package.

An app runs exactly one controller per daemon (the daemon refuses a second control connection), and any number of stream consumers, in any process. The design and its server-side references are in [docs/TYPESCRIPT_CLIENT_SPEC.md](../../docs/TYPESCRIPT_CLIENT_SPEC.md).

The examples below share these lexicon schemas: a `com.example.board` space type whose spaces hold `com.example.note` records. Generated lexicon namespaces (e.g. `com.example.board` from `@atproto/lex` codegen) are accepted wherever a schema is.

```ts
import { l } from '@atproto/lex-schema'

const note = l.record(
  'tid',
  'com.example.note',
  l.object({ text: l.string({ maxLength: 300 }) }),
)
const board = l.space('any', 'com.example.board', ['com.example.note'], {
  title: 'Board',
})
```

## Controller

```ts
import { readFileSync } from 'node:fs'
import { JetstreamSpacesController } from '@bsky/jetstream-spaces'

const controller = await JetstreamSpacesController.start({
  // The daemon's private --listen address.
  service: 'http://127.0.0.1:3002',
  // The contents of the daemon's --broker-token-file, trimmed.
  brokerSecret: readFileSync(
    '/run/secrets/jetstream-spaces-broker',
    'utf8',
  ).trim(),
  // The app's NodeOAuthClient: the controller restores users' sessions from it.
  oauthClient,
  // Every space the daemon should sync: here, every board the app stores.
  getCatalog: async () => {
    const rows = await sql`SELECT uri FROM boards`
    return rows.map((row) => row.uri) // 'at://did:plc:…/space/com.example.board/…'
  },
  // Users whose sessions can read `space`, best candidates first.
  getReaders: async (space) => {
    const [owner] =
      await sql`SELECT owner_did FROM boards WHERE uri = ${space.toString()}`
    if (!owner) return undefined // not one of the app's spaces
    const readers = await sql`
      SELECT did FROM board_readers WHERE board_uri = ${space.toString()}
      ORDER BY last_seen DESC LIMIT 20`
    return [owner.owner_did, ...readers.map((row) => row.did)]
  },
  // Stops the controller on shutdown (the controller can also be used with an `await using` scope).
  signal: shutdown.signal,
})
```

`start()` validates its options (`JetstreamSpacesController.Options`), then resolves once the daemon accepted the connection, retrying while it is not reachable yet, so an awaited `start()` proves the app is wired correctly. It rejects on a refusal that would recur (a wrong broker secret, no `/app` route), with the last dial's error once `maxStartAttempts` (default 10) consecutive dials have failed (e.g. the daemon is down), or when `signal` aborts first. From then on the controller reconnects on its own until `close()`, disposal, or `signal`.

### Callbacks

- **`getCatalog({ signal })`**: every space the app wants synced, as `SpaceRef`s or `at://` strings, from one consistent read. Called once per catalogue traversal; the controller sorts and pages the result itself. A space listed twice is a bug, like an invalid entry.
- **`getReaders(space, { signal })`**: the DIDs of users whose OAuth sessions may read `space`, best first, e.g. its owner, then users the app recently saw reading it. Return `undefined` when `space` is not one of the app's spaces. Keep it short and indexed: do not scan every session.
- Both must not throw. If one does (a bug), or returns something invalid, the daemon gets `InternalServerError` and the error goes to **`onError`**, which by default rethrows it as an unhandled rejection: Node.js exits. Pass `onError` to report and carry on instead. `onError` also receives a refusal that would recur on a later reconnect, which stops the controller.
- **`onReaderError(error)`** (optional): a reader was passed over, with `error.did`, `error.space` and `error.error`: `NoEligibleGrant` (their session is gone, or their PDS refused) or `Unavailable` (a transient failure). Useful to drop stale reader hints.

### How an authorization is answered

For each reader DID in order, the controller restores their session from `oauthClient`, asks their PDS for a fresh delegation token for the space, signs a client attestation when the client is confidential (`private_key_jwt`), and sends the first one that succeeds. The daemon may ask to skip readers that already failed: the controller identifies each consent internally (from the session's DPoP key and scope), so the app never handles grant IDs. When no reader succeeds, the daemon gets `Unavailable` if any failure was transient, `NoEligibleGrant` otherwise.

There is no local scope check (the PDS refuses a delegation the scope does not cover) and no lock around the response. Pass `clientAttestation: false` to never attach an attestation, or a `ClientAttestationProvider` to make your own.

### Signing out

```ts
const oauthClient = new NodeOAuthClient({
  // ...
  onSessionDeleted: (did) => controller.notifySignedOut(did),
})
```

`notifySignedOut(did)` drops that user's authorizations still in flight before anything is written. Later requests fail to restore their session. A logout handled in another process can call `notifySignedOut()` on the controller's process the same way, through the app's own messaging.

### New spaces

```ts
await sql`INSERT INTO boards (uri, owner_did) VALUES (${space.toString()}, ${did})`
await controller.notifySpaceAvailable(space)
```

`space` is a `SpaceRef` or an `at://` string. Commit the space to the catalogue first: the hint only makes the daemon look now instead of at its next reconciliation. It resolves once the daemon durably accepted the hint (syncing can still be incomplete).

It makes one attempt, like the Go client: retries are the app's. It rejects with `JetstreamSpacesError` `Unavailable` while disconnected, at capacity (including when the daemon's queue of pending hints is full) or past the deadline, and with the daemon's code otherwise. As the protocol recommends, retry `Unavailable` with exponential backoff and jitter under one total deadline, stop on other codes and on cancellation, and keep the catalogue entry if you give up: the daemon's periodic reconciliation finds the space anyway. Resubmitting the same space after a timeout is safe.

### Removing a space

There is no call: leave the space out of `getCatalog`, and return `undefined` from `getReaders` for it (the daemon gets `SpaceNotManaged`), since it may still ask until its next full reconciliation (at startup, after each connection, and every `--reconcile-interval`, one minute by default). Do not hint a removed space. The withdrawal then emits a `repoRemoved` scope event with `cause: 'catalogueWithdrawn'` per author with imported records; a space with none emits nothing, so remove your own metadata for it without waiting for an event.

### Connection behavior

As the daemon's Go client (`appclient`):

- **Authentication**: `Authorization: Bearer <brokerSecret>` on the upgrade, no `Origin` header, subprotocol `jetstreamspaces.app.v1`. The secret is validated at start (visible ASCII only, not trimmed for you) and never appears in errors.
- **Target**: `service` is a root `http(s)` URL, checked on its spelling; the control URL keeps its port as given. As in the Go client, the host is not restricted: keep the daemon's private listener on loopback or an internal network.
- **Reconnects**: jittered exponential backoff capped at 5s, restarting only after a connection that lived 20s; each redial waits for the callbacks the lost connection cancelled; a dial is abandoned after 12s. Before the first connection, `start()` gives up after `maxStartAttempts` failed dials; after it, the controller retries until closed. Pass `transport: websocketTransport({ onReconnect, maxReconnectSeconds, … })` to observe or tune this.
- **Deadlines**: 12s per request in both directions, including the response write (`requestTimeoutMs` lowers it). Callbacks get a `signal` that aborts at the deadline and when the connection ends. A response still unsent at its deadline drops the connection.
- **Liveness**: protocol pings every 20s, answered within 10s.
- **Shutdown**: `close()` resolves once cancelled callbacks have returned. Calls and hints never carry over to a new connection.

## Event stream

```ts
import { JetstreamSpacesStream, isPut } from '@bsky/jetstream-spaces'

const stream = new JetstreamSpacesStream('http://127.0.0.1:3002')

for await (const evt of stream.live(board, {
  collections: [note],
  signal: shutdown.signal,
})) {
  if (isPut(evt, note) && !evt.commit.validationError) {
    console.log(evt.space.toString(), evt.did, evt.commit.record.text)
  }
}
```

Every read takes a space type first; events of other space types are dropped (`account` events, which concern an author in every space, always pass). Live subscriptions ask the daemon to filter by type (`spaceTypes`); the archive is shared by all types and filtered on the client. `collections` only accepts record types the space type declares, as record schemas or NSIDs. Records are always converted to atproto data: links become `Cid`s and bytes `Uint8Array`s (a blob stays a plain `{ $type: 'blob', ref, mimeType, size }` object, its `ref` a `Cid`), whether they came as JSON from the live stream or as DAG-CBOR from the archive.

Records are authored by arbitrary users, so they are always validated; this cannot be turned off:

- **With a record schema** in `collections`, each record is validated against it, record key included. A valid record is typed by the schema (`ValidPutCommit`). One the schema rejects is still yielded, as an `InvalidPutCommit` carrying its `validationError` (a `LexValidationError` from `@atproto/lex-schema`): check it before trusting the record, as above. `commit.valid` tells the cases apart: `true`, `false`, or `undefined` for a record read without a schema.
- **Without a schema** (an NSID, or no `collections` filter), a record is only checked to be an object with a non-empty string `$type`, and is typed loosely (`UnvalidatedCommit`).
- **In both cases**, a record that is not valid atproto data (e.g. a float), or not a `$type`'d object, has no representation: it is skipped and reported to `onError` as a `RecordValidationError`.

- **`live(space, opts)`** follows new events from `cursor` (default: now), reconnecting and resuming on its own.
- **`snapshot(space, opts)`** reads the sealed archive (`afterSeq`, `beforeSeq`) and ends.
- **`replay(space, opts)`** reads the archive, then hands off to live without gaps or duplicates. Without a cursor or `afterSeq`, it is a full backfill from the start of the archive. With `beforeSeq`, it ends there.

Each takes `signal`: aborting it ends the loop normally. A fatal error rejects it. `onError` receives what a read skips or recovers from: malformed and error frames, re-planned archive download failures (`DownloadError`), and `RecordValidationError`s.

`new JetstreamSpacesStream(service)` also takes `JetstreamSpacesStream.Options`: `fetch` (archive and dictionary requests; default the global `fetch`), `retry` (the `RetryPolicy` for archive downloads and dictionary fetches), `snapshotBufferBytes` (default 64 MiB), `blockConcurrency` (default 4) and `compress`.

Live frames are compressed with zstd and the daemon's dictionary, by default: the stream fetches the dictionary (`getZstdDictionary`, a conditional request) before each connection, so a dictionary changed by a daemon upgrade is picked up on the next reconnect, and reads binary frames. Pass `compress: false` to read uncompressed text frames instead. The WebSocket runs in the matching data mode (`'binary'` or `'text'`); a custom `LiveTransport` gets it as its third argument.

Archive and dictionary requests are made with `xrpc()` from `@atproto/lex-client`, on an agent built from `service` and `fetch`, except `getSegment`: `xrpc()` buffers binary responses whole, while segments are large and resume with `Range`, so segments are streamed over the same `fetch` (to switch to `xrpc()` once it can stream).

### Indexing

For a projection in the app's database, an indexer receives validated records and the lifecycle events that change which records exist; a runner drives it and keeps the cursor.

```ts
import {
  type CursorStore,
  JetstreamSpacesIndexer,
} from '@bsky/jetstream-spaces'

const indexer = new JetstreamSpacesIndexer(board)
  .commit(note, {
    // A valid note was created or updated.
    put: (evt) => sql`
      INSERT INTO notes (space, author, rkey, text) VALUES (${evt.space.toString()}, ${evt.did}, ${evt.rkey}, ${evt.record.text})
      ON CONFLICT (space, author, rkey) DO UPDATE SET text = excluded.text`,
    // A note was deleted (evt.reason 'deleted'), or replaced by an invalid one ('invalid').
    del: (evt) => sql`
      DELETE FROM notes WHERE space = ${evt.space.toString()} AND author = ${evt.did} AND rkey = ${evt.rkey}`,
  })
  .space({
    // The space's authority deleted it.
    deleted: (evt) =>
      sql`DELETE FROM notes WHERE space = ${evt.space.toString()}`,
    // The author left this space (only this one).
    authorRemoved: (evt) => sql`
      DELETE FROM notes WHERE space = ${evt.space.toString()} AND author = ${evt.did}`,
    // The author's records in this space are being re-imported: their replacements follow.
    authorReset: (evt) => sql`
      DELETE FROM notes WHERE space = ${evt.space.toString()} AND author = ${evt.did}`,
  })
  // The author's account changed, in every space.
  .account(
    (evt) => sql`
    INSERT INTO authors (did, active, status) VALUES (${evt.did}, ${evt.active}, ${evt.status ?? null})
    ON CONFLICT (did) DO UPDATE SET active = excluded.active, status = excluded.status`,
  )

// Where the runner keeps its position: the seq of the last fully handled event.
const cursor: CursorStore = {
  load: async () =>
    (await sql`SELECT seq FROM stream_cursor WHERE id = 1`)[0]?.seq,
  save: async (seq) => {
    await sql`UPDATE stream_cursor SET seq = ${seq} WHERE id = 1`
  },
}

await stream.runner(indexer).replay({ cursor, signal: shutdown.signal })
```

- **Required handlers**: `put` and `del` for each collection, the three `.space()` handlers, and `.account()` (its event is an `AccountUpdate`). Each changes which records exist; ignoring one would leave deleted or removed data visible, so `.commit()` and `runner()` throw when one is missing.
- **Invalid records**: records are always validated against the collection's schema, record key included. `put` only receives valid records. A record that fails, or is not valid atproto data or a `$type`'d object, reaches `del` with `reason: 'invalid'` and its `error`, so the previous value is dropped rather than left showing (an invalid replacement is still a replacement).
- **Order and concurrency**: up to 16 commit handlers run at once (`new JetstreamSpacesIndexer(board, { concurrency })`), in order per record `(space, did, collection, rkey)`. Lifecycle and account events run alone, after everything before them.
- **At least once**: the cursor is saved after the events before it were handled, and flushed when the run ends, even on error. After a crash, events since the last save are delivered again, so make handlers idempotent: upserts and deletes keyed by `(space, author, collection, rkey)`, as above. Key projections by the space too: the same author can use the same record path in several spaces.
- **Accounts**: `active: false` with `status: 'deleted'` means purge the author's records; another inactive status means hide them. On reactivation the daemon serves the author's history again without re-sending it: rebuild that author with a bounded `replay(board, { afterSeq: 0, beforeSeq: C })` up to your cursor `C` (app guide §8).
- **Handler context**: handlers get `{ signal }`, aborted when the run ends.

`MemoryCursorStore` keeps the cursor in memory, for tests and throwaway consumers.

### Replaced archives

A daemon whose data directory was replaced starts over at seq 1 and accepts any cursor. When a stream receives an event below the cursor it asked for, the archive changed: it fails with `ArchiveChangedError` instead of skipping events. Rebuild the projection and clear the cursor. A replacement that has already grown past the cursor, or a data directory restored from a backup, is not detected.

## Limitations

- **Trusted daemon**: nothing the daemon sends is validated beyond what decoding needs: control messages, events and archive files are typed, not checked, and message sizes are not asserted. Records, authored by any atproto user, are always validated. A misbehaving daemon is not contained (e.g. an unparseable control message ends the controller).
- **Space references**: those the app hands the controller (catalogue entries, hints) are checked and canonicalized with `@atproto/syntax`, while the daemon parses references with indigo's parser; they agree on ordinary references, and rare edge cases may differ. Those the daemon sends (authorization requests, the `space` of events) are split on `/` without validation.

The event stream's known limits:

- **Bounded replay can wait**: with `beforeSeq` past the sealed tip, a bounded replay ends at the first live event at or past `beforeSeq`. If those events are hidden (a deactivated author) and nothing newer is written, it waits until something is.
- **400 read as CursorTooOld**: the WebSocket client exposes a refused upgrade's status, not its body, so inside `replay()` every 400 is treated as an expired cursor and re-read from the archive. A genuine bad request fails only once the resume position stops advancing, or after `maxReplans`.
- **Dictionary change during a dial**: if the daemon changes dictionaries between the client's fetch and its upgrade, the upgrade is refused with 400 `UnknownZstdDictionary`: `replay()` re-plans and its next dial refetches; a `live()` read fails with `HandshakeRejectedError` (400).
- **Prefetch outlives `break`**: stopping an archive read with `break` rather than aborting lets the prefetched downloads (up to 1 segment and `blockConcurrency` blocks) run to completion before the generator returns. Aborting the signal cancels them.
- **`snapshot()` is blind to a replaced archive** when resuming from a cursor past the new archive's sealed tip (`replay()` catches it at its live hand-off).
- **planSnapshot is not retried**: one transient planSnapshot failure ends the read.
- **Quiet space types**: since the daemon filters live events by space type, a cursor does not move past other types' events. A `live()` read resumed from a cursor older than the daemon's live retention fails (400); `replay()` recovers through the archive.
- **First connection gap**: a `live()` read without a cursor that reconnects before receiving any event resubscribes at the tip, so events written in between are missed. Durable consumers use `replay()` with a cursor.
- **Experimental zstd API**: archive reads and compressed live frames rely on `zlib.zstdDecompressSync`, which Node still marks experimental.
- **No checksums**: segment checksums, protocol and format headers, and plan structure are not verified beyond what decoding requires.

## Platform

Node.js 22.19 or newer, only: the control connection needs an `Authorization` header on the WebSocket upgrade, which browsers cannot send; the archive must never be exposed to browsers (app guide §9); and archive blocks and compressed live frames are decompressed with `zlib.zstdDecompressSync`, whose dictionary support arrived in Node 22.19 (still experimental in Node).

## Development

The `@atproto/*` dependencies, `@atproto/ws-client` included, are `link:`ed to a local checkout of [bluesky-social/atproto](https://github.com/bluesky-social/atproto) on the `msi/lex-space` branch, expected at `../../../atproto` (next to this repository), with its packages built.

```sh
pnpm install
pnpm build       # regenerates src/lexicons first (prebuild); needed before test and typecheck
pnpm test        # vitest, plus the Go interop tests when `go` is on PATH
pnpm typecheck   # strict tsconfig, src and tests
pnpm format
```

The daemon's archive and dictionary methods (`planSnapshot`, `getBlock`, `getSegment`, `getZstdDictionary`) are lex-schema definitions in `src/lexicons/`, generated with `@atproto/lex` from the repository's lexicon documents, as in atproto's own packages:

- `lexicons.json` is the manifest: the methods the package calls, the resolvers that find them (`lexicons/network/bsky/jetstream/spaces/` at the repository root, then `jetstream/lexicons/` for the public Jetstream definitions they reference), and the resolved documents with their CIDs.
- `pnpm lex:install` symlinks those documents into `lexicons/` and updates the manifest, then runs `pnpm lex:build`, which generates `src/lexicons/`. Both directories are git-ignored; `lexicons.json` is checked in.
- `pnpm build` runs `lex install --ci` first (its `prebuild` step), which fails when a lexicon changed since the manifest was written: run `pnpm lex:install` (or `pnpm lex:update`) and commit the manifest. Build before testing or type-checking.

The generated code is a TypeScript project of its own, `tsconfig.lexicons.json`, compiled without `exactOptionalPropertyTypes`, which its optional properties do not satisfy; the hand-written code keeps the flag and sees the generated code through its declarations.

Two interop tests run the daemon's own Go code, built from `testdata/` (Go tooling ignores that directory, so `go test ./...` does not build them):

- `tests/interop.test.ts` builds `testdata/daemon.go`, which serves `/app` with the daemon's wire peer (`internal/appwire`) and checks every authorization with its authorization source.
- `tests/stream/interop.test.ts` builds `testdata/stream/main.go`, which serves a real Spaces archive and live stream from the daemon's archive runtime.

`tsconfig.base.json` starts from atproto's `base.tsconfig.json` and turns on the checks it leaves off (`exactOptionalPropertyTypes`, `noUncheckedIndexedAccess`, `noImplicitReturns`, `noPropertyAccessFromIndexSignature`, `noImplicitOverride`, `noUnusedParameters`, `useDefineForClassFields`, `erasableSyntaxOnly`). `tsconfig.build.json` compiles `src` for Node.js (`types: ["node"]`), except `src/lexicons`, which it references.
